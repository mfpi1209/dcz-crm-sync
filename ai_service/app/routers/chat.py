"""Rotas do chat: conversas do próprio usuário, mensagens, streaming (SSE), cancelamento,
tentar de novo, avaliação e confirmação de ações. Todas exigem o token do painel e só
enxergam o que é do usuário (IDOR: toda consulta filtra por user_id)."""
from __future__ import annotations

import asyncio
import json
import time

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from redis.exceptions import TimeoutError as RedisTimeout

from .. import actions, agent, audit, concurrency, db, perm, runs, settings_store
from ..anexos import servico as anexos_servico
from ..config import get_config
from ..deps import usuario_atual, usuario_com_assistente_ligado
from ..redis_client import chave, redis

router = APIRouter(prefix="/api")

# Espera por evento novo no Redis. Precisa ficar abaixo do socket_timeout do cliente (5 s,
# redis_client.py): com 5000 ms o Redis estourava o tempo quando o modelo passava 5 s sem
# mandar nada (pensando ou chamando ferramenta) e a tela ficava presa em "Pensando".
ESPERA_EVENTO_MS = 2000

SUGESTOES = {
    "consultor": [
        "Como está minha performance nesta campanha?",
        "Quantas matrículas fiz este mês e quanto falta para a meta?",
        "Qual o preço com desconto do curso de Administração?",
        "Escreva uma mensagem de reativação para um lead que parou de responder.",
    ],
    "coordenador": [
        "Como está a equipe nas matrículas deste mês?",
        "Quem da equipe está mais longe da meta?",
        "Quais negócios da equipe estão parados há mais tempo?",
        "Resuma os pontos de atenção da equipe para a reunião de amanhã.",
    ],
    "admin": [
        "Resumo das matrículas do mês por polo.",
        "Ranking de consultores no período de 01 a 15 deste mês.",
        "Como está a inadimplência no último snapshot?",
        "Quais perguntas o assistente não conseguiu responder esta semana?",
    ],
}


class NovaConversa(BaseModel):
    titulo: str | None = Field(default=None, max_length=200)


class Renomear(BaseModel):
    titulo: str = Field(min_length=1, max_length=200)


class NovaMensagem(BaseModel):
    texto: str = Field(default="", max_length=8000)
    # só um teto de segurança do corpo: o limite real (AI_ATTACH_MAX_PER_MSG) é conferido em runs._validar_anexos
    anexos: list[str] = Field(default_factory=list, max_length=20)


class Avaliacao(BaseModel):
    nota: int = Field(ge=-1, le=1)
    comentario: str = Field(default="", max_length=2000)


def _erro(e: runs.RunErro):
    raise HTTPException(e.status, {"erro": e.mensagem, "codigo": e.codigo})


@router.get("/eu")
async def eu(u: perm.Usuario = Depends(usuario_atual)):
    s = await settings_store.todas()
    niveis = await agent.niveis_do(u)
    cfg = get_config()
    return {
        "usuario": {"id": u.id, "nome": u.nome, "perfil": u.perfil, "equipes": u.equipes},
        "assistente": {"nome": s["assistant_name"], "ligado": bool(s["enabled"]), "modelo_definido": bool(s["model"]),
                      "anexos": {"ligado": bool(s["attachments_enabled"]), "imagem_mb": cfg.attach_image_max_mb,
                                 "arquivo_mb": cfg.upload_max_mb, "max_imagens": cfg.attach_max_images,
                                 "max_arquivos": cfg.attach_max_files, "max_total": cfg.attach_max_per_msg,
                                 "tipos_imagem": [".png", ".jpg", ".jpeg", ".webp"],
                                 "tipos_arquivo": [".xlsx", ".csv", ".pdf", ".docx", ".pptx", ".txt", ".md",
                                                   ".json"]}},
        "pode": {
            "configurar": niveis["configuracao"] == "total",
            "supervisionar": niveis["supervisao"] in ("equipe", "total"),
            "gerir_conhecimento": niveis["conhecimento_gestao"] in ("equipe", "total"),
        },
        "sugestoes": SUGESTOES.get(u.perfil, SUGESTOES["consultor"]),
    }


@router.get("/conversas")
async def listar(busca: str = Query("", max_length=200), limite: int = Query(50, ge=1, le=200),
                 u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        if busca.strip():
            termo = f"%{busca.strip()}%"
            linhas = await conn.fetch(
                """SELECT c.id, c.title, c.created_at, c.updated_at FROM ai_conversations c
                   WHERE c.user_id = $1 AND c.deleted_at IS NULL AND (c.title ILIKE $2 OR EXISTS (
                       SELECT 1 FROM ai_messages m WHERE m.conversation_id = c.id AND m.role = 'user'
                       AND m.content ILIKE $2))
                   ORDER BY c.updated_at DESC LIMIT $3""", u.id, termo, limite)
        else:
            linhas = await conn.fetch(
                """SELECT id, title, created_at, updated_at FROM ai_conversations
                   WHERE user_id = $1 AND deleted_at IS NULL ORDER BY updated_at DESC LIMIT $2""", u.id, limite)
    return {"conversas": [{"id": r["id"], "titulo": r["title"], "criada_em": r["created_at"].isoformat(),
                           "atualizada_em": r["updated_at"].isoformat()} for r in linhas]}


@router.post("/conversas")
async def criar(dados: NovaConversa, u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            "INSERT INTO ai_conversations (user_id, title) VALUES ($1, $2) RETURNING id, title, created_at, updated_at",
            u.id, (dados.titulo or "Nova conversa").strip() or "Nova conversa")
    return {"id": r["id"], "titulo": r["title"], "criada_em": r["created_at"].isoformat(),
            "atualizada_em": r["updated_at"].isoformat()}


@router.patch("/conversas/{conversa_id}")
async def renomear(conversa_id: int, dados: Renomear, u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        r = await conn.execute(
            "UPDATE ai_conversations SET title = $3 WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL",
            conversa_id, u.id, dados.titulo.strip())
    if r.endswith(" 0"):
        raise HTTPException(404, "Conversa não encontrada.")
    return {"ok": True}


@router.delete("/conversas/{conversa_id}")
async def excluir(conversa_id: int, u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        r = await conn.execute(
            """UPDATE ai_conversations SET deleted_at = NOW(), deleted_by = $2
               WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL""", conversa_id, u.id)
    if r.endswith(" 0"):
        raise HTTPException(404, "Conversa não encontrada.")
    await audit.registrar("conversa_excluida", ator_id=u.id, ator_nome=u.username, alvo_tipo="conversa",
                          alvo_id=conversa_id, detalhes={"tipo": "pelo usuário (oculta)"})
    return {"ok": True}


async def mensagens_para_tela(u_visor: perm.Usuario, conversa_id: int, *, supervisao: bool = False) -> list[dict]:
    """Mensagens com redação: resposta cujo dado o VISOR não pode mais ver fica oculta."""
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            """SELECT id, role, content, status, error, run_id, sources, scopes, tools_used, actions, ungrounded,
                      created_at, completed_at, latency_ms, input_tokens, output_tokens, model
               FROM ai_messages WHERE conversation_id = $1 ORDER BY id""", conversa_id)
        anexos = await anexos_servico.publicos_por_mensagem(conn, [r["id"] for r in linhas])
        ids_acoes = [a for r in linhas for a in (r["actions"] or [])]
        acoes = {}
        if ids_acoes:
            for a in await conn.fetch("SELECT * FROM ai_pending_actions WHERE id = ANY($1::uuid[])", ids_acoes):
                acoes[str(a["id"])] = actions._publica(a)
        notas = {r["message_id"]: r["rating"] for r in await conn.fetch(
            "SELECT message_id, rating FROM ai_feedback WHERE user_id = $1 AND message_id = ANY($2::bigint[])",
            u_visor.id, [r["id"] for r in linhas])}
    niveis = await agent.niveis_do(u_visor)
    out = []
    for r in linhas:
        visivel = r["role"] == "user" or await agent.visivel_para(u_visor, r["scopes"], niveis)
        item = {
            "id": r["id"], "papel": r["role"], "status": r["status"], "erro": r["error"],
            "run_id": str(r["run_id"]) if r["run_id"] else None,
            "criada_em": r["created_at"].isoformat(),
            "conteudo": r["content"] if visivel else "",
            "oculta": not visivel,
            "fontes": r["sources"] if visivel else [],
            "acoes": [acoes[a] for a in (r["actions"] or []) if a in acoes] if visivel else [],
            "sem_fundamento": r["ungrounded"], "avaliacao": notas.get(r["id"]),
        }
        # anexos do usuário e os gerados pelo assistente (resultado exportado); resposta oculta não mostra os dela
        item["anexos"] = anexos.get(r["id"], []) if visivel else []
        if supervisao:
            item.update(ferramentas=r["tools_used"], latencia_ms=r["latency_ms"], tokens_entrada=r["input_tokens"],
                        tokens_saida=r["output_tokens"], modelo=r["model"])
        out.append(item)
    return out


@router.get("/conversas/{conversa_id}")
async def abrir(conversa_id: int, u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        c = await conn.fetchrow(
            "SELECT id, title, created_at, updated_at FROM ai_conversations WHERE id = $1 AND user_id = $2 "
            "AND deleted_at IS NULL", conversa_id, u.id)
    if not c:
        raise HTTPException(404, "Conversa não encontrada.")
    return {"id": c["id"], "titulo": c["title"], "mensagens": await mensagens_para_tela(u, conversa_id)}


@router.post("/conversas/{conversa_id}/mensagens")
async def enviar(conversa_id: int, dados: NovaMensagem, u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    try:
        return await runs.iniciar(u, conversa_id, dados.texto, dados.anexos)
    except runs.RunErro as e:
        _erro(e)


@router.post("/mensagens/{mensagem_id}/tentar-de-novo")
async def tentar_de_novo(mensagem_id: int, u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    anexos_ligados = bool((await settings_store.todas()).get("attachments_enabled"))
    async with db.pool().acquire() as conn:
        m = await conn.fetchrow(
            """SELECT m.id, m.conversation_id, m.status FROM ai_messages m JOIN ai_conversations c
                 ON c.id = m.conversation_id
               WHERE m.id = $1 AND m.user_id = $2 AND m.role = 'assistant' AND c.deleted_at IS NULL""",
            mensagem_id, u.id)
        if not m or m["status"] not in ("erro", "cancelada"):
            raise HTTPException(404, "Não há resposta com erro para tentar de novo.")
        original = await conn.fetchrow(
            """SELECT id, content FROM ai_messages WHERE conversation_id = $1 AND id < $2 AND role = 'user'
               ORDER BY id DESC LIMIT 1""", m["conversation_id"], mensagem_id)
        anexos = []
        if original and anexos_ligados:
            # anexos desligados: tenta sem eles (só virariam marcador); vencidos/apagados ficam de fora sem erro
            anexos = [str(r["attachment_id"]) for r in await conn.fetch(
                """SELECT ma.attachment_id FROM ai_message_attachments ma
                     JOIN ai_attachments a ON a.id = ma.attachment_id
                   WHERE ma.message_id = $1 AND a.apagado_em IS NULL AND a.expira_em > NOW()
                   ORDER BY ma.ordem""", original["id"])]
    if not original:
        raise HTTPException(404, "Pergunta original não encontrada.")
    try:
        return await runs.iniciar(u, m["conversation_id"], original["content"], anexos)
    except runs.RunErro as e:
        _erro(e)


@router.post("/execucoes/{run_id}/cancelar")
async def cancelar(run_id: str, u: perm.Usuario = Depends(usuario_atual)):
    try:
        await runs.cancelar(u, run_id)
    except runs.RunErro as e:
        _erro(e)
    return {"ok": True}


@router.get("/execucoes/{run_id}/eventos")
async def eventos(run_id: str, request: Request, u: perm.Usuario = Depends(usuario_atual)):
    async with db.pool().acquire() as conn:
        m = await conn.fetchrow("SELECT id, user_id, status, content, error FROM ai_messages WHERE run_id = $1::uuid",
                                run_id)
    if not m or m["user_id"] != u.id:
        raise HTTPException(404, "Execução não encontrada.")
    cfg = get_config()
    vaga = await concurrency.tentar("sess", cfg.max_sessions, ttl_s=60)
    if not vaga:
        raise HTTPException(503, {"erro": "Muitas conversas abertas agora. A resposta continua sendo gerada; "
                                          "recarregue em instantes.", "codigo": "sessoes"})
    desde = request.headers.get("last-event-id") or request.query_params.get("desde") or "0-0"

    async def gerar():
        ultimo = desde
        k = chave("run", run_id, "ev")
        ultimo_batimento = time.monotonic()
        falhas = 0
        try:
            yield "retry: 2000\n\n"
            while True:
                if await request.is_disconnected():
                    return
                try:
                    resp = await redis().xread({k: ultimo}, count=100, block=ESPERA_EVENTO_MS)
                    falhas = 0
                except RedisTimeout:
                    resp = None  # só demorou: a geração continua
                except Exception:  # noqa: BLE001
                    # Falha da fila de eventos não é falha da resposta: nunca manda "erro" aqui.
                    # Depois de 3 tentativas fecha o stream e a tela reconecta do último evento.
                    falhas += 1
                    if falhas >= 3:
                        return
                    await asyncio.sleep(0.5)
                    continue
                if not resp:
                    if not await redis().exists(k):
                        async with db.pool().acquire() as conn:
                            st = await conn.fetchrow("SELECT status, error FROM ai_messages WHERE run_id = $1::uuid", run_id)
                        if st and st["status"] not in ("gerando", "fila"):
                            tipo = "fim" if st["status"] == "ok" else ("cancelada" if st["status"] == "cancelada" else "erro")
                            yield f"event: {tipo}\ndata: {json.dumps({'mensagem_id': m['id'], 'erro': st['error']})}\n\n"
                            return
                    if time.monotonic() - ultimo_batimento > 15:
                        yield ": batimento\n\n"
                        ultimo_batimento = time.monotonic()
                        await vaga.renovar()
                    continue
                for _stream, itens in resp:
                    for ev_id, campos in itens:
                        ultimo = ev_id
                        tipo = campos.get("tipo", "status")
                        yield f"id: {ev_id}\nevent: {tipo}\ndata: {campos.get('dados', '{}')}\n\n"
                        if tipo in ("fim", "erro", "cancelada"):
                            return
                await vaga.renovar()
        finally:
            await vaga.liberar()

    return StreamingResponse(gerar(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"})


@router.post("/mensagens/{mensagem_id}/avaliacao")
async def avaliar(mensagem_id: int, dados: Avaliacao, u: perm.Usuario = Depends(usuario_atual)):
    if dados.nota == 0:
        raise HTTPException(400, "Nota: 1 (útil) ou -1 (não útil).")
    async with db.pool().acquire() as conn:
        m = await conn.fetchrow(
            "SELECT id, conversation_id FROM ai_messages WHERE id = $1 AND user_id = $2 AND role = 'assistant'",
            mensagem_id, u.id)
        if not m:
            raise HTTPException(404, "Mensagem não encontrada.")
        await conn.execute(
            """INSERT INTO ai_feedback (message_id, user_id, rating, comment) VALUES ($1,$2,$3,$4)
               ON CONFLICT (message_id, user_id) DO UPDATE SET rating = EXCLUDED.rating, comment = EXCLUDED.comment,
               created_at = NOW()""", mensagem_id, u.id, dados.nota, dados.comentario)
        if dados.nota < 0:
            pergunta = await conn.fetchval(
                """SELECT content FROM ai_messages WHERE conversation_id = $1 AND id < $2 AND role = 'user'
                   ORDER BY id DESC LIMIT 1""", m["conversation_id"], mensagem_id)
            existe = await conn.fetchval(
                "SELECT 1 FROM ai_knowledge_gaps WHERE message_id = $1 AND reason = 'avaliacao_negativa'", mensagem_id)
            if pergunta and not existe:
                await conn.execute(
                    """INSERT INTO ai_knowledge_gaps (user_id, conversation_id, message_id, question, reason, detail)
                       VALUES ($1,$2,$3,$4,'avaliacao_negativa',$5)""",
                    u.id, m["conversation_id"], mensagem_id, pergunta[:2000], dados.comentario[:2000])
    return {"ok": True}


@router.post("/acoes/{acao_id}/confirmar")
async def confirmar_acao(acao_id: str, u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    try:
        return {"acao": await actions.confirmar(u.id, acao_id)}
    except actions.AcaoErro as e:
        raise HTTPException(e.status_http, {"erro": e.mensagem, "acao": e.acao}) from e


@router.post("/acoes/{acao_id}/cancelar")
async def cancelar_acao(acao_id: str, u: perm.Usuario = Depends(usuario_atual)):
    try:
        return {"acao": await actions.cancelar(u.id, acao_id)}
    except actions.AcaoErro as e:
        raise HTTPException(e.status_http, {"erro": e.mensagem}) from e


async def _sleep(s: float) -> None:  # pragma: no cover - ponto de troca nos testes
    await asyncio.sleep(s)
