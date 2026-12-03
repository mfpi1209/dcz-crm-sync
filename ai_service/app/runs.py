"""Execuções (gerações): fila, vagas, orçamento, eventos em streaming, cancelamento e recuperação.

- O POST da mensagem responde na hora com o id da execução; a geração roda numa tarefa do
  processo, independente da conexão do navegador (cair a conexão não perde a resposta).
- Os eventos vão para um Redis Stream (`run:<id>:ev`, 1 h): qualquer processo serve o SSE,
  e o navegador pode reconectar a partir do último evento.
- Cancelamento: chave `run:<id>:cancel` no Redis, conferida a cada pedaço da resposta.
- Recuperação: mensagem "gerando" sem batimento há 2 min (processo caiu) vira erro com
  "tentar de novo"; as vagas vencem sozinhas no Redis.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid

from . import agent, audit, budget, concurrency, db, executor, perm, settings_store
from .config import get_config
from .llm.provider import ErroModelo
from .redis_client import chave, redis
from .security.redact import redigir

log = logging.getLogger("ai.runs")
_tarefas: dict[str, asyncio.Task] = {}
STREAM_TTL = 3600


class RunErro(Exception):
    def __init__(self, mensagem: str, status: int = 400, codigo: str = "erro"):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status = status
        self.codigo = codigo


async def publicar(run_id: str, tipo: str, dados: dict) -> None:
    k = chave("run", run_id, "ev")
    try:
        r = redis()
        await r.xadd(k, {"tipo": tipo, "dados": json.dumps(dados, ensure_ascii=False, default=str)},
                     maxlen=5000, approximate=True)
        await r.expire(k, STREAM_TTL)
    except Exception:  # noqa: BLE001
        log.warning("falha ao publicar evento %s da execução %s", tipo, run_id)


async def _validar_anexos(u: perm.Usuario, conversa_id: int, anexos: list[str], s: dict) -> list[str]:
    """Confere os anexos da mensagem (dono, vivos, soltos ou desta conversa, limites) e devolve os ids
    sem repetição, na ordem. Roda antes da vaga e do orçamento: recusa não mexe em nenhum anexo."""
    if not s.get("attachments_enabled"):
        raise RunErro("Anexos desligados pelo administrador.", 403, "anexos_desligados")
    cfg = get_config()
    ids = list(dict.fromkeys(str(a) for a in anexos))
    if len(ids) > cfg.attach_max_per_msg:
        raise RunErro(f"Até {cfg.attach_max_per_msg} anexos por mensagem.")
    try:
        uuids = [uuid.UUID(a) for a in ids]
    except ValueError as e:
        raise RunErro("Anexo não encontrado.") from e
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            """SELECT id, tipo FROM ai_attachments WHERE id = ANY($1::uuid[]) AND user_id = $2
                 AND apagado_em IS NULL AND expira_em > NOW()
                 AND (conversation_id IS NULL OR conversation_id = $3)""", uuids, u.id, conversa_id)
    if len(linhas) != len(uuids):
        raise RunErro("Anexo não encontrado.")
    imagens = sum(1 for r in linhas if r["tipo"] == "imagem")
    if imagens > cfg.attach_max_images:
        raise RunErro(f"Até {cfg.attach_max_images} imagens por mensagem.")
    if len(linhas) - imagens > cfg.attach_max_files:
        raise RunErro(f"Até {cfg.attach_max_files} arquivos por mensagem.")
    return ids


async def iniciar(u: perm.Usuario, conversa_id: int, texto: str, anexos: list[str] | None = None) -> dict:
    texto = (texto or "").strip()
    anexos = anexos or []
    if not texto and not anexos:
        raise RunErro("Escreva uma pergunta.")
    if not texto:
        texto = "Confira o anexo."
    if len(texto) > 8000:
        raise RunErro("Pergunta longa demais (máx. 8.000 caracteres).")
    s = await settings_store.todas()
    if not s.get("enabled"):
        raise RunErro("O assistente está desativado pelo administrador.", 503, "desligado")
    if not s.get("model"):
        raise RunErro("O administrador ainda não escolheu o modelo do assistente.", 503, "sem_modelo")
    async with db.pool().acquire() as conn:
        conversa = await conn.fetchrow(
            "SELECT * FROM ai_conversations WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL", conversa_id, u.id)
    if not conversa:
        raise RunErro("Conversa não encontrada.", 404)
    ids_anexos = await _validar_anexos(u, conversa_id, anexos, s) if anexos else []
    try:
        await concurrency.limite_taxa(u.id, min(int(s["rate_per_minute"]), get_config().rate_per_minute))
    except concurrency.Ocupado as e:
        raise RunErro(e.motivo, 429, e.codigo) from e
    vaga_usuario = await concurrency.tentar(f"gen:user:{u.id}", get_config().max_generations_per_user)
    if not vaga_usuario:
        raise RunErro("Você já tem uma resposta sendo gerada. Aguarde terminar ou cancele.", 409, "usuario_ocupado")
    vaga_usuario.manter_viva()
    run_id = str(uuid.uuid4())
    reserva = None
    try:
        ttl = int(s["run_timeout_s"]) + 120
        try:
            reserva = await budget.reservar(user_id=u.id, equipes=u.equipes or u.equipes_membro, model=s["model"],
                                            uso_max=agent.pior_caso(s), ttl_s=ttl)
        except budget.LimiteAtingido as e:
            await audit.registrar("limite_atingido", ator_id=u.id, ator_nome=u.username, detalhes={"motivo": e.motivo})
            raise RunErro(e.motivo, 402, "limite") from e
        async with db.pool().acquire() as conn:
            async with conn.transaction():
                msg_u = await conn.fetchval(
                    """INSERT INTO ai_messages (conversation_id, user_id, role, content) VALUES ($1,$2,'user',$3)
                       RETURNING id""", conversa_id, u.id, texto)
                if ids_anexos:
                    ligados = await conn.fetch(
                        """UPDATE ai_attachments SET conversation_id = $1 WHERE id = ANY($2::uuid[]) AND user_id = $3
                             AND apagado_em IS NULL AND expira_em > NOW()
                             AND (conversation_id IS NULL OR conversation_id = $1) RETURNING id""",
                        conversa_id, [uuid.UUID(a) for a in ids_anexos], u.id)
                    if len(ligados) != len(ids_anexos):
                        raise RunErro("Anexo não encontrado.")
                    await conn.executemany(
                        "INSERT INTO ai_message_attachments (message_id, attachment_id, ordem) VALUES ($1,$2::uuid,$3)",
                        [(msg_u, a, i) for i, a in enumerate(ids_anexos)])
                msg_a = await conn.fetchval(
                    """INSERT INTO ai_messages (conversation_id, user_id, role, status, run_id, model, heartbeat_at)
                       VALUES ($1,$2,'assistant','fila',$3,$4,NOW()) RETURNING id""",
                    conversa_id, u.id, uuid.UUID(run_id), s["model"])
                titulo = conversa["title"]
                if titulo == "Nova conversa":
                    titulo = (texto.splitlines()[0])[:80]
                await conn.execute("UPDATE ai_conversations SET updated_at = NOW(), title = $2 WHERE id = $1",
                                   conversa_id, titulo)
    except BaseException:
        await vaga_usuario.liberar()
        if reserva:
            await budget.soltar(reserva)
        raise
    await publicar(run_id, "status", {"t": "Na fila"})
    tarefa = asyncio.create_task(_executar(u, conversa_id, msg_a, run_id, s, vaga_usuario, reserva, texto, msg_u))
    _tarefas[run_id] = tarefa
    tarefa.add_done_callback(lambda _t: _tarefas.pop(run_id, None))
    return {"run_id": run_id, "mensagem_usuario_id": msg_u, "mensagem_id": msg_a, "titulo": titulo}


async def _vigiar_cancelamento(run_id: str, evento: asyncio.Event, msg_id: int) -> None:
    k = chave("run", run_id, "cancel")
    ultimo_batimento = 0.0
    while not evento.is_set():
        try:
            if await redis().exists(k):
                evento.set()
                return
            if time.monotonic() - ultimo_batimento > 15:
                async with db.pool().acquire() as conn:
                    await conn.execute("UPDATE ai_messages SET heartbeat_at = NOW() WHERE id = $1", msg_id)
                ultimo_batimento = time.monotonic()
        except Exception:  # noqa: BLE001
            pass
        await asyncio.sleep(0.4)


async def _executar(u: perm.Usuario, conversa_id: int, msg_id: int, run_id: str, s: dict,
                    vaga_usuario: concurrency.Vaga, reserva: str, pergunta: str, msg_u: int) -> None:
    cancelado = asyncio.Event()
    vigia = asyncio.create_task(_vigiar_cancelamento(run_id, cancelado, msg_id))
    vaga_global = None
    inicio = time.monotonic()
    ctx = executor.Contexto(usuario=u, conversation_id=conversa_id, message_id=msg_id, run_id=run_id,
                            pergunta=pergunta)

    async def status(t: str) -> None:
        await publicar(run_id, "status", {"t": t})

    ctx.status = status
    texto, status_final, erro = "", "ok", None
    uso = None
    try:
        vaga_global = await _vaga_global(run_id, cancelado)
        vaga_global.manter_viva()
        async with db.pool().acquire() as conn:
            await conn.execute("UPDATE ai_messages SET status = 'gerando', heartbeat_at = NOW() WHERE id = $1", msg_id)
            conversa = await conn.fetchrow("SELECT * FROM ai_conversations WHERE id = $1", conversa_id)
        await status("Pensando")
        entrada = await agent.montar_contexto(u, conversa, msg_u, s, run_id)
        texto, uso = await asyncio.wait_for(
            agent.responder(ctx, entrada, s, lambda tipo, d: publicar(run_id, tipo, d), cancelado),
            timeout=int(s["run_timeout_s"]),
        )
        if not texto.strip():
            texto = "Não consegui montar uma resposta agora. Tente reformular a pergunta."
    except agent.Cancelado:
        status_final, erro = "cancelada", "Geração cancelada."
    except concurrency.Ocupado as e:
        status_final, erro = ("cancelada", "Geração cancelada.") if e.codigo == "cancelado" else ("erro", e.motivo)
    except asyncio.TimeoutError:
        status_final, erro = "erro", "A resposta passou do tempo máximo. Tente uma pergunta mais específica."
    except ErroModelo as e:
        status_final, erro = "erro", e.mensagem
    except Exception as e:  # noqa: BLE001
        log.exception("execução %s", run_id)
        status_final, erro = "erro", "Erro inesperado no assistente. " + redigir(type(e).__name__, 60)
    finally:
        cancelado.set()
        vigia.cancel()
        if vaga_global:
            await vaga_global.liberar()
        await vaga_usuario.liberar()
        await budget.soltar(reserva)
    ms = int((time.monotonic() - inicio) * 1000)
    sem_fundamento = ctx.sem_fundamento or (ctx.lacuna_busca_vazia and not ctx.fontes)
    async with db.pool().acquire() as conn:
        await conn.execute(
            """UPDATE ai_messages SET content = $2, status = $3, error = $4, sources = $5, scopes = $6,
                   tools_used = $7, actions = $8, ungrounded = $9, input_tokens = $10, output_tokens = $11,
                   latency_ms = $12, completed_at = NOW() WHERE id = $1""",
            msg_id, texto, status_final, erro, ctx.fontes, sorted(ctx.escopos), ctx.ferramentas_usadas,
            [a["id"] for a in ctx.acoes], sem_fundamento and status_final == "ok",
            uso.input_tokens if uso else 0, uso.output_tokens if uso else 0, ms)
        if sem_fundamento and status_final == "ok":
            await conn.execute(
                """INSERT INTO ai_knowledge_gaps (user_id, conversation_id, message_id, question, reason)
                   VALUES ($1,$2,$3,$4,$5)""",
                u.id, conversa_id, msg_id, pergunta[:2000],
                "sem_fundamento" if ctx.sem_fundamento else "busca_vazia")
        await conn.execute("UPDATE ai_conversations SET updated_at = NOW() WHERE id = $1", conversa_id)
    if status_final == "ok":
        await publicar(run_id, "fim", {"mensagem_id": msg_id, "fontes": ctx.fontes, "acoes": ctx.acoes,
                                       "sem_fundamento": sem_fundamento})
    else:
        await publicar(run_id, "erro" if status_final == "erro" else "cancelada",
                       {"mensagem_id": msg_id, "erro": erro, "parcial": texto})


async def _vaga_global(run_id: str, cancelado: asyncio.Event) -> concurrency.Vaga:
    cfg = get_config()
    eu = uuid.uuid4().hex
    prazo = int(time.time() * 1000) + int(cfg.queue_wait_s * 1000) + 5000
    entrou = await redis().eval(concurrency._ENFILEIRAR, 1, chave("fila", "gen"), eu, prazo,
                                cfg.queue_max + cfg.max_generations, int(time.time() * 1000))
    if entrou != 1:
        raise concurrency.Ocupado("O assistente está com muitos pedidos agora. Tente de novo em instantes.",
                                  "fila_cheia")
    fim = time.monotonic() + cfg.queue_wait_s
    avisou = False
    atraso = 0.1
    try:
        while True:
            v = await concurrency.tentar("gen:global", cfg.max_generations, membro=eu, fila="gen")
            if v:
                return v
            if cancelado.is_set():
                raise concurrency.Ocupado("Cancelado.", "cancelado")
            if time.monotonic() >= fim:
                raise concurrency.Ocupado("O assistente está com muitos pedidos agora. Tente de novo em instantes.",
                                          "fila_tempo")
            if not avisou:
                pos = await redis().zrank(chave("fila", "gen"), eu)
                await publicar(run_id, "status", {"t": f"Na fila ({(pos or 0) + 1}º)"})
                avisou = True
            await asyncio.sleep(atraso)
            atraso = min(atraso * 1.5, 0.5)
    finally:
        with contextlib.suppress(Exception):
            await redis().zrem(chave("fila", "gen"), eu)


async def cancelar(u: perm.Usuario, run_id: str) -> None:
    async with db.pool().acquire() as conn:
        dono = await conn.fetchval("SELECT user_id FROM ai_messages WHERE run_id = $1::uuid", run_id)
    if dono != u.id:
        raise RunErro("Execução não encontrada.", 404)
    await redis().set(chave("run", run_id, "cancel"), "1", ex=600)


async def recuperar_orfas() -> int:
    """Execuções presas (processo caiu): viram erro com opção de tentar de novo."""
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            """UPDATE ai_messages SET status = 'erro', completed_at = NOW(),
                   error = 'A geração foi interrompida (o serviço reiniciou). Tente de novo.'
               WHERE status IN ('gerando', 'fila') AND COALESCE(heartbeat_at, created_at) < NOW() - INTERVAL '2 minutes'
               RETURNING run_id, id""")
    for r in linhas:
        if r["run_id"]:
            await publicar(str(r["run_id"]), "erro", {"mensagem_id": r["id"], "erro": "A geração foi interrompida."})
    return len(linhas)


async def aguardar_todas(timeout: float = 10) -> None:
    """Desligamento: espera as gerações em andamento por um tempo curto."""
    if _tarefas:
        await asyncio.wait(list(_tarefas.values()), timeout=timeout)
