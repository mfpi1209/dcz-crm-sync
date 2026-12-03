"""Guarda e serve anexos do chat. Regra de visibilidade: o dono vê sempre; anexo já ligado a uma
mensagem também é visto por quem supervisiona o dono (mesma regra da supervisão de conversas);
anexo solto (ainda sem conversa) é só do dono. Quem não pode ver recebe 404."""
from __future__ import annotations

import datetime as dt
import hashlib

import asyncpg
from fastapi import HTTPException

from .. import audit, db, perm, settings_store
from ..config import get_config
from ..redis_client import chave, redis
from .ingestao import Preparado

MSG_PENDENTES = "Muitos anexos pendentes. Envie a pergunta ou remova alguns."


async def conferir_cota(u: perm.Usuario) -> None:
    """Recusa (429) quem já tem muitos anexos soltos ou subiu MB demais nas últimas 24 h."""
    cfg = get_config()
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            # soltos: só os vivos (tirar o chip libera a vaga); volume do dia: tudo o que o usuário subiu em 24 h,
            # mesmo se já foi apagado (senão subir e remover zeraria a cota). Resultado exportado pelo assistente
            # (origem 'gerado') não conta: não é envio do usuário.
            """SELECT count(*) FILTER (WHERE conversation_id IS NULL AND apagado_em IS NULL) AS soltos,
                      COALESCE(SUM(tamanho) FILTER (WHERE criado_em > NOW() - INTERVAL '24 hours'
                                                      AND origem = 'usuario'), 0) AS bytes_dia
               FROM ai_attachments
               WHERE user_id = $1 AND (apagado_em IS NULL OR criado_em > NOW() - INTERVAL '24 hours')""", u.id)
    if r["soltos"] >= cfg.attach_max_loose:
        raise HTTPException(429, {"erro": MSG_PENDENTES, "codigo": "anexos_pendentes"})
    if r["bytes_dia"] >= cfg.attach_max_mb_day * 1024 * 1024:
        raise HTTPException(429, {"erro": f"Limite diário de anexos atingido ({cfg.attach_max_mb_day} MB). "
                                          "Tente amanhã ou fale com o administrador.", "codigo": "anexos_dia"})


async def apagar_soltos(conn, *, criados_ha_horas: int) -> list:
    """Apaga de vez os anexos soltos (sem conversa e sem mensagem) criados há mais de `criados_ha_horas`,
    inclusive os que o dono já tirou da barra; os bytes saem junto (ON DELETE CASCADE)."""
    return await conn.fetch(
        """DELETE FROM ai_attachments a WHERE a.conversation_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM ai_message_attachments ma WHERE ma.attachment_id = a.id)
             AND a.criado_em < NOW() - make_interval(hours => $1)
           RETURNING a.id""", criados_ha_horas)


async def apagar_solto_do_dono(u: perm.Usuario, anexo_id: str) -> None:
    """O dono apaga um anexo que ainda não foi para nenhuma mensagem: bytes e texto saem na hora (`expirar`)
    e a linha fica até a limpeza de 24 h dos soltos, para continuar contando no volume do dia. Quem não é o
    dono recebe 404 (mesma regra do download); anexo já enviado só o administrador apaga (409). Repetir é
    inofensivo."""
    a = None
    ligado = False
    ja_apagado = False
    try:
        async with db.pool().acquire() as conn, conn.transaction():
            a = await conn.fetchrow(
                """SELECT user_id, nome, tipo, conversation_id, apagado_em,
                          EXISTS (SELECT 1 FROM ai_message_attachments ma WHERE ma.attachment_id = a.id) AS em_mensagem
                   FROM ai_attachments a WHERE id = $1::uuid FOR UPDATE""", anexo_id)
            if a is not None and a["user_id"] == u.id:
                ligado = a["conversation_id"] is not None or a["em_mensagem"]
                ja_apagado = a["apagado_em"] is not None
                if not ligado and not ja_apagado:
                    await expirar(conn, anexo_id)
    except asyncpg.DataError:
        a = None  # id que não é UUID
    if a is None or a["user_id"] != u.id:
        await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo",
                              alvo_id=anexo_id)
        raise HTTPException(404, "Anexo não encontrado.")
    if ligado:
        raise HTTPException(409, "Anexo já enviado; só o administrador apaga.")
    if ja_apagado:
        return
    await audit.registrar("anexo_apagado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo", alvo_id=anexo_id,
                          detalhes={"tipo": "solto pelo dono", "nome": a["nome"]})


async def gravar(u: perm.Usuario, p: Preparado) -> dict:
    s = await settings_store.todas()
    dias = int(s["attachments_retention_days"])
    # Planilha com mais linhas de dados que o limite (a primeira linha é o cabeçalho) vai para o preparo no worker.
    analise = ("pendente" if p.formato == "planilha" and p.linhas is not None
               and p.linhas - 1 > get_config().planilhas_min_linhas else None)
    async with db.pool().acquire() as conn, conn.transaction():
        aid = await conn.fetchval(
            """INSERT INTO ai_attachments (user_id, tipo, nome, mime, tamanho, sha256, formato, texto_extraido,
                                           caracteres, linhas, truncado, largura, altura, expira_em, analise,
                                           analise_em)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, FALSE, $11, $12, NOW() + make_interval(days => $13),
                       $14, CASE WHEN $14::text IS NULL THEN NULL ELSE NOW() END)
               RETURNING id""",
            u.id, p.tipo, p.nome, p.mime, len(p.original), p.sha256, p.formato, p.texto,
            len(p.texto) if p.texto is not None else None, p.linhas, p.largura, p.altura, dias, analise)
        await conn.execute("INSERT INTO ai_attachment_blobs (attachment_id, original, para_modelo) VALUES ($1, $2, $3)",
                           aid, p.original, p.para_modelo)
    if analise:
        await avisar_worker(str(aid))  # só DEPOIS do commit: o worker precisa achar a linha
    await audit.registrar("anexo_enviado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo", alvo_id=str(aid),
                          detalhes={"nome": p.nome, "tipo": p.tipo, "tamanho": len(p.original), "sha256": p.sha256})
    return {"id": str(aid), "tipo": p.tipo, "nome": p.nome, "tamanho": len(p.original), "linhas": p.linhas,
            "truncado": False, "largura": p.largura, "altura": p.altura, "analise": analise}


MIME_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
_BRT = dt.timezone(dt.timedelta(hours=-3))


def nome_resultado(agora: dt.datetime | None = None) -> str:
    """`resultado-AAAAMMDD-HHMMSS.xlsx`, no horário de Brasília."""
    return f"resultado-{(agora or dt.datetime.now(_BRT)).astimezone(_BRT):%Y%m%d-%H%M%S}.xlsx"


async def gravar_gerado(u: perm.Usuario, conversa_id: int, msg_id: int, nome: str, dados: bytes,
                        linhas: int | None = None) -> dict:
    """Anexo GERADO pelo assistente (resultado exportado): `origem='gerado'`, na conversa e ligado à mensagem do
    assistente. Mesma visibilidade e prazo dos outros anexos (o dono e quem supervisiona o dono). Recusa (ValueError)
    se a mensagem não for uma resposta do assistente nesta conversa do usuário."""
    s = await settings_store.todas()
    dias = int(s["attachments_retention_days"])
    async with db.pool().acquire() as conn, conn.transaction():
        ok = await conn.fetchval(
            """SELECT 1 FROM ai_messages m JOIN ai_conversations c ON c.id = m.conversation_id
               WHERE m.id = $1 AND m.conversation_id = $2 AND m.role = 'assistant'
                 AND c.user_id = $3 AND c.deleted_at IS NULL""", msg_id, conversa_id, u.id)
        if not ok:
            raise ValueError("mensagem do assistente não encontrada para este usuário")
        aid = await conn.fetchval(
            """INSERT INTO ai_attachments (user_id, conversation_id, tipo, nome, mime, tamanho, sha256, formato,
                                           linhas, expira_em, origem)
               VALUES ($1, $2, 'arquivo', $3, $4, $5, $6, 'planilha', $7, NOW() + make_interval(days => $8),
                       'gerado')
               RETURNING id""",
            u.id, conversa_id, nome, MIME_XLSX, len(dados), hashlib.sha256(dados).hexdigest(), linhas, dias)
        await conn.execute("INSERT INTO ai_attachment_blobs (attachment_id, original) VALUES ($1, $2)", aid, dados)
        ordem = await conn.fetchval(
            "SELECT COALESCE(MAX(ordem) + 1, 0) FROM ai_message_attachments WHERE message_id = $1", msg_id)
        await conn.execute(
            "INSERT INTO ai_message_attachments (message_id, attachment_id, ordem) VALUES ($1, $2, $3)",
            msg_id, aid, ordem)
    return {"id": str(aid), "tipo": "arquivo", "nome": nome, "tamanho": len(dados), "origem": "gerado"}


async def avisar_worker(anexo_id: str) -> None:
    """Acorda o worker pela fila do Redis. Se o Redis falhar, a varredura do banco (30 s) acha a linha."""
    try:
        r = redis()
        k = chave("planilhas", "preparar")
        await r.lpush(k, anexo_id)
        await r.expire(k, 86400)
    except Exception:  # noqa: BLE001
        pass


async def obter_visivel(u: perm.Usuario, anexo_id: str) -> asyncpg.Record:
    from ..routers.admin import pode_supervisionar  # import tardio: admin importa o chat, que usa este módulo

    a = None
    try:
        async with db.pool().acquire() as conn:
            a = await conn.fetchrow(
                """SELECT id, user_id, conversation_id, tipo, nome, mime, tamanho, expira_em, apagado_em,
                          expira_em < NOW() AS expirado, analise, analise_erro, linhas, perfil
                   FROM ai_attachments WHERE id = $1::uuid""", anexo_id)
    except asyncpg.DataError:
        a = None  # id que não é UUID
    pode = False
    if a is not None:
        if a["user_id"] == u.id:
            pode = True
        elif a["conversation_id"] is not None:
            pode = await pode_supervisionar(u, a["user_id"])
    if not pode:
        await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo",
                              alvo_id=anexo_id)
        raise HTTPException(404, "Anexo não encontrado.")
    if a["apagado_em"] is not None or a["expirado"]:
        raise HTTPException(410, "Anexo expirado ou apagado.")
    return a


async def publicos_por_mensagem(conn, msg_ids: list[int]) -> dict[int, list[dict]]:
    if not msg_ids:
        return {}
    linhas = await conn.fetch(
        """SELECT ma.message_id, a.id, a.tipo, a.nome, a.tamanho, a.origem,
                  (a.apagado_em IS NOT NULL OR a.expira_em < NOW()) AS expirado
           FROM ai_message_attachments ma JOIN ai_attachments a ON a.id = ma.attachment_id
           WHERE ma.message_id = ANY($1::bigint[]) ORDER BY ma.message_id, ma.ordem, a.criado_em""", msg_ids)
    out: dict[int, list[dict]] = {}
    for r in linhas:
        out.setdefault(r["message_id"], []).append(
            {"id": str(r["id"]), "tipo": r["tipo"], "nome": r["nome"], "tamanho": r["tamanho"],
             "expirado": bool(r["expirado"]), "origem": r["origem"]})
    return out


async def expirar(conn, anexo_id: str) -> None:
    """Apaga o conteúdo e marca o anexo como apagado; a linha fica para a mensagem mostrar "expirado"."""
    await conn.execute("DELETE FROM ai_attachment_blobs WHERE attachment_id = $1::uuid", anexo_id)
    await conn.execute("UPDATE ai_attachments SET texto_extraido = NULL, "
                       "apagado_em = COALESCE(apagado_em, NOW()) WHERE id = $1::uuid", anexo_id)
    from ..planilhas.ingestao import apagar_cache  # import tardio: o preparo importa o banco e a extração

    apagar_cache(anexo_id)  # Parquet do cache local do worker (se estiver neste processo)
