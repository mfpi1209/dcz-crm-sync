"""Auditoria do MCP (`mcp_audit`). Nunca guarda o conteúdo pessoal devolvido: só parâmetros
sanitizados (política restrita), escopo, status, motivo, duração e tamanhos/contagens.
Falha ao gravar a auditoria não derruba a chamada, mas fica no log."""
from __future__ import annotations

import logging
import uuid
from typing import Any

from . import db
from .privacy import limpar_erro, sanitizar_parametros

log = logging.getLogger("mcp.audit")


def _uuid(v: Any):
    try:
        return uuid.UUID(str(v)) if v else None
    except ValueError:
        return None


async def registrar(evento: str, status: str, *, user_id: int | None = None, ator_id: int | None = None,
                    client_id: str | None = None, plataforma: str | None = None, session_id: Any = None,
                    ferramenta: str | None = None, parametros: Any = None, escopo: str | None = None,
                    motivo: str | None = None, duracao_ms: int | None = None, resultado_meta: dict | None = None,
                    ip: str | None = None) -> None:
    try:
        async with db.pool().acquire() as conn:
            await conn.execute(
                """INSERT INTO mcp_audit (evento, status, user_id, ator_id, client_id, plataforma, session_id,
                       ferramenta, parametros, escopo, motivo, duracao_ms, resultado_meta, ip)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)""",
                evento, status, user_id, ator_id, (client_id or "")[:300] or None, plataforma, _uuid(session_id),
                ferramenta, sanitizar_parametros(parametros) if parametros is not None else None, escopo,
                limpar_erro(motivo) if motivo else None, duracao_ms, resultado_meta, (ip or "")[:64] or None)
    except Exception:  # noqa: BLE001
        log.exception("falha ao gravar auditoria (%s/%s)", evento, status)


async def limpar_antigos(dias: int) -> int:
    async with db.pool().acquire() as conn:
        r = await conn.execute("DELETE FROM mcp_audit WHERE ts < NOW() - make_interval(days => $1)", max(30, dias))
    return int(r.split()[-1])
