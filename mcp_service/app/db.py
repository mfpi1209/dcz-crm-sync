"""Postgres do MCP (banco `dcz_mcp`, separado do painel e do assistente): pool pequeno e migrations.

- Pool por processo com `MCP_DB_POOL_MAX` conexões; toda consulta tem timeout.
- Migrations `migrations/NNN_*.sql`, cada uma numa transação, sob advisory lock (dois
  containers subindo juntos não aplicam em dobro).
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import asyncpg

from .config import get_config

log = logging.getLogger("mcp.db")
MIGRATIONS = Path(__file__).resolve().parent.parent / "migrations"
_LOCK_MIGRATIONS = 815_402_311

_pool: asyncpg.Pool | None = None


async def _init_conexao(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")
    await conn.set_type_codec("json", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def abrir_pool(dsn: str | None = None) -> asyncpg.Pool:
    global _pool
    cfg = get_config()
    if _pool is None:
        _pool = await asyncpg.create_pool(
            dsn or cfg.database_url, min_size=0, max_size=max(1, cfg.db_pool_max),
            command_timeout=cfg.db_timeout_s, timeout=cfg.db_timeout_s,
            max_inactive_connection_lifetime=120, init=_init_conexao,
            server_settings={"application_name": "dcz-mcp"},
        )
    return _pool


def pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("pool do banco não iniciado")
    return _pool


def set_pool(p: asyncpg.Pool | None) -> None:
    global _pool
    _pool = p


async def fechar_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


async def migrar(conn: asyncpg.Connection) -> list[str]:
    aplicadas: list[str] = []
    await conn.execute("SELECT pg_advisory_lock($1)", _LOCK_MIGRATIONS)
    try:
        await conn.execute("""CREATE TABLE IF NOT EXISTS mcp_schema_migrations (
                                  version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
        feitas = {r["version"] for r in await conn.fetch("SELECT version FROM mcp_schema_migrations")}
        for arq in sorted(MIGRATIONS.glob("*.sql")):
            if arq.stem in feitas:
                continue
            async with conn.transaction():
                await conn.execute(arq.read_text(encoding="utf-8"))
                await conn.execute("INSERT INTO mcp_schema_migrations (version) VALUES ($1)", arq.stem)
            aplicadas.append(arq.stem)
            log.info("migration aplicada: %s", arq.stem)
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", _LOCK_MIGRATIONS)
    return aplicadas
