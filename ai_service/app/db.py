"""Postgres do assistente (banco `dcz_ai`): pool asyncpg pequeno e migrations versionadas.

- Pool por processo com `AI_DB_POOL_MAX` conexões (soma de todos os processos <= 5).
- Toda consulta tem timeout (`AI_DB_TIMEOUT_S`, 10 s): `command_timeout` do asyncpg.
- Migrations: arquivos `migrations/NNN_*.sql`, cada um numa transação, sob advisory lock
  (dois containers subindo juntos não aplicam em dobro). Arquivo com `-- requires: <ext>`
  só roda se a extensão estiver disponível; senão fica registrado como pulado e é tentado
  de novo no próximo boot.
"""
from __future__ import annotations

import json
import logging
import re
from pathlib import Path

import asyncpg

from .config import get_config

log = logging.getLogger("ai.db")
MIGRATIONS = Path(__file__).resolve().parent.parent / "migrations"
_LOCK_MIGRATIONS = 815_402_117

_pool: asyncpg.Pool | None = None


async def _init_conexao(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")
    await conn.set_type_codec("json", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")



async def abrir_pool(dsn: str | None = None, max_size: int | None = None) -> asyncpg.Pool:
    global _pool
    cfg = get_config()
    if _pool is None:
        _pool = await asyncpg.create_pool(
            dsn or cfg.database_url,
            min_size=0,
            max_size=max(1, max_size or cfg.db_pool_max),
            command_timeout=cfg.db_timeout_s,
            timeout=cfg.db_timeout_s,
            max_inactive_connection_lifetime=120,
            init=_init_conexao,
            # server_settings (e não SET): o pool faz RESET ALL ao devolver a conexão
            server_settings={"application_name": "dcz-ai"},
        )
    return _pool


def pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("pool do banco não iniciado")
    return _pool


async def fechar_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def set_pool(p: asyncpg.Pool | None) -> None:
    """Testes."""
    global _pool
    _pool = p


async def migrar(conn: asyncpg.Connection) -> list[str]:
    """Aplica as migrations pendentes. Devolve a lista aplicada nesta chamada."""
    aplicadas: list[str] = []
    # O lock vem ANTES de tudo: dois processos subindo juntos disputariam até o CREATE TABLE IF NOT EXISTS.
    await conn.execute("SELECT pg_advisory_lock($1)", _LOCK_MIGRATIONS)
    try:
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS ai_schema_migrations (
                   version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"""
        )
        feitas = {r["version"] for r in await conn.fetch("SELECT version FROM ai_schema_migrations")}
        for arq in sorted(MIGRATIONS.glob("*.sql")):
            versao = arq.stem
            if versao in feitas:
                continue
            sql = arq.read_text(encoding="utf-8")
            req = re.search(r"^--\s*requires:\s*(\w+)", sql, re.M)
            if req:
                ok = await conn.fetchval(
                    "SELECT 1 FROM pg_available_extensions WHERE name = $1", req.group(1)
                )
                if not ok:
                    log.warning("migration %s pulada: extensão %s indisponível", versao, req.group(1))
                    continue
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute("INSERT INTO ai_schema_migrations (version) VALUES ($1)", versao)
            aplicadas.append(versao)
            log.info("migration aplicada: %s", versao)
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", _LOCK_MIGRATIONS)
    return aplicadas


async def tem_pgvector() -> bool:
    async with pool().acquire() as conn:
        return bool(await conn.fetchval(
            """SELECT 1 FROM information_schema.columns
               WHERE table_name = 'ai_knowledge_chunks' AND column_name = 'embedding_vec'"""
        ))
