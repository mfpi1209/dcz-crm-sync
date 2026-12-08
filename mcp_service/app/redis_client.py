"""Redis compartilhado: todas as chaves do MCP levam o prefixo `MCP_REDIS_PREFIX` (dczmcp:).

Nunca usar FLUSHDB/FLUSHALL/KEYS. Toda chave criada aqui tem TTL, menos os contadores de versão
(`perm:versao`, `kill`), que servem para os processos recarregarem permissões na hora.
"""
from __future__ import annotations

import redis.asyncio as aioredis

from .config import get_config

_cli: aioredis.Redis | None = None


def chave(*partes: object) -> str:
    return get_config().redis_prefix + ":".join(str(p) for p in partes)


def redis() -> aioredis.Redis:
    global _cli
    if _cli is None:
        cfg = get_config()
        _cli = aioredis.from_url(cfg.redis_url, decode_responses=True, socket_timeout=5,
                                 socket_connect_timeout=3, health_check_interval=30)
    return _cli


def set_redis(cli: aioredis.Redis | None) -> None:
    global _cli
    _cli = cli


async def fechar() -> None:
    global _cli
    if _cli is not None:
        await _cli.aclose()
        _cli = None
