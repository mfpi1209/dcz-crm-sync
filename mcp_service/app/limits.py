"""Limites de requisições e de concorrência no Redis (compartilhados entre os processos do serviço).

- `taxa`: janela fixa de 60 s por chave (usuário, cliente, global).
- `vaga`: semáforo com vencimento (ZSET com o horário de cada vaga). Processo que cai não prende
  a vaga: ela vence em `ttl_s`. É o que protege o painel (1 worker, 4 threads): no máximo
  `MCP_MAX_PAINEL_CALLS` pedidos do MCP ao painel ao mesmo tempo, somando todos os usuários.
"""
from __future__ import annotations

import asyncio
import contextlib
import secrets
import time

from .redis_client import chave, redis


class Ocupado(Exception):
    def __init__(self, msg: str, retry_s: int = 2):
        super().__init__(msg)
        self.msg = msg
        self.retry_s = retry_s


async def taxa(nome: str, ident: str, limite: int, janela_s: int = 60) -> bool:
    """True se ainda cabe. Limite <= 0 = sem limite."""
    if limite <= 0:
        return True
    janela = int(time.time() // janela_s)
    k = chave("taxa", nome, ident, janela)
    r = redis()
    n = await r.incr(k)
    if n == 1:
        await r.expire(k, janela_s + 5)
    return n <= limite


# Atômico: tira as vagas vencidas e só entra se ainda há lugar (sem corrida entre processos).
_LUA_VAGA = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]) - tonumber(ARGV[2]))
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[3]) then
  redis.call('ZADD', KEYS[1], ARGV[1], ARGV[4])
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]) + 10)
  return 1
end
return 0
"""


@contextlib.asynccontextmanager
async def vaga(nome: str, limite: int, *, ttl_s: int = 60, espera_s: float = 0.0,
               manter_em: tuple[type[BaseException], ...] = ()):
    """`manter_em`: exceções que NÃO devolvem a vaga (ela vence sozinha em `ttl_s`). Ex.: timeout do painel,
    que continua processando o pedido mesmo depois que desistimos de esperar."""
    r = redis()
    k = chave("vaga", nome)
    meu = secrets.token_hex(8)
    fim = time.monotonic() + max(0.0, espera_s)
    while True:
        if int(await r.eval(_LUA_VAGA, 1, k, time.time(), ttl_s, max(1, limite), meu)) == 1:
            break
        if time.monotonic() >= fim:
            raise Ocupado("Muitos pedidos ao mesmo tempo. Tente de novo em alguns segundos.")
        await asyncio.sleep(0.2)
    try:
        yield
    except manter_em:
        raise
    except BaseException:
        with contextlib.suppress(Exception):
            await r.zrem(k, meu)
        raise
    else:
        with contextlib.suppress(Exception):
            await r.zrem(k, meu)
