"""Controle distribuído de concorrência no Redis (vale para todos os processos do serviço).

Semáforo = ZSET com `membro -> prazo (ms)`. Quem segura a vaga renova o prazo (heartbeat);
processo que morre deixa a vaga vencer sozinha em `AI_SLOT_TTL_S`. Assim nenhuma vaga
fica presa depois de uma queda (recuperação de falhas / expiração de locks).

Fila das gerações (backpressure): ZSET ordenado pela chegada, com tamanho máximo. Só entra
na vaga quem está entre os primeiros da fila; quem passa do tamanho máximo ou do tempo de
espera recebe "ocupado" na hora, em vez de segurar recursos.
"""
from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from dataclasses import dataclass

from .config import get_config
from .redis_client import chave, redis

_ADQUIRIR = """
local sem, q = KEYS[1], KEYS[2]
local limite, eu, ttl, agora = tonumber(ARGV[1]), ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', sem, '-inf', agora)
if q ~= '' then redis.call('ZREMRANGEBYSCORE', q, '-inf', agora) end
if redis.call('ZSCORE', sem, eu) then
  redis.call('ZADD', sem, agora + ttl, eu)
  return 1
end
local livres = limite - redis.call('ZCARD', sem)
if livres <= 0 then return 0 end
if q ~= '' then
  local pos = redis.call('ZRANK', q, eu)
  if pos and pos >= livres then return 0 end
  if pos then redis.call('ZREM', q, eu) end
end
redis.call('ZADD', sem, agora + ttl, eu)
redis.call('PEXPIRE', sem, ttl * 4)
return 1
"""

_ENFILEIRAR = """
local q = KEYS[1]
local eu, prazo, maximo, agora = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', q, '-inf', agora)
if redis.call('ZSCORE', q, eu) then return 1 end
if redis.call('ZCARD', q) >= maximo then return 0 end
redis.call('ZADD', q, prazo, eu)
redis.call('PEXPIRE', q, math.max(prazo - agora, 1000) * 2)
return 1
"""


def _agora_ms() -> int:
    return int(time.time() * 1000)


class Ocupado(Exception):
    """Sem vaga: limite atingido (mensagem amigável no `motivo`)."""

    def __init__(self, motivo: str, codigo: str = "ocupado"):
        super().__init__(motivo)
        self.motivo = motivo
        self.codigo = codigo


@dataclass
class Vaga:
    nome: str
    membro: str
    ttl_ms: int
    _tarefa: asyncio.Task | None = None

    async def renovar(self) -> None:
        await redis().zadd(chave("sem", self.nome), {self.membro: _agora_ms() + self.ttl_ms}, xx=True)

    def manter_viva(self) -> None:
        async def _loop():
            while True:
                await asyncio.sleep(max(self.ttl_ms / 3000, 1))
                with contextlib.suppress(Exception):
                    await self.renovar()
        self._tarefa = asyncio.create_task(_loop())

    async def liberar(self) -> None:
        if self._tarefa:
            self._tarefa.cancel()
        with contextlib.suppress(Exception):
            await redis().zrem(chave("sem", self.nome), self.membro)


async def tentar(nome: str, limite: int, membro: str | None = None, ttl_s: int | None = None,
                 fila: str = "") -> Vaga | None:
    ttl = int((ttl_s or get_config().slot_ttl_s) * 1000)
    membro = membro or uuid.uuid4().hex
    ok = await redis().eval(
        _ADQUIRIR, 2, chave("sem", nome), chave("fila", fila) if fila else "",
        limite, membro, ttl, _agora_ms(),
    )
    return Vaga(nome, membro, ttl) if ok == 1 else None


async def adquirir(nome: str, limite: int, *, espera_s: float, motivo: str,
                   ttl_s: int | None = None, membro: str | None = None) -> Vaga:
    """Espera uma vaga até `espera_s`. Sem fila ordenada (uso curto: MCP, painel)."""
    fim = time.monotonic() + espera_s
    atraso = 0.05
    while True:
        v = await tentar(nome, limite, membro=membro, ttl_s=ttl_s)
        if v:
            return v
        if time.monotonic() >= fim:
            raise Ocupado(motivo)
        await asyncio.sleep(atraso)
        atraso = min(atraso * 1.6, 0.5)


async def adquirir_geracao(user_id: int, cancelado: asyncio.Event | None = None) -> tuple[Vaga, Vaga]:
    """Vaga do usuário (1 por vez) + vaga global com fila. Devolve as duas vagas seguras."""
    cfg = get_config()
    do_usuario = await tentar(f"gen:user:{user_id}", cfg.max_generations_per_user, ttl_s=cfg.slot_ttl_s)
    if not do_usuario:
        raise Ocupado("Você já tem uma resposta sendo gerada. Aguarde terminar ou cancele.", "usuario_ocupado")
    eu = uuid.uuid4().hex
    try:
        prazo = _agora_ms() + int(cfg.queue_wait_s * 1000) + 5000
        entrou = await redis().eval(
            _ENFILEIRAR, 1, chave("fila", "gen"), eu, prazo,
            cfg.queue_max + cfg.max_generations, _agora_ms(),
        )
        if entrou != 1:
            raise Ocupado("O assistente está com muitos pedidos agora. Tente de novo em instantes.", "fila_cheia")
        fim = time.monotonic() + cfg.queue_wait_s
        atraso = 0.1
        while True:
            v = await tentar("gen:global", cfg.max_generations, membro=eu, fila="gen")
            if v:
                return do_usuario, v
            if cancelado is not None and cancelado.is_set():
                raise Ocupado("Cancelado.", "cancelado")
            if time.monotonic() >= fim:
                raise Ocupado("O assistente está com muitos pedidos agora. Tente de novo em instantes.", "fila_tempo")
            await asyncio.sleep(atraso)
            atraso = min(atraso * 1.5, 0.5)
    except BaseException:
        with contextlib.suppress(Exception):
            await redis().zrem(chave("fila", "gen"), eu)
        await do_usuario.liberar()
        raise


async def ocupacao() -> dict:
    """Saúde: vagas em uso e tamanho das filas (sem varrer o Redis)."""
    agora = _agora_ms()
    r = redis()
    out = {}
    for nome in ("gen:global", "sess", "mcp", "painel", "painel:pesada", "idx"):
        out[nome] = await r.zcount(chave("sem", nome), agora, "+inf")
    out["fila_geracao"] = await r.zcount(chave("fila", "gen"), agora, "+inf")
    out["fila_indexacao"] = await r.llen(chave("idx", "fila"))
    return out


async def limite_taxa(user_id: int, por_minuto: int, *, escopo: str = "",
                      motivo: str = "Muitas perguntas em pouco tempo. Espere um minuto e tente de novo.") -> None:
    """Rate limit por usuário (janela de 1 minuto). `escopo` separa a contagem (ex.: anexos x perguntas)."""
    partes = ("rate", escopo, user_id) if escopo else ("rate", user_id)
    k = chave(*partes, int(time.time() // 60))
    r = redis()
    n = await r.incr(k)
    if n == 1:
        await r.expire(k, 70)
    if n > por_minuto:
        raise Ocupado(motivo, "taxa")
