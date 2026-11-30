"""Consumo da OpenAI: tarifas, reserva antes da execução, reconciliação depois e limites.

- Tarifas: só as cadastradas pelo administrador (`ai_model_prices`, com data e fonte). Sem
  tarifa para o modelo, o custo fica "não calculado" e qualquer limite em dinheiro bloqueia
  novas execuções (não dá para garantir o teto). Limites de tokens e de pedidos continuam valendo.
- Reserva: antes de cada execução, reserva no Redis o pior caso (entrada máx. + saída máx. ×
  rodadas). A conta "gasto do período (Postgres) + reservado em andamento + esta reserva"
  precisa caber no limite, numa operação atômica (Lua). Pedidos simultâneos não estouram.
- Reconciliação: depois, grava o uso real (o que a API devolveu, inclusive tokens em cache e de
  raciocínio) e solta a reserva.
"""
from __future__ import annotations

import datetime as dt
import logging
import uuid
from dataclasses import dataclass
from decimal import Decimal

from . import db
from .llm.provider import Uso
from .redis_client import chave, redis

log = logging.getLogger("ai.budget")
BRT = dt.timezone(dt.timedelta(hours=-3))

_RESERVAR = """
-- KEYS: reservas; ARGV: id, valor, ttl, e pares (gasto, limite, chave_contador) por limite
local id, valor, ttl = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local i = 4
while ARGV[i] do
  local gasto, limite, k = tonumber(ARGV[i]), tonumber(ARGV[i+1]), ARGV[i+2]
  local reservado = tonumber(redis.call('GET', k) or '0')
  if gasto + reservado + valor > limite then return {0, k} end
  i = i + 3
end
i = 4
while ARGV[i] do
  redis.call('INCRBYFLOAT', ARGV[i+2], valor)
  redis.call('EXPIRE', ARGV[i+2], ttl)
  redis.call('HSET', KEYS[1], id .. '|' .. ARGV[i+2], valor)
  i = i + 3
end
redis.call('EXPIRE', KEYS[1], ttl)
return {1, ''}
"""


class LimiteAtingido(Exception):
    def __init__(self, motivo: str):
        super().__init__(motivo)
        self.motivo = motivo


@dataclass
class Tarifa:
    id: int
    model: str
    entrada: Decimal
    entrada_cache: Decimal
    saida: Decimal


async def tarifa(model: str, quando: dt.date | None = None) -> Tarifa | None:
    quando = quando or dt.datetime.now(BRT).date()
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            """SELECT id, model, input_per_1m, cached_input_per_1m, output_per_1m FROM ai_model_prices
               WHERE model = $1 AND effective_from <= $2 ORDER BY effective_from DESC LIMIT 1""",
            model, quando,
        )
    if not r:
        return None
    return Tarifa(r["id"], r["model"], r["input_per_1m"], r["cached_input_per_1m"], r["output_per_1m"])


def custo(t: Tarifa | None, u: Uso) -> Decimal | None:
    """Tokens de raciocínio já vêm dentro de output_tokens; os em cache, dentro de input_tokens."""
    if t is None:
        return None
    milhao = Decimal(1_000_000)
    nao_cache = max(u.input_tokens - u.cached_input_tokens, 0)
    return (Decimal(nao_cache) * t.entrada + Decimal(u.cached_input_tokens) * t.entrada_cache
            + Decimal(u.output_tokens) * t.saida) / milhao


def _periodos() -> tuple[dt.datetime, dt.datetime]:
    agora = dt.datetime.now(BRT)
    dia = agora.replace(hour=0, minute=0, second=0, microsecond=0)
    mes = dia.replace(day=1)
    return mes, dia


async def _limites(conn, user_id: int, equipes: list[str]) -> list[tuple[str, str, dict]]:
    linhas = await conn.fetch(
        """SELECT scope, scope_id, monthly_budget_usd, daily_budget_usd, monthly_requests, daily_requests,
                  monthly_tokens FROM ai_usage_limits
           WHERE (scope = 'global') OR (scope = 'usuario' AND scope_id = $1) OR (scope = 'equipe' AND scope_id = ANY($2))""",
        str(user_id), equipes or [],
    )
    return [(r["scope"], r["scope_id"], dict(r)) for r in linhas]


async def _gasto(conn, scope: str, scope_id: str, user_id: int, desde: dt.datetime) -> dict:
    filtro, args = "TRUE", [desde]
    if scope == "usuario":
        filtro, args = "user_id = $2", [desde, int(scope_id)]
    elif scope == "equipe":
        filtro, args = "equipe = $2", [desde, scope_id]
    r = await conn.fetchrow(
        f"""SELECT COALESCE(SUM(cost_usd), 0) AS custo,
                   COALESCE(SUM(input_tokens + output_tokens), 0) AS tokens,
                   COUNT(DISTINCT run_id) FILTER (WHERE kind = 'resposta') AS pedidos,
                   BOOL_OR(cost_usd IS NULL AND kind <> 'embedding_busca') AS sem_custo
            FROM ai_usage WHERE created_at >= $1 AND {filtro}""",
        *args,
    )
    return dict(r)


async def reservar(*, user_id: int, equipes: list[str], model: str, uso_max: Uso, ttl_s: int) -> str:
    """Confere os limites e reserva o pior caso. Devolve o id da reserva (para soltar depois)."""
    rid = uuid.uuid4().hex
    t = await tarifa(model)
    valor = custo(t, uso_max)
    tokens_max = uso_max.input_tokens + uso_max.output_tokens
    mes, dia = _periodos()
    pares: list[str] = []
    async with db.pool().acquire() as conn:
        for scope, scope_id, lim in await _limites(conn, user_id, equipes):
            nome = {"global": "geral", "usuario": "seu", "equipe": f"da equipe {scope_id}"}[scope]
            for campo, desde, rotulo in (("monthly_budget_usd", mes, "orçamento mensal"),
                                         ("daily_budget_usd", dia, "orçamento diário")):
                if lim[campo] is None:
                    continue
                if valor is None:
                    raise LimiteAtingido(f"Sem tarifa cadastrada para o modelo {model}: o {rotulo} {nome} "
                                         "não pode ser garantido. Avise o administrador.")
                g = await _gasto(conn, scope, scope_id, user_id, desde)
                pares += [str(g["custo"]), str(lim[campo]), chave("res", "usd", scope, scope_id, campo)]
            for campo, desde, rotulo in (("monthly_requests", mes, "limite mensal de perguntas"),
                                         ("daily_requests", dia, "limite diário de perguntas")):
                if lim[campo] is None:
                    continue
                g = await _gasto(conn, scope, scope_id, user_id, desde)
                pares += [str(g["pedidos"]), str(lim[campo]), chave("res", "req", scope, scope_id, campo)]
            if lim["monthly_tokens"] is not None:
                g = await _gasto(conn, scope, scope_id, user_id, mes)
                pares += [str(g["tokens"]), str(lim["monthly_tokens"]), chave("res", "tok", scope, scope_id)]
    if not pares:
        return rid
    # cada trio é avaliado com o próprio "valor": dinheiro, pedidos (1) ou tokens.
    for i in range(0, len(pares), 3):
        k = pares[i + 2]
        unidade = "1" if ":req:" in k else (str(tokens_max) if ":tok:" in k else str(valor or 0))
        ok, qual = await redis().eval(_RESERVAR, 1, chave("res", "itens", rid), rid, unidade, ttl_s,
                                      pares[i], pares[i + 1], k)
        if int(ok) != 1:
            await soltar(rid)
            raise LimiteAtingido(_motivo(qual))
    return rid


def _motivo(k: str) -> str:
    if ":req:" in k:
        base = "Limite de perguntas"
    elif ":tok:" in k:
        base = "Limite de tokens"
    else:
        base = "Orçamento"
    quem = "geral do assistente" if ":global:" in k else ("da sua equipe" if ":equipe:" in k else "individual")
    periodo = "do dia" if "daily" in k else "do mês"
    return f"{base} {quem} {periodo} atingido. Novas perguntas ficam bloqueadas até o administrador ajustar o limite."


async def soltar(rid: str) -> None:
    try:
        r = redis()
        itens = await r.hgetall(chave("res", "itens", rid))
        for k, v in itens.items():
            contador = k.split("|", 1)[1]
            await r.incrbyfloat(contador, -float(v))
        await r.delete(chave("res", "itens", rid))
    except Exception:  # noqa: BLE001
        log.exception("falha ao soltar reserva %s (expira sozinha)", rid)


async def registrar_uso(*, user_id: int, equipe: str | None, kind: str, model: str, uso: Uso,
                        conversation_id: int | None = None, message_id: int | None = None,
                        run_id: str | None = None) -> Decimal | None:
    t = await tarifa(model)
    c = custo(t, uso)
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_usage (user_id, equipe, conversation_id, message_id, run_id, kind, model,
                   input_tokens, cached_input_tokens, output_tokens, reasoning_tokens, cost_usd, price_id)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)""",
            user_id, equipe, conversation_id, message_id, uuid.UUID(run_id) if run_id else None, kind, model,
            uso.input_tokens, uso.cached_input_tokens, uso.output_tokens, uso.reasoning_tokens, c,
            t.id if t else None,
        )
    return c
