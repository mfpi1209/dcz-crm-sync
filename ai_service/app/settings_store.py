"""Configurações administráveis do assistente (`ai_settings`), com validação e padrão seguro.

Só o administrador grava (rota de admin). O modelo nunca chega aqui: não há ferramenta
que altere configuração, permissão, instruções ou modelo.
"""
from __future__ import annotations

import time
from typing import Any

from . import db
from .redis_client import chave, redis

INSTRUCOES_PADRAO = (
    "Você é o assistente corporativo do time comercial e acadêmico da Eduit (polos Cruzeiro do Sul EAD). "
    "Responda em português do Brasil, de forma objetiva."
)

# chave -> (padrão, validador)
def _bool(v):
    if not isinstance(v, bool):
        raise ValueError("precisa ser verdadeiro/falso")
    return v


def _int(minimo, maximo):
    def f(v):
        if isinstance(v, bool) or not isinstance(v, int) or not (minimo <= v <= maximo):
            raise ValueError(f"precisa ser inteiro entre {minimo} e {maximo}")
        return v
    return f


def _texto(maximo):
    def f(v):
        if not isinstance(v, str) or len(v) > maximo:
            raise ValueError(f"texto de até {maximo} caracteres")
        return v.strip()
    return f


def _opcional_float(minimo, maximo):
    def f(v):
        if v is None or v == "":
            return None
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not (minimo <= float(v) <= maximo):
            raise ValueError(f"número entre {minimo} e {maximo}, ou vazio")
        return float(v)
    return f


def _escolha(*opcoes):
    def f(v):
        if v not in opcoes:
            raise ValueError("valor fora das opções: " + ", ".join(str(o) for o in opcoes))
        return v
    return f


DEFINICOES: dict[str, tuple[Any, Any]] = {
    "enabled": (False, _bool),
    "assistant_name": ("Assistente IA", _texto(60)),
    "model": ("", _texto(100)),
    "instructions": (INSTRUCOES_PADRAO, _texto(8000)),
    "max_output_tokens": (2000, _int(256, 32000)),
    "max_input_tokens": (40000, _int(2000, 200000)),
    "max_tool_calls": (8, _int(0, 30)),
    "max_tool_rounds": (5, _int(1, 10)),
    "temperature": (None, _opcional_float(0, 2)),
    "reasoning_effort": ("", _escolha("", "minimal", "low", "medium", "high")),
    "verbosity": ("", _escolha("", "low", "medium", "high")),
    "run_timeout_s": (120, _int(10, 600)),
    "history_messages": (12, _int(2, 60)),
    "summary_trigger_tokens": (12000, _int(2000, 100000)),
    "summary_model": ("", _texto(100)),
    "action_ttl_minutes": (15, _int(1, 120)),
    "rate_per_minute": (6, _int(1, 120)),
    "knowledge_top_k": (6, _int(1, 20)),
    "attachments_enabled": (False, _bool),
    "attachments_retention_days": (90, _int(1, 365)),
}

_local: dict = {"versao": None, "valores": None, "lido_em": 0.0}


async def _versao() -> str:
    try:
        return str(await redis().get(chave("settings", "versao")) or "0")
    except Exception:  # noqa: BLE001
        return "erro"


async def todas() -> dict[str, Any]:
    v = await _versao()
    agora = time.monotonic()
    if _local["valores"] is not None and v != "erro" and v == _local["versao"] and agora - _local["lido_em"] < 30:
        return dict(_local["valores"])
    valores = {k: padrao for k, (padrao, _) in DEFINICOES.items()}
    async with db.pool().acquire() as conn:
        for r in await conn.fetch("SELECT key, value FROM ai_settings"):
            if r["key"] in DEFINICOES:
                valores[r["key"]] = r["value"]
    _local.update(versao=v, valores=valores, lido_em=agora)
    return dict(valores)


def validar(mudancas: dict) -> dict:
    limpas = {}
    erros = {}
    for k, v in (mudancas or {}).items():
        if k not in DEFINICOES:
            erros[k] = "configuração desconhecida"
            continue
        try:
            limpas[k] = DEFINICOES[k][1](v)
        except ValueError as e:
            erros[k] = str(e)
    if erros:
        raise ValueError(erros)
    return limpas


async def gravar(mudancas: dict, por: int) -> dict:
    limpas = validar(mudancas)
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            for k, v in limpas.items():
                await conn.execute(
                    """INSERT INTO ai_settings (key, value, updated_by, updated_at) VALUES ($1, $2, $3, NOW())
                       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_by = EXCLUDED.updated_by,
                       updated_at = NOW()""",
                    k, v, por,
                )
    await redis().incr(chave("settings", "versao"))
    _local["valores"] = None
    return limpas
