"""Regras de comissão: escolha da regra vigente e cálculo.

Ordem: exceção explícita > prioridade > escopo mais específico. Empate no topo
é conflito (pendência). Sem regra aplicável é pendência, nunca comissão zero.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

from .normaliza import chave_texto

DIMENSOES = ("instituicao_codigo", "nivel", "modalidade", "curso", "polo", "categoria_comissao")
CRITERIOS = ("pagamento", "competencia")


@dataclass
class Resolucao:
    regra: dict | None
    motivo: str | None = None          # sem_regra | conflito | competencia_ausente
    candidatos: list = field(default_factory=list)


TODAS_RUBRICAS = "*"


def _norm_valor(v):
    """Texto ou lista de textos (qualquer um casa) → frozenset normalizado."""
    vals = v if isinstance(v, (list, tuple, set, frozenset)) else [v]
    return frozenset(chave_texto(x) for x in vals if str(x or "").strip())


def _norm_escopo(escopo: dict | None) -> dict:
    return {k: _norm_valor(v) for k, v in (escopo or {}).items() if k in DIMENSOES and _norm_valor(v)}


def especificidade(regra: dict) -> int:
    return len(_norm_escopo(regra.get("escopo")))


def _data_ref(regra: dict, ctx: dict) -> date | None:
    return ctx.get("data_pagamento") if regra.get("criterio_temporal", "pagamento") == "pagamento" else ctx.get("competencia")


def _vigente(regra: dict, d: date) -> bool:
    ini, fim = regra.get("vigencia_inicio"), regra.get("vigencia_fim")
    if ini is None and not regra.get("vigencia_desde_sempre"):
        return False
    return (ini is None or ini <= d) and (fim is None or d <= fim)


def casa_escopo(regra: dict, ctx: dict) -> bool:
    rub = {chave_texto(r) for r in regra.get("rubricas") or []}
    r_ctx = chave_texto(ctx.get("rubrica"))
    if not r_ctx or (TODAS_RUBRICAS not in rub and r_ctx not in rub):
        return False
    for k, v in _norm_escopo(regra.get("escopo")).items():
        if chave_texto(ctx.get(k)) not in v:
            return False
    return True


def _ordem(regra: dict) -> tuple:
    return (bool(regra.get("excecao")), int(regra.get("prioridade") or 0), especificidade(regra))


def resolver(regras: list[dict], ctx: dict) -> Resolucao:
    """ctx: rubrica, data_pagamento, competencia e as DIMENSOES da linha."""
    publicadas = [r for r in regras if r.get("status") == "publicada" and casa_escopo(r, ctx)]
    sem_data = [r for r in publicadas if _data_ref(r, ctx) is None]
    cands = [r for r in publicadas if _data_ref(r, ctx) is not None and _vigente(r, _data_ref(r, ctx))]
    if not cands:
        if sem_data:
            return Resolucao(None, "competencia_ausente", [r.get("id") for r in sem_data])
        return Resolucao(None, "sem_regra")
    cands.sort(key=_ordem, reverse=True)
    topo = [r for r in cands if _ordem(r) == _ordem(cands[0])]
    if len(topo) > 1:
        return Resolucao(None, "conflito", [r.get("id") for r in topo])
    return Resolucao(cands[0], None, [r.get("id") for r in cands])


def calcular(base_centavos: int | None, percentual) -> int | None:
    """Base elegível efetivamente recebida × percentual, arredondado ao centavo."""
    if base_centavos is None or percentual is None:
        return None
    v = Decimal(base_centavos) * Decimal(str(percentual)) / Decimal(100)
    return int(v.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _sobrepoe(a: dict, b: dict) -> bool:
    ai, af = a.get("vigencia_inicio") or (date.min if a.get("vigencia_desde_sempre") else None), a.get("vigencia_fim")
    bi, bf = b.get("vigencia_inicio") or (date.min if b.get("vigencia_desde_sempre") else None), b.get("vigencia_fim")
    if ai is None or bi is None:
        return False
    return ai <= (bf or date.max) and bi <= (af or date.max)


def _compativeis(a: dict, b: dict) -> bool:
    """Os dois escopos podem casar a mesma linha (nenhuma dimensão em comum com valor diferente)."""
    ea, eb = _norm_escopo(a.get("escopo")), _norm_escopo(b.get("escopo"))
    return all(ea[k] & eb[k] for k in ea.keys() & eb.keys())


def validar_publicacao(regra: dict, publicadas: list[dict]) -> list[str]:
    """Erros que impedem publicar. `publicadas` = regras publicadas de OUTRAS chaves."""
    erros = []
    try:
        p = Decimal(str(regra.get("percentual")))
        if p < 0 or p > 100:
            erros.append("Percentual fora de 0–100.")
    except Exception:
        erros.append("Percentual inválido.")
    if not regra.get("rubricas"):
        erros.append("Informe ao menos uma rubrica elegível (não se presume).")
    if regra.get("vigencia_desde_sempre") and regra.get("vigencia_inicio"):
        erros.append("Escolha início da vigência OU 'desde sempre', não os dois.")
    elif not regra.get("vigencia_inicio") and not regra.get("vigencia_desde_sempre"):
        erros.append("Informe o início da vigência ou marque 'desde sempre' (não há vigência presumida).")
    fim = regra.get("vigencia_fim")
    if fim and regra.get("vigencia_inicio") and fim < regra["vigencia_inicio"]:
        erros.append("Fim da vigência antes do início.")
    if regra.get("criterio_temporal") not in CRITERIOS:
        erros.append("Critério temporal deve ser pagamento ou competência.")
    rub = {chave_texto(r) for r in regra.get("rubricas") or []}
    for o in publicadas:
        if o.get("chave") == regra.get("chave"):
            continue
        if _ordem(o) != _ordem(regra) or not _compativeis(o, regra):
            continue
        rub_o = {chave_texto(r) for r in o.get("rubricas") or []}
        if (rub & rub_o or TODAS_RUBRICAS in rub | rub_o) and _sobrepoe(o, regra):
            erros.append(f"Conflito com a regra '{o.get('nome')}' (mesmo escopo, rubrica, prioridade e vigência sobreposta).")
    return erros
