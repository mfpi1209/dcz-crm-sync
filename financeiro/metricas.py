"""Motor de métricas (puro). Toda resposta segue o mesmo contrato:

{nome, valor (ou None), unidade, numerador, denominador, status, motivo, cobertura, ...}

Regras: denominador zero/ausente, custo ausente ou lacuna de cobertura → valor None
com motivo; nunca zero nem infinito. Agregação = razão das somas.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal

from . import MOTOR_VERSAO
from .normaliza import soma_meses

UN_BRL = "BRL"
UN_RAZAO = "razao"
UN_PCT = "percentual"
UN_MES = "mes"


def _q(v: Decimal, casas: str) -> Decimal:
    return v.quantize(Decimal(casas), rounding=ROUND_HALF_UP)


def res(nome, valor=None, unidade=UN_BRL, numerador=None, denominador=None, motivo=None,
        cobertura="validado", status=None, **extra) -> dict:
    if status is None:
        status = "ok" if valor is not None else "indisponivel"
    return {"nome": nome, "valor": valor, "unidade": unidade, "numerador": numerador,
            "denominador": denominador, "status": status, "motivo": motivo,
            "cobertura": cobertura if valor is not None or status != "indisponivel" else "indisponivel",
            "motor_versao": MOTOR_VERSAO, **extra}


def confianca(coberturas: list[str | None]) -> str:
    """validado = todas as fontes essenciais completas; indisponível = alguma ausente/desconhecida."""
    if not coberturas or any(c in (None, "ausente", "indisponivel") for c in coberturas):
        return "indisponivel"
    return "validado" if all(c in ("completo", "validado") for c in coberturas) else "parcial"


def razao(nome, num, den, unidade=UN_RAZAO, cobertura="validado", motivo_num="numerador indisponível", **extra):
    if cobertura == "indisponivel":
        return res(nome, None, unidade, num, den, "cobertura insuficiente das fontes", **extra)
    if num is None:
        return res(nome, None, unidade, num, den, motivo_num, **extra)
    if not den:
        return res(nome, None, unidade, num, den, "denominador zero ou ausente", **extra)
    if unidade == UN_BRL:  # numerador em centavos → reais por unidade do denominador
        v = _q(Decimal(num) / Decimal(den) / 100, "0.01")
    elif unidade == UN_PCT:
        v = _q(Decimal(num) * 100 / Decimal(den), "0.01")
    else:
        v = _q(Decimal(num) / Decimal(den), "0.0001")
    return res(nome, v, unidade, num, den, None, cobertura, **extra)


def agregar(nome, partes: list[tuple], unidade=UN_RAZAO, cobertura="validado"):
    """Razão das somas (nunca média de percentuais)."""
    if any(n is None for n, _ in partes):
        return res(nome, None, unidade, None, None, "alguma parte sem numerador")
    return razao(nome, sum(n for n, _ in partes), sum(d or 0 for _, d in partes), unidade, cobertura)


# ── CAC ─────────────────────────────────────────────────────────────────────
def cac_midia(custo_midia, matr_midia, cobertura="validado"):
    return razao("cac_midia", custo_midia, matr_midia, UN_BRL, cobertura, "custo de mídia não informado")


def custo_midia_por_matricula(custo_midia, matr_validas, cobertura="validado"):
    return razao("custo_midia_por_matricula_total", custo_midia, matr_validas, UN_BRL, cobertura,
                 "custo de mídia não informado")


def cac_completo(midia, diretos, indiretos, matr_validas, cobertura="validado"):
    faltam = [n for n, v in (("mídia", midia), ("custos diretos", diretos), ("indiretos rateados", indiretos)) if v is None]
    if faltam:
        return res("cac_completo", None, UN_BRL, None, matr_validas,
                   "componente não configurado: " + ", ".join(faltam))
    return razao("cac_completo", midia + diretos + indiretos, matr_validas, UN_BRL, cobertura,
                 componentes={"midia": midia, "diretos": diretos, "indiretos": indiretos})


# ── LTV, margem e payback ───────────────────────────────────────────────────
def _lacuna(serie):
    return next((i for i, v in enumerate(serie) if v is None), None)


def ltv_bruto(repasses_por_mes: list, n_matr, cobertura="validado"):
    """Repasse efetivo acumulado da coorte / matrículas originais. Lacuna → só o observado."""
    i = _lacuna(repasses_por_mes)
    if i is not None:
        conhecido = sum(v for v in repasses_por_mes if v is not None)
        return res("ltv_bruto_realizado", None, UN_BRL, None, n_matr, f"lacuna de cobertura em M{i}",
                   observado_conhecido_centavos=conhecido, meses=len(repasses_por_mes))
    return razao("ltv_bruto_realizado", sum(repasses_por_mes), n_matr, UN_BRL, cobertura,
                 meses=len(repasses_por_mes))


def ltv_contribuicao(repasses_por_mes: list, custos_rec_por_mes: list, n_matr, cobertura="validado"):
    if _lacuna(custos_rec_por_mes) is not None or len(custos_rec_por_mes) != len(repasses_por_mes):
        return res("ltv_contribuicao_realizado", None, UN_BRL, None, n_matr, "custos recorrentes não informados")
    b = ltv_bruto(repasses_por_mes, n_matr, cobertura)
    if b["valor"] is None:
        return {**b, "nome": "ltv_contribuicao_realizado"}
    return razao("ltv_contribuicao_realizado", sum(repasses_por_mes) - sum(custos_rec_por_mes), n_matr, UN_BRL,
                 cobertura, meses=len(repasses_por_mes))


def ltv_cac(ltv_res: dict, cac_res: dict):
    if ltv_res.get("valor") is None or cac_res.get("valor") is None:
        return res("ltv_cac", None, UN_RAZAO, motivo="LTV ou CAC indisponível")
    if cac_res["valor"] <= 0:
        return res("ltv_cac", None, UN_RAZAO, motivo="CAC não positivo")
    v = _q(Decimal(ltv_res["valor"]) / Decimal(cac_res["valor"]), "0.0001")
    return res("ltv_cac", v, UN_RAZAO, ltv_res["valor"], cac_res["valor"],
               cobertura=confianca([ltv_res["cobertura"], cac_res["cobertura"]]))


def payback(repasses_por_mes: list, custo_aquisicao, custos_rec_por_mes: list | None = None, cobertura="validado"):
    """Primeiro M+n em que o acumulado recebido (menos manutenção, se informada) alcança o custo.

    custos_rec_por_mes=None → payback BRUTO (sinalizado no nome).
    """
    nome = "payback_bruto_caixa" if custos_rec_por_mes is None else "payback_contribuicao_caixa"
    if custo_aquisicao is None:
        return res(nome, None, UN_MES, motivo="custo de aquisição indisponível", status="indeterminado")
    if cobertura == "indisponivel":
        return res(nome, None, UN_MES, None, custo_aquisicao, "cobertura de entradas/custos incompleta",
                   status="indeterminado")
    acum = 0
    serie = []
    for i, rep in enumerate(repasses_por_mes):
        custo = 0 if custos_rec_por_mes is None else (custos_rec_por_mes[i] if i < len(custos_rec_por_mes) else None)
        if rep is None or custo is None:
            return res(nome, None, UN_MES, acum if serie else None, custo_aquisicao, f"lacuna em M{i}",
                       status="indeterminado", acumulado=serie)
        acum += rep - custo
        serie.append(acum)
        if acum >= custo_aquisicao:
            return res(nome, i, UN_MES, acum, custo_aquisicao, cobertura=cobertura, acumulado=serie)
    return res(nome, None, UN_MES, acum, custo_aquisicao, f"não alcançado até M{len(serie) - 1}",
               status="nao_alcancado", acumulado=serie)


def margem_contribuicao(receita, custos_variaveis, cobertura="validado"):
    if receita is None or custos_variaveis is None:
        return res("margem_contribuicao", None, motivo="receita ou custos variáveis indisponíveis")
    m = receita - custos_variaveis
    pct = _q(Decimal(m) * 100 / Decimal(receita), "0.01") if receita > 0 else None
    return res("margem_contribuicao", _q(Decimal(m) / 100, "0.01"), UN_BRL, m, receita, cobertura=cobertura, percentual=pct)


def resultado_apos_aquisicao(contribuicao, custo_aquisicao, cobertura="validado"):
    if contribuicao is None or custo_aquisicao is None:
        return res("resultado_apos_aquisicao", None, motivo="contribuição ou custo indisponível")
    return res("resultado_apos_aquisicao", _q(Decimal(contribuicao - custo_aquisicao) / 100, "0.01"), UN_BRL,
               contribuicao, custo_aquisicao, cobertura=cobertura, observacao="não é lucro líquido")


# ── Maturidade e permanência ────────────────────────────────────────────────
def fim_do_mes(m: date) -> date:
    return soma_meses(m, 1) - timedelta(days=1)


def atingiu(coorte_m0: date, n: int, data_corte: date) -> bool:
    return fim_do_mes(soma_meses(coorte_m0, n)) <= data_corte


_ESTADO = {"ativa": "ativo", "reativada": "ativo", "trancada": "inativo", "cancelada": "inativo",
           "transferida": "inativo", "concluida": "concluido"}


def estado_academico(eventos: list[tuple[date, str]], data_ref: date) -> str:
    validos = sorted((d, t) for d, t in eventos if d <= data_ref)
    return _ESTADO.get(validos[-1][1], "desconhecido") if validos else "desconhecido"


def permanencia_academica(estados: list[str], coorte_m0: date, n: int, data_corte: date):
    """estados: um por matrícula da coorte em M+n (ativo|inativo|concluido|desconhecido)."""
    base = len(estados)
    if not atingiu(coorte_m0, n, data_corte):
        return res(f"permanencia_academica_M{n}", None, UN_PCT, None, base, "coorte não atingiu", status="nao_atingiu")
    c = {k: estados.count(k) for k in ("ativo", "inativo", "concluido", "desconhecido")}
    cob = "validado" if c["desconhecido"] == 0 else ("parcial" if c["desconhecido"] < base else "indisponivel")
    r = razao(f"permanencia_academica_M{n}", c["ativo"], c["ativo"] + c["inativo"], UN_PCT, cob, **{"contagens": c})
    r["persistencia_base_inicial"] = _q(Decimal(c["ativo"]) * 100 / base, "0.01") if base else None
    return r


def permanencia_financeira(obrig: list[dict | None], coorte_m0: date, n: int, data_corte: date):
    """obrig: por matrícula, {'esperada': bool, 'paga': 'total'|'parcial'|None} ou None (sem base de cobrança)."""
    nome = f"permanencia_financeira_M{n}"
    if not atingiu(coorte_m0, n, data_corte):
        return res(nome, None, UN_PCT, motivo="coorte não atingiu", status="nao_atingiu")
    conhecidas = [o for o in (obrig or []) if o is not None]
    if not conhecidas:
        return res(nome, None, UN_PCT, motivo="sem base de cobrança (obrigação esperada desconhecida)")
    esperadas = [o for o in conhecidas if o.get("esperada")]
    total = sum(1 for o in esperadas if o.get("paga") == "total")
    parcial = sum(1 for o in esperadas if o.get("paga") == "parcial")
    sem_base = len(obrig) - len(conhecidas)   # matrícula sem turma/1º pagamento: fica fora da base, e a cobertura diz
    return razao(nome, total, len(esperadas), UN_PCT, "parcial" if sem_base else "validado",
                 pagas_parcialmente=parcial, sem_base_de_cobranca=sem_base)


def pagantes_observados(n_pagantes, base_coorte, coorte_m0: date, n: int, data_corte: date, cobertura: str | None):
    nome = f"pagantes_observados_M{n}"
    if not atingiu(coorte_m0, n, data_corte):
        return res(nome, None, UN_PCT, None, base_coorte, "coorte não atingiu", status="nao_atingiu")
    if cobertura in (None, "ausente"):
        return res(nome, None, UN_PCT, None, base_coorte, "sem cobertura da fonte na competência", status="sem_cobertura")
    cob = "validado" if cobertura == "completo" else "parcial"
    return razao(nome, n_pagantes, base_coorte, UN_PCT, cob, observacao="não é retenção definitiva")


def inadimplencia(cobrancas: list[dict], data_ref: date):
    """cobrancas: {vencimento, valor_devido, pago}. Sem cobrança/vencimento/valor devido → indisponível."""
    if not cobrancas:
        return res("inadimplencia", None, UN_PCT, motivo="sem base de cobrança e vencimento")
    if any(c.get("vencimento") is None or c.get("valor_devido") is None for c in cobrancas):
        return res("inadimplencia", None, UN_PCT, motivo="cobrança sem vencimento ou valor devido")
    venc = [c for c in cobrancas if c["vencimento"] < data_ref]
    devido = sum(c["valor_devido"] for c in venc)
    aberto = sum(max(c["valor_devido"] - (c.get("pago") or 0), 0) for c in venc)
    return razao("inadimplencia", aberto, devido, UN_PCT)


def meses_pagos(meses: dict, estado_final: dict, ids: list, cobertura: str = "validado") -> dict:
    """Regra de 08/12/2026: quem saiu (transferido/sumido do SIAA, cancelado, trancado) conta os meses
    que pagou; quem saiu sem nunca pagar é evasão sem pagamento (zero meses, nunca gerou valor).

    meses: matrícula → nº de meses com comissão reportada > 0; estado_final: matrícula → estado na data de corte.
    """
    n = len(ids)
    pagos = [meses.get(i, 0) for i in ids]
    saiu = [i for i in ids if estado_final.get(i) == "inativo"]
    saiu_sem = [i for i in saiu if not meses.get(i)]
    dist = {}
    for q in pagos:
        dist[q] = dist.get(q, 0) + 1
    return {
        "meses_pagos_medio": razao("meses_pagos_medio", sum(pagos), n, UN_RAZAO, cobertura,
                                   distribuicao={str(k): v for k, v in sorted(dist.items())}),
        "evasao_sem_pagamento": razao("evasao_sem_pagamento", len(saiu_sem), n, UN_PCT, cobertura,
                                      saidas=len(saiu), saidas_com_pagamento=len(saiu) - len(saiu_sem),
                                      observacao="saiu (transferido/cancelado/trancado) sem nenhum mês pago"),
        "nunca_pagaram": razao("nunca_pagaram", sum(1 for q in pagos if q == 0), n, UN_PCT, cobertura),
    }
