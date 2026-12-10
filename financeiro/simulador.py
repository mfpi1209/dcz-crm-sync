"""Etapa 6 — simulador e projeções financeiras (puro, sem banco).

Tudo aqui é PROJEÇÃO a partir de premissas: nada substitui o realizado do motor (`metricas.py`).
- Premissa ausente nunca vira zero: o que depende dela sai None com o motivo (`faltam`).
- LTV, CAC, payback, margem e resultado reutilizam as funções do motor sobre uma coorte de
  referência de 100 matrículas (as mesmas fórmulas do realizado, aplicadas à série projetada).
- Dinheiro em centavos (Decimal internamente, arredondado ao centavo por mês na saída);
  a saída leva os valores em reais (texto decimal), sem conta no front.

Premissas (chaves planas; dinheiro em reais como o usuário digita):
  inicio (AAAA-MM), horizonte_meses (1–60), modo_aquisicao (investimento | matriculas),
  investimento_midia_mensal, matriculas_mes, cac_midia, custos_aquisicao_fixos_mensal,
  meses_captacao, sazonalidade_pct (12 valores, jan..dez), segmentos [{nome, participacao_pct,
  mensalidade, comissao_pct}], curva_pagantes_pct [M0, M1, ...], retencao_mensal_apos_pct,
  duracao_meses, custo_recorrente_por_aluno_mes, custos_recorrentes_fixos_mes, prazo_repasse_meses,
  meta_ltv_cac_min, meta_payback_max_meses, meta_margem_min_pct,
  cenario_conservador / cenario_otimista {cac_pct, permanencia_pp, mensalidade_pct, volume_pct}.
"""
from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from . import MOTOR_VERSAO
from . import metricas as mt
from .normaliza import mes_str, soma_meses, valor_centavos

SIM_VERSAO = "fin-sim-1.0"
NATUREZA = "projecao"
BASE = 100                                    # coorte de referência para as métricas unitárias
D0, D1, D100 = Decimal(0), Decimal(1), Decimal(100)
SENSIBILIDADE_PP = (-10, -5, 0, 5, 10)
PADRAO_CENARIOS = {
    "conservador": {"cac_pct": "20", "permanencia_pp": "-5", "mensalidade_pct": "0", "volume_pct": "-10"},
    "otimista": {"cac_pct": "-10", "permanencia_pp": "3", "mensalidade_pct": "0", "volume_pct": "10"},
}
AJUSTE_NEUTRO = {"cac_pct": D0, "permanencia_pp": D0, "mensalidade_pct": D0, "volume_pct": D0}
ROTULOS = {
    "investimento_midia_mensal": "investimento mensal em mídia", "matriculas_mes": "matrículas por mês",
    "cac_midia": "CAC de mídia", "custos_aquisicao_fixos_mensal": "custos fixos de aquisição",
    "segmentos": "mix de modalidades (participação, mensalidade e comissão)",
    "curva_pagantes_pct": "curva de permanência (pagantes)", "duracao_meses": "duração do curso",
    "retencao_mensal_apos_pct": "retenção mensal após a curva", "custo_recorrente_por_aluno_mes": "custo recorrente por aluno",
    "custos_recorrentes_fixos_mes": "custos recorrentes fixos", "prazo_repasse_meses": "prazo de repasse",
}


# ── leitura das premissas ───────────────────────────────────────────────────
def _num(v, campo: str, minimo=None, maximo=None) -> Decimal | None:
    if v is None or (isinstance(v, str) and not v.strip()):
        return None
    if isinstance(v, bool):
        raise ValueError(f"{campo}: valor inválido")
    if isinstance(v, (int, float, Decimal)):
        d = Decimal(str(v))
    else:
        s = str(v).strip().replace("%", "").replace(" ", "")
        if "," in s:
            s = s.replace(".", "").replace(",", ".")
        try:
            d = Decimal(s)
        except InvalidOperation as e:
            raise ValueError(f"{campo}: número inválido ({v!r})") from e
    if (minimo is not None and d < minimo) or (maximo is not None and d > maximo):
        raise ValueError(f"{campo}: fora do intervalo permitido")
    return d


def _int(v, campo, minimo=None, maximo=None) -> int | None:
    d = _num(v, campo, minimo, maximo)
    if d is None:
        return None
    if d != d.to_integral_value():
        raise ValueError(f"{campo}: use um número inteiro")
    return int(d)


def _brl(v, campo) -> Decimal | None:
    try:
        c = valor_centavos(v)
    except ValueError as e:
        raise ValueError(f"{campo}: valor inválido") from e
    if c is not None and c < 0:
        raise ValueError(f"{campo}: valor negativo")
    return None if c is None else Decimal(c)


def normalizar(p: dict) -> dict:
    """Premissas digitadas → tipadas (dinheiro em centavos Decimal). Valor inválido → ValueError;
    valor ausente → None (o cálculo que depende dele sai indisponível)."""
    g = p.get
    inicio = mes_str(g("inicio"))
    if not inicio:
        raise ValueError("Informe o mês inicial da simulação (AAAA-MM).")
    h = _int(g("horizonte_meses"), "horizonte", 1, 60)
    if h is None:
        raise ValueError("Informe o horizonte (1 a 60 meses).")
    modo = g("modo_aquisicao") or "investimento"
    if modo not in ("investimento", "matriculas"):
        raise ValueError("Modo de aquisição deve ser 'investimento' ou 'matriculas'.")
    saz = g("sazonalidade_pct")
    if saz:
        if len(saz) != 12:
            raise ValueError("Sazonalidade precisa de 12 valores (jan a dez).")
        saz = [_num(x, "sazonalidade", D0, Decimal(1000)) for x in saz]
        if any(x is None for x in saz):
            raise ValueError("Sazonalidade: preencha os 12 meses ou deixe todos em branco.")
    segs = []
    for s in g("segmentos") or []:
        if not any(str(s.get(k) or "").strip() for k in ("nome", "participacao_pct", "mensalidade", "comissao_pct")):
            continue
        nome = str(s.get("nome") or "").strip()
        if not nome:
            raise ValueError("Segmento sem nome.")
        segs.append({"nome": nome, "participacao_pct": _num(s.get("participacao_pct"), f"participação de {nome}", D0, D100),
                     "mensalidade": _brl(s.get("mensalidade"), f"mensalidade de {nome}"),
                     "comissao_pct": _num(s.get("comissao_pct"), f"comissão de {nome}", D0, D100)})
    parts = [s["participacao_pct"] for s in segs]
    if segs and all(x is not None for x in parts) and abs(sum(parts) - D100) > Decimal("0.01"):
        raise ValueError(f"A participação dos segmentos soma {sum(parts)}%: precisa somar 100%.")
    curva = [_num(x, "curva de permanência", D0, D100) for x in (g("curva_pagantes_pct") or [])]
    while curva and curva[-1] is None:
        curva.pop()
    if any(x is None for x in curva):
        raise ValueError("Curva de permanência com mês em branco no meio.")
    cen = {}
    for k, padrao in PADRAO_CENARIOS.items():
        bruto = {**padrao, **{a: b for a, b in (g(f"cenario_{k}") or {}).items() if str(b).strip() != ""}}
        cen[k] = {a: _num(bruto.get(a), f"cenário {k}: {a}", Decimal(-100), Decimal(500)) or D0 for a in AJUSTE_NEUTRO}
    out = {
        "inicio": inicio, "horizonte_meses": h, "modo_aquisicao": modo,
        "investimento_midia_mensal": _brl(g("investimento_midia_mensal"), "investimento mensal em mídia"),
        "matriculas_mes": _num(g("matriculas_mes"), "matrículas por mês", D0),
        "cac_midia": _brl(g("cac_midia"), "CAC de mídia"),
        "custos_aquisicao_fixos_mensal": _brl(g("custos_aquisicao_fixos_mensal"), "custos fixos de aquisição"),
        "meses_captacao": _int(g("meses_captacao"), "meses de captação", 0, 60),
        "sazonalidade_pct": saz or None,
        "segmentos": segs,
        "curva_pagantes_pct": curva,
        "retencao_mensal_apos_pct": _num(g("retencao_mensal_apos_pct"), "retenção mensal após a curva", D0, D100),
        "duracao_meses": _int(g("duracao_meses"), "duração do curso", 1, 120),
        "custo_recorrente_por_aluno_mes": _brl(g("custo_recorrente_por_aluno_mes"), "custo recorrente por aluno"),
        "custos_recorrentes_fixos_mes": _brl(g("custos_recorrentes_fixos_mes"), "custos recorrentes fixos"),
        "prazo_repasse_meses": _int(g("prazo_repasse_meses"), "prazo de repasse", 0, 24),
        "meta_ltv_cac_min": _num(g("meta_ltv_cac_min"), "meta de LTV/CAC", Decimal("0.01")),
        "meta_payback_max_meses": _int(g("meta_payback_max_meses"), "meta de payback", 0, 120),
        "meta_margem_min_pct": _num(g("meta_margem_min_pct"), "meta de margem", Decimal(-100), Decimal("99.99")),
        "cenarios": cen,
    }
    if out["meses_captacao"] is None:
        out["meses_captacao"] = h            # padrão documentado: capta em todos os meses do horizonte
    return out


# ── blocos de cálculo (None propaga) ───────────────────────────────────────
def _todos(*v):
    return all(x is not None for x in v)


def _cent(v: Decimal | None) -> int | None:
    return None if v is None else int(v.quantize(D1, rounding=ROUND_HALF_UP))


def _reais(v) -> Decimal | None:
    return None if v is None else (Decimal(v) / D100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _qtd(v: Decimal | None) -> Decimal | None:
    return None if v is None else v.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def curva(P: dict, pp: Decimal = D0) -> tuple[list[Decimal] | None, str | None]:
    """% da coorte pagando em M0..M(duração-1). Após a curva informada aplica a retenção mensal;
    o ajuste em pontos percentuais vale de M1 em diante (limitado a 0–100)."""
    c, dur, ret = P["curva_pagantes_pct"], P["duracao_meses"], P["retencao_mensal_apos_pct"]
    if not c:
        return None, "curva de permanência não informada"
    if dur is None:
        return None, "duração do curso não informada"
    base = []
    for n in range(dur):
        if n < len(c):
            base.append(c[n])
        elif ret is None:
            return None, f"permanência após M{len(c) - 1} não informada (retenção mensal após a curva)"
        else:
            base.append(base[-1] * ret / D100)
    return [v if n == 0 else min(D100, max(D0, v + pp)) for n, v in enumerate(base)], None


def ticket(P: dict, ajuste_mens: Decimal = D0, segmento: str | None = None) -> tuple[Decimal | None, str | None]:
    """Comissão da Eduit por aluno pagante por mês (centavos) = Σ participação × mensalidade × comissão."""
    segs = P["segmentos"]
    if segmento:
        segs = [{**s, "participacao_pct": D100} for s in segs if s["nome"] == segmento]
        if not segs:
            return None, f"segmento '{segmento}' não está no mix"
    if not segs:
        return None, "mix de modalidades não informado"
    falta = [s["nome"] for s in segs if not _todos(s["participacao_pct"], s["mensalidade"], s["comissao_pct"])]
    if falta:
        return None, "segmento incompleto: " + ", ".join(falta)
    fator = D1 + ajuste_mens / D100
    return sum(s["participacao_pct"] / D100 * s["mensalidade"] * fator * s["comissao_pct"] / D100 for s in segs), None


def _volume(P: dict, t: int, aj: dict) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
    """(matrículas, investimento em mídia, CAC de mídia) do mês t."""
    cac = None if P["cac_midia"] is None else P["cac_midia"] * (D1 + aj["cac_pct"] / D100)
    if t >= P["meses_captacao"]:
        return D0, D0, cac                   # fora da captação: não há aquisição (zero real, não ausência)
    saz = P["sazonalidade_pct"]
    s = D1 if not saz else saz[soma_meses(P["inicio"], t).month - 1] / D100
    vol = D1 + aj["volume_pct"] / D100
    if P["modo_aquisicao"] == "investimento":
        inv = None if P["investimento_midia_mensal"] is None else P["investimento_midia_mensal"] * vol * s
        mats = inv / cac if _todos(inv, cac) and cac > 0 else None
    else:
        mats = None if P["matriculas_mes"] is None else P["matriculas_mes"] * vol * s
        inv = mats * cac if _todos(mats, cac) else None
    return mats, inv, cac


def _faltam(P: dict) -> list[str]:
    f = []
    if P["cac_midia"] is None:
        f.append("cac_midia")
    if P["modo_aquisicao"] == "investimento" and P["investimento_midia_mensal"] is None:
        f.append("investimento_midia_mensal")
    if P["modo_aquisicao"] == "matriculas" and P["matriculas_mes"] is None:
        f.append("matriculas_mes")
    for k in ("custos_aquisicao_fixos_mensal", "custo_recorrente_por_aluno_mes", "custos_recorrentes_fixos_mes",
              "prazo_repasse_meses", "duracao_meses"):
        if P[k] is None:
            f.append(k)
    if not P["curva_pagantes_pct"]:
        f.append("curva_pagantes_pct")
    elif P["duracao_meses"] and P["duracao_meses"] > len(P["curva_pagantes_pct"]) and P["retencao_mensal_apos_pct"] is None:
        f.append("retencao_mensal_apos_pct")
    if ticket(P)[0] is None:
        f.append("segmentos")
    return f


def _proj(r: dict) -> dict:
    """Marca a métrica do motor como projeção (nunca 'validado')."""
    return {**r, "natureza": NATUREZA, "cobertura": NATUREZA if r.get("valor") is not None else r.get("cobertura")}


# ── coorte de referência (métricas unitárias com as fórmulas do motor) ─────
def unitario(P: dict, aj: dict | None = None, segmento: str | None = None, cac_override: Decimal | None = None,
             sem_fixos: bool = False) -> dict:
    aj = aj or AJUSTE_NEUTRO
    cv, m_cv = curva(P, aj["permanencia_pp"])
    tk, m_tk = ticket(P, aj["mensalidade_pct"], segmento)
    prazo, custo_al = P["prazo_repasse_meses"], P["custo_recorrente_por_aluno_mes"]
    mats0, _, cac = _volume({**P, "meses_captacao": max(P["meses_captacao"], 1), "sazonalidade_pct": None}, 0, aj)
    if cac_override is not None:
        cac = cac_override
    reps = recs = None
    linhas = []
    if _todos(cv, tk, prazo):
        L = len(cv) + prazo
        com = [BASE * cv[n] / D100 * tk for n in range(len(cv))]
        reps = [_cent(com[n - prazo]) if 0 <= n - prazo < len(com) else 0 for n in range(L)]
        if custo_al is not None:
            recs = [_cent(BASE * cv[n] / D100 * custo_al) if n < len(cv) else 0 for n in range(L)]
        acum = 0
        for n in range(L):
            if recs is not None:
                acum += reps[n] - recs[n]
            linhas.append({"mes": f"M{n}", "pagantes_pct": _qtd(cv[n]) if n < len(cv) else D0,
                           "comissao": _reais(_cent(com[n]) if n < len(com) else 0), "repasse_caixa": _reais(reps[n]),
                           "custo_recorrente": _reais(recs[n]) if recs else None,
                           "contribuicao_acumulada_caixa": _reais(acum) if recs is not None else None})
    motivo = m_cv or m_tk or (None if prazo is not None else "prazo de repasse não informado")
    midia_c = None if cac is None else _cent(cac * BASE)
    fixo_por_mat = None
    if sem_fixos:
        fixo_por_mat = D0
    elif P["custos_aquisicao_fixos_mensal"] is not None and mats0:
        fixo_por_mat = P["custos_aquisicao_fixos_mensal"] / mats0
    elif P["custos_aquisicao_fixos_mensal"] == D0:
        fixo_por_mat = D0
    diretos = None if fixo_por_mat is None else _cent(fixo_por_mat * BASE)
    cac_m = mt.cac_midia(midia_c, BASE, NATUREZA)
    cac_c = mt.cac_completo(midia_c, diretos, 0, BASE, NATUREZA)   # fixos de aquisição entram como diretos
    if reps is None:
        vazio = mt.res("ltv_bruto_projetado", None, mt.UN_BRL, None, BASE, motivo)
        ind = {"ltv_bruto": vazio, "ltv_contribuicao": {**vazio, "nome": "ltv_contribuicao_projetado"}}
    else:
        ind = {"ltv_bruto": {**mt.ltv_bruto(reps, BASE, NATUREZA), "nome": "ltv_bruto_projetado"},
               "ltv_contribuicao": {**mt.ltv_contribuicao(reps, recs or [None], BASE, NATUREZA),
                                    "nome": "ltv_contribuicao_projetado"}}
    custo_aq = cac_c["numerador"] if cac_c["valor"] is not None else None
    ind["cac_midia"] = cac_m
    ind["cac_completo"] = cac_c
    ind["ltv_cac"] = mt.ltv_cac(ind["ltv_contribuicao"], cac_c)
    ind["payback_contribuicao"] = (mt.payback(reps, custo_aq, recs, NATUREZA) if reps is not None and recs is not None
                                   else mt.res("payback_contribuicao_caixa", None, mt.UN_MES,
                                               motivo=motivo or "custo recorrente por aluno não informado",
                                               status="indeterminado"))
    ind["payback_bruto"] = (mt.payback(reps, custo_aq, None, NATUREZA) if reps is not None
                            else mt.res("payback_bruto_caixa", None, mt.UN_MES, motivo=motivo, status="indeterminado"))
    # margem e resultado POR MATRÍCULA (vida útil), para comparar com o CAC
    receita = _cent(Decimal(sum(reps)) / BASE) if reps is not None else None
    custos = _cent(Decimal(sum(recs)) / BASE) if recs is not None else None
    aq_m = _cent(Decimal(custo_aq) / BASE) if custo_aq is not None else None
    ind["margem_contribuicao"] = {**mt.margem_contribuicao(receita, custos), "observacao": "por matrícula, vida útil"}
    ind["resultado_apos_aquisicao"] = {**mt.resultado_apos_aquisicao(
        receita - custos if _todos(receita, custos) else None, aq_m), "observacao": "por matrícula; não é lucro líquido"}
    ind = {k: _proj(v) for k, v in ind.items()}
    return {"base_matriculas": BASE, "curva": linhas, "indicadores": ind, "repasses": reps, "custos_rec": recs,
            "custo_aquisicao_centavos": custo_aq, "motivo": motivo}


def cac_maximo(P: dict, u: dict) -> dict:
    """Maior CAC completo que ainda cumpre cada meta (LTV/CAC mínimo, payback máximo, margem mínima)."""
    ltv_c = u["indicadores"]["ltv_contribuicao"]
    num_ltv = ltv_c["numerador"] if ltv_c["valor"] is not None else None
    out = {}

    def lim(nome, num, motivo, **extra):
        r = mt.razao(nome, num, BASE, mt.UN_BRL, NATUREZA, motivo, **extra)
        return _proj(r)

    meta = P["meta_ltv_cac_min"]
    out["por_ltv_cac"] = (lim("cac_maximo_por_ltv_cac", _cent(Decimal(num_ltv) / meta) if num_ltv is not None else None,
                              "LTV de contribuição indisponível", meta=meta) if meta is not None
                          else _proj(mt.res("cac_maximo_por_ltv_cac", None, motivo="meta de LTV/CAC não informada")))
    pb = P["meta_payback_max_meses"]
    if pb is None:
        out["por_payback"] = _proj(mt.res("cac_maximo_por_payback", None, motivo="meta de payback não informada"))
    elif u["repasses"] is None or u["custos_rec"] is None:
        out["por_payback"] = _proj(mt.res("cac_maximo_por_payback", None, motivo=u["motivo"] or "custo recorrente não informado"))
    else:
        acum, melhor = 0, None
        for n in range(min(pb + 1, len(u["repasses"]))):
            acum += u["repasses"][n] - u["custos_rec"][n]
            melhor = acum if melhor is None else max(melhor, acum)
        out["por_payback"] = lim("cac_maximo_por_payback", max(melhor or 0, 0), None, meta=pb)
    mg = P["meta_margem_min_pct"]
    out["por_margem"] = (lim("cac_maximo_por_margem", _cent(Decimal(num_ltv) * (D1 - mg / D100)) if num_ltv is not None else None,
                             "LTV de contribuição indisponível", meta=mg) if mg is not None
                         else _proj(mt.res("cac_maximo_por_margem", None, motivo="meta de margem não informada")))
    informadas = [k for k, m in (("por_ltv_cac", meta), ("por_payback", pb), ("por_margem", mg)) if m is not None]
    sem_valor = [k for k in informadas if out[k]["valor"] is None]
    if not informadas or sem_valor:
        motivo = ("nenhuma meta informada" if not informadas
                  else "não calculável: " + "; ".join(out[k]["motivo"] or k for k in sem_valor))
        out["cac_maximo"] = _proj(mt.res("cac_maximo", None, motivo=motivo))
        out["restricao"] = None
    else:
        k = min(informadas, key=lambda k_: out[k_]["valor"])
        out["cac_maximo"] = {**out[k], "nome": "cac_maximo"}
        out["restricao"] = k
    cac_c = u["indicadores"]["cac_completo"]
    out["folga"] = (_proj(mt.res("folga_cac", out["cac_maximo"]["valor"] - cac_c["valor"], mt.UN_BRL,
                                 observacao="CAC máximo − CAC completo projetado"))
                    if _todos(out["cac_maximo"]["valor"], cac_c["valor"])
                    else _proj(mt.res("folga_cac", None, motivo="CAC máximo ou CAC completo indisponível")))
    return out


# ── projeção mensal do portfólio ───────────────────────────────────────────
def projecao(P: dict, aj: dict | None = None) -> dict:
    aj = aj or AJUSTE_NEUTRO
    h, prazo = P["horizonte_meses"], P["prazo_repasse_meses"]
    cv, _ = curva(P, aj["permanencia_pp"])
    tk, _ = ticket(P, aj["mensalidade_pct"])
    vols = [_volume(P, t, aj) for t in range(h)]
    mats = [v[0] for v in vols]
    meses, com, acum, conhecido = [], [], 0, True
    for t in range(h):
        if cv is None or any(m is None for m in mats[:t + 1]):
            pag = None
        else:
            pag = sum(mats[c] * cv[t - c] / D100 for c in range(t + 1) if t - c < len(cv))
        c_t = pag * tk if _todos(pag, tk) else None
        com.append(c_t)
        rep = (D0 if t < prazo else com[t - prazo]) if prazo is not None else None
        inv = vols[t][1]
        aqf = (P["custos_aquisicao_fixos_mensal"] if t < P["meses_captacao"] else D0)
        rec = (pag * P["custo_recorrente_por_aluno_mes"] + P["custos_recorrentes_fixos_mes"]
               if _todos(pag, P["custo_recorrente_por_aluno_mes"], P["custos_recorrentes_fixos_mes"]) else None)
        marg = c_t - rec if _todos(c_t, rec) else None
        fluxo = rep - inv - aqf - rec if _todos(rep, inv, aqf, rec) else None
        # arredonda por mês e acumula os valores arredondados (a tabela fecha com o total)
        vals = {k: _cent(v) for k, v in (("investimento_midia", inv), ("aquisicao_fixos", aqf), ("comissao", c_t),
                                         ("repasse", rep), ("custos_recorrentes", rec), ("margem_contribuicao", marg),
                                         ("fluxo_caixa", fluxo))}
        if vals["fluxo_caixa"] is None:
            conhecido = False
        acum = acum + vals["fluxo_caixa"] if conhecido else None
        meses.append({"competencia": soma_meses(P["inicio"], t).isoformat()[:7], "matriculas": _qtd(mats[t]),
                      "pagantes": _qtd(pag), **{k: _reais(v) for k, v in vals.items()}, "fluxo_acumulado": _reais(acum),
                      "_c": vals, "_acum": acum})
    tot = {}
    for k in ("investimento_midia", "aquisicao_fixos", "comissao", "repasse", "custos_recorrentes", "margem_contribuicao",
              "fluxo_caixa"):
        vs = [m["_c"][k] for m in meses]
        tot[k] = _reais(sum(vs)) if all(v is not None for v in vs) else None
    tot["matriculas"] = _qtd(sum(mats)) if all(m is not None for m in mats) else None
    acs = [m["_acum"] for m in meses]
    tot["exposicao_maxima_caixa"] = _reais(min(min(acs), 0)) if all(a is not None for a in acs) else None
    tot["payback_investimento"] = _payback_portfolio(meses)
    for m in meses:
        m.pop("_c")
        m.pop("_acum")
    return {"meses": meses, "totais": tot}


def _payback_portfolio(meses: list[dict]) -> dict:
    nome = "payback_investimento_portfolio"
    acs = [m["_acum"] for m in meses]
    if not acs or any(a is None for a in acs):
        i = next((i for i, a in enumerate(acs) if a is None), 0)
        return _proj(mt.res(nome, None, mt.UN_MES, motivo=f"premissa ausente a partir de {meses[i]['competencia'] if meses else '—'}",
                            status="indeterminado"))
    neg = next((i for i, a in enumerate(acs) if a < 0), None)
    if neg is None:
        return _proj(mt.res(nome, 0, mt.UN_MES, observacao="caixa acumulado nunca ficou negativo", competencia=meses[0]["competencia"]))
    vira = next((i for i in range(neg + 1, len(acs)) if acs[i] >= 0), None)
    if vira is None:
        return _proj(mt.res(nome, None, mt.UN_MES, motivo=f"não alcançado no horizonte ({meses[-1]['competencia']})",
                            status="nao_alcancado"))
    return _proj(mt.res(nome, vira, mt.UN_MES, competencia=meses[vira]["competencia"],
                        observacao="1º mês em que o caixa acumulado volta a ficar ≥ 0"))


# ── cenários, sensibilidade e distribuição ─────────────────────────────────
def resumo(P: dict, aj: dict | None = None) -> dict:
    u = unitario(P, aj)
    pr = projecao(P, aj)
    cm = cac_maximo(P, u)
    i, t = u["indicadores"], pr["totais"]
    return {
        "matriculas": t["matriculas"], "investimento_midia": t["investimento_midia"], "comissao": t["comissao"],
        "repasse": t["repasse"], "margem_contribuicao": t["margem_contribuicao"], "fluxo_acumulado": t["fluxo_caixa"],
        "exposicao_maxima_caixa": t["exposicao_maxima_caixa"], "payback_investimento": t["payback_investimento"]["valor"],
        "ltv_bruto": i["ltv_bruto"]["valor"], "ltv_contribuicao": i["ltv_contribuicao"]["valor"],
        "cac_midia": i["cac_midia"]["valor"], "cac_completo": i["cac_completo"]["valor"], "ltv_cac": i["ltv_cac"]["valor"],
        "payback_unitario": i["payback_contribuicao"]["valor"], "cac_maximo": cm["cac_maximo"]["valor"],
        "payback_investimento_status": t["payback_investimento"]["status"],
        "payback_unitario_status": i["payback_contribuicao"]["status"],
    }


def sensibilidade(P: dict, pps=SENSIBILIDADE_PP) -> list[dict]:
    base = resumo(P)
    out = []
    for pp in pps:
        r = resumo(P, {**AJUSTE_NEUTRO, "permanencia_pp": Decimal(pp)}) if pp else base
        delta = {k: (r[k] - base[k] if _todos(r[k], base[k]) and k in ("ltv_contribuicao", "fluxo_acumulado", "cac_maximo")
                     else None) for k in ("ltv_contribuicao", "fluxo_acumulado", "cac_maximo")}
        out.append({"permanencia_pp": pp, **{k: r[k] for k in ("ltv_contribuicao", "ltv_cac", "payback_unitario",
                                                                "cac_maximo", "fluxo_acumulado", "repasse")},
                    "delta": delta})
    return out


def cenarios(P: dict) -> dict:
    out = {}
    for k, aj in (("conservador", P["cenarios"]["conservador"]), ("base", AJUSTE_NEUTRO), ("otimista", P["cenarios"]["otimista"])):
        serie = [{"competencia": m["competencia"], "valor": m["fluxo_acumulado"]} for m in projecao(P, aj)["meses"]]
        out[k] = {"ajustes": aj, "resumo": resumo(P, aj), "fluxo_acumulado_mensal": serie}
    return out


def distribuir(P: dict, dist: dict | None) -> dict | None:
    """Investimento mensal repartido entre canais/campanhas/modalidades, cada linha com o próprio CAC de mídia.
    O resultado é sobre mídia (custos fixos de aquisição não são rateados aqui)."""
    if not dist or not dist.get("linhas"):
        return None
    total = _brl(dist.get("investimento_total_mensal"), "investimento total da distribuição")
    linhas, soma_part = [], D0
    for l in dist["linhas"]:
        nome = str(l.get("nome") or "").strip()
        if not nome:
            continue
        part = _num(l.get("participacao_pct"), f"participação de {nome}", D0, D100)
        cac = _brl(l.get("cac_midia"), f"CAC de {nome}")
        seg = str(l.get("segmento") or "").strip() or None
        soma_part += part or D0
        inv = total * part / D100 if _todos(total, part) else None
        mats = inv / cac if _todos(inv, cac) and cac > 0 else None
        u = unitario(P, segmento=seg, cac_override=cac, sem_fixos=True) if cac is not None else None
        ltv = u["indicadores"]["ltv_contribuicao"] if u else None
        contrib = (Decimal(ltv["numerador"]) / BASE * mats) if ltv and ltv["valor"] is not None and mats is not None else None
        linhas.append({
            "tipo": l.get("tipo") or "canal", "nome": nome, "segmento": seg, "participacao_pct": part,
            "investimento_mensal": _reais(_cent(inv)), "cac_midia": _reais(_cent(cac)), "matriculas_mes": _qtd(mats),
            "ltv_contribuicao": ltv["valor"] if ltv else None,
            "ltv_cac_midia": u["indicadores"]["ltv_cac"]["valor"] if u else None,
            "payback_meses": u["indicadores"]["payback_contribuicao"]["valor"] if u else None,
            "contribuicao_vida_util_mensal": _reais(_cent(contrib)),
            "resultado_sobre_midia_mensal": _reais(_cent(contrib - inv)) if _todos(contrib, inv) else None,
            "motivo": None if mats is not None and contrib is not None else
            ("CAC não informado" if cac is None else (u["motivo"] if u and u["motivo"] else "dados incompletos")),
            "_inv": inv, "_mats": mats, "_contrib": contrib,
        })
    if soma_part > D100 + Decimal("0.01"):
        raise ValueError(f"A distribuição soma {soma_part}%: o máximo é 100%.")
    ok = all(_todos(l["_inv"], l["_mats"], l["_contrib"]) for l in linhas)
    # o investimento total só depende do total e das participações; matrículas e resultado exigem todos os CACs
    tot_inv = sum(l["_inv"] for l in linhas) if all(l["_inv"] is not None for l in linhas) else None
    tot_mats = sum(l["_mats"] for l in linhas) if ok else None
    tot_con = sum(l["_contrib"] for l in linhas) if ok else None
    for l in linhas:
        for k in ("_inv", "_mats", "_contrib"):
            l.pop(k)
    return {"investimento_total_mensal": _reais(_cent(total)), "nao_alocado_pct": D100 - soma_part, "linhas": linhas,
            "totais": {"investimento_mensal": _reais(_cent(tot_inv)), "matriculas_mes": _qtd(tot_mats),
                       "cac_midia_medio": _reais(_cent(tot_inv / tot_mats)) if ok and tot_mats else None,
                       "contribuicao_vida_util_mensal": _reais(_cent(tot_con)),
                       "resultado_sobre_midia_mensal": _reais(_cent(tot_con - tot_inv)) if ok else None,
                       "motivo": None if ok else "alguma linha sem CAC ou sem premissa: total de matrículas e resultado indisponíveis"},
            "observacao": "Resultado sobre mídia: contribuição de vida útil das matrículas do mês menos o investimento; "
                          "custos fixos de aquisição não entram nesta tabela."}


# ── ponto de entrada ───────────────────────────────────────────────────────
def simular(premissas: dict, distribuicao: dict | None = None) -> dict:
    P = normalizar(premissas)
    faltam = _faltam(P)
    u = unitario(P)
    pr = projecao(P)
    avisos = ["Projeção a partir de premissas: não é resultado realizado nem previsão garantida.",
              "Receitas das coortes captadas no fim do horizonte continuam depois dele (o fluxo mensal mostra só o horizonte)."]
    if faltam:
        avisos.append("Premissas não informadas (o que depende delas fica indisponível): "
                      + ", ".join(ROTULOS.get(f, f) for f in faltam) + ".")
    if P["duracao_meses"] and len(P["curva_pagantes_pct"] or []) < P["duracao_meses"] and P["retencao_mensal_apos_pct"] is not None:
        avisos.append(f"Permanência de M{len(P['curva_pagantes_pct'])} em diante extrapolada pela retenção mensal informada.")
    return {
        "natureza": NATUREZA, "simulador_versao": SIM_VERSAO, "motor_versao": MOTOR_VERSAO,
        "inicio": P["inicio"].isoformat()[:7], "horizonte_meses": P["horizonte_meses"], "faltam": faltam, "avisos": avisos,
        "projecao": pr, "unitario": {k: v for k, v in u.items() if k not in ("repasses", "custos_rec")},
        "cac_maximo": cac_maximo(P, u), "sensibilidade": sensibilidade(P), "cenarios": cenarios(P),
        "distribuicao": distribuir(P, distribuicao), "resumo": resumo(P),
    }


CENARIOS_RAPIDA = (   # premissas identificadas (revisão 10/12/2026); base = valores informados
    ("conservador", "CAC 20% maior e LTV 15% menor", Decimal("1.20"), Decimal("0.85")),
    ("base", "valores informados", Decimal("1"), Decimal("1")),
    ("otimista", "CAC 15% menor e LTV 15% maior", Decimal("0.85"), Decimal("1.15")),
)


def _rapida_conta(o: Decimal, c: Decimal, l_: Decimal) -> dict:
    n = (o / c).to_integral_value(rounding="ROUND_DOWN")          # valores em centavos (_brl)
    contrib = n * l_
    return {"matriculas": int(n), "contribuicao": _reais(contrib), "resultado_apos_aquisicao": _reais(contrib - o),
            "ltv_cac": (l_ / c).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "investimento_usado": _reais(n * c),
            "cac": _reais(c), "ltv": _reais(l_), "orcamento": _reais(o)}


def rapida(orcamento, cac, ltv, horizonte_meses=None, meta_ltv_cac=None) -> dict:
    """Simulação rápida (redesenho 10/12/2026): hipótese simplificada, não é a projeção mensal.

    matrículas = orçamento ÷ CAC operacional (inteiro, para baixo: não existe meia matrícula);
    contribuição = matrículas × LTV de contribuição; resultado = contribuição − orçamento; LTV/CAC = LTV ÷ CAC.
    Ex.: R$ 75.000, CAC R$ 120, LTV R$ 430 → 625 matrículas, R$ 268.750, R$ 193.750, 3,58x.
    horizonte_meses: em quantos meses o LTV informado é realizado (só rótulo; padrão 24).
    meta_ltv_cac: meta de LTV/CAC (padrão 3); devolve se a base atinge e o CAC máximo para atingir.
    """
    o, c, l_ = _brl(orcamento, "orçamento"), _brl(cac, "CAC operacional"), _brl(ltv, "LTV de contribuição")
    if o is None or c is None or l_ is None:
        raise ValueError("Informe orçamento, CAC e LTV.")
    if o < 0 or l_ < 0:
        raise ValueError("Orçamento e LTV não podem ser negativos.")
    if c <= 0:
        raise ValueError("CAC precisa ser maior que zero.")
    try:
        h = 24 if horizonte_meses in (None, "") else int(str(horizonte_meses))
        meta = Decimal("3") if meta_ltv_cac in (None, "") else Decimal(str(meta_ltv_cac).replace(",", "."))
    except (ValueError, ArithmeticError) as e:
        raise ValueError("Horizonte e meta precisam ser números.") from e
    if not 1 <= h <= 120:
        raise ValueError("Horizonte do LTV entre 1 e 120 meses.")
    if meta <= 0:
        raise ValueError("A meta de LTV/CAC precisa ser maior que zero.")
    base = _rapida_conta(o, c, l_)
    cen = []
    for nome, premissa, fc, fl in CENARIOS_RAPIDA:
        r = base if nome == "base" else _rapida_conta(o, (c * fc).quantize(Decimal("1")), (l_ * fl).quantize(Decimal("1")))
        cen.append({"cenario": nome, "premissa": premissa, **r, "atinge_meta": r["ltv_cac"] >= meta})
    return {"natureza": "hipotese_simplificada", **base,
            "horizonte_ltv_meses": h, "meta_ltv_cac": meta, "atinge_meta": base["ltv_cac"] >= meta,
            "cac_maximo_para_meta": _reais((l_ / meta).quantize(Decimal("1"), rounding="ROUND_DOWN")),
            "cenarios": cen,
            "observacao": f"hipótese simplificada: todo o orçamento vira matrícula ao CAC informado e cada uma gera o LTV "
                          f"informado em até {h} meses"}
