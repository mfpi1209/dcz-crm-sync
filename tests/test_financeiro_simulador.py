"""Etapa 6 — simulador (puro, sem banco). Valores conferidos à mão; ausência nunca vira zero."""
from decimal import Decimal

import pytest

from financeiro import metricas as mt
from financeiro import simulador as sim

D = Decimal

# 100 matrículas/mês (R$ 10.000 ÷ CAC R$ 100), comissão R$ 60/mês por pagante (200 × 30%),
# curva 100/90/80 e depois 95% ao mês até 6 meses, custo de R$ 5 por pagante, repasse 1 mês depois.
BASE = {
    "inicio": "2027-01", "horizonte_meses": "12", "modo_aquisicao": "investimento",
    "investimento_midia_mensal": "10.000,00", "cac_midia": "100", "custos_aquisicao_fixos_mensal": "2000",
    "segmentos": [{"nome": "EAD", "participacao_pct": "100", "mensalidade": "200", "comissao_pct": "30"}],
    "curva_pagantes_pct": ["100", "90", "80"], "retencao_mensal_apos_pct": "95", "duracao_meses": "6",
    "custo_recorrente_por_aluno_mes": "5", "custos_recorrentes_fixos_mes": "0", "prazo_repasse_meses": "1",
    "meta_ltv_cac_min": "2", "meta_payback_max_meses": "3", "meta_margem_min_pct": "20",
}


def _p(**kw):
    return {**BASE, **kw}


def test_coorte_de_referencia_bate_com_a_conta_manual():
    r = sim.simular(BASE)
    u = r["unitario"]["indicadores"]
    # curva 100, 90, 80, 76, 72,2, 68,59 = 486,79% → 60 × 4,8679 = 292,07; − 5 × 4,8679 = 267,73
    assert u["ltv_bruto"]["valor"] == D("292.07")
    assert u["ltv_contribuicao"]["valor"] == D("267.73")
    assert u["cac_midia"]["valor"] == D("100.00")
    assert u["cac_completo"]["valor"] == D("120.00")          # 100 + 2.000 ÷ 100 matrículas
    assert u["ltv_cac"]["valor"] == D("2.2311")
    # caixa acumulado: −5; 50,50; 100,50; 144,70 ≥ 120 → M3
    assert u["payback_contribuicao"]["valor"] == 3
    assert u["margem_contribuicao"]["valor"] == D("267.73") and u["margem_contribuicao"]["percentual"] == D("91.67")
    assert u["resultado_apos_aquisicao"]["valor"] == D("147.73")
    assert all(m["natureza"] == "projecao" for m in u.values())
    assert all(m["cobertura"] == "projecao" for m in u.values() if m["valor"] is not None)
    assert r["faltam"] == [] and r["natureza"] == "projecao"


def test_exemplo_sintetico_da_especificacao():
    """Repasses de R$ 6.000, 5.000 e 4.000 para 100 matrículas, CAC completo R$ 120: LTV bruto R$ 150, payback M2."""
    p = _p(curva_pagantes_pct=["100", "83.33333333", "66.66666667"], duracao_meses="3", retencao_mensal_apos_pct="",
           prazo_repasse_meses="0", custo_recorrente_por_aluno_mes="0")
    u = sim.simular(p)["unitario"]["indicadores"]
    assert u["ltv_bruto"]["valor"] == D("150.00")
    assert u["cac_completo"]["valor"] == D("120.00")
    assert u["payback_bruto"]["valor"] == 2
    assert u["ltv_cac"]["valor"] == D("1.2500")


def test_cac_maximo_por_meta_e_restricao_mais_dura():
    c = sim.simular(BASE)["cac_maximo"]
    assert c["por_ltv_cac"]["valor"] == D("133.87")      # 267,73 ÷ 2
    assert c["por_payback"]["valor"] == D("144.70")      # contribuição acumulada até M3
    assert c["por_margem"]["valor"] == D("214.19")       # 267,73 × 0,8
    assert c["cac_maximo"]["valor"] == D("133.87") and c["restricao"] == "por_ltv_cac"
    assert c["folga"]["valor"] == D("13.87")
    sem = sim.simular(_p(meta_ltv_cac_min="", meta_payback_max_meses="", meta_margem_min_pct=""))["cac_maximo"]
    assert sem["cac_maximo"]["valor"] is None and sem["cac_maximo"]["motivo"] == "nenhuma meta informada"
    so_pb = sim.simular(_p(meta_ltv_cac_min="", meta_margem_min_pct=""))["cac_maximo"]
    assert so_pb["cac_maximo"]["valor"] == D("144.70") and so_pb["restricao"] == "por_payback"


def test_projecao_mensal_e_totais_fecham():
    r = sim.simular(BASE)
    m = r["projecao"]["meses"]
    assert [x["competencia"] for x in m[:2]] == ["2027-01", "2027-02"]
    assert [x["pagantes"] for x in m[:3]] == [D("100.00"), D("190.00"), D("270.00")]
    assert [x["comissao"] for x in m[:3]] == [D("6000.00"), D("11400.00"), D("16200.00")]
    assert [x["repasse"] for x in m[:3]] == [D("0.00"), D("6000.00"), D("11400.00")]   # prazo de 1 mês
    assert m[0]["fluxo_caixa"] == D("-12500.00")       # 0 − 10.000 − 2.000 − 500
    assert m[2]["fluxo_acumulado"] == D("-21400.00")
    t = r["projecao"]["totais"]
    for k in ("comissao", "repasse", "fluxo_caixa", "investimento_midia"):
        assert t[k] == sum(x[k] for x in m), k
    assert t["matriculas"] == D("1200.00")
    assert t["exposicao_maxima_caixa"] == D("-21400.00")
    assert t["payback_investimento"]["valor"] == 6 and t["payback_investimento"]["competencia"] == "2027-07"


def test_premissa_ausente_nunca_vira_zero():
    p = _p(segmentos=[{"nome": "EAD", "participacao_pct": "100", "mensalidade": "", "comissao_pct": "30"}],
           custo_recorrente_por_aluno_mes="")
    r = sim.simular(p)
    assert "segmentos" in r["faltam"] and "custo_recorrente_por_aluno_mes" in r["faltam"]
    m0 = r["projecao"]["meses"][0]
    assert m0["comissao"] is None and m0["fluxo_caixa"] is None and m0["fluxo_acumulado"] is None
    assert m0["matriculas"] == D("100.00")             # o que não depende da premissa continua calculado
    u = r["unitario"]["indicadores"]
    assert u["ltv_bruto"]["valor"] is None and "EAD" in u["ltv_bruto"]["motivo"]
    assert u["payback_contribuicao"]["status"] == "indeterminado"
    assert r["projecao"]["totais"]["payback_investimento"]["status"] == "indeterminado"
    assert r["resumo"]["fluxo_acumulado"] is None and r["resumo"]["ltv_cac"] is None
    assert any("não informadas" in a for a in r["avisos"])


def test_curva_curta_exige_retencao_explicita():
    r = sim.simular(_p(curva_pagantes_pct=["100", "90"], retencao_mensal_apos_pct="", duracao_meses="4"))
    assert "retencao_mensal_apos_pct" in r["faltam"]
    assert r["unitario"]["indicadores"]["ltv_bruto"]["valor"] is None
    assert "após M1" in r["unitario"]["indicadores"]["ltv_bruto"]["motivo"]
    # histórico curto não bloqueia: com a retenção informada, extrapola e avisa
    r2 = sim.simular(_p(curva_pagantes_pct=["100"], duracao_meses="3", retencao_mensal_apos_pct="90"))
    assert [x["pagantes_pct"] for x in r2["unitario"]["curva"][:3]] == [D("100.00"), D("90.00"), D("81.00")]
    assert any("extrapolada" in a for a in r2["avisos"])


def test_modo_matriculas_sazonalidade_e_meses_de_captacao():
    r = sim.simular(_p(modo_aquisicao="matriculas", matriculas_mes="50", investimento_midia_mensal=""))
    assert r["projecao"]["meses"][0]["investimento_midia"] == D("5000.00")
    saz = ["50"] + ["100"] * 11
    m = sim.simular(_p(sazonalidade_pct=saz))["projecao"]["meses"]
    assert m[0]["matriculas"] == D("50.00") and m[1]["matriculas"] == D("100.00")   # jan a 50%
    m = sim.simular(_p(meses_captacao="2"))["projecao"]["meses"]
    assert m[2]["matriculas"] == D("0.00") and m[2]["investimento_midia"] == D("0.00") and m[2]["aquisicao_fixos"] == D("0.00")
    assert m[2]["comissao"] == D("10200.00")             # 90 + 80 pagantes das duas coortes × R$ 60


def test_sensibilidade_de_permanencia():
    s = {x["permanencia_pp"]: x for x in sim.simular(BASE)["sensibilidade"]}
    assert s[0]["ltv_contribuicao"] == D("267.73") and s[0]["delta"]["ltv_contribuicao"] == 0
    assert s[5]["ltv_contribuicao"] > s[0]["ltv_contribuicao"] > s[-5]["ltv_contribuicao"]
    assert s[5]["delta"]["ltv_contribuicao"] > 0 and s[-10]["delta"]["fluxo_acumulado"] < 0
    # +5 p.p. de M1 a M5: (95 + 85 + 81 + 77,2 + 73,59) = 411,79 + 100 = 511,79% → 55 × 5,1179 = 281,48
    assert s[5]["ltv_contribuicao"] == D("281.48")


def test_cenarios_conservador_base_otimista():
    c = sim.simular(BASE)["cenarios"]
    assert c["base"]["resumo"] == sim.simular(BASE)["resumo"]
    assert c["conservador"]["resumo"]["cac_midia"] == D("120.00")     # +20% padrão
    assert c["otimista"]["resumo"]["cac_midia"] == D("90.00")         # −10% padrão
    assert c["conservador"]["resumo"]["ltv_cac"] < c["base"]["resumo"]["ltv_cac"] < c["otimista"]["resumo"]["ltv_cac"]
    assert len(c["base"]["fluxo_acumulado_mensal"]) == 12
    p = _p(cenario_conservador={"cac_pct": "0", "permanencia_pp": "0", "mensalidade_pct": "0", "volume_pct": "0"})
    assert sim.simular(p)["cenarios"]["conservador"]["resumo"] == sim.simular(p)["resumo"]


def test_distribuicao_entre_canais():
    d = {"investimento_total_mensal": "10000", "linhas": [
        {"tipo": "canal", "nome": "Google", "participacao_pct": "60", "cac_midia": "90"},
        {"tipo": "modalidade", "nome": "EAD Meta", "participacao_pct": "30", "cac_midia": "120", "segmento": "EAD"},
        {"tipo": "campanha", "nome": "Sem CAC", "participacao_pct": "10", "cac_midia": ""}]}
    r = sim.simular(BASE, d)["distribuicao"]
    g = r["linhas"][0]
    assert g["investimento_mensal"] == D("6000.00") and g["matriculas_mes"] == D("66.67")
    assert g["ltv_contribuicao"] == D("267.73") and g["ltv_cac_midia"] == D("2.9748")   # 267,73 ÷ 90
    assert r["linhas"][2]["matriculas_mes"] is None and r["linhas"][2]["motivo"] == "CAC não informado"
    assert r["totais"]["investimento_mensal"] == D("10000.00")   # depende só das participações
    assert r["totais"]["matriculas_mes"] is None and r["totais"]["resultado_sobre_midia_mensal"] is None   # não soma parcial
    assert r["totais"]["motivo"]
    assert r["nao_alocado_pct"] == D("0")
    with pytest.raises(ValueError, match="máximo é 100"):
        sim.simular(BASE, {**d, "linhas": d["linhas"] + [{"nome": "X", "participacao_pct": "5", "cac_midia": "10"}]})


def test_validacoes_de_premissas():
    with pytest.raises(ValueError, match="somar 100"):
        sim.simular(_p(segmentos=[{"nome": "EAD", "participacao_pct": "70", "mensalidade": "200", "comissao_pct": "30"}]))
    with pytest.raises(ValueError, match="horizonte"):
        sim.simular(_p(horizonte_meses="0"))
    with pytest.raises(ValueError, match="mês em branco"):
        sim.simular(_p(curva_pagantes_pct=["100", "", "80"]))
    with pytest.raises(ValueError, match="negativo"):
        sim.simular(_p(cac_midia="-1"))
    with pytest.raises(ValueError, match="12 valores"):
        sim.simular(_p(sazonalidade_pct=["100"] * 11))


def test_payback_do_portfolio_nao_alcancado_e_nunca_negativo():
    r = sim.simular(_p(horizonte_meses="3"))
    pb = r["projecao"]["totais"]["payback_investimento"]
    assert pb["valor"] is None and pb["status"] == "nao_alcancado"
    assert r["resumo"]["payback_investimento"] is None and r["resumo"]["payback_investimento_status"] == "nao_alcancado"
    r = sim.simular(_p(investimento_midia_mensal="0", custos_aquisicao_fixos_mensal="0", meses_captacao="0",
                       custo_recorrente_por_aluno_mes="0"))
    assert r["projecao"]["totais"]["payback_investimento"]["valor"] == 0


def test_reutiliza_as_funcoes_do_motor(monkeypatch):
    chamadas = []
    original = mt.payback
    monkeypatch.setattr(mt, "payback", lambda *a, **k: chamadas.append(a) or original(*a, **k))
    sim.simular(BASE)
    assert chamadas, "payback do simulador deve vir de metricas.payback"


def test_simulacao_rapida_caso_obrigatorio():
    """Redesenho 10/12/2026: R$ 75.000, CAC R$ 120, LTV R$ 430 → 625 mat., R$ 268.750, R$ 193.750, 3,58x."""
    from decimal import Decimal
    from financeiro import simulador as s
    r = s.rapida(75000, 120, 430)
    assert (r["matriculas"], r["contribuicao"], r["resultado_apos_aquisicao"], r["ltv_cac"]) == (
        625, Decimal("268750.00"), Decimal("193750.00"), Decimal("3.58"))
    assert r["natureza"] == "hipotese_simplificada"
    assert s.rapida(1000, 300, 100)["matriculas"] == 3                     # não existe meia matrícula
    import pytest
    for args in ((None, 120, 430), (75000, 0, 430), (-1, 120, 430)):
        with pytest.raises(ValueError):
            s.rapida(*args)


def test_simulacao_rapida_cenarios_meta_e_horizonte():
    from financeiro import simulador as s
    r = s.rapida(75000, 120, 430, 36, "4")
    assert r["horizonte_ltv_meses"] == 36 and "36 meses" in r["observacao"]
    assert r["atinge_meta"] is False and r["cac_maximo_para_meta"] == Decimal("107.50")   # 430 / 4
    c = {x["cenario"]: x for x in r["cenarios"]}
    assert c["base"]["matriculas"] == 625 and c["base"]["premissa"] == "valores informados"
    assert c["conservador"]["cac"] == Decimal("144.00") and c["conservador"]["ltv"] == Decimal("365.50")
    assert c["conservador"]["matriculas"] == 520                                              # 75000 / 144
    assert c["otimista"]["cac"] == Decimal("102.00") and c["otimista"]["ltv"] == Decimal("494.50")
    assert c["conservador"]["resultado_apos_aquisicao"] < c["base"]["resultado_apos_aquisicao"] < c["otimista"]["resultado_apos_aquisicao"]
    assert s.rapida(75000, 120, 430)["meta_ltv_cac"] == Decimal("3") and s.rapida(75000, 120, 430)["atinge_meta"] is True
    for h, m in ((0, 3), (24, 0), ("x", 3)):
        with pytest.raises(ValueError):
            s.rapida(75000, 120, 430, h, m)
