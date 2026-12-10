"""Núcleo do Histórico de inadimplência: agrega por aluno, classifica e resume (sem banco)."""
from services.inad_historico import (
    AlunoAberto,
    agregar_por_aluno,
    classificar,
    resumir,
    situacao_por_rgm,
)


def _e(rgm, valor, venc="10/08/2026", nome="Fulano"):
    return {"rgm_digits": rgm, "aluno": nome, "polo": "Polo", "curso": "ADM", "vencimento": venc, "valor": valor}


def _ab(rgm, valor):
    return AlunoAberto(rgm=rgm, nome=f"Aluno {rgm}", polo="Polo", curso="ADM", valor=valor, qtd_titulos=1)


def _por_rgm(alunos):
    return {a.rgm: a for a in alunos}


def test_agrega_titulos_do_mesmo_aluno():
    out = agregar_por_aluno([_e("1", "100.5"), _e("1", "20"), _e("2", "10")])
    assert set(out) == {"1", "2"}
    assert out["1"].valor == 120.5 and out["1"].qtd_titulos == 2
    assert out["1"].nome == "Fulano" and out["1"].polo == "Polo" and out["1"].curso == "ADM"


def test_ignora_linha_de_total():
    out = agregar_por_aluno([_e("1", "100"), _e("", "504773.14", venc="")])
    assert list(out) == ["1"]


def test_primeira_rodada_todos_devendo():
    alunos = classificar(None, {"1": _ab("1", 100), "2": _ab("2", 50)}, {})
    assert {a.situacao for a in alunos} == {"devendo"}
    assert all(a.em_base and not a.mudou and a.valor_anterior is None for a in alunos)
    assert _por_rgm(alunos)["1"].valor_base == 100
    r = resumir(alunos)
    assert r["base_alunos"] == 2 and r["base_valor"] == 150
    assert r["alunos_devendo"] == 2 and r["valor_aberto"] == 150 and r["media_por_aluno"] == 75
    assert r["pct_recuperado_alunos"] == 0 and r["pct_recuperado_valor"] == 0


def test_quem_sai_pagou_saiu_ou_sem_matricula():
    r1 = classificar(None, {"A": _ab("A", 100), "B": _ab("B", 50), "C": _ab("C", 30)}, {})
    r2 = _por_rgm(classificar(r1, {}, {"A": "EM CURSO", "B": "CANCELADO"}))
    assert (r2["A"].situacao, r2["B"].situacao, r2["C"].situacao) == ("pagou", "saiu", "sem_matricula")
    assert all(a.mudou and a.valor_aberto == 0 for a in r2.values())
    assert r2["A"].valor_anterior == 100 and r2["B"].situacao_matriculado == "CANCELADO"
    assert r2["C"].situacao_matriculado is None and r2["A"].nome == "Aluno A"
    s = resumir(list(r2.values()))
    assert (s["pagaram_rodada"], s["sairam_rodada"], s["sem_matricula_rodada"]) == (1, 1, 1)
    assert s["valor_pago_rodada"] == 100 and s["alunos_devendo"] == 0
    assert s["pct_recuperado_alunos"] == round(100 / 3, 2) and s["pct_recuperado_valor"] == round(100 * 100 / 180, 2)


def test_saida_carrega_nas_rodadas_seguintes():
    r1 = classificar(None, {"A": _ab("A", 100), "B": _ab("B", 50)}, {})
    r2 = classificar(r1, {"B": _ab("B", 55)}, {"A": "EM CURSO"})
    r3 = _por_rgm(classificar(r2, {"B": _ab("B", 60)}, {}))
    assert r3["A"].situacao == "pagou" and not r3["A"].mudou and r3["A"].valor_anterior == 100
    assert r3["B"].situacao == "devendo" and r3["B"].valor_anterior == 55 and r3["B"].valor_aberto == 60
    s = resumir(list(r3.values()))
    assert s["pagaram_rodada"] == 0 and s["pagaram_total"] == 1 and s["valor_recuperado"] == 100


def test_quem_volta_entra_de_novo_e_derruba_o_pct():
    r1 = classificar(None, {"A": _ab("A", 100)}, {})
    r2 = classificar(r1, {}, {"A": "EM CURSO"})
    assert resumir(r2)["pct_recuperado_alunos"] == 100
    r3 = _por_rgm(classificar(r2, {"A": _ab("A", 120)}, {"A": "EM CURSO"}))
    assert r3["A"].situacao == "entrou" and r3["A"].em_base and r3["A"].mudou
    s = resumir(list(r3.values()))
    assert s["pct_recuperado_alunos"] == 0 and s["entraram_rodada"] == 1 and s["alunos_devendo"] == 1


def test_novo_aluno_nao_mexe_na_base():
    r1 = classificar(None, {"A": _ab("A", 100)}, {})
    r2 = _por_rgm(classificar(r1, {"A": _ab("A", 100), "N": _ab("N", 40)}, {}))
    assert r2["N"].situacao == "entrou" and not r2["N"].em_base and r2["N"].valor_base is None
    s = resumir(list(r2.values()))
    assert s["base_alunos"] == 1 and s["base_valor"] == 100 and s["alunos_devendo"] == 2 and s["valor_aberto"] == 140


def test_pct_valor_usa_valor_da_primeira_rodada():
    r1 = classificar(None, {"A": _ab("A", 100), "B": _ab("B", 100)}, {})
    r2 = classificar(r1, {"A": _ab("A", 133), "B": _ab("B", 133)}, {})
    r3 = classificar(r2, {"B": _ab("B", 140)}, {"A": "EM CURSO"})
    s = resumir(r3)
    assert s["valor_recuperado"] == 133
    assert s["pct_recuperado_valor"] == 50.0 and s["base_valor"] == 200


def test_situacao_por_rgm_em_curso_vence():
    assert situacao_por_rgm([("1", "TRANCADO"), ("1", "EM CURSO"), ("2", ""), ("2", "CANCELADO")]) == {
        "1": "EM CURSO", "2": "CANCELADO"}

# ── Repasse recuperado (planilha de comissão, 09/12/2026) ─────────────────

from datetime import date as _d

from services.inad_historico import DividaPaga, Pagamento, pct_da_descricao, repasse_recuperado


def _pg(rgm, dia, comissao, pct=30.0):
    return Pagamento(rgm=rgm, data=_d(2026, 11, dia), valor_comissao=comissao, pct=pct)


def test_pct_da_descricao():
    assert pct_da_descricao("Comissão por percentual de 30.00% -> Padrão") == 30.0
    assert pct_da_descricao("Comissão por percentual de 25.00% -> CEB") == 25.0
    assert pct_da_descricao("qualquer coisa") is None


def test_um_mes_so_leva_todo_o_repasse_ate_o_limite_da_divida():
    dividas = [DividaPaga("1", "2026-08", 200.0, _d(2026, 8, 31))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 10, 45.0)]}, _d(2026, 12, 9))
    assert r == {"2026-08": {"repasse": 45.0, "sem_comissao": 0}}


def test_limite_corta_a_mensalidade_corrente_paga_junto():
    """Pagou agosto (dívida 200, 30% = 60) e a mensalidade de novembro no mesmo mês: só 60 contam."""
    dividas = [DividaPaga("1", "2026-08", 200.0, _d(2026, 8, 31))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 5, 60.0), _pg("1", 20, 55.0)]}, _d(2026, 12, 9))
    assert r["2026-08"]["repasse"] == 60.0


def test_saiu_de_varios_meses_divide_na_proporcao_da_divida():
    dividas = [DividaPaga("1", "2026-08", 300.0, _d(2026, 8, 31)), DividaPaga("1", "2026-09", 100.0, _d(2026, 9, 30))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 10, 80.0)]}, _d(2026, 12, 9))
    assert r["2026-08"]["repasse"] == 60.0 and r["2026-09"]["repasse"] == 20.0


def test_pagamento_antes_da_base_ou_depois_da_rodada_nao_conta():
    dividas = [DividaPaga("1", "2026-11", 200.0, _d(2026, 11, 30))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 15, 50.0)]}, _d(2026, 12, 9))
    assert r == {"2026-11": {"repasse": 0.0, "sem_comissao": 1}}
    dividas = [DividaPaga("2", "2026-08", 200.0, _d(2026, 8, 31))]
    r = repasse_recuperado(dividas, {"2": [_pg("2", 15, 50.0)]}, _d(2026, 11, 10))
    assert r["2026-08"] == {"repasse": 0.0, "sem_comissao": 1}


def test_quem_pagou_sem_comissao_na_planilha_conta_como_sem_comissao():
    dividas = [DividaPaga("1", "2026-08", 200.0, _d(2026, 8, 31)), DividaPaga("2", "2026-08", 100.0, _d(2026, 8, 31))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 10, 30.0)], "2": [_pg("2", 10, 0.0, pct=0.0)]}, _d(2026, 12, 9))
    assert r["2026-08"] == {"repasse": 30.0, "sem_comissao": 1}

def test_pagamento_so_divide_entre_meses_com_base_anterior_a_ele():
    """Saiu de agosto (base 31/08) e de novembro (base 30/11); pagou em 15/11: só agosto pode receber."""
    dividas = [DividaPaga("1", "2026-08", 300.0, _d(2026, 8, 31)), DividaPaga("1", "2026-11", 100.0, _d(2026, 11, 30))]
    r = repasse_recuperado(dividas, {"1": [_pg("1", 15, 80.0)]}, _d(2026, 12, 9))
    assert r["2026-08"] == {"repasse": 80.0, "sem_comissao": 0}
    assert r["2026-11"] == {"repasse": 0.0, "sem_comissao": 1}

def test_corte_da_inadimplencia_e_dia_25_ou_a_segunda_seguinte():
    """Regra da empresa (09/12): passou do dia 25 (ou da segunda seguinte, se o 25 cai no fim de semana), está inadimplente."""
    from services.inad_historico import corte_inadimplencia

    assert corte_inadimplencia("2026-11") == _d(2026, 11, 25)  # quarta
    assert corte_inadimplencia("2026-04") == _d(2026, 4, 27)   # 25 é sábado
    assert corte_inadimplencia("2026-01") == _d(2026, 1, 26)   # 25 é domingo
