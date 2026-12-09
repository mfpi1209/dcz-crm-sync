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
