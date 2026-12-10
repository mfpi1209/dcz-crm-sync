"""Etapa 6 contra um Postgres descartável: premissas do histórico, cenários salvos e metas.

Mesmas regras do test_financeiro_pg: só roda com FINANCEIRO_TEST_DSN apontando para um banco *_teste.
"""
from decimal import Decimal

import pytest

from test_financeiro_pg import DSN, cur  # noqa: F401  (fixture)
from test_financeiro_painel_pg import AGO, CORTE, SET, _base

pytestmark = pytest.mark.skipif(not DSN or "_teste" not in DSN, reason="FINANCEIRO_TEST_DSN (banco *_teste) não definido")

from financeiro import painel  # noqa: E402
from financeiro import planejamento as plan  # noqa: E402
from financeiro import repositorio as repo  # noqa: E402
from test_financeiro_simulador import BASE  # noqa: E402


def test_historico_sugere_sem_inventar(cur):
    _base(cur)
    h = plan.sugerir_premissas(cur, AGO, AGO, CORTE, {})
    s = h["sugestoes"]
    assert h["matriculas_validas"] == 3
    assert s["matriculas_mes"] == {"valor": "3.00", "natureza": "realizado", "base": "3 matrículas válidas ÷ 1 meses", "motivo": None}
    # custo de mídia lançado, mas o mês não foi conferido: fica em branco (nunca zero)
    assert s["cac_midia"]["valor"] is None and s["cac_midia"]["natureza"] == "indisponivel" and s["cac_midia"]["motivo"]
    assert s["custos_recorrentes_fixos_mes"]["valor"] is None
    assert s["prazo_repasse_meses"]["valor"] is None and s["prazo_repasse_meses"]["motivo"] == "nenhum repasse conciliado"
    seg = s["segmentos"][0]
    assert seg["nome"] == "EAD" and seg["participacao_pct"]["valor"] == "100.00" and seg["participacao_pct"]["natureza"] == "realizado"
    assert seg["comissao_pct"]["natureza"] == "estimativa"
    repo.marcar_cobertura(cur, "custos_midia", AGO, "completo", "teste", "conferido")
    s = plan.sugerir_premissas(cur, AGO, AGO, CORTE, {})["sugestoes"]
    assert s["cac_midia"]["valor"] == "150.00" and s["cac_midia"]["natureza"] == "realizado"   # 300 ÷ 2 de mídia
    assert s["investimento_midia_mensal"]["valor"] == "300.00"
    # segmento filtrado vira escopo do histórico
    assert plan.sugerir_premissas(cur, AGO, AGO, CORTE, {"polo": "POLO Y"})["matriculas_validas"] == 1


def test_cenario_salvar_revisar_comparar_arquivar(cur):
    c1 = plan.salvar_cenario(cur, {"nome": "Base 2027", "premissas": BASE}, "ana")
    assert c1["revisao"] == 1 and c1["resumo"]["ltv_cac"] == "2.2311"
    c1b = plan.salvar_cenario(cur, {"nome": "Base 2027", "premissas": {**BASE, "cac_midia": "110"}}, "bia", c1["id"])
    assert c1b["revisao"] == 2 and c1b["atualizado_por"] == "bia"
    cur.execute("SELECT acao, usuario FROM fin_auditoria WHERE entidade = 'cenario' AND entidade_id = %s ORDER BY id", (str(c1["id"]),))
    assert cur.fetchall() == [("criar", "ana"), ("alterar", "bia")]
    c2 = plan.salvar_cenario(cur, {"nome": "Agressivo", "premissas": {**BASE, "investimento_midia_mensal": "20000"}}, "ana")
    cmp = plan.comparar_cenarios(cur, [c1["id"], c2["id"]])
    assert [x["nome"] for x in cmp["cenarios"]] == ["Base 2027", "Agressivo"]
    assert cmp["cenarios"][1]["resumo"]["matriculas"] == Decimal("2400.00")
    assert len(cmp["cenarios"][0]["fluxo_acumulado_mensal"]) == 12
    linhas = plan.linhas_csv_comparacao(cmp)
    assert linhas[1][1:] == ["Base 2027 (rev 2)", "Agressivo (rev 1)"]
    with pytest.raises(ValueError, match="2 a 4"):
        plan.comparar_cenarios(cur, [c1["id"]])
    assert [c["nome"] for c in plan.listar_cenarios(cur)] == ["Agressivo", "Base 2027"]
    plan.arquivar_cenario(cur, c2["id"], "ana", "teste")
    assert [c["nome"] for c in plan.listar_cenarios(cur)] == ["Base 2027"]
    with pytest.raises(ValueError, match="arquivado"):
        plan.salvar_cenario(cur, {"nome": "x", "premissas": BASE}, "ana", c2["id"])
    with pytest.raises(ValueError, match="nome"):
        plan.salvar_cenario(cur, {"nome": " ", "premissas": BASE}, "ana")
    with pytest.raises(ValueError, match="somar 100"):        # premissa inválida não é gravada
        plan.salvar_cenario(cur, {"nome": "y", "premissas": {**BASE, "segmentos": [{"nome": "EAD", "participacao_pct": "50",
                                                                                   "mensalidade": "1", "comissao_pct": "1"}]}}, "ana")


def test_metas_realizado_indisponivel_nao_e_nao_atingida(cur):
    _base(cur)
    cen = plan.salvar_cenario(cur, {"nome": "Plano", "premissas": BASE}, "ana")
    plan.salvar_meta(cur, {"nome": "CAC mídia até R$ 200", "indicador": "cac_midia", "sentido": "maximo", "valor_alvo": "200",
                           "periodo_inicio": "2026-08", "periodo_fim": "2026-08", "cenario_id": cen["id"]}, "ana")
    plan.salvar_meta(cur, {"nome": "Ao menos 5 matrículas", "indicador": "matriculas_validas", "sentido": "minimo",
                           "valor_alvo": "5", "periodo_inicio": "2026-08", "periodo_fim": "2026-08"}, "ana")
    plan.salvar_meta(cur, {"indicador": "comissao_reportada", "sentido": "minimo", "valor_alvo": "10",
                           "periodo_inicio": "2026-08", "periodo_fim": "2026-08", "escopo": {"polo": "POLO X", "lixo": "x"}}, "ana")
    a = {m["indicador"]: m for m in plan.acompanhar_metas(cur, CORTE)}
    cac = a["cac_midia"]
    assert cac["situacao"] == "indisponivel" and cac["realizado"]["valor"] is None and cac["diferenca"] is None
    assert cac["projecao"]["valor"] == Decimal("100.00") and cac["projecao"]["natureza"] == "projecao"
    assert a["matriculas_validas"]["situacao"] == "nao_atingida" and a["matriculas_validas"]["diferenca"] == Decimal("-2")
    # a importação marca o relatório como parcial: o valor aparece, mas como estimativa (não realizado)
    com = a["comissao_reportada"]
    assert com["realizado"]["valor"] == Decimal("60.00") and com["realizado"]["natureza"] == "estimativa"
    assert com["escopo"] == {"polo": "POLO X"}
    repo.marcar_cobertura(cur, "custos_midia", AGO, "completo", "teste", "conferido")
    repo.marcar_cobertura(cur, "relatorio_repasse", AGO, "completo", "teste", "conferido")
    painel.limpar_cache()
    a = {m["indicador"]: m for m in plan.acompanhar_metas(cur, CORTE)}
    assert a["comissao_reportada"]["realizado"]["natureza"] == "estimativa"   # setembro (até o corte) não conferido
    repo.marcar_cobertura(cur, "relatorio_repasse", SET, "completo", "teste", "conferido")
    a = {m["indicador"]: m for m in plan.acompanhar_metas(cur, CORTE)}
    assert a["cac_midia"]["situacao"] == "atingida" and a["cac_midia"]["realizado"]["valor"] == Decimal("150.00")
    assert a["cac_midia"]["realizado"]["natureza"] == "realizado"
    assert a["comissao_reportada"]["realizado"]["natureza"] == "realizado" and a["comissao_reportada"]["situacao"] == "atingida"
    assert not a["cac_midia"]["em_andamento"]
    mid = a["cac_midia"]["id"]
    plan.desativar_meta(cur, mid, "ana", "trocou o alvo")
    assert mid not in [m["id"] for m in plan.acompanhar_metas(cur, CORTE)]
    with pytest.raises(ValueError, match="Indicador"):
        plan.salvar_meta(cur, {"indicador": "lucro", "sentido": "minimo", "valor_alvo": "1",
                               "periodo_inicio": "2026-08", "periodo_fim": "2026-08"}, "ana")
    with pytest.raises(ValueError, match="Período"):
        plan.salvar_meta(cur, {"indicador": "cac_midia", "sentido": "maximo", "valor_alvo": "1",
                               "periodo_inicio": "2026-09", "periodo_fim": "2026-08"}, "ana")


def test_exportacao_da_simulacao(cur):
    from financeiro import simulador as sim
    L = plan.linhas_csv_simulacao(sim.simular(BASE, {"investimento_total_mensal": "1000",
                                                     "linhas": [{"nome": "Google", "participacao_pct": "100", "cac_midia": "50"}]}))
    blocos = [l[0] for l in L if len(l) == 1]
    assert blocos == ["RESUMO", "PROJECAO MENSAL", "COORTE DE REFERENCIA (100 matriculas)", "CENARIOS", "DISTRIBUICAO"]
    assert L[0][0] == "# natureza=projecao"
    i = L.index(["PROJECAO MENSAL"])
    assert L[i + 2][0] == "2027-01" and L[i + 2][5] == Decimal("6000.00")


def test_migracao_reversivel(cur):
    repo.desinstalar(cur)
    cur.execute("SELECT to_regclass('public.fin_cenarios'), to_regclass('public.fin_metas')")
    assert cur.fetchone() == (None, None)
    repo.instalar(cur)
    repo.instalar(cur)                      # idempotente
    cur.execute("SELECT to_regclass('public.fin_cenarios') IS NOT NULL, to_regclass('public.fin_metas') IS NOT NULL")
    assert cur.fetchone() == (True, True)
