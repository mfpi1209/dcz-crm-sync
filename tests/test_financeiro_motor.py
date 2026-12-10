"""Módulo financeiro: lógica pura (sem banco). Casos da seção 4.5 da especificação."""
from datetime import date
from decimal import Decimal

import pytest

from financeiro import importador as imp
from financeiro import metricas as m
from financeiro import regras as rg
from financeiro import vinculo as vc
from financeiro.normaliza import data_br, mascara_cpf, valor_centavos


# ── normalização ────────────────────────────────────────────────────────────
@pytest.mark.parametrize("v,esp", [("1.234,56", 123456), ("R$ 352,45", 35245), (352.45, 35245),
                                   ("352.45", 35245), (0, 0), ("0,00", 0), ("1.234", 123400), (88.11, 8811)])
def test_valor_centavos(v, esp):
    assert valor_centavos(v) == esp


@pytest.mark.parametrize("v", [None, "", "  "])
def test_valor_ausente_e_nulo_nao_zero(v):
    assert valor_centavos(v) is None


def test_data_excel_serial_sem_deslocamento():
    # 46265.875 = meia-noite UTC exibida como 21h BRT do dia anterior → 01/09/2026
    assert data_br(46265.875) == date(2026, 9, 1)
    assert data_br(46266) == date(2026, 9, 1)
    assert data_br("05/09/2026") == date(2026, 9, 5)


def test_cpf_mascarado():
    assert mascara_cpf("123.456.789-01") == "***.456.789-**"


# ── regras de comissão ─────────────────────────────────────────────────────
def R(id, pct, escopo=None, rub=("MENSALIDADE",), ini=date(2026, 1, 1), fim=None, prio=0, exc=False,
      crit="pagamento", status="publicada", chave=None):
    return {"id": id, "chave": chave or f"r{id}", "nome": f"r{id}", "percentual": Decimal(pct), "escopo": escopo or {},
            "rubricas": list(rub), "vigencia_inicio": ini, "vigencia_fim": fim, "prioridade": prio,
            "excecao": exc, "criterio_temporal": crit, "status": status}


CTX_EAD = {"rubrica": "Mensalidade", "modalidade": "ead", "data_pagamento": date(2026, 9, 10), "competencia": None}
CTX_SEMI = {**CTX_EAD, "modalidade": "Semipresencial"}
REGRAS = [R(1, 30, {"modalidade": "EAD"}), R(2, 25, {"modalidade": "SEMIPRESENCIAL"})]


def test_percentuais_30_e_25():
    assert rg.calcular(20000, rg.resolver(REGRAS, CTX_EAD).regra["percentual"]) == 6000
    assert rg.calcular(20000, rg.resolver(REGRAS, CTX_SEMI).regra["percentual"]) == 5000


def test_excecao_vence_escopo_mais_especifico():
    regras = REGRAS + [R(3, 20, {"modalidade": "EAD", "polo": "X"}), R(4, 10, {"modalidade": "EAD"}, exc=True)]
    assert rg.resolver(regras, {**CTX_EAD, "polo": "x"}).regra["id"] == 4
    assert rg.resolver(regras[:3], {**CTX_EAD, "polo": "x"}).regra["id"] == 3


def test_vigencia_e_regra_ausente_viram_pendencia():
    r = rg.resolver([R(1, 30, {"modalidade": "EAD"}, ini=date(2026, 10, 1))], CTX_EAD)
    assert r.regra is None and r.motivo == "sem_regra"
    assert rg.resolver(REGRAS, {**CTX_EAD, "rubrica": "MATRÍCULA"}).motivo == "sem_regra"   # rubrica não autorizada
    assert rg.resolver([R(1, 30, {"modalidade": "EAD"}, status="rascunho")], CTX_EAD).motivo == "sem_regra"


def test_criterio_competencia_sem_competencia():
    r = rg.resolver([R(1, 30, {"modalidade": "EAD"}, crit="competencia")], CTX_EAD)
    assert r.regra is None and r.motivo == "competencia_ausente"


def test_conflito_mesma_prioridade_e_especificidade():
    regras = [R(1, 30, {"modalidade": "EAD"}), R(2, 28, {"nivel": "POS"})]
    r = rg.resolver(regras, {**CTX_EAD, "nivel": "pos"})
    assert r.regra is None and r.motivo == "conflito" and set(r.candidatos) == {1, 2}
    erros = rg.validar_publicacao(R(2, 28, {"nivel": "POS"}, chave="nova"), [regras[0]])
    assert any("Conflito" in e for e in erros)
    assert not rg.validar_publicacao(R(2, 28, {"nivel": "POS"}, prio=1, chave="nova"), [regras[0]])


def test_publicacao_exige_vigencia_e_rubrica():
    erros = rg.validar_publicacao(R(1, 30, rub=(), ini=None), [])
    assert len(erros) == 2


# ── importação ─────────────────────────────────────────────────────────────
CAB = ["Código Instituição", "Nome Instituição", "RGM Aluno", "Nome  do Aluno", "Curso", "Nr. Titulo",
       "Tipo Titulo", "Data Pgto", "Tipo Pgto.", "Descrição Comissão", "Valor Pago", "Valor Comissão"]
L1 = ["18", "UNICID - GRADUAÇÃO EAD", "42410339", "FULANA", "ENFERMAGEM", "26203/06", "MENSALIDADE",
      46265.875, "PIX", "Comissão por percentual de 30.00% -> Padrão", 200.0, 60.0]
L2 = ["18", "UNICID - GRADUAÇÃO EAD", "42410339", "FULANA", "ENFERMAGEM", "26204/06", "MENSALIDADE",
      46266.875, "CANCELAMENTO", "Comissão por percentual de 0.00% -> Sem Repasse", 0, 0]


def test_previa_mesmo_arquivo_duas_vezes_e_sobreposicao():
    p1 = imp.preparar(CAB, [L1, L2], set())
    assert p1["totais"]["validas"] == 2
    chaves = {l["chave_evento"] for l in p1["linhas"]}
    p2 = imp.preparar(CAB, [L1, L2], chaves)                 # mesmo arquivo de novo
    assert p2["totais"]["validas"] == 0 and p2["totais"]["ja_importadas"] == 2
    L3 = list(L1); L3[5] = "26205/06"
    p3 = imp.preparar(CAB, [L2, L3], chaves)                 # sobreposição parcial
    assert p3["totais"]["validas"] == 1 and p3["totais"]["ja_importadas"] == 1


def test_previa_duplicada_no_arquivo_vai_para_revisao():
    p = imp.preparar(CAB, [L1, list(L1)], set())
    assert [l["status"] for l in p["linhas"]] == ["valida", "duplicada_arquivo"]


def test_normalizacao_linha_real():
    p = imp.preparar(CAB, [L1, L2], set())
    n1, n2 = p["linhas"][0]["normalizado"], p["linhas"][1]["normalizado"]
    assert n1["data_pagamento"] == "2026-09-01" and n1["valor_pago"] == 20000 and n1["valor_comissao"] == 6000
    assert n1["percentual_reportado"] == "30.00" and n1["categoria_comissao"] == "Padrão"
    assert n1["titulo_dica"] == {"ciclo": "2026/2", "parcela": 3, "total": 6}
    assert n2["natureza"] == "cancelamento"
    assert p["totais"]["competencia"].startswith("desconhecida")


def test_colunas_obrigatorias_e_campo_ausente():
    assert not imp.preparar(CAB[:5], [L1[:5]], set())["ok"]
    L = list(L1); L[10] = ""
    p = imp.preparar(CAB, [L], set())
    assert p["linhas"][0]["status"] == "invalida" and "valor_pago ausente" in p["linhas"][0]["erro"]


# ── vínculo e conciliação ───────────────────────────────────────────────────
def test_vinculo_rgm_e_duas_matriculas_mesma_pessoa():
    cands = [{"id": 1, "instituicao_codigo": "18"}, {"id": 2, "instituicao_codigo": "16"}]
    assert vc.vincular("18", "42410339", cands) == (1, "exato", [])
    assert vc.vincular(None, "42410339", [{"id": 5, "instituicao_codigo": None}]) == (5, "rgm_escopo", [])
    assert vc.vincular("75", "1", [{"id": 5, "instituicao_codigo": None}, {"id": 6, "instituicao_codigo": None}])[1] == "ambiguo"
    assert vc.vincular("75", "1", [])[1] == "sem_matricula"


def test_cpf_ambiguo_nao_concilia_sozinho():
    cands = [{"id": 1, "cpf": "12345678901", "curso": "ADM", "polo": "A"},
             {"id": 2, "cpf": "12345678901", "curso": "ADM", "polo": "A"}]
    assert vc.vincular_por_cpf("123.456.789-01", "ADM", "A", cands) == (None, "ambiguo")
    assert vc.vincular_por_cpf("123.456.789-01", None, None, cands[:1]) == (None, "criterio_insuficiente")
    assert vc.vincular_por_cpf("123.456.789-01", "adm", "a", cands[:1]) == (1, "cpf_curso_polo")


def test_repasse_parcial_nao_vira_receita_dupla():
    # exemplo 4.4: comissão R$ 60, repasse parcial R$ 40 → R$ 20 a conciliar
    assert vc.checar_alocacao(4000, 4000, 6000) is None
    assert vc.estado_lancamento(6000, 4000) == "parcial"
    assert vc.checar_alocacao(2001, 10000, 2000) == "Alocação acima do saldo do lançamento."
    assert vc.checar_alocacao(5000, 4000, 6000) == "Alocação acima do saldo do repasse."
    assert vc.sugerir_fifo(4000, [(1, 6000), (2, 5000)]) == [(1, 4000)]


# ── métricas: exemplo sintético 4.4 ────────────────────────────────────────
def test_exemplo_sintetico_cac_ltv_payback():
    cac_m = m.cac_midia(800000, 80)
    cac_c = m.cac_completo(800000, 400000, 0, 100)
    assert cac_m["valor"] == Decimal("100.00") and cac_c["valor"] == Decimal("120.00")
    rep = [600000, 500000, 400000]
    man = [50000, 50000, 50000]
    assert m.ltv_bruto(rep, 100)["valor"] == Decimal("150.00")
    ltv_c = m.ltv_contribuicao(rep, man, 100)
    assert ltv_c["valor"] == Decimal("135.00")
    assert m.ltv_cac(ltv_c, cac_c)["valor"] == Decimal("1.1250")
    pb = m.payback(rep, 1200000, man)
    assert pb["valor"] == 2 and pb["acumulado"] == [550000, 1000000, 1350000]
    assert m.payback(rep, 1200000)["nome"] == "payback_bruto_caixa"


def test_denominador_zero_custo_ausente_e_lacuna():
    assert m.cac_midia(800000, 0)["valor"] is None
    assert m.cac_midia(None, 80)["motivo"] == "custo de mídia não informado"
    assert m.cac_completo(800000, None, 0, 100)["valor"] is None
    l = m.ltv_bruto([600000, None, 400000], 100)
    assert l["valor"] is None and l["observado_conhecido_centavos"] == 1000000
    assert m.payback([600000, None], 1200000)["status"] == "indeterminado"
    nao = m.payback([100, 100], 1200000)
    assert nao["valor"] is None and nao["status"] == "nao_alcancado"


def test_media_ponderada_razao_das_somas():
    # polo A 1/2 (50%), polo B 90/100 (90%): média simples 70%, razão das somas 91/102
    r = m.agregar("x", [(1, 2), (90, 100)], m.UN_PCT)
    assert r["valor"] == Decimal("89.22")


def test_ltv_cac_cac_nao_positivo_ou_ausente():
    ltv = m.ltv_contribuicao([100], [0], 1)
    assert m.ltv_cac(ltv, m.res("cac", None))["valor"] is None


def test_maturidade_lacuna_cancelamento_conclusao_reativacao():
    m0, corte = date(2026, 8, 1), date(2026, 10, 15)
    assert m.atingiu(m0, 1, corte) and not m.atingiu(m0, 2, corte)
    ev = [(date(2026, 8, 5), "ativa"), (date(2026, 8, 20), "trancada"), (date(2026, 9, 3), "reativada")]
    assert m.estado_academico(ev, date(2026, 8, 31)) == "inativo"
    assert m.estado_academico(ev, date(2026, 9, 30)) == "ativo"
    assert m.estado_academico([], date(2026, 9, 30)) == "desconhecido"
    r = m.permanencia_academica(["ativo", "ativo", "inativo", "concluido", "desconhecido"], m0, 1, corte)
    assert r["valor"] == Decimal("66.67") and r["contagens"]["concluido"] == 1 and r["cobertura"] == "parcial"
    assert r["persistencia_base_inicial"] == Decimal("40.00")
    assert m.permanencia_academica(["ativo"], m0, 2, corte)["status"] == "nao_atingiu"


def test_sem_pagamento_mes_sem_relatorio_inadimplencia():
    m0, corte = date(2026, 8, 1), date(2026, 10, 15)
    assert m.pagantes_observados(None, 100, m0, 1, corte, "ausente")["status"] == "sem_cobertura"
    assert m.pagantes_observados(0, 100, m0, 1, corte, "completo")["valor"] == Decimal("0.00")  # zero conhecido
    assert m.inadimplencia([], corte)["valor"] is None
    cob = [{"vencimento": date(2026, 9, 10), "valor_devido": 20000, "pago": 5000},
           {"vencimento": date(2026, 9, 10), "valor_devido": 20000, "pago": 20000},
           {"vencimento": date(2026, 11, 10), "valor_devido": 20000, "pago": 0}]
    assert m.inadimplencia(cob, corte)["valor"] == Decimal("37.50")
    assert m.permanencia_financeira([None], m0, 1, corte)["valor"] is None
    pf = m.permanencia_financeira([{"esperada": True, "paga": "total"}, {"esperada": True, "paga": "parcial"}], m0, 1, corte)
    assert pf["valor"] == Decimal("50.00") and pf["pagas_parcialmente"] == 1


def test_contrato_da_resposta():
    r = m.cac_midia(800000, 80)
    for k in ("nome", "valor", "unidade", "numerador", "denominador", "status", "motivo", "cobertura", "motor_versao"):
        assert k in r


def test_escopo_lista_e_todas_as_rubricas():
    ead = R(1, 30, {"categoria_comissao": ["Padrão", "POLO DE OFERTA"]}, rub=("*",))
    out = R(2, 25, {"categoria_comissao": ["Coworking Graduacao", "CEB"]}, rub=("*",))
    ctx = {"rubrica": "ACORDO DDM", "data_pagamento": date(2026, 9, 10), "categoria_comissao": "padrao"}
    assert rg.resolver([ead, out], ctx).regra["id"] == 1
    assert rg.resolver([ead, out], {**ctx, "categoria_comissao": "CEB", "rubrica": "MATRÍCULA"}).regra["id"] == 2
    assert rg.resolver([ead, out], {**ctx, "categoria_comissao": "Sem Repasse"}).motivo == "sem_regra"
    assert not rg.validar_publicacao({**out, "chave": "nova"}, [ead])          # categorias disjuntas: sem conflito
    assert rg.validar_publicacao(R(3, 20, {"categoria_comissao": ["CEB", "X"]}, rub=("MENSALIDADE",), chave="n"), [out])


def test_meses_pagos_e_evasao_sem_pagamento():
    # 1: saiu sem pagar (evasão sem pagamento); 2: saiu após 2 meses pagos; 3: ativo com 3 meses; 4: ativo sem pagar
    r = m.meses_pagos({2: 2, 3: 3}, {1: "inativo", 2: "inativo", 3: "ativo", 4: "ativo"}, [1, 2, 3, 4])
    assert r["meses_pagos_medio"]["valor"] == Decimal("1.2500")
    assert r["meses_pagos_medio"]["distribuicao"] == {"0": 2, "2": 1, "3": 1}
    assert r["evasao_sem_pagamento"]["valor"] == Decimal("25.00")
    assert r["evasao_sem_pagamento"]["saidas"] == 2 and r["evasao_sem_pagamento"]["saidas_com_pagamento"] == 1
    assert r["nunca_pagaram"]["valor"] == Decimal("50.00")
    assert m.estado_academico([(date(2026, 9, 1), "transferida")], date(2026, 10, 1)) == "inativo"
    assert m.meses_pagos({}, {}, [])["meses_pagos_medio"]["valor"] is None      # coorte vazia: indisponível


def test_vigencia_desde_sempre():
    r = {**R(1, 30, {"categoria_comissao": "Padrão"}, rub=("*",), ini=None), "vigencia_desde_sempre": True}
    ctx = {"rubrica": "MENSALIDADE", "data_pagamento": date(2019, 3, 1), "categoria_comissao": "Padrão"}
    assert rg.resolver([r], ctx).regra["id"] == 1
    assert rg.resolver([{**r, "vigencia_desde_sempre": False}], ctx).motivo == "sem_regra"
    assert not rg.validar_publicacao({**r, "chave": "x"}, [])
    assert rg.validar_publicacao({**r, "chave": "x", "vigencia_inicio": date(2026, 1, 1)}, [])   # os dois: bloqueia
    outra = {**r, "id": 2, "chave": "y", "vigencia_desde_sempre": False, "vigencia_inicio": date(2026, 1, 1)}
    assert any("Conflito" in e for e in rg.validar_publicacao(outra, [r]))                        # sobrepõe "sempre"


def test_comissao_negativa_e_erro_de_linha():
    """Homologação 09/12/2026: estorno de comissão vira erro na prévia (antes derrubava a publicação do lote)."""
    bruto = {"instituicao_codigo": "18", "rgm": "42410339", "titulo": "1", "tipo_titulo": "MENSALIDADE",
             "data_pagamento": "05/09/2026", "tipo_pagamento": "BOLETO", "valor_pago": "100,00", "valor_comissao": "-30,00",
             "descricao_comissao": "EAD 30%"}
    _, erros = imp.normalizar(bruto)
    assert any("valor_comissao negativo" in e for e in erros)


def test_csv_nao_executa_formula():
    from routes.financeiro import _celula_segura
    assert _celula_segura("=HYPERLINK(1)") == "'=HYPERLINK(1)"
    assert _celula_segura("@SOMA(A1)") == "'@SOMA(A1)"
    assert _celula_segura("-12,50") == "-12,50" and _celula_segura("-3") == "-3" and _celula_segura(5) == 5
