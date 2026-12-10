"""Etapa 5 (dashboards) contra um Postgres descartável: rateio, nulos, segmentos, exportação e cache.

Mesmas regras do test_financeiro_pg: só roda com FINANCEIRO_TEST_DSN apontando para um banco *_teste.
"""
from datetime import date
from decimal import Decimal

import pytest

from test_financeiro_pg import DSN, _importar, _regras, cur  # noqa: F401  (fixture)
from test_financeiro_motor import CAB, L1

pytestmark = pytest.mark.skipif(not DSN or "_teste" not in DSN, reason="FINANCEIRO_TEST_DSN (banco *_teste) não definido")

from financeiro import painel  # noqa: E402
from financeiro import repositorio as repo  # noqa: E402

AGO, SET, CORTE = date(2026, 8, 1), date(2026, 9, 1), date(2026, 9, 30)


def _matr(cur, rgm, polo, canal=None, campanha=None, anuncio=None, conf=date(2026, 8, 10)):
    cur.execute("""INSERT INTO fin_matriculas (rgm, instituicao_codigo, data_confirmacao, polo, modalidade, fonte)
                   VALUES (%s,'18',%s,%s,'EAD','teste') RETURNING id""", (rgm, conf, polo))
    mid = cur.fetchone()[0]
    if canal:
        cur.execute("""INSERT INTO fin_atribuicoes (matricula_id, revisao, modelo, modelo_versao, canal, campanha, tracking,
                       confianca, origem) VALUES (%s,1,'ultimo_toque','t',%s,%s,%s,'parcial','teste')""",
                    (mid, canal, campanha, '{"anuncio": "%s"}' % anuncio if anuncio else "{}"))
    return mid


def _base(cur):
    _regras(cur)
    _matr(cur, "42410339", "POLO X", "google", "camp-g", "ad-1")   # paga (L1: comissão R$ 60)
    _matr(cur, "22222222", "POLO Y", "meta", "camp-m")
    _matr(cur, "33333333", "POLO X")                              # sem atribuição gerada
    _importar(cur, CAB, [L1])
    for classe, natureza, v, rateio in (("midia_google", "aquisicao_direto", 10000, "nenhum"),
                                        ("midia_meta", "aquisicao_direto", 20000, "nenhum"),
                                        ("equipe_comercial", "aquisicao_direto", 30000, "nenhum")):
        repo.criar_custo(cur, {"competencia": AGO, "classe": classe, "natureza": natureza, "valor_centavos": v,
                               "rateio_metodo": rateio}, "teste")
    painel.limpar_cache()


def _conferir_midia(cur):
    repo.marcar_cobertura(cur, "custos_midia", AGO, "completo", "teste", "conferido")


def test_executiva_total_sem_cobertura_nao_inventa(cur):
    _base(cur)
    d = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)
    t = d["total"]
    assert t["matriculas_validas"] == 3 and t["matriculas_midia"] == 2
    i = t["indicadores"]
    # custo lançado mas mês não conferido: indisponível, com o numerador visível no detalhe
    assert i["cac_midia"]["valor"] is None and i["cac_midia"]["numerador"] == 30000
    repo.marcar_cobertura(cur, "custos_midia", AGO, "completo", "teste", "conferido")
    painel.limpar_cache()
    d = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)
    t, i = d["total"], d["total"]["indicadores"]
    # mídia entra inteira no total: (100 + 200) / 2 atribuídas a mídia
    assert i["cac_midia"]["valor"] == Decimal("150.00") and i["cac_midia"]["cobertura"] == "validado"
    # caixa sem cobertura marcada: desconhecido, nunca zero
    assert i["ltv_bruto_realizado"]["valor"] is None and t["totais_centavos"]["repasse_caixa"] is None
    assert i["receita_reconhecida_por_matricula"]["valor"] == Decimal("20.00")   # 6000 / 3
    assert t["totais_centavos"]["comissao_reportada"] == 6000
    assert any("sem atribuição" in a for a in d["avisos"])


def test_segmentos_rateio_e_custo_sem_rateio_indisponivel(cur):
    _base(cur)
    _conferir_midia(cur)
    por_polo = {l["grupo"]: l for l in painel.montar(cur, "rentabilidade", {}, AGO, AGO, CORTE, "polo")["linhas"]}
    assert por_polo["POLO X"]["matriculas_validas"] == 2
    assert por_polo["POLO X"]["indicadores"]["cac_midia"]["valor"] == Decimal("100.00")     # só o Google
    assert por_polo["POLO Y"]["indicadores"]["cac_midia"]["valor"] == Decimal("200.00")     # só a Meta
    assert por_polo["POLO X"]["indicadores"]["cac_completo"]["valor"] is None             # equipe sem rateio
    canal = {l["grupo"]: l for l in painel.montar(cur, "canal", {}, AGO, AGO, CORTE, "anuncio")["linhas"]}
    assert set(canal) == {"ad-1", "não informado"}
    # filtro de polo: o total vira segmento (rateado), não pega o custo inteiro
    f = painel.montar(cur, "executiva", {"polo": "polo x"}, AGO, AGO, CORTE, None)["total"]
    assert f["matriculas_validas"] == 2 and f["indicadores"]["cac_midia"]["numerador"] == 10000


def test_coortes_payback_e_cobertura_marcada(cur):
    _base(cur)
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 20), "valor_centavos": 6000}, "teste")
    repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 6000}], "teste", "x")
    repo.confirmar_repasse(cur, rep["id"], "teste", "comprovante")
    for m_ in (AGO, SET):
        repo.marcar_cobertura(cur, "repasses_eduit", m_, "completo", "teste", "conferido")
    c = painel.montar(cur, "payback", {}, AGO, AGO, CORTE, None)["coortes"]
    assert len(c) == 1 and len(c[0]["serie"]) == 2
    assert c[0]["indicadores"]["ltv_bruto_realizado"]["valor"] == Decimal("20.00")   # 6000 / 3, caixa confirmado
    pb = c[0]["payback_bruto_caixa"]
    assert pb["valor"] is None and pb["status"] in ("nao_alcancado", "indeterminado")  # R$ 60 < custo de aquisição
    perm = c[0]["serie"][0]["permanencia_financeira"]
    assert perm["valor"] is None                                        # depende de cobrança: indisponível


def test_qualidade_exportacao_e_cache(cur):
    _base(cur)
    q = painel.montar(cur, "qualidade", {}, AGO, AGO, CORTE, None)
    assert q["taxas"]["matriculas_com_atribuicao_gerada"]["numerador"] == 2
    assert q["taxas"]["matriculas_com_atribuicao_gerada"]["denominador"] == 3
    assert q["taxas"]["pagamentos_vinculados"]["valor"] == Decimal("100.00")
    cab, linhas = painel.linhas_exportacao(painel.montar(cur, "cac", {}, AGO, AGO, CORTE, None))
    assert cab[:3] == ["grupo", "matriculas_validas", "matriculas_midia"] and "cac_midia_status" in cab
    assert len(linhas) == 1 and linhas[0][cab.index("ltv_bruto_realizado")] is None    # nulo exportado como vazio
    chamadas = []
    calc = lambda: chamadas.append(1) or {"x": 1}  # noqa: E731
    painel.com_cache("k", calc)
    painel.com_cache("k", calc)
    painel.com_cache("k", calc, forcar=True)
    assert len(chamadas) == 2
    with pytest.raises(ValueError):
        painel.agrupar(painel.carregar(cur, {}, AGO, AGO, CORTE), "cpf")


def test_matricula_depois_do_corte_fica_fora(cur):
    _base(cur)
    _matr(cur, "44444444", "POLO X", "google", conf=date(2026, 10, 5))
    d = painel.montar(cur, "cac", {}, AGO, date(2026, 10, 1), CORTE, None)
    assert [c["coorte"] for c in d["coortes"]] == [AGO.isoformat()]          # outubro ainda não existia em 30/09
    d = painel.montar(cur, "cac", {}, AGO, date(2026, 10, 1), date(2026, 10, 31), None)
    assert len(d["coortes"]) == 2


def test_ltv_usa_comissao_reportada_como_estimativa(cur):
    """Decisão de 09/12/2026: sem caixa conferido, a entrada do LTV/payback é a comissão reportada (estimativa)."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", conf=date(2026, 9, 2))      # L1: pago em 01/09 (21h → dia seguinte), comissão R$ 60
    _matr(cur, "22222222", "POLO X", conf=date(2026, 9, 3))      # não pagou
    _importar(cur, CAB, [L1])
    painel.limpar_cache()
    d = painel.montar(cur, "executiva", {}, SET, SET, CORTE, None)
    i, t = d["total"]["indicadores"], d["total"]["totais_centavos"]
    ltv = i["ltv_bruto_realizado"]
    assert ltv["valor"] == Decimal("30.00")                       # 6000 reportados / 2 matrículas
    assert ltv["natureza"] == "estimativa" and ltv["base"] == "comissao_reportada" and ltv["cobertura"] == "parcial"
    assert t["repasse_caixa"] is None and t["entradas_estimadas"] == 6000   # estimativa não se passa por caixa
    # mês seguinte sem relatório importado: lacuna, nunca zero
    painel.limpar_cache()
    d = painel.montar(cur, "executiva", {}, SET, SET, date(2026, 10, 31), None)
    assert d["total"]["indicadores"]["ltv_bruto_realizado"]["valor"] is None
    # mês com caixa marcado volta a usar o caixa (nada alocado: zero conferido, não estimativa)
    repo.marcar_cobertura(cur, "repasses_eduit", SET, "completo", "teste", "conferido")
    painel.limpar_cache()
    ltv = painel.montar(cur, "executiva", {}, SET, SET, CORTE, None)["total"]["indicadores"]["ltv_bruto_realizado"]
    assert ltv["valor"] == Decimal("0.00") and "natureza" not in ltv


def test_cobertura_ignora_mes_com_poucos_pagamentos(cur):
    """Arquivo de outubro com 1 pagamento atrasado de junho: junho não vira 'coberto'."""
    _regras(cur)
    def linha(k, serial):
        x = list(L1)
        x[2], x[5], x[7] = str(50000000 + k), f"9{k:04d}/01", serial
        return x
    linhas = [linha(k, 46300.5) for k in range(30)] + [linha(99, 46183.5)]   # 05/10/2026 ×30 e 10/06/2026 ×1
    _importar(cur, CAB, linhas)
    cur.execute("SELECT competencia FROM fin_cobertura WHERE fonte = 'relatorio_repasse' ORDER BY 1")
    assert [r[0] for r in cur.fetchall()] == [date(2026, 10, 1)]


def test_instituicao_140_fora_da_base(cur):
    """09/12/2026: a Eduit não recebe nada da instituição 140 (Cursos Livres), mesmo com comissão no relatório."""
    _regras(cur)
    l140 = list(L1)
    l140[0], l140[2], l140[5] = "140", "70000001", "99999/01"
    _importar(cur, CAB, [L1, l140])
    cur.execute("""SELECT p.instituicao_codigo, COUNT(l.id) FROM fin_pagamentos_aluno p
                   LEFT JOIN fin_lancamentos_comissao l ON l.pagamento_id = p.id AND l.vigente GROUP BY 1 ORDER BY 1""")
    assert cur.fetchall() == [("140", 0), ("18", 2)]            # pagamento registrado, sem comissão
    cur.execute("SELECT COUNT(*) FROM fin_pendencias p JOIN fin_pagamentos_aluno x ON x.id::text = p.entidade_id "
                "WHERE x.instituicao_codigo = '140'")
    assert cur.fetchone()[0] == 0                                 # nem pendência de matrícula
    # lote publicado antes da regra: o reprocessamento retira a comissão (sem apagar)
    cur.execute("""INSERT INTO fin_lancamentos_comissao (pagamento_id, tipo, valor_centavos, fonte, calculo_versao)
                   SELECT id, 'reportada', 6000, 'teste', 't' FROM fin_pagamentos_aluno WHERE instituicao_codigo = '140'""")
    r = repo.reprocessar_comissoes(cur, "teste", "regra nova")
    assert r["retirados_fora_da_base"] == 1
    cur.execute("""SELECT COUNT(*) FILTER (WHERE l.vigente), COUNT(*) FROM fin_lancamentos_comissao l
                   JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id WHERE p.instituicao_codigo = '140'""")
    assert cur.fetchone() == (0, 1)
    assert repo.conciliacao_resumo(cur)[0]["comissao_reportada"] == 6000   # só a da instituição 18


def test_gasto_de_midia_do_mes_libera_o_cac(cur):
    """09/12/2026: gasto de mídia lançado à mão por mês; relançar substitui; branco ≠ zero; libera o CAC."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", "google", "camp-g")
    _matr(cur, "22222222", "POLO Y", "meta", "camp-m")
    _matr(cur, "33333333", "POLO X")
    with pytest.raises(ValueError):
        repo.lancar_midia_mes(cur, AGO, {"google": None, "meta": None}, "teste")
    repo.lancar_midia_mes(cur, AGO, {"google": 10000, "meta": 50000, "outros": None}, "teste")
    r = repo.lancar_midia_mes(cur, AGO, {"google": 10000, "meta": 20000}, "teste")   # corrige o Meta
    assert r == {"competencia": "2026-08-01", "criados": 2, "substituidos": 2, "faltam": []}
    cur.execute("SELECT classe, valor_centavos FROM fin_custos WHERE ativo ORDER BY classe")
    assert cur.fetchall() == [("midia_google", 10000), ("midia_meta", 20000)]          # "outros" em branco: nada lançado
    cur.execute("SELECT status FROM fin_cobertura WHERE fonte = 'custos_midia' AND competencia = %s", (AGO,))
    assert cur.fetchone()[0] == "completo"
    painel.limpar_cache()
    i = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)["total"]["indicadores"]
    assert i["cac_midia"]["valor"] == Decimal("150.00")                                  # (100 + 200) / 2 de mídia


def test_sincronizar_matriculas_situacao_e_foto_do_sync(cur):
    """Homologação 09/12/2026: a situação vem do sync (foto do dia). Corte anterior ao sync = desconhecido,
    nunca 'ativo' (quem saiu antes apareceria ativo e a permanência sairia 100% 'validada')."""
    cur.execute("DROP TABLE IF EXISTS bwipo_painel_base")
    cur.execute("""CREATE TABLE bwipo_painel_base (rgm TEXT PRIMARY KEY, nome TEXT DEFAULT '', situacao TEXT DEFAULT '',
                   data_matricula DATE, polo TEXT, nivel TEXT, ciclo TEXT, tipo_matricula TEXT, turma TEXT,
                   sumiu BOOLEAN DEFAULT FALSE, built_at TIMESTAMPTZ)""")
    try:
        cur.execute("""INSERT INTO bwipo_painel_base (rgm, situacao, data_matricula, polo, sumiu, built_at) VALUES
                       ('50000001', 'EM CURSO', '2026-08-10', 'POLO X', FALSE, '2026-12-08'),
                       ('50000002', 'CANCELADO', '2026-08-12', 'POLO X', FALSE, '2026-12-08'),
                       ('50000003', 'EM CURSO', '2026-08-15', 'POLO X', TRUE,  '2026-12-08')""")
        r = repo.sincronizar_matriculas(cur, "teste")
        assert r["inseridas"] == 3
        painel.limpar_cache()
        perm = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)["total"]["indicadores"]["permanencia_academica_atual"]
        assert perm["valor"] is None and perm["contagens"]["desconhecido"] == 3      # antes da foto: indisponível
        painel.limpar_cache()
        perm = painel.montar(cur, "executiva", {}, AGO, AGO, date(2026, 12, 9), None)["total"]["indicadores"]["permanencia_academica_atual"]
        assert perm["contagens"] == {"ativo": 1, "inativo": 2, "desconhecido": 0}
        assert repo.sincronizar_matriculas(cur, "teste")["eventos"] == 0            # idempotente
    finally:
        cur.execute("DROP TABLE IF EXISTS bwipo_painel_base")


def test_midia_so_google_fica_parcial(cur):
    """Homologação 09/12/2026: só o Google lançado não pode zerar o Meta (cobertura parcial, CAC não validado)."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", "google", "camp-g")
    _matr(cur, "22222222", "POLO Y", "meta", "camp-m")
    r = repo.lancar_midia_mes(cur, AGO, {"google": 10000}, "teste")
    assert r["faltam"] == ["meta"]
    cur.execute("SELECT status FROM fin_cobertura WHERE fonte = 'custos_midia' AND competencia = %s", (AGO,))
    assert cur.fetchone()[0] == "parcial"
    painel.limpar_cache()
    i = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)["total"]["indicadores"]
    assert i["cac_midia"]["cobertura"] != "validado"
    assert repo.lancar_midia_mes(cur, AGO, {"meta": 20000}, "teste")["faltam"] == []
    cur.execute("SELECT status FROM fin_cobertura WHERE fonte = 'custos_midia' AND competencia = %s", (AGO,))
    assert cur.fetchone()[0] == "completo"


def test_executiva_traz_cascata_evolucao_comparacao_e_escopo(cur):
    """Redesenho 10/12/2026: dados prontos para a Visão geral (o front não calcula)."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", "google", "camp-g")
    painel.limpar_cache()
    e = painel.montar(cur, "executiva", {}, AGO, AGO, CORTE, None)
    assert [p["rotulo"].split(" (")[0] for p in e["cascata"]] == [
        "Entrada", "Custos recorrentes", "Contribuição", "Mídia", "Aquisição direta", "Aquisição indireta", "Resultado após aquisição"]
    assert e["cascata"][-1]["valor"] is None                         # sem custos: desconhecido, nunca zero
    assert e["evolucao"][0]["matriculas"] == 1 and e["comparacao"]["matriculas_validas"] == 0
    assert e["comparacao"]["indicadores"]["cac_midia"]["variacao_pct"] is None
    assert e["escopo_por_mes_pagamento"] == "recorte"
    painel.limpar_cache()
    assert painel.montar(cur, "executiva", {"polo": "POLO X"}, AGO, AGO, CORTE, None)["escopo_por_mes_pagamento"] == "global"
    c = painel.montar(cur, "ltv", {}, AGO, AGO, CORTE, None)["coortes"][0]
    assert "custo_aquisicao_centavos" in c and "contribuicao_acumulada_centavos" in c["serie"][0]


def test_caixa_pela_data_do_recebimento_sem_duplicar(cur):
    """Revisão 10/12/2026: pago em setembro, repasse recebido em outubro. Setembro (só relatório) não estima de novo
    o que já foi conciliado; o caixa entra em outubro, mês em que o dinheiro chegou, e não é puxado para setembro."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", conf=date(2026, 9, 2))
    _importar(cur, CAB, [L1])
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 10, 15), "valor_centavos": 6000}, "teste")
    repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 6000}], "teste", "x")
    repo.confirmar_repasse(cur, rep["id"], "teste", "comprovante")
    repo.marcar_cobertura(cur, "repasses_eduit", date(2026, 10, 1), "completo", "teste", "conferido")
    painel.limpar_cache()
    c = painel.montar(cur, "payback", {}, SET, SET, date(2026, 10, 31), None)["coortes"][0]
    s = c["serie"]
    assert [x["repasse_caixa_centavos"] for x in s] == [0, 6000]          # set: estimativa sem o conciliado; out: caixa
    assert [x["natureza_entrada"] for x in s] == ["estimado", "realizado"]
    assert s[-1]["entrada_acumulada_centavos"] == 6000                    # nunca 12000
    # antes do recebimento (corte em 30/09) a mesma baixa ainda é estimativa em setembro
    painel.limpar_cache()
    s = painel.montar(cur, "payback", {}, SET, SET, CORTE, None)["coortes"][0]["serie"]
    assert [x["repasse_caixa_centavos"] for x in s] == [6000]


def test_relogios_separados(cur):
    _regras(cur)
    _matr(cur, "42410339", "POLO X", conf=date(2026, 9, 2))
    _importar(cur, CAB, [L1])
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 10, 15), "valor_centavos": 6000}, "teste")
    repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 6000}], "teste", "x")
    repo.confirmar_repasse(cur, rep["id"], "teste", "comprovante")
    r = {x["mes"]: x for x in painel.relogios(cur, SET, date(2026, 10, 31))}
    assert r["2026-09"]["comissao_por_pagamento_centavos"] == 6000 and r["2026-09"]["caixa_por_recebimento_centavos"] == 0
    assert r["2026-10"]["caixa_por_recebimento_centavos"] == 6000 and r["2026-10"]["comissao_por_pagamento_centavos"] == 0
    assert r["2026-09"]["reportada_nao_conciliada_centavos"] == 0


def test_preparacao_sem_repasses_nao_bloqueia(cur):
    """Revisão 10/12/2026: sem histórico de repasses o módulo funciona com estimativa; a central diz o que falta."""
    _regras(cur)
    _matr(cur, "42410339", "POLO X", conf=date(2026, 9, 2))
    _importar(cur, CAB, [L1])
    p = painel.preparacao(cur, CORTE)
    f = {x["fonte"]: x for x in p["fontes"]}
    assert f["repasses_eduit"]["status"] == "ausente" and not f["repasses_eduit"]["obrigatoria"]
    assert f["relatorio_repasse"]["status"] != "ausente" and f["base_matriculas"]["tem_dado"]
    ind = {x["indicador"]: x["situacao"] for x in p["indicadores"]}
    assert ind["LTV (entrada por aluno)"] == "estimado" and ind["Comissão reportada"] == "reportado"
    assert ind["CAC de mídia"] == "indisponivel"
    assert all(x["acao"]["area"] for x in p["fontes"] + p["configuracoes"])


def test_sugestao_midia_le_meta_e_nao_grava(cur):
    cur.execute("""CREATE TABLE IF NOT EXISTS meta_campaigns (campaign_id TEXT, spend DECIMAL(10,2), date DATE,
                   UNIQUE (campaign_id, date))""")
    cur.execute("INSERT INTO meta_campaigns VALUES ('c1', 100.50, '2026-09-01'), ('c2', 49.50, '2026-09-30'), ('c1', 999, '2026-10-01')")
    s = painel.sugestao_midia(cur, SET)
    assert s["meta"] == "150.00" and s["google"] is None and s["dias_com_dado_meta"] == 2
    assert any("confira" in o for o in s["observacoes"])
    cur.execute("SELECT COUNT(*) FROM fin_custos")
    assert cur.fetchone()[0] == 0


def _turma(cur, chave, codigo, primeira, fim=None):
    cur.execute("""INSERT INTO fin_turmas_calendario (chave, revisao, nivel, modalidade, codigo_turma, inicio_aulas,
                   fim_previsto, primeira_competencia, criado_por) VALUES (%s, 1, 'GRADUACAO', 'EAD', %s, %s, %s, %s, 't')""",
                (chave, codigo, primeira, fim, primeira))


def test_conciliacao_parcial_desconta_so_o_conciliado(cur):
    _base(cur)
    repo.marcar_cobertura(cur, "relatorio_repasse", SET, "completo", "teste", "ok")
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]          # pagamento de L1 é de setembro
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 20), "valor_centavos": 2500}, "teste")
    repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 2500}], "teste", "x")
    repo.confirmar_repasse(cur, rep["id"], "teste", "ok")
    d = painel.carregar(cur, {}, AGO, AGO, CORTE)
    d["filtros_ativos"] = False
    f = next(x for x in d["fatos"].values() if x["reportada"])
    # antes: pagamento com qualquer conciliação saía inteiro da estimativa (R$ 35 sumiam)
    assert f["pendente"][SET] == 3500 and f["caixa"][SET] == 2500
    serie = painel.coortes(d)[0]["serie"]
    assert serie[1]["repasse_caixa_centavos"] == 6000          # 2500 recebidos + 3500 a receber (antes: só 2500)
    # o mês mostra reportada × recebida × a receber, sem somar duas vezes
    a = painel.resultado_mes(cur, SET, SET, SET)["atual"]
    assert (a["repasse_centavos"], a["repasse_recebido_centavos"], a["repasse_a_receber_centavos"]) == (6000, 2500, 3500)
    # resumo de conciliação: lançamento reprocessado (não vigente) não some com o que já foi conciliado
    cur.execute("UPDATE fin_lancamentos_comissao SET vigente = FALSE WHERE id = %s", (lid,))
    cur.execute("""INSERT INTO fin_lancamentos_comissao (pagamento_id, matricula_id, tipo, valor_centavos, competencia,
                   data_referencia, fonte, calculo_versao)
                   SELECT pagamento_id, matricula_id, tipo, valor_centavos, competencia, data_referencia, fonte, calculo_versao
                   FROM fin_lancamentos_comissao WHERE id = %s""", (lid,))
    assert repo.conciliacao_resumo(cur)[0]["repasse_alocado"] == 2500


def test_permanencia_financeira_pela_turma_real(cur):
    _base(cur)
    _turma(cur, "com-1", "2026/2 · Agosto", AGO, date(2027, 1, 31))
    cur.execute("UPDATE fin_matriculas SET turma_chave = 'com-1' WHERE rgm IN ('42410339', '22222222')")
    d = painel.montar(cur, "permanencia", {}, AGO, AGO, CORTE, None)
    assert d["coortes"][0]["serie"][0]["permanencia_financeira"]["numerador"] == 0      # agosto: ninguém pagou
    pf = d["coortes"][0]["serie"][1]["permanencia_financeira"]
    # setembro: 2 com turma (1 pagou), 1 sem turma fica fora da base e a cobertura vira parcial
    assert (pf["numerador"], pf["denominador"], pf["cobertura"]) == (1, 2, "parcial")
    t = d["turmas"][0]
    assert t["turma"] == "2026/2 · Agosto" and t["matriculas"] == 2 and t["meses_vividos"] == 2
    assert (t["mensalidades_esperadas"], t["mensalidades_pagas"]) == (4, 1)
    assert t["sem_base_de_cobranca"] == 1
    # comparação por ciclo real do Dashboard Comercial (não jan–jun/jul–dez)
    cur.execute("CREATE TABLE IF NOT EXISTS ciclos_comercial (nome TEXT, dt_inicio DATE, dt_fim DATE NOT NULL)")
    cur.execute("INSERT INTO ciclos_comercial VALUES ('26.2', '2026-08-01', '2027-01-31')")
    s = painel.montar(cur, "permanencia", {}, AGO, AGO, CORTE, None)["semestres"]
    assert s[0]["semestre"] == "2026/2" and s[0]["tipo"] == "ciclo"


def test_fechamento_e_comparacao_de_ciclos(cur):
    _base(cur)
    for classe, nat in (("midia_google", "aquisicao_direto"), ("midia_meta", "aquisicao_direto"), ("ferramentas", "recorrente")):
        repo.criar_custo(cur, {"competencia": SET, "classe": classe, "natureza": nat, "valor_centavos": 1000}, "teste")
    r = painel.resultado_mes(cur, SET, SET, SET)
    assert r["atual"]["fechamento"] == "provisorio"
    assert {i["item"]: i["ok"] for i in r["checklist"]} == {"relatorio": True, "midia": True, "despesas": True,
                                                              "repasse_recebido": False}
    repo.fechar_mes(cur, SET, "teste", "conferido com o financeiro")
    a = painel.resultado_mes(cur, SET, SET, SET)["atual"]
    assert a["fechamento"] == "conferido" and a["margem_pct"] == 50.0          # (6000 − 3000) / 6000
    repo.criar_custo(cur, {"competencia": SET, "classe": "outros", "natureza": "outros", "valor_centavos": 100}, "teste")
    assert painel.resultado_mes(cur, SET, SET, SET)["atual"]["fechamento"] == "alterado_apos_fechamento"
    repo.reabrir_mes(cur, SET, "teste", "custo novo")
    assert painel.resultado_mes(cur, SET, SET, SET)["atual"]["fechamento"] == "provisorio"
    with pytest.raises(ValueError, match="Falta para conferir"):
        repo.fechar_mes(cur, AGO, "teste", "x")                         # agosto sem relatório
    cur.execute("CREATE TABLE IF NOT EXISTS ciclos_comercial (nome TEXT, dt_inicio DATE, dt_fim DATE NOT NULL)")
    cur.execute("INSERT INTO ciclos_comercial VALUES ('26.2', '2026-09-01', '2026-11-30'), ('26.1', '2026-02-01', '2026-04-30')")
    c = painel.ciclos_comparados(cur, ["26.2", "26.1", "26.2"])
    assert [x["rotulo"] for x in c["ciclos"]] == ["2026/2", "2026/1"]
    a2 = c["ciclos"][0]
    assert a2["situacao"] == "incompleto" and a2["meses_completos"] == 1 and a2["serie"][0]["resultado_acumulado_centavos"] == 2900
    assert a2["serie"][1]["resultado_acumulado_centavos"] is None
    # 2026/1 não tem mês completo: nada comparável, com aviso
    assert c["meses_comparaveis"] == 0 and c["avisos"]
    with pytest.raises(ValueError, match="não encontrado"):
        painel.ciclos_comparados(cur, ["99.9"])
