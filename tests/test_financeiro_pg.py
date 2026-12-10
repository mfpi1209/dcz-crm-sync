"""Módulo financeiro contra um Postgres de verdade (descartável).

Só roda com FINANCEIRO_TEST_DSN apontando para um banco cujo nome termina em
`_teste` (nunca o dcz_sync). Exemplo local:
    docker run -d --rm --name fin-pg-teste -e POSTGRES_PASSWORD=teste -e POSTGRES_USER=fin \
        -e POSTGRES_DB=dcz_fin_teste -p 127.0.0.1:55433:5432 postgres:16-alpine
    FINANCEIRO_TEST_DSN="host=127.0.0.1 port=55433 user=fin password=teste dbname=dcz_fin_teste"
Com FINANCEIRO_ARQUIVO_REAL=<caminho do .xlsx> também importa o relatório real duas vezes.
"""
import os
from datetime import date
from decimal import Decimal

import pytest

DSN = os.getenv("FINANCEIRO_TEST_DSN", "")
pytestmark = pytest.mark.skipif(not DSN or "_teste" not in DSN, reason="FINANCEIRO_TEST_DSN (banco *_teste) não definido")

from financeiro import importador as imp  # noqa: E402
from financeiro import repositorio as repo  # noqa: E402
from test_financeiro_motor import CAB, L1, L2  # noqa: E402


@pytest.fixture()
def cur():
    import psycopg2
    conn = psycopg2.connect(DSN)
    c = conn.cursor()
    repo.desinstalar(c)
    repo.instalar(c)
    repo.instalar(c)          # idempotente
    conn.commit()
    yield c
    conn.rollback()
    repo.desinstalar(c)
    conn.commit()
    conn.close()


def _importar(cur, cab, linhas, nome="r.xlsx"):
    conteudo = repr((cab, linhas)).encode()
    iid, ja = repo.criar_importacao(cur, imp.FONTE_REPASSE, imp.FORMATO_REPASSE, nome, imp.hash_arquivo(conteudo), "teste")
    prev = imp.preparar(cab, linhas, set())
    ch = repo.chaves_existentes(cur, [l["chave_evento"] for l in prev["linhas"] if l["chave_evento"]])
    repo.preencher_chave_base(cur)                      # o mesmo caminho da rota de prévia
    bases = repo.bases_existentes(cur, [imp.chave_base(l["normalizado"]) for l in prev["linhas"]
                                        if l["chave_evento"] and l["chave_evento"] not in ch])
    repo.gravar_previa(cur, iid, imp.preparar(cab, linhas, ch, bases), ja)
    return iid, repo.publicar_importacao(cur, iid, "teste")


def _regras(cur):
    repo.arquivar_regra(cur, _id(cur, "ead-30"), "teste", "teste usa regras próprias")
    repo.arquivar_regra(cur, _id(cur, "outros-25"), "teste", "teste usa regras próprias")
    for nome, pct, esc in (("Padrão 30", 30, {"categoria_comissao": "Padrão"}), ("Cowork 25", 25, {"categoria_comissao": "Coworking Graduacao"})):
        r = repo.salvar_regra(cur, {"nome": nome, "percentual": pct, "escopo": esc, "rubricas": ["*"],
                                    "vigencia_inicio": date(2026, 1, 1)}, "teste", None)
        repo.publicar_regra(cur, r["id"], "teste", "teste")


def _id(cur, chave):
    cur.execute("SELECT id FROM fin_regras_comissao WHERE chave = %s AND status = 'publicada'", (chave,))
    return cur.fetchone()[0]


def _matricula(cur, rgm, inst=None, conf=date(2026, 8, 10)):
    cur.execute("INSERT INTO fin_matriculas (rgm, instituicao_codigo, data_confirmacao, fonte) VALUES (%s,%s,%s,'teste') RETURNING id",
                (rgm, inst, conf))
    return cur.fetchone()[0]


def test_migracao_regras_confirmadas_publicadas(cur):
    cur.execute("SELECT chave, status, vigencia_inicio, vigencia_desde_sempre, rubricas, percentual FROM fin_regras_comissao ORDER BY chave")
    assert cur.fetchall() == [("ead-30", "publicada", None, True, ["*"], Decimal("30.0000")),
                              ("outros-25", "publicada", None, True, ["*"], Decimal("25.0000"))]
    with pytest.raises(ValueError):   # já publicada: não republica
        cur.execute("SELECT id FROM fin_regras_comissao WHERE chave = 'ead-30'")
        repo.publicar_regra(cur, cur.fetchone()[0], "teste", "x")


def test_importacao_idempotente_comissao_e_pendencias(cur):
    _regras(cur)
    mid = _matricula(cur, "42410339", "18")
    _, p1 = _importar(cur, CAB, [L1, L2])
    assert p1["pagamentos_novos"] == 2 and p1["comissao_apurada"] == 6000 and p1["comissao_reportada"] == 6000
    _, p2 = _importar(cur, CAB, [L1, L2], "de-novo.xlsx")
    assert p2["pagamentos_novos"] == 0
    cur.execute("SELECT COUNT(*), SUM(valor_recebido_centavos) FROM fin_pagamentos_aluno")
    assert cur.fetchone() == (2, 20000)
    cur.execute("SELECT matricula_id, vinculo FROM fin_pagamentos_aluno WHERE natureza = 'pagamento'")
    assert cur.fetchone() == (mid, "exato")
    # RGM desconhecido e linha sem regra (categoria nova) → pendências, não comissão zero
    L3 = list(L1); L3[2] = "99999999"; L3[9] = "Comissão por percentual de 25.00% -> CEB"
    _, p3 = _importar(cur, CAB, [L3])
    cur.execute("SELECT tipo FROM fin_pendencias ORDER BY tipo")
    assert [r[0] for r in cur.fetchall()] == ["sem_matricula", "sem_regra"]
    cur.execute("SELECT COUNT(*) FROM fin_lancamentos_comissao WHERE tipo = 'apurada'")
    assert cur.fetchone()[0] == 1


def test_conciliacao_nao_excede_saldo_e_metricas(cur):
    _regras(cur)
    _matricula(cur, "42410339", "18")
    _importar(cur, CAB, [L1])
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 20), "valor_centavos": 4000}, "teste")
    assert repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 4000}], "teste", "x")["saldo_restante"] == 0
    with pytest.raises(ValueError):
        repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 1}], "teste", "x")
    # homologação 09/12/2026: repasse não quita a comissão apurada do mesmo pagamento (caixa contado duas vezes)
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'apurada' AND vigente")
    lid_ap = cur.fetchone()[0]
    rep2 = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 21), "valor_centavos": 100}, "teste")
    with pytest.raises(ValueError, match="só quita"):
        repo.alocar(cur, rep2["id"], [{"lancamento_id": lid_ap, "valor_centavos": 100}], "teste", "x")
    import psycopg2
    cur.execute("SAVEPOINT s")
    with pytest.raises(psycopg2.Error):   # trigger barra mesmo sem passar pelo serviço
        cur.execute("INSERT INTO fin_conciliacoes_repasse (repasse_id, lancamento_id, valor_centavos, criado_por) VALUES (%s,%s,1,'x')",
                    (rep["id"], lid))
    cur.execute("ROLLBACK TO SAVEPOINT s")
    repo.confirmar_repasse(cur, rep["id"], "teste", "comprovante")
    resumo = repo.conciliacao_resumo(cur)
    assert resumo[0]["comissao_reportada"] == 6000 and resumo[0]["repasse_alocado"] == 4000
    assert resumo[0]["saldo_a_repassar_estimado"] == 2000

    # sem cobertura marcada, LTV fica indisponível (desconhecido ≠ zero)
    r = repo.metricas_coorte(cur, date(2026, 8, 1), date(2026, 10, 15), {})
    assert r["matriculas_validas"] == 1 and r["indicadores"]["ltv_bruto_realizado"]["valor"] is None
    assert r["indicadores"]["cac_midia"]["valor"] is None
    for m_ in ("2026-08", "2026-09"):
        repo.marcar_cobertura(cur, "repasses_eduit", date.fromisoformat(m_ + "-01"), "completo", "teste", "conferido")
    r = repo.metricas_coorte(cur, date(2026, 8, 1), date(2026, 9, 30), {})
    assert r["indicadores"]["ltv_bruto_realizado"]["valor"] == Decimal("40.00")
    assert repo.gravar_calculo(cur, r, {}, date(2026, 9, 30), "teste") > 0
    # aluno que sumiu do SIAA sem nunca pagar = evasão sem pagamento (zero meses)
    mid2 = _matricula(cur, "11111111", "18")
    cur.execute("INSERT INTO fin_eventos_academicos (matricula_id, tipo, data_vigencia, fonte) VALUES (%s, 'transferida', %s, 't')",
                (mid2, date(2026, 9, 5)))
    r = repo.metricas_coorte(cur, date(2026, 8, 1), date(2026, 9, 30), {})
    ind = r["indicadores"]
    assert ind["meses_pagos_medio"]["valor"] == Decimal("0.5000") and ind["evasao_sem_pagamento"]["valor"] == Decimal("50.00")


def test_turma_revisao_e_auditoria(cur):
    t, imp1 = repo.salvar_turma(cur, {"nivel": "GRAD", "modalidade": "EAD", "codigo_turma": "2026/2",
                                       "inicio_aulas": date(2026, 8, 3), "primeira_competencia": date(2026, 8, 1)}, "teste", None)
    with pytest.raises(ValueError):
        repo.salvar_turma(cur, {**t, "inicio_aulas": date(2026, 8, 10)}, "teste", None)   # sem motivo
    t2, imp2 = repo.salvar_turma(cur, {**t, "inicio_aulas": date(2026, 8, 10)}, "teste", "data corrigida")
    assert t2["revisao"] == 2 and imp2["requer_reprocessamento"]
    cur.execute("SELECT COUNT(*) FROM fin_turmas_calendario WHERE chave = %s", (t["chave"],))
    assert cur.fetchone()[0] == 2
    cur.execute("SELECT acao FROM fin_auditoria WHERE entidade = 'turma' ORDER BY id")
    assert [r[0] for r in cur.fetchall()] == ["criar", "revisar"]


def test_sem_repasse_fora_da_base_e_matricula_2027_1_pendente(cur):
    _regras(cur)
    _matricula(cur, "42410339", "18")
    sem = list(L1); sem[9] = "Comissão por percentual de 0.00% -> Sem Repasse"; sem[11] = 0
    mat = list(L1); mat[5] = "27101/06"; mat[6] = "MATRÍCULA"; mat[9] = "Comissão por percentual de 30.00% -> Padrão"
    mat26 = list(mat); mat26[5] = "26201/06"
    _, p = _importar(cur, CAB, [sem, mat, mat26])
    assert p["fora_da_base"] == 1 and p["aguardando_definicao"] == 1
    cur.execute("SELECT tipo FROM fin_pendencias")
    assert [r[0] for r in cur.fetchall()] == ["valor_a_definir"]
    cur.execute("SELECT COUNT(*) FROM fin_lancamentos_comissao WHERE tipo = 'apurada'")
    assert cur.fetchone()[0] == 1                      # só a matrícula de 2026/2
    assert repo.conciliacao_resumo(cur)[0]["sem_apuracao"] == 1   # a de 2027/1; a "Sem Repasse" não conta


def test_pagamento_orfao_religado_depois_da_matricula(cur):
    _, p = _importar(cur, CAB, [L1])                      # matrícula ainda não existe
    cur.execute("SELECT COUNT(*) FROM fin_pendencias WHERE tipo = 'sem_matricula' AND status = 'aberta'")
    assert cur.fetchone()[0] == 1
    mid = _matricula(cur, "42410339", "18")
    assert repo.revincular_pagamentos(cur, "teste") == {"religados": 1, "ambiguos": 0}
    cur.execute("SELECT matricula_id FROM fin_pagamentos_aluno")
    assert cur.fetchone()[0] == mid
    cur.execute("SELECT COUNT(*) FROM fin_lancamentos_comissao WHERE matricula_id = %s", (mid,))
    assert cur.fetchone()[0] == 2                         # reportada + apurada
    cur.execute("SELECT status FROM fin_pendencias WHERE tipo = 'sem_matricula'")
    assert cur.fetchone()[0] == "resolvida"
    assert repo.preencher_cursos(cur) == 1
    cur.execute("SELECT curso FROM fin_matriculas WHERE id = %s", (mid,))
    assert cur.fetchone()[0] == "ENFERMAGEM"
    assert repo.gerar_atribuicoes(cur, "teste")["matriculas"] == 0   # sem tabelas do Bwipo: avisa, não quebra


@pytest.mark.skipif(not os.getenv("FINANCEIRO_ARQUIVO_REAL"), reason="FINANCEIRO_ARQUIVO_REAL não definido")
def test_relatorio_real_duas_vezes(cur):
    caminho = os.environ["FINANCEIRO_ARQUIVO_REAL"]
    with open(caminho, "rb") as f:
        conteudo = f.read()
    cab, linhas = imp.ler_arquivo(conteudo, caminho)
    # usa as regras semeadas (publicadas, desde sempre)
    _, p1 = _importar(cur, cab, linhas, "real.xlsx")
    _, p2 = _importar(cur, cab, linhas, "real-de-novo.xlsx")
    cur.execute("SELECT COUNT(*), SUM(valor_recebido_centavos) FROM fin_pagamentos_aluno")
    n, soma = cur.fetchone()
    print("\nREAL:", {"linhas": len(linhas), "pagamentos": n, "recebido": soma, "pub1": p1, "pub2_novos": p2["pagamentos_novos"]})
    assert p2["pagamentos_novos"] == 0 and n == p1["pagamentos_novos"]


def test_historico_de_matriculas_liga_veteranos(cur):
    """Homologação 09/12/2026: histórico antigo acrescenta RGM novo, nunca sobrescreve, e religa pagamentos."""
    from financeiro import historico
    _regras(cur)
    _importar(cur, CAB, [L1])                                   # pagamento sem matrícula na base
    cur.execute("SELECT COUNT(*) FROM fin_pagamentos_aluno WHERE matricula_id IS NULL")
    assert cur.fetchone()[0] == 1
    cab = ["RGM", "Data Matrícula", "Instituição", "Situação"]
    linhas = [["42410339", "01/03/2024", "18", "EM CURSO"], ["42410339", "01/03/2024", "18", "EM CURSO"],
              ["", "01/03/2024", "18", ""], ["555", "31/02/2024", "18", ""]]
    p = historico.previa(cur, cab, linhas)
    assert p["novas"] == 1 and p["repetidas_no_arquivo"] == 1 and p["pagamentos_sem_matricula_que_ligam"] == 1
    assert p["invalidas"] == {"rgm ausente": 1, "data de matrícula inválida": 1} and p["por_mes"] == {"2024-03": 1}
    cur.execute("SELECT COUNT(*) FROM fin_matriculas")
    assert cur.fetchone()[0] == 0                               # prévia não grava
    with pytest.raises(ValueError):
        historico.gravar(cur, cab, linhas, "teste", "")
    g = historico.gravar(cur, cab, linhas, "teste", "carga do histórico")
    assert g["gravadas"] == 1 and g["revinculo"]["religados"] == 1
    cur.execute("SELECT COUNT(*) FROM fin_pagamentos_aluno WHERE matricula_id IS NULL")
    assert cur.fetchone()[0] == 0
    cur.execute("SELECT COUNT(*) FROM fin_eventos_academicos")
    assert cur.fetchone()[0] == 0                               # situação do arquivo não vira evento sem data
    assert historico.gravar(cur, cab, linhas, "teste", "de novo")["gravadas"] == 0
    with pytest.raises(ValueError, match="obrigatórias"):
        historico.previa(cur, ["NOME"], [["x"]])


def test_comissao_revisada_nao_entra_de_novo(cur):
    """Auditoria 10/12/2026: a instituição corrige a comissão de uma baixa num relatório posterior.
    A chave do evento muda (inclui a comissão), mas a baixa é a mesma: não soma de novo, vira pendência."""
    _regras(cur)
    _matricula(cur, "42410339", "18")
    _importar(cur, CAB, [L1])
    i = next(k for k, c in enumerate(CAB) if "Valor" in c and "Comiss" in c)
    l1b = list(L1)
    l1b[i] = "99,99"
    iid, r = _importar(cur, CAB, [l1b], nome="r2.xlsx")
    cur.execute("SELECT totais FROM fin_importacoes WHERE id = %s", (iid,))
    assert cur.fetchone()[0]["comissao_revisada"] == 1
    cur.execute("SELECT COUNT(*) FROM fin_pagamentos_aluno")
    assert cur.fetchone()[0] == 1                                   # não entrou de novo
    cur.execute("SELECT COUNT(*) FROM fin_lancamentos_comissao WHERE tipo = 'reportada' AND vigente")
    assert cur.fetchone()[0] == 1                                   # a reportada não somou
    cur.execute("SELECT detalhes->>'nova_comissao_centavos' FROM fin_pendencias WHERE tipo = 'comissao_revisada' AND status = 'aberta'")
    assert cur.fetchone()[0] == "9999"


def test_turma_vem_do_dashboard_comercial(cur):
    cur.execute("""CREATE TEMP TABLE ciclos_comercial (id SERIAL PRIMARY KEY, nome TEXT, dt_inicio DATE, dt_fim DATE);
                   CREATE TEMP TABLE turmas_comercial (id SERIAL PRIMARY KEY, nome TEXT, nivel TEXT, ciclo_id INT,
                                                       dt_inicio DATE, dt_fim DATE)""")
    cur.execute("INSERT INTO ciclos_comercial (nome, dt_inicio, dt_fim) VALUES ('26.2', '2026-07-01', '2026-12-31') RETURNING id")
    cid = cur.fetchone()[0]
    cur.execute("""INSERT INTO turmas_comercial (nome, nivel, ciclo_id, dt_inicio, dt_fim) VALUES
                   ('Agosto', 'Graduação', %s, '2026-08-01', '2026-08-31'),
                   ('Agosto', 'Pós-Graduação', %s, '2026-08-01', '2026-08-31'),
                   ('Setembro', 'Graduação', %s, '2026-09-30', '2026-09-01')""", (cid, cid, cid))   # invertida
    ids = {}
    for rgm, nivel, conf in [("901", "Graduação", date(2026, 8, 10)), ("902", "Pós-Graduação", date(2026, 8, 31)),
                             ("903", "Pós-Graduação", date(2026, 9, 15)), ("904", "Técnico", date(2026, 8, 10)),
                             ("905", "Graduação", date(2026, 10, 2)), ("906", "Graduação", date(2026, 8, 12))]:
        ids[rgm] = _matricula(cur, rgm, conf=conf)
        cur.execute("UPDATE fin_matriculas SET nivel = %s, polo = 'POLO X' WHERE id = %s", (nivel, ids[rgm]))
    manual, _ = repo.salvar_turma(cur, {"nivel": "GRAD", "modalidade": "EAD", "codigo_turma": "especial",
                                        "inicio_aulas": date(2026, 8, 3)}, "teste", None)
    repo.vincular_turma(cur, [ids["906"]], manual["chave"], "teste", "decisão manual")
    r = repo.sincronizar_turmas_comerciais(cur, "teste")
    assert (r["turmas"], r["criadas"], r["revisadas"]) == (3, 3, 0)
    cur.execute("SELECT f.rgm, t.codigo_turma, t.nivel FROM fin_matriculas f LEFT JOIN fin_turmas_calendario t "
                "ON t.chave = f.turma_chave AND t.vigente WHERE f.id = ANY(%s) ORDER BY f.rgm", (list(ids.values()),))
    assert cur.fetchall() == [("901", "2026/2 · Agosto", "Graduação"), ("902", "2026/2 · Agosto", "Pós-Graduação"),
                              ("903", "2026/2 · Setembro", "Graduação"),   # sem turma de pós em setembro: vale a da data
                              ("904", None, None), ("905", None, None), ("906", "especial", "GRAD")]
    # rodar de novo sem mudança não cria revisão
    assert repo.sincronizar_turmas_comerciais(cur, "teste")["criadas"] == 0
    # 1ª competência informada no Financeiro sobrevive a uma mudança de data no comercial
    cur.execute("SELECT chave FROM fin_turmas_calendario WHERE vigente AND codigo_turma = '2026/2 · Agosto' AND nivel = 'Graduação'")
    chave = cur.fetchone()[0]
    with pytest.raises(ValueError):
        repo.salvar_turma(cur, {"chave": chave, "primeira_competencia": date(2026, 9, 1)}, "teste", None)
    repo.salvar_turma(cur, {"chave": chave, "primeiro_pagamento": date(2026, 9, 10)}, "teste", "boleto em setembro")
    cur.execute("UPDATE turmas_comercial SET dt_fim = '2026-08-20' WHERE nome = 'Agosto' AND nivel = 'Graduação'")
    r = repo.sincronizar_turmas_comerciais(cur, "teste")
    assert r["revisadas"] == 1
    cur.execute("""SELECT revisao, primeira_competencia, primeiro_pagamento, fim_previsto
                   FROM fin_turmas_calendario WHERE chave = %s AND vigente""", (chave,))
    assert cur.fetchone() == (3, date(2026, 9, 1), date(2026, 9, 10), date(2026, 8, 20))
    # turma apagada no comercial deixa de valer e a matrícula fica sem turma
    cur.execute("DELETE FROM turmas_comercial WHERE nome = 'Setembro'")
    assert repo.sincronizar_turmas_comerciais(cur, "teste")["removidas"] == 1
    cur.execute("SELECT turma_chave FROM fin_matriculas WHERE id = %s", (ids["903"],))
    assert cur.fetchone()[0] is None


def test_resultado_do_mes_do_repasse(cur):
    from financeiro import painel
    _regras(cur)
    _matricula(cur, "42410339", "18")
    _importar(cur, CAB, [L1, L2])
    m = painel.ultimo_mes_repasse(cur)
    assert m is not None
    r = painel.resultado_mes(cur, m)
    a = r["atual"]
    # repasse = comissão reportada dos pagamentos do mês; sem despesa lançada o resultado é desconhecido, não zero
    assert a["tem_relatorio"] and a["repasse_centavos"] == 6000 and a["alunos_pagantes"] == 1
    assert a["despesas_centavos"] is None and a["resultado_centavos"] is None
    assert any("Nenhuma despesa" in x for x in r["avisos"])
    cur.execute("""INSERT INTO fin_custos (competencia, classe, natureza, valor_centavos, criado_por)
                   VALUES (%s, 'equipe_comercial', 'recorrente', 2500, 'teste')""", (m,))
    r = painel.resultado_mes(cur, m)
    assert (r["atual"]["despesas_centavos"], r["atual"]["resultado_centavos"]) == (2500, 3500)
    assert any("mídia" in x for x in r["avisos"])                 # sem mídia lançada: despesas incompletas
    assert r["despesas_por_classe"][0]["rotulo"] == "Equipe comercial"
    # mês sem relatório fica sem repasse (não zero)
    vazio = painel.resultado_mes(cur, date(2020, 1, 1))["atual"]
    assert not vazio["tem_relatorio"] and vazio["repasse_centavos"] is None


def test_resultado_por_ciclo_soma_os_meses_do_ciclo(cur):
    from financeiro import painel
    _regras(cur)
    _matricula(cur, "42410339", "18")
    _importar(cur, CAB, [L1, L2])
    m = painel.ultimo_mes_repasse(cur)
    ini, fim = painel.soma_meses(m, -2), painel.soma_meses(m, 3)
    cur.execute("""INSERT INTO fin_custos (competencia, classe, natureza, valor_centavos, criado_por)
                   VALUES (%s, 'midia_google', 'aquisicao_direto', 1000, 'teste'), (%s, 'ferramentas', 'recorrente', 700, 'teste')""",
                (m, ini))
    r = painel.resultado_mes(cur, m, ini, fim)
    assert [x["mes"] for x in r["serie"]][0] == ini.strftime("%Y-%m") and len(r["serie"]) == 6
    t = r["total"]
    # repasse e despesas somam o que existe; resultado só com os meses completos (repasse e despesa)
    assert (t["repasse_centavos"], t["despesas_centavos"], t["resultado_centavos"]) == (6000, 1700, 5000)
    assert (t["meses"], t["meses_com_relatorio"], t["meses_completos"]) == (6, 1, 1)


def test_editar_custo_troca_o_lancamento_e_audita(cur):
    c = repo.criar_custo(cur, {"competencia": date(2026, 11, 1), "classe": "ferramentas", "natureza": "recorrente",
                               "valor_centavos": 10000, "descricao": "CRM"}, "teste")
    novo = repo.editar_custo(cur, c["id"], 12500, date(2026, 12, 1), "teste", "valor errado")
    ativos = repo.listar_custos(cur)
    assert [x["id"] for x in ativos] == [novo["id"]]
    assert novo["valor_centavos"] == 12500 and novo["competencia"] == date(2026, 12, 1) and novo["descricao"] == "CRM"
    cur.execute("SELECT motivo, antes->>'valor_centavos', depois->>'valor_centavos' FROM fin_auditoria "
                "WHERE entidade = 'custo' AND acao = 'editar'")
    assert cur.fetchone() == ("valor errado", "10000", "12500")
    with pytest.raises(ValueError, match="não encontrado"):
        repo.editar_custo(cur, c["id"], 1, None, "teste", "x")   # o antigo já está inativo
    with pytest.raises(ValueError, match="Nada mudou"):
        repo.editar_custo(cur, novo["id"], 12500, None, "teste", "x")
    # gasto de mídia do mês corrige o valor, mas não troca de mês
    repo.lancar_midia_mes(cur, date(2026, 11, 1), {"google": 50000, "meta": 30000}, "teste")
    g = next(x for x in repo.listar_custos(cur) if x["classe"] == "midia_google")
    with pytest.raises(ValueError, match="não muda de mês"):
        repo.editar_custo(cur, g["id"], 50000, date(2026, 10, 1), "teste", "x")
    g2 = repo.editar_custo(cur, g["id"], 55000, None, "teste", "conferido no Ads")
    assert g2["fonte"] == "midia_mensal" and g2["competencia"] == date(2026, 11, 1)


def test_cancelar_repasse_so_sem_alocacao(cur):
    _regras(cur)
    _matricula(cur, "42410339", "18")
    _importar(cur, CAB, [L1])
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE tipo = 'reportada'")
    lid = cur.fetchone()[0]
    rep = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 20), "valor_centavos": 4000, "documento": "NF 1"}, "teste")
    conc = repo.alocar(cur, rep["id"], [{"lancamento_id": lid, "valor_centavos": 4000}], "teste", "x")
    assert conc["alocados"] == 1
    with pytest.raises(ValueError, match="alocação ativa"):
        repo.cancelar_repasse(cur, rep["id"], "teste", "lançado errado")
    cur.execute("SELECT id FROM fin_conciliacoes_repasse WHERE repasse_id = %s", (rep["id"],))
    repo.desfazer_alocacao(cur, cur.fetchone()[0], "teste", "x")
    repo.confirmar_repasse(cur, rep["id"], "teste", "ok")
    repo.cancelar_repasse(cur, rep["id"], "teste", "lançado errado")
    cur.execute("SELECT situacao FROM fin_repasses_recebidos WHERE id = %s", (rep["id"],))
    assert cur.fetchone()[0] == "cancelado"
    assert next(r for r in repo.listar_repasses(cur) if r["id"] == rep["id"])["falta_alocar_centavos"] == 0
    with pytest.raises(ValueError, match="já cancelado"):
        repo.cancelar_repasse(cur, rep["id"], "teste", "x")
    # o mesmo documento pode ser lançado de novo, agora certo
    rep2 = repo.criar_repasse(cur, {"data_recebimento": date(2026, 9, 21), "valor_centavos": 3900, "documento": "NF 1"}, "teste")
    assert rep2["id"] != rep["id"]
