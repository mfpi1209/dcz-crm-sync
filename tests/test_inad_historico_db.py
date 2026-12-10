"""Camada de banco do Histórico de inadimplência, contra o Postgres de verdade.

Só roda com INAD_HIST_TEST_BANCO=1. Usa o .env indicado em INAD_HIST_TEST_ENV (ou o do painel)
e trabalha num schema temporário `inad_hist_teste_<aleatório>`, apagado no fim: as tabelas reais
não são tocadas.
"""
from __future__ import annotations

import os
import uuid
from datetime import date
from pathlib import Path

import pytest

from services import inad_historico_db as dbh
from services.inad_historico import AlunoAberto, classificar, resumir

pytestmark = pytest.mark.skipif(os.getenv("INAD_HIST_TEST_BANCO") != "1",
                                reason="testes de banco só com INAD_HIST_TEST_BANCO=1")


@pytest.fixture
def cur():
    import psycopg2
    from dotenv import dotenv_values

    env = dotenv_values(os.getenv("INAD_HIST_TEST_ENV") or Path(__file__).resolve().parents[1] / ".env")
    conn = psycopg2.connect(host=env.get("DB_HOST"), port=env.get("DB_PORT") or "5432", user=env.get("DB_USER"),
                            password=env.get("DB_PASS"), dbname=env.get("DB_NAME") or "dcz_sync")
    schema = f"inad_hist_teste_{uuid.uuid4().hex[:10]}"
    c = conn.cursor()
    try:
        c.execute(f"CREATE SCHEMA {schema}")
        c.execute(f"SET search_path TO {schema}")
        c.execute("CREATE TABLE xl_snapshots (id SERIAL PRIMARY KEY, tipo TEXT, filename TEXT, row_count INT, "
                  "uploaded_at TIMESTAMPTZ DEFAULT NOW(), nivel TEXT)")
        c.execute("CREATE TABLE xl_rows (id SERIAL PRIMARY KEY, snapshot_id INT, data JSONB)")
        dbh.criar_tabelas(c)
        yield c
    finally:
        conn.rollback()
        c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.commit()
        conn.close()


def _ab(rgm, valor):
    return AlunoAberto(rgm=rgm, nome=f"Aluno {rgm}", polo="Polo", curso="ADM", valor=valor, qtd_titulos=1)


def _grava(cur, data, comp, atual, matriculados=None, arquivo="a.xlsx"):
    rid = dbh.rodada_do_dia(cur, data, "teste")
    anterior = dbh.alunos_da_rodada_anterior(cur, comp, data)
    alunos = classificar(anterior, atual, matriculados or {})
    dbh.gravar_competencia(cur, rid, comp, arquivo, len(atual), "teste", None, alunos, resumir(alunos))
    return rid


def test_grava_e_le_uma_competencia(cur):
    _grava(cur, date(2026, 12, 9), "2026-08", {"1": _ab("1", 100), "2": _ab("2", 50)})
    rodadas = dbh.listar_rodadas(cur)
    assert [r["data"] for r in rodadas] == ["2026-12-09"]
    assert [a["competencia"] for a in rodadas[0]["arquivos"]] == ["2026-08"]
    linhas = dbh.linhas_resumo(cur, None, None)
    assert len(linhas) == 1 and linhas[0]["alunos_devendo"] == 2 and float(linhas[0]["valor_aberto"]) == 150


def test_reenvio_no_mesmo_dia_substitui(cur):
    d = date(2026, 12, 9)
    _grava(cur, d, "2026-08", {"1": _ab("1", 100), "2": _ab("2", 50)})
    _grava(cur, d, "2026-08", {"1": _ab("1", 100), "2": _ab("2", 50), "3": _ab("3", 10)})
    cur.execute("SELECT COUNT(*) FROM inad_hist_aluno")
    assert cur.fetchone()[0] == 3
    cur.execute("SELECT COUNT(*), MIN(situacao), MAX(situacao) FROM inad_hist_resumo r "
                "JOIN inad_hist_aluno a USING (rodada_id, competencia)")
    total, smin, smax = cur.fetchone()
    assert total == 3 and smin == smax == "devendo"  # não reclassificou contra si mesma
    cur.execute("SELECT COUNT(*) FROM inad_hist_resumo")
    assert cur.fetchone()[0] == 1


def test_rodada_anterior_e_por_competencia(cur):
    _grava(cur, date(2026, 12, 1), "2026-08", {"1": _ab("1", 100)})
    _grava(cur, date(2026, 12, 5), "2026-09", {"9": _ab("9", 70)})
    ant = dbh.alunos_da_rodada_anterior(cur, "2026-08", date(2026, 12, 10))
    assert [a.rgm for a in ant] == ["1"] and ant[0].valor_aberto == 100 and ant[0].em_base
    assert dbh.alunos_da_rodada_anterior(cur, "2026-08", date(2026, 12, 1)) is None
    assert dbh.ultima_rodada(cur)[1] == date(2026, 12, 5)


def test_segunda_rodada_classifica_quem_pagou(cur):
    _grava(cur, date(2026, 12, 9), "2026-08", {"1": _ab("1", 100), "2": _ab("2", 50)})
    rid = _grava(cur, date(2027, 1, 9), "2026-08", {"2": _ab("2", 60)}, {"1": "EM CURSO"})
    alunos, total = dbh.alunos_pagina(cur, rid, "2026-08", "pagou", 1)
    assert total == 1 and alunos[0]["rgm"] == "1" and float(alunos[0]["valor_anterior"]) == 100


def test_matriculados_do_momento_pega_o_ultimo_snapshot(cur):
    import json
    cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, uploaded_at) "
                "VALUES ('matriculados', 'velho.xlsx', 1, NOW() - interval '1 day') RETURNING id")
    velho = cur.fetchone()[0]
    cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count) VALUES ('matriculados', 'novo.xlsx', 2) RETURNING id")
    novo = cur.fetchone()[0]
    cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count) VALUES ('inadimplentes', 'x.xlsx', 1)")
    for sid, rgm, sit in [(velho, "1", "CANCELADO"), (novo, "1", "EM CURSO"), (novo, "2", "TRANCADO")]:
        cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, %s::jsonb)",
                    (sid, json.dumps({"rgm_digits": rgm, "situacao": sit})))
    sid, sits = dbh.matriculados_do_momento(cur)
    assert sid == novo and sits == {"1": "EM CURSO", "2": "TRANCADO"}


def test_apaga_so_a_ultima(cur):
    r1 = _grava(cur, date(2026, 12, 1), "2026-08", {"1": _ab("1", 100)})
    r2 = _grava(cur, date(2026, 12, 5), "2026-08", {"1": _ab("1", 100)})
    assert dbh.apagar_ultima_rodada(cur, r1) is False
    assert dbh.apagar_ultima_rodada(cur, r2) is True
    cur.execute("SELECT COUNT(*) FROM inad_hist_aluno WHERE rodada_id = %s", (r2,))
    assert cur.fetchone()[0] == 0
    assert [r["id"] for r in dbh.listar_rodadas(cur)] == [r1]


def test_alunos_pagina_filtra_situacao_e_conta_total(cur):
    rid = _grava(cur, date(2026, 12, 9), "2026-08", {str(i): _ab(str(i), 10) for i in range(1, 61)})
    alunos, total = dbh.alunos_pagina(cur, rid, "2026-08", None, 2)
    assert total == 60 and len(alunos) == 10
    assert dbh.alunos_pagina(cur, rid, None, "pagou", 1) == ([], 0)
    assert set(alunos[0]) >= {"rgm", "nome", "polo", "curso", "competencia", "valor_aberto", "valor_anterior",
                              "situacao", "situacao_matriculado"}
    assert "cpf" not in alunos[0]

def test_base_da_atual_pega_o_ultimo_relatorio_da_competencia_antes_da_data(cur):
    import json
    ids = {}
    for nome, nivel, dias in (("velho", "2026-08", 3), ("novo", "2026-08", 1), ("hoje", "2026-08", 0), ("outro", "2026-09", 1)):
        cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, nivel, uploaded_at) "
                    "VALUES ('inadimplentes', %s, 1, %s, NOW() - make_interval(days => %s)) RETURNING id", (nome, nivel, dias))
        ids[nome] = cur.fetchone()[0]
        cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, %s::jsonb)",
                    (ids[nome], json.dumps({"rgm_digits": nome, "valor": "10", "vencimento": "10/08/2026"})))
    cur.execute("SELECT (NOW() AT TIME ZONE 'America/Sao_Paulo')::date")
    hoje = cur.fetchone()[0]
    sid, quando, entries = dbh.base_da_atual(cur, "2026-08", hoje)
    assert sid == ids["novo"] and quando < hoje and [e["rgm_digits"] for e in entries] == ["novo"]
    assert dbh.base_da_atual(cur, "2026-07", hoje) is None

def test_base_da_atual_prefere_o_ultimo_relatorio_do_proprio_mes(cur):
    """09/12: a base é como o mês da competência fechou (último relatório dentro do próprio mês)."""
    import json
    ids = {}
    for quando in ("2026-10-06 10:00-03", "2026-10-31 11:00-03", "2026-11-03 10:00-03", "2026-12-08 12:00-03"):
        cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, nivel, uploaded_at) "
                    "VALUES ('inadimplentes', 'x', 1, '2026-10', %s) RETURNING id", (quando,))
        ids[quando[:10]] = cur.fetchone()[0]
        cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, %s::jsonb)",
                    (ids[quando[:10]], json.dumps({"rgm_digits": quando[:10], "valor": "1", "vencimento": "10/10/2026"})))
    sid, quando, _ = dbh.base_da_atual(cur, "2026-10", date(2026, 12, 9))
    assert sid == ids["2026-10-31"] and quando == date(2026, 10, 31)
    # rodada antes do fim do mês: só vale o que já existia até ali
    sid, quando, _ = dbh.base_da_atual(cur, "2026-10", date(2026, 10, 20))
    assert sid == ids["2026-10-06"]

def _com(rgm, dia, comissao, pago=200.0, titulo="26205/06"):
    return {"rgm": rgm, "titulo": titulo, "tipo_titulo": "MENSALIDADE", "data_pgto": date(2026, 11, dia),
            "forma": "PIX", "pct": 30.0, "valor_pago": pago, "valor_comissao": comissao}


def test_comissao_grava_sem_duplicar_e_resume(cur):
    assert dbh.gravar_comissao(cur, [_com("1", 10, 30.0), _com("2", 12, 15.0)], "c.xlsx", "teste") == 2
    assert dbh.gravar_comissao(cur, [_com("1", 10, 30.0), _com("3", 20, 9.0)], "c.xlsx", "teste") == 1
    r = dbh.resumo_comissao(cur)
    assert r["pagamentos"] == 3 and r["de"] == "2026-11-10" and r["ate"] == "2026-11-20"


def test_recalcular_repasse_grava_no_resumo_da_rodada(cur):
    _grava(cur, date(2026, 8, 31), "2026-08", {"1": _ab("1", 200), "2": _ab("2", 100), "3": _ab("3", 50)})
    rid = _grava(cur, date(2026, 12, 9), "2026-08", {"3": _ab("3", 60)}, {"1": "EM CURSO", "2": "EM CURSO"})
    dbh.gravar_comissao(cur, [_com("1", 10, 45.0), _com("1", 25, 55.0)], "c.xlsx", "teste")  # 2 sem comissão
    dbh.recalcular_repasse(cur)
    linha = next(l for l in dbh.linhas_resumo(cur, [rid], None))
    assert linha["repasse_recuperado"] == 60.0  # teto: 200 × 30%
    assert linha["pagou_sem_comissao"] == 1
    base = next(l for l in dbh.linhas_resumo(cur, None, None) if l["data"] == "2026-08-31")
    assert base["repasse_recuperado"] == 0 and base["pagou_sem_comissao"] == 0

def test_repasse_conta_pagamento_depois_do_dia_25_mesmo_antes_da_base(cur):
    """Novembro: base 30/11, mas quem pagou em 28/11 já pagava atrasado (corte 25/11)."""
    _grava(cur, date(2026, 11, 30), "2026-11", {"1": _ab("1", 200), "2": _ab("2", 100)})
    rid = _grava(cur, date(2026, 12, 9), "2026-11", {}, {"1": "EM CURSO", "2": "EM CURSO"})
    dbh.gravar_comissao(cur, [_com("1", 28, 50.0), _com("2", 20, 30.0)], "c.xlsx", "teste")
    dbh.recalcular_repasse(cur)
    linha = next(l for l in dbh.linhas_resumo(cur, [rid], None))
    assert linha["repasse_recuperado"] == 50.0  # 28/11 conta; 20/11 foi antes do corte
    assert linha["pagou_sem_comissao"] == 1
