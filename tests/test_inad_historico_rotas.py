"""Rotas do Histórico de inadimplência, com a camada de banco trocada por uma memória."""
from __future__ import annotations

import io
from datetime import date, datetime

import flask
import openpyxl
import pytest

import permissoes
from routes import inad_historico as rota
from services import inad_historico_db as dbh

CABECALHO = ["RGM", "Aluno", "CPF", "Celular", "Whatsapp", "Email pessoal", "Email Acadêmico", "Polo", "Curso",
             "Esc. Cobrança", "Tipo Título", "Vencimento", "Aviso", "Valor"]


def _planilha(titulos: list[tuple[str, datetime, float]], total=True) -> io.BytesIO:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(CABECALHO)
    for rgm, venc, valor in titulos:
        ws.append([rgm, f"Aluno {rgm}", "123.456.789-00", "11999990000", "", "a@b.c", "", "Polo", "ADM", "X",
                   "MENSALIDADE", venc, "", valor])
    if total:
        ws.append([None] * 13 + [sum(t[2] for t in titulos)])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


AGO = datetime(2026, 8, 10)
SET = datetime(2026, 9, 10)


class Memoria:
    """Banco de mentira com as mesmas funções de services.inad_historico_db."""

    def __init__(self):
        self.rodadas: dict[int, date] = {}
        self.gravado: dict[tuple[int, str], dict] = {}

    def rodada_do_dia(self, cur, data, usuario):
        for rid, d in self.rodadas.items():
            if d == data:
                return rid
        rid = len(self.rodadas) + 1
        self.rodadas[rid] = data
        return rid

    def ultima_rodada(self, cur):
        if not self.rodadas:
            return None
        rid = max(self.rodadas, key=lambda r: self.rodadas[r])
        return rid, self.rodadas[rid]

    def alunos_da_rodada_anterior(self, cur, competencia, antes_de):
        cands = [(self.rodadas[r], g["alunos"]) for (r, c), g in self.gravado.items()
                 if c == competencia and self.rodadas[r] < antes_de]
        return max(cands, key=lambda x: x[0])[1] if cands else None

    def matriculados_do_momento(self, cur):
        return 77, {"1": "EM CURSO"}

    def gravar_competencia(self, cur, rodada_id, competencia, arquivo, titulos, usuario, mid, alunos, resumo):
        self.gravado[(rodada_id, competencia)] = {"arquivo": arquivo, "titulos": titulos, "alunos": alunos,
                                                  "resumo": resumo, "matriculados": mid}


class _Cur:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Conn:
    def cursor(self):
        return _Cur()

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


@pytest.fixture
def mem(monkeypatch):
    m = Memoria()
    for nome in ("rodada_do_dia", "ultima_rodada", "alunos_da_rodada_anterior", "matriculados_do_momento",
                 "gravar_competencia"):
        monkeypatch.setattr(dbh, nome, getattr(m, nome))
    monkeypatch.setattr(rota, "get_conn", lambda: _Conn())
    monkeypatch.setattr(rota, "_hoje", lambda: date(2026, 12, 9))
    monkeypatch.delenv("INAD_HIST_PERMITIR_DATA", raising=False)
    return m


@pytest.fixture
def cli(mem):
    app = flask.Flask(__name__)
    app.secret_key = "teste"
    app.register_blueprint(rota.inad_historico_bp)
    c = app.test_client()
    with c.session_transaction() as s:
        s.update(authenticated=True, user_id=1, username="ana", role="admin")
    return c


def _envia(cli, arquivos, **form):
    data = {"files": [(buf, nome) for nome, buf in arquivos], **form}
    return cli.post("/api/inadimplencia/historico/upload", data=data, content_type="multipart/form-data")


def test_upload_grava_por_competencia(cli, mem):
    r = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0), ("1", AGO, 20.0), ("2", AGO, 50.0)])),
                     ("set.xlsx", _planilha([("3", SET, 70.0)]))])
    d = r.get_json()
    assert r.status_code == 200 and d["ok"] and d["rodada"]["data"] == "2026-12-09"
    por = {a["competencia"]: a for a in d["arquivos"]}
    assert por["2026-08"]["titulos"] == 3 and por["2026-08"]["alunos"] == 2
    assert por["2026-09"]["alunos"] == 1 and por["2026-09"]["nome"] == "set.xlsx"
    g = mem.gravado[(1, "2026-08")]
    assert g["matriculados"] == 77 and g["resumo"]["valor_aberto"] == 170.0


def test_upload_nao_guarda_cpf_nem_contato(cli, mem):
    _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))])
    aluno = mem.gravado[(1, "2026-08")]["alunos"][0]
    assert "123.456.789" not in repr(aluno) and "11999990000" not in repr(aluno) and "a@b.c" not in repr(aluno)


def test_upload_parcial_grava_o_bom(cli, mem):
    misto = _planilha([("1", AGO, 10.0), ("2", SET, 10.0)])
    r = _envia(cli, [("bom.xlsx", _planilha([("1", AGO, 100.0)])), ("misto.xlsx", misto)])
    d = r.get_json()
    assert r.status_code == 200
    erros = [a for a in d["arquivos"] if "erro" in a]
    assert len(erros) == 1 and erros[0]["nome"] == "misto.xlsx" and "competência predominante" in erros[0]["erro"]
    assert list(mem.gravado) == [(1, "2026-08")]


def test_upload_formato_errado(cli, mem):
    wb = openpyxl.Workbook()
    wb.active.append(["Nome", "Valor"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    r = _envia(cli, [("x.xlsx", buf)])
    assert r.status_code == 400 and "Alunos com mensalidade em aberto" in r.get_json()["arquivos"][0]["erro"]


def test_upload_sem_arquivo_valido_400(cli, mem):
    r = _envia(cli, [("notas.txt", io.BytesIO(b"oi"))])
    assert r.status_code == 400 and not mem.gravado


def test_segundo_envio_classifica_contra_a_rodada_anterior(cli, mem, monkeypatch):
    _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0), ("2", AGO, 50.0)]))])
    monkeypatch.setattr(rota, "_hoje", lambda: date(2027, 1, 9))
    d = _envia(cli, [("ago.xlsx", _planilha([("2", AGO, 60.0)]))]).get_json()
    assert d["arquivos"][0]["pagaram"] == 1 and d["arquivos"][0]["alunos"] == 1


def test_data_rodada_so_com_a_variavel(cli, mem):
    r = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))], data_rodada="2027-01-09")
    assert r.status_code == 400 and not mem.gravado


def test_data_rodada_nao_volta_no_tempo(cli, mem, monkeypatch):
    monkeypatch.setenv("INAD_HIST_PERMITIR_DATA", "1")
    assert _envia(cli, [("a.xlsx", _planilha([("1", AGO, 100.0)]))], data_rodada="2027-01-09").status_code == 200
    r = _envia(cli, [("a.xlsx", _planilha([("1", AGO, 100.0)]))], data_rodada="2026-12-20")
    assert r.status_code == 400 and "anterior" in r.get_json()["error"]


def test_upload_exige_pagina_update(cli, mem, monkeypatch):
    with cli.session_transaction() as s:
        s.update(role="consultor", user_id=5)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: "inadimplencia" in p)
    r = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))])
    assert r.status_code == 403 and not mem.gravado
