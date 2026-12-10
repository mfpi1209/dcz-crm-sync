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
        self.bases: dict[str, tuple[int, date, list[dict]]] = {}  # relatórios da aba Atual por competência

    recalculos = 0
    comissao: list = []

    def recalcular_repasse(self, cur):
        self.recalculos += 1

    def gravar_comissao(self, cur, linhas, arquivo, usuario):
        novas = [l for l in linhas if l not in self.comissao]
        self.comissao.extend(novas)
        return len(novas)

    def resumo_comissao(self, cur):
        datas = sorted(l["data_pgto"] for l in self.comissao)
        return {"pagamentos": len(self.comissao), "de": datas[0].isoformat() if datas else None,
                "ate": datas[-1].isoformat() if datas else None, "enviado_em": None}

    def base_da_atual(self, cur, competencia, antes_de):
        b = self.bases.get(competencia)
        return b if b and b[1] < antes_de else None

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
    m.comissao = []
    for nome in ("rodada_do_dia", "ultima_rodada", "alunos_da_rodada_anterior", "matriculados_do_momento",
                 "gravar_competencia", "base_da_atual", "recalcular_repasse", "gravar_comissao", "resumo_comissao"):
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
    assert r.get_json()["error"].startswith("x.xlsx: Use a planilha")  # o front mostra `error` quando é 400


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

# ── leitura, exportação e apagar (Task 4) ─────────────────────────────────

def _linha(rid, data, comp, **v):
    base = {c: 0 for c in dbh.CAMPOS_RESUMO}
    base.update(v)
    return {"rodada_id": rid, "data": data, "competencia": comp, **base}


LINHAS = [
    _linha(1, "2026-12-09", "2026-08", alunos_devendo=10, valor_aberto=1000.0, base_alunos=10, pagaram_rodada=0),
    _linha(1, "2026-12-09", "2026-09", alunos_devendo=20, valor_aberto=2000.0, base_alunos=20, pagaram_rodada=0),
    _linha(2, "2027-01-09", "2026-08", alunos_devendo=7, valor_aberto=800.0, base_alunos=10, pagaram_rodada=3,
           valor_pago_rodada=300.0, valor_recuperado=300.0, pagaram_total=3, pct_recuperado_alunos=30.0),
]


@pytest.fixture
def leitura(monkeypatch, mem):
    chamadas = {}

    def linhas_resumo(cur, rodada_ids, competencias):
        chamadas["resumo"] = (rodada_ids, competencias)
        return [l for l in LINHAS if (not rodada_ids or l["rodada_id"] in rodada_ids)
                and (not competencias or l["competencia"] in competencias)]

    def alunos_pagina(cur, rodada_id, competencia, situacao, pagina, por_pagina=50):
        chamadas["alunos"] = (rodada_id, competencia, situacao, pagina, por_pagina)
        return [{"rgm": "1", "nome": "Ana", "polo": "Polo", "curso": "ADM", "competencia": "2026-08",
                 "valor_aberto": 0.0, "valor_anterior": 100.0, "situacao": "pagou",
                 "situacao_matriculado": "EM CURSO"}], 1

    monkeypatch.setattr(dbh, "linhas_resumo", linhas_resumo)
    monkeypatch.setattr(dbh, "alunos_pagina", alunos_pagina)
    monkeypatch.setattr(dbh, "listar_rodadas", lambda cur: [
        {"id": 2, "data": "2027-01-09", "arquivos": [{"competencia": "2026-08"}]},
        {"id": 1, "data": "2026-12-09", "arquivos": [{"competencia": "2026-08"}, {"competencia": "2026-09"}]}])
    monkeypatch.setattr(dbh, "apagar_ultima_rodada", lambda cur, rid: rid == 2)
    return chamadas


def test_resumo_monta_series_e_posicao(cli, leitura):
    d = cli.get("/api/inadimplencia/historico/resumo").get_json()
    assert [r["data"] for r in d["rodadas"]] == ["2026-12-09", "2027-01-09"]
    assert d["competencias"] == [{"value": "2026-08", "label": "Agosto/2026"},
                                 {"value": "2026-09", "label": "Setembro/2026"}]
    ago = next(s for s in d["series"] if s["competencia"] == "2026-08")
    assert ago["label"] == "Agosto/2026" and [p["alunos_devendo"] for p in ago["pontos"]] == [10, 7]
    pos = d["posicao"]
    assert pos["data"] == "2027-01-09"
    assert {t["competencia"]: t["alunos_devendo"] for t in pos["tabela"]} == {"2026-08": 7, "2026-09": 20}
    assert pos["cartoes"]["alunos_devendo"] == 27 and pos["cartoes"]["valor_aberto"] == 2800.0
    assert pos["cartoes"]["pagaram"] == 3 and pos["cartoes"]["valor_recuperado"] == 300.0


def test_resumo_filtra_rodadas_e_competencias(cli, leitura):
    d = cli.get("/api/inadimplencia/historico/resumo?rodadas=1&competencias=2026-09").get_json()
    assert leitura["resumo"] == ([1], ["2026-09"])
    assert d["posicao"]["data"] == "2026-12-09" and d["posicao"]["cartoes"]["alunos_devendo"] == 20


def test_resumo_sem_rodadas(cli, leitura, monkeypatch):
    monkeypatch.setattr(dbh, "linhas_resumo", lambda cur, r, c: [])
    d = cli.get("/api/inadimplencia/historico/resumo").get_json()
    assert d["series"] == [] and d["posicao"] is None


def test_rodadas_lista(cli, leitura):
    d = cli.get("/api/inadimplencia/historico/rodadas").get_json()
    assert [r["id"] for r in d["rodadas"]] == [2, 1]


def test_alunos_paginado(cli, leitura):
    d = cli.get("/api/inadimplencia/historico/alunos?rodada=2&competencia=2026-08&situacao=pagou&pagina=2").get_json()
    assert leitura["alunos"] == (2, "2026-08", "pagou", 2, 50)
    assert d["total"] == 1 and d["pagina"] == 2 and d["por_pagina"] == 50 and d["alunos"][0]["rgm"] == "1"


def test_alunos_situacao_invalida_400(cli, leitura):
    assert cli.get("/api/inadimplencia/historico/alunos?rodada=2&situacao=xpto").status_code == 400


def test_alunos_csv_sem_cpf_telefone_email(cli, leitura):
    r = cli.get("/api/inadimplencia/historico/alunos?rodada=2&formato=csv")
    assert r.status_code == 200 and r.mimetype == "text/csv"
    assert "inadimplencia_historico_2027-01-09.csv" in r.headers["Content-Disposition"]
    texto = r.data.decode("utf-8-sig")
    linhas = texto.strip().splitlines()
    assert linhas[0] == "RGM;Nome;Polo;Curso;Competência;Valor em aberto;Valor anterior;Situação;Situação no Matriculados"
    assert linhas[1] == "1;Ana;Polo;ADM;Agosto/2026;0,00;100,00;Pagou;EM CURSO"
    assert leitura["alunos"][4] == 0  # exportação traz tudo, sem paginar


def test_apagar_so_admin(cli, leitura, monkeypatch):
    with cli.session_transaction() as s:
        s.update(role="consultor", user_id=5)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: bool(p))
    assert cli.delete("/api/inadimplencia/historico/rodada/2").status_code == 403


def test_apagar_nao_ultima_409(cli, leitura):
    assert cli.delete("/api/inadimplencia/historico/rodada/1").status_code == 409
    assert cli.delete("/api/inadimplencia/historico/rodada/2").get_json() == {"ok": True}


def test_leitura_exige_pagina_inadimplencia(cli, leitura, monkeypatch):
    with cli.session_transaction() as s:
        s.update(role="consultor", user_id=5)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: "update" in p)
    for url in ("/api/inadimplencia/historico/rodadas", "/api/inadimplencia/historico/resumo",
                "/api/inadimplencia/historico/alunos?rodada=2"):
        assert cli.get(url).status_code == 403, url

def test_arquivo_corrompido_nao_derruba_os_outros(cli, mem):
    """Revisão final: .xlsx corrompido (ex.: HTML salvo como .xlsx) vira erro só dele, os outros gravam."""
    r = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)])), ("quebrado.xlsx", io.BytesIO(b"<html>nao e xlsx</html>")),
                     ("set.xlsx", _planilha([("3", SET, 70.0)]))])
    d = r.get_json()
    assert r.status_code == 200
    assert sorted(mem.gravado) == [(1, "2026-08"), (1, "2026-09")]
    erro = next(a for a in d["arquivos"] if a["nome"] == "quebrado.xlsx")
    assert "não foi possível ler" in erro["erro"].lower()

def _entry(rgm, valor):
    return {"rgm_digits": rgm, "aluno": f"Aluno {rgm}", "polo": "Polo", "curso": "ADM", "vencimento": "10/08/2026",
            "valor": str(valor)}


def test_primeira_vez_da_competencia_usa_o_relatorio_da_aba_atual_como_base(cli, mem):
    """09/12: sem rodada anterior no Histórico, a base é o último relatório da aba Atual daquele mês."""
    mem.bases["2026-08"] = (331, date(2026, 10, 8), [_entry("1", 100), _entry("2", 50), _entry("9", 10)])
    d = _envia(cli, [("ago.xlsx", _planilha([("2", AGO, 60.0)]))]).get_json()
    item = d["arquivos"][0]
    assert item["base"] == {"data": "2026-10-08", "origem": "Aba Atual (relatório #331)"}
    assert item["pagaram"] == 1 and item["sem_matricula"] == 1 and item["alunos"] == 1  # 1 EM CURSO pagou; 9 sumiu
    base = next(g for (rid, c), g in mem.gravado.items() if mem.rodadas[rid] == date(2026, 10, 8))
    assert base["arquivo"] == "Aba Atual (relatório #331)" and base["titulos"] == 3
    assert {a.situacao for a in base["alunos"]} == {"devendo"} and base["resumo"]["base_alunos"] == 3
    hoje = mem.gravado[(next(r for r, dt in mem.rodadas.items() if dt == date(2026, 12, 9)), "2026-08")]
    assert hoje["resumo"]["base_alunos"] == 3 and hoje["resumo"]["pct_recuperado_alunos"] == round(100 / 3, 2)


def test_sem_relatorio_na_atual_a_primeira_rodada_e_a_base(cli, mem):
    d = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))]).get_json()
    assert d["arquivos"][0]["base"] is None and len(mem.rodadas) == 1


def test_relatorio_da_atual_do_mesmo_dia_nao_vira_base(cli, mem):
    mem.bases["2026-08"] = (482, date(2026, 12, 9), [_entry("1", 100)])
    d = _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))]).get_json()
    assert d["arquivos"][0]["base"] is None and len(mem.rodadas) == 1


def test_reenvio_no_mesmo_dia_nao_cria_outra_base(cli, mem):
    mem.bases["2026-08"] = (331, date(2026, 10, 8), [_entry("1", 100), _entry("2", 50)])
    _envia(cli, [("ago.xlsx", _planilha([("2", AGO, 60.0)]))])
    d = _envia(cli, [("ago.xlsx", _planilha([("2", AGO, 60.0)]))]).get_json()
    assert sorted(mem.rodadas.values()) == [date(2026, 10, 8), date(2026, 12, 9)]
    assert d["arquivos"][0]["base"] is None and d["arquivos"][0]["pagaram"] == 1  # comparou com a base já gravada

# ── Comissão / repasse (09/12/2026) ──────────────────────────────────────

CAB_COMISSAO = ["Código Instituição", "Nome Instituição", "RGM Aluno", "Nome  do Aluno", "Curso", "Nr. Titulo",
                "Tipo Titulo", "Data Pgto", "Tipo Pgto.", "Descrição Comissão", "Valor Pago", "Valor Comissão"]


def _planilha_comissao(linhas) -> io.BytesIO:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(CAB_COMISSAO)
    for rgm, dia, pct, pago, comissao in linhas:
        ws.append([18, "UNICID", int(rgm), "Fulano", "ADM", "26205/06", "MENSALIDADE", datetime(2026, 11, dia), "PIX",
                   f"Comissão por percentual de {pct:.2f}% -> Padrão", pago, comissao])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


def test_comissao_upload_le_a_planilha_grava_e_recalcula(cli, mem):
    arq = _planilha_comissao([("50000001", 10, 30, 200.0, 60.0), ("50000002", 20, 0, 150.0, 0)])
    r = cli.post("/api/inadimplencia/historico/comissao", data={"file": (arq, "comissao.xlsx")},
                 content_type="multipart/form-data")
    d = r.get_json()
    assert r.status_code == 200 and d["linhas"] == 2 and d["novas"] == 2
    assert d["comissao"]["de"] == "2026-11-10" and d["comissao"]["ate"] == "2026-11-20"
    assert mem.recalculos == 1
    l0 = mem.comissao[0]
    assert l0["rgm"] == "50000001" and l0["pct"] == 30.0 and l0["valor_comissao"] == 60.0
    assert l0["data_pgto"] == date(2026, 11, 10) and l0["titulo"] == "26205/06" and l0["forma"] == "PIX"
    assert "nome" not in " ".join(l0)  # sem o nome do aluno


def test_comissao_formato_errado_400(cli, mem):
    r = cli.post("/api/inadimplencia/historico/comissao", data={"file": (_planilha([("1", AGO, 1.0)]), "x.xlsx")},
                 content_type="multipart/form-data")
    assert r.status_code == 400 and "comissão" in r.get_json()["error"].lower() and not mem.comissao


def test_comissao_exige_pagina_update(cli, mem, monkeypatch):
    with cli.session_transaction() as s:
        s.update(role="consultor", user_id=5)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: "inadimplencia" in p)
    r = cli.post("/api/inadimplencia/historico/comissao",
                 data={"file": (_planilha_comissao([("50000001", 10, 30, 200.0, 60.0)]), "c.xlsx")},
                 content_type="multipart/form-data")
    assert r.status_code == 403 and not mem.comissao


def test_upload_da_rodada_recalcula_o_repasse(cli, mem):
    _envia(cli, [("ago.xlsx", _planilha([("1", AGO, 100.0)]))])
    assert mem.recalculos == 1


def test_resumo_traz_repasse_em_aberto_30_e_repasse_recuperado():
    linhas = [_linha(1, "2026-12-09", "2026-08", alunos_devendo=7, valor_aberto=1000.0, repasse_recuperado=80.0,
                     pagou_sem_comissao=2)]
    d = rota.montar_resumo(linhas)
    assert d["series"][0]["pontos"][0]["repasse_aberto"] == 300.0
    t = d["posicao"]["tabela"][0]
    assert t["repasse_aberto"] == 300.0 and t["repasse_recuperado"] == 80.0 and t["pagou_sem_comissao"] == 2
    assert d["posicao"]["cartoes"]["repasse_aberto"] == 300.0 and d["posicao"]["cartoes"]["repasse_recuperado"] == 80.0
    assert d["pct_repasse_especulado"] == 30

# ── Só admin vê valores (10/12/2026) ─────────────────────────────────────

_DINHEIRO = ("valor", "repasse", "media_por_aluno", "pct_recuperado_valor", "pagou_sem_comissao", "pct_repasse")


def _tem_dinheiro(obj) -> list[str]:
    achados = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if any(k.startswith(p) or p in k for p in _DINHEIRO):
                achados.append(k)
            achados += _tem_dinheiro(v)
    elif isinstance(obj, list):
        for x in obj:
            achados += _tem_dinheiro(x)
    return achados


def _comum(cli, monkeypatch):
    with cli.session_transaction() as s:
        s.update(role="supervisor", user_id=5)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: "inadimplencia" in p)


def test_resumo_sem_valores_para_quem_nao_e_admin(cli, leitura, monkeypatch):
    _comum(cli, monkeypatch)
    d = cli.get("/api/inadimplencia/historico/resumo").get_json()
    assert _tem_dinheiro(d) == []
    assert d["completo"] is False
    assert d["posicao"]["cartoes"]["alunos_devendo"] == 27 and d["posicao"]["cartoes"]["pagaram"] == 3
    assert [p["alunos_devendo"] for p in d["series"][0]["pontos"]] == [10, 7]


def test_resumo_completo_para_admin(cli, leitura):
    d = cli.get("/api/inadimplencia/historico/resumo").get_json()
    assert d["completo"] is True and "repasse_recuperado" in d["posicao"]["cartoes"]


def test_lista_de_alunos_e_exportacao_so_admin(cli, leitura, monkeypatch):
    _comum(cli, monkeypatch)
    assert cli.get("/api/inadimplencia/historico/alunos?rodada=2").status_code == 403
    assert cli.get("/api/inadimplencia/historico/alunos?rodada=2&formato=csv").status_code == 403
