"""Match & Merge (03/12): destino único = Bwipo. Sem rede, sem Postgres, sem Bwipo real.

O que se garante aqui: o corpo `crm` é ignorado, sem `BWIPO_CRM_TOKEN` nada roda (503), as rotas
exigem a página `match_merge`, o limite recusa 0/negativo (400) e nenhuma menção a Kommo sobra no
código do Match & Merge.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest
from flask import Flask

import match_merge_lib
import permissoes
import routes.match_merge as mm
from helpers import ALL_PAGES

RAIZ = Path(__file__).resolve().parent.parent
ROTAS_MM = {
    "mm_clear_uploads", "mm_data_corte", "mm_exec_status", "mm_execute", "mm_logs",
    "mm_preview", "mm_preview_export", "mm_process", "mm_status", "mm_upload", "mm_upload_info",
}


class _SincronoThread:
    """Roda o alvo na hora, para o teste não depender de thread em segundo plano."""

    def __init__(self, target=None, daemon=None, **_):
        self._target = target

    def start(self):
        self._target()


@pytest.fixture(autouse=True)
def estado_limpo(monkeypatch, tmp_path):
    monkeypatch.setattr(mm, "UPLOAD_DIR", tmp_path / "up")
    (tmp_path / "up").mkdir()
    monkeypatch.setattr(mm, "_running", False)
    monkeypatch.setattr(mm, "_result", None)
    monkeypatch.setattr(mm, "_exec_running", False)
    monkeypatch.setattr(mm, "_exec_result", None)
    mm._logs.clear()
    mm._exec_logs.clear()
    monkeypatch.setattr(mm.threading, "Thread", _SincronoThread)
    monkeypatch.setenv("BWIPO_CRM_TOKEN", "eduit_teste")


@pytest.fixture
def cli():
    app = Flask("mm_teste")
    app.secret_key = "x"
    app.register_blueprint(mm.match_merge_bp)
    return app.test_client()


def _com_arquivos(tmp_path, nivel="grad"):
    d = tmp_path / "up" / nivel / "candidatos"
    d.mkdir(parents=True)
    (d / "a.xlsx").write_bytes(b"x")


def _com_resultado(n=5):
    mm._result = {"acoes": [{"acao": "NOVO", "nome": f"P{i}"} for i in range(n)]}


# ── destino sempre Bwipo ─────────────────────────────────────────────────

def test_process_ignora_crm_do_corpo_e_nao_devolve_crm(cli, monkeypatch, tmp_path):
    _com_arquivos(tmp_path)
    chamadas = []
    monkeypatch.setattr(match_merge_lib, "run_pipeline", lambda **kw: chamadas.append(kw) or {"acoes": [], "inscritos": 0})
    r = cli.post("/api/match-merge/process", json={"nivel": "grad", "crm": "kommo"})
    assert r.status_code == 200
    assert "crm" not in r.get_json()
    assert len(chamadas) == 1 and chamadas[0]["nivel"] == "grad"
    assert "crm" not in mm._result
    assert any("Destino: Bwipo" in l for l in mm._logs)
    assert not any("kommo" in l.lower() for l in mm._logs)


def test_status_e_preview_nao_trazem_crm(cli):
    _com_resultado(2)
    st = cli.get("/api/match-merge/status").get_json()
    assert "crm" not in st and "unif_running" not in st
    pv = cli.get("/api/match-merge/preview").get_json()
    assert "crm" not in pv
    assert set(pv["acoes_por_tipo"]) == {"NOVO", "ATUALIZAR", "MATRICULADO", "MOVER_PERDIDO", "RESTAURAR", "UNIFICAR"}


def test_data_corte_sem_bwipo_ui(cli):
    j = cli.get("/api/match-merge/data-corte").get_json()
    assert j["ok"] and "bwipo_ui" not in j


def test_execute_manda_as_acoes_ao_executar_acoes_bwipo(cli, monkeypatch):
    _com_resultado(5)
    recebidas = []
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda acoes, log_callback=None: recebidas.append(acoes) or {"ok": len(acoes)})
    r = cli.post("/api/match-merge/execute", json={"filtro": "NOVO", "limit": 3, "crm": "kommo"})
    assert r.status_code == 200 and r.get_json()["total"] == 3
    assert [a["nome"] for a in recebidas[0]] == ["P0", "P1", "P2"]
    assert mm._exec_result == {"ok": 3}
    assert any("Executando no Bwipo" in l for l in mm._exec_logs)


def test_executar_acoes_do_lib_vai_para_o_bwipo(monkeypatch):
    import services.bwipo_match as bm
    visto = {}
    monkeypatch.setattr(bm, "executar_acoes_bwipo", lambda acoes, limit=None, log_callback=None: visto.update(a=acoes, l=limit) or {"ok": 1})
    assert match_merge_lib.executar_acoes([{"acao": "NOVO"}], limit=2) == {"ok": 1}
    assert visto == {"a": [{"acao": "NOVO"}], "l": 2}


def test_lib_nao_tem_mais_chave_de_destino():
    for nome in ("use_bwipo_crm", "set_upload_crm", "bwipo_ui_enabled", "KommoApiClient", "match_kommo",
                 "match_matriculados_kommo", "enriquecer_unificar", "get_kommo_conn"):
        assert not hasattr(match_merge_lib, nome), nome


# ── sem token: 503 e nada roda ───────────────────────────────────────────

def test_process_sem_token_responde_503_e_nada_roda(cli, monkeypatch, tmp_path):
    _com_arquivos(tmp_path)
    monkeypatch.delenv("BWIPO_CRM_TOKEN", raising=False)
    monkeypatch.setattr(match_merge_lib, "run_pipeline", lambda **kw: pytest.fail("não podia rodar"))
    r = cli.post("/api/match-merge/process", json={"nivel": "grad"})
    assert r.status_code == 503
    assert r.get_json()["error"] == "BWIPO_CRM_TOKEN não configurado"
    assert mm._result is None and not mm._logs


def test_execute_sem_token_responde_503_e_nada_roda(cli, monkeypatch):
    _com_resultado(2)
    monkeypatch.delenv("BWIPO_CRM_TOKEN", raising=False)
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda *a, **k: pytest.fail("não podia rodar"))
    r = cli.post("/api/match-merge/execute", json={})
    assert r.status_code == 503
    assert r.get_json()["error"] == "BWIPO_CRM_TOKEN não configurado"
    assert mm._exec_result is None


def test_token_em_branco_conta_como_sem_token(cli, monkeypatch):
    _com_resultado(1)
    monkeypatch.setenv("BWIPO_CRM_TOKEN", "   ")
    assert cli.post("/api/match-merge/execute", json={}).status_code == 503


# ── limite ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("limite", [0, -3, "0", "-1"])
def test_limite_zero_ou_negativo_responde_400(cli, monkeypatch, limite):
    _com_resultado(5)
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda *a, **k: pytest.fail("não podia rodar"))
    r = cli.post("/api/match-merge/execute", json={"limit": limite})
    assert r.status_code == 400
    assert r.get_json()["error"] == "Limite precisa ser maior que zero"
    assert mm._exec_result is None


@pytest.mark.parametrize("limite", ["abc", True, 1.5, []])
def test_limite_que_nao_e_inteiro_responde_400(cli, monkeypatch, limite):
    _com_resultado(5)
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda *a, **k: pytest.fail("não podia rodar"))
    r = cli.post("/api/match-merge/execute", json={"limit": limite})
    assert r.status_code == 400


@pytest.mark.parametrize("corpo,esperado", [
    ({}, 5), ({"limit": None}, 5), ({"limit": ""}, 5), ({"limit": 1}, 1), ({"limit": "2"}, 2), ({"limit": 99}, 5),
])
def test_limite_vazio_e_sem_limite_positivo_corta(cli, monkeypatch, corpo, esperado):
    _com_resultado(5)
    recebidas = []
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda acoes, log_callback=None: recebidas.append(len(acoes)) or {"ok": len(acoes)})
    r = cli.post("/api/match-merge/execute", json=corpo)
    assert r.status_code == 200
    assert recebidas == [esperado]


def test_limite_invalido_vem_antes_de_olhar_o_resultado(cli):
    assert mm._result is None
    r = cli.post("/api/match-merge/execute", json={"limit": 0})
    assert r.status_code == 400 and "Limite" in r.get_json()["error"]
    r = cli.post("/api/match-merge/execute", json={})
    assert r.status_code == 400 and r.get_json()["error"] == "Execute o pipeline primeiro."


# ── CSV ──────────────────────────────────────────────────────────────────

def test_csv_tem_sit_bwipo_e_nada_de_unificacao_automatica(cli):
    mm._result = {"acoes": [{"acao": "NOVO", "nome": "Ana", "situacao_bwipo": "Aprovado"}]}
    r = cli.get("/api/match-merge/preview/export")
    cab = r.data.decode("utf-8").splitlines()[0]
    assert "Sit. Bwipo" in cab and "Sit. Kommo" not in cab
    assert "Auto" not in cab and "Manter ID" not in cab


# ── permissão ────────────────────────────────────────────────────────────

def test_todas_as_rotas_do_match_merge_exigem_a_pagina():
    app = Flask("perm")
    app.register_blueprint(mm.match_merge_bp)
    eps = {r.endpoint.split(".", 1)[1] for r in app.url_map.iter_rules() if r.endpoint.startswith("match_merge.")}
    assert eps == ROTAS_MM
    for ep in ROTAS_MM:
        assert permissoes.PAGINAS_POR_ENDPOINT.get(f"match_merge.{ep}") == ("match_merge",), ep


def test_rotas_de_unificar_e_de_merge_do_kommo_sairam():
    app = Flask("perm2")
    app.register_blueprint(mm.match_merge_bp)
    caminhos = {r.rule for r in app.url_map.iter_rules()}
    assert not any("unif" in c or "/kommo/merge" in c for c in caminhos)
    assert not any("kommo_merge" in k for k in permissoes.PAGINAS_POR_ENDPOINT)
    assert not any("unif" in k for k in permissoes.PAGINAS_POR_ENDPOINT if k.startswith("match_merge."))
    src = (RAIZ / "app.py").read_text(encoding="utf-8")
    assert "kommo_merge" not in src
    assert not (RAIZ / "kommo_merge.py").exists()
    assert not (RAIZ / "routes" / "kommo_merge_route.py").exists()


class _Cur:
    def __init__(self, paginas):
        self.paginas = paginas
        self._r = None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params):
        if "FROM app_users" in sql:
            self._r = ("Comercial", "fulano@x")
            return
        _uid, pedidas = params
        self._r = (1,) if set(pedidas) & self.paginas else None

    def fetchone(self):
        return self._r


class _Conn:
    def __init__(self, paginas):
        self.paginas = paginas

    def cursor(self):
        return _Cur(self.paginas)

    def close(self):
        pass


def _app_protegido(monkeypatch, paginas):
    app = Flask("perm3")
    app.secret_key = "t"
    app.register_blueprint(mm.match_merge_bp)
    assert permissoes.aplicar_mapa(app) == [e for e in permissoes.PAGINAS_POR_ENDPOINT if e not in app.view_functions]
    monkeypatch.setattr(permissoes, "get_conn", lambda: _Conn(set(paginas)))
    c = app.test_client()
    with c.session_transaction() as s:
        s.update(authenticated=True, user_id=50, role="viewer")
    return c


@pytest.mark.parametrize("caminho", ["/api/match-merge/process", "/api/match-merge/execute"])
def test_process_e_execute_sem_a_pagina_recebem_403(monkeypatch, caminho):
    c = _app_protegido(monkeypatch, set(ALL_PAGES) - {"match_merge"})
    monkeypatch.setattr(match_merge_lib, "run_pipeline", lambda **kw: pytest.fail("não podia rodar"))
    monkeypatch.setattr(match_merge_lib, "executar_acoes", lambda *a, **k: pytest.fail("não podia rodar"))
    r = c.post(caminho, json={"nivel": "grad"})
    assert r.status_code == 403
    assert r.get_json()["error"] == permissoes.SEM_PERMISSAO


@pytest.mark.parametrize("caminho", ["/api/match-merge/process", "/api/match-merge/execute"])
def test_process_e_execute_com_a_pagina_passam_da_permissao(monkeypatch, caminho):
    c = _app_protegido(monkeypatch, {"match_merge"})
    r = c.post(caminho, json={"nivel": "grad"})
    # passou da permissão: quem responde é a rota (400 por falta de arquivo/resultado), nunca 403
    assert r.status_code == 400


# ── nenhuma menção a Kommo ───────────────────────────────────────────────

@pytest.mark.parametrize("arquivo", [
    "routes/match_merge.py", "match_merge_lib.py", "templates/partials/_match_merge.html",
    "static/js/match_merge.js", "frontend/src/paginas/MatchMerge.tsx",
    "frontend/src/paginas/match-merge/base.ts", "frontend/src/paginas/match-merge/Previa.tsx",
])
def test_codigo_do_match_merge_nao_cita_kommo(arquivo):
    texto = (RAIZ / arquivo).read_text(encoding="utf-8")
    assert not re.search(r"kommo", texto, re.I), arquivo
