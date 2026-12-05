"""Telas aposentadas (02/12/2026): estado no banco, cache, /api/me, sidebar antiga e rotas de admin."""
from __future__ import annotations

import logging
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import flask
import jinja2
import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import navegacao  # noqa: E402
import telas_aposentadas as ta  # noqa: E402
from helpers import ALL_PAGES  # noqa: E402
from routes.telas_aposentadas import telas_aposentadas_bp  # noqa: E402

PADRAO = {"auditoria_comercial", "macro_email", "comercial_rgm", "kommo_dispatcher", "ia_comercial", "atualizar_preco"}  # 03/12: + Kommo Dispatcher; 04/12: + IA Comercial e Atualizar Preço


class BancoFalso:
    """Interpreta só o SQL deste módulo; guarda `telas_aposentadas` num dict."""

    def __init__(self):
        self.linhas: dict[str, dict] = {}
        self.conexoes = 0
        self.criou_tabela = 0

    def conexao(self):
        self.conexoes += 1
        return _Conn(self)


class _Conn:
    def __init__(self, banco):
        self.banco = banco

    def cursor(self):
        return _Cur(self.banco)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


class _Cur:
    def __init__(self, banco):
        self.b = banco
        self._res: list = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = " ".join(sql.split())
        if s.startswith("CREATE TABLE IF NOT EXISTS telas_aposentadas"):
            self.b.criou_tabela += 1
        elif s.startswith("INSERT INTO telas_aposentadas (pagina) VALUES"):
            assert "ON CONFLICT (pagina) DO NOTHING" in s
            self.b.linhas.setdefault(params[0], {"aposentada": True, "em": datetime(2026, 12, 2, tzinfo=timezone.utc), "por": ""})
        elif s.startswith("INSERT INTO telas_aposentadas (pagina, aposentada"):
            pagina, apos, por = params
            self.b.linhas[pagina] = {"aposentada": apos, "em": datetime(2026, 12, 3, tzinfo=timezone.utc), "por": por}
        elif s.startswith("SELECT pagina FROM telas_aposentadas WHERE aposentada"):
            self._res = [(p,) for p, d in sorted(self.b.linhas.items()) if d["aposentada"]]
        elif s.startswith("SELECT pagina, aposentada, alterado_em, alterado_por"):
            self._res = [(p, d["aposentada"], d["em"], d["por"]) for p, d in sorted(self.b.linhas.items())]
        else:
            raise AssertionError(sql)

    def fetchall(self):
        return self._res


@pytest.fixture
def banco(monkeypatch):
    b = BancoFalso()
    monkeypatch.setattr(ta, "get_conn", b.conexao)
    ta.invalidar()
    return b


# ── banco, semente e cache ────────────────────────────────────────────────
def test_ensure_semeia_as_tres_e_e_idempotente(banco):
    ta._ensure_telas_aposentadas_table()
    assert set(banco.linhas) == PADRAO
    assert ta.paginas_aposentadas() == PADRAO
    ta._ensure_telas_aposentadas_table()
    assert set(banco.linhas) == PADRAO


def test_tela_restaurada_nao_volta_a_ser_aposentada_no_proximo_boot(banco):
    ta._ensure_telas_aposentadas_table()
    ta.definir("macro_email", False, "ana@x")
    ta._ensure_telas_aposentadas_table()  # novo boot
    assert banco.linhas["macro_email"]["aposentada"] is False
    assert ta.paginas_aposentadas() == PADRAO - {"macro_email"}


def test_definir_grava_quem_mudou_e_invalida_o_cache(banco):
    ta._ensure_telas_aposentadas_table()
    assert "macro_email" in ta.paginas_aposentadas()
    leituras = banco.conexoes
    assert "macro_email" in ta.paginas_aposentadas()
    assert banco.conexoes == leituras  # veio do cache
    ta.definir("macro_email", False, "ana@x")
    assert banco.linhas["macro_email"]["por"] == "ana@x"
    assert "macro_email" not in ta.paginas_aposentadas()  # na hora, sem esperar o TTL
    ta.definir("pipeline", True, "ana@x")  # tela fora da semente também entra
    assert "pipeline" in ta.paginas_aposentadas()


def test_cache_expira_pelo_ttl(banco, monkeypatch):
    ta._ensure_telas_aposentadas_table()
    agora = [1000.0]
    monkeypatch.setattr(ta.time, "monotonic", lambda: agora[0])
    ta.invalidar()
    ta.paginas_aposentadas()
    n = banco.conexoes
    agora[0] += ta.TTL_SEGUNDOS - 1
    ta.paginas_aposentadas()
    assert banco.conexoes == n
    agora[0] += 2
    ta.paginas_aposentadas()
    assert banco.conexoes == n + 1


def test_banco_fora_usa_o_padrao_e_registra_no_log(caplog):
    # a conftest já troca o get_conn por um que falha
    with caplog.at_level(logging.WARNING, logger="telas_aposentadas"):
        assert ta.paginas_aposentadas() == PADRAO
    assert "telas_aposentadas" in caplog.text
    # a falha também fica em cache curto: o menu não martela o banco
    assert ta.paginas_aposentadas() == PADRAO


def test_listar_devolve_todas_as_linhas(banco):
    ta._ensure_telas_aposentadas_table()
    ta.definir("macro_email", False, "ana@x")
    por_pagina = {t["pagina"]: t for t in ta.listar()}
    assert set(por_pagina) == PADRAO
    assert por_pagina["macro_email"]["aposentada"] is False
    assert por_pagina["macro_email"]["alterado_por"] == "ana@x"
    assert por_pagina["macro_email"]["alterado_em"].startswith("2026-12-03")
    assert por_pagina["comercial_rgm"]["titulo"] == "Dashboard Comercial"


# ── /api/me e menu ────────────────────────────────────────────────────────
def test_para_api_traz_aposentadas(banco):
    ta._ensure_telas_aposentadas_table()
    nav = navegacao.Menu("admin", set(ALL_PAGES), "", "adm").para_api()
    assert nav["aposentadas"] == sorted(PADRAO)
    # `pode` continua igual: a permissão não muda, só o menu esconde
    assert all(p in nav["paginas"] for p in PADRAO)


def test_api_me_traz_aposentadas():
    from tests.test_navegacao import _cliente_api_me, _parar

    cli, patches = _cliente_api_me("", [], username="admin", user_id=0, role="admin")
    try:
        d = cli.get("/api/me").get_json()
    finally:
        _parar(patches)
    assert d["nav"]["aposentadas"] == sorted(PADRAO)  # banco fora: padrão
    assert "telas_aposentadas" in d["nav"]["paginas"]


def test_telas_aposentadas_e_so_admin_e_fica_no_grupo_sistema():
    pagina = "telas_aposentadas"
    assert pagina in ALL_PAGES and pagina in navegacao.SO_ADMIN
    viewer = navegacao.Menu("viewer", set(ALL_PAGES), "", "f@x")
    assert viewer.pode(pagina) is False
    assert navegacao.Menu("admin", set(), "", "a@x").pode(pagina) is True
    assert pagina in navegacao.GRUPOS["sistema_geral"]


# ── sidebar do painel antigo ──────────────────────────────────────────────
def _sidebar(menu, aposentadas):
    html = (RAIZ / "templates" / "partials" / "_sidebar.html").read_text(encoding="utf-8")
    ctx = {
        "nav_can": menu.pode,
        "nav_aposentada": set(aposentadas).__contains__,
        "nav_is_admin": menu.is_admin,
        "nav_is_comercial": menu.is_comercial,
        "nav_is_suporte_comercial": menu.is_suporte_comercial,
        "nav_secoes": menu.secoes(),
    }
    return jinja2.Environment().from_string(html).render(**ctx)


def _links(html):
    return set(re.findall(r'data-page="([^"]+)"', html))


def test_sidebar_antiga_esconde_as_aposentadas_e_mostra_o_link_do_admin():
    adm = navegacao.Menu("admin", set(ALL_PAGES), "", "adm")
    html = _sidebar(adm, PADRAO)
    assert not ({"macro_email", "auditoria_comercial", "kommo_dispatcher", "ia_comercial", "atualizar_preco"} & _links(html))
    assert "precos_bwipo" in _links(html)  # Atualizar Preço sai; Preços dos cursos fica
    assert 'href="/app/telas_aposentadas"' in html
    assert "telas_aposentadas" in _links(html)
    assert "feedback" in _links(html)  # o resto do menu segue


def test_sidebar_antiga_volta_com_a_tela_restaurada():
    adm = navegacao.Menu("admin", set(ALL_PAGES), "", "adm")
    html = _sidebar(adm, PADRAO - {"macro_email"})
    assert "macro_email" in _links(html)
    assert "auditoria_comercial" not in _links(html)


def test_sidebar_antiga_nao_mostra_o_link_para_quem_nao_e_admin():
    user = navegacao.Menu("viewer", set(ALL_PAGES), "", "f@x")
    html = _sidebar(user, set())
    assert "telas_aposentadas" not in _links(html)
    assert {"macro_email", "auditoria_comercial", "kommo_dispatcher", "atualizar_preco"} <= _links(html)  # IA Comercial fica no grupo TI


def test_app_injeta_nav_aposentada_no_template():
    texto = (RAIZ / "app.py").read_text(encoding="utf-8")
    assert '"nav_aposentada"' in texto
    assert "_ensure_telas_aposentadas_table()" in texto
    assert "telas_aposentadas_bp" in texto


# ── rotas de admin ────────────────────────────────────────────────────────
def _cliente(role="admin", username="ana@x", uid=1):
    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(telas_aposentadas_bp)
    cli = app.test_client()
    with cli.session_transaction() as s:
        s.update(authenticated=True, user_id=uid, role=role, username=username)
    return cli


def test_get_admin_lista(banco):
    ta._ensure_telas_aposentadas_table()
    r = _cliente().get("/api/telas-aposentadas")
    assert r.status_code == 200
    d = r.get_json()
    assert d["ok"] is True
    assert {t["pagina"] for t in d["telas"]} == PADRAO
    assert set(d["telas"][0]) == {"pagina", "titulo", "aposentada", "alterado_em", "alterado_por"}


def test_nao_admin_recebe_403_nos_dois(banco):
    cli = _cliente(role="viewer")
    # `tem_alguma_pagina` consulta user_permissions só quando há páginas: sem páginas = só admin.
    assert cli.get("/api/telas-aposentadas").status_code == 403
    assert cli.post("/api/telas-aposentadas/macro_email", json={"aposentada": False}).status_code == 403
    assert banco.linhas == {}


def test_post_admin_grava_e_o_menu_muda_na_hora(banco):
    ta._ensure_telas_aposentadas_table()
    assert "macro_email" in ta.paginas_aposentadas()
    r = _cliente(username="ana@x").post("/api/telas-aposentadas/macro_email", json={"aposentada": False})
    assert r.status_code == 200
    assert r.get_json() == {"ok": True, "pagina": "macro_email", "aposentada": False}
    assert banco.linhas["macro_email"]["por"] == "ana@x"
    assert "macro_email" not in ta.paginas_aposentadas()
    r = _cliente().post("/api/telas-aposentadas/macro_email", json={"aposentada": True})
    assert r.status_code == 200 and "macro_email" in ta.paginas_aposentadas()


@pytest.mark.parametrize("pagina", ["nao_existe", "telas_aposentadas", "disparador_whatsapp_xyz"])
def test_post_pagina_invalida_400(banco, pagina):
    r = _cliente().post(f"/api/telas-aposentadas/{pagina}", json={"aposentada": True})
    assert r.status_code == 400
    assert banco.linhas == {}


@pytest.mark.parametrize("corpo", [{}, {"aposentada": "sim"}, {"aposentada": 1}, []])
def test_post_corpo_invalido_400(banco, corpo):
    r = _cliente().post("/api/telas-aposentadas/macro_email", json=corpo)
    assert r.status_code == 400
    assert banco.linhas == {}


def test_post_erro_do_banco_vira_500_sem_vazar_detalhe():
    r = _cliente().post("/api/telas-aposentadas/macro_email", json={"aposentada": False})
    assert r.status_code == 500
    assert "sem banco" not in r.get_data(as_text=True)


# ── as telas aposentadas continuam abrindo ────────────────────────────────
def test_rotas_das_telas_aposentadas_continuam_no_codigo():
    com = (RAIZ / "routes" / "comercial_rgm.py").read_text(encoding="utf-8")
    assert '"/api/comercial-rgm/ciclo-atual"' in com and '"/api/comercial-rgm/congelar"' in com
    cfg = (RAIZ / "routes" / "config.py").read_text(encoding="utf-8")
    assert '@exige_pagina("macro_email")' in cfg
    idx = (RAIZ / "templates" / "index.html").read_text(encoding="utf-8")
    for parcial in ("_comercial_rgm", "_auditoria_comercial", "_macro_email"):
        assert f"partials/{parcial}.html" in idx
    utils = (RAIZ / "static" / "js" / "utils.js").read_text(encoding="utf-8")
    assert "loadMacroEmail()" in utils and "acLoadPage()" in utils


@pytest.mark.parametrize("pagina", sorted(PADRAO))
def test_admin_e_quem_tem_a_permissao_ainda_podem_abrir_a_tela(pagina):
    assert navegacao.Menu("admin", set(), "", "a@x").pode(pagina)
    assert navegacao.Menu("viewer", {pagina}, "", "f@x").pode(pagina)
    with patch.object(navegacao, "paginas_aposentadas", return_value=frozenset(PADRAO)):
        assert navegacao.Menu("viewer", {pagina}, "", "f@x").pode(pagina)
