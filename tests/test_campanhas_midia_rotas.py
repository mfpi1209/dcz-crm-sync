"""Rotas /api/campanhas-midia/*: permissão, cache, validação e erro de conexão."""

from datetime import date

import flask
import pytest

import permissoes
import routes.campanhas_midia as rc


class _Conn:
    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


@pytest.fixture
def cli(monkeypatch):
    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(rc.campanhas_midia_bp)
    monkeypatch.setattr(rc, "get_google_ads_conn", lambda: _Conn())
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: True)
    rc._cache.clear()
    c = app.test_client()
    with c.session_transaction() as s:
        s.update(authenticated=True, user_id=7, role="viewer")
    return c


def test_hoje_sem_permissao_403(cli, monkeypatch):
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: False)
    assert cli.get("/api/campanhas-midia/hoje").status_code == 403


def test_hoje_com_permissao_200(cli, monkeypatch):
    monkeypatch.setattr(rc.painel, "hoje", lambda cur, agora: {"por_hora": {"hoje": [1]}})
    r = cli.get("/api/campanhas-midia/hoje")
    assert r.status_code == 200
    assert r.get_json() == {"ok": True, "por_hora": {"hoje": [1]}}


def test_funil_e_midia_respondem(cli, monkeypatch):
    monkeypatch.setattr(rc.painel, "funil", lambda cur, hoje: {"etapas": []})
    monkeypatch.setattr(rc.painel, "midia", lambda cur, hoje: {"google": {}})
    assert cli.get("/api/campanhas-midia/funil").get_json()["etapas"] == []
    assert cli.get("/api/campanhas-midia/midia").get_json()["google"] == {}


def test_cache_de_3_minutos(cli, monkeypatch):
    chamadas = []
    monkeypatch.setattr(rc.painel, "funil", lambda cur, hoje: chamadas.append(1) or {"etapas": []})
    cli.get("/api/campanhas-midia/funil")
    cli.get("/api/campanhas-midia/funil")
    assert len(chamadas) == 1


def test_aceite_data_invalida_400(cli):
    assert cli.get("/api/campanhas-midia/aceite?data=ontem").status_code == 400


def test_aceite_com_data_valida(cli, monkeypatch):
    monkeypatch.setattr(rc.aceite_svc, "calcular", lambda cur, dia, rg, rm: {"dia": dia.isoformat(), "itens": []})
    monkeypatch.setattr(rc.aceite_svc, "_ref_google", lambda dia: 100)
    r = cli.get("/api/campanhas-midia/aceite?data=2026-12-08")
    assert r.status_code == 200
    assert r.get_json() == {"ok": True, "dia": "2026-12-08", "itens": []}


def test_erro_do_servico_vira_502(cli, monkeypatch):
    def boom(cur, hoje):
        raise RuntimeError("sem banco")

    monkeypatch.setattr(rc.painel, "funil", boom)
    r = cli.get("/api/campanhas-midia/funil")
    assert r.status_code == 502
    assert r.get_json()["ok"] is False


def test_aceite_so_para_admin_no_servidor(cli, monkeypatch):
    # usuário comum: tem a página campanhas_midia, mas não é admin (admin = exige_pagina() sem páginas)
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: len(p) > 0)
    monkeypatch.setattr(rc.painel, "hoje", lambda cur, agora: {})
    assert cli.get("/api/campanhas-midia/hoje").status_code == 200
    assert cli.get("/api/campanhas-midia/aceite?data=2026-12-08").status_code == 403


def test_erro_nao_devolve_o_texto_da_excecao(cli, monkeypatch):
    def boom(cur, hoje):
        raise RuntimeError("connection to server at 10.0.0.1 failed for user adm_secreto")

    monkeypatch.setattr(rc.painel, "funil", boom)
    corpo = cli.get("/api/campanhas-midia/funil").get_data(as_text=True)
    assert "10.0.0.1" not in corpo and "adm_secreto" not in corpo


def test_cache_descarta_entradas_vencidas(cli, monkeypatch):
    monkeypatch.setattr(rc.painel, "funil", lambda cur, hoje: {"etapas": []})
    rc._cache["aceite:2020-01-01"] = (0, {"itens": []})  # vencida há muito tempo
    cli.get("/api/campanhas-midia/funil")
    assert "aceite:2020-01-01" not in rc._cache
