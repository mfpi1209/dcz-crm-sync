"""03/12: o Vocacional lê o Supabase do quiz pelo servidor, com a chave secreta só no .env."""
import pytest
import requests
from flask import Flask

from routes import vocacional as voc


class _Resp:
    def __init__(self, corpo, status=200):
        self.corpo, self.status_code, self.text = corpo, status, str(corpo)

    def json(self):
        return self.corpo


@pytest.fixture
def cliente(monkeypatch):
    monkeypatch.setenv("SUPABASE_VOCACIONAL_URL", "https://quiz.exemplo.co/")
    monkeypatch.setenv("SUPABASE_VOCACIONAL_KEY", "segredo")
    pedidos = []

    def falso_get(url, params=None, headers=None, timeout=None):
        pedidos.append({"url": url, "params": params, "headers": headers})
        return falso_get.resposta

    falso_get.resposta = _Resp([{"session_id": "S1"}])
    monkeypatch.setattr(voc.requests, "get", falso_get)
    app = Flask("t")
    app.secret_key = "x"
    app.register_blueprint(voc.vocacional_bp)
    c = app.test_client()
    with c.session_transaction() as s:
        s.update(authenticated=True, role="admin", user_id=1)
    c.pedidos, c.falso_get = pedidos, falso_get
    return c


def test_le_uma_pagina_do_quiz_com_a_chave_do_servidor(cliente):
    r = cliente.get("/api/vocacional/pagina?tabela=leads&desde=2026-11-20T03:00:00.000Z&offset=2000")
    assert r.status_code == 200 and r.get_json() == [{"session_id": "S1"}]
    p = cliente.pedidos[0]
    assert p["url"] == "https://quiz.exemplo.co/rest/v1/vocacional_leads"
    assert p["headers"]["apikey"] == "segredo" and p["headers"]["Authorization"] == "Bearer segredo"
    assert p["params"] == {
        "select": "*", "limit": "1000", "offset": "2000", "order": "created_at.asc",
        "created_at": "gte.2026-11-20T03:00:00+00:00",
    }


def test_sem_desde_nao_filtra_e_campanhas_vao_para_o_projeto_de_campanhas(cliente):
    from routes.dashboard import SUPABASE_GOOGLE_URL

    cliente.get("/api/vocacional/pagina?tabela=sessoes")
    cliente.get("/api/vocacional/pagina?tabela=campanhas&desde=2026-11-20T03:00:00Z")
    sess, camp = cliente.pedidos
    assert "created_at" not in sess["params"] and sess["params"]["offset"] == "0"
    assert camp["url"] == f"{SUPABASE_GOOGLE_URL}/rest/v1/campanhas_meta"
    assert camp["params"]["order"] == "data_criacao.asc" and "created_at" not in camp["params"]
    assert camp["params"]["select"] == "telefone,data_criacao,novo_ganho_perdido"
    assert camp["headers"]["apikey"] != "segredo"


@pytest.mark.parametrize("qs", [
    "tabela=users", "tabela=vocacional_leads", "",
    "tabela=leads&offset=-1", "tabela=leads&offset=abc",
    "tabela=leads&desde=ontem", "tabela=leads&desde=2026-11-20T03:00:00",
])
def test_pedido_invalido_nao_chega_ao_supabase(cliente, qs):
    assert cliente.get(f"/api/vocacional/pagina?{qs}").status_code == 400
    assert cliente.pedidos == []


def test_erro_do_supabase_vira_502_sem_vazar_a_chave(cliente):
    cliente.falso_get.resposta = _Resp({"message": "boom"}, 500)
    r = cliente.get("/api/vocacional/pagina?tabela=eventos")
    assert r.status_code == 502
    assert r.get_json()["error"] == "Erro ao buscar vocacional_events: 500"
    assert "segredo" not in r.get_data(as_text=True)


def test_sem_resposta_do_supabase_vira_502(cliente, monkeypatch):
    def cai(*a, **k):
        raise requests.ConnectionError("x")

    monkeypatch.setattr(voc.requests, "get", cai)
    assert cliente.get("/api/vocacional/pagina?tabela=eventos").status_code == 502


def test_sem_chave_configurada_avisa(cliente, monkeypatch):
    monkeypatch.delenv("SUPABASE_VOCACIONAL_KEY")
    r = cliente.get("/api/vocacional/pagina?tabela=leads")
    assert r.status_code == 500 and "SUPABASE_VOCACIONAL_KEY" in r.get_json()["error"]
    assert cliente.pedidos == []


def test_sem_login_ou_sem_a_pagina_nao_le(cliente, monkeypatch):
    with cliente.session_transaction() as s:
        s.clear()
    assert cliente.get("/api/vocacional/pagina?tabela=leads").status_code == 403
    assert cliente.pedidos == []


def test_com_as_2_vagas_ocupadas_responde_429_sem_chamar_o_supabase(cliente):
    assert voc._vagas.acquire(blocking=False) and voc._vagas.acquire(blocking=False)
    try:
        r = cliente.get("/api/vocacional/pagina?tabela=leads")
        assert r.status_code == 429 and r.headers["Retry-After"] == "1"
        assert cliente.pedidos == []
    finally:
        voc._vagas.release()
        voc._vagas.release()
    assert cliente.get("/api/vocacional/pagina?tabela=leads").status_code == 200


def test_a_vaga_volta_mesmo_quando_o_supabase_falha(cliente, monkeypatch):
    def cai(*a, **k):
        raise requests.ConnectionError("x")

    monkeypatch.setattr(voc.requests, "get", cai)
    for _ in range(5):
        assert cliente.get("/api/vocacional/pagina?tabela=eventos").status_code == 502
    assert voc._vagas.acquire(blocking=False) and voc._vagas.acquire(blocking=False)
    voc._vagas.release()
    voc._vagas.release()


def test_rota_exige_a_pagina_vocacional():
    assert voc.api_vocacional_pagina.paginas_exigidas == ("vocacional",)
