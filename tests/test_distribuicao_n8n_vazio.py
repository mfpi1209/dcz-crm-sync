"""04/12: GET /api/distribuicao com o n8n respondendo em branco devolve erro claro, nunca {}."""
from flask import Flask

from routes import config as cfg


class _Resp:
    def __init__(self, texto):
        self.text = texto

    def json(self):
        import json

        return json.loads(self.text)


def _cliente(monkeypatch, texto):
    monkeypatch.setattr(cfg._requests, "get", lambda *a, **k: _Resp(texto))
    app = Flask("t")
    app.add_url_rule("/d", view_func=cfg.api_distribuicao_get)
    return app.test_client()


def test_resposta_em_branco_vira_502_com_a_causa(monkeypatch):
    r = _cliente(monkeypatch, "").get("/d")
    assert r.status_code == 502
    assert "resposta vazia" in r.get_json()["error"]


def test_resposta_normal_continua_igual(monkeypatch):
    r = _cliente(monkeypatch, '[{"turno": "manha"}]').get("/d")
    assert r.status_code == 200 and r.get_json() == {"turno": "manha"}
