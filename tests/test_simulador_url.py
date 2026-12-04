"""04/12: endereço do Simulador comercial para a tela nova (GET /api/simulador/url)."""
from pathlib import Path

from flask import Flask

import permissoes
from routes import simulador


def _cliente(monkeypatch, paginas_da_pessoa):
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: bool(set(p) & set(paginas_da_pessoa)))
    app = Flask("t")
    app.config["SIMULADOR_URL"] = "https://treino.example/"
    app.register_blueprint(simulador.simulador_bp)
    return app.test_client()


def test_quem_tem_a_pagina_recebe_o_endereco_do_simulador(monkeypatch):
    r = _cliente(monkeypatch, {"simulador_comercial"}).get("/api/simulador/url")
    assert r.status_code == 200 and r.get_json() == {"url": "https://treino.example"}


def test_sem_a_pagina_e_403(monkeypatch):
    assert _cliente(monkeypatch, {"repasse"}).get("/api/simulador/url").status_code == 403


def test_app_registra_o_blueprint():
    texto = (Path(simulador.__file__).resolve().parents[1] / "app.py").read_text(encoding="utf-8")
    assert "app.register_blueprint(simulador_bp)" in texto
