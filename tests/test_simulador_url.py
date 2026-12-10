"""Avaliação Comercial (antes Simulador comercial): endereço para a tela nova e Resultados sem senha.

04/12: GET /api/simulador/url. 07/12: a aba abre direto na Avaliação 03 e a central do supervisor
abre pelo painel (/simulador/resultados) para quem tem `simulador_comercial_supervisor`.
"""
import base64
from pathlib import Path

from flask import Flask

import permissoes
from routes import simulador


class _Resp:
    def __init__(self, status=200, content=b"", ctype="application/json; charset=utf-8"):
        self.status_code = status
        self.content = content
        self.headers = {"Content-Type": ctype}


def _cliente(monkeypatch, paginas_da_pessoa, senha="segredo"):
    monkeypatch.setattr(permissoes, "tem_alguma_pagina", lambda *p: bool(set(p) & set(paginas_da_pessoa)))
    monkeypatch.setattr(simulador, "tem_alguma_pagina", lambda *p: bool(set(p) & set(paginas_da_pessoa)))
    if senha is None:
        monkeypatch.delenv("SIMULADOR_SUPERVISOR_PASSWORD", raising=False)
    else:
        monkeypatch.setenv("SIMULADOR_SUPERVISOR_PASSWORD", senha)
    app = Flask("t")
    app.config["SIMULADOR_URL"] = "https://treino.example/"
    app.register_blueprint(simulador.simulador_bp)
    return app.test_client()


def _basic(senha="segredo"):
    return "Basic " + base64.b64encode(f"supervisor:{senha}".encode()).decode()


def test_quem_tem_a_pagina_recebe_o_endereco_da_avaliacao_03(monkeypatch):
    r = _cliente(monkeypatch, {"simulador_comercial"}).get("/api/simulador/url")
    assert r.status_code == 200
    assert r.get_json() == {
        "url": "https://treino.example",
        "avaliacao": "https://treino.example/03_simulacoes_completas.html?painel=1",
        "resultados": False,
    }


def test_supervisor_ve_o_atalho_de_resultados(monkeypatch):
    r = _cliente(monkeypatch, {"simulador_comercial", "simulador_comercial_supervisor"}).get("/api/simulador/url")
    assert r.get_json()["resultados"] is True


def test_sem_a_pagina_e_403(monkeypatch):
    assert _cliente(monkeypatch, {"repasse"}).get("/api/simulador/url").status_code == 403


def test_resultados_sem_permissao_e_403(monkeypatch):
    c = _cliente(monkeypatch, {"simulador_comercial"})
    assert c.get("/simulador/resultados").status_code == 403
    assert c.get("/simulador/api/supervisor/results").status_code == 403
    assert c.post("/simulador/api/supervisor/release", data=b"{}").status_code == 403


def test_resultados_abre_a_central_com_a_senha_do_servidor(monkeypatch):
    chamadas = []

    def get(url, headers=None, timeout=None):
        chamadas.append((url, headers))
        html = ("<a href=\"index.html\">Voltar à central</a><script>fetch('/api/supervisor/results');"
                "fetch('/api/supervisor/release',{method:'POST'})</script>").encode()
        return _Resp(200, html, "text/html; charset=utf-8")

    monkeypatch.setattr(simulador.requests, "get", get)
    r = _cliente(monkeypatch, {"simulador_comercial_supervisor"}).get("/simulador/resultados")
    assert r.status_code == 200
    corpo = r.get_data(as_text=True)
    assert "'/simulador/api/supervisor/results'" in corpo and "'/simulador/api/supervisor/release'" in corpo
    assert "'/api/supervisor/" not in corpo and "Voltar à central" not in corpo
    assert chamadas == [("https://treino.example/supervisor.html", {"Authorization": _basic()})]


def test_repasse_das_chamadas_da_central(monkeypatch):
    feitas = []
    monkeypatch.setattr(simulador.requests, "get",
                        lambda url, headers=None, timeout=None: feitas.append(("GET", url, headers)) or _Resp(200, b"[]"))
    monkeypatch.setattr(simulador.requests, "post",
                        lambda url, data=None, headers=None, timeout=None:
                        feitas.append(("POST", url, headers["Authorization"], data)) or _Resp(200, b'{"ok":true}'))
    c = _cliente(monkeypatch, {"simulador_comercial_supervisor"})
    assert c.get("/simulador/api/supervisor/results").get_json() == []
    assert c.post("/simulador/api/supervisor/release", data=b'{"attemptId":"a"}').get_json() == {"ok": True}
    assert c.post("/simulador/api/supervisor/import", data=b'{"x":1}').status_code == 200
    assert c.post("/simulador/api/supervisor/outra", data=b"{}").status_code == 404
    assert feitas == [
        ("GET", "https://treino.example/api/supervisor/results", {"Authorization": _basic()}),
        ("POST", "https://treino.example/api/supervisor/release", _basic(), b'{"attemptId":"a"}'),
        ("POST", "https://treino.example/api/supervisor/import", _basic(), b'{"x":1}'),
    ]


def test_senha_errada_ou_ausente_avisa_sem_pedir_login(monkeypatch):
    monkeypatch.setattr(simulador.requests, "get", lambda *a, **k: _Resp(401))
    r = _cliente(monkeypatch, {"simulador_comercial_supervisor"}).get("/simulador/api/supervisor/results")
    assert r.status_code == 502 and "não confere" in r.get_json()["error"]
    assert "WWW-Authenticate" not in r.headers
    r = _cliente(monkeypatch, {"simulador_comercial_supervisor"}, senha=None).get("/simulador/resultados")
    assert r.status_code == 503 and "SIMULADOR_SUPERVISOR_PASSWORD" in r.get_data(as_text=True)


def test_app_registra_o_blueprint():
    texto = (Path(simulador.__file__).resolve().parents[1] / "app.py").read_text(encoding="utf-8")
    assert "app.register_blueprint(simulador_bp)" in texto


def _cliente_acad(monkeypatch, paginas_da_pessoa, senha="segredo-acad", url="https://acad.example/"):
    c = _cliente(monkeypatch, paginas_da_pessoa)
    if senha is None:
        monkeypatch.delenv("SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD", raising=False)
    else:
        monkeypatch.setenv("SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD", senha)
    c.application.config["SIMULADOR_ACADEMICO_URL"] = url
    return c


def test_academico_url_usa_o_servico_proprio(monkeypatch):
    r = _cliente_acad(monkeypatch, {"simulador_academico"}).get("/api/simulador/academico/url")
    assert r.status_code == 200
    assert r.get_json() == {
        "url": "https://acad.example",
        "avaliacao": "https://acad.example/05_avaliacao_academica.html?painel=1",
        "resultados": False,
    }


def test_academico_sem_endereco_configurado(monkeypatch):
    r = _cliente_acad(monkeypatch, {"simulador_academico"}, url="").get("/api/simulador/academico/url")
    assert r.get_json()["avaliacao"] == ""


def test_academico_url_sem_permissao_e_com_supervisor_academico(monkeypatch):
    assert _cliente_acad(monkeypatch, {"simulador_comercial"}).get("/api/simulador/academico/url").status_code == 403
    r = _cliente_acad(monkeypatch, {"simulador_academico", "simulador_academico_supervisor"}).get("/api/simulador/academico/url")
    assert r.get_json()["resultados"] is True


def test_resultados_academicos_usam_servico_e_senha_proprios(monkeypatch):
    chamadas = []

    def falso_get(url, headers=None, timeout=None):
        chamadas.append((url, headers["Authorization"]))
        return _Resp(200, b"<script>fetch('/api/supervisor/results')</script>", "text/html")

    monkeypatch.setattr(simulador.requests, "get", falso_get)
    r = _cliente_acad(monkeypatch, {"simulador_academico_supervisor"}).get("/simulador/academico/resultados")
    assert r.status_code == 200
    assert chamadas == [("https://acad.example/supervisor.html", _basic("segredo-acad"))]
    assert "'/simulador/academico/api/supervisor/results'" in r.get_data(as_text=True)


def test_permissoes_de_resultados_nao_se_misturam(monkeypatch):
    monkeypatch.setattr(simulador.requests, "get", lambda *a, **k: _Resp(200, b"<html>x</html>", "text/html"))
    assert _cliente_acad(monkeypatch, {"simulador_academico_supervisor"}).get("/simulador/resultados").status_code == 403
    assert _cliente_acad(monkeypatch, {"simulador_comercial_supervisor"}).get("/simulador/academico/resultados").status_code == 403
    assert _cliente_acad(monkeypatch, {"simulador_academico"}).get("/simulador/academico/resultados").status_code == 403


def test_resultados_academicos_sem_senha_avisam(monkeypatch):
    r = _cliente_acad(monkeypatch, {"simulador_academico_supervisor"}, senha=None).get("/simulador/academico/resultados")
    assert r.status_code == 503
    assert "SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD" in r.get_data(as_text=True)


def test_repasse_academico_vai_para_o_servico_academico(monkeypatch):
    enviados = []

    def falso_post(url, data=None, timeout=None, headers=None):
        enviados.append((url, headers["Authorization"]))
        return _Resp(200, b'{"ok":true}')

    monkeypatch.setattr(simulador.requests, "post", falso_post)
    r = _cliente_acad(monkeypatch, {"simulador_academico_supervisor"}).post(
        "/simulador/academico/api/supervisor/release", data=b'{"id":"x"}')
    assert r.status_code == 200
    assert enviados == [("https://acad.example/api/supervisor/release", _basic("segredo-acad"))]
