"""URL do iframe do Disparador WhatsApp: função única e API (01/12/2026).

Prova de igualdade: o bloco Jinja ANTIGO do partial (guardado abaixo) é
renderizado e comparado com `montar_url_disparador` / a rota nova.
"""
from __future__ import annotations

import pytest
from flask import Flask, render_template_string, session

import navegacao
from routes import disparador_whatsapp as dw

BASE = "https://banco-disparador-whatsapp.6tqx2r.easypanel.host"

# Cópia do bloco Jinja do partial _disparador_whatsapp.html antes da mudança.
TEMPLATE_ANTIGO = """
{%- set _u = session.get('username', '') -%}
{%- set _role = session.get('role', '') -%}
{%- set _categoria = nav_categoria | default('', true) -%}
{%- set _u_local = _u.split('@')[0] -%}
{%- set _nome = _u_local.replace('.', ' ').replace('_', ' ').replace('-', ' ').title() -%}
{%- set _iframe_url = whatsapp_tool_base ~ '/?theme=dark&consultor=' ~ (_u | urlencode) ~ '&consultor_nome=' ~ (_nome | urlencode) ~ '&role=' ~ (_role | urlencode) ~ '&categoria=' ~ (_categoria | urlencode) -%}
{%- if consultores_academicos_admin -%}
  {%- set _consultores_str = consultores_academicos_admin | map(attribute='nome') | join('|') -%}
  {%- set _iframe_url = _iframe_url ~ '&consultores=' ~ (_consultores_str | urlencode) -%}
  {%- set _iframe_url = _iframe_url ~ '&consultores_json=' ~ (consultores_academicos_admin | tojson | urlencode) -%}
{%- endif -%}
{%- if abas_disparador_permitidas is not none and abas_disparador_permitidas -%}
  {%- set _abas_str = abas_disparador_permitidas | join('|') -%}
  {%- set _iframe_url = _iframe_url ~ '&abas_permitidas=' ~ (_abas_str | urlencode) -%}
{%- endif -%}
{{ _iframe_url | safe }}"""

CONSULTORES = [
    {"username": "ana.silva@x.com", "nome": "Ana Silva"},
    {"username": "jose@x.com", "nome": "José D'Ávila & Filho <1>"},
    {"username": "m@x.com", "nome": "Maria/Souza"},
]

CASOS = {
    "admin_com_consultores": dict(u="admin", role="admin", cat="", cons=CONSULTORES, abas=None),
    "supervisor_academico": dict(u="sup.acad@cruzeiro.com.br", role="viewer", cat="Supervisor Acadêmico",
                                 cons=CONSULTORES, abas=None),
    "comum_com_abas": dict(u="wesley.guerreiro@cruzeirodosul.edu.br", role="viewer", cat="Acadêmico",
                           cons=[], abas=["bases", "meu_painel"]),
    "comum_sem_abas": dict(u="carlos_souza", role="viewer", cat="Comercial", cons=[], abas=None),
    "dominio_e_hifen": dict(u="maria-clara_dos.santos@eduit.com.br", role="editor", cat="Acadêmico",
                            cons=[], abas=[]),
    "especiais_acentos": dict(u="joão.açaí+teste@dominio.com", role="viewer", cat="Supervisor Acadêmico",
                              cons=[{"username": "a", "nome": "Çé Ü"}], abas=["regras"]),
    "espacos_e_barra": dict(u="a b/c?d=e&f#g", role="viewer", cat="Cat & Outra/Sub", cons=[], abas=None),
    "sem_usuario": dict(u="", role="", cat="", cons=[], abas=None),
}


def _app():
    app = Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(dw.disparador_whatsapp_bp)
    return app


@pytest.mark.parametrize("nome", list(CASOS))
def test_funcao_igual_ao_jinja_antigo(nome):
    c = CASOS[nome]
    app = _app()
    with app.test_request_context():
        session["username"] = c["u"]
        session["role"] = c["role"]
        antigo = render_template_string(
            TEMPLATE_ANTIGO,
            nav_categoria=c["cat"],
            whatsapp_tool_base=BASE,
            consultores_academicos_admin=c["cons"],
            abas_disparador_permitidas=c["abas"],
        )
        novo = dw.montar_url_disparador(BASE, c["u"], c["role"], c["cat"], c["cons"], c["abas"])
    assert novo == antigo
    assert novo.startswith(BASE + "/?theme=dark&consultor=")


def test_casos_cobrem_codificacao_especial():
    """Garante que a comparação acima exercita %-encoding e \\u00xx do tojson."""
    novo = dw.montar_url_disparador(BASE, "joão@x", "viewer", "Cat & Outra", CONSULTORES, ["a", "b"])
    assert "%C3%A3" in novo and "%26" in novo and "%5Cu0027" in novo and "abas_permitidas=a%7Cb" in novo


def _fixar_usuario(monkeypatch, role="admin", pages=("disparador_whatsapp",), cat="", consultores=()):
    monkeypatch.setattr(navegacao, "carregar_usuario", lambda: (role, set(pages), cat))
    import helpers
    monkeypatch.setattr(helpers, "list_consultores_academicos", lambda: list(consultores))
    monkeypatch.setenv("WHATSAPP_TOOL_BASE_URL", BASE + "/")


def _logar(cli, username, role, uid=7):
    with cli.session_transaction() as s:
        s.update(authenticated=True, username=username, role=role, user_id=uid)


def test_rota_devolve_a_mesma_url_do_jinja_antigo(monkeypatch):
    _fixar_usuario(monkeypatch, "admin", cat="", consultores=CONSULTORES)
    app = _app()
    cli = app.test_client()
    _logar(cli, "admin", "admin", uid=1)
    r = cli.get("/api/disparador-whatsapp/url")
    assert r.status_code == 200
    with app.test_request_context():
        session["username"], session["role"] = "admin", "admin"
        antigo = render_template_string(
            TEMPLATE_ANTIGO, nav_categoria="", whatsapp_tool_base=BASE,
            consultores_academicos_admin=CONSULTORES, abas_disparador_permitidas=None)
    assert r.get_json() == {"url": antigo}


def test_rota_usuario_comum_com_sub_permissoes(monkeypatch):
    _fixar_usuario(monkeypatch, "viewer", pages=("disparador_whatsapp", "disparador_whatsapp_bases"), cat="Acadêmico")
    # a permissão da página vem de user_permissions: simulada como concedida
    monkeypatch.setattr(dw, "_user_has_permission", lambda: (True, 200, None))
    cli = _app().test_client()
    _logar(cli, "ana.souza@x.com", "viewer")
    url = cli.get("/api/disparador-whatsapp/url").get_json()["url"]
    assert url == dw.montar_url_disparador(BASE, "ana.souza@x.com", "viewer", "Acadêmico", [], ["bases"])
    assert "abas_permitidas=bases" in url and "consultores=" not in url


class _ConnSemPermissao:
    def cursor(self):
        return self
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False
    def execute(self, *a):
        pass
    def fetchone(self):
        return None
    def close(self):
        pass


def test_rota_recusa_sem_login_e_sem_a_pagina(monkeypatch):
    _fixar_usuario(monkeypatch, "viewer")
    monkeypatch.setattr(dw, "conectar", lambda **k: _ConnSemPermissao())
    cli = _app().test_client()
    assert cli.get("/api/disparador-whatsapp/url").status_code == 401
    _logar(cli, "ana", "viewer")
    r = cli.get("/api/disparador-whatsapp/url")
    assert r.status_code == 403
    assert "url" not in r.get_json()
