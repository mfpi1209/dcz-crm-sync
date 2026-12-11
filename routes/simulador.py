"""Avaliação Comercial (página `simulador_comercial`; até 07/12 "Simulador comercial").

O simulador é um app próprio (serviço "treinmento" do EasyPanel, repo Treinamento); o painel só o
mostra num iframe. O endereço é o mesmo do partial antigo: `app.config["SIMULADOR_URL"]` (variável
SIMULADOR_URL). Para aparecer dentro do painel, o serviço precisa ter o domínio do painel em
ALLOW_FRAME_FROM (o /app/ fica no mesmo domínio do painel antigo). A aba abre direto na
Avaliação 03 (simulador de atendimento); as avaliações 01, 02 e 04 não aparecem no painel.

Resultados (07/12): a central do supervisor do Treinamento pede usuário e senha (Basic). Quem está
logado no painel com a permissão `simulador_comercial_supervisor` abre a central por
/simulador/resultados, sem senha: o painel busca a página e repassa as três chamadas dela
(/api/supervisor/results, /release e /import) com a senha do supervisor, que fica só no servidor
(variável SIMULADOR_SUPERVISOR_PASSWORD, igual à SUPERVISOR_PASSWORD do serviço). Admin sempre pode.

Academia de Polos (10/12): a aba mostra o portal combinado com o GPT, servido pelo painel em
/simulador/academia (cópia do site "Academia de Polos"): cartões Trilha comercial (a trilha de 5 dias,
agora no serviço Treinamento em /trilha/, abre dentro do portal) e Simulações completas (AV03, em outra
aba). Quem tem a permissão de Resultados vê "Supervisão" (/simulador/academia/supervisao), com
"Progresso da trilha" (/simulador/resultados?parte=trilha) e "Resultados das simulações"
(?parte=simulacoes); o painel repassa também /api/supervisor/trilha e /trilha-release. O nome do
login vai em ?nome= só para preencher o campo da trilha quando ele está vazio.
"""
import base64
import os
from html import escape as html_escape
from urllib.parse import quote

import requests
from flask import Blueprint, Response, current_app, jsonify, render_template, request, session

from helpers import display_name_from_login

from permissoes import exige_pagina, tem_alguma_pagina

simulador_bp = Blueprint("simulador_bp", __name__)

PAGINA_AVALIACAO = "03_simulacoes_completas.html?painel=1"  # painel=1: sem a barra lateral do Bwipo
PAGINA_TRILHA = "trilha/"  # com o cabeçalho "Academia Comercial", como no portal do GPT
PERM_RESULTADOS = "simulador_comercial_supervisor"
_TIMEOUT = 20
_MAX_IMPORT = 12_000_000  # mesmo teto do serviço


def _base() -> str:
    return (current_app.config.get("SIMULADOR_URL") or "").rstrip("/")


def _senha() -> str:
    return os.getenv("SIMULADOR_SUPERVISOR_PASSWORD", "")


def _auth() -> dict:
    tok = base64.b64encode(f"supervisor:{_senha()}".encode()).decode()
    return {"Authorization": f"Basic {tok}"}


def _sem_config():
    if not _base():
        return "O endereço do simulador (SIMULADOR_URL) não está configurado."
    if not _senha():
        return "A senha do supervisor do simulador (SIMULADOR_SUPERVISOR_PASSWORD) não está configurada no painel."
    return None


def _repasse(r: requests.Response) -> Response:
    """Devolve a resposta do serviço. 401 do serviço = senha do painel diferente da do serviço."""
    if r.status_code == 401:
        return jsonify({"error": "A senha do supervisor configurada no painel não confere com a do simulador."}), 502
    return Response(r.content, status=r.status_code,
                    content_type=r.headers.get("Content-Type", "application/json; charset=utf-8"),
                    headers={"Cache-Control": "no-store"})


def _enderecos() -> dict:
    base = _base()
    nome = display_name_from_login(session.get("username") or "")
    trilha = f"{base}/{PAGINA_TRILHA}" + (f"?nome={quote(nome)}" if nome else "") if base else ""
    return {
        "url": base,
        "avaliacao": f"{base}/{PAGINA_AVALIACAO}" if base else "",
        "trilha": trilha,
        "academia": "/simulador/academia" if base else "",
        "resultados": tem_alguma_pagina(PERM_RESULTADOS),
    }


@simulador_bp.route("/api/simulador/url", methods=["GET"])
@exige_pagina("simulador_comercial")
def api_simulador_url():
    return jsonify(_enderecos())


def _pagina(html: str) -> Response:
    return Response(html, content_type="text/html; charset=utf-8",
                    headers={"Cache-Control": "no-store", "X-Frame-Options": "SAMEORIGIN"})


@simulador_bp.route("/simulador/academia", methods=["GET"])
@exige_pagina("simulador_comercial")
def simulador_academia():
    e = _enderecos()
    return _pagina(render_template("simulador/academia.html", trilha=e["trilha"], avaliacao=e["avaliacao"],
                                   supervisao=e["resultados"]))


@simulador_bp.route("/simulador/academia/supervisao", methods=["GET"])
@exige_pagina(PERM_RESULTADOS)
def simulador_academia_supervisao():
    return _pagina(render_template("simulador/academia_supervisao.html"))


@simulador_bp.route("/simulador/resultados", methods=["GET"])
@exige_pagina(PERM_RESULTADOS)
def simulador_resultados():
    erro = _sem_config()
    if erro:
        return Response(erro, status=503, content_type="text/plain; charset=utf-8")
    try:
        r = requests.get(f"{_base()}/supervisor.html", headers=_auth(), timeout=_TIMEOUT)
    except requests.RequestException:
        return Response("O simulador não respondeu. Tente de novo em instantes.", status=502,
                        content_type="text/plain; charset=utf-8")
    if r.status_code == 401:
        return Response("A senha do supervisor configurada no painel não confere com a do simulador.",
                        status=502, content_type="text/plain; charset=utf-8")
    if r.status_code != 200:
        return Response("O simulador não entregou a central de resultados.", status=502,
                        content_type="text/plain; charset=utf-8")
    html = r.content.decode("utf-8")
    # As chamadas da página vão para o painel, que repassa com a senha.
    html = html.replace("'/api/supervisor/", "'/simulador/api/supervisor/")
    # Os testes e as regras da trilha (data.js) vêm do próprio serviço.
    html = html.replace('src="/trilha/', f'src="{_base()}/trilha/')
    # "Voltar à central" levaria às avaliações 01, 02 e 04, que o painel não mostra: volta à Supervisão do portal.
    html = html.replace('<a href="index.html">Voltar à central</a>',
                        '<a href="/simulador/academia/supervisao">Voltar à Supervisão</a>')
    return Response(html, content_type="text/html; charset=utf-8",
                    headers={"Cache-Control": "no-store", "X-Frame-Options": "SAMEORIGIN"})


@simulador_bp.route("/simulador/api/supervisor/<recurso>", methods=["GET"])
@exige_pagina(PERM_RESULTADOS)
def simulador_api_results(recurso):
    if recurso not in ("results", "trilha"):
        return jsonify({"error": "Não encontrado"}), 404
    erro = _sem_config()
    if erro:
        return jsonify({"error": erro}), 503
    try:
        return _repasse(requests.get(f"{_base()}/api/supervisor/{recurso}", headers=_auth(), timeout=_TIMEOUT))
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 502


@simulador_bp.route("/simulador/api/supervisor/<acao>", methods=["POST"])
@exige_pagina(PERM_RESULTADOS)
def simulador_api_supervisor_post(acao):
    if acao not in ("release", "import", "trilha-release"):
        return jsonify({"error": "Não encontrado"}), 404
    erro = _sem_config()
    if erro:
        return jsonify({"error": erro}), 503
    corpo = request.get_data(cache=False)
    if not corpo or len(corpo) > _MAX_IMPORT:
        return jsonify({"error": "Pedido inválido"}), 400
    try:
        r = requests.post(f"{_base()}/api/supervisor/{acao}", data=corpo, timeout=_TIMEOUT,
                          headers={**_auth(), "Content-Type": "application/json"})
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 502
    return _repasse(r)


# --- Avaliação Acadêmica (página `simulador_academico`) ------------------------------------------
# App próprio (serviço do repo treinamento_acad, privado), separado do Treinamento comercial: endereço
# em SIMULADOR_ACADEMICO_URL (sem padrão) e senha de supervisor em SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD
# (igual à SUPERVISOR_PASSWORD do serviço; só serve de chave entre painel e serviço, ninguém a digita).
# Quem vê o quê é decidido pelas permissões do painel: `simulador_academico` (a aba) e
# `simulador_academico_supervisor` (Resultados); admin sempre pode. As rotas da comercial não mudam.
PAGINA_AVALIACAO_ACADEMICA = "05_avaliacao_academica.html?painel=1"
PERM_RESULTADOS_ACADEMICO = "simulador_academico_supervisor"


def _aviso_ac(msg: str):
    """Erro da central de Resultados como página comum (status 200). O proxy do EasyPanel troca
    qualquer 502/503 do painel pela página "Service is not reachable" e esconderia o motivo real."""
    html = ("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
            "<body style='font:16px system-ui,sans-serif;display:grid;place-items:center;min-height:90vh;margin:0;"
            "background:#0b1623;color:#e6edf6'><div style='max-width:520px;padding:24px;text-align:center'>"
            "<h2 style='margin:0 0 8px'>Não foi possível abrir os Resultados</h2>"
            f"<p style='opacity:.85'>{html_escape(msg)}</p></div></body>")
    return Response(html, content_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})


def _base_ac() -> str:
    return (current_app.config.get("SIMULADOR_ACADEMICO_URL") or "").rstrip("/")


def _senha_ac() -> str:
    return os.getenv("SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD", "")


def _auth_ac() -> dict:
    tok = base64.b64encode(f"supervisor:{_senha_ac()}".encode()).decode()
    return {"Authorization": f"Basic {tok}"}


def _sem_config_ac():
    if not _base_ac():
        return "O endereço do simulador acadêmico (SIMULADOR_ACADEMICO_URL) não está configurado."
    if not _senha_ac():
        return "A senha do supervisor do simulador acadêmico (SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD) não está configurada no painel."
    return None


@simulador_bp.route("/api/simulador/academico/url", methods=["GET"])
@exige_pagina("simulador_academico")
def api_simulador_academico_url():
    base = _base_ac()
    return jsonify({
        "url": base,
        "avaliacao": f"{base}/{PAGINA_AVALIACAO_ACADEMICA}" if base else "",
        "resultados": tem_alguma_pagina(PERM_RESULTADOS_ACADEMICO),
    })


@simulador_bp.route("/simulador/academico/resultados", methods=["GET"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_resultados():
    erro = _sem_config_ac()
    if erro:
        return _aviso_ac(erro)
    try:
        r = requests.get(f"{_base_ac()}/supervisor.html", headers=_auth_ac(), timeout=_TIMEOUT)
    except requests.RequestException:
        return _aviso_ac("O simulador não respondeu. Tente de novo em instantes.")
    if r.status_code == 401:
        return _aviso_ac("A senha do supervisor configurada no painel não confere com a do simulador.")
    if r.status_code != 200:
        return _aviso_ac("O simulador não entregou a central de resultados.")
    html = r.content.decode("utf-8")
    # As chamadas da página vão para o painel, que repassa com a senha; os arquivos (tema, resultado) vêm do serviço.
    html = html.replace("'/api/supervisor/", "'/simulador/academico/api/supervisor/")
    base = _base_ac()
    for arq in ("/tema.js", "/tema.css", "/resultado.js", "/resultado.css"):
        html = html.replace(f'"{arq}"', f'"{base}{arq}"')
    return Response(html, content_type="text/html; charset=utf-8",
                    headers={"Cache-Control": "no-store", "X-Frame-Options": "SAMEORIGIN"})


@simulador_bp.route("/simulador/academico/api/supervisor/results", methods=["GET"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_api_results():
    erro = _sem_config_ac()
    if erro:
        return jsonify({"error": erro}), 424
    try:
        return _repasse(requests.get(f"{_base_ac()}/api/supervisor/results", headers=_auth_ac(), timeout=_TIMEOUT))
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 424


@simulador_bp.route("/simulador/academico/api/supervisor/<acao>", methods=["POST"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_api_supervisor_post(acao):
    if acao not in ("release", "import"):
        return jsonify({"error": "Não encontrado"}), 404
    erro = _sem_config_ac()
    if erro:
        return jsonify({"error": erro}), 424
    corpo = request.get_data(cache=False)
    if not corpo or len(corpo) > _MAX_IMPORT:
        return jsonify({"error": "Pedido inválido"}), 400
    try:
        r = requests.post(f"{_base_ac()}/api/supervisor/{acao}", data=corpo, timeout=_TIMEOUT,
                          headers={**_auth_ac(), "Content-Type": "application/json"})
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 424
    return _repasse(r)
