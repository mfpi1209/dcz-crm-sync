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

Trilha comercial (10/12): a trilha de 5 dias (antes num site do ChatGPT) passou a ser servida pelo
mesmo serviço, em /trilha/. A aba mostra três abas: Trilha comercial, Simulações completas (AV03) e
Supervisão (a central acima, que agora traz também o progresso da trilha e a liberação dos dias;
o painel repassa /api/supervisor/trilha e /trilha-release). O nome do login vai em ?nome= só para
preencher o campo da trilha quando ele está vazio.
"""
import base64
import os
from urllib.parse import quote

import requests
from flask import Blueprint, Response, current_app, jsonify, request, session

from helpers import display_name_from_login

from permissoes import exige_pagina, tem_alguma_pagina

simulador_bp = Blueprint("simulador_bp", __name__)

PAGINA_AVALIACAO = "03_simulacoes_completas.html?painel=1"  # painel=1: sem a barra lateral do Bwipo
PAGINA_TRILHA = "trilha/?painel=1"  # painel=1: sem o cabeçalho próprio da trilha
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


@simulador_bp.route("/api/simulador/url", methods=["GET"])
@exige_pagina("simulador_comercial")
def api_simulador_url():
    base = _base()
    nome = display_name_from_login(session.get("username") or "")
    trilha = f"{base}/{PAGINA_TRILHA}" + (f"&nome={quote(nome)}" if nome else "") if base else ""
    return jsonify({
        "url": base,
        "avaliacao": f"{base}/{PAGINA_AVALIACAO}" if base else "",
        "trilha": trilha,
        "resultados": tem_alguma_pagina(PERM_RESULTADOS),
    })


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
    # "Voltar à central" levaria às avaliações 01, 02 e 04, que o painel não mostra.
    html = html.replace('<a href="index.html">Voltar à central</a>', "")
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
