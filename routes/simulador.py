"""Avaliação Comercial (página `simulador_comercial`) e Avaliação Acadêmica (`simulador_academico`).

Cada avaliação é um app próprio no EasyPanel e o painel só o mostra num iframe:
- Comercial: serviço "treinmento" (repo Treinamento), `app.config["SIMULADOR_URL"]` (variável
  SIMULADOR_URL), aberto direto na Avaliação 03 (as avaliações 01, 02 e 04 não aparecem no painel).
- Acadêmica (08/12): serviço próprio (repo treinamento_acad, privado), `app.config["SIMULADOR_ACADEMICO_URL"]`
  (variável SIMULADOR_ACADEMICO_URL, sem padrão), página `05_avaliacao_academica.html`.
Para aparecer dentro do painel, cada serviço precisa ter o domínio do painel em ALLOW_FRAME_FROM.

Resultados: a central do supervisor de cada serviço pede usuário e senha (Basic). Quem está logado no
painel com a permissão de resultados da área abre a central pelo painel, sem senha: o painel busca a
página e repassa as três chamadas dela (/api/supervisor/results, /release e /import) com a senha do
supervisor da área, que fica só no servidor. Admin sempre pode.
- Comercial: /simulador/resultados, permissão `simulador_comercial_supervisor`, senha SIMULADOR_SUPERVISOR_PASSWORD.
- Acadêmica: /simulador/academico/resultados, permissão `simulador_academico_supervisor`, senha
  SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD.
"""
import base64
import os

import requests
from flask import Blueprint, Response, current_app, jsonify, request

from permissoes import exige_pagina, tem_alguma_pagina

simulador_bp = Blueprint("simulador_bp", __name__)

PAGINA_AVALIACAO = "03_simulacoes_completas.html?painel=1"  # painel=1: sem a barra lateral do Bwipo
PAGINA_AVALIACAO_ACADEMICA = "05_avaliacao_academica.html?painel=1"
PERM_RESULTADOS = "simulador_comercial_supervisor"
PERM_RESULTADOS_ACADEMICO = "simulador_academico_supervisor"
_TIMEOUT = 20
_MAX_IMPORT = 12_000_000  # mesmo teto do serviço

# Configuração por área: chave do app.config com o endereço, variável da senha e prefixo das rotas.
AREAS = {
    "comercial": {"config": "SIMULADOR_URL", "senha": "SIMULADOR_SUPERVISOR_PASSWORD", "prefixo": "/simulador"},
    "academico": {"config": "SIMULADOR_ACADEMICO_URL", "senha": "SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD",
                  "prefixo": "/simulador/academico"},
}


def _base(area: str = "comercial") -> str:
    return (current_app.config.get(AREAS[area]["config"]) or "").rstrip("/")


def _senha(area: str = "comercial") -> str:
    return os.getenv(AREAS[area]["senha"], "")


def _auth(area: str = "comercial") -> dict:
    tok = base64.b64encode(f"supervisor:{_senha(area)}".encode()).decode()
    return {"Authorization": f"Basic {tok}"}


def _sem_config(area: str = "comercial"):
    if not _base(area):
        return f"O endereço do simulador ({AREAS[area]['config']}) não está configurado."
    if not _senha(area):
        return f"A senha do supervisor do simulador ({AREAS[area]['senha']}) não está configurada no painel."
    return None


def _repasse(r: requests.Response) -> Response:
    """Devolve a resposta do serviço. 401 do serviço = senha do painel diferente da do serviço."""
    if r.status_code == 401:
        return jsonify({"error": "A senha do supervisor configurada no painel não confere com a do simulador."}), 502
    return Response(r.content, status=r.status_code,
                    content_type=r.headers.get("Content-Type", "application/json; charset=utf-8"),
                    headers={"Cache-Control": "no-store"})


def _url(area: str, pagina: str, perm_resultados: str):
    base = _base(area)
    return jsonify({
        "url": base,
        "avaliacao": f"{base}/{pagina}" if base else "",
        "resultados": tem_alguma_pagina(perm_resultados),
    })


def _central(area: str):
    erro = _sem_config(area)
    if erro:
        return Response(erro, status=503, content_type="text/plain; charset=utf-8")
    try:
        r = requests.get(f"{_base(area)}/supervisor.html", headers=_auth(area), timeout=_TIMEOUT)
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
    html = html.replace("'/api/supervisor/", f"'{AREAS[area]['prefixo']}/api/supervisor/")
    # "Voltar à central" levaria a páginas que o painel não mostra.
    html = html.replace('<a href="index.html">Voltar à central</a>', "")
    return Response(html, content_type="text/html; charset=utf-8",
                    headers={"Cache-Control": "no-store", "X-Frame-Options": "SAMEORIGIN"})


def _results(area: str):
    erro = _sem_config(area)
    if erro:
        return jsonify({"error": erro}), 503
    try:
        return _repasse(requests.get(f"{_base(area)}/api/supervisor/results", headers=_auth(area), timeout=_TIMEOUT))
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 502


def _supervisor_post(area: str, acao: str):
    if acao not in ("release", "import"):
        return jsonify({"error": "Não encontrado"}), 404
    erro = _sem_config(area)
    if erro:
        return jsonify({"error": erro}), 503
    corpo = request.get_data(cache=False)
    if not corpo or len(corpo) > _MAX_IMPORT:
        return jsonify({"error": "Pedido inválido"}), 400
    try:
        r = requests.post(f"{_base(area)}/api/supervisor/{acao}", data=corpo, timeout=_TIMEOUT,
                          headers={**_auth(area), "Content-Type": "application/json"})
    except requests.RequestException:
        return jsonify({"error": "O simulador não respondeu."}), 502
    return _repasse(r)


# --- Comercial -------------------------------------------------------------------------------

@simulador_bp.route("/api/simulador/url", methods=["GET"])
@exige_pagina("simulador_comercial")
def api_simulador_url():
    return _url("comercial", PAGINA_AVALIACAO, PERM_RESULTADOS)


@simulador_bp.route("/simulador/resultados", methods=["GET"])
@exige_pagina(PERM_RESULTADOS)
def simulador_resultados():
    return _central("comercial")


@simulador_bp.route("/simulador/api/supervisor/results", methods=["GET"])
@exige_pagina(PERM_RESULTADOS)
def simulador_api_results():
    return _results("comercial")


@simulador_bp.route("/simulador/api/supervisor/<acao>", methods=["POST"])
@exige_pagina(PERM_RESULTADOS)
def simulador_api_supervisor_post(acao):
    return _supervisor_post("comercial", acao)


# --- Acadêmica (08/12) -----------------------------------------------------------------------

@simulador_bp.route("/api/simulador/academico/url", methods=["GET"])
@exige_pagina("simulador_academico")
def api_simulador_academico_url():
    return _url("academico", PAGINA_AVALIACAO_ACADEMICA, PERM_RESULTADOS_ACADEMICO)


@simulador_bp.route("/simulador/academico/resultados", methods=["GET"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_resultados():
    return _central("academico")


@simulador_bp.route("/simulador/academico/api/supervisor/results", methods=["GET"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_api_results():
    return _results("academico")


@simulador_bp.route("/simulador/academico/api/supervisor/<acao>", methods=["POST"])
@exige_pagina(PERM_RESULTADOS_ACADEMICO)
def simulador_academico_api_supervisor_post(acao):
    return _supervisor_post("academico", acao)
