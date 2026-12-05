"""Simulador comercial (página `simulador_comercial`), 04/12/2026.

O simulador é um app próprio (serviço "treinmento" do EasyPanel, repo Treinamento); o painel só o
mostra num iframe. O endereço é o mesmo do partial antigo: `app.config["SIMULADOR_URL"]` (variável
SIMULADOR_URL). Para aparecer dentro do painel, o serviço precisa ter o domínio do painel em
ALLOW_FRAME_FROM (o /app/ fica no mesmo domínio do painel antigo).
"""
from flask import Blueprint, current_app, jsonify

from permissoes import exige_pagina

simulador_bp = Blueprint("simulador_bp", __name__)


@simulador_bp.route("/api/simulador/url", methods=["GET"])
@exige_pagina("simulador_comercial")
def api_simulador_url():
    return jsonify({"url": (current_app.config.get("SIMULADOR_URL") or "").rstrip("/")})
