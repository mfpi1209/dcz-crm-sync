"""API da página `telas_aposentadas` (só admin): lista as telas aposentadas e muda o estado."""
from __future__ import annotations

import logging

from flask import Blueprint, jsonify, request, session

import telas_aposentadas as ta
from helpers import ALL_PAGES
from permissoes import so_admin

logger = logging.getLogger(__name__)

telas_aposentadas_bp = Blueprint("telas_aposentadas_bp", __name__)


@telas_aposentadas_bp.route("/api/telas-aposentadas", methods=["GET"])
@so_admin
def listar():
    try:
        return jsonify({"ok": True, "telas": ta.listar()})
    except Exception as e:
        logger.warning("telas_aposentadas: falha ao listar: %s", e)
        return jsonify({"ok": False, "error": "Não deu para ler a lista agora."}), 500


@telas_aposentadas_bp.route("/api/telas-aposentadas/<pagina>", methods=["POST"])
@so_admin
def definir(pagina: str):
    if pagina not in ALL_PAGES or pagina in ta.NUNCA_APOSENTAR:
        return jsonify({"ok": False, "error": "Tela desconhecida ou que não pode sair do menu."}), 400
    corpo = request.get_json(silent=True)
    valor = corpo.get("aposentada") if isinstance(corpo, dict) else None
    if not isinstance(valor, bool):
        return jsonify({"ok": False, "error": "Envie 'aposentada' como verdadeiro ou falso."}), 400
    try:
        ta.definir(pagina, valor, (session.get("username") or "").strip())
    except Exception as e:
        logger.warning("telas_aposentadas: falha ao gravar %s: %s", pagina, e)
        return jsonify({"ok": False, "error": "Não deu para gravar agora."}), 500
    return jsonify({"ok": True, "pagina": pagina, "aposentada": valor})
