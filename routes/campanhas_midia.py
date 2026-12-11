"""
Campanhas (Google + Meta): rotas de leitura sobre `leads_midia` (banco google_ads).

As telas Hoje, Funil e Mídia leem só a tabela pronta (Rastreio lê também `entradas_site`), nunca o Bwipo nem o dcz_sync. Cache de 3 min por
rota (o gunicorn tem 4 threads).
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime

from flask import Blueprint, jsonify, request

from db import get_google_ads_conn
from permissoes import exige_pagina
from services import leads_midia_aceite as aceite_svc
from services import leads_midia_painel as painel
from services import rastreio_painel

logger = logging.getLogger(__name__)

campanhas_midia_bp = Blueprint("campanhas_midia_bp", __name__)

_TTL = 180
_cache: dict = {}
_lock = threading.Lock()


def _resposta(chave: str, fn):
    """Cache de 3 min; erro de banco ou de consulta responde 502 sem derrubar a página."""
    with _lock:
        hit = _cache.get(chave)
        if hit and time.time() - hit[0] < _TTL:
            return jsonify({"ok": True, **hit[1]})
    try:
        conn = get_google_ads_conn()
        try:
            with conn.cursor() as cur:
                dados = fn(cur)
        finally:
            conn.close()
    except Exception:
        logger.exception("campanhas_midia %s", chave)
        # o texto da exceção (host, usuário do banco) fica só no log
        return jsonify({"ok": False, "error": "Falha ao consultar leads_midia. Tente de novo em instantes."}), 502
    with _lock:
        agora = time.time()
        _cache[chave] = (agora, dados)
        for k in [k for k, (t, _) in _cache.items() if agora - t >= _TTL]:
            _cache.pop(k, None)
    return jsonify({"ok": True, **dados})


def _data(nome: str, hoje: date) -> date | None:
    """Data AAAA-MM-DD do query string, presa entre 01/10/2026 (início dos dados) e hoje; inválida = None."""
    try:
        d = date.fromisoformat(request.args.get(nome) or "")
    except ValueError:
        return None
    return min(max(d, painel.INICIO_DADOS), hoje)


def _intervalo(hoje: date) -> tuple[date | None, date | None]:
    """ini/fim escolhidos na tela (qualquer um pode faltar); invertidos, troca."""
    ini, fim = _data("ini", hoje), _data("fim", hoje)
    if ini and fim and ini > fim:
        ini, fim = fim, ini
    return ini, fim


@campanhas_midia_bp.route("/api/campanhas-midia/hoje")
@exige_pagina("campanhas_midia")
def api_campanhas_midia_hoje():
    agora = datetime.now(painel.BRT)
    dia = _data("dia", agora.date())
    if dia == agora.date():
        dia = None
    return _resposta(f"hoje:{dia or ''}", lambda cur: painel.hoje(cur, agora, dia))


@campanhas_midia_bp.route("/api/campanhas-midia/funil")
@exige_pagina("campanhas_midia")
def api_campanhas_midia_funil():
    hoje = datetime.now(painel.BRT).date()
    ini, fim = _intervalo(hoje)
    return _resposta(f"funil:{ini or ''}:{fim or ''}", lambda cur: painel.funil(cur, hoje, ini_dia=ini, fim_dia=fim))


@campanhas_midia_bp.route("/api/campanhas-midia/midia")
@exige_pagina("campanhas_midia")
def api_campanhas_midia_midia():
    hoje = datetime.now(painel.BRT).date()
    ini, fim = _intervalo(hoje)
    return _resposta(f"midia:{ini or ''}:{fim or ''}", lambda cur: painel.midia(cur, hoje, ini_dia=ini, fim_dia=fim))


@campanhas_midia_bp.route("/api/campanhas-midia/rastreio")
@exige_pagina("campanhas_midia")
def api_campanhas_midia_rastreio():
    try:
        dias = int(request.args.get("dias", "30"))
    except ValueError:
        dias = 30
    if dias not in rastreio_painel.PERIODOS:
        dias = 30
    hoje = datetime.now(painel.BRT).date()
    ini, fim = _intervalo(hoje)
    tipo = request.args.get("tipo", "todos")
    if tipo not in rastreio_painel.TIPOS:
        tipo = "todos"
    chave = (f"rastreio:{ini}:{fim}" if (ini or fim) else f"rastreio:{dias}") + f":{tipo}"
    return _resposta(chave, lambda cur: rastreio_painel.rastreio(cur, hoje, dias, ini, fim, tipo))


@campanhas_midia_bp.route("/api/campanhas-midia/aceite")
@exige_pagina()  # só admin: cada data nova faz uma chamada HTTP ao Supabase dentro do request
def api_campanhas_midia_aceite():
    bruto = request.args.get("data") or datetime.now(painel.BRT).date().isoformat()
    try:
        dia = date.fromisoformat(bruto)
    except ValueError:
        return jsonify({"ok": False, "error": "Data inválida (use AAAA-MM-DD)"}), 400
    return _resposta(
        f"aceite:{dia}", lambda cur: aceite_svc.calcular(cur, dia, aceite_svc._ref_google(dia), None)
    )
