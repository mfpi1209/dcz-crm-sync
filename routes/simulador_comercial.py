"""Simulador comercial (Treinamento Bwipo) dentro do painel.

Era um servidor próprio (server.py, http.server + SQLite). Aqui as mesmas rotas
ficam sob /simulador/ e passam pelo login do painel:

- páginas das avaliações (01–04) e /simulador/api/results: página `simulador_comercial`;
- IA da Avaliação 03 (/simulador/api/ai/*): mesma página; a chave fica só no servidor,
  em SIMULADOR_OPENAI_API_KEY (simulador_comercial/simulador_ia.py, prefixo SIMULADOR_);
- central do supervisor: página `simulador_comercial_supervisor` (admin passa sempre),
  no lugar da senha Basic do servidor antigo.

Resultados vão para o Postgres (`simulador_tentativas`). A IA guarda sessões,
memória e consumo em SQLite (SIMULADOR_AI_DB, padrão data/simulador/ia.sqlite3).
"""
from __future__ import annotations

import datetime
import json
import logging
import os
import threading
from pathlib import Path

from flask import Blueprint, Response, abort, jsonify, redirect, request, session

from db import get_conn
from permissoes import exige_pagina

logger = logging.getLogger(__name__)
simulador_comercial_bp = Blueprint("simulador_comercial_bp", __name__)

PAGE = "simulador_comercial"
PAGE_SUPERVISOR = "simulador_comercial_supervisor"
RAIZ = Path(__file__).resolve().parent.parent / "simulador_comercial"
PAGINAS = RAIZ / "paginas"
PUBLICAS = {
    "index.html", "01_conhecimentos_gerais.html", "02_situacoes_e_filas.html",
    "03_simulacoes_completas.html", "04_gestao_de_filas.html", "results.js",
}

_ai = None
_ai_erro = None
_ai_lock = threading.Lock()
_tabela_ok = False


def _servico_ia():
    """AIService criado na primeira chamada (lê a base de conhecimento e os prompts)."""
    global _ai, _ai_erro
    if _ai is not None or _ai_erro is not None:
        return _ai
    with _ai_lock:
        if _ai is None and _ai_erro is None:
            try:
                from simulador_comercial import simulador_ia
                padrao = Path(__file__).resolve().parent.parent / "data" / "simulador" / "ia.sqlite3"
                db_path = Path(os.getenv("SIMULADOR_AI_DB") or padrao)
                db_path.parent.mkdir(parents=True, exist_ok=True)
                _ai = simulador_ia.AIService(db_path)
                st = _ai.status()
                logger.info("Simulador IA: provedor=%s modelo=%s", st.get("provider"), st.get("model"))
            except Exception as e:  # a AV03 segue no modo offline
                _ai_erro = f"{type(e).__name__}: {e}"
                logger.warning("Simulador IA indisponível (%s); AV03 só no modo offline.", _ai_erro)
    return _ai


def _ip() -> str:
    fwd = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
    return fwd or (request.remote_addr or "")


def _arquivo(nome: str, tipo: str) -> Response:
    resp = Response((PAGINAS / nome).read_bytes(), mimetype=tipo)
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


def _garantir_tabela(cur) -> None:
    global _tabela_ok
    if _tabela_ok:
        return
    cur.execute("""
        CREATE TABLE IF NOT EXISTS simulador_tentativas (
            id TEXT PRIMARY KEY,
            dados JSONB NOT NULL,
            recebido_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            user_id INTEGER,
            username TEXT
        )
    """)
    _tabela_ok = True


def _validar(r) -> dict | None:
    """Mesma validação do server.py original."""
    try:
        a = r["assessment"]; nome = r["name"]; aid = r["attemptId"]
        nota = r["result"]["grade"]; data = r["completedAt"]
        assert type(a) is int and a in (1, 2, 3, 4)
        assert isinstance(nome, str) and 0 < len(nome.strip()) <= 100
        assert isinstance(aid, str) and 0 < len(aid) <= 200
        assert type(nota) in (int, float) and 0 <= nota <= 10
        datetime.datetime.fromisoformat(data.replace("Z", "+00:00"))
    except Exception:
        return None
    r["name"] = nome.strip()
    return r


def _gravar(r: dict) -> bool:
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            _garantir_tabela(cur)
            cur.execute(
                "INSERT INTO simulador_tentativas (id, dados, user_id, username) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (id) DO NOTHING",
                (r["attemptId"], json.dumps(r, ensure_ascii=False),
                 session.get("user_id"), session.get("username")),
            )
            inserido = cur.rowcount > 0
        conn.commit()
        return inserido
    finally:
        conn.close()


def _corpo_json(limite: int):
    tamanho = request.content_length or 0
    if not 0 < tamanho <= limite:
        return None
    try:
        return json.loads(request.get_data())
    except ValueError:
        return None


# ── Páginas ─────────────────────────────────────────────────────────────

@simulador_comercial_bp.route("/simulador")
@exige_pagina(PAGE)
def simulador_raiz():
    return redirect("/simulador/")  # barra final: os links das páginas são relativos


@simulador_comercial_bp.route("/simulador/")
@simulador_comercial_bp.route("/simulador/<nome>")
@exige_pagina(PAGE, PAGE_SUPERVISOR)
def simulador_pagina(nome: str = "index.html"):
    if nome == "supervisor.html":
        return simulador_supervisor()
    if nome not in PUBLICAS:
        abort(404)
    tipo = "application/javascript" if nome.endswith(".js") else "text/html"
    return _arquivo(nome, tipo)


@exige_pagina(PAGE_SUPERVISOR)
def simulador_supervisor():
    return _arquivo("supervisor.html", "text/html")


# ── Resultados ──────────────────────────────────────────────────────────

@simulador_comercial_bp.route("/simulador/api/results", methods=["POST"])
@exige_pagina(PAGE)
def simulador_resultado():
    r = _validar(_corpo_json(12_000_000) or {})
    if r is None:
        return jsonify({"error": "Resultado inválido"}), 400
    return jsonify({"ok": True, "inserted": _gravar(r)})


@simulador_comercial_bp.route("/simulador/api/supervisor/results")
@exige_pagina(PAGE_SUPERVISOR)
def simulador_supervisor_resultados():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            _garantir_tabela(cur)
            cur.execute("SELECT dados FROM simulador_tentativas ORDER BY recebido_em DESC")
            linhas = [row[0] for row in cur.fetchall()]
        conn.commit()
    finally:
        conn.close()
    resp = jsonify(linhas)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@simulador_comercial_bp.route("/simulador/api/supervisor/import", methods=["POST"])
@exige_pagina(PAGE_SUPERVISOR)
def simulador_supervisor_importar():
    r = _validar(_corpo_json(12_000_000) or {})
    if r is None:
        return jsonify({"error": "Resultado inválido"}), 400
    return jsonify({"ok": True, "inserted": _gravar(r)})


# ── IA da Avaliação 03 ─────────────────────────────────────────────────

@simulador_comercial_bp.route("/simulador/api/ai/<path:rota>", methods=["GET", "POST"])
@exige_pagina(PAGE)
def simulador_ia(rota: str):
    caminho = "/api/ai/" + rota
    ai = _servico_ia()
    if ai is None:
        st = 200 if caminho == "/api/ai/status" else 503
        return jsonify({"available": False, "provider": "off", "ok": False,
                        "error": "IA indisponível neste servidor.", "code": "ia_desativada"}), st
    corpo = b""
    if request.method == "POST":
        tamanho = request.content_length or 0
        if not 0 < tamanho <= 600_000:
            return jsonify({"ok": False, "error": "Tamanho inválido", "code": "tamanho"}), 413
        corpo = request.get_data()
    status, dados = ai.handle(request.method, caminho, corpo, _ip())
    resp = jsonify(dados)
    resp.headers["Cache-Control"] = "no-store"
    return resp, status
