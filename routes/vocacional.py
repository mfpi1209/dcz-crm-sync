"""Vocacional: leitura do quiz pelo servidor (03/12/2026).

Antes a tela lia o Supabase do quiz direto do navegador, com a chave pública. Quem tivesse
essa chave lia os leads (nome e telefone). Agora o navegador só fala com o Flask:

GET /api/vocacional/pagina?tabela=sessoes|eventos|leads|campanhas&desde=<ISO>&offset=<N>

- devolve UMA página de 1000 linhas (a tela pede a seguinte enquanto vier cheia);
  cada pedido é curto (~0,5 s; campanhas ~0,7 s), para não prender as 4 threads do gunicorn;
  a tela lê o quiz numa fila e as campanhas noutra: no máximo 2 pedidos por vez;
- **limite de 2 vagas** (somando todos os usuários): com as 2 ocupadas, responde na hora 429
  (`Retry-After: 1`) e a tela espera e tenta de novo. Sobram sempre 2 das 4 threads para o login
  e o resto do painel. O semáforo é do processo (produção tem 1 worker);
- o servidor monta o endereço: a tela não escolhe tabela, colunas nem filtro livre;
- quiz: `SUPABASE_VOCACIONAL_URL` / `SUPABASE_VOCACIONAL_KEY` (chave secreta, só no .env);
- campanhas: `campanhas_meta` no projeto de campanhas, com a chave que o servidor já usa
  (`routes.dashboard.SUPABASE_GOOGLE_*`).

Depois do deploy, a leitura pública das tabelas do quiz pode ser fechada no RLS.
"""
from __future__ import annotations

import logging
import os
import threading
from datetime import datetime

import requests
from flask import Blueprint, jsonify, request

from permissoes import exige_pagina

logger = logging.getLogger(__name__)
vocacional_bp = Blueprint("vocacional_bp", __name__)

TAMANHO_PAGINA = 1000
OFFSET_MAX = 5_000_000
_TIMEOUT = (10, 60)
VAGAS = 2
_vagas = threading.BoundedSemaphore(VAGAS)

# tabela pedida pela tela -> (projeto, tabela no Supabase, colunas, coluna de data do filtro, ordem)
# Campanhas: só as 3 colunas que as telas usam (o cruzamento pelo telefone); a página cai de ~290 KB para ~105 KB.
TABELAS = {
    "sessoes": ("quiz", "vocacional_sessions", "*", "created_at", "created_at.asc"),
    "eventos": ("quiz", "vocacional_events", "*", "created_at", "created_at.asc"),
    "leads": ("quiz", "vocacional_leads", "*", "created_at", "created_at.asc"),
    "campanhas": ("campanhas", "campanhas_meta", "telefone,data_criacao,novo_ganho_perdido", None, "data_criacao.asc"),
}


def _projeto(nome: str) -> tuple[str, str]:
    if nome == "quiz":
        base = (os.getenv("SUPABASE_VOCACIONAL_URL") or "").strip().rstrip("/")
        chave = (os.getenv("SUPABASE_VOCACIONAL_KEY") or "").strip()
        if not base or not chave:
            raise RuntimeError("SUPABASE_VOCACIONAL_URL/SUPABASE_VOCACIONAL_KEY não configurados no .env")
        return base, chave
    from routes.dashboard import SUPABASE_GOOGLE_KEY, SUPABASE_GOOGLE_URL

    return SUPABASE_GOOGLE_URL, SUPABASE_GOOGLE_KEY


def _desde(valor: str) -> str | None:
    """ISO 8601 válido (aceita `Z`) devolvido normalizado; vazio = sem filtro. Inválido: ValueError."""
    valor = (valor or "").strip()
    if not valor:
        return None
    dt = datetime.fromisoformat(valor.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("data sem fuso")
    return dt.isoformat()


def montar_pedido(tabela: str, desde: str | None, offset: int) -> tuple[str, str, dict]:
    """(projeto, url, params) da página pedida."""
    projeto, nome, colunas, coluna, ordem = TABELAS[tabela]
    params = {"select": colunas, "limit": str(TAMANHO_PAGINA), "offset": str(offset), "order": ordem}
    if desde and coluna:
        params[coluna] = f"gte.{desde}"
    return projeto, nome, params


@vocacional_bp.route("/api/vocacional/pagina")
@exige_pagina("vocacional")
def api_vocacional_pagina():
    tabela = (request.args.get("tabela") or "").strip()
    if tabela not in TABELAS:
        return jsonify({"error": "tabela inválida"}), 400
    try:
        offset = int(request.args.get("offset") or 0)
    except ValueError:
        return jsonify({"error": "offset inválido"}), 400
    if offset < 0 or offset > OFFSET_MAX:
        return jsonify({"error": "offset inválido"}), 400
    try:
        desde = _desde(request.args.get("desde") or "")
    except ValueError:
        return jsonify({"error": "data inválida"}), 400

    projeto, nome, params = montar_pedido(tabela, desde, offset)
    try:
        base, chave = _projeto(projeto)
    except RuntimeError as e:
        logger.warning("vocacional: %s", e)
        return jsonify({"error": str(e)}), 500
    if not _vagas.acquire(blocking=False):
        return jsonify({"error": "Vocacional ocupado, tentando de novo"}), 429, {"Retry-After": "1"}
    try:
        return _ler_pagina(base, chave, nome, params)
    finally:
        _vagas.release()


def _ler_pagina(base: str, chave: str, nome: str, params: dict):
    try:
        r = requests.get(
            f"{base}/rest/v1/{nome}",
            params=params,
            headers={"apikey": chave, "Authorization": f"Bearer {chave}", "Accept": "application/json"},
            timeout=_TIMEOUT,
        )
    except requests.RequestException as e:
        logger.warning("vocacional: falha ao ler %s: %s", nome, e)
        return jsonify({"error": f"Erro ao buscar {nome}: sem resposta do Supabase"}), 502
    if r.status_code >= 400:
        logger.warning("vocacional: %s respondeu %s: %s", nome, r.status_code, r.text[:300])
        return jsonify({"error": f"Erro ao buscar {nome}: {r.status_code}"}), 502
    try:
        linhas = r.json()
    except ValueError:
        return jsonify({"error": f"Erro ao buscar {nome}: resposta inesperada"}), 502
    if not isinstance(linhas, list):
        return jsonify({"error": f"Erro ao buscar {nome}: resposta inesperada"}), 502
    return jsonify(linhas)
