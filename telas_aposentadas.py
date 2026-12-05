"""Telas aposentadas (02/12/2026): saem dos menus, mas o código e as rotas continuam.

Estado no banco (`telas_aposentadas`), para recuperar uma tela sem deploy. O menu é
montado a cada página e a cada `/api/me`, então a leitura fica num cache em memória
(TTL de 60 s), invalidado na hora quando o admin muda pela página `telas_aposentadas`.

Se o banco falhar, o menu continua: vale o padrão (as três da Fase C) por pouco tempo,
com aviso no log. "Aposentar" só tira do menu: o endereço da tela segue abrindo para
quem tem permissão.
"""
from __future__ import annotations

import logging
import threading
import time

from db import get_conn

logger = logging.getLogger(__name__)

# Padrão semeado no boot (ON CONFLICT DO NOTHING: tela restaurada não volta a ser aposentada)
# e usado quando o banco não responde.
# 03/12: Kommo Dispatcher (o Kommo foi desligado; o comercial grava no Bwipo).
# 04/12: IA Comercial (`mensagens_ia` sem dados desde 30/07; leitura pública fechada no Supabase).
# 04/12: Atualizar Preço (IA da Pós e Educação Corporativa foram para Preços dos cursos; quem
#        tinha a página já tem `precos_bwipo`, ver db._ensure_precos_bwipo_page).
PADRAO_APOSENTADAS: tuple[str, ...] = ("auditoria_comercial", "macro_email", "comercial_rgm", "kommo_dispatcher", "ia_comercial", "atualizar_preco")

TITULOS: dict[str, str] = {
    "auditoria_comercial": "Feedback Comercial",
    "macro_email": "Macro Email",
    "comercial_rgm": "Dashboard Comercial",
    "kommo_dispatcher": "Kommo Dispatcher",
    "ia_comercial": "IA Comercial",
    "atualizar_preco": "Atualizar Preço",
}

# A própria página de recuperação nunca pode sair do menu.
NUNCA_APOSENTAR = frozenset({"telas_aposentadas"})

TTL_SEGUNDOS = 60
TTL_FALHA_SEGUNDOS = 15

_lock = threading.Lock()
_cache: dict = {"valor": None, "expira": 0.0}


def _ensure_telas_aposentadas_table() -> None:
    """Cria a tabela e semeia as três aposentadas (idempotente)."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS telas_aposentadas (
                    pagina       TEXT PRIMARY KEY,
                    aposentada   BOOLEAN NOT NULL DEFAULT TRUE,
                    alterado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    alterado_por TEXT NOT NULL DEFAULT ''
                )
                """
            )
            for pagina in PADRAO_APOSENTADAS:
                cur.execute(
                    "INSERT INTO telas_aposentadas (pagina) VALUES (%s) ON CONFLICT (pagina) DO NOTHING",
                    (pagina,),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    invalidar()


def invalidar() -> None:
    with _lock:
        _cache["valor"] = None
        _cache["expira"] = 0.0


def paginas_aposentadas() -> frozenset[str]:
    """Páginas fora do menu, em cache (60 s). Banco fora do ar: usa o padrão e registra no log."""
    agora = time.monotonic()
    with _lock:
        if _cache["valor"] is not None and agora < _cache["expira"]:
            return _cache["valor"]
    try:
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pagina FROM telas_aposentadas WHERE aposentada")
                valor = frozenset(r[0] for r in cur.fetchall())
        finally:
            conn.close()
        ttl = TTL_SEGUNDOS
    except Exception as e:
        logger.warning("telas_aposentadas: banco indisponível, usando o padrão (%s)", e)
        valor = frozenset(PADRAO_APOSENTADAS)
        ttl = TTL_FALHA_SEGUNDOS
    with _lock:
        _cache["valor"] = valor
        _cache["expira"] = time.monotonic() + ttl
    return valor


def listar() -> list[dict]:
    """Todas as linhas da tabela, para a página de admin (sem cache)."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pagina, aposentada, alterado_em, alterado_por FROM telas_aposentadas ORDER BY pagina"
            )
            linhas = cur.fetchall()
    finally:
        conn.close()
    return [
        {
            "pagina": p,
            "titulo": TITULOS.get(p, p),
            "aposentada": bool(a),
            "alterado_em": em.isoformat() if hasattr(em, "isoformat") else em,
            "alterado_por": por or "",
        }
        for p, a, em, por in linhas
    ]


def definir(pagina: str, aposentada: bool, usuario: str) -> None:
    """Grava o estado da tela e invalida o cache na hora."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO telas_aposentadas (pagina, aposentada, alterado_em, alterado_por)
                VALUES (%s, %s, NOW(), %s)
                ON CONFLICT (pagina) DO UPDATE
                   SET aposentada = EXCLUDED.aposentada,
                       alterado_em = NOW(),
                       alterado_por = EXCLUDED.alterado_por
                """,
                (pagina, bool(aposentada), usuario or ""),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    invalidar()
