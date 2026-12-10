"""
Aceite do painel Campanhas: uma consulta de conferência por item, com o resultado do dia.

1. Leads Google do dia x formulários da conta do Google Ads (até 10%).
2. Leads Meta do dia x conversas iniciadas no Meta (até 15%).
3. 95% ou mais das matrículas do painel estão em `matriculas_google`.
4. Toda conversa com `ref` tem o clique em `whatsapp_clique`.

`ok` fica `None` (sem veredito) quando a fonte de referência não está disponível; o `motivo` diz qual.
"""

from __future__ import annotations

import logging
from datetime import date

from services.leads_midia_painel import TZ_SQL

logger = logging.getLogger(__name__)

LIMITE_GOOGLE = 10
LIMITE_META = 15
MINIMO_MATRICULAS = 95.0
_DIA = f"(criado_em AT TIME ZONE '{TZ_SQL}')::date = %s"


def diferenca_pct(a, b) -> float | None:
    """Diferença de `a` em relação à referência `b`, em %. None sem referência."""
    if not b:
        return None
    return round(abs(a - b) / b * 100, 1)


def dentro_do_limite(a, b, limite_pct: float) -> bool | None:
    d = diferenca_pct(a, b)
    return None if d is None else d <= limite_pct


def _item(id_, titulo, painel, ref, limite, sql, fonte, motivo_sem_ref=None) -> dict:
    ok = dentro_do_limite(painel, ref, limite) if ref is not None else None
    return {
        "id": id_, "titulo": titulo, "valor_painel": painel, "valor_referencia": ref,
        "diferenca_pct": diferenca_pct(painel, ref) if ref is not None else None,
        "limite_pct": limite, "ok": ok, "sql": " ".join(sql.split()), "fonte": fonte,
        "motivo": None if ok is not None else (motivo_sem_ref or "referência indisponível"),
    }


def item_matriculas(total: int, presentes: int, sql: str = "") -> dict:
    pct = round(presentes / total * 100, 1) if total else None
    return {
        "id": "matriculas_em_matriculas_google", "titulo": "Matrículas do painel presentes em matriculas_google",
        "valor_painel": total, "valor_referencia": presentes, "diferenca_pct": pct,
        "limite_pct": MINIMO_MATRICULAS, "ok": None if pct is None else pct >= MINIMO_MATRICULAS,
        "sql": " ".join(sql.split()), "fonte": "google_ads.matriculas_google",
        "motivo": None if pct is not None else "sem matrículas no dia",
    }


def _um(cur, sql: str, params) -> tuple:
    cur.execute(sql, params)
    return cur.fetchone() or (0,)


def calcular(cur, dia: date, ref_google: int | None, ref_meta: int | None) -> dict:
    sql_g = f"SELECT count(*) FROM leads_midia WHERE NOT cancelado AND origem_lead = 'google' AND {_DIA}"
    g = int(_um(cur, sql_g, (dia,))[0])
    sql_m = f"SELECT count(*) FROM leads_midia WHERE NOT cancelado AND origem_lead = 'meta' AND {_DIA}"
    m = int(_um(cur, sql_m, (dia,))[0])

    sql_mat = """
        SELECT count(DISTINCT l.rgm),
               count(DISTINCT l.rgm) FILTER (WHERE EXISTS (SELECT 1 FROM matriculas_google g WHERE g.matricula_id = l.rgm))
        FROM leads_midia l WHERE NOT l.cancelado AND l.rgm IS NOT NULL AND l.matricula_em = %s"""
    cur.execute(sql_mat, (dia,))
    r = cur.fetchone() or (0, 0)
    tot, pres = int(r[0] or 0), int(r[1] or 0)

    cur.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'whatsapp_clique'"
    )
    colunas = {c[0] for c in cur.fetchall()}
    sql_ref = f"""
        SELECT count(*), count(*) FILTER (WHERE EXISTS (SELECT 1 FROM whatsapp_clique c WHERE c.ref = l.ref))
        FROM leads_midia l WHERE NOT l.cancelado AND l.ref IS NOT NULL AND l.ref <> ''
          AND (l.criado_em AT TIME ZONE '{TZ_SQL}')::date = %s"""
    item_ref = {
        "id": "ref_com_clique", "titulo": "Toda conversa com ref tem clique em whatsapp_clique",
        "valor_painel": None, "valor_referencia": None, "diferenca_pct": None, "limite_pct": 100,
        "ok": None, "sql": " ".join(sql_ref.split()), "fonte": "google_ads.whatsapp_clique",
        "motivo": "whatsapp_clique não tem coluna ref (colunas a confirmar)",
    }
    if "ref" in colunas:
        cur.execute(sql_ref, (dia,))
        rr = cur.fetchone() or (0, 0)
        com_ref, com_clique = int(rr[0] or 0), int(rr[1] or 0)
        item_ref.update(valor_painel=com_ref, valor_referencia=com_clique,
                        ok=(com_ref == com_clique) if com_ref else None,
                        motivo=None if com_ref else "sem conversa com ref no dia")

    return {
        "dia": dia.isoformat(),
        "itens": [
            _item("google_vs_formularios", "Leads Google do dia x formulários do Google Ads", g, ref_google, LIMITE_GOOGLE,
                  sql_g, "supabase.campanhas_google (a confirmar)", "formulários da conta do Google Ads não consultados"),
            _item("meta_vs_conversas", "Leads Meta do dia x conversas iniciadas no Meta", m, ref_meta, LIMITE_META,
                  sql_m, "a confirmar", "fonte das conversas iniciadas no Meta ainda não confirmada"),
            item_matriculas(tot, pres, sql_mat),
            item_ref,
        ],
    }


def _ref_google(dia: date) -> int | None:
    """Leads únicos do dia na tabela campanhas_google (fonte a confirmar). None se a consulta falhar."""
    try:
        from services import google_ads_insights as gi

        brutos = gi.fetch_google_leads(dia.isoformat(), dia.isoformat())
        leads, _ = gi._leads_unicos(brutos)
        return len(leads)
    except Exception:
        logger.exception("aceite: referência Google indisponível")
        return None


def aceite(dia: date) -> dict:
    from db import get_google_ads_conn

    conn = get_google_ads_conn()
    try:
        with conn.cursor() as cur:
            return calcular(cur, dia, _ref_google(dia), None)
    finally:
        conn.close()
