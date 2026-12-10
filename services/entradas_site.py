"""
Rastreio: cada formulário enviado nos sites, copiado do Supabase `campanhas_google` para a tabela
`entradas_site` (banco google_ads).

O n8n do formulário (criacao_lead_preco_v3_csv) grava uma linha no `campanhas_google` a cada envio:
lead novo e recadastro (recadastro = true), com utm_*, gclid, telefone e, desde 08/12/2026, a origem do
formulário (form-cruzeiro, form-eduit...). Uma linha = uma entrada no site. O telefone liga a entrada ao
lead do CRM (`leads_midia.telefone_norm`): o `id_lead` só passou a vir preenchido em dez/2026.

Um job a cada 5 min copia só as linhas novas (id maior que o último copiado). A tela lê só esta tabela.
"""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timedelta, timezone

from psycopg2.extras import execute_values

from db import get_google_ads_conn
from services import bwipo_campanhas as bc
from services.bwipo_comercial import phone_norm

logger = logging.getLogger(__name__)

CORTE = "2026-10-01T03:00:00Z"  # 01/10/2026 00:00 BRT, o mesmo início de leads_midia
PAGINA = 1000
MAX_PAGINAS_POR_RODADA = 60  # a carga inicial (~47 mil linhas) termina em uma rodada

SEM_SITE = "(não informado)"

DDL = """
CREATE TABLE IF NOT EXISTS entradas_site (
    id BIGINT PRIMARY KEY,
    criado_em TIMESTAMPTZ NOT NULL,
    telefone_norm TEXT,
    canal TEXT NOT NULL,
    site TEXT NOT NULL,
    origem TEXT,
    utm_source TEXT,
    utm_medium TEXT,
    utm_campaign TEXT,
    utm_content TEXT,
    utm_term TEXT,
    gclid TEXT,
    oppref TEXT,
    recadastro BOOLEAN NOT NULL DEFAULT FALSE,
    id_lead TEXT,
    utm_duplicada BOOLEAN NOT NULL DEFAULT FALSE,
    sincronizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_entradas_site_criado ON entradas_site (criado_em);
CREATE INDEX IF NOT EXISTS idx_entradas_site_tel ON entradas_site (telefone_norm);
"""

# origem do formulário -> site
_SITES_ORIGEM = (
    ("form-cruzeiro", "Cruzeiro EAD"),
    ("form-eadeduit", "ead.eduit"),
    ("form-ead-eduit", "ead.eduit"),
    ("form-eduit", "Eduit"),
    ("form-soead", "soead"),
)
# utm_source -> site (as contas do Google Ads marcam o site no utm_source)
_SITES_UTM = (
    ("cruzeiroead", "Cruzeiro EAD"),
    ("eadeduit", "ead.eduit"),
    ("soead", "soead"),
    ("eduit", "Eduit"),
)


def sem_repeticao(valor) -> str | None:
    """'google_cruzeiroead,google_cruzeiroead' -> 'google_cruzeiroead' (o site manda o parâmetro 2 vezes)."""
    if valor is None:
        return None
    partes: list[str] = []
    for p in str(valor).split(","):
        p = p.strip()
        if p and p not in partes:
            partes.append(p)
    return ",".join(partes) or None


def repetida(valor) -> bool:
    partes = [p.strip() for p in str(valor or "").split(",") if p.strip()]
    return len(partes) > 1 and len(set(partes)) < len(partes)


def classificar_canal(utm_source, utm_campaign, gclid, outro_rastro: bool = False) -> str:
    """google | meta | outras | organico. Orgânico só sem NENHUM rastro: qualquer utm (medium, content e
    term inclusive) ou gclid conta como pago (regra do comercial, 10/12/2026)."""
    if "meta" in (utm_source or "").lower() and not gclid:
        return "meta"  # ads-meta-ig
    o = bc.origem({"coletado": True, "erro": None, "utm_source": utm_source,
                   "utm_campaign": utm_campaign, "gclid": gclid})
    canal = {"google": "google", "meta": "meta", "outra": "outras"}.get(o, "organico")
    return "outras" if canal == "organico" and outro_rastro else canal


def classificar_site(origem, utm_source) -> str:
    o = (origem or "").strip().lower()
    if o:
        for chave, site in _SITES_ORIGEM:
            if o == chave:
                return site
        if o.startswith("lp pos") or o.startswith("lp pós"):
            return "LP Pós"
        return origem.strip()
    s = (utm_source or "").strip().lower()
    for chave, site in _SITES_UTM:
        if chave in s:
            return site
    return SEM_SITE


def _tel(raw) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, float):
        raw = int(raw)
    t = re.sub(r"\.0+$", "", str(raw).strip())
    p = phone_norm(t)
    return p if p and len(p) >= 10 else None


def _vazio(v) -> str | None:
    v = (str(v).strip() if v is not None else "")
    return v or None


def montar(linha: dict) -> dict:
    """Linha do campanhas_google -> linha de entradas_site."""
    src = sem_repeticao(_vazio(linha.get("utm_source")))
    camp = sem_repeticao(_vazio(linha.get("utm_campaign")))
    gclid = sem_repeticao(_vazio(linha.get("gclid")))
    outro = any(_vazio(linha.get(c)) for c in ("utm_medium", "utm_content", "utm_term"))
    return {
        "id": int(linha["id"]),
        "criado_em": linha.get("data_criacao"),
        "telefone_norm": _tel(linha.get("telefone")),
        "canal": classificar_canal(src, camp, gclid, outro),
        "site": classificar_site(_vazio(linha.get("origem")), src),
        "origem": _vazio(linha.get("origem")),
        "utm_source": src,
        "utm_medium": sem_repeticao(_vazio(linha.get("utm_medium"))),
        "utm_campaign": camp,
        "utm_content": sem_repeticao(_vazio(linha.get("utm_content"))),
        "utm_term": sem_repeticao(_vazio(linha.get("utm_term"))),
        "gclid": gclid,
        "oppref": _vazio(linha.get("oppref")),
        "recadastro": bool(linha.get("recadastro")),
        "id_lead": _vazio(linha.get("id_lead")),
        "utm_duplicada": any(repetida(linha.get(c)) for c in ("utm_source", "utm_campaign", "utm_medium")),
    }


_COLS = ("id", "criado_em", "telefone_norm", "canal", "site", "origem", "utm_source", "utm_medium",
         "utm_campaign", "utm_content", "utm_term", "gclid", "oppref", "recadastro", "id_lead", "utm_duplicada")
_SELECT = "id,data_criacao,telefone,origem,utm_source,utm_medium,utm_campaign,utm_content,utm_term,gclid,oppref,recadastro,id_lead"


def gravar(cur, linhas: list[dict]) -> int:
    if not linhas:
        return 0
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in _COLS if c != "id")
    execute_values(
        cur,
        f"INSERT INTO entradas_site ({', '.join(_COLS)}) VALUES %s "
        f"ON CONFLICT (id) DO UPDATE SET {sets}, sincronizado_em = NOW()",
        [tuple(l[c] for c in _COLS) for l in linhas],
    )
    return len(linhas)


def _buscar_pagina(depois_de: int | None) -> list[dict]:
    from services.google_ads_insights import SUPABASE_GOOGLE_URL, _get

    filtro = f"id=gt.{depois_de}" if depois_de is not None else f"data_criacao=gte.{CORTE}"
    url = (f"{SUPABASE_GOOGLE_URL}/rest/v1/campanhas_google?select={_SELECT}"
           f"&{filtro}&order=id.asc&limit={PAGINA}")
    return _get(url).json()


def sincronizar(buscar=_buscar_pagina) -> dict:
    """Copia as linhas novas do campanhas_google. Retorna quantas copiou."""
    conn = get_google_ads_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute("SELECT max(id) FROM entradas_site")
            ultimo = cur.fetchone()[0]
        conn.commit()
        total = 0
        for _ in range(MAX_PAGINAS_POR_RODADA):
            pagina = buscar(ultimo)
            linhas = [montar(l) for l in pagina if l.get("id") is not None and l.get("data_criacao")]
            with conn.cursor() as cur:
                total += gravar(cur, linhas)
            conn.commit()
            if pagina:
                ultimo = max(int(l["id"]) for l in pagina if l.get("id") is not None)
            if len(pagina) < PAGINA:
                break
        return {"copiadas": total, "ultimo_id": ultimo}
    finally:
        conn.close()


def register_entradas_site_job(sched) -> None:
    """A cada 5 min. ENTRADAS_SITE_JOB=0 desliga (ex.: rodando local)."""
    if os.getenv("ENTRADAS_SITE_JOB", "1").strip() == "0":
        logger.info("entradas_site desligado por ENTRADAS_SITE_JOB=0")
        return
    try:
        from apscheduler.triggers.interval import IntervalTrigger

        def _run():
            try:
                logger.info("entradas_site %s", sincronizar())
            except Exception:
                logger.exception("entradas_site")

        sched.add_job(
            _run,
            IntervalTrigger(minutes=5),
            id="entradas_site",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=datetime.now(timezone.utc) + timedelta(seconds=120),
        )
        logger.info("entradas_site a cada 5 min")
    except Exception:
        logger.exception("entradas_site não agendou")
