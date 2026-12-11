"""
Investimento da Meta: gasto e entrega por dia e por anúncio, copiados da Marketing API (Graph) para a
tabela `meta_ads_insights` (banco google_ads). A aba Campanhas cruza com `leads_midia.meta_ad_id`.

Token só por variável de ambiente (`META_ADS_TOKEN`, permissão ads_read), enviado no cabeçalho
Authorization; nunca no Git nem em log. Conta em `META_AD_ACCOUNT_ID` (uma ou mais, separadas por vírgula).

O job roda de hora em hora e busca do último dia já gravado até hoje (o dia de hoje vai mudando; o
último dia gravado é refeito para fechar). Sem nada gravado, carrega desde 01/10/2026. As telas leem só a tabela.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta, timezone

import requests
from psycopg2.extras import execute_values

from db import get_google_ads_conn

logger = logging.getLogger(__name__)

BRT = timezone(timedelta(hours=-3))
INICIO = date(2026, 10, 1)  # o mesmo início de leads_midia
CONTA_PADRAO = "act_346197375123077"  # Cruzeiro EAD - Polos (id de conta não é segredo)
BLOCO_DIAS = 31  # uma chamada por mês de dados na carga inicial
MAX_PAGINAS = 50

# Ações da Meta guardadas (o resto fica de fora).
ACAO_CONVERSA = "onsite_conversion.messaging_conversation_started_7d"
ACAO_LEAD = "lead"
ACAO_CLIQUE_LINK = "link_click"

CAMPOS = ("date_start,ad_id,ad_name,adset_id,adset_name,campaign_id,campaign_name,"
          "spend,impressions,reach,clicks,actions")

DDL = """
CREATE TABLE IF NOT EXISTS meta_ads_insights (
    dia DATE NOT NULL,
    ad_id TEXT NOT NULL,
    conta TEXT NOT NULL,
    ad_nome TEXT,
    conjunto_id TEXT,
    conjunto_nome TEXT,
    campanha_id TEXT,
    campanha_nome TEXT,
    gasto NUMERIC(14, 2) NOT NULL DEFAULT 0,
    impressoes BIGINT NOT NULL DEFAULT 0,
    alcance BIGINT NOT NULL DEFAULT 0,
    cliques BIGINT NOT NULL DEFAULT 0,
    cliques_link BIGINT NOT NULL DEFAULT 0,
    conversas INTEGER NOT NULL DEFAULT 0,
    leads_meta INTEGER NOT NULL DEFAULT 0,
    sincronizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dia, ad_id)
);
CREATE INDEX IF NOT EXISTS idx_meta_ads_insights_dia ON meta_ads_insights (dia);
"""


def token() -> str:
    return (os.getenv("META_ADS_TOKEN") or "").strip()


def contas() -> list[str]:
    bruto = os.getenv("META_AD_ACCOUNT_ID") or CONTA_PADRAO
    out = []
    for c in bruto.split(","):
        c = c.strip()
        if c:
            out.append(c if c.startswith("act_") else f"act_{c}")
    return out


def _base() -> str:
    return f"https://graph.facebook.com/{os.getenv('META_GRAPH_VERSION', 'v27.0').strip()}"


def _get(url: str, params: dict | None = None) -> dict:
    r = requests.get(url, params=params, headers={"Authorization": f"Bearer {token()}"}, timeout=90)
    if r.status_code >= 400:
        try:
            err = r.json().get("error", {})
        except ValueError:
            err = {}
        # só código e mensagem da Meta: a URL de paginação traz o token de volta e não vai para o log
        raise RuntimeError(f"Meta API {r.status_code}: {err.get('code')} {err.get('message', '')[:200]}")
    return r.json()


def _int(v) -> int:
    try:
        return int(float(v or 0))
    except (TypeError, ValueError):
        return 0


def montar(linha: dict, conta: str) -> dict | None:
    """Uma linha da API (dia × anúncio) → linha da tabela. Sem ad_id ou dia, descarta."""
    if not linha.get("ad_id") or not linha.get("date_start"):
        return None
    acoes = {a.get("action_type"): _int(a.get("value")) for a in linha.get("actions") or []}
    return {
        "dia": linha["date_start"], "ad_id": str(linha["ad_id"]), "conta": conta,
        "ad_nome": linha.get("ad_name"), "conjunto_id": linha.get("adset_id"), "conjunto_nome": linha.get("adset_name"),
        "campanha_id": linha.get("campaign_id"), "campanha_nome": linha.get("campaign_name"),
        "gasto": round(float(linha.get("spend") or 0), 2),
        "impressoes": _int(linha.get("impressions")), "alcance": _int(linha.get("reach")),
        "cliques": _int(linha.get("clicks")), "cliques_link": acoes.get(ACAO_CLIQUE_LINK, 0),
        "conversas": acoes.get(ACAO_CONVERSA, 0), "leads_meta": acoes.get(ACAO_LEAD, 0),
    }


_COLS = ("dia", "ad_id", "conta", "ad_nome", "conjunto_id", "conjunto_nome", "campanha_id", "campanha_nome",
         "gasto", "impressoes", "alcance", "cliques", "cliques_link", "conversas", "leads_meta")


def gravar(cur, linhas: list[dict]) -> int:
    if not linhas:
        return 0
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in _COLS if c not in ("dia", "ad_id"))
    execute_values(
        cur,
        f"INSERT INTO meta_ads_insights ({', '.join(_COLS)}) VALUES %s "
        f"ON CONFLICT (dia, ad_id) DO UPDATE SET {sets}, sincronizado_em = NOW()",
        [tuple(l[c] for c in _COLS) for l in linhas],
    )
    return len(linhas)


def buscar(conta: str, ini: date, fim: date) -> list[dict]:
    """Insights por dia e anúncio de ini a fim (inclusive), seguindo a paginação."""
    params = {
        "level": "ad", "time_increment": 1, "limit": 500, "fields": CAMPOS,
        "time_range": f'{{"since":"{ini.isoformat()}","until":"{fim.isoformat()}"}}',
    }
    dados = _get(f"{_base()}/{conta}/insights", params)
    out = list(dados.get("data") or [])
    for _ in range(MAX_PAGINAS):
        prox = (dados.get("paging") or {}).get("next")
        if not prox:
            break
        dados = _get(prox)
        out.extend(dados.get("data") or [])
    return out


def blocos(ini: date, fim: date, tamanho: int = BLOCO_DIAS) -> list[tuple[date, date]]:
    out, a = [], ini
    while a <= fim:
        b = min(a + timedelta(days=tamanho - 1), fim)
        out.append((a, b))
        a = b + timedelta(days=1)
    return out


def sincronizar(hoje: date | None = None, busca=buscar) -> dict:
    """Busca do último dia gravado (por conta) até hoje. Sem token, não faz nada."""
    if not token():
        return {"ok": False, "motivo": "META_ADS_TOKEN não configurado"}
    hoje = hoje or datetime.now(BRT).date()
    conn = get_google_ads_conn()
    total = 0
    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
        conn.commit()
        for conta in contas():
            with conn.cursor() as cur:
                cur.execute("SELECT max(dia) FROM meta_ads_insights WHERE conta = %s", (conta,))
                r = cur.fetchone()
            ini = max(r[0], INICIO) if r and r[0] else INICIO
            for a, b in blocos(ini, hoje):
                linhas = [l for l in (montar(x, conta) for x in busca(conta, a, b)) if l]
                with conn.cursor() as cur:
                    total += gravar(cur, linhas)
                conn.commit()
        return {"ok": True, "gravadas": total}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def register_meta_ads_job(sched) -> None:
    """De hora em hora. META_ADS_JOB=0 desliga; sem META_ADS_TOKEN o job nem agenda."""
    if os.getenv("META_ADS_JOB", "1").strip() == "0":
        logger.info("meta_ads desligado por META_ADS_JOB=0")
        return
    if not token():
        logger.info("meta_ads sem META_ADS_TOKEN: não agendado")
        return
    try:
        from apscheduler.triggers.interval import IntervalTrigger

        def _run():
            try:
                logger.info("meta_ads %s", sincronizar())
            except Exception as e:  # sem traceback: a exceção do requests pode trazer a URL com o token
                logger.error("meta_ads falhou: %s", str(e).split("access_token")[0][:300])

        sched.add_job(
            _run,
            IntervalTrigger(hours=1),
            id="meta_ads",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=datetime.now(timezone.utc) + timedelta(seconds=150),
        )
        logger.info("meta_ads de hora em hora")
    except Exception:
        logger.exception("meta_ads não agendou")
