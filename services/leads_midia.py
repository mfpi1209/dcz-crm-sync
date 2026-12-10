"""
Campanhas (Google + Meta): tabela `leads_midia` no banco `google_ads`.

Uma linha por negócio do Bwipo (Pipeline Principal, desde 01/10/2026), chave = número do negócio.
Um job (ver `sincronizar`) copia os espelhos do `dcz_sync` para cá; as telas leem só esta tabela.

Regras: origem e chaves de mídia são gravadas na criação e nunca sobrescritas (o segundo toque vai em
colunas `*_2`); nada é apagado (`cancelado` + motivo). `primeiro_contato_em` e `atendimento_em` existem
mas ficam vazios: o Bwipo não entrega essas datas.
"""

from __future__ import annotations

from services import bwipo_campanhas as bc

# Origem e chaves de mídia do lead (gravadas na criação, nunca sobrescritas).
CHAVES_MIDIA: tuple[str, ...] = (
    "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term",
    "gclid", "ctwa_clid", "meta_ad_id",
    "ad_campanha_nome", "ad_conjunto_nome", "ad_nome",
    "referrer",  # página de onde o lead veio (bwipo_contact_ads.referrer); o n8n do formulário não envia
    "contact_source",  # origem do formulário (form-cruzeiro, form-eduit...): o n8n grava em contact.source
)

# Chaves que têm coluna de segundo toque (`<chave>_2`).
CHAVES_SEGUNDO_TOQUE: tuple[str, ...] = (
    "utm_source", "utm_medium", "utm_campaign", "gclid", "ctwa_clid", "meta_ad_id",
)

_COLS_MIDIA = ",\n    ".join(f"{c} TEXT" for c in CHAVES_MIDIA)
_COLS_2 = ",\n    ".join(f"{c}_2 TEXT" for c in CHAVES_SEGUNDO_TOQUE)

DDL = f"""
CREATE TABLE IF NOT EXISTS leads_midia (
    numero_negocio INTEGER PRIMARY KEY,
    deal_id TEXT,
    contact_id TEXT,
    telefone_norm TEXT,
    curso TEXT,
    polo TEXT,
    modalidade TEXT,
    status TEXT,
    funil TEXT,
    etapa TEXT,
    atendente_id TEXT,
    atendente_nome TEXT,
    origem_lead TEXT,
    origem_bruta TEXT,
    criado_em TIMESTAMPTZ,
    primeiro_contato_em TIMESTAMPTZ,
    atendimento_em TIMESTAMPTZ,
    ganho_em TIMESTAMPTZ,
    perdido_em TIMESTAMPTZ,
    motivo_perda TEXT,
    rgm TEXT,
    matricula_em DATE,
    matricula_situacao TEXT,
    gbraid TEXT,
    wbraid TEXT,
    fbc TEXT,
    ref TEXT,
    {_COLS_MIDIA},
    {_COLS_2},
    segundo_toque_em TIMESTAMPTZ,
    cancelado BOOLEAN NOT NULL DEFAULT FALSE,
    cancelado_motivo TEXT,
    cancelado_em TIMESTAMPTZ,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sincronizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_leads_midia_criado ON leads_midia (criado_em);
CREATE INDEX IF NOT EXISTS idx_leads_midia_origem ON leads_midia (origem_lead);
CREATE INDEX IF NOT EXISTS idx_leads_midia_utm_campaign ON leads_midia (utm_campaign);
CREATE INDEX IF NOT EXISTS idx_leads_midia_meta_ad ON leads_midia (meta_ad_id);
CREATE INDEX IF NOT EXISTS idx_leads_midia_rgm ON leads_midia (rgm);
ALTER TABLE leads_midia ADD COLUMN IF NOT EXISTS referrer TEXT;
ALTER TABLE leads_midia ADD COLUMN IF NOT EXISTS contact_source TEXT;
ALTER TABLE leads_midia ADD COLUMN IF NOT EXISTS origem_ultima TEXT;
ALTER TABLE leads_midia ADD COLUMN IF NOT EXISTS ultimo_toque_em TIMESTAMPTZ;
ALTER TABLE leads_midia ADD COLUMN IF NOT EXISTS canais_vistos TEXT;
CREATE INDEX IF NOT EXISTS idx_leads_midia_contact ON leads_midia (contact_id);
CREATE INDEX IF NOT EXISTS idx_leads_midia_tel ON leads_midia (telefone_norm);
"""


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


# Campos de rastro além dos que bc.origem já olha: qualquer um preenchido = pago. Referrer e o nome do
# formulário (contact_source) não são rastro: todo lead do site tem.
_OUTRO_RASTRO = ("utm_medium", "utm_content", "utm_term", "ad_headline", "ad_campaign_name", "ad_adset_name", "ad_name")


def classificar_origem(ads: dict, origem_negocio: str | None) -> str:
    """google | meta | siaa | organico | outras. Orgânico só sem NENHUM rastro; com qualquer rastro é pago,
    mesmo no negócio do SIAA (regra do comercial, 10/12/2026)."""
    base = {"coletado": True, "erro": None}
    base.update({c: ads.get(c) for c in bc._COLS})
    o = bc.origem(base)
    if o in ("meta", "google"):
        return o
    if o == "outra" or any((ads.get(c) or "").strip() for c in _OUTRO_RASTRO):
        return "outras"
    if "siaa" in (origem_negocio or "").lower():
        return "siaa"
    return "organico"


def merge_toque(existente: dict, novo: dict) -> dict:
    """Colunas a gravar: vazio recebe o novo; preenchido e diferente vai para `<chave>_2`.

    Nunca sobrescreve a origem. `segundo_toque_em: True` sinaliza que houve segundo toque.
    """
    out: dict = {}
    for chave in CHAVES_MIDIA:
        n = novo.get(chave)
        if not n:
            continue
        e = existente.get(chave)
        if not e:
            out[chave] = n
        elif e != n and chave in CHAVES_SEGUNDO_TOQUE:
            out[f"{chave}_2"] = n
    if any(k.endswith("_2") for k in out):
        out["segundo_toque_em"] = True
    return out


# ---------------------------------------------------------------------------
# Sincronização (job): espelhos do dcz_sync -> google_ads.leads_midia
# ---------------------------------------------------------------------------

import logging
import os
from datetime import datetime, timedelta, timezone

from psycopg2.extras import execute_values

from db import get_conn, get_google_ads_conn

logger = logging.getLogger(__name__)

CORTE = datetime(2026, 10, 1, 3, tzinfo=timezone.utc)  # 01/10/2026 00:00 BRT
MOTIVO_EXCLUIDO = "negocio_excluido_no_bwipo"

# coluna de leads_midia <- coluna do bwipo_contact_ads
_DE_ADS = {
    "meta_ad_id": "ad_source_id",
    "ad_campanha_nome": "ad_campaign_name",
    "ad_conjunto_nome": "ad_adset_name",
    "ad_nome": "ad_name",
}
_EXTRAS = ("gbraid", "wbraid", "fbc", "ref")

_SEL_ADS = ", ".join(f"a.{c} AS {c}" for c in bc._COLS)


def ler_fonte(cur):
    """Todos os negócios desde 01/10/2026, com origem de anúncio, matrícula do painel e `principal`.

    Lê todos os pipelines: a reativação (n8n) move o negócio do Principal para outra fila, e a linha já
    gravada precisa continuar recebendo matrícula e status. Linha nova só nasce do Principal (`sincronizar`).

    Sem filtro incremental: exclusão no Bwipo (is_deleted), matrícula do SIAA (bwipo_painel_base) e origem
    coletada depois (bwipo_contact_ads) não mudam `bwipo_deals.synced_at`. O conjunto é pequeno e só as
    linhas que mudaram são regravadas (ver `mudou`).
    """
    cur.execute(
        f"""
        SELECT d.number, d.id, d.contact_id, d.phone_norm, d.curso, d.polo, d.origem,
               upper(COALESCE(d.status, '')) AS status, d.pipeline_name, d.stage_name,
               d.owner_id, d.owner_name, d.lost_reason, d.rgm_norm, d.created_at, d.closed_at,
               d.is_deleted, b.data_matricula AS matricula_data, b.situacao AS matricula_situacao,
               (a.contact_id IS NOT NULL) AS coletado, ({bc._PRINCIPAL}) AS principal, {_SEL_ADS}
        FROM bwipo_deals d
        LEFT JOIN bwipo_contact_ads a ON a.contact_id = d.contact_id
        LEFT JOIN bwipo_painel_base b ON b.rgm = d.rgm_norm
        WHERE d.number IS NOT NULL AND d.created_at >= %s
        ORDER BY d.created_at
        """,
        (CORTE,),
    )
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def ler_existentes(cur, numeros):
    """Linhas já gravadas (todas as colunas que o job escreve), por número do negócio."""
    if not numeros:
        return {}
    cur.execute(f"SELECT {', '.join(_COLS_GRAVAR)} FROM leads_midia WHERE numero_negocio = ANY(%s)", (list(numeros),))
    return {r[0]: dict(zip(_COLS_GRAVAR, r)) for r in cur.fetchall()}


def enriquecer_google_ads(cur, rgms):
    """gbraid, wbraid, fbc, ref e nivel de matriculas_google (matricula_id = RGM)."""
    rgms = [r for r in set(rgms) if r]
    if not rgms:
        return {}
    cur.execute(
        """
        SELECT DISTINCT ON (matricula_id) matricula_id, gbraid, wbraid, fbc, ref, nivel
        FROM matriculas_google WHERE matricula_id = ANY(%s)
        ORDER BY matricula_id, created_at DESC
        """,
        (rgms,),
    )
    return {r[0]: {"gbraid": r[1], "wbraid": r[2], "fbc": r[3], "ref": r[4], "nivel": r[5]} for r in cur.fetchall()}


def _na_janela_do_rastro(criado_em, agora) -> bool:
    return bool(criado_em) and agora - criado_em <= timedelta(hours=bc.JANELA_RASTRO_HORAS)


def montar_linha(fonte, existente, extra):
    """Linha final de leads_midia para um negócio (já com a regra de nunca sobrescrever a origem)."""
    existente = existente or {}
    extra = extra or {}
    agora = datetime.now(timezone.utc)
    status = (fonte.get("status") or "").upper()
    novo = {k: fonte.get(k) for k in CHAVES_MIDIA}
    for col, ads in _DE_ADS.items():
        novo[col] = fonte.get(ads)
    mesclado = merge_toque(existente, novo)
    linha = {
        "numero_negocio": fonte["number"], "deal_id": fonte.get("id"), "contact_id": fonte.get("contact_id"),
        "telefone_norm": fonte.get("phone_norm"), "curso": fonte.get("curso"), "polo": fonte.get("polo"),
        "modalidade": extra.get("nivel") or existente.get("modalidade"),
        "status": status, "funil": fonte.get("pipeline_name"), "etapa": fonte.get("stage_name"),
        "atendente_id": fonte.get("owner_id"), "atendente_nome": fonte.get("owner_name"),
        "origem_bruta": fonte.get("origem"), "criado_em": fonte.get("created_at"),
        "ganho_em": fonte.get("closed_at") if status == "WON" else None,
        "perdido_em": fonte.get("closed_at") if status == "LOST" else None,
        "motivo_perda": fonte.get("lost_reason") if status == "LOST" else None,
        "rgm": fonte.get("rgm_norm"), "matricula_em": fonte.get("matricula_data"),
        "matricula_situacao": fonte.get("matricula_situacao"),
    }
    for k in _EXTRAS:
        linha[k] = existente.get(k) or extra.get(k)
    for k in CHAVES_MIDIA:
        linha[k] = existente.get(k) or mesclado.get(k)
    for k in CHAVES_SEGUNDO_TOQUE:
        linha[f"{k}_2"] = mesclado.get(f"{k}_2") or existente.get(f"{k}_2")
    linha["segundo_toque_em"] = (agora if mesclado.get("segundo_toque_em") else None) or existente.get("segundo_toque_em")

    # origem do lead: só é (re)calculada enquanto não houver origem definida (pendente = contato ainda não coletado)
    anterior = existente.get("origem_lead")
    calculada = classificar_origem({k: linha.get(k) for k in CHAVES_MIDIA} | {
        c: fonte.get(c) for c in bc._COLS}, fonte.get("origem")) if fonte.get("coletado") else "pendente"
    # "organico" quer dizer "sem rastro ainda": o n8n grava a campanha depois de criar o lead. Se o rastro
    # chega nas primeiras JANELA_RASTRO_HORAS, ele é a origem da entrada; depois disso a origem fica.
    trocou_organico = (anterior == "organico" and calculada not in ("organico", "pendente")
                       and _na_janela_do_rastro(fonte.get("created_at"), agora))
    if anterior and anterior != "pendente" and not trocou_organico:
        linha["origem_lead"] = anterior
    else:
        linha["origem_lead"] = calculada

    # último toque: canal atual do contato (bwipo_contact_ads é regravado a cada negócio novo). A origem acima
    # continua sendo a da entrada; aqui fica o canal mais recente e a sequência de canais (sem repetir em
    # seguida). Congela quando o negócio já tem matrícula: é o canal que converteu.
    if existente.get("matricula_em") and existente.get("origem_ultima"):
        for k in ("origem_ultima", "canais_vistos", "ultimo_toque_em"):
            linha[k] = existente.get(k)
    else:
        atual = classificar_origem({c: fonte.get(c) for c in bc._COLS}, fonte.get("origem")) if fonte.get("coletado") else None
        anterior_u = existente.get("origem_ultima")
        ultima = atual or (anterior_u if anterior_u and anterior_u != "pendente" else None) or linha["origem_lead"]
        canais = [] if trocou_organico else [c for c in (existente.get("canais_vistos") or "").split(">") if c]
        if not canais and linha["origem_lead"] != "pendente":
            canais = [linha["origem_lead"]]
        if ultima != "pendente" and (not canais or canais[-1] != ultima):
            canais.append(ultima)
        linha["origem_ultima"] = ultima
        linha["canais_vistos"] = ">".join(canais) or None
        mudou_canal = anterior_u is not None and anterior_u != ultima and not trocou_organico
        linha["ultimo_toque_em"] = agora if mudou_canal else existente.get("ultimo_toque_em")

    # cancelado: nada é apagado. Cancelamento manual é pegajoso; o de "excluído no Bwipo" desfaz se o negócio voltar.
    cancelado = bool(existente.get("cancelado"))
    if fonte.get("is_deleted") and not cancelado:
        linha.update(cancelado=True, cancelado_motivo=MOTIVO_EXCLUIDO, cancelado_em=agora)
    elif cancelado and existente.get("cancelado_motivo") == MOTIVO_EXCLUIDO and not fonte.get("is_deleted"):
        linha.update(cancelado=False, cancelado_motivo=None, cancelado_em=None)
    else:
        linha.update(cancelado=cancelado, cancelado_motivo=existente.get("cancelado_motivo"),
                     cancelado_em=existente.get("cancelado_em"))
    return linha


_COLS_GRAVAR = [
    "numero_negocio", "deal_id", "contact_id", "telefone_norm", "curso", "polo", "modalidade", "status",
    "funil", "etapa", "atendente_id", "atendente_nome", "origem_lead", "origem_bruta", "criado_em",
    "ganho_em", "perdido_em", "motivo_perda", "rgm", "matricula_em", "matricula_situacao",
    *_EXTRAS, *CHAVES_MIDIA, *(f"{c}_2" for c in CHAVES_SEGUNDO_TOQUE), "segundo_toque_em",
    "cancelado", "cancelado_motivo", "cancelado_em",
    "origem_ultima", "canais_vistos", "ultimo_toque_em",
]
# colunas de origem: o que já está gravado nunca é trocado
_PRESERVAR = {*_EXTRAS, *CHAVES_MIDIA, "segundo_toque_em"}


def gravar(cur, linhas):
    if not linhas:
        return
    sets = []
    for c in _COLS_GRAVAR[1:]:
        if c in _PRESERVAR:
            sets.append(f"{c} = COALESCE(leads_midia.{c}, EXCLUDED.{c})")
        elif c == "cancelado":
            sets.append(f"cancelado = CASE WHEN leads_midia.cancelado_motivo = '{MOTIVO_EXCLUIDO}' "
                        "THEN EXCLUDED.cancelado ELSE leads_midia.cancelado OR EXCLUDED.cancelado END")
        elif c in ("cancelado_motivo", "cancelado_em"):
            sets.append(f"{c} = CASE WHEN leads_midia.cancelado_motivo = '{MOTIVO_EXCLUIDO}' "
                        f"THEN EXCLUDED.{c} ELSE COALESCE(leads_midia.{c}, EXCLUDED.{c}) END")
        elif c == "origem_lead":
            # SIAA com rastro passa a pago (qualquer rastro = pago); o resto da origem nunca é sobrescrito
            sets.append("origem_lead = CASE WHEN leads_midia.origem_lead IS NULL OR leads_midia.origem_lead IN ('pendente', 'organico')"
                        " OR (leads_midia.origem_lead = 'siaa' AND EXCLUDED.origem_lead IN ('google', 'meta', 'outras'))"
                        " THEN EXCLUDED.origem_lead ELSE leads_midia.origem_lead END")
        else:
            sets.append(f"{c} = EXCLUDED.{c}")
    sets += ["atualizado_em = NOW()", "sincronizado_em = NOW()"]
    execute_values(
        cur,
        f"INSERT INTO leads_midia ({', '.join(_COLS_GRAVAR)}) VALUES %s "
        f"ON CONFLICT (numero_negocio) DO UPDATE SET {', '.join(sets)}",
        [tuple(l.get(c) for c in _COLS_GRAVAR) for l in linhas],
        page_size=500,
    )


_IGNORAR_NA_COMPARACAO = {"cancelado_em", "segundo_toque_em", "ultimo_toque_em"}  # carimbos de hora: mudam sozinhos


def mudou(linha: dict, existente: dict | None) -> bool:
    """Só regrava o que mudou (o job relê todos os negócios a cada 10 min)."""
    if existente is None:
        return True
    return any(linha.get(c) != existente.get(c) for c in _COLS_GRAVAR if c not in _IGNORAR_NA_COMPARACAO)


def sincronizar():
    """Copia os negócios do Bwipo (dcz_sync) para leads_midia. Retorna {"lidos", "gravados", "cancelados"}."""
    src = dst = None
    try:
        src = get_conn()
        dst = get_google_ads_conn()
        ensure_schema(dst)
        with src.cursor() as cur_src:
            fontes = ler_fonte(cur_src)
        por_numero = {f["number"]: f for f in fontes}  # chave repetida quebraria o ON CONFLICT: vale a última
        numeros = list(por_numero)
        with dst.cursor() as cur_ads:
            existentes = {}
            for i in range(0, len(numeros), 5000):
                existentes.update(ler_existentes(cur_ads, numeros[i:i + 5000]))
            # fora do Principal só atualiza o que já nasceu nele (negócio reativado em outra fila)
            por_numero = {n: f for n, f in por_numero.items() if f.get("principal", True) or n in existentes}
            fontes = list(por_numero.values())
            extras = enriquecer_google_ads(cur_ads, [f.get("rgm_norm") for f in por_numero.values()])
            linhas = [
                montar_linha(f, existentes.get(n), extras.get(f.get("rgm_norm")))
                for n, f in por_numero.items()
            ]
            a_gravar = [l for l in linhas if mudou(l, existentes.get(l["numero_negocio"]))]
            gravar(cur_ads, a_gravar)
        dst.commit()
        return {"lidos": len(fontes), "gravados": len(a_gravar), "cancelados": sum(1 for l in linhas if l["cancelado"])}
    except Exception:
        if dst is not None:
            dst.rollback()
        raise
    finally:
        for c in (src, dst):
            if c is not None:
                c.close()


def register_leads_midia_job(sched) -> None:
    """A cada 10 min. LEADS_MIDIA_JOB=0 desliga (ex.: rodando local)."""
    if os.getenv("LEADS_MIDIA_JOB", "1").strip() == "0":
        logger.info("leads_midia desligado por LEADS_MIDIA_JOB=0")
        return
    try:
        from apscheduler.triggers.interval import IntervalTrigger

        def _run():
            try:
                logger.info("leads_midia %s", sincronizar())
            except Exception:
                logger.exception("leads_midia")

        sched.add_job(
            _run,
            IntervalTrigger(minutes=10),
            id="leads_midia",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=datetime.now(timezone.utc) + timedelta(seconds=90),
        )
        logger.info("leads_midia a cada 10 min")
    except Exception:
        logger.exception("leads_midia não agendou")
