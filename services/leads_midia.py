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
"""


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def classificar_origem(ads: dict, origem_negocio: str | None) -> str:
    """google | meta | siaa | organico | outras."""
    base = {"coletado": True, "erro": None}
    base.update({c: ads.get(c) for c in bc._COLS})
    o = bc.origem(base)
    if o in ("meta", "google"):
        return o
    if "siaa" in (origem_negocio or "").lower():
        return "siaa"
    if o == "outra":
        return "outras"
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
