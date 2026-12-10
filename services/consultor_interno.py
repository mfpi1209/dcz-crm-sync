"""Consultor interno (10/12/2026): consultor que só existe no Bwipo, sem conta no Kommo.

O painel identifica o consultor pelo `kommo_user_id` (inteiro) no login, nas metas, equipes,
PIX, repasse e no dono da venda. Quem não tem Kommo ganha aqui um número interno, a partir
de 900.000.000 (os IDs do Kommo estão entre 8 e 16 milhões), e o usuário do Bwipo é ligado
a esse número em `bwipo_kommo_user_depara` com `match_type = 'interno'`, que o sync de
agentes não sobrescreve. Esse é o número que vai no campo "Kommo user ID" do login.
Quem já tem Kommo ID não muda.
"""
from __future__ import annotations

INICIO = 900_000_000
MATCH = "interno"

DDL = """
CREATE TABLE IF NOT EXISTS consultor_interno (
    id             BIGINT PRIMARY KEY,
    bwipo_user_id  TEXT NOT NULL UNIQUE,
    nome           TEXT NOT NULL DEFAULT '',
    email          TEXT NOT NULL DEFAULT '',
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    criado_por     TEXT
)
"""


class ConsultorInternoErro(Exception):
    """Pedido que não pode virar consultor interno (mensagem pronta para a tela)."""


def eh_interno(uid) -> bool:
    try:
        return int(uid) >= INICIO
    except (TypeError, ValueError):
        return False


def garantir_tabela(cur) -> None:
    cur.execute(DDL)


def _tem_tabela(cur) -> bool:
    cur.execute("SELECT to_regclass('public.consultor_interno')")
    row = cur.fetchone()
    return bool(row and row[0])


def criar(cur, bwipo_user_id, por: str | None = None) -> dict:
    """Dá um número interno ao usuário do Bwipo (ou devolve o que ele já tem).

    Recusa quem já está ligado a um consultor (Kommo ou manual): trocar o número de quem
    já existe faria a pessoa perder metas, equipes e histórico. O commit é de quem chama.
    """
    bid = str(bwipo_user_id or "").strip()
    if not bid:
        raise ConsultorInternoErro("bwipo_user_id obrigatório")
    garantir_tabela(cur)
    # Dois cliques ao mesmo tempo não podem pegar o mesmo número.
    cur.execute("LOCK TABLE consultor_interno IN SHARE ROW EXCLUSIVE MODE")
    cur.execute("SELECT id, nome FROM consultor_interno WHERE bwipo_user_id = %s", (bid,))
    row = cur.fetchone()
    if row:
        return {"id": int(row[0]), "nome": row[1] or "", "novo": False}
    cur.execute("SELECT name, email FROM bwipo_users WHERE id = %s", (bid,))
    u = cur.fetchone()
    if not u:
        raise ConsultorInternoErro("Usuário Bwipo não está no espelho")
    cur.execute("SELECT kommo_user_id, match_type FROM bwipo_kommo_user_depara WHERE bwipo_user_id = %s", (bid,))
    d = cur.fetchone()
    if d and d[0]:
        raise ConsultorInternoErro(f"Usuário do Bwipo já está ligado ao consultor #{d[0]}")
    cur.execute("SELECT COALESCE(MAX(id), %s) + 1 FROM consultor_interno", (INICIO - 1,))
    novo = int(cur.fetchone()[0])
    nome = (u[0] or "").strip()
    email = (u[1] or "").strip().lower()
    cur.execute(
        "INSERT INTO consultor_interno (id, bwipo_user_id, nome, email, criado_por) VALUES (%s, %s, %s, %s, %s)",
        (novo, bid, nome, email, por),
    )
    cur.execute(
        """
        INSERT INTO bwipo_kommo_user_depara (bwipo_user_id, kommo_user_id, match_type, email, bwipo_name,
                                             kommo_name, created_at, updated_at)
        VALUES (%s, %s, 'interno', %s, %s, %s, NOW(), NOW())
        ON CONFLICT (bwipo_user_id) DO UPDATE SET kommo_user_id = EXCLUDED.kommo_user_id,
            match_type = 'interno', kommo_name = EXCLUDED.kommo_name, updated_at = NOW()
        """,
        (bid, novo, email or None, nome, nome),
    )
    return {"id": novo, "nome": nome, "novo": True}


def listar(cur) -> list[dict]:
    if not _tem_tabela(cur):
        return []
    cur.execute("SELECT id, nome, email, bwipo_user_id FROM consultor_interno ORDER BY nome")
    return [{"id": int(r[0]), "nome": r[1] or "", "email": r[2] or "", "bwipo_user_id": r[3]} for r in cur.fetchall()]


def nomes(cur, ids) -> dict[int, str]:
    """{id: nome} só dos números internos da lista. Sem interno na lista, não consulta o banco."""
    alvo = sorted({int(i) for i in ids or [] if eh_interno(i)})
    if not alvo or not _tem_tabela(cur):
        return {}
    cur.execute("SELECT id, nome FROM consultor_interno WHERE id = ANY(%s)", (alvo,))
    return {int(r[0]): (r[1] or f"Consultor #{r[0]}") for r in cur.fetchall()}
