"""Histórico de inadimplência: tabelas e leitura/gravação no dcz_sync.

Todas as funções recebem um cursor psycopg2; quem chama faz o commit. Nada aqui toca nas tabelas
da aba Atual (xl_snapshots/xl_rows só são lidas para achar o último Matriculados).
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal

from services.inad_historico import SITUACOES, AlunoRodada, situacao_por_rgm

CAMPOS_RESUMO_INT = ("alunos_devendo", "pagaram_rodada", "sairam_rodada", "sem_matricula_rodada",
                     "entraram_rodada", "pagaram_total", "sairam_total", "sem_matricula_total", "base_alunos")
CAMPOS_RESUMO_NUM = ("valor_aberto", "media_por_aluno", "valor_pago_rodada", "valor_recuperado", "base_valor",
                     "pct_recuperado_alunos", "pct_recuperado_valor")
CAMPOS_RESUMO = CAMPOS_RESUMO_INT + CAMPOS_RESUMO_NUM
CAMPOS_REPASSE = {"repasse_recuperado": "NUMERIC(14,2)", "pagou_sem_comissao": "INTEGER"}

_COLS_ALUNO = ("rgm", "nome", "polo", "curso", "valor_aberto", "qtd_titulos", "valor_anterior", "valor_base",
               "em_base", "mudou", "situacao", "situacao_matriculado")


def criar_tabelas(cur) -> None:
    sits = ", ".join(f"'{s}'" for s in SITUACOES)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inad_hist_rodada (
            id         SERIAL PRIMARY KEY,
            data       DATE NOT NULL UNIQUE,
            criado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            criado_por TEXT
        )""")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inad_hist_arquivo (
            rodada_id   INTEGER NOT NULL REFERENCES inad_hist_rodada(id) ON DELETE CASCADE,
            competencia TEXT NOT NULL,
            nome        TEXT NOT NULL DEFAULT '',
            titulos     INTEGER NOT NULL DEFAULT 0,
            enviado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            enviado_por TEXT,
            matriculados_snapshot_id INTEGER,
            PRIMARY KEY (rodada_id, competencia)
        )""")
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS inad_hist_aluno (
            rodada_id      INTEGER NOT NULL REFERENCES inad_hist_rodada(id) ON DELETE CASCADE,
            competencia    TEXT NOT NULL,
            rgm            TEXT NOT NULL,
            nome           TEXT NOT NULL DEFAULT '',
            polo           TEXT NOT NULL DEFAULT '',
            curso          TEXT NOT NULL DEFAULT '',
            valor_aberto   NUMERIC(12,2) NOT NULL DEFAULT 0,
            qtd_titulos    INTEGER NOT NULL DEFAULT 0,
            valor_anterior NUMERIC(12,2),
            valor_base     NUMERIC(12,2),
            em_base        BOOLEAN NOT NULL DEFAULT FALSE,
            mudou          BOOLEAN NOT NULL DEFAULT FALSE,
            situacao       TEXT NOT NULL CHECK (situacao IN ({sits})),
            situacao_matriculado TEXT,
            PRIMARY KEY (rodada_id, competencia, rgm)
        )""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_inad_hist_aluno_sit "
                "ON inad_hist_aluno (rodada_id, competencia, situacao)")
    cols = ",\n".join([f"{c} INTEGER NOT NULL DEFAULT 0" for c in CAMPOS_RESUMO_INT]
                      + [f"{c} NUMERIC(14,2) NOT NULL DEFAULT 0" for c in CAMPOS_RESUMO_NUM])
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS inad_hist_resumo (
            rodada_id   INTEGER NOT NULL REFERENCES inad_hist_rodada(id) ON DELETE CASCADE,
            competencia TEXT NOT NULL,
            {cols},
            PRIMARY KEY (rodada_id, competencia)
        )""")
    # Repasse real (planilha de comissão, 09/12/2026): recalculado a cada upload, não vem de resumir().
    for c, tipo in CAMPOS_REPASSE.items():
        cur.execute(f"ALTER TABLE inad_hist_resumo ADD COLUMN IF NOT EXISTS {c} {tipo} NOT NULL DEFAULT 0")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inad_hist_comissao (
            id             SERIAL PRIMARY KEY,
            rgm            TEXT NOT NULL,
            titulo         TEXT NOT NULL DEFAULT '',
            tipo_titulo    TEXT NOT NULL DEFAULT '',
            data_pgto      DATE NOT NULL,
            forma          TEXT NOT NULL DEFAULT '',
            pct            NUMERIC(6,2),
            valor_pago     NUMERIC(12,2) NOT NULL DEFAULT 0,
            valor_comissao NUMERIC(12,2) NOT NULL DEFAULT 0,
            arquivo        TEXT NOT NULL DEFAULT '',
            enviado_por    TEXT,
            enviado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (rgm, titulo, tipo_titulo, data_pgto, forma, valor_pago, valor_comissao)
        )""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_inad_hist_comissao_rgm ON inad_hist_comissao (rgm, data_pgto)")


def rodada_do_dia(cur, data: date, usuario: str | None) -> int:
    cur.execute("""
        INSERT INTO inad_hist_rodada (data, criado_por) VALUES (%s, %s)
        ON CONFLICT (data) DO UPDATE SET data = EXCLUDED.data
        RETURNING id""", (data, usuario))
    return cur.fetchone()[0]


def ultima_rodada(cur) -> tuple[int, date] | None:
    cur.execute("SELECT id, data FROM inad_hist_rodada ORDER BY data DESC LIMIT 1")
    row = cur.fetchone()
    return (row[0], row[1]) if row else None


def _f(v) -> float | None:
    return None if v is None else float(v)


def alunos_da_rodada_anterior(cur, competencia: str, antes_de: date) -> list[AlunoRodada] | None:
    cur.execute("""
        SELECT r.id FROM inad_hist_rodada r
        JOIN inad_hist_arquivo a ON a.rodada_id = r.id AND a.competencia = %s
        WHERE r.data < %s ORDER BY r.data DESC LIMIT 1""", (competencia, antes_de))
    row = cur.fetchone()
    if not row:
        return None
    cur.execute(f"SELECT {', '.join(_COLS_ALUNO)} FROM inad_hist_aluno WHERE rodada_id = %s AND competencia = %s",
                (row[0], competencia))
    return [AlunoRodada(rgm=r[0], nome=r[1], polo=r[2], curso=r[3], valor_aberto=float(r[4]), qtd_titulos=r[5],
                        valor_anterior=_f(r[6]), valor_base=_f(r[7]), em_base=r[8], mudou=r[9], situacao=r[10],
                        situacao_matriculado=r[11]) for r in cur.fetchall()]


def matriculados_do_momento(cur) -> tuple[int | None, dict[str, str]]:
    cur.execute("SELECT id FROM xl_snapshots WHERE tipo = 'matriculados' ORDER BY uploaded_at DESC, id DESC LIMIT 1")
    row = cur.fetchone()
    if not row:
        return None, {}
    cur.execute("SELECT data->>'rgm_digits', data->>'situacao' FROM xl_rows WHERE snapshot_id = %s", (row[0],))
    return row[0], situacao_por_rgm(cur.fetchall())


def base_da_atual(cur, competencia: str, antes_de: date) -> tuple[int, date, list[dict]] | None:
    """Relatório da aba Atual (xl_snapshots tipo inadimplentes) que vira a base da competência quando ela
    entra no Histórico pela primeira vez (09/12/2026). Só leitura.

    É o último relatório **dentro do próprio mês da competência** (como o mês fechou: quem paga depois já
    está pagando atrasado), com data (BRT) < antes_de. Sem relatório no próprio mês, o último antes da data.
    """
    cur.execute("""
        SELECT id, d FROM (
            SELECT id, uploaded_at, (uploaded_at AT TIME ZONE 'America/Sao_Paulo')::date AS d
            FROM xl_snapshots
            WHERE tipo = 'inadimplentes' AND nivel = %s
        ) s
        WHERE d < %s
        ORDER BY (to_char(d, 'YYYY-MM') = %s) DESC, uploaded_at DESC, id DESC
        LIMIT 1""", (competencia, antes_de, competencia))
    row = cur.fetchone()
    if not row:
        return None
    cur.execute("SELECT data FROM xl_rows WHERE snapshot_id = %s ORDER BY id", (row[0],))
    return row[0], row[1], [r[0] for r in cur.fetchall()]


def gravar_competencia(cur, rodada_id: int, competencia: str, arquivo: str, titulos: int, usuario: str | None,
                       matriculados_snapshot_id: int | None, alunos: list[AlunoRodada], resumo: dict) -> None:
    for t in ("inad_hist_aluno", "inad_hist_resumo", "inad_hist_arquivo"):
        cur.execute(f"DELETE FROM {t} WHERE rodada_id = %s AND competencia = %s", (rodada_id, competencia))
    cur.execute("""
        INSERT INTO inad_hist_arquivo (rodada_id, competencia, nome, titulos, enviado_por, matriculados_snapshot_id)
        VALUES (%s, %s, %s, %s, %s, %s)""", (rodada_id, competencia, arquivo, titulos, usuario, matriculados_snapshot_id))
    if alunos:
        from psycopg2.extras import execute_values
        execute_values(cur, f"INSERT INTO inad_hist_aluno (rodada_id, competencia, {', '.join(_COLS_ALUNO)}) VALUES %s",
                       [(rodada_id, competencia, *(getattr(a, c) for c in _COLS_ALUNO)) for a in alunos],
                       page_size=1000)
    cur.execute(f"""
        INSERT INTO inad_hist_resumo (rodada_id, competencia, {', '.join(CAMPOS_RESUMO)})
        VALUES (%s, %s, {', '.join(['%s'] * len(CAMPOS_RESUMO))})""",
                (rodada_id, competencia, *(resumo[c] for c in CAMPOS_RESUMO)))


def listar_rodadas(cur) -> list[dict]:
    cur.execute("""
        SELECT r.id, r.data, a.competencia, a.nome, a.titulos, a.enviado_em
        FROM inad_hist_rodada r LEFT JOIN inad_hist_arquivo a ON a.rodada_id = r.id
        ORDER BY r.data DESC, a.competencia""")
    out: dict[int, dict] = {}
    for rid, data, comp, nome, titulos, enviado in cur.fetchall():
        item = out.setdefault(rid, {"id": rid, "data": data.isoformat(), "arquivos": []})
        if comp:
            item["arquivos"].append({"competencia": comp, "nome": nome, "titulos": titulos,
                                     "enviado_em": enviado.isoformat() if enviado else None})
    return list(out.values())


def _num(v):
    return float(v) if isinstance(v, Decimal) else v


def linhas_resumo(cur, rodada_ids: list[int] | None, competencias: list[str] | None) -> list[dict]:
    conds, params = [], []
    if rodada_ids:
        conds.append("s.rodada_id = ANY(%s)")
        params.append(rodada_ids)
    if competencias:
        conds.append("s.competencia = ANY(%s)")
        params.append(competencias)
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    campos = CAMPOS_RESUMO + tuple(CAMPOS_REPASSE)
    cur.execute(f"""
        SELECT s.rodada_id, r.data, s.competencia, {', '.join('s.' + c for c in campos)}
        FROM inad_hist_resumo s JOIN inad_hist_rodada r ON r.id = s.rodada_id
        {where} ORDER BY r.data, s.competencia""", params)
    out = []
    for row in cur.fetchall():
        item = {"rodada_id": row[0], "data": row[1].isoformat(), "competencia": row[2]}
        item.update({c: _num(v) for c, v in zip(campos, row[3:])})
        out.append(item)
    return out


# ── Comissão (repasse da faculdade, 09/12/2026) ─────────────────────────────────────────────────

_COLS_COMISSAO = ("rgm", "titulo", "tipo_titulo", "data_pgto", "forma", "pct", "valor_pago", "valor_comissao")


def gravar_comissao(cur, linhas: list[dict], arquivo: str, usuario: str | None) -> int:
    """Grava os pagamentos da planilha de comissão; reenviar a mesma linha não duplica. Devolve as novas."""
    if not linhas:
        return 0
    from psycopg2.extras import execute_values

    novas = execute_values(
        cur,
        f"""INSERT INTO inad_hist_comissao ({', '.join(_COLS_COMISSAO)}, arquivo, enviado_por) VALUES %s
            ON CONFLICT (rgm, titulo, tipo_titulo, data_pgto, forma, valor_pago, valor_comissao) DO NOTHING
            RETURNING id""",
        [tuple(l[c] for c in _COLS_COMISSAO) + (arquivo, usuario) for l in linhas],
        page_size=1000, fetch=True)
    return len(novas)


def resumo_comissao(cur) -> dict:
    cur.execute("SELECT COUNT(*), MIN(data_pgto), MAX(data_pgto), MAX(enviado_em) FROM inad_hist_comissao")
    n, de, ate, em = cur.fetchone()
    return {"pagamentos": n, "de": de.isoformat() if de else None, "ate": ate.isoformat() if ate else None,
            "enviado_em": em.isoformat() if em else None}


def recalcular_repasse(cur) -> None:
    """Repasse recuperado de cada (rodada, competência), com a regra de services.inad_historico.repasse_recuperado.

    Por rodada: as dívidas são as linhas "pagou" dela (todas as competências, para a regra de quem saiu
    de vários meses), a base de cada competência é a primeira rodada dela, e conta o que foi pago até a
    data da rodada. Roda no upload (rodada ou comissão), nunca na leitura.
    """
    from services.inad_historico import DividaPaga, Pagamento, corte_inadimplencia, repasse_recuperado

    # Pagamento conta para um mês a partir do corte da inadimplência dele (dia 25 ou a segunda seguinte),
    # não da data do relatório de base: quem pagou depois do corte já pagava em atraso (09/12/2026).
    cur.execute("SELECT DISTINCT competencia FROM inad_hist_arquivo")
    bases = {comp: corte_inadimplencia(comp) for (comp,) in cur.fetchall()}
    cur.execute("UPDATE inad_hist_resumo SET repasse_recuperado = 0, pagou_sem_comissao = 0")
    cur.execute("SELECT id, data FROM inad_hist_rodada ORDER BY data")
    for rodada_id, data in cur.fetchall():
        cur.execute("""SELECT rgm, competencia, COALESCE(valor_anterior, 0) FROM inad_hist_aluno
                       WHERE rodada_id = %s AND situacao = 'pagou'""", (rodada_id,))
        dividas = [DividaPaga(r[0], r[1], float(r[2]), bases[r[1]]) for r in cur.fetchall() if r[1] in bases]
        if not dividas:
            continue
        cur.execute("""SELECT rgm, data_pgto, valor_comissao, pct FROM inad_hist_comissao
                       WHERE rgm = ANY(%s) AND data_pgto <= %s""", (list({d.rgm for d in dividas}), data))
        pagamentos: dict[str, list] = {}
        for rgm, dia, comissao, pct in cur.fetchall():
            pagamentos.setdefault(rgm, []).append(Pagamento(rgm, dia, float(comissao), _f(pct)))
        for comp, v in repasse_recuperado(dividas, pagamentos, data).items():
            cur.execute("""UPDATE inad_hist_resumo SET repasse_recuperado = %s, pagou_sem_comissao = %s
                           WHERE rodada_id = %s AND competencia = %s""", (v["repasse"], v["sem_comissao"], rodada_id, comp))


def alunos_pagina(cur, rodada_id: int, competencia: str | None, situacao: str | None, pagina: int,
                  por_pagina: int = 50) -> tuple[list[dict], int]:
    conds, params = ["rodada_id = %s"], [rodada_id]
    if competencia:
        conds.append("competencia = %s")
        params.append(competencia)
    if situacao:
        conds.append("situacao = %s")
        params.append(situacao)
    where = " AND ".join(conds)
    cur.execute(f"SELECT COUNT(*) FROM inad_hist_aluno WHERE {where}", params)
    total = cur.fetchone()[0]
    cols = ("rgm", "nome", "polo", "curso", "competencia", "valor_aberto", "valor_anterior", "situacao",
            "situacao_matriculado")
    sql = f"SELECT {', '.join(cols)} FROM inad_hist_aluno WHERE {where} ORDER BY competencia, nome, rgm"
    if por_pagina:
        sql += " LIMIT %s OFFSET %s"
        params = params + [por_pagina, max(pagina - 1, 0) * por_pagina]
    cur.execute(sql, params)
    return [{c: _num(v) for c, v in zip(cols, row)} for row in cur.fetchall()], total


def apagar_ultima_rodada(cur, rodada_id: int) -> bool:
    ultima = ultima_rodada(cur)
    if not ultima or ultima[0] != rodada_id:
        return False
    cur.execute("DELETE FROM inad_hist_rodada WHERE id = %s", (rodada_id,))
    return True
