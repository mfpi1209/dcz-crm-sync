"""Referências do Assistente IA (03/12/2026): tabelas do painel em CSV gzip para a análise de planilhas.

O serviço do assistente cruza a planilha do usuário com dados do painel (alunos, vendas, Bwipo).
Ele nunca recebe CPF, telefone ou e-mail em claro: as referências trazem só `cpf_hash`,
`telefone_hash` e `email_hash` (HMAC-SHA256 em hex, chave `ASSISTENTE_IA_REF_HASH_KEY`) e o
serviço aplica a mesma normalização e a mesma chave na planilha, para casar pelas pontas.

Um job (a cada `ASSISTENTE_IA_REF_MIN`, padrão 5 min) gera cada referência só quando a fonte mudou
(a "versão" é a impressão digital da fonte, calculada por uma consulta barata antes de qualquer leitura pesada) e
grava o CSV gzip em `assistente_referencias`. As do Bwipo, cuja versão muda a cada edição de card, esperam
`ASSISTENTE_IA_REF_BWIPO_MIN` (padrão 30 min) desde a última geração, a não ser que a contagem mude mais de 1%
ou a chave troque. A rota
interna `/api/assistente/interno/referencias/<nome>` entrega o conteúdo. O conteúdo fica no banco,
não em disco, porque o job roda no worker e a rota, no site (processos diferentes).

Geração em streaming (cursor com nome + csv sobre gzip): nada monta lista com 120 mil linhas.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import hmac
import io
import json
import logging
import os
import re
import unicodedata
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Iterable
from zoneinfo import ZoneInfo

import psycopg2.extras

from db import get_conn, get_disparos_conn

logger = logging.getLogger(__name__)

TIPOS_ENVIO = ("matriculados", "inadimplentes", "acesso_ava", "sem_rematricula", "concluintes", "lista_alunos")
ITERSIZE = 2000
MAX_COLUNAS_EXTRAS = 60
_BRT = ZoneInfo("America/Sao_Paulo")
# Formato do conteúdo, na frente de toda versão: muda quando a geração muda (datas sem offset, máscara de e-mail),
# para as referências já gravadas serem refeitas na próxima volta do job mesmo sem a fonte mudar.
FORMATO = "f2"

# Colunas extras de xl_rows.data que podem sair (lista de permissão; o resto é descartado).
_PERMITIDAS = frozenset({
    "serie", "tipo_matricula", "data_mat", "negocio", "nivel", "empresa", "cidade", "bairro", "sexo", "ciclo",
    "valor", "parcela", "vencimento", "status_financeiro", "data_conclusao", "periodo", "modalidade",
    "instituicao", "ultimo_acesso", "interacoes", "minutos", "total_registros", "tipo_titulo",
    "descricao_titulo", "nr_titulo", "dias_atraso", "desconto", "juros", "valor_titulo", "rgm_digits",
    "apto_rematricula", "id_polo", "cod_inst",
})
# Segunda barreira: mesmo na lista, nada que pareça identificador pessoal.
_SENSIVEL = re.compile(
    r"(^|_)(cpf|rg|fone|telefone|celular|cel|whats|whatsapp|email|e_mail|endereco|logradouro|cep|nasc|nascimento"
    r"|phone|phones|digits)(_|$)"
)
_NUM_LONGO = re.compile(r"[+(]?\d[\d\s.\-()]*\d")
_COM_ARROBA = re.compile(r"""[^\s;,/<>()\[\]"']*@[^\s;,/<>()\[\]"']*""")


def mascarar(v):
    """Texto livre (nomes, títulos) pode trazer e-mail, telefone ou CPF: todo pedaço com @ vira ***@*** e
    sequências com 8+ dígitos viram ***."""
    if not isinstance(v, str) or not v:
        return v
    if "@" in v:
        v = _COM_ARROBA.sub("***@***", v)
    return _NUM_LONGO.sub(lambda m: "***" if sum(c.isdigit() for c in m.group()) >= 8 else m.group(), v)


def chave_hash() -> bytes:
    return (os.environ.get("ASSISTENTE_IA_REF_HASH_KEY") or "").encode("utf-8")


# ── hash dos identificadores ─────────────────────────────────────────────
def _texto(valor) -> str:
    if valor is None:
        return ""
    if isinstance(valor, bool):
        return ""
    if isinstance(valor, float) and valor.is_integer():
        valor = int(valor)
    return str(valor).strip()


def normalizar(tipo: str, valor) -> str:
    """Normalização combinada com o serviço (mesma regra dos dois lados). Vazio = sem valor."""
    t = _texto(valor)
    if tipo == "email":
        return t.lower()
    d = re.sub(r"\D", "", t)
    if not d:
        return ""
    if tipo == "cpf":
        return d.zfill(11)
    if tipo == "telefone":
        if d.startswith("55") and len(d) in (12, 13):
            d = d[2:]
        return d
    raise ValueError(f"tipo de identificador desconhecido: {tipo}")


def hash_pii(tipo: str, valor, chave: bytes) -> str | None:
    n = normalizar(tipo, valor)
    if not n:
        return None
    return hmac.new(chave, n.encode("utf-8"), "sha256").hexdigest()


# ── tabela ────────────────────────────────────────────────────────────────
def garantir_tabela(cur=None) -> None:
    ddl = """
        CREATE TABLE IF NOT EXISTS assistente_referencias (
            nome      TEXT PRIMARY KEY,
            versao    TEXT NOT NULL,
            linhas    INTEGER NOT NULL,
            colunas   JSONB NOT NULL,
            gerado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            conteudo  BYTEA NOT NULL
        )
    """
    if cur is not None:
        cur.execute(ddl)
        return
    conn = get_conn()
    try:
        with conn.cursor() as c:
            c.execute(ddl)
        conn.commit()
    finally:
        conn.close()


# ── fontes ────────────────────────────────────────────────────────────────
def _iso(v):
    """Data/hora em ISO. TIMESTAMPTZ vira hora de Brasília SEM offset: o DuckDB do serviço leria o offset como
    `TIMESTAMP WITH TIME ZONE`, que pede pytz para chegar ao Python (e a consulta falhava)."""
    if isinstance(v, datetime):
        if v.tzinfo is not None:
            v = v.astimezone(_BRT).replace(tzinfo=None)
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    return v


def _slug_coluna(k: str) -> str:
    s = unicodedata.normalize("NFKD", str(k)).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")
    return s[:40] or "col"


def _sensivel(k: str) -> bool:
    return bool(_SENSIVEL.search(_slug_coluna(k)))


def _permitida(k: str) -> bool:
    s = _slug_coluna(k)
    return (s in _PERMITIDAS or s.startswith("dt_")) and not _sensivel(k)


def _stream(cur, sql: str, params=()):
    """Cursor com nome na mesma conexão: o Postgres entrega aos poucos."""
    nome = "ref_" + hashlib.md5(sql.encode()).hexdigest()[:10]
    conn = getattr(cur, "connection", cur)
    c = conn.cursor(name=nome)
    c.itersize = ITERSIZE
    c.execute(sql, params)
    try:
        for r in c:
            yield r
    finally:
        c.close()


# Cada fonte devolve `(versão, montar)`: a versão sai de uma consulta barata; `montar()` → (colunas, linhas) só
# roda quando a versão mudou (a descoberta das colunas extras e a leitura pesada ficam para quando vai gerar).
def _fonte_envios(cur):
    cur.execute("SELECT COALESCE(MAX(id), 0), COUNT(*) FROM xl_snapshots")
    mx, n = cur.fetchone()

    def montar():
        cols = ["envio_id", "tipo", "nivel", "arquivo", "linhas", "enviado_em"]
        sql = "SELECT id, tipo, COALESCE(nivel, ''), filename, row_count, uploaded_at FROM xl_snapshots ORDER BY id"
        return cols, ((a, b, c, d, e, _iso(f)) for a, b, c, d, e, f in _stream(cur, sql))
    return f"{mx}-{n}", montar


def _fonte_envio(tipo: str):
    def fonte(cur):
        chave = chave_hash()
        cur.execute(
            """SELECT DISTINCT ON (COALESCE(nivel, '')) id, COALESCE(nivel, ''), uploaded_at
               FROM xl_snapshots WHERE tipo = %s ORDER BY COALESCE(nivel, ''), id DESC""",
            (tipo,),
        )
        snaps = cur.fetchall()
        ids = [s[0] for s in snaps]
        versao = (",".join(str(i) for i in sorted(ids)) or "vazio") + "|" + chave_versao()
        meta = {s[0]: (s[1], _iso(s[2])) for s in snaps}

        def montar():
            extras: list[str] = []
            mapa: dict[str, str] = {}  # slug -> chave original (a primeira)
            if ids:
                cur.execute("SELECT DISTINCT jsonb_object_keys(data) FROM xl_rows WHERE snapshot_id = ANY(%s)",
                            (ids,))
                vistos = sorted(r[0] for r in cur.fetchall())
                base_slugs = {"envio_id", "nivel", "enviado_em", "rgm", "nome", "situacao", "polo", "curso", "ciclo",
                              "cpf_hash", "telefone_hash", "email_hash"}
                for k in vistos:
                    mapa.setdefault(_slug_coluna(k), k)
                    s = _slug_coluna(k)
                    if not _permitida(k) or s in base_slugs or s in extras:
                        continue
                    extras.append(s)
                extras = extras[:MAX_COLUNAS_EXTRAS]
            cols = ["envio_id", "nivel", "enviado_em", "rgm", "nome", "situacao", "polo", "curso", "ciclo",
                    "cpf_hash", "telefone_hash", "email_hash"] + extras

            def linhas():
                if not ids:
                    return
                sql = "SELECT snapshot_id, data FROM xl_rows WHERE snapshot_id = ANY(%s) ORDER BY id"
                for sid, d in _stream(cur, sql, (ids,)):
                    d = d or {}
                    nivel, em = meta[sid]
                    cpf = d.get("cpf_digits") or d.get("cpf")
                    tel = d.get("fone_cel") or d.get("telefone") or d.get("fone_res") or d.get("fone_com")
                    mail = d.get("email") or d.get("email_acad")
                    rgm = d.get("rgm") or d.get("rgm_digits") or ""
                    yield ([sid, nivel, em, rgm, mascarar(d.get("nome", "")), d.get("situacao", ""),
                            d.get("polo", ""), d.get("curso", ""), d.get("ciclo", ""),
                            hash_pii("cpf", cpf, chave) or "", hash_pii("telefone", tel, chave) or "",
                            hash_pii("email", mail, chave) or ""]
                           + [mascarar(_celula(d.get(mapa[s]))) for s in extras])
            return cols, linhas()
        return versao, montar
    return fonte


def _celula(v):
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def _fonte_disparador(cur):
    chave = chave_hash()
    # A conexão da versão fecha já aqui (caminho "igual" inclusive); a leitura abre a sua em `montar`.
    vconn = get_disparos_conn()
    try:
        with vconn.cursor() as c:
            c.execute("SELECT id::text, created_at FROM matriculados_snapshots ORDER BY created_at DESC LIMIT 1")
            snap = c.fetchone()
    finally:
        vconn.close()
    if not snap:
        return "vazio", lambda: (_COLS_DISP, iter(()))
    sid, criado = snap
    versao = f"{sid}|{chave_versao()}"

    def j(*chaves):
        return "COALESCE(" + ", ".join(f"NULLIF(r.data->>'{c}', '')" for c in chaves) + ", '')"

    sql = f"""
        SELECT NULLIF(regexp_replace({j('RGM', 'rgm')}, '[^0-9]', '', 'g'), ''),
               {j('Nome', 'nome', 'Aluno')}, {j('Situação Matrícula', 'Situacao Matricula', 'situacao')},
               {j('Polo', 'polo')}, {j('Curso', 'curso')},
               {j('CPF', 'cpf', 'cpf_digits')},
               {j('Fone celular', 'Celular', 'Fone Residencial', 'Fone Comercial', 'Telefone', 'fone_cel')},
               {j('Email', 'E-mail', 'Email acadêmico', 'email')},
               {j('Ciclo', 'ciclo')}, {j('Tipo Matrícula', 'Tipo Matricula', 'tipo_matricula')},
               {j('Data Matrícula', 'Data Matricula', 'data_mat')}, {j('Série', 'Serie')},
               {j('Instituição', 'Instituicao')}, {j('Negócio', 'Negocio', 'negocio')}
        FROM matriculados_rows r WHERE r.snapshot_id = %s::uuid
    """

    def linhas():
        dconn = get_disparos_conn()  # aberta só quando a leitura começa; fecha no fim (ou no close() do gerador)
        try:
            for (rgm, nome, sit, polo, curso, cpf, tel, mail, ciclo, tipo, dmat, serie, inst, neg) in _stream(
                    dconn, sql, (sid,)):
                yield [rgm or "", mascarar(nome), sit, polo, curso, hash_pii("cpf", cpf, chave) or "",
                       hash_pii("telefone", tel, chave) or "", hash_pii("email", mail, chave) or "",
                       _iso(criado), ciclo, tipo, dmat, serie, inst, mascarar(neg)]
        finally:
            dconn.close()
    return versao, lambda: (_COLS_DISP, linhas())


_COLS_DISP = ["rgm", "nome", "situacao", "polo", "curso", "cpf_hash", "telefone_hash", "email_hash", "enviado_em",
              "ciclo", "tipo_matricula", "data_matricula", "serie", "instituicao", "negocio"]


def _fonte_vendas(cur):
    cur.execute("SELECT COALESCE(MAX(built_at)::text, ''), COUNT(*) FROM bwipo_painel_base")
    mx, n = cur.fetchone()

    def montar():
        cols = ["rgm", "nome", "situacao", "data_matricula", "polo", "nivel", "ciclo", "tipo_matricula",
                "dono_key", "dono_nome", "fonte"]
        sql = """SELECT rgm, nome, situacao, data_matricula, polo, nivel, ciclo, tipo_matricula,
                        dono_key, dono_nome, fonte FROM bwipo_painel_base ORDER BY rgm"""
        return cols, ([_iso(v) for v in r] for r in _stream(cur, sql))
    return f"{mx}|{n}", montar


def _principal() -> str:
    from routes.bwipo_sync import _PRINCIPAL_SQL  # mesma regra do Dashboard Comercial

    return _PRINCIPAL_SQL


def _fonte_negocios(cur):
    chave = chave_hash()
    cur.execute(f"""SELECT COALESCE(MAX(d.updated_at)::text, ''), COUNT(*) FROM bwipo_deals d
                   WHERE NOT d.is_deleted AND {_principal()}""")
    mx, n = cur.fetchone()
    cols = ["numero", "titulo", "etapa", "ganho", "dono_bwipo_id", "dono_nome", "rgm", "telefone_hash",
            "criado_em", "atualizado_em"]
    sql = f"""SELECT d.number, d.title, d.stage_name, COALESCE(s.is_won, FALSE), d.owner_id, d.owner_name,
                    d.rgm_norm, d.phone_norm, d.created_at, d.updated_at
             FROM bwipo_deals d LEFT JOIN bwipo_stages s ON s.id = d.stage_id
             WHERE NOT d.is_deleted AND {_principal()} ORDER BY d.number"""

    def linhas():
        for num, tit, et, ganho, oid, onome, rgm, tel, cr, up in _stream(cur, sql):
            yield [num, mascarar(tit), et, "true" if ganho else "false", oid, onome, rgm,
                   hash_pii("telefone", tel, chave) or "", _iso(cr), _iso(up)]
    return f"{mx}|{n}|{chave_versao()}", lambda: (cols, linhas())


def _fonte_contatos(cur):
    chave = chave_hash()
    cur.execute("SELECT COALESCE(MAX(updated_at)::text, ''), COUNT(*) FROM bwipo_contacts WHERE NOT is_deleted")
    mx, n = cur.fetchone()
    cols = ["numero", "nome", "responsavel_bwipo_id", "responsavel_nome", "rgm", "cpf_hash", "telefone_hash",
            "email_hash", "criado_em"]
    sql = """SELECT number, name, assigned_to_id, assigned_to_name, rgm_norm, cpf_norm, phone_norm, email_norm,
                    created_at FROM bwipo_contacts WHERE NOT is_deleted ORDER BY number"""

    def linhas():
        for num, nome, rid, rnome, rgm, cpf, tel, mail, cr in _stream(cur, sql):
            yield [num, mascarar(nome), rid, rnome, rgm, hash_pii("cpf", cpf, chave) or "",
                   hash_pii("telefone", tel, chave) or "", hash_pii("email", mail, chave) or "", _iso(cr)]
    return f"{mx}|{n}|{chave_versao()}", lambda: (cols, linhas())


def chave_versao() -> str:
    """Parte da versão que muda quando a chave troca (o conteúdo hasheado muda junto)."""
    return hashlib.sha256(b"ref:" + chave_hash()).hexdigest()[:8]


def fontes() -> dict[str, Callable[..., tuple[str, Callable[[], tuple[list[str], Iterable]]]]]:
    f: dict[str, Callable] = {"ref_envios": _fonte_envios}
    for t in TIPOS_ENVIO:
        f[f"ref_envio_{t}"] = _fonte_envio(t)
    f["ref_disparador_matriculados"] = _fonte_disparador
    f["ref_vendas"] = _fonte_vendas
    f["ref_bwipo_negocios"] = _fonte_negocios
    f["ref_bwipo_contatos"] = _fonte_contatos
    return f


# ── geração ───────────────────────────────────────────────────────────────
def _compactar(colunas: list[str], linhas: Iterable) -> tuple[bytes, int]:
    buf = io.BytesIO()
    n = 0
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as gz:
        txt = io.TextIOWrapper(gz, encoding="utf-8", newline="")
        w = csv.writer(txt, lineterminator="\n")
        w.writerow(colunas)
        for r in linhas:
            w.writerow(["" if v is None else v for v in r])
            n += 1
        txt.flush()
        txt.detach()
    return buf.getvalue(), n


# Bwipo: a versão é MAX(updated_at)|contagem, que muda a cada edição de card; sem um intervalo mínimo, ~30 MB eram
# refeitos a cada volta do job (5 min) no Postgres compartilhado.
_BWIPO = {"ref_bwipo_negocios", "ref_bwipo_contatos"}


def _bwipo_min() -> int:
    try:
        return max(0, int(os.environ.get("ASSISTENTE_IA_REF_BWIPO_MIN", "30")))
    except ValueError:
        return 30


def _so_atualizacoes(antiga: str, nova: str) -> bool:
    """Mesma chave e mesmo formato, e a contagem mudou até 1%: só edições (a cópia recente ainda serve)."""
    try:
        f_a, resto_a = antiga.split(":", 1)
        f_n, resto_n = nova.split(":", 1)
        _, n_a, chave_a = resto_a.rsplit("|", 2)
        _, n_n, chave_n = resto_n.rsplit("|", 2)
        n_a, n_n = int(n_a), int(n_n)
    except ValueError:
        return False
    return f_a == f_n and chave_a == chave_n and abs(n_n - n_a) <= 0.01 * n_a


def gerar(nomes: list[str] | None = None) -> dict[str, str]:
    catalogo = fontes()
    alvo = nomes if nomes is not None else list(catalogo)
    if not chave_hash():
        return {n: "erro: ASSISTENTE_IA_REF_HASH_KEY vazia" for n in alvo}
    resultado: dict[str, str] = {}
    for nome in alvo:
        fonte = catalogo.get(nome)
        if fonte is None:
            resultado[nome] = "erro: referência desconhecida"
            continue
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                garantir_tabela(cur)
                cur.execute("""SELECT versao, gerado_em > NOW() - make_interval(mins => %s)
                               FROM assistente_referencias WHERE nome = %s""", (_bwipo_min(), nome))
                atual = cur.fetchone()
                versao, montar = fonte(cur)
                versao = f"{FORMATO}:{versao}"
                if atual and atual[0] == versao:
                    resultado[nome] = "igual"
                    conn.rollback()
                    continue
                if nome in _BWIPO and atual and atual[1] and _so_atualizacoes(atual[0], versao):
                    resultado[nome] = "adiada"   # Bwipo mudou pouco e a cópia é recente: espera o intervalo
                    conn.rollback()
                    continue
                colunas, linhas = montar()
                try:
                    conteudo, n = _compactar(colunas, linhas)
                finally:
                    getattr(linhas, "close", lambda: None)()
                cur.execute(
                    """INSERT INTO assistente_referencias (nome, versao, linhas, colunas, gerado_em, conteudo)
                       VALUES (%s, %s, %s, %s, NOW(), %s)
                       ON CONFLICT (nome) DO UPDATE SET versao = EXCLUDED.versao, linhas = EXCLUDED.linhas,
                         colunas = EXCLUDED.colunas, gerado_em = NOW(), conteudo = EXCLUDED.conteudo""",
                    (nome, versao, n, json.dumps(colunas), psycopg2.Binary(conteudo)),
                )
            conn.commit()
            resultado[nome] = "gerada"
        except Exception as e:  # noqa: BLE001
            logger.warning("assistente_referencias: %s falhou: %s", nome, e)
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            resultado[nome] = f"erro: {str(e)[:200]}"
        finally:
            conn.close()
    return resultado


def ler(nome: str) -> tuple[str, int, bytes] | None:
    """(versão, linhas, conteúdo) da referência pronta, ou None. Só o conteúdo precisa ir ao banco."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT versao, linhas, conteudo FROM assistente_referencias WHERE nome = %s", (nome,))
            r = cur.fetchone()
    except Exception:  # noqa: BLE001  tabela ainda não criada
        conn.rollback()
        return None
    finally:
        conn.close()
    return (r[0], r[1], bytes(r[2])) if r else None


def versao_atual(nome: str) -> str | None:
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT versao FROM assistente_referencias WHERE nome = %s", (nome,))
            r = cur.fetchone()
    except Exception:  # noqa: BLE001
        conn.rollback()
        return None
    finally:
        conn.close()
    return r[0] if r else None


def _job() -> None:
    if not chave_hash():
        logger.warning("assistente_referencias: ASSISTENTE_IA_REF_HASH_KEY vazia; nenhuma referência gerada")
        return
    for nome, st in gerar().items():
        if st.startswith("erro"):
            logger.warning("assistente_referencias: %s -> %s", nome, st)


def register_job(scheduler) -> None:
    from apscheduler.triggers.interval import IntervalTrigger

    try:
        minutos = max(1, int(os.environ.get("ASSISTENTE_IA_REF_MIN", "5")))
    except ValueError:
        minutos = 5
    scheduler.add_job(
        _job,
        IntervalTrigger(minutes=minutos),
        id="assistente_referencias",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        next_run_time=datetime.now(timezone.utc) + timedelta(seconds=60),
    )
