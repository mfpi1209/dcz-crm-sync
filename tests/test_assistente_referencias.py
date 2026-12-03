"""Referências do assistente (03/12/2026): hash dos identificadores, geração só quando muda e rota interna.

Postgres real e descartável (pgserver local, ou TEST_DATABASE_URL), com as tabelas mínimas da fonte.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import hmac
import io
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import flask
import psycopg2
import psycopg2.extensions
import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import assistente_ia_tokens as tokens  # noqa: E402
import routes.assistente_ia as ai  # noqa: E402
from services import assistente_referencias as ref  # noqa: E402

CHAVE = "chave-de-teste"
GATEWAY = "g" * 40

DDL = """
CREATE TABLE xl_snapshots (id SERIAL PRIMARY KEY, tipo TEXT NOT NULL DEFAULT 'matriculados', filename TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0, uploaded_at TIMESTAMPTZ DEFAULT NOW(), nivel TEXT);
CREATE TABLE xl_rows (id SERIAL PRIMARY KEY, snapshot_id INTEGER NOT NULL REFERENCES xl_snapshots(id) ON DELETE CASCADE,
    data JSONB NOT NULL);
CREATE TABLE bwipo_stages (id TEXT PRIMARY KEY, is_won BOOLEAN NOT NULL DEFAULT FALSE);
CREATE TABLE bwipo_deals (id TEXT PRIMARY KEY, number INTEGER, title TEXT, stage_id TEXT, stage_name TEXT,
    pipeline_name TEXT, owner_id TEXT, owner_name TEXT, phone_norm TEXT, rgm_norm TEXT,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
CREATE TABLE bwipo_contacts (id TEXT PRIMARY KEY, number INTEGER, name TEXT, email_norm TEXT, phone_norm TEXT,
    assigned_to_id TEXT, assigned_to_name TEXT, cpf_norm TEXT, rgm_norm TEXT,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
CREATE TABLE bwipo_painel_base (rgm TEXT PRIMARY KEY, nome TEXT, situacao TEXT, data_matricula DATE, polo TEXT,
    nivel TEXT, ciclo TEXT, tipo_matricula TEXT, turma TEXT, sumiu BOOLEAN DEFAULT FALSE, dono_key TEXT,
    dono_nome TEXT, fonte TEXT, built_at TIMESTAMPTZ DEFAULT NOW());
"""


@pytest.fixture(scope="session")
def dsn_base():
    # Mesma convenção dos outros testes de banco do painel: sem Postgres descartável
    # (REF_TEST_DSN no job "Pool no Postgres" do CI, ou pgserver na máquina), pula.
    url = os.environ.get("REF_TEST_DSN") or os.environ.get("TEST_DATABASE_URL")
    if url:
        yield url
        return
    try:
        import pgserver
    except ImportError:
        pytest.skip("defina REF_TEST_DSN para rodar contra um Postgres descartável")

    srv = pgserver.get_server(tempfile.mkdtemp(prefix="dcz-ref-pg-"), cleanup_mode="stop")
    yield srv.get_uri()


@pytest.fixture
def banco(dsn_base, monkeypatch):
    adm = psycopg2.connect(dsn_base)
    adm.autocommit = True
    with adm.cursor() as c:
        c.execute("DROP DATABASE IF EXISTS dcz_ref_teste")
        c.execute("CREATE DATABASE dcz_ref_teste")
    adm.close()
    alvo = dsn_base.rsplit("/", 1)[0] + "/dcz_ref_teste"
    c0 = psycopg2.connect(alvo)
    with c0.cursor() as c:
        c.execute(DDL)
    c0.commit()
    c0.close()
    monkeypatch.setattr(ref, "get_conn", lambda: psycopg2.connect(alvo))
    monkeypatch.setattr(ai, "get_conn", lambda: psycopg2.connect(alvo))
    monkeypatch.setenv("ASSISTENTE_IA_REF_HASH_KEY", CHAVE)
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "1")
    monkeypatch.setenv("ASSISTENTE_IA_GATEWAY_SECRET", GATEWAY)
    return alvo


def _sql(alvo, sql, params=()):
    c = psycopg2.connect(alvo)
    with c.cursor() as cur:
        cur.execute(sql, params)
    c.commit()
    c.close()


def _ler_csv(blob: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(gzip.decompress(blob).decode("utf-8"))))


def _conteudo(alvo, nome):
    c = psycopg2.connect(alvo)
    with c.cursor() as cur:
        cur.execute("SELECT conteudo FROM assistente_referencias WHERE nome = %s", (nome,))
        r = cur.fetchone()
    c.close()
    return bytes(r[0])


# ── hash ─────────────────────────────────────────────────────────────────
def test_hash_pii_vetores():
    k = b"k"
    assert ref.hash_pii("cpf", "123.456.789-09", k) == hmac.new(k, b"12345678909", "sha256").hexdigest()
    assert ref.hash_pii("cpf", 1234567890, k) == hmac.new(k, b"01234567890", "sha256").hexdigest()
    assert ref.hash_pii("telefone", "+55 (11) 98888-7777", k) == hmac.new(k, b"11988887777", "sha256").hexdigest()
    assert ref.hash_pii("telefone", "11 98888-7777", k) == hmac.new(k, b"11988887777", "sha256").hexdigest()
    assert ref.hash_pii("email", " A@B.COM ", k) == hmac.new(k, b"a@b.com", "sha256").hexdigest()
    assert ref.hash_pii("cpf", "", k) is None
    assert ref.hash_pii("telefone", None, k) is None


# ── geração ──────────────────────────────────────────────────────────────
def _snap(alvo, tipo, nivel, linhas, nome="a.xlsx"):
    c = psycopg2.connect(alvo)
    with c.cursor() as cur:
        cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, nivel) VALUES (%s,%s,%s,%s) RETURNING id",
                    (tipo, nome, len(linhas), nivel))
        sid = cur.fetchone()[0]
        for d in linhas:
            cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, %s::jsonb)", (sid, json.dumps(d)))
    c.commit()
    c.close()
    return sid


def test_gerar_so_quando_muda(banco):
    s1 = _snap(banco, "matriculados", None, [
        {"rgm": "100", "nome": "Ana", "cpf": "123.456.789-09", "cpf_digits": "12345678909", "email": "a@x.com",
         "fone_cel": "11988887777", "polo": "P1", "curso": "ADM", "situacao": "EM CURSO", "ciclo": "2026/2",
         "tipo_matricula": "Novo", "data_nasc": "01/01/2000"}])
    s2 = _snap(banco, "matriculados", "POS", [{"rgm": "200", "nome": "Bia", "cpf": "98765432100", "polo": "P2"}])
    assert ref.gerar(["ref_envio_matriculados"]) == {"ref_envio_matriculados": "gerada"}
    linhas = _ler_csv(_conteudo(banco, "ref_envio_matriculados"))
    assert {l["rgm"] for l in linhas} == {"100", "200"}
    assert {l["envio_id"] for l in linhas} == {str(s1), str(s2)}
    assert {l["nivel"] for l in linhas} == {"", "POS"}
    ana = next(l for l in linhas if l["rgm"] == "100")
    assert ana["cpf_hash"] == hmac.new(CHAVE.encode(), b"12345678909", "sha256").hexdigest()
    assert ana["tipo_matricula"] == "Novo"  # chave não sensível entra
    cab = set(linhas[0])
    assert not ({"cpf", "cpf_digits", "email", "fone_cel", "data_nasc"} & cab)
    assert ref.gerar(["ref_envio_matriculados"]) == {"ref_envio_matriculados": "igual"}
    _snap(banco, "matriculados", None, [{"rgm": "300", "nome": "Cai"}])
    assert ref.gerar(["ref_envio_matriculados"]) == {"ref_envio_matriculados": "gerada"}
    assert {l["rgm"] for l in _ler_csv(_conteudo(banco, "ref_envio_matriculados"))} == {"300", "200"}


def test_envios_e_fontes_vazias(banco):
    _snap(banco, "inadimplentes", None, [{"rgm": "1", "dias_atraso": "30", "valor_titulo": "99.9"}])
    r = ref.gerar(["ref_envios", "ref_envio_inadimplentes", "ref_envio_concluintes", "ref_vendas"])
    assert set(r.values()) == {"gerada"}, r
    assert _ler_csv(_conteudo(banco, "ref_envios"))[0]["tipo"] == "inadimplentes"
    inad = _ler_csv(_conteudo(banco, "ref_envio_inadimplentes"))[0]
    assert inad["dias_atraso"] == "30" and inad["valor_titulo"] == "99.9"
    assert _ler_csv(_conteudo(banco, "ref_envio_concluintes")) == []


def test_sem_chave_nao_gera(banco, monkeypatch):
    monkeypatch.setenv("ASSISTENTE_IA_REF_HASH_KEY", "")
    assert ref.gerar(["ref_envios"])["ref_envios"].startswith("erro")
    ref._job()  # só avisa
    assert ref.ler("ref_envios") is None


def test_referencia_sem_pii(banco):
    _sql(banco, """INSERT INTO bwipo_contacts (id, number, name, email_norm, phone_norm, cpf_norm, rgm_norm,
                   assigned_to_id, assigned_to_name, created_at, updated_at)
                   VALUES ('c1', 1, 'Ana', 'ana@x.com', '11988887777', '12345678909', '100', 'u1', 'Resp',
                           NOW(), NOW())""")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "gerada"}
    blob = _conteudo(banco, "ref_bwipo_contatos")
    linhas = _ler_csv(blob)
    assert len(linhas) == 1
    assert not ({"cpf", "telefone", "email"} & set(linhas[0]))
    assert {"cpf_hash", "telefone_hash", "email_hash"} <= set(linhas[0])
    for l in linhas:
        for v in l.values():
            assert not re.search(r"\d{11}", v) and "@" not in v
    assert linhas[0]["telefone_hash"] == hmac.new(CHAVE.encode(), b"11988887777", "sha256").hexdigest()


def test_negocios_so_pipeline_principal(banco):
    _sql(banco, "INSERT INTO bwipo_stages VALUES ('s1', TRUE), ('s2', FALSE)")
    _sql(banco, """INSERT INTO bwipo_deals (id, number, title, stage_id, stage_name, pipeline_name, owner_id,
                   owner_name, phone_norm, rgm_norm, created_at, updated_at) VALUES
                   ('d1', 1, 'A', 's1', 'Ganho', 'Pipeline Principal', 'u', 'Un', '11988887777', '100', NOW(), NOW()),
                   ('d2', 2, 'B', 's2', 'Novo', 'Ativações', 'u', 'Un', NULL, NULL, NOW(), NOW())""")
    assert ref.gerar(["ref_bwipo_negocios"]) == {"ref_bwipo_negocios": "gerada"}
    linhas = _ler_csv(_conteudo(banco, "ref_bwipo_negocios"))
    assert [l["numero"] for l in linhas] == ["1"] and linhas[0]["ganho"] == "true"


# ── rota ─────────────────────────────────────────────────────────────────
def _app():
    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(ai.assistente_ia_bp)
    return app


def _gw(uid):
    return {"Authorization": "Bearer " + tokens.assinar({"sub": str(uid)}, GATEWAY, aud=tokens.AUD_GATEWAY,
                                                          iss="dcz-ai", vida_s=60)}


class _Menu:
    def __init__(self, ok):
        self.ok = ok

    def pode(self, pagina):
        return self.ok and pagina == "assistente_ia"


def test_rota_referencia(banco):
    _snap(banco, "matriculados", None, [{"rgm": "100", "nome": "Ana"}])
    ref.gerar(["ref_envio_matriculados"])
    cli = _app().test_client()
    url = "/api/assistente/interno/referencias/ref_envio_matriculados"
    usuario = {"id": 10, "username": "a", "role": "viewer", "categoria": "", "kommo_user_id": None}
    assert cli.get(url).status_code == 401
    with patch.object(ai, "_usuario", return_value=usuario), patch.object(ai, "_menu", return_value=_Menu(False)):
        assert cli.get(url, headers=_gw(10)).status_code == 403
    with patch.object(ai, "_usuario", return_value=usuario), patch.object(ai, "_menu", return_value=_Menu(True)):
        assert cli.get("/api/assistente/interno/referencias/nao_existe", headers=_gw(10)).status_code == 404
        assert cli.get("/api/assistente/interno/referencias/ref_vendas", headers=_gw(10)).status_code == 404  # não gerada
        r = cli.get(url, headers=_gw(10))
        assert r.status_code == 200 and r.mimetype == "application/gzip"
        assert r.headers["X-Ref-Linhas"] == "1"
        versao = r.headers["X-Ref-Versao"]
        assert _ler_csv(r.data)[0]["rgm"] == "100"
        r2 = cli.get(url + "?versao=" + versao, headers=_gw(10))
        assert r2.status_code == 304 and not r2.data
        assert cli.get(url + "?versao=velha", headers=_gw(10)).status_code == 200


# ── revisão (03/12/2026): lista de permissão, máscara, Disparador, pipeline ──
def test_envio_so_colunas_permitidas_sem_telefone(banco):
    _snap(banco, "matriculados", None, [
        {"rgm": "100", "nome": "Ana 11 98888-7777", "cpf_digits": "12345678909", "phones_digits": ["11988887777"],
         "Whats do pai": "11977776666", "Outro": "xyz", "ciclo": "2026/2", "dt_emissao": "01/01/2026",
         "fone_cel": "11988887777"}])
    assert ref.gerar(["ref_envio_matriculados"]) == {"ref_envio_matriculados": "gerada"}
    linhas = _ler_csv(_conteudo(banco, "ref_envio_matriculados"))
    cab = set(linhas[0])
    assert {"ciclo", "dt_emissao"} <= cab
    assert not ({"phones_digits", "whats_do_pai", "outro", "fone_cel", "cpf_digits"} & cab)
    assert linhas[0]["nome"] == "Ana ***"


def test_nenhuma_celula_com_numero_longo_fora_dos_hashes(banco):
    _snap(banco, "matriculados", None, [{"rgm": "100", "nome": "Ana", "cpf": "12345678909",
                                         "phones_digits": ["11988887777"], "fone_cel": "11988887777"}])
    _sql(banco, """INSERT INTO bwipo_contacts (id, number, name, phone_norm, cpf_norm, created_at, updated_at)
                   VALUES ('c1', 1, '5511988887777', '11988887777', '12345678909', NOW(), NOW())""")
    _sql(banco, """INSERT INTO bwipo_deals (id, number, title, pipeline_name, phone_norm, created_at, updated_at)
                   VALUES ('d1', 1, 'Maria 11 98888-7777', 'Pipeline Principal', '11988887777', NOW(), NOW())""")
    ref.gerar(["ref_envio_matriculados", "ref_bwipo_contatos", "ref_bwipo_negocios"])
    for nome in ("ref_envio_matriculados", "ref_bwipo_contatos", "ref_bwipo_negocios"):
        for l in _ler_csv(_conteudo(banco, nome)):
            for k, v in l.items():
                if not k.endswith("_hash"):
                    assert not re.search(r"\d{10,13}", v), (nome, k, v)
    assert _ler_csv(_conteudo(banco, "ref_bwipo_contatos"))[0]["nome"] == "***"
    assert _ler_csv(_conteudo(banco, "ref_bwipo_negocios"))[0]["titulo"] == "Maria ***"


def test_negocios_pipeline_principal_igual_ao_dashboard(banco):
    _sql(banco, """INSERT INTO bwipo_deals (id, number, title, pipeline_name, created_at, updated_at) VALUES
                   ('d1', 1, 'A', 'PIPELINE principal ', NOW(), NOW()),
                   ('d2', 2, 'B', '', NOW(), NOW()),
                   ('d3', 3, 'C', 'Ativações', NOW(), NOW())""")
    ref.gerar(["ref_bwipo_negocios"])
    assert [l["numero"] for l in _ler_csv(_conteudo(banco, "ref_bwipo_negocios"))] == ["1", "2"]


def test_disparador_matriculados(banco, monkeypatch):
    _sql(banco, """CREATE TABLE matriculados_snapshots (id UUID PRIMARY KEY, file_name TEXT, row_count INT,
                       created_at TIMESTAMPTZ DEFAULT NOW());
                   CREATE TABLE matriculados_rows (id SERIAL PRIMARY KEY, snapshot_id UUID, data JSONB)""")
    sid = "11111111-1111-1111-1111-111111111111"
    _sql(banco, "INSERT INTO matriculados_snapshots (id, file_name, row_count) VALUES (%s, 'm.xlsx', 1)", (sid,))
    _sql(banco, "INSERT INTO matriculados_rows (snapshot_id, data) VALUES (%s, %s::jsonb)", (sid, json.dumps({
        "RGM": "50000001", "Nome": "Ana", "CPF": "123.456.789-09", "Polo": "P", "Curso": "ADM", "Ciclo": "2026/2",
        "Situação Matrícula": "EM CURSO", "Tipo Matrícula": "Novo", "Data Matrícula": "46218", "Série": "1",
        "Instituição": "UCS", "Negócio": "Grad", "Fone celular": "", "Fone Residencial": "(11) 3333-4444",
        "Email": "", "Email acadêmico": "A@UCS.com"})))
    monkeypatch.setattr(ref, "get_disparos_conn", lambda: psycopg2.connect(banco))
    assert ref.gerar(["ref_disparador_matriculados"]) == {"ref_disparador_matriculados": "gerada"}
    l = _ler_csv(_conteudo(banco, "ref_disparador_matriculados"))[0]

    def h(b):
        return hmac.new(CHAVE.encode(), b, "sha256").hexdigest()

    assert l["rgm"] == "50000001" and l["situacao"] == "EM CURSO" and l["ciclo"] == "2026/2"
    assert l["cpf_hash"] == h(b"12345678909")
    assert l["telefone_hash"] == h(b"1133334444")
    assert l["email_hash"] == h(b"a@ucs.com")
    assert l["tipo_matricula"] == "Novo" and l["serie"] == "1" and l["negocio"] == "Grad"


# ── revisão final (03/12/2026) ───────────────────────────────────────────
def test_datas_em_brt_sem_offset(banco):
    """TIMESTAMPTZ sai em hora de Brasília e sem offset (o DuckDB do serviço não lê offset sem pytz)."""
    c = psycopg2.connect(banco)
    with c.cursor() as cur:
        cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, uploaded_at) "
                    "VALUES ('matriculados', 'a.xlsx', 1, '2026-12-03 13:00:00.5+00') RETURNING id")
        sid = cur.fetchone()[0]
        cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, '{\"rgm\": \"100\"}'::jsonb)", (sid,))
        cur.execute("""INSERT INTO bwipo_deals (id, number, title, pipeline_name, created_at, updated_at) VALUES
                       ('d1', 1, 'A', 'Pipeline Principal', '2026-12-03 02:00:00+00', '2026-12-03 13:00:00+00')""")
    c.commit()
    c.close()
    assert set(ref.gerar(["ref_envios", "ref_envio_matriculados", "ref_bwipo_negocios"]).values()) == {"gerada"}
    assert _ler_csv(_conteudo(banco, "ref_envios"))[0]["enviado_em"] == "2026-12-03T10:00:00.500000"
    assert _ler_csv(_conteudo(banco, "ref_envio_matriculados"))[0]["enviado_em"] == "2026-12-03T10:00:00.500000"
    neg = _ler_csv(_conteudo(banco, "ref_bwipo_negocios"))[0]
    assert neg["criado_em"] == "2026-12-02T23:00:00" and neg["atualizado_em"] == "2026-12-03T10:00:00"
    assert ref.versao_atual("ref_envios").startswith(ref.FORMATO + ":")


def test_texto_livre_sem_email(banco):
    """Nome do contato, título do negócio e colunas extras não levam e-mail em claro."""
    assert ref.mascarar("ana@x.com") == "***@***"
    assert ref.mascarar("Ana (ana.b+1@x.com.br), tel 11 98888-7777") == "Ana (***@***), tel ***"
    assert ref.mascarar("Ana; bia@y") == "Ana; ***@***"
    _sql(banco, """INSERT INTO bwipo_contacts (id, number, name, created_at, updated_at)
                   VALUES ('c1', 1, 'ana@x.com', NOW(), NOW())""")
    _sql(banco, """INSERT INTO bwipo_deals (id, number, title, pipeline_name, created_at, updated_at)
                   VALUES ('d1', 1, 'Lead bia@y.com.br', 'Pipeline Principal', NOW(), NOW())""")
    _snap(banco, "inadimplentes", None, [{"rgm": "1", "nome": "Cai cai@z.org", "negocio": "contato: d@e.com"}])
    ref.gerar(["ref_bwipo_contatos", "ref_bwipo_negocios", "ref_envio_inadimplentes"])
    assert _ler_csv(_conteudo(banco, "ref_bwipo_contatos"))[0]["nome"] == "***@***"
    assert _ler_csv(_conteudo(banco, "ref_bwipo_negocios"))[0]["titulo"] == "Lead ***@***"
    inad = _ler_csv(_conteudo(banco, "ref_envio_inadimplentes"))[0]
    assert inad["nome"] == "Cai ***@***" and inad["negocio"] == "contato: ***@***"


# ── contrato painel → serviço ────────────────────────────────────────────
# O painel gera as referências com dados fixos e grava (ou confere) o arquivo de contrato; o teste do serviço
# (ai_service/tests/test_planilhas_ferramentas.py::test_contrato_com_o_painel) entrega esse arquivo pelo painel
# simulado e consulta no worker. Mudou a geração? Rode com ATUALIZAR_CONTRATO=1 e rode o teste do serviço.
CONTRATO = RAIZ / "ai_service" / "tests" / "fixtures" / "contrato_referencias.json"
REFS_CONTRATO = ["ref_envios", "ref_envio_matriculados", "ref_vendas", "ref_bwipo_negocios", "ref_bwipo_contatos"]


def _dados_do_contrato(alvo):
    c = psycopg2.connect(alvo)
    with c.cursor() as cur:
        cur.execute("INSERT INTO xl_snapshots (tipo, filename, row_count, uploaded_at) "
                    "VALUES ('matriculados', 'mat.xlsx', 3, '2026-12-03 13:00:00+00') RETURNING id")
        sid = cur.fetchone()[0]
        for d in (
            {"rgm": "50574191", "nome": "Ana ana@x.com", "cpf": "123.456.789-09", "situacao": "EM CURSO",
             "polo": "P1", "curso": "ADM", "ciclo": "2026/2", "fone_cel": "(11) 98888-7777", "email": "Ana@X.com"},
            {"rgm": "50574663", "nome": "Bia 11 97777-6666", "cpf_digits": "98765432100", "situacao": "EM CURSO",
             "polo": "P2", "curso": "DIR", "ciclo": "2026/2"},
            {"rgm": "00012345", "nome": "Cai", "situacao": "TRANCADO", "polo": "P1", "curso": "ADM"},
        ):
            cur.execute("INSERT INTO xl_rows (snapshot_id, data) VALUES (%s, %s::jsonb)", (sid, json.dumps(d)))
        cur.execute("""INSERT INTO bwipo_painel_base (rgm, nome, situacao, data_matricula, polo, nivel, ciclo,
                           tipo_matricula, dono_key, dono_nome, fonte, built_at)
                       VALUES ('50574191', 'Ana', 'EM CURSO', '2026-10-05', 'P1', 'GRAD', '2026/2', 'Novo', '123',
                               'Hugo', 'bwipo', '2026-12-03 13:00:00+00')""")
        cur.execute("INSERT INTO bwipo_stages VALUES ('s1', TRUE)")
        cur.execute("""INSERT INTO bwipo_deals (id, number, title, stage_id, stage_name, pipeline_name, owner_id,
                           owner_name, phone_norm, rgm_norm, created_at, updated_at)
                       VALUES ('d1', 10, 'Lead ana@x.com', 's1', 'Ganho', 'Pipeline Principal', 'b10', 'Hugo',
                               '11988887777', '50574191', '2026-12-01 02:30:00+00', '2026-12-03 13:00:00+00')""")
        cur.execute("""INSERT INTO bwipo_contacts (id, number, name, email_norm, phone_norm, assigned_to_id,
                           assigned_to_name, cpf_norm, rgm_norm, created_at, updated_at)
                       VALUES ('c1', 20, 'ana@x.com', 'ana@x.com', '11988887777', 'b10', 'Hugo', '12345678909',
                               '50574191', '2026-12-01 02:30:00+00', '2026-12-03 13:00:00+00')""")
    c.commit()
    c.close()


def test_contrato_com_o_worker(banco):
    _dados_do_contrato(banco)
    assert set(ref.gerar(REFS_CONTRATO).values()) == {"gerada"}
    atual = {}
    for nome in REFS_CONTRATO:
        versao, _, conteudo = ref.ler(nome)
        atual[nome] = {"versao": versao, "csv": gzip.decompress(conteudo).decode("utf-8")}
    for nome in ("ref_envio_matriculados", "ref_bwipo_negocios", "ref_bwipo_contatos"):   # têm *_hash
        assert atual[nome]["versao"].endswith("|" + hashlib.sha256(b"ref:" + CHAVE.encode()).hexdigest()[:8])
    if os.environ.get("ATUALIZAR_CONTRATO") == "1":
        CONTRATO.parent.mkdir(parents=True, exist_ok=True)
        CONTRATO.write_text(json.dumps(atual, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    gravado = json.loads(CONTRATO.read_text(encoding="utf-8"))
    for nome in REFS_CONTRATO:
        assert atual[nome]["csv"] == gravado[nome]["csv"], nome
        # a versão tem partes que dependem do fuso do Postgres; o que o serviço lê é o formato e a impressão da chave
        assert atual[nome]["versao"].split(":", 1)[0] == gravado[nome]["versao"].split(":", 1)[0]
        assert atual[nome]["versao"].rsplit("|", 1)[-1] == gravado[nome]["versao"].rsplit("|", 1)[-1]


class _Espiao(psycopg2.extensions.cursor):
    sqls: list[str] = []

    def execute(self, sql, params=None):
        _Espiao.sqls.append(sql if isinstance(sql, str) else sql.decode())
        return super().execute(sql, params)


def test_fonte_igual_nao_le_as_colunas(banco, monkeypatch):
    """Fonte sem mudança: só a consulta barata da versão; nada de jsonb_object_keys nem leitura das linhas."""
    _snap(banco, "matriculados", None, [{"rgm": "100", "ciclo": "2026/2"}])
    _snap(banco, "inadimplentes", None, [{"rgm": "1", "dias_atraso": "3"}])
    tudo = [f"ref_envio_{t}" for t in ref.TIPOS_ENVIO] + ["ref_envios", "ref_vendas"]
    assert set(ref.gerar(tudo).values()) == {"gerada"}
    monkeypatch.setattr(ref, "get_conn", lambda: psycopg2.connect(banco, cursor_factory=_Espiao))
    _Espiao.sqls = []
    assert set(ref.gerar(tudo).values()) == {"igual"}
    assert not any("jsonb_object_keys" in s for s in _Espiao.sqls)
    assert not any("FROM xl_rows" in s for s in _Espiao.sqls)
    _snap(banco, "matriculados", None, [{"rgm": "200", "ciclo": "2027/1"}])
    _Espiao.sqls = []
    assert ref.gerar(["ref_envio_matriculados"]) == {"ref_envio_matriculados": "gerada"}
    assert any("jsonb_object_keys" in s for s in _Espiao.sqls)


def test_disparador_igual_fecha_a_conexao(banco, monkeypatch):
    _sql(banco, """CREATE TABLE matriculados_snapshots (id UUID PRIMARY KEY, created_at TIMESTAMPTZ DEFAULT NOW());
                   CREATE TABLE matriculados_rows (id SERIAL PRIMARY KEY, snapshot_id UUID, data JSONB)""")
    _sql(banco, "INSERT INTO matriculados_snapshots (id) VALUES ('11111111-1111-1111-1111-111111111111')")
    abertas = []

    def conectar():
        c = psycopg2.connect(banco)
        abertas.append(c)
        return c

    monkeypatch.setattr(ref, "get_disparos_conn", conectar)
    assert ref.gerar(["ref_disparador_matriculados"]) == {"ref_disparador_matriculados": "gerada"}
    assert ref.gerar(["ref_disparador_matriculados"]) == {"ref_disparador_matriculados": "igual"}
    assert len(abertas) == 3 and all(c.closed for c in abertas)   # versão, leitura, versão


def test_bwipo_intervalo_minimo(banco, monkeypatch):
    _sql(banco, """INSERT INTO bwipo_contacts (id, number, name, created_at, updated_at)
                   SELECT 'c' || i, i, 'Nome ' || i, NOW(), NOW() - interval '1 day' FROM generate_series(1, 200) i""")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "gerada"}
    # edição de um card (MAX(updated_at) muda, contagem igual): cópia recente continua
    _sql(banco, "UPDATE bwipo_contacts SET name = 'Outro', updated_at = NOW() WHERE id = 'c1'")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "adiada"}
    # +1 contato em 200 (0,5%): ainda adiada
    _sql(banco, "INSERT INTO bwipo_contacts (id, number, name, updated_at) VALUES ('n1', 900, 'N', NOW())")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "adiada"}
    # +3 (2%): refaz
    _sql(banco, """INSERT INTO bwipo_contacts (id, number, name, updated_at) VALUES
                   ('n2', 901, 'N', NOW()), ('n3', 902, 'N', NOW()), ('n4', 903, 'N', NOW())""")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "gerada"}
    # passado o intervalo (aqui: 0 min), uma edição refaz
    _sql(banco, "UPDATE bwipo_contacts SET name = 'De novo', updated_at = NOW() + interval '1 s' WHERE id = 'c2'")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "adiada"}
    monkeypatch.setenv("ASSISTENTE_IA_REF_BWIPO_MIN", "0")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "gerada"}
    # troca de chave refaz na hora, mesmo com intervalo
    monkeypatch.setenv("ASSISTENTE_IA_REF_BWIPO_MIN", "30")
    _sql(banco, "UPDATE bwipo_contacts SET updated_at = NOW() + interval '2 s' WHERE id = 'c3'")
    monkeypatch.setenv("ASSISTENTE_IA_REF_HASH_KEY", "outra-chave")
    assert ref.gerar(["ref_bwipo_contatos"]) == {"ref_bwipo_contatos": "gerada"}
