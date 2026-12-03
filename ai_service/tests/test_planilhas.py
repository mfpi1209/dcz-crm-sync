"""Análise de planilhas grandes: preparo no worker (perfil + Parquet), estado e limpeza."""
from __future__ import annotations

import hashlib
import hmac
import io
import shutil
from datetime import datetime

import duckdb
import openpyxl
import pytest
from conftest import cab, ligar

from app import perm, worker
from app.knowledge.extract import ConteudoInvalido
from app.planilhas import ingestao as pl
from app.planilhas import normalizar as nz

CHAVE = b"chave-de-teste"


# ---------------------------------------------------------------- normalizar (unidade)
def test_nome_coluna():
    usados: set[str] = set()
    assert nz.nome_coluna("Nome", usados) == "nome"
    assert nz.nome_coluna("Nome", usados) == "nome_2"
    assert nz.nome_coluna("Nome", usados) == "nome_3"
    assert nz.nome_coluna("", usados) == "coluna_4"
    assert nz.nome_coluna("Data Matrícula", usados) == "data_matricula"
    assert nz.nome_coluna("  Situação  Matrícula!! ", usados) == "situacao_matricula"
    assert nz.nome_coluna("2025 Total", usados) == "c_2025_total"


@pytest.mark.parametrize("nome,tipo", [
    ("cpf", "cpf"), ("cpf_aluno", "cpf"), ("rg", "rg"), ("rg_aluno", "rg"), ("numero_rg", "rg"),
    ("rgm", None), ("fone_celular", "telefone"), ("telefone", "telefone"), ("whatsapp", "telefone"),
    ("email", "email"), ("email_academico", "email"), ("e_mail", "email"),
    ("endereco", "endereco"), ("logradouro", "endereco"), ("cep", "endereco"),
    ("data_nascimento", "nascimento"), ("nascimento", "nascimento"),
    ("bairro", None), ("cidade", None), ("nome", None), ("curso", None), ("negocio", None),
])
def test_coluna_sensivel(nome, tipo):
    assert nz.coluna_sensivel(nome) == tipo


def test_hash_pii_vetores_do_painel():
    def h(txt):
        return hmac.new(b"k", txt.encode(), "sha256").hexdigest()
    assert nz.hash_pii("cpf", "123.456.789-09", b"k") == h("12345678909")
    assert nz.hash_pii("cpf", 1234567890, b"k") == h("01234567890")
    assert nz.hash_pii("telefone", "+55 (11) 98888-7777", b"k") == h("11988887777")
    assert nz.hash_pii("telefone", "5511988887777", b"k") == h("11988887777")
    assert nz.hash_pii("telefone", "551188887777", b"k") == h("1188887777")
    assert nz.hash_pii("email", " A@B.COM ", b"k") == h("a@b.com")
    assert nz.hash_pii("cpf", "", b"k") is None
    assert nz.hash_pii("cpf", None, b"k") is None
    assert nz.hash_pii("email", "   ", b"k") is None


def test_mascarar():
    assert nz.mascarar("123.456.789-09") == "***.456.789-**"
    assert nz.mascarar("(11) 98888-7777") == "(**) *****-7777"
    assert nz.mascarar("ana@exemplo.com.br") == "a***@exemplo.com.br"
    assert nz.mascarar("1234567", "rg") == "****"
    assert nz.mascarar("Rua das Flores, 10", "endereco") == "****"
    # dentro de texto
    t = nz.mascarar("Contato ana@exemplo.com ou 11988887777, CPF 123.456.789-09.")
    assert "ana@exemplo.com" not in t and "11988887777" not in t and "123.456.789-09" not in t
    assert "a***@exemplo.com" in t and "***.456.789-**" in t and "7777" in t
    # números
    assert nz.mascarar(12345678909) == "***.456.789-**"          # CPF válido sem formatação
    assert nz.mascarar(11988887777) == "(**) *****-7777"          # 11 dígitos que não é CPF
    assert nz.mascarar(1234567890.0) == "(**) ****-7890"          # 10 dígitos
    assert nz.mascarar(1234567890, "cpf") == "***.345.678-**"     # o tipo da coluna manda (01234567890)
    assert nz.mascarar(150) == 150 and nz.mascarar(2.5) == 2.5 and nz.mascarar(None) is None
    assert nz.mascarar("Administração") == "Administração"
    assert nz.mascarar("2024-01-15") == "2024-01-15"


def test_mascarar_varios_emails_na_celula():
    """Coluna de e-mail com mais de um endereço: todos mascarados; o que não for e-mail válido com @ vira ****."""
    assert nz.mascarar("ana@x.com; beatriz.silva@gmail.com", "email") == "a***@x.com; b***@gmail.com"
    assert nz.mascarar("ana@x.com,bia@y.com.br / c@z.org", "email") == "a***@x.com,b***@y.com.br / c***@z.org"
    assert nz.mascarar(" ana@x.com ", "email") == " a***@x.com "
    for cru in ("ana@x.com; beatriz@localhost", "mailto:ana@x.com", "<ana@x.com>; joão.sá@x.com"):
        m = nz.mascarar(cru, "email")
        assert "ana@x" not in m and "beatriz@" not in m and "joão.sá@" not in m, m
    assert nz.mascarar("sem email", "email") == "****"


def test_perfil_guarda_a_impressao_da_chave(tmp_path):
    p = pl.preparar_planilha("alunos.xlsx", _xlsx_complexo(3), tmp_path / "a", CHAVE)
    assert p["hash_chave"] == hashlib.sha256(b"ref:" + CHAVE).hexdigest()[:8]
    p = pl.preparar_planilha("alunos.xlsx", _xlsx_complexo(3), tmp_path / "b", b"")
    assert p["hash_chave"] == "" and "cpf_hash" not in _perfil_aba(p)[1]


def test_perfil_mascara_todos_os_emails(tmp_path):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "Email"])
    for i in range(3):
        ws.append([f"Aluno {i}", f"ana{i}@x.com; beatriz.silva{i}@gmail.com"])
    perfil = pl.preparar_planilha("e.xlsx", _wb_bytes(wb), tmp_path, CHAVE)
    ex = _perfil_aba(perfil)[1]["email"]["exemplos"]
    assert ex and all("beatriz" not in e and e.count("***@") == 2 for e in ex), ex


# ---------------------------------------------------------------- ingestão (unidade)
def _wb_bytes(wb) -> bytes:
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _xlsx_complexo(n=10) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Export"
    ws.append(["Relatório de matriculados"])           # título (1 célula)
    ws.append([])                                      # linha vazia
    ws.append(["Nome", "Nome", "", "Data Matrícula", "CPF", "Fone celular", "RGM", "Valor"])
    for i in range(n):
        # três formas de data na mesma coluna: datetime, dd/mm/aaaa e número serial do Excel
        data = [datetime(2026, 3, 1 + (i % 20)), f"{1 + (i % 20):02d}/04/2026", 46000 + i][i % 3]
        ws.append([f"Aluno {i}", f"Aluno {i}", "x", data, 1234567890 + i,
                   5511988880000 + i, 50574000 + i, i * 1.5])
    return _wb_bytes(wb)


def _perfil_aba(perfil, i=0):
    return perfil["abas"][i], {c["nome"]: c for c in perfil["abas"][i]["colunas"]}


def test_preparar_perfil_e_parquet(tmp_path):
    perfil = pl.preparar_planilha("alunos.xlsx", _xlsx_complexo(10), tmp_path, CHAVE)
    aba, cols = _perfil_aba(perfil)
    assert perfil["linhas"] == 10 and aba["linhas"] == 10 and len(perfil["abas"]) == 1
    for nome in ("nome", "nome_2", "coluna_3", "data_matricula", "cpf", "cpf_hash", "fone_celular",
                 "fone_celular_hash", "rgm", "valor"):
        assert nome in cols, nome
    assert cols["data_matricula"]["tipo"] == "data"
    assert cols["valor"]["tipo"] == "numero"
    assert cols["rgm"]["tipo"] == "texto" and cols["cpf"]["tipo"] == "texto"
    assert cols["cpf"]["sensivel"] == "cpf" and cols["fone_celular"]["sensivel"] == "telefone"
    assert cols["nome"]["sensivel"] is None
    ex = cols["cpf"]["exemplos"]
    assert ex and len(ex) <= 5 and all("***" in e and e.endswith("-**") for e in ex)
    assert not any("01234567890" in str(e) for e in ex)
    assert all("*" in e for e in cols["fone_celular"]["exemplos"])
    # Parquet legível pelo DuckDB
    arq = tmp_path / f"{aba['slug']}.parquet"
    assert arq.exists()
    con = duckdb.connect()
    assert con.execute("SELECT count(*) FROM read_parquet(?)", [str(arq)]).fetchone()[0] == 10
    dados = con.execute(
        "SELECT cpf, cpf_hash, rgm, data_matricula FROM read_parquet(?) ORDER BY rgm", [str(arq)]).fetchall()
    # CPF vira texto com zero à esquerda (1234567890 -> 01234567890) e o hash bate com a regra do painel
    assert dados[0][0] == "01234567890"
    assert dados[0][1] == hmac.new(CHAVE, b"01234567890", "sha256").hexdigest()
    assert dados[0][2] == "50574000"
    # datas: serial do Excel e dd/mm/aaaa convertidos, sem nulos
    datas = {str(r[3]) for r in dados}
    assert "2026-03-01" in datas and "2026-04-02" in datas and None not in {r[3] for r in dados}
    con.close()


def test_csv_e_varias_abas(tmp_path):
    csv = "﻿Nome;Curso;Valor\nAna;Direito;1.234,50\nBia;Pedagogia;10\nCarla;Direito;3\n".encode("utf-8")
    perfil = pl.preparar_planilha("lista.csv", csv, tmp_path / "a", CHAVE)
    aba, cols = _perfil_aba(perfil)
    assert len(perfil["abas"]) == 1 and aba["linhas"] == 3
    assert list(cols) == ["nome", "curso", "valor"]
    assert cols["valor"]["tipo"] == "numero"
    con = duckdb.connect()
    soma = con.execute("SELECT sum(valor) FROM read_parquet(?)",
                       [str(tmp_path / "a" / f"{aba['slug']}.parquet")]).fetchone()[0]
    assert soma == pytest.approx(1247.5)
    con.close()

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Janeiro"
    ws.append(["Nome", "Valor"])
    ws.append(["Ana", 1])
    ws.append(["Bia", 2])
    ws2 = wb.create_sheet("Fevereiro")
    ws2.append(["Nome", "Valor"])
    ws2.append(["Carla", 3])
    perfil = pl.preparar_planilha("meses.xlsx", _wb_bytes(wb), tmp_path / "b", CHAVE)
    assert [a["aba"] for a in perfil["abas"]] == ["Janeiro", "Fevereiro"]
    assert [a["slug"] for a in perfil["abas"]] == ["janeiro", "fevereiro"]
    assert perfil["linhas"] == 3
    assert (tmp_path / "b" / "janeiro.parquet").exists() and (tmp_path / "b" / "fevereiro.parquet").exists()


@pytest.fixture
def cfg_solta():
    from app.config import Config, get_config, set_config
    antes = get_config()
    cfg = Config()
    set_config(cfg)
    yield cfg
    set_config(antes)


def test_limite_de_linhas(tmp_path, cfg_solta):
    cfg_solta.planilhas_max_linhas = 5
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "Valor"])
    for i in range(6):
        ws.append([f"A{i}", i])
    with pytest.raises(ConteudoInvalido, match="Planilha grande demais para análise"):
        pl.preparar_planilha("x.xlsx", _wb_bytes(wb), tmp_path, CHAVE)


def test_arquivo_corrompido(tmp_path):
    with pytest.raises(ConteudoInvalido):
        pl.preparar_planilha("x.xlsx", b"PK\x03\x04lixo", tmp_path, CHAVE)


# ---------------------------------------------------------------- upload, estado, worker (integração)
def _usuarios(p):
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, nome="Ana")
    p.usuario(11, kommo=111, nome="Bia")


def _xlsx_linhas(dados: int) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "Valor", "Curso"])
    for i in range(dados):
        ws.append([f"Aluno {i}", i, "Administração"])
    return _wb_bytes(wb)


async def _enviar(cliente, uid, dados, nome="alunos.xlsx"):
    return await cliente.post("/api/anexos", files={"arquivo": (nome, dados, "application/octet-stream")},
                              headers=cab(uid))


@pytest.fixture
async def pronto(cliente, ambiente, tmp_path):
    _usuarios(ambiente["painel"])
    await ligar(cliente, attachments_enabled=True)
    ambiente["cfg"].planilhas_dir = str(tmp_path / "cache")
    ambiente["cfg"].ref_hash_key = CHAVE
    ambiente["cfg"].attach_max_loose = 100
    perm._cache.update(versao=None, lido_em=0.0)
    return ambiente


async def test_upload_grande_entra_em_analise(cliente, pronto):
    r = await _enviar(cliente, 10, _xlsx_linhas(301))
    assert r.status_code == 200, r.text
    assert r.json()["analise"] == "pendente"
    r2 = await _enviar(cliente, 10, _xlsx_linhas(300), "pequena.xlsx")
    assert r2.status_code == 200 and r2.json()["analise"] is None
    r3 = await _enviar(cliente, 10, b"a,b\n1,2\n", "mini.csv")
    assert r3.json()["analise"] is None
    async with pronto["pool"].acquire() as c:
        estados = {x["nome"]: x["analise"] for x in await c.fetch("SELECT nome, analise FROM ai_attachments")}
    assert estados == {"alunos.xlsx": "pendente", "pequena.xlsx": None, "mini.csv": None}
    # a fila do Redis foi avisada depois do commit
    from app.redis_client import chave
    assert await pronto["redis"].llen(chave("planilhas", "preparar")) == 1


async def test_imagem_nao_entra_em_analise(cliente, pronto):
    from PIL import Image
    buf = io.BytesIO()
    Image.new("RGB", (10, 10)).save(buf, "PNG")
    r = await _enviar(cliente, 10, buf.getvalue(), "f.png")
    assert r.status_code == 200 and r.json()["analise"] is None


async def test_worker_marca_pronta_e_erro(cliente, pronto):
    bom = (await _enviar(cliente, 10, _xlsx_linhas(400))).json()["id"]
    assert await worker.preparar_pendentes() == 1
    async with pronto["pool"].acquire() as c:
        r = await c.fetchrow(
            "SELECT analise, perfil, analise_erro, conteudo_hash FROM ai_attachments WHERE id=$1::uuid", bom)
    assert r["analise"] == "pronta" and r["analise_erro"] is None
    assert r["perfil"]["linhas"] == 400 and r["perfil"]["abas"][0]["colunas"][0]["nome"] == "nome"
    assert r["conteudo_hash"]
    assert (pl.dir_anexo(bom) / f"{r['perfil']['abas'][0]['slug']}.parquet").exists()

    # arquivo corrompido: linha pendente com bytes ruins
    async with pronto["pool"].acquire() as c, c.transaction():
        ruim = await c.fetchval(
            """INSERT INTO ai_attachments (user_id, tipo, nome, formato, expira_em, analise)
               VALUES (10, 'arquivo', 'ruim.xlsx', 'planilha', NOW() + interval '1 day', 'pendente') RETURNING id""")
        await c.execute("INSERT INTO ai_attachment_blobs (attachment_id, original) VALUES ($1, $2)",
                        ruim, b"PK\x03\x04isto nao e uma planilha")
    assert await worker.preparar_pendentes() == 1
    async with pronto["pool"].acquire() as c:
        r = await c.fetchrow("SELECT analise, analise_erro, perfil FROM ai_attachments WHERE id=$1", ruim)
    assert r["analise"] == "erro" and r["perfil"] is None
    assert r["analise_erro"] and any(p in r["analise_erro"].lower() for p in ("planilha", "arquivo", "corrompido"))


async def test_worker_recupera_preparando_preso(cliente, pronto):
    aid = (await _enviar(cliente, 10, _xlsx_linhas(320))).json()["id"]
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET analise='preparando', analise_em=NOW() - interval '11 minutes' "
                        "WHERE id=$1::uuid", aid)
    assert await worker.preparar_pendentes() == 1
    async with pronto["pool"].acquire() as c:
        assert await c.fetchval("SELECT analise FROM ai_attachments WHERE id=$1::uuid", aid) == "pronta"
    # preparando recente não é tocado
    aid2 = (await _enviar(cliente, 10, _xlsx_linhas(320), "b.xlsx")).json()["id"]
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET analise='preparando', analise_em=NOW() WHERE id=$1::uuid", aid2)
    assert await worker.preparar_pendentes() == 0


async def test_parquet_refeito(cliente, pronto):
    aid = (await _enviar(cliente, 10, _xlsx_linhas(350))).json()["id"]
    await worker.preparar_pendentes()
    d = pl.dir_anexo(aid)
    assert d.exists()
    shutil.rmtree(d)
    assert not d.exists()
    refeito = await pl.garantir_parquet(aid)
    assert refeito == d and list(d.glob("*.parquet"))
    con = duckdb.connect()
    assert con.execute("SELECT count(*) FROM read_parquet(?)", [str(next(d.glob("*.parquet")))]).fetchone()[0] == 350
    con.close()
    # já existente: não refaz
    antes = next(d.glob("*.parquet")).stat().st_mtime_ns
    await pl.garantir_parquet(aid)
    assert next(d.glob("*.parquet")).stat().st_mtime_ns == antes


async def test_estado_visibilidade(cliente, pronto):
    aid = (await _enviar(cliente, 10, _xlsx_linhas(310))).json()["id"]
    r = await cliente.get(f"/api/anexos/{aid}/estado", headers=cab(10))
    assert r.status_code == 200 and r.json() == {"analise": "pendente", "linhas": 311, "erro": None}
    await worker.preparar_pendentes()
    r = await cliente.get(f"/api/anexos/{aid}/estado", headers=cab(10))
    assert r.json()["analise"] == "pronta" and r.json()["linhas"] == 310
    assert (await cliente.get(f"/api/anexos/{aid}/estado", headers=cab(11))).status_code == 404
    assert (await cliente.get("/api/anexos/nao-e-uuid/estado", headers=cab(10))).status_code == 404
    peq = (await _enviar(cliente, 10, _xlsx_linhas(5), "p.xlsx")).json()["id"]
    r = await cliente.get(f"/api/anexos/{peq}/estado", headers=cab(10))
    assert r.json()["analise"] is None and r.json()["erro"] is None


async def test_apagar_anexo_apaga_cache(cliente, pronto):
    from app.anexos import servico
    aid = (await _enviar(cliente, 10, _xlsx_linhas(305))).json()["id"]
    await worker.preparar_pendentes()
    assert pl.dir_anexo(aid).exists()
    async with pronto["pool"].acquire() as c, c.transaction():
        await servico.expirar(c, aid)
    assert not pl.dir_anexo(aid).exists()
    # o dono apagando o solto também limpa
    aid2 = (await _enviar(cliente, 10, _xlsx_linhas(305), "o.xlsx")).json()["id"]
    await worker.preparar_pendentes()
    assert pl.dir_anexo(aid2).exists()
    assert (await cliente.delete(f"/api/anexos/{aid2}", headers=cab(10))).status_code == 200
    assert not pl.dir_anexo(aid2).exists()


async def test_limpar_anexos_soltos_apaga_cache(cliente, pronto):
    aid = (await _enviar(cliente, 10, _xlsx_linhas(305))).json()["id"]
    await worker.preparar_pendentes()
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET criado_em = NOW() - interval '30 hours' WHERE id=$1::uuid", aid)
    await worker.limpar_anexos()
    assert not pl.dir_anexo(aid).exists()


async def test_cache_orfao_e_limpo(cliente, pronto):
    """O dono apaga pela API (outro processo): a sobra no disco do worker some na limpeza."""
    aid = (await _enviar(cliente, 10, _xlsx_linhas(305))).json()["id"]
    await worker.preparar_pendentes()
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET apagado_em = NOW() WHERE id=$1::uuid", aid)
    assert pl.dir_anexo(aid).exists()
    assert await worker.limpar_cache_orfao() == 1
    assert not pl.dir_anexo(aid).exists()


async def test_ciclo_acordado_pela_fila_e_sobrevive_a_erro(cliente, pronto, monkeypatch):
    import asyncio

    aid = (await _enviar(cliente, 10, _xlsx_linhas(330))).json()["id"]
    chamadas = {"n": 0}
    original = worker.preparar_pendentes

    async def instavel():
        chamadas["n"] += 1
        if chamadas["n"] == 1:
            raise RuntimeError("falha passageira")
        return await original()

    monkeypatch.setattr(worker, "preparar_pendentes", instavel)
    parar = asyncio.Event()
    tarefa = asyncio.create_task(worker.ciclo_planilhas(parar))
    try:
        for _ in range(100):
            async with pronto["pool"].acquire() as c:
                if await c.fetchval("SELECT analise FROM ai_attachments WHERE id=$1::uuid", aid) == "pronta":
                    break
            await asyncio.sleep(0.2)
            if chamadas["n"] == 1:
                await pronto["redis"].lpush("dczai:planilhas:preparar", aid)  # acorda de novo
    finally:
        parar.set()
        await asyncio.wait_for(tarefa, 10)
    assert chamadas["n"] >= 2
    async with pronto["pool"].acquire() as c:
        assert await c.fetchval("SELECT analise FROM ai_attachments WHERE id=$1::uuid", aid) == "pronta"
