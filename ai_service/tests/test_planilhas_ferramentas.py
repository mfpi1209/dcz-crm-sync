"""Análise de planilhas: ferramentas do modelo, fila API → worker, anexo gerado e cartão no contexto."""
from __future__ import annotations

import asyncio
import io
import json
import threading
import time

import openpyxl
import pytest
from conftest import cab, esperar_fim, ligar

from app import agent, executor, perm, worker
from app.llm import provider
from app.planilhas import fila
from app.planilhas import ingestao as pl
from app.tools import planilha_tools

CHAVE = b"chave-de-teste"


def _wb_bytes(wb) -> bytes:
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _xlsx_linhas(dados: int) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "Valor", "Curso"])
    for i in range(dados):
        ws.append([f"Aluno {i}", i, "Administração"])
    return _wb_bytes(wb)


def _xlsx_com_cpf(dados: int) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "CPF", "Telefone", "Curso"])
    for i in range(dados):
        ws.append([f"Aluno {i}", f"123.456.{700 + i % 100:03d}-{i % 90 + 10:02d}", f"(11) 98888-{1000 + i:04d}",
                   "Direito"])
    return _wb_bytes(wb)


async def _enviar(cliente, uid, dados, nome="alunos.xlsx"):
    r = await cliente.post("/api/anexos", files={"arquivo": (nome, dados, "application/octet-stream")},
                           headers=cab(uid))
    assert r.status_code == 200, r.text
    return r.json()["id"]


async def _conversa(cliente, uid=1) -> int:
    return (await cliente.post("/api/conversas", json={}, headers=cab(uid))).json()["id"]


async def _perguntar(cliente, cid, texto, anexos=(), uid=1) -> dict:
    r = await cliente.post(f"/api/conversas/{cid}/mensagens", json={"texto": texto, "anexos": list(anexos)},
                           headers=cab(uid))
    assert r.status_code == 200, r.text
    eventos = await esperar_fim(cliente, uid, r.json()["run_id"], timeout=60)
    assert eventos[-1][0] == "fim", eventos[-1]
    msgs = (await cliente.get(f"/api/conversas/{cid}", headers=cab(uid))).json()["mensagens"]
    return msgs[-1]


def _consultar(sql: str, exportar: bool = False) -> str:
    args = {"sql": sql}
    if exportar:
        args["exportar"] = True
    return f"[ferramenta:planilha_consultar {json.dumps(args, ensure_ascii=False)}]"


def _saida(msg: dict) -> dict:
    """Resultado da ferramenta citado pela resposta simulada."""
    texto = msg["conteudo"].split("Resultado da ferramenta: ", 1)[1]
    return json.loads(texto)


@pytest.fixture
async def pronto(cliente, ambiente, tmp_path):
    p = ambiente["painel"]
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, nome="Ana")
    p.usuario(11, kommo=111, nome="Bia")
    await ligar(cliente, attachments_enabled=True)
    cfg = ambiente["cfg"]
    cfg.planilhas_dir = str(tmp_path / "cache")
    cfg.ref_hash_key = CHAVE
    cfg.attach_max_loose = 100
    perm._cache.update(versao=None, lido_em=0.0)
    return ambiente


@pytest.fixture
async def atendente(pronto):
    parar = asyncio.Event()
    tarefa = asyncio.create_task(fila.atender(parar, asyncio.Semaphore(2)))
    yield
    parar.set()
    await asyncio.wait_for(tarefa, 10)


async def _auditoria(pool, acao):
    async with pool.acquire() as c:
        return [json.loads(r["details"]) if isinstance(r["details"], str) else r["details"]
                for r in await c.fetch("SELECT details FROM ai_audit_logs WHERE action = $1 ORDER BY id", acao)]


# ---------------------------------------------------------------- ponta a ponta
async def test_ponta_a_ponta(cliente, pronto, atendente):
    aid = await _enviar(cliente, 1, _xlsx_linhas(400))
    assert await worker.preparar_pendentes() == 1
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, "Quantas linhas? " + _consultar(
        "SELECT COUNT(*) AS n FROM planilha WHERE nome <> 'fulano12@exemplo.com' OR valor <> 12345678901"), [aid])
    saida = _saida(msg)
    assert saida["linhas"] == [[400]] and saida["colunas"] == ["n"] and saida["total"] == 1
    assert saida["tabelas_usadas"] == ["planilha (p1)"] and saida["truncado"] is False and "ms" in saida
    assert "arquivo" not in saida
    aud = await _auditoria(pronto["pool"], "planilha_consulta")
    assert len(aud) == 1
    assert aud[0]["anexos"] == [aid] and aud[0]["tabelas"] == ["planilha (p1)"] and aud[0]["exportou"] is False
    assert aud[0]["linhas"] == 1 and isinstance(aud[0]["ms"], int)
    assert "fulano12@exemplo.com" not in aud[0]["sql"] and "12345678901" not in aud[0]["sql"]
    assert "?" in aud[0]["sql"] and "COUNT(*)" in aud[0]["sql"]
    # o SQL cru também não fica no registro genérico da ferramenta
    async with pronto["pool"].acquire() as c:
        registros = [str(r["args"]) for r in await c.fetch(
            "SELECT args FROM ai_tool_executions WHERE tool_name = 'planilha_consultar'")]
    assert registros and not any("12345678901" in r for r in registros)


async def test_erro_de_sql_volta_ao_modelo(cliente, pronto, atendente):
    aid = await _enviar(cliente, 1, _xlsx_linhas(310))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT * FROM tabela_que_nao_existe"), [aid])
    erro = _saida(msg)["erro"]
    assert "tabela_que_nao_existe" in erro and "planilha" in erro and "p1" in erro
    msg = await _perguntar(cliente, cid, _consultar("DELETE FROM planilha"))
    assert "erro" in _saida(msg)


def _saida_completa(cap) -> dict:
    """Resultado inteiro da última ferramenta, como foi ao modelo (a resposta simulada corta em 4.000 caracteres)."""
    saidas = [i for i in cap.pedidos[-1].input if i.get("type") == "function_call_output"]
    return json.loads(saidas[-1]["output"])


async def test_referencias_pela_ferramenta(cliente, pronto, atendente):
    cap = _Capturador()
    provider.set_provedor(cap)
    aid = await _enviar(cliente, 1, _xlsx_linhas(310))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    await _perguntar(cliente, cid, "[ferramenta:planilha_referencias {}]", [aid])
    refs = {r["nome"]: r for r in _saida_completa(cap)["referencias"]}
    assert "ref_vendas" in refs and refs["ref_vendas"]["acesso"] is True
    assert "só aparecem para quem tem acesso total" in refs["ref_vendas"]["descricao"]
    assert any(c.startswith("rgm VARCHAR") for c in refs["ref_envio_matriculados"]["colunas"])


async def test_chave_trocada_prepara_a_planilha_de_novo(cliente, pronto, atendente):
    """Planilha pronta com `_hash` de outra chave volta a pendente no próximo uso e é refeita com a chave atual."""
    import hashlib

    pronto["cfg"].planilhas_preparo_s = 1
    aid = await _enviar(cliente, 1, _xlsx_com_cpf(305))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT count(cpf_hash) AS n FROM planilha"), [aid])
    assert _saida(msg)["linhas"] == [[305]]
    pronto["cfg"].ref_hash_key = b"chave-nova"
    msg = await _perguntar(cliente, cid, _consultar("SELECT count(cpf_hash) AS n FROM planilha"))
    assert "ainda está sendo preparada" in _saida(msg)["erro"]
    async with pronto["pool"].acquire() as c:
        assert await c.fetchval("SELECT analise FROM ai_attachments WHERE id = $1::uuid", aid) == "pendente"
    assert await worker.preparar_pendentes() == 1
    msg = await _perguntar(cliente, cid, _consultar(
        "SELECT count(*) FILTER (WHERE cpf_hash = '" + _hmac(b"chave-nova", "12345670010") + "') AS n FROM planilha"))
    assert _saida(msg)["linhas"] == [[1]]
    async with pronto["pool"].acquire() as c:
        perfil = await c.fetchval("SELECT perfil FROM ai_attachments WHERE id = $1::uuid", aid)
    perfil = json.loads(perfil) if isinstance(perfil, str) else perfil
    assert perfil["hash_chave"] == hashlib.sha256(b"ref:chave-nova").hexdigest()[:8]
    assert await worker.preparar_pendentes() == 0          # mesma chave: não refaz de novo


def _hmac(chave: bytes, texto: str) -> str:
    import hmac

    return hmac.new(chave, texto.encode(), "sha256").hexdigest()


# ---------------------------------------------------------------- quem recebe as ferramentas
async def test_ferramentas_so_com_permissao_e_planilha(cliente, pronto):
    # consultor (planilhas bloqueado), mesmo com planilha na conversa
    aid10 = await _enviar(cliente, 10, _xlsx_linhas(305))
    cid10 = await _conversa(cliente, 10)
    await _perguntar(cliente, cid10, "oi", [aid10], uid=10)
    u10 = await perm.carregar_usuario(10)
    assert "planilha_consultar" not in await executor.montar(u10, cid10)
    # admin sem planilha na conversa
    u1 = await perm.carregar_usuario(1)
    cid1 = await _conversa(cliente)
    await _perguntar(cliente, cid1, "oi")
    assert "planilha_consultar" not in await executor.montar(u1, cid1)
    # admin com planilha pequena (sem análise): continua sem
    peq = await _enviar(cliente, 1, _xlsx_linhas(20), "pequena.xlsx")
    await _perguntar(cliente, cid1, "veja", [peq])
    assert "planilha_consultar" not in await executor.montar(u1, cid1)
    # admin com planilha em análise (ainda pendente já conta)
    aid1 = await _enviar(cliente, 1, _xlsx_linhas(305))
    await _perguntar(cliente, cid1, "e esta", [aid1])
    ferramentas = await executor.montar(u1, cid1)
    assert {"planilha_consultar", "planilha_referencias"} <= set(ferramentas)
    assert ferramentas["planilha_consultar"].recurso == "planilhas"
    assert ferramentas["planilha_consultar"].rotulo_status == "Analisando a planilha"
    assert set(ferramentas["planilha_consultar"].parametros["properties"]) == {"sql", "exportar"}
    assert ferramentas["planilha_referencias"].parametros["properties"] == {}
    assert [f.nome for f in planilha_tools.ferramentas()] == ["planilha_consultar", "planilha_referencias"]


# ---------------------------------------------------------------- tempos
async def test_ainda_preparando(cliente, pronto, atendente):
    pronto["cfg"].planilhas_preparo_s = 1
    aid = await _enviar(cliente, 1, _xlsx_linhas(305))   # fica pendente: ninguém prepara
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) FROM planilha"), [aid])
    assert "ainda está sendo preparada" in _saida(msg)["erro"]


async def test_worker_fora(cliente, pronto):
    pronto["cfg"].planilhas_espera_s = 1
    aid = await _enviar(cliente, 1, _xlsx_linhas(305))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    inicio = time.monotonic()
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) FROM planilha"), [aid])
    assert "não respondeu" in _saida(msg)["erro"]
    assert time.monotonic() - inicio < 15


async def test_pedido_vencido_nao_e_atendido_e_resposta_expira(pronto, atendente):
    from app.redis_client import chave

    r = pronto["redis"]
    await r.lpush(chave("planilhas", "consultas"), json.dumps(
        {"id": "velho", "tipo": "referencias", "dados": {"user_id": 1}, "prazo": time.time() - 1}))
    await r.lpush(chave("planilhas", "consultas"), json.dumps(
        {"id": "novo", "tipo": "referencias", "dados": {"user_id": 1}, "prazo": time.time() + 30}))
    await r.lpush(chave("planilhas", "consultas"), "isto não é json")   # não derruba o atendente
    for _ in range(50):
        if await r.exists(chave("planilhas", "resp", "novo")):
            break
        await asyncio.sleep(0.1)
    assert await r.exists(chave("planilhas", "resp", "novo"))
    assert 0 < await r.ttl(chave("planilhas", "resp", "novo")) <= 120
    assert not await r.exists(chave("planilhas", "resp", "velho"))


# ---------------------------------------------------------------- exportação
async def test_exportar_vira_anexo_da_resposta(cliente, pronto, atendente):
    aid = await _enviar(cliente, 1, _xlsx_linhas(400))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT valor FROM planilha ORDER BY valor", True), [aid])
    saida = _saida(msg)
    assert saida["total"] == 400 and len(saida["linhas"]) == 200 and saida["truncado"] is True
    arquivo = saida["arquivo"]
    assert set(arquivo) == {"id", "nome"}
    assert arquivo["nome"].startswith("resultado-") and arquivo["nome"].endswith(".xlsx")
    assert len(arquivo["nome"]) == len("resultado-AAAAMMDD-HHMMSS.xlsx")
    assert msg["papel"] == "assistant"
    assert [a["id"] for a in msg["anexos"]] == [arquivo["id"]]
    assert msg["anexos"][0]["nome"] == arquivo["nome"] and msg["anexos"][0]["origem"] == "gerado"
    r = await cliente.get(f"/api/anexos/{arquivo['id']}", headers=cab(1))
    assert r.status_code == 200
    wb = openpyxl.load_workbook(io.BytesIO(r.content), read_only=True)
    linhas = list(wb.active.iter_rows(values_only=True))
    assert linhas[0] == ("valor",) and len(linhas) == 401 and linhas[-1] == (399,)
    assert (await cliente.get(f"/api/anexos/{arquivo['id']}", headers=cab(11))).status_code == 404
    async with pronto["pool"].acquire() as c:
        a = await c.fetchrow("SELECT origem, conversation_id, user_id, tipo, analise FROM ai_attachments "
                             "WHERE id = $1::uuid", arquivo["id"])
    assert dict(a) == {"origem": "gerado", "conversation_id": cid, "user_id": 1, "tipo": "arquivo",
                       "analise": None}
    aud = await _auditoria(pronto["pool"], "planilha_consulta")
    assert aud[-1]["exportou"] is True
    # o resultado gerado não conta na cota diária de envio do dono (só o que o usuário sobe)
    from app.anexos import servico
    u1 = await perm.carregar_usuario(1)
    grande = await servico.gravar_gerado(u1, cid, msg["id"], "resultado-grande.xlsx", b"0" * (2 * 1024 * 1024))
    pronto["cfg"].attach_max_mb_day = 1
    await _enviar(cliente, 1, _xlsx_linhas(5), "depois.xlsx")
    async with pronto["pool"].acquire() as c:   # controle: o mesmo volume como envio do usuário bloqueia
        await c.execute("UPDATE ai_attachments SET origem = 'usuario' WHERE id = $1::uuid", grande["id"])
    r = await cliente.post("/api/anexos", files={"arquivo": ("x.xlsx", _xlsx_linhas(5), "application/octet-stream")},
                           headers=cab(1))
    assert r.status_code == 429
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET origem = 'gerado' WHERE id = $1::uuid", grande["id"])
    pronto["cfg"].attach_max_mb_day = 100
    # o anexo gerado não liga as ferramentas sozinho nem vira tabela
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) FROM p2"))
    assert "p2" in _saida(msg)["erro"]


# ---------------------------------------------------------------- várias planilhas
async def test_duas_planilhas_p1_p2(cliente, pronto, atendente):
    a1 = await _enviar(cliente, 1, _xlsx_linhas(310), "primeira.xlsx")
    a2 = await _enviar(cliente, 1, _xlsx_linhas(320), "segunda.xlsx")
    assert await worker.preparar_pendentes() == 2
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p1"), [a1, a2])
    assert _saida(msg)["linhas"] == [[310]]
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p2"))
    assert _saida(msg)["linhas"] == [[320]]
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM planilha"))
    assert _saida(msg)["linhas"] == [[320]]
    msg = await _perguntar(cliente, cid, _consultar(
        "SELECT (SELECT COUNT(*) FROM p1) + (SELECT COUNT(*) FROM p2) AS n"))
    saida = _saida(msg)
    assert saida["linhas"] == [[630]] and saida["tabelas_usadas"] == ["p1", "p2"]
    aud = await _auditoria(pronto["pool"], "planilha_consulta")
    assert sorted(aud[-1]["anexos"]) == sorted([a1, a2])


async def test_numeracao_estavel_com_erro(cliente, pronto, atendente):
    a1 = await _enviar(cliente, 1, _xlsx_linhas(310), "primeira.xlsx")
    a2 = await _enviar(cliente, 1, _xlsx_linhas(320), "segunda.xlsx")
    assert await worker.preparar_pendentes() == 2
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET analise = 'erro', analise_erro = 'Arquivo fora do padrão.' "
                        "WHERE id = $1::uuid", a1)
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p2"), [a1, a2])
    assert _saida(msg)["linhas"] == [[320]]
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p1"))
    assert _saida(msg)["erro"] == "A planilha p1 (primeira.xlsx) não pôde ser preparada: Arquivo fora do padrão."
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM planilha"))
    assert _saida(msg)["linhas"] == [[320]] and _saida(msg)["tabelas_usadas"] == ["planilha (p2)"]


async def test_numeracao_estavel_com_vencida(cliente, pronto, atendente):
    cap = _Capturador()
    provider.set_provedor(cap)
    a1 = await _enviar(cliente, 1, _xlsx_linhas(310), "primeira.xlsx")
    a2 = await _enviar(cliente, 1, _xlsx_linhas(320), "segunda.xlsx")
    assert await worker.preparar_pendentes() == 2
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p2"), [a1, a2])
    assert _saida(msg)["linhas"] == [[320]]
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET expira_em = NOW() - interval '1 minute' WHERE id = $1::uuid", a1)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p2"))
    assert _saida(msg)["linhas"] == [[320]]                     # p2 continua sendo a segunda
    assert "Planilha para análise: segunda.xlsx → tabela p2 (320 linhas)" in _textos(cap.pedidos[-1].input)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p1"))
    assert _saida(msg)["erro"] == "A planilha p1 (primeira.xlsx) expirou ou foi apagada."
    async with pronto["pool"].acquire() as c:   # apagada: mesma mensagem, mesma numeração
        await c.execute("UPDATE ai_attachments SET expira_em = NOW() + interval '1 day', apagado_em = NOW() "
                        "WHERE id = $1::uuid", a1)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p1"))
    assert "expirou ou foi apagada" in _saida(msg)["erro"]
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM planilha"))
    assert _saida(msg)["linhas"] == [[320]]


async def test_planilha_nao_le_a_antiga_se_a_nova_esta_em_preparo(cliente, pronto, atendente):
    pronto["cfg"].planilhas_preparo_s = 1
    a1 = await _enviar(cliente, 1, _xlsx_linhas(310), "primeira.xlsx")
    await worker.preparar_pendentes()
    a2 = await _enviar(cliente, 1, _xlsx_linhas(320), "segunda.xlsx")   # fica pendente
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM planilha"), [a1, a2])
    assert _saida(msg)["erro"] == ("A planilha p2 (segunda.xlsx) ainda está sendo preparada; "
                                   "tente de novo em instantes.")
    msg = await _perguntar(cliente, cid, _consultar("SELECT COUNT(*) AS n FROM p1"))
    assert _saida(msg)["linhas"] == [[310]]


async def test_varias_abas(cliente, pronto, atendente):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Janeiro"
    ws.append(["Nome", "Valor"])
    for i in range(200):
        ws.append([f"A{i}", i])
    ws2 = wb.create_sheet("Fevereiro")
    ws2.append(["Nome", "Valor"])
    for i in range(150):
        ws2.append([f"B{i}", i])
    aid = await _enviar(cliente, 1, _wb_bytes(wb), "meses.xlsx")
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET analise = 'pendente' WHERE id = $1::uuid", aid)
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    msg = await _perguntar(cliente, cid, _consultar(
        "SELECT (SELECT COUNT(*) FROM p1_janeiro) AS j, (SELECT COUNT(*) FROM p1_fevereiro) AS f, "
        "(SELECT COUNT(*) FROM p1) AS p"), [aid])
    assert _saida(msg)["linhas"] == [[200, 150, 200]]


# ---------------------------------------------------------------- contexto do modelo
class _Capturador:
    def __init__(self):
        self.base = provider.ProvedorSimulado()
        self.pedidos = []

    async def gerar(self, p):
        self.pedidos.append(p)
        async for ev in self.base.gerar(p):
            yield ev

    async def completar(self, p):
        return await self.base.completar(p)


def _textos(entrada) -> str:
    out = []
    for i in entrada:
        c = i.get("content")
        if isinstance(c, str):
            out.append(c)
        elif isinstance(c, list):
            out += [x.get("text", "") for x in c if isinstance(x, dict)]
        if i.get("output"):
            out.append(i["output"])
    return "\n".join(out)


async def test_cartao_no_contexto(cliente, pronto):
    cap = _Capturador()
    provider.set_provedor(cap)
    aid = await _enviar(cliente, 1, _xlsx_com_cpf(320), "clientes.xlsx")
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    await _perguntar(cliente, cid, "Quantos alunos de Direito?", [aid])
    p = cap.pedidos[-1]
    texto = _textos(p.input)
    assert "Planilha para análise: clientes.xlsx → tabela p1 (320 linhas)" in texto
    assert "também `planilha`" in texto
    assert "cpf (texto, sensível" in texto and "curso (texto)" in texto and "cpf_hash" in texto
    assert "Direito" in texto
    assert "123.456.7" not in texto and "98888-1" not in texto        # nenhum CPF/telefone em claro
    assert "***" in texto
    assert "Aluno 300" not in texto                                    # nunca o texto da planilha
    assert "11. Planilhas em modo análise: responda consultando com `planilha_consultar` (nunca chute)" in \
        p.instructions
    assert "planilha_consultar" in {t["name"] for t in p.tools}


async def test_cartao_preparando_e_erro(cliente, pronto):
    cap = _Capturador()
    provider.set_provedor(cap)
    aid = await _enviar(cliente, 1, _xlsx_linhas(305), "espera.xlsx")
    cid = await _conversa(cliente)
    await _perguntar(cliente, cid, "e agora?", [aid])
    texto = _textos(cap.pedidos[-1].input)
    assert "espera.xlsx" in texto and "ainda sendo preparada" in texto and "Aluno 10" not in texto
    async with pronto["pool"].acquire() as c:
        await c.execute("UPDATE ai_attachments SET analise = 'erro', analise_erro = 'Arquivo fora do padrão.' "
                        "WHERE id = $1::uuid", aid)
    await _perguntar(cliente, cid, "e agora?")
    texto = _textos(cap.pedidos[-1].input)
    assert "Arquivo fora do padrão." in texto and "Aluno 10" not in texto


def test_cartao_mascara_exemplo_pelo_tipo():
    """CPF que perdeu zeros à esquerda (7 dígitos) escapa da máscara por valor: o tipo da coluna manda."""
    a = {"nome": "x.xlsx", "analise": "pronta", "analise_erro": None, "perfil": {"linhas": 3, "abas": [
        {"aba": "Sheet", "slug": "sheet", "linhas": 3, "colunas": [
            {"nome": "cpf", "original": "CPF", "tipo": "texto", "sensivel": "cpf",
             "exemplos": ["1234567", "***.456.789-**"]},
            {"nome": "fone", "original": "Fone", "tipo": "texto", "sensivel": "telefone",
             "exemplos": ["(**) *****-7777", "987654"]},
            {"nome": "curso", "original": "Curso", "tipo": "texto", "sensivel": None, "exemplos": ["Direito"]}]}]}}
    cartao = agent.cartao_planilha(a, 1, True)
    assert "1234567" not in cartao and "***.012.345-**" in cartao
    assert "***.456.789-**" in cartao and "(**) *****-7777" in cartao   # já mascarado: não é remascarado
    assert "987654" not in cartao and '"Direito"' in cartao


def test_regra_11_verbatim():
    assert ("11. Planilhas em modo análise: responda consultando com `planilha_consultar` (nunca chute); diga quais "
            "tabelas usou; 'não encontrado' vale só para as tabelas consultadas — se `planilha_referencias` mostrar "
            "uma referência sem acesso, diga isso; para cruzar CPF, telefone ou e-mail use as colunas `_hash`; "
            "ofereça `exportar` quando o resultado passar de 200 linhas.") in agent.REGRAS_FIXAS


def test_sql_para_auditoria():
    s = planilha_tools.sql_para_auditoria(
        "SELECT * FROM p1 WHERE cpf = '123.456.789-09' OR fone = '(11) 98888-7777' OR email = 'Ana.B@x.com.br' "
        "OR rgm = '50574191' OR n > 12345 LIMIT 10")
    assert "123.456.789-09" not in s and "98888-7777" not in s and "Ana.B@x.com.br" not in s
    assert "50574191" not in s
    assert "12345" in s and "LIMIT 10" in s and "FROM p1" in s


def test_preparo_espera_quem_esta_lendo(tmp_path):
    """Corrida da revisão da Task 2: a troca do diretório espera a leitura em andamento (mesma tranca)."""
    from app.config import Config, get_config, set_config

    antes = get_config()
    cfg = Config()
    cfg.planilhas_dir = str(tmp_path)
    set_config(cfg)
    try:
        aid = "00000000-0000-0000-0000-00000000abcd"
        pl.preparar_em_cache(aid, "a.xlsx", _xlsx_linhas(5))
        terminou = threading.Event()

        def preparar_de_novo():
            pl.preparar_em_cache(aid, "a.xlsx", _xlsx_linhas(7))
            terminou.set()

        with pl.tranca_disco(aid):
            t = threading.Thread(target=preparar_de_novo)
            t.start()
            time.sleep(1.0)
            assert not terminou.is_set()          # ainda esperando a leitura soltar a tranca
            assert list(pl.dir_anexo(aid).glob("*.parquet"))
        t.join(30)
        assert terminou.is_set()
    finally:
        set_config(antes)


# ---------------------------------------------------------------- revisão final: testes que faltavam
def _xlsx_rgms(rgms) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["RGM", "Nome", "Curso"])
    for i, r in enumerate(rgms):
        ws.append([r, f"Aluno {i}", "ADM"])      # RGM numérico, como vem do Excel
    return _wb_bytes(wb)


def _gz_csv(texto: str) -> bytes:
    import gzip

    return gzip.compress(texto.encode("utf-8"))


async def test_ja_subiu_contra_ref_envio_matriculados(cliente, pronto, atendente):
    """"Esta planilha já subiu?": a mesma lista bate 100% com o último envio; outra lista, 0%."""
    rgms = [50570000 + i for i in range(310)]
    pronto["painel"].referencias["ref_envio_matriculados"] = ("f2:1|x", _gz_csv(
        "envio_id,nivel,enviado_em,rgm,nome\n" + "".join(f"1,,2026-12-03T10:00:00,{r},A\n" for r in rgms)))
    a1 = await _enviar(cliente, 1, _xlsx_rgms(rgms), "mesma.xlsx")
    a2 = await _enviar(cliente, 1, _xlsx_rgms([60570000 + i for i in range(305)]), "outra.xlsx")
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)
    sql = ("SELECT count(*) AS total, count(*) FILTER (WHERE rgm IN (SELECT rgm FROM ref_envio_matriculados)) "
           "AS no_painel FROM {t}")
    msg = await _perguntar(cliente, cid, _consultar(sql.format(t="p1")), [a1, a2])
    saida = _saida(msg)
    assert saida["linhas"] == [[310, 310]] and saida["tabelas_usadas"] == ["p1", "ref_envio_matriculados"]
    msg = await _perguntar(cliente, cid, _consultar(sql.format(t="p2")))
    assert _saida(msg)["linhas"] == [[305, 0]]
    msg = await _perguntar(cliente, cid, _consultar(
        "SELECT count(*) AS n FROM p2 WHERE rgm NOT IN (SELECT rgm FROM ref_envio_matriculados)"))
    assert _saida(msg)["linhas"] == [[305]]


async def test_contrato_com_o_painel(cliente, pronto, atendente):
    """Referências geradas pelo código do painel (tests/test_assistente_referencias.py::test_contrato_com_o_worker,
    gravadas em fixtures/contrato_referencias.json), entregues pelo painel simulado e consultadas no worker."""
    from pathlib import Path

    contrato = json.loads((Path(__file__).parent / "fixtures" / "contrato_referencias.json").read_text("utf-8"))
    for nome, ref in contrato.items():
        pronto["painel"].referencias[nome] = (ref["versao"], _gz_csv(ref["csv"]))
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["RGM", "CPF", "Telefone", "Email"])
    ws.append([50574191, "123.456.789-09", "11988887777", "ana@x.com"])
    for i in range(305):
        ws.append([60000000 + i, f"{i:011d}", f"1190000{i:04d}", f"x{i}@y.com"])
    aid = await _enviar(cliente, 1, _wb_bytes(wb), "contrato.xlsx")
    await worker.preparar_pendentes()
    cid = await _conversa(cliente)

    async def um(sql, anexos=()):
        saida = _saida(await _perguntar(cliente, cid, _consultar(sql), anexos))
        assert "erro" not in saida, saida
        return saida["linhas"]

    # cruzamentos: rgm (texto dos dois lados) e os três hashes (mesma chave e mesma normalização)
    assert await um(
        "SELECT (SELECT count(*) FROM planilha WHERE rgm IN (SELECT rgm FROM ref_envio_matriculados)) AS rgm, "
        "(SELECT count(*) FROM planilha p JOIN ref_bwipo_contatos c ON p.cpf_hash = c.cpf_hash) AS por_cpf, "
        "(SELECT count(*) FROM planilha p JOIN ref_envio_matriculados e "
        " ON p.email_hash = e.email_hash AND p.telefone_hash = e.telefone_hash) AS email_tel, "
        "(SELECT count(*) FROM planilha p JOIN ref_bwipo_negocios n ON p.telefone_hash = n.telefone_hash "
        " AND n.ganho) AS negocio", [aid]) == [[1, 1, 1, 1]]
    # datas em Brasília, sem offset; tipos do catálogo
    assert await um(
        "SELECT (SELECT max(enviado_em) FROM ref_envios) AS m, (SELECT max(enviado_em)::DATE FROM ref_envios) AS d, "
        "(SELECT criado_em FROM ref_bwipo_contatos) AS c, (SELECT data_matricula FROM ref_vendas) AS dm, "
        "(SELECT typeof(data_matricula) FROM ref_vendas) AS t, (SELECT dono_key FROM ref_vendas) AS k") == [
        ["2026-12-03T10:00:00", "2026-12-03", "2026-11-30T23:30:00", "2026-10-05", "DATE", "123"]]
    linhas = await um("SELECT * FROM ref_envio_matriculados ORDER BY rgm")
    assert linhas[0] == ["1", None, "2026-12-03T10:00:00", "00012345", "Cai", "TRANCADO", "P1", "ADM", None, None,
                         None, None]
    assert [x[3] for x in linhas] == ["00012345", "50574191", "50574663"]
    assert linhas[1][4] == "Ana ***@***" and linhas[2][4] == "Bia ***"
    assert await um("SELECT nome FROM ref_bwipo_contatos UNION ALL SELECT titulo FROM ref_bwipo_negocios") == [
        ["***@***"], ["Lead ***@***"]]


async def test_supervisor_baixa_o_resultado_gerado(cliente, pronto, atendente):
    p = pronto["painel"]
    p.usuario(20, categoria="Supervisor Comercial", kommo=120, nome="Coord")
    p.equipes["Equipe A"] = [10, 11, 20]
    async with pronto["pool"].acquire() as c:
        await c.execute("INSERT INTO ai_user_teams (user_id, equipe) VALUES (20, 'Equipe A')")
        await c.execute("INSERT INTO ai_user_permissions (user_id, recurso, nivel) VALUES (10, 'planilhas', 'proprio')")
    await perm.invalidar()
    aid = await _enviar(cliente, 10, _xlsx_linhas(310))
    await worker.preparar_pendentes()
    cid = await _conversa(cliente, 10)
    msg = await _perguntar(cliente, cid, _consultar("SELECT valor FROM planilha ORDER BY valor", True), [aid], uid=10)
    arquivo = _saida(msg)["arquivo"]
    r = await cliente.get(f"/api/anexos/{arquivo['id']}", headers=cab(20))
    assert r.status_code == 200
    linhas = list(openpyxl.load_workbook(io.BytesIO(r.content), read_only=True).active.iter_rows(values_only=True))
    assert linhas[0] == ("valor",) and len(linhas) == 311
    assert (await cliente.get(f"/api/anexos/{arquivo['id']}", headers=cab(11))).status_code == 404
    aud = await _auditoria(pronto["pool"], "anexo_baixado")
    assert aud and aud[-1]["dono"] == 10


async def test_worker_recusa_conversa_de_outro_usuario(cliente, pronto, atendente):
    from app.planilhas.consulta import ErroConsulta

    aid = await _enviar(cliente, 10, _xlsx_linhas(305))
    await worker.preparar_pendentes()
    cid10 = await _conversa(cliente, 10)
    await _perguntar(cliente, cid10, "oi", [aid], uid=10)
    # o admin (acesso total) pede, direto na fila, uma consulta na conversa do consultor: recusada
    with pytest.raises(ErroConsulta, match="Conversa não encontrada"):
        await fila.pedir("consultar", {"user_id": 1, "conversation_id": cid10, "message_id": 1,
                                       "sql": "SELECT count(*) FROM planilha"}, 10)
    cid1 = await _conversa(cliente)
    with pytest.raises(ErroConsulta, match="Conversa não encontrada"):   # e o consultor, na do admin
        async with pronto["pool"].acquire() as c:
            await c.execute("INSERT INTO ai_user_permissions (user_id, recurso, nivel) "
                            "VALUES (10, 'planilhas', 'proprio')")
        await perm.invalidar()
        await fila.pedir("consultar", {"user_id": 10, "conversation_id": cid1, "message_id": 1,
                                       "sql": "SELECT count(*) FROM planilha"}, 10)
