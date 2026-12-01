"""Infraestrutura: migrations em paralelo, tokens, redação de segredos, criptografia, SSRF e cliente MCP."""
from __future__ import annotations

import asyncio
import json
import logging

import asyncpg
import httpx
import pytest

from conftest import SEGREDO_TOKEN


async def test_migrations_em_paralelo_num_banco_novo(dsn_base):
    """Dois processos subindo juntos (2 workers do uvicorn) não podem quebrar o boot."""
    c = await asyncpg.connect(dsn_base)
    await c.execute("DROP DATABASE IF EXISTS dczai_migra")
    await c.execute("CREATE DATABASE dczai_migra")
    await c.close()
    alvo = dsn_base.rsplit("/", 1)[0] + "/dczai_migra"
    from app import db

    conns = [await asyncpg.connect(alvo) for _ in range(3)]
    try:
        res = await asyncio.gather(*(db.migrar(cn) for cn in conns))
        aplicadas = sorted(v for r in res for v in r)
        assert aplicadas.count("001_base") == 1
        assert await db.migrar(conns[0]) == []  # de novo: nada a fazer
    finally:
        for cn in conns:
            await cn.close()


def test_token_recusa_adulterado_e_longo():
    from app.security import tokens

    t = tokens.assinar({"sub": "1"}, SEGREDO_TOKEN, aud=tokens.AUD_SERVICO, iss="painel", vida_s=60)
    cab, corpo, sig = t.split(".")
    import base64

    falso = base64.urlsafe_b64encode(json.dumps({"sub": "2", "aud": "dcz-ai", "iss": "painel", "iat": 1,
                                                 "exp": 9999999999}).encode()).rstrip(b"=").decode()
    with pytest.raises(tokens.TokenInvalido):
        tokens.verificar(f"{cab}.{falso}.{sig}", SEGREDO_TOKEN, aud=tokens.AUD_SERVICO)
    with pytest.raises(ValueError):
        tokens.assinar({"sub": "1"}, "curto", aud="x", iss="y", vida_s=60)


def test_redacao_de_segredos(caplog):
    from app.security.redact import FiltroSegredos, redigir

    texto = ("Authorization: Bearer abcdefghijklmnop sk-proj-1234567890abcdef token=xyz12345 "
             "postgresql://u:senha123@h/db redis://:segredo@r:6379")
    r = redigir(texto)
    for s in ("abcdefghijklmnop", "sk-proj-1234567890abcdef", "xyz12345", "senha123", "segredo"):
        assert s not in r
    log = logging.getLogger("teste.redacao")
    log.addFilter(FiltroSegredos())
    with caplog.at_level(logging.INFO):
        log.info("chave %s", "sk-abcdefghijklmnopq")
    assert "sk-abcdefghijklmnopq" not in caplog.text


def test_credencial_com_rotacao_de_chave(ambiente):
    from cryptography.fernet import Fernet

    from app.security import crypto

    antigo = crypto.cifrar("segredo-do-mcp")
    nova = Fernet.generate_key().decode()
    ambiente["cfg"].credentials_key = f"{nova},{ambiente['cfg'].credentials_key}"
    assert crypto.decifrar(antigo) == "segredo-do-mcp"  # a chave antiga ainda decifra
    novo = crypto.cifrar("x")
    ambiente["cfg"].credentials_key = nova
    assert crypto.decifrar(novo) == "x"
    with pytest.raises(crypto.CredencialIndisponivel):
        crypto.decifrar(antigo)
    ambiente["cfg"].credentials_key = ""
    with pytest.raises(crypto.CredencialIndisponivel):
        crypto.cifrar("x")


async def test_redirecionamento_nunca_e_seguido(ambiente):
    from app.security import ssrf

    def responder(req):
        return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(responder)) as cli:
        with pytest.raises(ssrf.UrlBloqueada):
            await ssrf.requisicao_segura(cli, "GET", "http://127.0.0.1:9/x")


async def test_cliente_mcp_le_resposta_sse_e_limita_tamanho(ambiente):
    from app.mcp import client

    def sse(req):
        msg = json.loads(req.content)
        if msg["method"] == "initialize":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18"}})
        if msg["method"] == "notifications/initialized":
            return httpx.Response(202)
        corpo = (f'event: message\ndata: {{"jsonrpc":"2.0","method":"notifications/progress"}}\n\n'
                 f'event: message\ndata: {json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {"tools": [{"name": "a"}]}})}\n\n')
        return httpx.Response(200, content=corpo.encode(), headers={"Content-Type": "text/event-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(sse)) as cli:
        c = client.Conexao(url="http://127.0.0.1:9/mcp", headers_auth={}, timeout_s=5)
        await client.conectar(c, cli)
        assert c.versao == "2025-06-18"
        assert [t["name"] for t in await client.listar_ferramentas(c, cli)] == ["a"]

    def enorme(req):
        msg = json.loads(req.content)
        if msg["method"] == "initialize":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2025-06-18"}})
        if msg["method"] == "notifications/initialized":
            return httpx.Response(202)
        return httpx.Response(200, content=b"x" * (3 * 1024 * 1024), headers={"Content-Type": "application/json"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(enorme)) as cli:
        c = client.Conexao(url="http://127.0.0.1:9/mcp", headers_auth={}, timeout_s=5)
        await client.conectar(c, cli)
        with pytest.raises(client.ErroMCP, match="2 MB"):
            await client.listar_ferramentas(c, cli)


async def test_chaves_do_redis_sempre_com_prefixo(ambiente):
    from app import concurrency

    await concurrency.limite_taxa(1, 10)
    v = await concurrency.tentar("gen:global", 2)
    await v.liberar()
    chaves = [k async for k in ambiente["redis"].scan_iter("*")]
    assert chaves and all(k.startswith("dczai:") for k in chaves)
    ttls = [await ambiente["redis"].ttl(k) for k in chaves]
    assert all(t > 0 for t in ttls), dict(zip(chaves, ttls))


def test_healthcheck_do_worker_usa_o_batimento(tmp_path, monkeypatch):
    """O worker não abre porta: saudável = batimento recente (o Docker o derrubava a cada ~2 min)."""
    import os
    import time

    from app import healthcheck, worker

    arq = tmp_path / "batimento"
    monkeypatch.setattr(healthcheck, "ARQUIVO_BATIMENTO", str(arq))
    monkeypatch.setenv("AI_ROLE", "worker")
    assert not healthcheck.saudavel()  # sem batimento
    worker.bater()
    assert arq.exists() and healthcheck.saudavel()
    velho = time.time() - 600
    os.utime(arq, (velho, velho))
    assert not healthcheck.saudavel()  # batimento parado = processo travado


def test_healthcheck_da_api_consulta_o_health(monkeypatch):
    from app import healthcheck

    monkeypatch.setenv("AI_ROLE", "web")
    chamadas = []

    class Resp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def abrir(url, timeout):
        chamadas.append(url)
        return Resp()

    monkeypatch.setattr(healthcheck.urllib.request, "urlopen", abrir)
    assert healthcheck.saudavel() and chamadas == ["http://127.0.0.1:8090/health"]

    def falha(url, timeout):
        raise OSError("recusado")

    monkeypatch.setattr(healthcheck.urllib.request, "urlopen", falha)
    assert not healthcheck.saudavel()
