"""Infra dos testes do serviço: Postgres real (local: pgserver com pgvector; CI: AI_TEST_DATABASE_URL),
Redis simulado (fakeredis com Lua), painel simulado (gateway em memória) e modelo simulado.
Nenhum teste fala com OpenAI, Bwipo, painel ou Redis reais."""
from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field

import asyncpg
import fakeredis
import httpx
import pytest

from app import db, painel, redis_client
from app.config import Config, set_config
from app.llm import provider
from app.security import tokens

SEGREDO_TOKEN = "t" * 40
SEGREDO_GATEWAY = "g" * 40
CHAVE_CRED = "Oz-jTC4BvUnSQqHEBNcAThW8KeGMEDQIQ0HOmzerz9Y="  # Fernet de teste (só vale aqui)


def _cfg(dsn: str) -> Config:
    c = Config()
    c.enabled = True
    c.database_url = dsn
    c.redis_url = "redis://teste"
    c.token_secret = SEGREDO_TOKEN
    c.gateway_secret = SEGREDO_GATEWAY
    c.credentials_key = CHAVE_CRED
    c.llm_provider = "fake"
    c.openai_api_key = ""
    c.painel_internal_url = "http://painel.teste"
    c.allow_private_mcp = True
    c.queue_wait_s = 5
    c.slot_ttl_s = 30
    c.rate_per_minute = 1000
    c.max_sessions = 30
    return c


@pytest.fixture(scope="session")
def dsn_base():
    url = os.environ.get("AI_TEST_DATABASE_URL")
    if url:
        yield url
        return
    import pgserver

    pasta = tempfile.mkdtemp(prefix="dczai-pg-")
    srv = pgserver.get_server(pasta, cleanup_mode="stop")
    yield srv.get_uri()


@pytest.fixture(scope="session")
def dsn(dsn_base):
    """Banco descartável `dczai_teste` criado do zero, com as migrations."""
    import asyncio

    async def preparar():
        conn = await asyncpg.connect(dsn_base)
        await conn.execute("DROP DATABASE IF EXISTS dczai_teste")
        await conn.execute("CREATE DATABASE dczai_teste")
        await conn.close()
        alvo = dsn_base.rsplit("/", 1)[0] + "/dczai_teste"
        c2 = await asyncpg.connect(alvo)
        await db.migrar(c2)
        await c2.close()
        return alvo

    return asyncio.run(preparar())


TABELAS = [
    "ai_feedback", "ai_knowledge_gaps", "ai_audit_logs", "ai_tool_executions", "ai_pending_actions", "ai_usage",
    "ai_usage_limits", "ai_model_prices", "ai_user_tool_permissions", "ai_integration_tools",
    "ai_integration_errors", "ai_integrations", "ai_knowledge_chunks", "ai_knowledge_permissions",
    "ai_knowledge_versions", "ai_knowledge_documents", "ai_user_teams", "ai_user_profiles", "ai_user_permissions",
    "ai_role_permissions", "ai_messages", "ai_conversations", "ai_settings",
]


@dataclass
class PainelFalso:
    """Gateway do painel em memória: usuários, equipes e respostas das ferramentas."""
    usuarios: dict[int, dict] = field(default_factory=dict)
    equipes: dict[str, list[int]] = field(default_factory=dict)   # nome -> app_user_ids
    respostas: dict[str, object] = field(default_factory=dict)
    chamadas: list[tuple[str, dict]] = field(default_factory=list)
    fora_do_ar: bool = False
    atraso_s: float = 0.0
    referencias: dict[str, tuple[str, bytes]] = field(default_factory=dict)   # nome -> (versão, csv gzip)
    baixadas: list[str] = field(default_factory=list)                           # downloads 200 feitos

    def usuario(self, uid: int, *, role="viewer", categoria="Comercial", kommo=None, bwipo=None,
                paginas=("assistente_ia", "minha_performance"), pode=True, nome=None):
        self.usuarios[uid] = {
            "user_id": uid, "username": f"user{uid}", "nome": nome or f"Usuário {uid}", "role": role,
            "categoria": categoria, "kommo_user_id": kommo, "bwipo_user_ids": bwipo or [],
            "paginas": list(paginas), "pode_assistente": pode, "equipes_membro": [
                n for n, membros in self.equipes.items() if uid in membros],
        }

    async def handler(self, request: httpx.Request) -> httpx.Response:
        import asyncio

        if self.fora_do_ar:
            raise httpx.ConnectError("painel fora do ar")
        if self.atraso_s:
            await asyncio.sleep(self.atraso_s)
        auth = request.headers.get("authorization", "")[7:]
        try:
            claims = tokens.verificar(auth, SEGREDO_GATEWAY, aud=tokens.AUD_GATEWAY, iss="dcz-ai")
        except tokens.TokenInvalido:
            return httpx.Response(401, json={"error": "token"})
        uid = int(claims["sub"])
        caminho = request.url.path
        corpo = json.loads(request.content or b"{}") if request.content else {}
        self.chamadas.append((caminho, {"claims": claims, "corpo": corpo}))
        if caminho.endswith("/identidade"):
            if uid not in self.usuarios:
                return httpx.Response(404, json={"error": "usuário não existe"})
            u = dict(self.usuarios[uid])
            u["equipes_membro"] = [n for n, m in self.equipes.items() if uid in m]
            return httpx.Response(200, json=u)
        if caminho.endswith("/equipes"):
            ids = sorted({m for n in corpo.get("equipes", []) for m in self.equipes.get(n, [])})
            return httpx.Response(200, json={
                "app_user_ids": ids,
                "kommo_uids": [self.usuarios[i]["kommo_user_id"] for i in ids if self.usuarios.get(i, {}).get("kommo_user_id")],
                "bwipo_ids": [b for i in ids for b in self.usuarios.get(i, {}).get("bwipo_user_ids", [])],
                "membros": [{"user_id": i} for i in ids]})
        if "/referencias/" in caminho:
            nome = caminho.rsplit("/", 1)[1]
            if nome not in self.referencias:
                return httpx.Response(404, json={"error": "Referência ainda não gerada"})
            versao, conteudo = self.referencias[nome]
            if request.url.params.get("versao") == versao:
                return httpx.Response(304, headers={"X-Ref-Versao": versao})
            self.baixadas.append(nome)
            return httpx.Response(200, content=conteudo, headers={
                "Content-Type": "application/gzip", "X-Ref-Versao": versao, "X-Ref-Linhas": "2"})
        if "/listas/" in caminho:
            return httpx.Response(200, json={"itens": [{"id": i, "username": u["username"]} for i, u in self.usuarios.items()]})
        if "/ferramentas/" in caminho:
            nome = caminho.rsplit("/", 1)[1]
            r = self.respostas.get(nome)
            if callable(r):
                r = r(claims, corpo)
            if isinstance(r, httpx.Response):
                return r
            return httpx.Response(200, json=r or {"dados": {"ok": True}, "fonte": nome})
        return httpx.Response(404, json={"error": "rota"})


@pytest.fixture
def painel_falso():
    return PainelFalso()


@pytest.fixture
async def ambiente(dsn, painel_falso, monkeypatch):
    cfg = _cfg(dsn)
    set_config(cfg)
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=10, init=db._init_conexao)
    async with pool.acquire() as conn:
        await conn.execute(f"TRUNCATE {', '.join(TABELAS)} RESTART IDENTITY CASCADE")
    db.set_pool(pool)
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    redis_client.set_redis(r)
    painel.set_cliente(httpx.AsyncClient(transport=httpx.MockTransport(painel_falso.handler),
                                         base_url="http://painel.teste"))
    provider.set_provedor(provider.ProvedorSimulado())
    from app import perm, settings_store

    perm._cache.update(versao=None, lido_em=0.0)
    settings_store._local["valores"] = None
    yield {"cfg": cfg, "pool": pool, "redis": r, "painel": painel_falso}
    from app import runs

    await runs.aguardar_todas(5)
    for t in list(runs._tarefas.values()):
        t.cancel()
    await pool.close()
    db.set_pool(None)
    redis_client.set_redis(None)
    painel.set_cliente(None)
    provider.set_provedor(None)


def token(uid: int, vida: int = 300, segredo: str = SEGREDO_TOKEN, **extra) -> str:
    return tokens.assinar({"sub": str(uid), **extra}, segredo, aud=tokens.AUD_SERVICO, iss="painel", vida_s=vida)


def cab(uid: int) -> dict:
    return {"Authorization": f"Bearer {token(uid)}"}


@pytest.fixture
async def cliente(ambiente):
    from app.main import criar_app

    app = criar_app()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://ai.teste") as c:
        yield c


async def ligar(cliente, admin_id: int = 1, **extra):
    """Liga o assistente com um modelo simulado (precisa de um admin cadastrado no painel falso)."""
    r = await cliente.put("/api/admin/config", json={"enabled": True, "model": "simulado-1", **extra}, headers=cab(admin_id))
    assert r.status_code == 200, r.text


async def esperar_fim(cliente, uid: int, run_id: str, timeout: float = 15) -> list[tuple[str, dict]]:
    """Lê o SSE até o fim e devolve os eventos."""
    eventos = []
    async with cliente.stream("GET", f"/api/execucoes/{run_id}/eventos", headers=cab(uid), timeout=timeout) as resp:
        assert resp.status_code == 200, await resp.aread()
        tipo = None
        async for linha in resp.aiter_lines():
            if linha.startswith("event:"):
                tipo = linha[6:].strip()
            elif linha.startswith("data:") and tipo:
                eventos.append((tipo, json.loads(linha[5:].strip() or "{}")))
                if tipo in ("fim", "erro", "cancelada"):
                    break
    return eventos
