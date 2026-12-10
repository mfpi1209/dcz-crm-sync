"""Infra dos testes do MCP: Postgres real descartável (local: pgserver; CI: MCP_TEST_DATABASE_URL),
Redis simulado (fakeredis), painel simulado (gateway em memória que confere os tokens) e base de
conhecimento simulada. Nenhum teste fala com o painel, bancos de produção ou APIs reais."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import tempfile
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlparse

import asyncpg
import fakeredis
import httpx
import pytest

from app import db, kb, painel, perm, redis_client, tokens
from app.config import Config, set_config

SEG_GATEWAY = "g" * 40
SEG_PAINEL = "p" * 40
SEG_KB = "k" * 40
PUBLICA = "https://mcp.teste"
PAINEL_PUB = "https://painel.teste"


def _cfg(dsn: str) -> Config:
    c = Config()
    c.enabled = True
    c.database_url = dsn
    c.redis_url = "redis://teste"
    c.public_url = PUBLICA
    c.painel_public_url = PAINEL_PUB
    c.painel_internal_url = "http://painel.interno"
    c.gateway_secret = SEG_GATEWAY
    c.panel_token_secret = SEG_PAINEL
    c.ai_service_url = "http://ai.interno"
    c.kb_secret = SEG_KB
    c.admin_origins = [PAINEL_PUB]
    c.rate_usuario_min = 1000
    c.rate_cliente_min = 1000
    c.rate_global_min = 10000
    c.automacao_categorias = ["TI"]
    c.n8n_hosts = ["n8n.empresa.teste"]
    return c


@pytest.fixture(scope="session")
def dsn_base():
    url = os.environ.get("MCP_TEST_DATABASE_URL")
    if url:
        yield url
        return
    import pgserver

    srv = pgserver.get_server(tempfile.mkdtemp(prefix="dczmcp-pg-"), cleanup_mode="stop")
    yield srv.get_uri()


@pytest.fixture(scope="session")
def dsn(dsn_base):
    import asyncio

    async def preparar():
        conn = await asyncpg.connect(dsn_base)
        await conn.execute("DROP DATABASE IF EXISTS dczmcp_teste")
        await conn.execute("CREATE DATABASE dczmcp_teste")
        await conn.close()
        alvo = dsn_base.rsplit("/", 1)[0] + "/dczmcp_teste"
        c2 = await asyncpg.connect(alvo)
        await db.migrar(c2)
        await c2.close()
        return alvo

    return asyncio.run(preparar())


TABELAS = ["mcp_audit", "mcp_pending_actions", "mcp_automation_credentials", "mcp_tokens", "mcp_sessions",
           "mcp_kb_rules", "mcp_privacy_rules", "mcp_client_rules", "mcp_clients", "mcp_user_tool_permissions",
           "mcp_tool_settings", "mcp_manager_teams", "mcp_user_permissions", "mcp_profile_permissions",
           "mcp_user_access", "mcp_settings"]


@dataclass
class PainelFalso:
    """Gateway do painel em memória. As respostas das ferramentas aplicam o escopo recebido, como o real."""
    usuarios: dict[int, dict] = field(default_factory=dict)
    equipes: dict[str, list[int]] = field(default_factory=dict)
    chamadas: list[dict] = field(default_factory=list)
    vendas: list[dict] = field(default_factory=list)       # linhas {rgm, nome, agente, kommo_uid, situacao, cpf, telefone}
    dono_rgm: dict[str, dict] = field(default_factory=dict)
    respostas: dict[str, object] = field(default_factory=dict)
    fora_do_ar: bool = False

    def usuario(self, uid: int, *, role="viewer", categoria="Comercial", kommo=None, bwipo=None, pode=True, nome=None):
        self.usuarios[uid] = {"user_id": uid, "username": f"user{uid}", "nome": nome or f"Usuário {uid}", "role": role,
                              "categoria": categoria, "kommo_user_id": kommo, "bwipo_user_ids": bwipo or [],
                              "paginas": [], "pode_mcp": pode, "precisa_trocar_senha": not pode,
                              "credencial_fp": f"fp{uid}"}

    def _no_escopo(self, esc: dict, kommo_uid) -> bool:
        return esc.get("nivel") == "total" or kommo_uid in set(esc.get("kommo_uids") or [])

    async def handler(self, request: httpx.Request) -> httpx.Response:
        if self.fora_do_ar:
            raise httpx.ConnectError("painel fora do ar")
        if request.url.path == "/health":
            return httpx.Response(200, text="ok")
        auth = request.headers.get("authorization", "")[7:]
        try:
            claims = tokens.verificar(auth, SEG_GATEWAY, aud=tokens.AUD_GATEWAY, iss=tokens.ISS_MCP)
        except tokens.TokenInvalido:
            return httpx.Response(403, json={"error": "token"})
        uid = int(claims["sub"])
        caminho = request.url.path
        corpo = json.loads(request.content or b"{}") if request.content else {}
        self.chamadas.append({"caminho": caminho, "claims": claims, "corpo": corpo})
        if caminho.endswith("/identidade"):
            if uid not in self.usuarios:
                return httpx.Response(404, json={"error": "Usuário não existe"})
            u = dict(self.usuarios[uid])
            u["equipes_membro"] = [n for n, m in self.equipes.items() if uid in m]
            return httpx.Response(200, json=u)
        if caminho.endswith("/equipes"):
            ids = sorted({m for n in corpo.get("equipes", []) for m in self.equipes.get(n, [])})
            return httpx.Response(200, json={
                "app_user_ids": ids,
                "kommo_uids": [self.usuarios[i]["kommo_user_id"] for i in ids if self.usuarios.get(i, {}).get("kommo_user_id")],
                "bwipo_ids": [b for i in ids for b in self.usuarios.get(i, {}).get("bwipo_user_ids", [])]})
        if "/listas/" in caminho:
            if self.usuarios.get(uid, {}).get("role") != "admin":
                return httpx.Response(403, json={"error": "Só admin"})
            if caminho.endswith("/usuarios"):
                return httpx.Response(200, json={"itens": [{"id": i, "username": u["username"], "role": u["role"],
                                                             "categoria": u["categoria"], "kommo_user_id": u["kommo_user_id"]}
                                                            for i, u in self.usuarios.items()]})
            return httpx.Response(200, json={"itens": [{"nome": n, "membros": len(m)} for n, m in self.equipes.items()]})
        nome = caminho.rsplit("/", 1)[1]
        esc = claims.get("escopo") or {}
        if claims.get("ferramenta") != nome:
            return httpx.Response(403, json={"error": "ferramenta do token não confere"})
        if nome in self.respostas:
            r = self.respostas[nome]
            r = r(claims, corpo) if callable(r) else r
            return r if isinstance(r, httpx.Response) else httpx.Response(200, json=r)
        a = corpo.get("args") or {}
        if nome == "vendas_matriculas":
            linhas = [{k: v for k, v in ln.items() if k not in ("cpf", "telefone")} for ln in self.vendas
                      if self._no_escopo(esc, ln["kommo_uid"])]
            return httpx.Response(200, json={"dados": {"matriculas": linhas}, "fonte": "Dashboard", "escopo": esc.get("nivel")})
        if nome == "vendas_contatos":
            out = {}
            for ln in self.vendas:
                if ln["rgm"] in a.get("rgms", []) and self._no_escopo(esc, ln["kommo_uid"]):
                    out[ln["rgm"]] = {"nome": ln["nome"], "telefone": ln["telefone"] if "contato" in claims.get("pii", []) else "",
                                      "cpf": ln["cpf"]}
            return httpx.Response(200, json={"dados": {"contatos": out}, "fonte": "Contatos"})
        if nome == "vendas_consultar_rgm" or ("/previas/" in caminho and nome.startswith("venda_")):
            d = self.dono_rgm.get(a.get("rgm"), {"rgm": a.get("rgm"), "agente": "Ninguém", "kommo_uid": 0})
            if not self._no_escopo(esc, d.get("kommo_uid")):
                return httpx.Response(403, json={"error": "Esse RGM é de uma venda fora do seu escopo."})
            if "/previas/" in caminho:
                return httpx.Response(200, json={"dados": {"antes": d, "estado": d}})
            return httpx.Response(200, json={"dados": d, "fonte": "Consultar RGM"})
        if "/acoes/" in caminho:
            if claims.get("acao") != "escrita":
                return httpx.Response(403, json={"error": "sem escrita"})
            if nome == "venda_creditar_consultor":
                self.dono_rgm[a["rgm"]] = {"rgm": a["rgm"], "agente": a["nome_consultor"], "kommo_uid": a["kommo_uid"]}
                return httpx.Response(200, json={"dados": {"rgm": a["rgm"], "user_id": a["kommo_uid"]}})
            return httpx.Response(200, json={"dados": {"ok": True, "protocolo": "TI-1"}})
        return httpx.Response(200, json={"dados": {"ok": True, "nome": nome, "nivel": esc.get("nivel")}, "fonte": nome})


@dataclass
class KbFalsa:
    docs: list[dict] = field(default_factory=list)
    chamadas: list[dict] = field(default_factory=list)

    async def handler(self, request: httpx.Request) -> httpx.Response:
        try:
            claims = tokens.verificar(request.headers.get("authorization", "")[7:], SEG_KB, aud=tokens.AUD_KB,
                                      iss=tokens.ISS_MCP)
        except tokens.TokenInvalido:
            return httpx.Response(403, json={"erro": "token"})
        corpo = json.loads(request.content)
        self.chamadas.append({"claims": claims, "corpo": corpo})
        visiveis = [d for d in self.docs if int(claims["sub"]) in d["usuarios"]
                    and d["categoria"] not in corpo.get("excluir_categorias", [])
                    and d["id"] not in corpo.get("excluir_docs", [])]
        if request.url.path.endswith("/buscar"):
            return httpx.Response(200, json={"resultados": [{"doc_id": d["id"], "titulo": d["titulo"], "trecho": d["texto"]}
                                                            for d in visiveis][: corpo["k"]]})
        d = next((d for d in visiveis if d["id"] == corpo["doc_id"]), None)
        return httpx.Response(200, json={"doc_id": d["id"], "texto": d["texto"]}) if d else httpx.Response(404, json={})


@pytest.fixture
def painel_falso():
    return PainelFalso()


@pytest.fixture
def kb_falsa():
    return KbFalsa()


@pytest.fixture
async def ambiente(dsn, painel_falso, kb_falsa):
    cfg = _cfg(dsn)
    set_config(cfg)
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=10, init=db._init_conexao)
    async with pool.acquire() as conn:
        await conn.execute(f"TRUNCATE {', '.join(TABELAS)} RESTART IDENTITY CASCADE")
        await conn.execute((db.MIGRATIONS / "001_base.sql").read_text(encoding="utf-8").split("-- Padrões seguros")[1]
                           .split("\n", 1)[1])
    db.set_pool(pool)
    r = fakeredis.FakeAsyncRedis(decode_responses=True)
    redis_client.set_redis(r)
    painel.set_cliente(httpx.AsyncClient(transport=httpx.MockTransport(painel_falso.handler),
                                         base_url="http://painel.interno"))
    kb.set_cliente(httpx.AsyncClient(transport=httpx.MockTransport(kb_falsa.handler), base_url="http://ai.interno"))
    perm._cache.clear()
    perm._cache.update(versao=None, lido_em=0.0)
    yield {"cfg": cfg, "pool": pool, "redis": r, "painel": painel_falso, "kb": kb_falsa}
    await pool.close()
    db.set_pool(None)
    redis_client.set_redis(None)
    painel.set_cliente(None)
    kb.set_cliente(None)


@pytest.fixture
async def app(ambiente):
    from app.main import criar_app

    import asyncio

    a = criar_app()
    mgr = a.state.servidor_mcp.session_manager
    parar, pronto = asyncio.Event(), asyncio.Event()

    async def manter():  # o task group do SDK precisa abrir e fechar na mesma task
        async with mgr.run():
            pronto.set()
            await parar.wait()

    tarefa = asyncio.create_task(manter())
    await asyncio.wait_for(pronto.wait(), 10)
    yield a
    parar.set()
    await tarefa


@pytest.fixture
async def cliente(app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=("203.0.113.9", 4000)),
                                 base_url=PUBLICA) as c:
        yield c


# ── ajudantes ────────────────────────────────────────────────────────────
async def liberar(pool, uid: int, *, perfil: str | None = None, automacao: bool = False) -> None:
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO mcp_user_access (user_id, enabled, perfil, automacao) VALUES ($1, TRUE, $2, $3) "
                           "ON CONFLICT (user_id) DO UPDATE SET enabled = TRUE, perfil = $2, automacao = $3",
                           uid, perfil, automacao)
    await perm.invalidar()


async def ligar_ferramenta(pool, nome: str, ligada: bool = True) -> None:
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO mcp_tool_settings (tool, enabled) VALUES ($1,$2) ON CONFLICT (tool) "
                           "DO UPDATE SET enabled = $2", nome, ligada)
    await perm.invalidar()


def token_admin(uid: int, vida: int = 300) -> dict:
    t = tokens.assinar({"sub": str(uid)}, SEG_PAINEL, aud=tokens.AUD_ADMIN, iss=tokens.ISS_PAINEL, vida_s=vida)
    return {"Authorization": f"Bearer {t}"}


def pkce() -> tuple[str, str]:
    v = secrets.token_urlsafe(48)
    c = base64.urlsafe_b64encode(hashlib.sha256(v.encode()).digest()).rstrip(b"=").decode()
    return v, c


async def registrar_cliente(cliente, redirect="https://claude.ai/api/mcp/auth_callback", nome="Claude") -> str:
    r = await cliente.post("/oauth/register", json={"redirect_uris": [redirect], "client_name": nome,
                                                    "token_endpoint_auth_method": "none"})
    assert r.status_code == 201, r.text
    return r.json()["client_id"]


async def conectar(cliente, uid: int, *, escopo: str = "painel.leitura painel.escrita",
                   redirect="https://claude.ai/api/mcp/auth_callback", nome="Claude", negar=False) -> dict:
    """Fluxo OAuth completo: registro → authorize → (painel simulado assina o atestado) → retorno → token."""
    client_id = await registrar_cliente(cliente, redirect, nome)
    verifier, challenge = pkce()
    r = await cliente.get("/oauth/authorize", params={
        "response_type": "code", "client_id": client_id, "redirect_uri": redirect, "code_challenge": challenge,
        "code_challenge_method": "S256", "state": "xyz", "scope": escopo, "resource": f"{PUBLICA}/mcp"})
    assert r.status_code == 302, r.text
    destino = urlparse(r.headers["location"])
    assert destino.netloc == "painel.teste" and destino.path == "/mcp/autorizar"
    pedido = parse_qs(destino.query)["pedido"][0]
    claims = tokens.verificar(pedido, SEG_GATEWAY, aud=tokens.AUD_PEDIDO, iss=tokens.ISS_MCP)
    atestado_claims = {"req": claims["req"], "pjti": claims["jti"], "sub": str(uid)}
    if negar:
        atestado_claims.update({"sub": "0", "negado": True})
    atestado = tokens.assinar(atestado_claims, SEG_PAINEL, aud=tokens.AUD_LOGIN, iss=tokens.ISS_PAINEL, vida_s=120)
    r = await cliente.post("/oauth/retorno", data={"atestado": atestado})
    assert r.status_code == 302, r.text
    volta = urlparse(r.headers["location"])
    q = parse_qs(volta.query)
    if "code" not in q:
        return {"erro": q, "client_id": client_id}
    assert q["state"] == ["xyz"] and q["iss"] == [PUBLICA]
    r = await cliente.post("/oauth/token", data={"grant_type": "authorization_code", "code": q["code"][0],
                                                 "redirect_uri": redirect, "client_id": client_id,
                                                 "code_verifier": verifier, "resource": f"{PUBLICA}/mcp"})
    assert r.status_code == 200, r.text
    return r.json() | {"client_id": client_id}


_ID = {"n": 0}


async def rpc(cliente, token: str | None, metodo: str, params: dict | None = None, *, protocolo="2025-06-18",
              headers: dict | None = None) -> httpx.Response:
    _ID["n"] += 1
    h = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json",
         "MCP-Protocol-Version": protocolo}
    if token:
        h["Authorization"] = f"Bearer {token}"
    h.update(headers or {})
    return await cliente.post("/mcp", json={"jsonrpc": "2.0", "id": _ID["n"], "method": metodo, "params": params or {}},
                              headers=h)


async def chamar(cliente, token: str, nome: str, args: dict | None = None) -> dict:
    r = await rpc(cliente, token, "tools/call", {"name": nome, "arguments": args or {}})
    assert r.status_code == 200, r.text
    res = r.json()["result"]
    corpo = json.loads(res["content"][0]["text"])
    return {"erro": res.get("isError", False), **corpo}


async def ferramentas(cliente, token: str) -> list[str]:
    r = await rpc(cliente, token, "tools/list")
    assert r.status_code == 200, r.text
    return sorted(t["name"] for t in r.json()["result"]["tools"])


SEM_SEGREDO = re.compile(r"(mcpat_|mcprt_|mcpn8n_|eyJ[A-Za-z0-9_-]{8,}\.)")
