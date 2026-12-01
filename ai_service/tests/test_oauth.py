"""MCP com login OAuth 2.1 (como o do Bwipo): descoberta, registro do cliente, PKCE, retorno,
acesso cifrado, renovação automática e falhas. Servidor de autorização e MCP simulados."""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from conftest import cab
from mcp_falso import McpFalso

AS = "http://127.0.0.1:9"


class ServidorOAuth:
    def __init__(self):
        self.mcp = McpFalso()
        self.desafios: dict[str, str] = {}
        self.validos = set()
        self.registros = 0
        self.renovacoes = 0
        self.refresh_valido = "ref-1"
        self.falhar_refresh = False

    def handler(self, req: httpx.Request) -> httpx.Response:
        p = req.url.path
        if p == "/.well-known/oauth-protected-resource/mcp":
            return httpx.Response(200, json={"resource": f"{AS}/mcp", "authorization_servers": [AS],
                                             "scopes_supported": ["leads:read", "metrics:read"]})
        if p == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json={
                "issuer": AS, "authorization_endpoint": f"{AS}/oauth/authorize", "token_endpoint": f"{AS}/oauth/token",
                "registration_endpoint": f"{AS}/oauth/register", "code_challenge_methods_supported": ["S256"]})
        if p == "/oauth/register":
            self.registros += 1
            corpo = json.loads(req.content)
            assert corpo["token_endpoint_auth_method"] == "none" and corpo["redirect_uris"]
            return httpx.Response(201, json={"client_id": f"cli-{self.registros}"})
        if p == "/oauth/token":
            f = {k: v[0] for k, v in parse_qs(req.content.decode()).items()}
            if f["grant_type"] == "authorization_code":
                desafio = self.desafios.get(f["code"])
                calc = base64.urlsafe_b64encode(hashlib.sha256(f["code_verifier"].encode()).digest()).rstrip(b"=").decode()
                if not desafio or calc != desafio:
                    return httpx.Response(400, json={"error": "invalid_grant", "error_description": "PKCE inválido"})
                self.validos.add("acc-1")
                return httpx.Response(200, json={"access_token": "acc-1", "refresh_token": "ref-1",
                                                 "expires_in": 3600, "scope": "leads:read metrics:read"})
            if f["grant_type"] == "refresh_token":
                self.renovacoes += 1
                if self.falhar_refresh or f["refresh_token"] != self.refresh_valido:
                    return httpx.Response(400, json={"error": "invalid_grant"})
                novo = f"acc-{self.renovacoes + 1}"
                self.validos = {novo}
                self.refresh_valido = f"ref-{self.renovacoes + 1}"
                return httpx.Response(200, json={"access_token": novo, "refresh_token": self.refresh_valido,
                                                 "expires_in": 3600})
        if p == "/mcp":
            tok = req.headers.get("authorization", "")[7:]
            if tok not in self.validos:
                return httpx.Response(401, headers={"WWW-Authenticate": 'Bearer resource_metadata="x"'})
            req.headers["authorization"] = f"Bearer {self.mcp.token}"
            return self.mcp.handler(req)
        return httpx.Response(404)


@pytest.fixture
def servidor(ambiente):
    from app.mcp import oauth, service

    s = ServidorOAuth()
    t = httpx.MockTransport(s.handler)
    oauth._transporte_teste = service._transporte_teste = t
    ambiente["painel"].usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    ambiente["painel"].usuario(10, kommo=110, nome="Ana")
    yield s
    oauth._transporte_teste = service._transporte_teste = None


async def _criar(cliente) -> int:
    r = await cliente.post("/api/admin/integracoes", headers=cab(1), json={
        "name": "Bwipo", "url": f"{AS}/mcp", "auth_type": "oauth", "active": True})
    assert r.status_code == 200, r.text
    assert r.json()["oauth_conectado"] is False
    return r.json()["id"]


async def _login(cliente, servidor, integ, codigo="cod-ok"):
    r = await cliente.post(f"/api/admin/integracoes/{integ}/oauth/iniciar", headers=cab(1))
    assert r.status_code == 200, r.text
    url = urlsplit(r.json()["url"])
    q = {k: v[0] for k, v in parse_qs(url.query).items()}
    assert url.path == "/oauth/authorize" and q["code_challenge_method"] == "S256" and q["response_type"] == "code"
    assert q["redirect_uri"] == "http://ai.teste/ai/api/integracoes/oauth/retorno"
    assert q["resource"] == f"{AS}/mcp" and "leads:read" in q["scope"]
    servidor.desafios[codigo] = q["code_challenge"]  # o "login" no CRM devolve este código
    return q["state"]


async def test_conectar_usar_e_renovar(cliente, ambiente, servidor):
    integ = await _criar(cliente)
    # sem conectar: teste falha com aviso claro
    r = (await cliente.post(f"/api/admin/integracoes/{integ}/testar", headers=cab(1))).json()
    assert not r["ok"] and "Conectar" in r["erro"]
    estado = await _login(cliente, servidor, integ)
    r = await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&code=cod-ok&iss={AS}")
    assert r.status_code == 302 and r.headers["location"] == "http://ai.teste/app/assistente_ia?mcp=conectado"
    # tokens cifrados no banco, nunca na resposta
    row = await ambiente["pool"].fetchrow("SELECT * FROM ai_integrations WHERE id = $1", integ)
    assert row["oauth_access_enc"] and "acc-1" not in row["oauth_access_enc"] and "ref-1" not in row["oauth_refresh_enc"]
    lista = (await cliente.get("/api/admin/integracoes", headers=cab(1))).text
    assert "acc-1" not in lista and "ref-1" not in lista
    publica = (await cliente.get("/api/admin/integracoes", headers=cab(1))).json()["integracoes"][0]
    assert publica["oauth_conectado"] and publica["oauth_conectado_por"] == "Admin" and publica["oauth_renovavel"]
    # usa o acesso: conexão e catálogo funcionam
    r = (await cliente.post(f"/api/admin/integracoes/{integ}/testar", headers=cab(1))).json()
    assert r["ok"] and r["ferramentas"] == 5
    assert (await cliente.post(f"/api/admin/integracoes/{integ}/catalogo", headers=cab(1))).json()["novas"] == 5
    # vencido: renova sozinho (uma vez) e segue
    await ambiente["pool"].execute("UPDATE ai_integrations SET oauth_expires_at = NOW() - INTERVAL '1 minute'")
    r = (await cliente.post(f"/api/admin/integracoes/{integ}/testar", headers=cab(1))).json()
    assert r["ok"] and servidor.renovacoes == 1
    # o CRM revoga o acesso antes do vencimento (401): renova na hora e repete
    servidor.validos = set()
    servidor.refresh_valido = "ref-2"
    r = (await cliente.post(f"/api/admin/integracoes/{integ}/testar", headers=cab(1))).json()
    assert r["ok"] and servidor.renovacoes == 2
    # refresh recusado: pede para reconectar, sem quebrar
    servidor.validos = set()
    servidor.falhar_refresh = True
    r = (await cliente.post(f"/api/admin/integracoes/{integ}/testar", headers=cab(1))).json()
    assert not r["ok"] and "Reconectar" in r["erro"]


async def test_state_de_uso_unico_e_emissor(cliente, servidor):
    integ = await _criar(cliente)
    estado = await _login(cliente, servidor, integ)
    # emissor diferente: recusa
    r = await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&code=cod-ok&iss=https://outro.exemplo")
    assert r.status_code == 302 and "mcp=erro" in r.headers["location"]
    # o state foi consumido: repetir não funciona (e sem state conhecido não há redirecionamento)
    r = await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&code=cod-ok&iss={AS}")
    assert r.status_code == 400 and "expirou" in r.text
    r = await cliente.get("/api/integracoes/oauth/retorno?state=inventado&code=x")
    assert r.status_code == 400
    # PKCE errado (código de outra sessão): o servidor recusa e nada é gravado
    estado = await _login(cliente, servidor, integ, codigo="cod-ok")
    servidor.desafios["cod-ok"] = "outro-desafio"
    r = await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&code=cod-ok&iss={AS}")
    assert "mcp=erro" in r.headers["location"] and "PKCE" in r.headers["location"]


async def test_usuario_nega_no_crm_e_so_admin_conecta(cliente, servidor):
    integ = await _criar(cliente)
    assert (await cliente.post(f"/api/admin/integracoes/{integ}/oauth/iniciar", headers=cab(10))).status_code == 403
    estado = await _login(cliente, servidor, integ)
    r = await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&error=access_denied")
    assert r.status_code == 302 and "mcp=erro" in r.headers["location"] and "access_denied" in r.headers["location"]


async def test_registro_do_cliente_reaproveitado_e_desconectar(cliente, ambiente, servidor):
    integ = await _criar(cliente)
    estado = await _login(cliente, servidor, integ)
    await cliente.get(f"/api/integracoes/oauth/retorno?state={estado}&code=cod-ok&iss={AS}")
    await _login(cliente, servidor, integ)  # reconectar no mesmo endereço não registra de novo
    assert servidor.registros == 1
    assert (await cliente.post(f"/api/admin/integracoes/{integ}/oauth/desconectar", headers=cab(1))).status_code == 200
    row = await ambiente["pool"].fetchrow("SELECT oauth_access_enc, oauth_refresh_enc FROM ai_integrations WHERE id = $1", integ)
    assert row["oauth_access_enc"] is None and row["oauth_refresh_enc"] is None


async def test_descoberta_exige_servidor_de_autorizacao(ambiente):
    from app.mcp import oauth

    def sem_oauth(req):
        return httpx.Response(404)

    oauth._transporte_teste = httpx.MockTransport(sem_oauth)
    try:
        with pytest.raises(oauth.ErroOAuth, match="servidor de autorização"):
            await oauth.descobrir(f"{AS}/mcp")
    finally:
        oauth._transporte_teste = None


def test_expira_em_formato_iso():
    from app.mcp.service import publico

    agora = dt.datetime.now(dt.timezone.utc)
    d = publico({"id": 1, "credentials_enc": None, "oauth_access_enc": "x", "oauth_refresh_enc": None,
                 "oauth_connected_by_name": "Admin", "oauth_connected_at": agora, "oauth_expires_at": agora})
    assert d["oauth_conectado"] and not d["oauth_renovavel"] and d["oauth_expira_em"] == agora.isoformat()
