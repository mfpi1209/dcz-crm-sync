"""OAuth 2.1 + PKCE, descoberta, registro de clientes, tokens, renovação e revogação."""
from __future__ import annotations

import datetime as dt
from urllib.parse import parse_qs, urlparse

from conftest import PUBLICA, SEG_PAINEL, conectar, ferramentas, liberar, pkce, registrar_cliente, rpc

from app import tokens


async def _usuario(ambiente, uid=10, **kw):
    ambiente["painel"].usuario(uid, kommo=100 + uid, **kw)
    await liberar(ambiente["pool"], uid)


async def test_descoberta(cliente, ambiente):
    r = await cliente.get("/.well-known/oauth-protected-resource/mcp")
    assert r.json()["resource"] == f"{PUBLICA}/mcp"
    assert r.json()["authorization_servers"] == [PUBLICA]
    r = await cliente.get("/.well-known/oauth-protected-resource")
    assert r.status_code == 200
    m = (await cliente.get("/.well-known/oauth-authorization-server")).json()
    assert m["issuer"] == PUBLICA
    assert m["code_challenge_methods_supported"] == ["S256"]
    assert m["token_endpoint_auth_methods_supported"] == ["none"]
    assert m["client_id_metadata_document_supported"] is True
    assert m["registration_endpoint"].endswith("/oauth/register")
    assert (await cliente.get("/.well-known/openid-configuration")).json()["issuer"] == PUBLICA


async def test_sem_token_401_com_resource_metadata(cliente, ambiente):
    r = await rpc(cliente, None, "tools/list")
    assert r.status_code == 401
    assert 'resource_metadata="https://mcp.teste/.well-known/oauth-protected-resource/mcp"' in r.headers["www-authenticate"]
    r = await rpc(cliente, "mcpat_inventado_123456789", "tools/list")
    assert r.status_code == 401


async def test_fluxo_completo_e_iss(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    assert tok["token_type"] == "Bearer" and tok["access_token"].startswith("mcpat_")
    assert tok["refresh_token"].startswith("mcprt_")
    assert "painel.escrita" in tok["scope"]
    assert "vendas_resumo" in await ferramentas(cliente, tok["access_token"])
    async with ambiente["pool"].acquire() as conn:
        n = await conn.fetchval("SELECT COUNT(*) FROM mcp_tokens WHERE hash = $1", tokens.hash_token(tok["access_token"]))
        cru = await conn.fetchval("SELECT COUNT(*) FROM mcp_tokens WHERE hash = $1", tok["access_token"])
    assert n == 1 and cru == 0  # só o hash é guardado


async def test_registro_recusa_redirect_inseguro(cliente, ambiente):
    for uri in ["http://evil.com/cb", "https://x.com/cb#frag", "javascript:alert(1)", "https://*.x.com/cb"]:
        r = await cliente.post("/oauth/register", json={"redirect_uris": [uri]})
        assert r.status_code == 400, uri
    r = await cliente.post("/oauth/register", json={"redirect_uris": ["https://ok.com/cb"],
                                                    "token_endpoint_auth_method": "client_secret_post"})
    assert r.status_code == 400
    r = await cliente.post("/oauth/register", json={"redirect_uris": ["http://127.0.0.1:33418/callback"]})
    assert r.status_code == 201 and r.json()["token_endpoint_auth_method"] == "none"


async def test_authorize_valida_cliente_redirect_pkce_resource(cliente, ambiente):
    await _usuario(ambiente)
    cid = await registrar_cliente(cliente)
    _v, ch = pkce()
    base = {"response_type": "code", "client_id": cid, "redirect_uri": "https://claude.ai/api/mcp/auth_callback",
            "code_challenge": ch, "code_challenge_method": "S256", "state": "s"}
    r = await cliente.get("/oauth/authorize", params=base | {"client_id": "nao_existe"})
    assert r.status_code == 400
    r = await cliente.get("/oauth/authorize", params=base | {"redirect_uri": "https://evil.com/cb"})
    assert r.status_code == 400  # nunca redireciona para endereço não cadastrado
    r = await cliente.get("/oauth/authorize", params=base | {"code_challenge_method": "plain"})
    assert r.status_code == 400 and "location" not in r.headers  # sem redirecionamento aberto
    r = await cliente.get("/oauth/authorize", params=base | {"resource": "https://outro.servidor/mcp"})
    assert r.status_code == 400 and "location" not in r.headers
    r = await cliente.get("/oauth/authorize", params=base | {"response_type": "token"})
    assert r.status_code == 400 and "location" not in r.headers


async def _codigo(cliente, uid, cid, challenge, redirect="https://claude.ai/api/mcp/auth_callback"):
    r = await cliente.get("/oauth/authorize", params={
        "response_type": "code", "client_id": cid, "redirect_uri": redirect, "code_challenge": challenge,
        "code_challenge_method": "S256", "state": "s"})
    pedido = parse_qs(urlparse(r.headers["location"]).query)["pedido"][0]
    c = tokens.verificar(pedido, "g" * 40, aud=tokens.AUD_PEDIDO, iss=tokens.ISS_MCP)
    at = tokens.assinar({"req": c["req"], "pjti": c["jti"], "sub": str(uid)}, SEG_PAINEL, aud=tokens.AUD_LOGIN,
                        iss=tokens.ISS_PAINEL, vida_s=120)
    r = await cliente.post("/oauth/retorno", data={"atestado": at})
    return parse_qs(urlparse(r.headers["location"]).query), at


async def test_pkce_errado_e_codigo_de_uso_unico(cliente, ambiente):
    await _usuario(ambiente)
    cid = await registrar_cliente(cliente)
    v, ch = pkce()
    q, at = await _codigo(cliente, 10, cid, ch)
    dados = {"grant_type": "authorization_code", "code": q["code"][0], "client_id": cid,
             "redirect_uri": "https://claude.ai/api/mcp/auth_callback"}
    r = await cliente.post("/oauth/token", data=dados | {"code_verifier": "x" * 50})
    assert r.status_code == 400 and r.json()["error"] == "invalid_grant"
    r = await cliente.post("/oauth/token", data=dados | {"code_verifier": v})
    assert r.status_code == 400  # o código foi consumido na tentativa errada
    # atestado reaproveitado não gera outro código
    r = await cliente.post("/oauth/retorno", data={"atestado": at})
    assert r.status_code == 400


async def test_atestado_forjado_ou_de_outro_pedido(cliente, ambiente):
    await _usuario(ambiente)
    falso = tokens.assinar({"req": "x", "pjti": "y", "sub": "10"}, "z" * 40, aud=tokens.AUD_LOGIN,
                           iss=tokens.ISS_PAINEL, vida_s=120)
    assert (await cliente.post("/oauth/retorno", data={"atestado": falso})).status_code == 400
    cid = await registrar_cliente(cliente)
    _v, ch = pkce()
    r = await cliente.get("/oauth/authorize", params={
        "response_type": "code", "client_id": cid, "redirect_uri": "https://claude.ai/api/mcp/auth_callback",
        "code_challenge": ch, "code_challenge_method": "S256"})
    pedido = parse_qs(urlparse(r.headers["location"]).query)["pedido"][0]
    c = tokens.verificar(pedido, "g" * 40, aud=tokens.AUD_PEDIDO, iss=tokens.ISS_MCP)
    at = tokens.assinar({"req": c["req"], "pjti": "outro", "sub": "10"}, SEG_PAINEL, aud=tokens.AUD_LOGIN,
                        iss=tokens.ISS_PAINEL, vida_s=120)
    assert (await cliente.post("/oauth/retorno", data={"atestado": at})).status_code == 400


async def test_usuario_nao_liberado_nao_conecta(cliente, ambiente):
    ambiente["painel"].usuario(11, kommo=111)  # existe no painel, mas sem liberação no MCP
    r = await conectar(cliente, 11)
    assert r["erro"]["error"] == ["access_denied"]
    ambiente["painel"].usuario(12, kommo=112, pode=False)  # troca de senha pendente
    await liberar(ambiente["pool"], 12)
    assert (await conectar(cliente, 12))["erro"]["error"] == ["access_denied"]


async def test_usuario_nega_no_painel(cliente, ambiente):
    await _usuario(ambiente)
    assert (await conectar(cliente, 10, negar=True))["erro"]["error"] == ["access_denied"]


async def test_n8n_nao_conecta_por_oauth(cliente, ambiente):
    ambiente["painel"].usuario(1, role="admin", categoria="TI")
    await liberar(ambiente["pool"], 1, perfil="admin", automacao=True)
    r = await conectar(cliente, 1, redirect="https://n8n.empresa.teste/rest/oauth2-credential/callback", nome="n8n")
    assert r["erro"]["error"] == ["access_denied"]


async def test_renovacao_rotativa_e_reuso_revoga(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    r = await cliente.post("/oauth/token", data={"grant_type": "refresh_token", "refresh_token": tok["refresh_token"],
                                                 "client_id": tok["client_id"]})
    assert r.status_code == 200
    novo = r.json()
    assert novo["refresh_token"] != tok["refresh_token"]
    assert await ferramentas(cliente, novo["access_token"])
    # reuso do refresh antigo: possível roubo → conexão inteira revogada
    r = await cliente.post("/oauth/token", data={"grant_type": "refresh_token", "refresh_token": tok["refresh_token"],
                                                 "client_id": tok["client_id"]})
    assert r.status_code == 400
    assert (await rpc(cliente, novo["access_token"], "tools/list")).status_code == 401
    r = await cliente.post("/oauth/token", data={"grant_type": "refresh_token", "refresh_token": novo["refresh_token"],
                                                 "client_id": tok["client_id"]})
    assert r.status_code == 400


async def test_renovacao_de_outro_cliente_recusada(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    r = await cliente.post("/oauth/token", data={"grant_type": "refresh_token", "refresh_token": tok["refresh_token"],
                                                 "client_id": "dcr_outro"})
    assert r.status_code == 401 and r.json()["error"] == "invalid_client"


async def test_revogacao_rfc7009_vale_na_hora(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    assert (await rpc(cliente, tok["access_token"], "tools/list")).status_code == 200
    r = await cliente.post("/oauth/revoke", data={"token": tok["refresh_token"], "client_id": tok["client_id"]})
    assert r.status_code == 200
    assert (await rpc(cliente, tok["access_token"], "tools/list")).status_code == 401


async def test_token_vencido(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("UPDATE mcp_tokens SET expira_em = $2 WHERE hash = $1", tokens.hash_token(tok["access_token"]),
                           dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=5))
    await ambiente["redis"].flushall()  # cache do token (Redis falso do teste)
    assert (await rpc(cliente, tok["access_token"], "tools/list")).status_code == 401


async def test_cimd_bloqueia_endereco_interno(ambiente):
    from app.oauth import clientes

    for url in ["http://cliente.com/meta.json", "https://127.0.0.1/meta.json", "https://localhost/x.json",
                "https://cliente.com/", "https://10.0.0.5/client.json"]:
        try:
            await clientes.buscar_cimd(url)
        except clientes.ClienteInvalido:
            continue
        raise AssertionError(f"aceitou {url}")


async def test_plataformas(ambiente):
    from app.oauth.clientes import classificar

    assert classificar(["https://chatgpt.com/connector_platform_oauth_redirect"]) == "chatgpt"
    assert classificar(["https://claude.ai/api/mcp/auth_callback"]) == "claude"
    assert classificar(["http://localhost:8787/callback"]) == "local"
    assert classificar(["https://n8n.empresa.teste/cb"]) == "n8n"
    assert classificar(["https://x.com/cb"], nome="Meu n8n") == "n8n"
    assert classificar(["https://evil-chatgpt.com.attacker.io/cb"]) == "outro"
    # revisão de 08/12: domínio "oficial" com conteúdo de terceiros não vale como plataforma
    assert classificar(["https://script.google.com/macros/s/ATACANTE/exec"]) == "outro"
    assert classificar(["https://chatgpt.com/aip/g-atacante/oauth/callback"]) == "outro"
    assert classificar(["https://chatgpt.com/connector/oauth/abc123"]) == "chatgpt"
    assert classificar(["https://claude.ai/api/mcp/auth_callback", "https://evil.com/cb"]) == "outro"


async def test_trocar_a_senha_no_painel_derruba_a_conexao(cliente, ambiente):
    await _usuario(ambiente)
    tok = await conectar(cliente, 10)
    assert await ferramentas(cliente, tok["access_token"])
    ambiente["painel"].usuarios[10]["credencial_fp"] = "senha-nova"
    await ambiente["redis"].delete("dczmcp:ident:10")  # cache de 60 s da identidade
    assert await ferramentas(cliente, tok["access_token"]) == []
    assert (await rpc(cliente, tok["access_token"], "tools/list")).status_code == 401  # já revogada
    r = await cliente.post("/oauth/token", data={"grant_type": "refresh_token", "refresh_token": tok["refresh_token"],
                                                 "client_id": tok["client_id"]})
    assert r.status_code == 400
