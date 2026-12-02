"""Login OAuth 2.1 para MCPs que não aceitam token fixo (ex.: MCP do CRM Bwipo, 01/12/2026).

Fluxo (spec MCP de autorização):
1. descoberta: Protected Resource Metadata (RFC 9728) do MCP -> servidor de autorização ->
   Authorization Server Metadata (RFC 8414);
2. registro dinâmico do cliente (RFC 7591), uma vez por endereço de retorno; cliente público
   (`token_endpoint_auth_method=none`) com PKCE S256;
3. o admin clica em "Conectar": `iniciar()` gera state + PKCE (guardados 10 min no Redis) e
   devolve a URL de login; o CRM volta em `/api/integracoes/oauth/retorno`, que troca o código
   pelo acesso (`concluir()`);
4. acesso e refresh ficam cifrados no banco; `access_token()` renova sozinho perto do vencimento,
   com trava no Redis (só um processo renova; o refresh pode ser rotativo).

Todas as requisições passam pela proteção contra SSRF e não seguem redirecionamento.
A conta que autoriza define o que o MCP enxerga; o filtro por dono do assistente continua
valendo por cima (consultor só os próprios negócios, coordenador a equipe).
"""
from __future__ import annotations

import asyncio
import base64
import datetime as dt
import hashlib
import json
import secrets
from urllib.parse import urlencode, urlsplit, urlunsplit

import httpx

from .. import db
from ..redis_client import chave, redis
from ..security import crypto, ssrf
from ..security.redact import redigir

ESTADO_TTL_S = 600
CLIENTE_NOME = "Assistente IA Eduit"


class ErroOAuth(Exception):
    def __init__(self, mensagem: str):
        super().__init__(mensagem)
        self.mensagem = mensagem


_transporte_teste: httpx.AsyncBaseTransport | None = None


def _cliente() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=20, follow_redirects=False, trust_env=False, transport=_transporte_teste)


async def _get_json(cli: httpx.AsyncClient, url: str) -> dict | None:
    try:
        r = await ssrf.requisicao_segura(cli, "GET", url, headers={"Accept": "application/json"})
    except (ssrf.UrlBloqueada, httpx.HTTPError):
        return None
    if r.status_code != 200:
        return None
    try:
        d = r.json()
    except ValueError:
        return None
    return d if isinstance(d, dict) else None


def _well_known(base: str, nome: str, caminho: str = "") -> list[str]:
    p = urlsplit(base)
    raiz = f"{p.scheme}://{p.netloc}"
    caminho = caminho.rstrip("/")
    urls = []
    if caminho and caminho != "/":
        urls.append(f"{raiz}/.well-known/{nome}{caminho}")
    urls.append(f"{raiz}/.well-known/{nome}")
    return urls


async def descobrir(url_mcp: str) -> dict:
    """{resource, authorization_endpoint, token_endpoint, registration_endpoint, scopes, issuer}."""
    async with _cliente() as cli:
        prm = None
        for u in _well_known(url_mcp, "oauth-protected-resource", urlsplit(url_mcp).path):
            prm = await _get_json(cli, u)
            if prm:
                break
        if not prm or not prm.get("authorization_servers"):
            raise ErroOAuth("O MCP não informa um servidor de autorização (OAuth).")
        emissor = str(prm["authorization_servers"][0]).rstrip("/")
        meta = None
        caminho_as = urlsplit(emissor).path
        for u in _well_known(emissor, "oauth-authorization-server", caminho_as) + \
                _well_known(emissor, "openid-configuration", caminho_as):
            meta = await _get_json(cli, u)
            if meta:
                break
    if not meta or not meta.get("authorization_endpoint") or not meta.get("token_endpoint"):
        raise ErroOAuth("Não foi possível ler a configuração OAuth do servidor de autorização.")
    if "S256" not in (meta.get("code_challenge_methods_supported") or ["S256"]):
        raise ErroOAuth("O servidor de autorização não suporta PKCE S256.")
    for campo in ("authorization_endpoint", "token_endpoint", "registration_endpoint"):
        if meta.get(campo) and not str(meta[campo]).startswith("https://") and not _permitir_http():
            raise ErroOAuth("O servidor de autorização precisa usar https.")
    escopos = prm.get("scopes_supported") or meta.get("scopes_supported") or []
    return {
        "resource": prm.get("resource") or url_mcp,
        "issuer": meta.get("issuer") or emissor,
        "authorization_endpoint": meta["authorization_endpoint"],
        "token_endpoint": meta["token_endpoint"],
        "registration_endpoint": meta.get("registration_endpoint"),
        "scopes": [str(s) for s in escopos][:50],
    }


def _permitir_http() -> bool:
    from ..config import get_config

    return get_config().allow_private_mcp


async def _post_form(url: str, dados: dict, *, basic: tuple[str, str] | None = None) -> dict:
    h = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}
    if basic:
        h["Authorization"] = "Basic " + base64.b64encode(f"{basic[0]}:{basic[1]}".encode()).decode()
    async with _cliente() as cli:
        try:
            r = await ssrf.requisicao_segura(cli, "POST", url, headers=h, content=urlencode(dados).encode())
        except ssrf.UrlBloqueada as e:
            raise ErroOAuth(f"Endereço recusado: {e}") from e
        except httpx.HTTPError as e:
            raise ErroOAuth("O servidor de autorização não respondeu.") from e
    try:
        corpo = r.json()
    except ValueError:
        corpo = {}
    if r.status_code >= 400 or not isinstance(corpo, dict):
        erro = corpo.get("error_description") or corpo.get("error") if isinstance(corpo, dict) else None
        raise ErroOAuth(f"O servidor de autorização recusou ({r.status_code}): {redigir(erro or 'sem detalhes', 200)}")
    return corpo


async def _registrar(meta: dict, redirect_uri: str) -> tuple[str, str | None]:
    if not meta.get("registration_endpoint"):
        raise ErroOAuth("O servidor não permite registro automático de cliente; cadastre o cliente manualmente.")
    corpo = {
        "client_name": CLIENTE_NOME,
        "redirect_uris": [redirect_uri],
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
        "token_endpoint_auth_method": "none",
    }
    if meta.get("scopes"):
        corpo["scope"] = " ".join(meta["scopes"])
    async with _cliente() as cli:
        try:
            r = await ssrf.requisicao_segura(
                cli, "POST", meta["registration_endpoint"],
                headers={"Content-Type": "application/json", "Accept": "application/json"},
                content=json.dumps(corpo).encode())
        except (ssrf.UrlBloqueada, httpx.HTTPError) as e:
            raise ErroOAuth("Não foi possível registrar o assistente no servidor de autorização.") from e
    try:
        d = r.json()
    except ValueError:
        d = {}
    if r.status_code >= 400 or not d.get("client_id"):
        raise ErroOAuth(f"O registro do cliente foi recusado ({r.status_code}).")
    return str(d["client_id"]), d.get("client_secret")


def _pkce() -> tuple[str, str]:
    verificador = secrets.token_urlsafe(64)[:96]
    desafio = base64.urlsafe_b64encode(hashlib.sha256(verificador.encode()).digest()).rstrip(b"=").decode()
    return verificador, desafio


async def iniciar(integ_id: int, redirect_uri: str, user_id: int, user_nome: str, retorno_tela: str) -> str:
    """Prepara o login e devolve a URL de autorização para o navegador abrir."""
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM ai_integrations WHERE id = $1", integ_id)
    if not row:
        raise ErroOAuth("Integração não encontrada.")
    meta = await descobrir(row["url"])
    client_id = row["oauth_client_id"]
    if not client_id or row["oauth_redirect_uri"] != redirect_uri:
        client_id, segredo = await _registrar(meta, redirect_uri)
        async with db.pool().acquire() as conn:
            await conn.execute(
                """UPDATE ai_integrations SET oauth_client_id = $2, oauth_client_secret_enc = $3,
                       oauth_redirect_uri = $4, updated_at = NOW() WHERE id = $1""",
                integ_id, client_id, crypto.cifrar(segredo) if segredo else None, redirect_uri)
    verificador, desafio = _pkce()
    estado = secrets.token_urlsafe(32)
    await redis().set(chave("oauth", "estado", estado), json.dumps({
        "integ_id": integ_id, "verificador": verificador, "redirect_uri": redirect_uri, "user_id": user_id,
        "user_nome": user_nome, "issuer": meta["issuer"], "token_endpoint": meta["token_endpoint"],
        "resource": meta["resource"], "retorno": retorno_tela,
    }), ex=ESTADO_TTL_S)
    params = {
        "response_type": "code", "client_id": client_id, "redirect_uri": redirect_uri,
        "code_challenge": desafio, "code_challenge_method": "S256", "state": estado,
        "resource": meta["resource"],
    }
    if meta.get("scopes"):
        params["scope"] = " ".join(meta["scopes"])
    p = urlsplit(meta["authorization_endpoint"])
    consulta = (p.query + "&" if p.query else "") + urlencode(params)
    return urlunsplit((p.scheme, p.netloc, p.path, consulta, ""))


async def _gravar_tokens(integ_id: int, tok: dict, *, conectado_por: tuple[int, str] | None = None,
                         refresh_anterior: str | None = None) -> None:
    acesso = tok.get("access_token")
    if not acesso:
        raise ErroOAuth("O servidor de autorização não devolveu o acesso.")
    expira = None
    if tok.get("expires_in"):
        try:
            expira = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=int(tok["expires_in"]))
        except (TypeError, ValueError):
            expira = None
    refresh = tok.get("refresh_token") or refresh_anterior
    async with db.pool().acquire() as conn:
        if conectado_por:
            await conn.execute(
                """UPDATE ai_integrations SET oauth_access_enc = $2, oauth_refresh_enc = $3, oauth_expires_at = $4,
                       oauth_scope = $5, oauth_connected_by = $6, oauth_connected_by_name = $7,
                       oauth_connected_at = NOW(), auth_type = 'oauth', credentials_enc = NULL, updated_at = NOW()
                   WHERE id = $1""",
                integ_id, crypto.cifrar(acesso), crypto.cifrar(refresh) if refresh else None, expira,
                tok.get("scope"), conectado_por[0], conectado_por[1])
        else:
            await conn.execute(
                """UPDATE ai_integrations SET oauth_access_enc = $2, oauth_refresh_enc = $3, oauth_expires_at = $4,
                       updated_at = NOW() WHERE id = $1""",
                integ_id, crypto.cifrar(acesso), crypto.cifrar(refresh) if refresh else None, expira)


async def concluir(estado: str, codigo: str, iss: str | None) -> dict:
    """Retorno do login: confere o state (uso único), o emissor e troca o código pelo acesso."""
    if not estado or not codigo:
        raise ErroOAuth("Retorno do login incompleto.")
    bruto = await redis().getdel(chave("oauth", "estado", estado))
    if not bruto:
        raise ErroOAuth("Este login expirou ou já foi usado. Clique em Conectar de novo.")
    st = json.loads(bruto)
    if iss and iss.rstrip("/") != str(st["issuer"]).rstrip("/"):
        raise ErroOAuth("O retorno veio de um emissor diferente do esperado.")
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM ai_integrations WHERE id = $1", st["integ_id"])
    if not row or not row["oauth_client_id"]:
        raise ErroOAuth("Integração não encontrada.")
    dados = {
        "grant_type": "authorization_code", "code": codigo, "redirect_uri": st["redirect_uri"],
        "client_id": row["oauth_client_id"], "code_verifier": st["verificador"], "resource": st["resource"],
    }
    basic = None
    if row["oauth_client_secret_enc"]:
        basic = (row["oauth_client_id"], crypto.decifrar(row["oauth_client_secret_enc"]))
    tok = await _post_form(st["token_endpoint"], dados, basic=basic)
    await _gravar_tokens(st["integ_id"], tok, conectado_por=(st["user_id"], st["user_nome"]))
    return {"integ_id": st["integ_id"], "retorno": st["retorno"], "user_id": st["user_id"]}


async def access_token(row) -> str:
    """Acesso válido para a chamada ao MCP; renova perto do vencimento (uma renovação por vez)."""
    if not row["oauth_access_enc"]:
        raise ErroOAuth("Integração não conectada: clique em Conectar com o CRM.")
    expira = row["oauth_expires_at"]
    agora = dt.datetime.now(dt.timezone.utc)
    if expira is None or expira - agora > dt.timedelta(seconds=60):
        return crypto.decifrar(row["oauth_access_enc"])
    return await renovar(row["id"])


async def renovar(integ_id: int) -> str:
    trava = chave("oauth", "renovando", integ_id)
    for _ in range(40):
        if await redis().set(trava, "1", nx=True, ex=30):
            break
        await asyncio.sleep(0.25)  # outro processo renovando: espera e relê
        async with db.pool().acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM ai_integrations WHERE id = $1", integ_id)
        if row and row["oauth_expires_at"] and \
                row["oauth_expires_at"] - dt.datetime.now(dt.timezone.utc) > dt.timedelta(seconds=60):
            return crypto.decifrar(row["oauth_access_enc"])
    else:
        raise ErroOAuth("A renovação do acesso ao CRM demorou demais.")
    try:
        async with db.pool().acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM ai_integrations WHERE id = $1", integ_id)
        if not row or not row["oauth_refresh_enc"] or not row["oauth_client_id"]:
            raise ErroOAuth("O acesso ao CRM venceu: um administrador precisa clicar em Reconectar.")
        meta = await descobrir(row["url"])
        refresh = crypto.decifrar(row["oauth_refresh_enc"])
        dados = {"grant_type": "refresh_token", "refresh_token": refresh, "client_id": row["oauth_client_id"],
                 "resource": meta["resource"]}
        basic = None
        if row["oauth_client_secret_enc"]:
            basic = (row["oauth_client_id"], crypto.decifrar(row["oauth_client_secret_enc"]))
        try:
            tok = await _post_form(meta["token_endpoint"], dados, basic=basic)
        except ErroOAuth as e:
            raise ErroOAuth("O acesso ao CRM venceu e não renovou: um administrador precisa clicar em "
                            f"Reconectar. ({e.mensagem})") from e
        await _gravar_tokens(integ_id, tok, refresh_anterior=refresh)
        return tok["access_token"]
    finally:
        await redis().delete(trava)


async def desconectar(integ_id: int) -> None:
    async with db.pool().acquire() as conn:
        await conn.execute(
            """UPDATE ai_integrations SET oauth_access_enc = NULL, oauth_refresh_enc = NULL, oauth_expires_at = NULL,
                   oauth_connected_at = NULL, updated_at = NOW() WHERE id = $1""", integ_id)
