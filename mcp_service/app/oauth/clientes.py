"""Clientes OAuth: pré-cadastro, documento de metadados (CIMD, preferido pela especificação MCP)
e registro dinâmico (RFC 7591, mantido como alternativa porque Cursor e n8n ainda o usam).

Todo cliente é público (PKCE S256, `token_endpoint_auth_method = none`): nenhum segredo de cliente
é emitido. Cada cliente recebe uma plataforma (chatgpt, claude, gemini, cursor, local, n8n, outro)
deduzida dos endereços de retorno, usada nas regras por cliente externo.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import re
import secrets
from urllib.parse import urlparse

import httpx

from .. import db
from ..config import get_config

log = logging.getLogger("mcp.clientes")
PLATAFORMAS = {
    "chatgpt": "ChatGPT", "claude": "Claude", "gemini": "Gemini", "cursor": "Cursor",
    "local": "Aplicativo local (Claude Code, Cursor, Gemini CLI...)", "n8n": "n8n", "outro": "Outro cliente",
}
# Plataforma só por endereço de retorno OFICIAL e exato (revisão de 08/12: qualquer um hospeda conteúdo em
# subdomínios de google.com ou em caminhos de chatgpt.com; deduzir pelo domínio deixava falsificar a plataforma).
# Todo o resto é "outro" (padrão: só leitura). O admin pode reclassificar um cliente na tela, com confirmação.
_OFICIAIS = [
    ("chatgpt", re.compile(r"^https://chatgpt\.com/(connector_platform_oauth_redirect|connector/oauth/[A-Za-z0-9_-]{1,80})$")),
    ("claude", re.compile(r"^https://(claude\.ai|claude\.com)/api/mcp/auth_callback$")),
    ("cursor", re.compile(r"^https://(www\.)?cursor\.com/agents/mcp/oauth/callback$")),
]
_LOOPBACK = ("localhost", "127.0.0.1", "[::1]", "::1")


class ClienteInvalido(Exception):
    def __init__(self, msg: str, codigo: str = "invalid_client_metadata"):
        super().__init__(msg)
        self.msg = msg
        self.codigo = codigo


def eh_loopback(host: str) -> bool:
    return host.split(":")[0].strip("[]") in ("localhost", "127.0.0.1", "::1")


def redirect_valido(uri: str) -> bool:
    if not isinstance(uri, str) or len(uri) > 2000 or "#" in uri or "*" in uri:
        return False
    try:
        p = urlparse(uri)
    except ValueError:
        return False
    if not p.netloc or p.username or p.password:
        return False
    if p.scheme == "https":
        return True
    if p.scheme == "http" and eh_loopback(p.hostname or ""):
        return True  # aplicativo local (RFC 8252)
    return p.scheme == "http" and get_config().dev_inseguro


def redirect_registrado(uri: str, registrados: list[str]) -> bool:
    """O endereço de retorno pedido está cadastrado? Igual, ou loopback com a porta ignorada (RFC 8252, 7.3).

    Aplicativos locais (Claude Code, Cursor, Gemini CLI) declaram `http://localhost/callback` e
    `http://127.0.0.1/callback` e usam uma porta que muda a cada sessão. Só para http em loopback; o host,
    o caminho e a query precisam ser iguais.
    """
    if not isinstance(uri, str) or not uri:
        return False
    if uri in (registrados or []):
        return True
    try:
        p = urlparse(uri)
    except ValueError:
        return False
    if p.scheme != "http" or not eh_loopback(p.hostname or ""):
        return False
    for r in registrados or []:
        try:
            q = urlparse(r)
        except ValueError:
            continue
        if (q.scheme == "http" and (q.hostname or "") == (p.hostname or "") and q.path == p.path
                and q.query == p.query and eh_loopback(q.hostname or "")):
            return True
    return False


def classificar(redirect_uris: list[str], nome: str = "", client_id: str = "") -> str:
    cfg = get_config()
    hosts = []
    for u in list(redirect_uris or []) + ([client_id] if client_id.startswith("https://") else []):
        try:
            hosts.append((urlparse(u).hostname or "").lower())
        except ValueError:
            continue
    n8n = [h.lower() for h in cfg.n8n_hosts]
    if "n8n" in (nome or "").lower() or any(h in n8n or any(h.endswith("." + x) for x in n8n) for h in hosts):
        return "n8n"
    uris = [u for u in redirect_uris or [] if isinstance(u, str)]
    for plat, rx in _OFICIAIS:
        if uris and all(rx.match(u) for u in uris):
            return plat
    if uris and all(eh_loopback(urlparse(u).hostname or "") for u in uris):
        return "local"
    return "outro"


async def obter(client_id: str) -> dict | None:
    if not client_id or len(client_id) > 500:
        return None
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM mcp_clients WHERE client_id = $1", client_id)
    cfg = get_config()
    if client_id.startswith("https://") and cfg.cimd_enabled:
        velho = row is None or row["cimd_buscado_em"] is None
        if not velho:
            async with db.pool().acquire() as conn:
                velho = bool(await conn.fetchval(
                    "SELECT cimd_buscado_em < NOW() - INTERVAL '24 hours' FROM mcp_clients WHERE client_id = $1", client_id))
        if velho:
            try:
                meta = await buscar_cimd(client_id)
            except ClienteInvalido as e:
                log.warning("CIMD recusado (%s): %s", client_id[:120], e.msg)
                return dict(row) if row else None
            uris = [u for u in meta.get("redirect_uris") or [] if redirect_valido(u)]
            if not uris:
                return dict(row) if row else None
            nome = str(meta.get("client_name") or urlparse(client_id).hostname or "")[:120]
            plat = classificar(uris, nome, client_id)
            async with db.pool().acquire() as conn:
                row = await conn.fetchrow(
                    """INSERT INTO mcp_clients (client_id, tipo, nome, redirect_uris, plataforma, metadata, cimd_buscado_em)
                       VALUES ($1, 'cimd', $2, $3, $4, $5, NOW())
                       ON CONFLICT (client_id) DO UPDATE SET nome = EXCLUDED.nome, redirect_uris = EXCLUDED.redirect_uris,
                           plataforma = CASE WHEN mcp_clients.tipo = 'estatico' THEN mcp_clients.plataforma
                                             ELSE EXCLUDED.plataforma END,
                           metadata = EXCLUDED.metadata, cimd_buscado_em = NOW()
                       RETURNING *""",
                    client_id, nome, uris, plat, {k: meta.get(k) for k in ("client_name", "client_uri", "logo_uri")})
    return dict(row) if row else None


async def _ip_publico(host: str) -> str | None:
    """IP público já validado (a conexão vai NESTE IP: sem segunda resolução de DNS). None = recusado."""
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, 443)
    except OSError:
        return None
    ips = sorted({i[4][0].split("%")[0] for i in infos})
    if not ips:
        return None
    if get_config().dev_inseguro:
        return ips[0]
    if not all(ipaddress.ip_address(ip).is_global for ip in ips):
        return None
    return ips[0]


async def buscar_cimd(url: str) -> dict:
    """Documento de metadados do cliente (client_id é uma URL HTTPS). Protegido contra SSRF."""
    p = urlparse(url)
    if p.scheme != "https" or not p.hostname or not p.path or p.path == "/" or p.username or p.port not in (None, 443):
        raise ClienteInvalido("client_id precisa ser uma URL https com caminho.")
    ip = await _ip_publico(p.hostname)
    if not ip:
        raise ClienteInvalido("Endereço do cliente não é público.")
    from .. import limits

    if not await limits.taxa("cimd_dia", "global", 500, 86400):
        raise ClienteInvalido("Muitos clientes novos hoje. Tente amanhã.")
    alvo = url.replace(p.netloc, f"[{ip}]" if ":" in ip else ip, 1)

    async def ler() -> bytes:
        # Conecta no IP validado (contra troca de DNS), com SNI e Host do nome; sem proxy do ambiente.
        async with httpx.AsyncClient(timeout=5, follow_redirects=False, trust_env=False) as cli:
            async with cli.stream("GET", alvo, headers={"Accept": "application/json", "Host": p.hostname},
                                  extensions={"sni_hostname": p.hostname}) as r:
                if r.status_code != 200:
                    raise ClienteInvalido(f"Documento do cliente respondeu {r.status_code}.")
                corpo = b""
                async for pedaco in r.aiter_bytes():
                    corpo += pedaco
                    if len(corpo) > 65536:
                        raise ClienteInvalido("Documento do cliente grande demais.")
                return corpo

    try:
        corpo = await asyncio.wait_for(ler(), timeout=8)  # tempo total, não por leitura
    except (httpx.HTTPError, asyncio.TimeoutError) as e:
        raise ClienteInvalido("Não consegui ler o documento do cliente.") from e
    try:
        meta = json.loads(corpo)
    except ValueError as e:
        raise ClienteInvalido("Documento do cliente não é JSON.") from e
    if not isinstance(meta, dict) or meta.get("client_id") != url:
        raise ClienteInvalido("client_id do documento não confere.")
    if not aceita_publico(meta):
        raise ClienteInvalido("Só clientes públicos (PKCE) são aceitos.")
    return meta


def aceita_publico(meta: dict) -> bool:
    """O cliente funciona como público (PKCE, sem segredo)? O documento do ChatGPT (08/12/2026) declara
    `token_endpoint_auth_method: private_key_jwt`, mas lista `none` em `token_endpoint_auth_methods_supported`:
    como o nosso servidor só anuncia `none`, ele usa `none`. Recusar só quem não aceita `none` de jeito nenhum."""
    metodo = meta.get("token_endpoint_auth_method")
    suportados = meta.get("token_endpoint_auth_methods_supported")
    if metodo in (None, "none"):
        return True
    return isinstance(suportados, list) and "none" in suportados


async def registrar(meta: dict, ip: str) -> dict:
    """Registro dinâmico (RFC 7591). Só cliente público; endereços de retorno conferidos."""
    if not isinstance(meta, dict):
        raise ClienteInvalido("Corpo inválido.")
    uris = meta.get("redirect_uris")
    if not isinstance(uris, list) or not uris or len(uris) > 10:
        raise ClienteInvalido("Informe de 1 a 10 redirect_uris.", "invalid_redirect_uri")
    if not all(redirect_valido(u) for u in uris):
        raise ClienteInvalido("redirect_uri inválido (https, ou http só em localhost).", "invalid_redirect_uri")
    metodo = meta.get("token_endpoint_auth_method") or "none"
    if metodo != "none":
        raise ClienteInvalido("Só clientes públicos: token_endpoint_auth_method = none.")
    grants = meta.get("grant_types") or ["authorization_code", "refresh_token"]
    if not set(grants) <= {"authorization_code", "refresh_token"}:
        raise ClienteInvalido("grant_types aceitos: authorization_code e refresh_token.")
    nome = str(meta.get("client_name") or "Cliente MCP")[:120]
    plat = classificar(uris, nome)
    client_id = "dcr_" + secrets.token_urlsafe(18)
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO mcp_clients (client_id, tipo, nome, redirect_uris, plataforma, metadata, registrado_ip)
               VALUES ($1, 'dcr', $2, $3, $4, $5, $6)""",
            client_id, nome, uris, plat,
            {k: meta.get(k) for k in ("client_uri", "logo_uri", "software_id", "software_version", "application_type")
             if isinstance(meta.get(k), str)}, (ip or "")[:64])
    return {"client_id": client_id, "client_name": nome, "redirect_uris": uris, "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
            "client_id_issued_at": int(__import__("time").time())}
