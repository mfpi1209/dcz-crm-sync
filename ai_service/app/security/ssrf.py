"""Proteção contra SSRF para os endereços que o administrador cadastra (MCP) e os links da base.

- só https (http apenas com AI_ALLOW_PRIVATE_URLS=1, que é para teste local);
- sem usuário/senha na URL;
- o nome é resolvido e TODOS os IPs precisam ser públicos (bloqueia loopback, redes
  privadas, link-local/metadados 169.254.169.254, CGNAT, multicast, reservados, IPv6 ULA
  e IPv4 mapeado);
- a conexão é feita no IP já validado (o nome não é resolvido de novo: evita DNS rebinding),
  com o nome original no Host e no SNI do TLS;
- redirecionamento nunca é seguido.
"""
from __future__ import annotations

import asyncio
import ipaddress
import socket
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

import httpx

from ..config import get_config

NOMES_BLOQUEADOS = {
    "localhost", "localhost.localdomain", "metadata", "metadata.google.internal",
    "instance-data", "instance-data.ec2.internal",
}
_REDE_CGNAT = ipaddress.ip_network("100.64.0.0/10")
# NAT64, 6to4, Teredo e NAT64 local: podem embutir um IPv4 interno (ex.: 169.254.169.254).
_REDES_TRANSICAO = [ipaddress.ip_network(n) for n in ("64:ff9b::/96", "64:ff9b:1::/48", "2002::/16", "2001::/32")]


class UrlBloqueada(Exception):
    pass


@dataclass
class Destino:
    url: str          # URL original
    host: str
    porta: int
    ip: str
    url_ip: str       # mesma URL apontando para o IP validado


def ip_publico(ip: str) -> bool:
    a = ipaddress.ip_address(ip)
    if isinstance(a, ipaddress.IPv6Address) and a.ipv4_mapped:
        a = a.ipv4_mapped
    if isinstance(a, ipaddress.IPv4Address) and a in _REDE_CGNAT:
        return False
    if isinstance(a, ipaddress.IPv6Address) and any(a in r for r in _REDES_TRANSICAO):
        return False
    return a.is_global and not (
        a.is_private or a.is_loopback or a.is_link_local or a.is_multicast
        or a.is_reserved or a.is_unspecified
    )


def _checar_forma(url: str) -> tuple[str, str, int]:
    if not url or len(url) > 2048:
        raise UrlBloqueada("URL vazia ou longa demais")
    partes = urlsplit(url.strip())
    permitir_privado = get_config().allow_private_mcp
    esquemas = {"https", "http"} if permitir_privado else {"https"}
    if partes.scheme not in esquemas:
        raise UrlBloqueada("só https é aceito")
    if partes.username or partes.password:
        raise UrlBloqueada("URL não pode ter usuário/senha")
    host = (partes.hostname or "").strip().lower().rstrip(".")
    if not host:
        raise UrlBloqueada("URL sem servidor")
    if not permitir_privado and (host in NOMES_BLOQUEADOS or host.endswith(".internal") or host.endswith(".local")):
        raise UrlBloqueada("servidor interno não é permitido")
    porta = partes.port or (443 if partes.scheme == "https" else 80)
    return partes.scheme, host, porta


async def resolver(url: str) -> Destino:
    esquema, host, porta = _checar_forma(url)
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, porta, type=socket.SOCK_STREAM)
    except socket.gaierror as e:
        raise UrlBloqueada("o nome do servidor não resolve") from e
    ips = sorted({i[4][0] for i in infos})
    if not ips:
        raise UrlBloqueada("o nome do servidor não resolve")
    if not get_config().allow_private_mcp:
        for ip in ips:
            if not ip_publico(ip):
                raise UrlBloqueada("o endereço aponta para rede interna ou reservada")
    ip = ips[0]
    partes = urlsplit(url.strip())
    ip_host = f"[{ip}]" if ":" in ip else ip
    netloc = f"{ip_host}:{porta}"
    url_ip = urlunsplit((esquema, netloc, partes.path or "/", partes.query, ""))
    return Destino(url=url, host=host, porta=porta, ip=ip, url_ip=url_ip)


async def requisicao_segura(
    cliente: httpx.AsyncClient,
    metodo: str,
    url: str,
    *,
    headers: dict | None = None,
    content: bytes | None = None,
    stream: bool = False,
) -> httpx.Response:
    """Faz a requisição no IP validado. Redirecionamento vira erro."""
    destino = await resolver(url)
    h = dict(headers or {})
    h["Host"] = destino.host if destino.porta in (80, 443) else f"{destino.host}:{destino.porta}"
    req = cliente.build_request(
        metodo, destino.url_ip, headers=h, content=content,
        extensions={"sni_hostname": destino.host},
    )
    resp = await cliente.send(req, stream=stream, follow_redirects=False)
    if 300 <= resp.status_code < 400:
        await resp.aclose()
        raise UrlBloqueada("o servidor tentou redirecionar (não é seguido)")
    return resp
