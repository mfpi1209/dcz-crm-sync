"""Tokens curtos entre o painel, o servidor MCP e o Assistente IA (JWT HS256 mínimo, sem dependência externa).

Mesmo formato de `ai_service/app/security/tokens.py` e de `assistente_ia_tokens.py` do painel
(os serviços não importam um do outro; há teste cruzado em tests/test_mcp_externo.py).
O algoritmo é fixo (HS256): o cabeçalho do token nunca escolhe o algoritmo.

Audiências do MCP:
- serviço → painel, com `MCP_GATEWAY_SECRET`: `painel-mcp-gateway` (dados, 60 s) e
  `painel-mcp-pedido` (pedido de login, até 10 min);
- painel → serviço, com `MCP_PANEL_TOKEN_SECRET`: `dcz-mcp-login` (atestado de login, 2 min, uso único)
  e `dcz-mcp-admin` (tela de gestão, 5 min);
- serviço → Assistente IA, com `MCP_KB_SECRET`: `dcz-ai-kb` (base de conhecimento, 60 s).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

AUD_GATEWAY = "painel-mcp-gateway"
AUD_PEDIDO = "painel-mcp-pedido"
AUD_LOGIN = "dcz-mcp-login"
AUD_ADMIN = "dcz-mcp-admin"
AUD_KB = "dcz-ai-kb"
ISS_MCP = "dcz-mcp"
ISS_PAINEL = "painel"
MAX_VIDA_S = 600
FOLGA_S = 30


class TokenInvalido(Exception):
    pass


def _b64(dados: bytes) -> str:
    return base64.urlsafe_b64encode(dados).rstrip(b"=").decode("ascii")


def _unb64(texto: str) -> bytes:
    return base64.urlsafe_b64decode(texto + "=" * (-len(texto) % 4))


def assinar(claims: dict, segredo: str, *, aud: str, iss: str, vida_s: int) -> str:
    if len(segredo or "") < 32:
        raise ValueError("segredo curto demais")
    agora = int(time.time())
    corpo = dict(claims)
    corpo.update({"aud": aud, "iss": iss, "iat": agora, "exp": agora + int(vida_s), "jti": secrets.token_hex(12)})
    cab = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    pl = _b64(json.dumps(corpo, separators=(",", ":"), ensure_ascii=False).encode())
    sig = hmac.new(segredo.encode(), f"{cab}.{pl}".encode(), hashlib.sha256).digest()
    return f"{cab}.{pl}.{_b64(sig)}"


def verificar(token: str, segredo: str, *, aud: str, iss: str | None = None, max_vida_s: int = MAX_VIDA_S) -> dict:
    if not token or len(segredo or "") < 32:
        raise TokenInvalido("token ausente")
    partes = token.split(".")
    if len(partes) != 3 or len(token) > 8192:
        raise TokenInvalido("formato")
    cab, pl, sig = partes
    try:
        header = json.loads(_unb64(cab))
    except Exception as e:  # noqa: BLE001
        raise TokenInvalido("cabeçalho") from e
    if not isinstance(header, dict) or header.get("alg") != "HS256":
        raise TokenInvalido("algoritmo")
    esperado = hmac.new(segredo.encode(), f"{cab}.{pl}".encode(), hashlib.sha256).digest()
    try:
        recebido = _unb64(sig)
    except Exception as e:  # noqa: BLE001
        raise TokenInvalido("assinatura") from e
    if not hmac.compare_digest(esperado, recebido):
        raise TokenInvalido("assinatura")
    try:
        claims = json.loads(_unb64(pl))
    except Exception as e:  # noqa: BLE001
        raise TokenInvalido("corpo") from e
    if not isinstance(claims, dict):
        raise TokenInvalido("corpo")
    agora = int(time.time())
    if claims.get("aud") != aud:
        raise TokenInvalido("audiência")
    if iss is not None and claims.get("iss") != iss:
        raise TokenInvalido("emissor")
    exp, iat = claims.get("exp"), claims.get("iat")
    if not isinstance(exp, int) or not isinstance(iat, int):
        raise TokenInvalido("datas")
    if exp < agora - FOLGA_S or iat > agora + FOLGA_S:
        raise TokenInvalido("expirado")
    if exp - iat > max_vida_s:
        raise TokenInvalido("vida longa demais")
    return claims


def hash_token(token: str) -> str:
    """Hash guardado no banco no lugar do token opaco (o token em si nunca é guardado)."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def novo_segredo(prefixo: str, bytes_: int = 32) -> str:
    return f"{prefixo}_{secrets.token_urlsafe(bytes_)}"
