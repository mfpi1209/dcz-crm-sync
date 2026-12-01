"""Tokens curtos entre o painel e o serviço do Assistente IA (cópia de ai_service/app/security/tokens.py;
teste cruzado em tests/test_assistente_ia.py garante que os dois lados se entendem).

JWT HS256 mínimo, sem dependência externa.

Dois sentidos, dois segredos e duas audiências:
- painel → serviço (`aud=dcz-ai`): o Flask emite para o navegador do usuário logado
  (`ASSISTENTE_IA_TOKEN_SECRET`), vida de até 5 min;
- serviço → painel (`aud=painel-gateway`): o serviço chama o gateway interno do Flask
  em nome de um usuário (`ASSISTENTE_IA_GATEWAY_SECRET`), vida de 60 s.

O algoritmo é fixo (HS256): o cabeçalho do token nunca escolhe o algoritmo.
O painel tem uma cópia compatível em `assistente_ia_tokens.py` (há teste cruzado).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

AUD_SERVICO = "dcz-ai"
AUD_GATEWAY = "painel-gateway"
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
    corpo.update({"aud": aud, "iss": iss, "iat": agora, "exp": agora + int(vida_s), "jti": secrets.token_hex(8)})
    cab = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    pl = _b64(json.dumps(corpo, separators=(",", ":"), ensure_ascii=False).encode())
    sig = hmac.new(segredo.encode(), f"{cab}.{pl}".encode(), hashlib.sha256).digest()
    return f"{cab}.{pl}.{_b64(sig)}"


def verificar(token: str, segredo: str, *, aud: str, iss: str | None = None) -> dict:
    if not token or len(segredo or "") < 32:
        raise TokenInvalido("token ausente")
    partes = token.split(".")
    if len(partes) != 3 or len(token) > 4096:
        raise TokenInvalido("formato")
    cab, pl, sig = partes
    try:
        header = json.loads(_unb64(cab))
    except Exception as e:  # noqa: BLE001
        raise TokenInvalido("cabeçalho") from e
    if header.get("alg") != "HS256":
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
    if exp - iat > MAX_VIDA_S:
        raise TokenInvalido("vida longa demais")
    return claims
