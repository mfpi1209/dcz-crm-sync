"""Credenciais dos MCPs criptografadas no banco (Fernet = AES-128-CBC + HMAC).

A chave vem de `AI_CREDENTIALS_KEY` (fora do banco). Sem a chave, nada é gravado nem lido:
o cadastro de credencial falha com mensagem clara em vez de gravar em texto puro.
Rotação: `AI_CREDENTIALS_KEY` aceita várias chaves separadas por vírgula; a primeira cifra,
todas decifram (MultiFernet).
"""
from __future__ import annotations

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from ..config import get_config


class CredencialIndisponivel(Exception):
    pass


def _cifra() -> MultiFernet:
    chaves = [c.strip() for c in (get_config().credentials_key or "").split(",") if c.strip()]
    if not chaves:
        raise CredencialIndisponivel("AI_CREDENTIALS_KEY não configurada")
    try:
        return MultiFernet([Fernet(c.encode()) for c in chaves])
    except Exception as e:  # noqa: BLE001
        raise CredencialIndisponivel("AI_CREDENTIALS_KEY inválida") from e


def cifrar(texto: str) -> str:
    return _cifra().encrypt(texto.encode()).decode()


def decifrar(cifrado: str) -> str:
    try:
        return _cifra().decrypt(cifrado.encode()).decode()
    except InvalidToken as e:
        raise CredencialIndisponivel("credencial não decifra com a chave atual") from e


def mascarar(texto: str) -> str:
    if not texto:
        return ""
    return ("•" * 6) + texto[-4:] if len(texto) > 8 else "•" * 6
