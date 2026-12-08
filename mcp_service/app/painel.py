"""Cliente do gateway do painel (`/api/mcp/interno/*`, routes/mcp_externo.py).

Cada pedido leva um token de 60 s com o usuário, a ferramenta, o escopo já decidido aqui e as
categorias pessoais autorizadas. No máximo `MCP_MAX_PAINEL_CALLS` pedidos ao mesmo tempo
(somando todos os processos), com espera curta: o painel tem 4 threads e o login vem primeiro.
"""
from __future__ import annotations

import json
import logging
from typing import Any

import httpx

from . import limits, tokens
from .config import get_config
from .redis_client import chave, redis

log = logging.getLogger("mcp.painel")
_cli: httpx.AsyncClient | None = None


class PainelErro(Exception):
    def __init__(self, msg: str, status: int = 502):
        super().__init__(msg)
        self.msg = msg
        self.status = status


def cliente() -> httpx.AsyncClient:
    global _cli
    if _cli is None:
        cfg = get_config()
        _cli = httpx.AsyncClient(base_url=cfg.painel_internal_url, timeout=cfg.painel_timeout_s,
                                 follow_redirects=False, headers={"User-Agent": "dcz-mcp"})
    return _cli


def set_cliente(c: httpx.AsyncClient | None) -> None:
    global _cli
    _cli = c


async def fechar() -> None:
    global _cli
    if _cli is not None:
        await _cli.aclose()
        _cli = None


def _token(uid: int, extra: dict | None = None) -> str:
    return tokens.assinar({"sub": str(uid), **(extra or {})}, get_config().gateway_secret,
                          aud=tokens.AUD_GATEWAY, iss=tokens.ISS_MCP, vida_s=60)


async def _pedir(metodo: str, caminho: str, uid: int, *, extra: dict | None = None, corpo: dict | None = None) -> Any:
    cfg = get_config()
    try:
        # Em timeout a vaga fica presa até vencer: o gunicorn continua o pedido e a thread segue ocupada.
        async with limits.vaga("painel", cfg.max_painel_calls, ttl_s=cfg.painel_timeout_s + 60,
                               espera_s=cfg.painel_espera_s, manter_em=(httpx.TimeoutException,)):
            r = await cliente().request(metodo, caminho, json=corpo,
                                        headers={"Authorization": f"Bearer {_token(uid, extra)}"})
    except limits.Ocupado as e:
        raise PainelErro("O painel está ocupado agora. Tente de novo em alguns segundos.", 429) from e
    except httpx.TimeoutException as e:
        raise PainelErro("O painel demorou demais para responder.", 504) from e
    except httpx.HTTPError as e:
        raise PainelErro("O painel não respondeu.", 503) from e
    try:
        dados = r.json()
    except (json.JSONDecodeError, ValueError):
        dados = None
    if r.status_code >= 400:
        msg = (dados or {}).get("error") if isinstance(dados, dict) else None
        if r.status_code == 404 and not msg:
            msg = "O MCP está desligado no painel."
        raise PainelErro(str(msg or f"O painel recusou ({r.status_code})."), r.status_code)
    return dados


async def identidade(uid: int, *, fresca: bool = False) -> dict:
    k = chave("ident", uid)
    if not fresca:
        try:
            em_cache = await redis().get(k)
            if em_cache:
                return json.loads(em_cache)
        except Exception:  # noqa: BLE001
            pass
    dados = await _pedir("GET", "/api/mcp/interno/identidade", uid)
    try:
        await redis().set(k, json.dumps(dados), ex=60)
    except Exception:  # noqa: BLE001
        pass
    return dados


async def esquecer_identidade(uid: int) -> None:
    try:
        await redis().delete(chave("ident", uid))
    except Exception:  # noqa: BLE001
        pass


async def equipes(uid: int, nomes: list[str]) -> dict:
    if not nomes:
        return {"kommo_uids": [], "app_user_ids": [], "bwipo_ids": []}
    k = chave("equipes", ",".join(sorted(nomes))[:500])
    try:
        em_cache = await redis().get(k)
        if em_cache:
            return json.loads(em_cache)
    except Exception:  # noqa: BLE001
        pass
    dados = await _pedir("POST", "/api/mcp/interno/equipes", uid, corpo={"equipes": nomes})
    try:
        await redis().set(k, json.dumps(dados), ex=120)
    except Exception:  # noqa: BLE001
        pass
    return dados


async def listas(uid: int, o_que: str) -> list[dict]:
    dados = await _pedir("GET", f"/api/mcp/interno/listas/{o_que}", uid)
    return list((dados or {}).get("itens") or [])


async def ferramenta(uid: int, nome: str, args: dict, escopo: dict, pii: list[str], *, rota: str = "ferramentas",
                     acao: str = "leitura") -> dict:
    """rota: ferramentas (leitura), acoes (escrita) ou previas (antes/depois de uma ação)."""
    extra = {"ferramenta": nome, "escopo": escopo, "pii": pii, "acao": acao}
    return await _pedir("POST", f"/api/mcp/interno/{rota}/{nome}", uid, extra=extra, corpo={"args": args})
