"""Cliente do gateway interno do painel (Flask): identidade, equipes e ferramentas de dados.

O serviço nunca lê o banco do painel direto. Tudo passa por `/api/assistente/interno/*`,
que roda as MESMAS rotas dos dashboards com a sessão do próprio usuário (mesmas regras,
mesmos números, mesmas permissões) e aplica o escopo do assistente antes de devolver.

Cada chamada leva um token curto (60 s) assinado com `ASSISTENTE_IA_GATEWAY_SECRET`, com o
usuário e o escopo calculados AQUI (nunca pelo modelo). O painel tem 4 threads: no máximo
`AI_MAX_PAINEL_CALLS` chamadas do assistente ao mesmo tempo (semáforo no Redis).
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import httpx
from redis.exceptions import RedisError

from . import concurrency
from .config import get_config
from .redis_client import chave, redis
from .security import tokens

log = logging.getLogger("ai.painel")
_semaforo_local = asyncio.Semaphore(1)
ISS = "dcz-ai"
_cliente: httpx.AsyncClient | None = None


class PainelErro(Exception):
    def __init__(self, mensagem: str, status: int = 502):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status = status


def cliente() -> httpx.AsyncClient:
    global _cliente
    if _cliente is None:
        cfg = get_config()
        _cliente = httpx.AsyncClient(
            base_url=cfg.painel_internal_url, timeout=cfg.painel_timeout_s, follow_redirects=False,
        )
    return _cliente


def set_cliente(c: httpx.AsyncClient | None) -> None:
    global _cliente
    _cliente = c


def _token(user_id: int, extra: dict | None = None) -> str:
    claims = {"sub": str(user_id)}
    if extra:
        claims.update(extra)
    return tokens.assinar(claims, get_config().gateway_secret, aud=tokens.AUD_GATEWAY, iss=ISS, vida_s=60)


async def _chamar(metodo: str, caminho: str, user_id: int, *, corpo: dict | None = None,
                  extra: dict | None = None, pesada: bool = False) -> dict:
    cfg = get_config()
    local = None
    try:
        vaga = await concurrency.adquirir(
            "painel:pesada" if pesada else "painel", 1 if pesada else cfg.max_painel_calls,
            espera_s=min(cfg.painel_timeout_s, 15),
            motivo="O painel está ocupado agora; tente de novo em instantes.",
            ttl_s=int(cfg.painel_timeout_s) + 10,
        )
    except RedisError:
        # Redis fora: cai para 1 chamada por processo (o painel continua protegido)
        vaga = None
        local = _semaforo_local
        await local.acquire()
    try:
        r = await cliente().request(
            metodo, caminho, json=corpo,
            headers={"Authorization": f"Bearer {_token(user_id, extra)}", "Accept": "application/json"},
        )
    except httpx.TimeoutException as e:
        raise PainelErro("O painel demorou demais para responder.", 504) from e
    except httpx.HTTPError as e:
        raise PainelErro("Não foi possível falar com o painel.", 503) from e
    finally:
        if vaga is not None:
            await vaga.liberar()
        if local is not None:
            local.release()
    try:
        dados = r.json()
    except ValueError:
        dados = {}
    if r.status_code >= 400:
        raise PainelErro(dados.get("error") or f"Painel respondeu {r.status_code}", r.status_code)
    return dados


async def identidade(user_id: int, *, fresca: bool = False) -> dict:
    """Usuário do painel (papel, categoria, páginas, vínculo Kommo/Bwipo). Cache de 30 s no Redis."""
    k = chave("ident", user_id)
    if not fresca:
        try:
            em_cache = await redis().get(k)
            if em_cache:
                return json.loads(em_cache)
        except Exception:  # noqa: BLE001
            pass
    dados = await _chamar("GET", "/api/assistente/interno/identidade", user_id)
    try:
        await redis().set(k, json.dumps(dados), ex=30)
    except Exception:  # noqa: BLE001
        pass
    return dados


async def esquecer_identidade(user_id: int) -> None:
    try:
        await redis().delete(chave("ident", user_id))
    except Exception:  # noqa: BLE001
        pass


async def equipes(user_id: int, nomes: list[str]) -> dict[str, Any]:
    """Membros das equipes (grupos da Premiação): kommo_uids, app_user_ids, bwipo_ids e nomes."""
    if not nomes:
        return {"kommo_uids": [], "app_user_ids": [], "bwipo_ids": [], "membros": []}
    k = chave("equipe", "|".join(sorted(nomes)))
    try:
        em_cache = await redis().get(k)
        if em_cache:
            return json.loads(em_cache)
    except Exception:  # noqa: BLE001
        pass
    dados = await _chamar("POST", "/api/assistente/interno/equipes", user_id, corpo={"equipes": sorted(nomes)})
    try:
        await redis().set(k, json.dumps(dados), ex=60)
    except Exception:  # noqa: BLE001
        pass
    return dados


async def listar(user_id: int, o_que: str) -> dict:
    """Listas para a tela de administração: `usuarios` ou `equipes` (sem e-mail nem senha)."""
    return await _chamar("GET", f"/api/assistente/interno/listas/{o_que}", user_id)


async def ferramenta(user_id: int, nome: str, args: dict, escopo: dict, *, pesada: bool = False) -> dict:
    return await _chamar(
        "POST", f"/api/assistente/interno/ferramentas/{nome}", user_id,
        corpo={"args": args}, extra={"escopo": escopo}, pesada=pesada,
    )


async def referencia(user_id: int, nome: str, versao: str | None) -> tuple[str, int, bytes] | None:
    """Baixa o CSV gzip de uma referência. None = 304 (a versão informada continua valendo).

    Levanta PainelErro (404 inclusive). Download grande: timeout de 60 s e sem a vaga `painel:pesada`.
    """
    try:
        r = await cliente().request(
            "GET", f"/api/assistente/interno/referencias/{nome}",
            params={"versao": versao} if versao else None, timeout=60,
            headers={"Authorization": f"Bearer {_token(user_id)}", "Accept": "application/gzip"},
        )
    except httpx.TimeoutException as e:
        raise PainelErro("O painel demorou demais para responder.", 504) from e
    except httpx.HTTPError as e:
        raise PainelErro("Não foi possível falar com o painel.", 503) from e
    if r.status_code == 304:
        return None
    if r.status_code != 200:
        try:
            msg = r.json().get("error")
        except ValueError:
            msg = None
        raise PainelErro(msg or f"Painel respondeu {r.status_code}", r.status_code)
    try:
        linhas = int(r.headers.get("X-Ref-Linhas") or 0)
    except ValueError:
        linhas = 0
    return r.headers.get("X-Ref-Versao") or "", linhas, r.content


async def saude() -> dict:
    try:
        r = await cliente().get("/health", timeout=5)
        return {"ok": r.status_code == 200, "status": r.status_code}
    except httpx.HTTPError as e:
        return {"ok": False, "erro": type(e).__name__}
