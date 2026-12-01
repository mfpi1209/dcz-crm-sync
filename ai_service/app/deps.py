"""Dependências do FastAPI: identidade validada no backend a cada pedido."""
from __future__ import annotations

from fastapi import Depends, HTTPException, Request

from . import audit, painel, perm, settings_store
from .config import get_config
from .security import tokens

ISS_PAINEL = "painel"


def _bearer(request: Request) -> str:
    h = request.headers.get("authorization") or ""
    if h.lower().startswith("bearer "):
        return h[7:].strip()
    return ""


async def usuario_atual(request: Request) -> perm.Usuario:
    cfg = get_config()
    if not cfg.enabled:
        raise HTTPException(503, "O assistente está desligado.")
    try:
        claims = tokens.verificar(_bearer(request), cfg.token_secret, aud=tokens.AUD_SERVICO, iss=ISS_PAINEL)
        user_id = int(claims["sub"])
    except (tokens.TokenInvalido, KeyError, ValueError, TypeError):
        raise HTTPException(401, "Sessão do assistente expirada. Recarregue a página.") from None
    try:
        u = await perm.carregar_usuario(user_id, impersonado_por=claims.get("adm"))
    except painel.PainelErro as e:
        raise HTTPException(503, "Não foi possível confirmar seu acesso no painel agora.") from e
    if not u.pode_assistente:
        await audit.registrar("acesso_negado", ator_id=user_id, ator_nome=u.username,
                              alvo_tipo="assistente", detalhes={"motivo": "sem a página assistente_ia"})
        raise HTTPException(403, "Você não tem acesso ao Assistente IA.")
    request.state.usuario = u
    if claims.get("adm") is not None:
        audit.impersonado_por.set(int(claims["adm"]))
    return u


async def usuario_com_assistente_ligado(u: perm.Usuario = Depends(usuario_atual)) -> perm.Usuario:
    """Conversar exige o assistente ligado na Configuração (o admin continua acessando a gestão)."""
    s = await settings_store.todas()
    if not s.get("enabled"):
        raise HTTPException(503, "O assistente está desativado pelo administrador.")
    return u


def exige_nivel(recurso: str, minimo: str = "proprio"):
    async def dep(u: perm.Usuario = Depends(usuario_atual)) -> perm.Usuario:
        n = await perm.nivel(u, recurso)
        if perm._ORDEM[n] < perm._ORDEM[minimo]:
            await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username,
                                  alvo_tipo="recurso", alvo_id=recurso, detalhes={"nivel": n})
            raise HTTPException(403, "Sem permissão para esta área do assistente.")
        return u
    return dep


exige_admin = exige_nivel("configuracao", "total")
