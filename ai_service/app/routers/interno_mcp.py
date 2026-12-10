"""Base de conhecimento para o MCP externo (`mcp_service/`), sem duplicar documentos nem índices.

Só o servidor MCP chama, com um token HS256 de até 60 s assinado com `AI_MCP_KB_SECRET`
(aud `dcz-ai-kb`, iss `dcz-mcp`). O usuário é carregado como no chat (identidade do painel,
perfil e equipes do assistente), e a busca usa o mesmo filtro de visibilidade no SQL, mais as
restrições próprias do MCP (categorias e documentos fora do MCP). Busca só textual: sem custo
de modelo. Sem a variável, as rotas respondem 404.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from .. import perm
from ..config import get_config
from ..knowledge import service as kb
from ..security import tokens

log = logging.getLogger("ai.interno_mcp")
router = APIRouter(prefix="/api/interno/mcp")
AUD = "dcz-ai-kb"
ISS = "dcz-mcp"


class Restricoes(BaseModel):
    excluir_categorias: list[str] = Field(default_factory=list, max_length=200)
    excluir_docs: list[int] = Field(default_factory=list, max_length=1000)


class Busca(Restricoes):
    pergunta: str = Field(min_length=2, max_length=500)
    k: int = Field(default=5, ge=1, le=10)
    max_trecho: int = Field(default=1200, ge=200, le=2000)


class Leitura(Restricoes):
    doc_id: int = Field(ge=1)
    inicio: int = Field(default=0, ge=0, le=5_000_000)
    limite: int = Field(default=4000, ge=200, le=8000)


async def _usuario(request: Request) -> perm.Usuario:
    segredo = get_config().mcp_kb_secret
    if len(segredo) < 32:
        raise HTTPException(404, "Não encontrado.")
    h = request.headers.get("authorization") or ""
    tok = h[7:].strip() if h.lower().startswith("bearer ") else ""
    try:
        claims = tokens.verificar(tok, segredo, aud=AUD, iss=ISS)
        uid = int(claims["sub"])
    except (tokens.TokenInvalido, KeyError, TypeError, ValueError):
        raise HTTPException(403, "Token inválido.") from None
    if int(claims.get("exp", 0)) - int(claims.get("iat", 0)) > 60:
        raise HTTPException(403, "Token inválido.")
    try:
        return await perm.carregar_usuario(uid)
    except Exception:  # noqa: BLE001
        log.warning("base de conhecimento para o MCP: usuário %s não carregou", uid)
        raise HTTPException(403, "Usuário indisponível.") from None


@router.post("/conhecimento/buscar")
async def buscar(dados: Busca, request: Request):
    u = await _usuario(request)
    if await perm.nivel(u, "conhecimento") == "bloqueado":
        return {"resultados": [], "aviso": "Sem acesso à base de conhecimento."}
    res = await kb.buscar_texto(u, dados.pergunta, dados.k, excluir_categorias=dados.excluir_categorias,
                                excluir_docs=dados.excluir_docs, max_trecho=dados.max_trecho)
    return {"resultados": res}


@router.post("/conhecimento/ler")
async def ler(dados: Leitura, request: Request):
    u = await _usuario(request)
    if await perm.nivel(u, "conhecimento") == "bloqueado":
        raise HTTPException(403, "Sem acesso à base de conhecimento.")
    doc = await kb.ler_publicado(u, dados.doc_id, inicio=dados.inicio, limite=dados.limite,
                                 excluir_categorias=dados.excluir_categorias, excluir_docs=dados.excluir_docs)
    if doc is None:
        raise HTTPException(404, "Documento não encontrado ou fora do seu acesso.")
    return doc
