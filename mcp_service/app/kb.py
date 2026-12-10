"""Base de conhecimento: reaproveita a do Assistente IA (`ai_service`, rotas /api/interno/mcp/*).

Nada é copiado nem reindexado aqui. O serviço do assistente aplica a visibilidade (perfil, equipe,
usuário, publicado, validade, versão indexada) no SQL; o MCP acrescenta as próprias restrições
(categorias e documentos fora do MCP, em `mcp_kb_rules`) e limita o tamanho das respostas.
"""
from __future__ import annotations

import httpx

from . import tokens
from .config import get_config


class KbErro(Exception):
    def __init__(self, msg: str, status: int = 502):
        super().__init__(msg)
        self.msg = msg
        self.status = status


_cli: httpx.AsyncClient | None = None


def set_cliente(c: httpx.AsyncClient | None) -> None:
    global _cli
    _cli = c


def _cliente() -> httpx.AsyncClient:
    global _cli
    if _cli is None:
        _cli = httpx.AsyncClient(base_url=get_config().ai_service_url, timeout=15, follow_redirects=False)
    return _cli


def disponivel() -> bool:
    cfg = get_config()
    return bool(cfg.ai_service_url) and len(cfg.kb_secret) >= 32


async def _post(caminho: str, uid: int, corpo: dict) -> dict:
    if not disponivel():
        raise KbErro("A base de conhecimento não está configurada para o MCP.", 503)
    tok = tokens.assinar({"sub": str(uid)}, get_config().kb_secret, aud=tokens.AUD_KB, iss=tokens.ISS_MCP, vida_s=60)
    try:
        r = await _cliente().post(caminho, json=corpo, headers={"Authorization": f"Bearer {tok}"})
    except httpx.HTTPError as e:
        raise KbErro("A base de conhecimento não respondeu.", 503) from e
    if r.status_code == 404:
        raise KbErro("Documento não encontrado ou fora do seu acesso.", 404)
    if r.status_code >= 400:
        raise KbErro("A base de conhecimento recusou o pedido.", r.status_code)
    return r.json()


async def buscar(uid: int, pergunta: str, k: int, exclusoes: dict) -> dict:
    return await _post("/api/interno/mcp/conhecimento/buscar", uid, {
        "pergunta": pergunta, "k": k, "max_trecho": 1000,
        "excluir_categorias": sorted(exclusoes.get("categoria") or []),
        "excluir_docs": sorted(int(d) for d in exclusoes.get("documento") or [] if str(d).isdigit())})


async def ler(uid: int, doc_id: int, inicio: int, limite: int, exclusoes: dict) -> dict:
    return await _post("/api/interno/mcp/conhecimento/ler", uid, {
        "doc_id": doc_id, "inicio": inicio, "limite": limite,
        "excluir_categorias": sorted(exclusoes.get("categoria") or []),
        "excluir_docs": sorted(int(d) for d in exclusoes.get("documento") or [] if str(d).isdigit())})
