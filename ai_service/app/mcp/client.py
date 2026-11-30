"""Cliente MCP (transporte Streamable HTTP), com conexão própria e autenticada do serviço.

Fala as duas gerações da especificação:
- com sessão (2025-03-26 a 2025-11-25): `initialize` → `Mcp-Session-Id` → `notifications/initialized`;
- sem sessão (2026-07-28): `server/discover` e `_meta` em cada pedido, cabeçalhos
  `MCP-Protocol-Version`, `Mcp-Method` e `Mcp-Name`.
Tenta a primeira; se o servidor não conhece `initialize`, usa a segunda.

Segurança: toda requisição passa por `ssrf.requisicao_segura` (IP público validado, sem
redirecionamento), resposta limitada a 2 MB, timeout por integração. A credencial só existe
em memória durante a chamada e nunca vai para log nem para o modelo.
"""
from __future__ import annotations

import itertools
import json
import time
from dataclasses import dataclass, field
from typing import Any

import httpx

from ..security import ssrf
from ..security.redact import redigir

VERSOES_COM_SESSAO = ("2025-11-25", "2025-06-18", "2025-03-26")
VERSAO_SEM_SESSAO = "2026-07-28"
MAX_BYTES = 2 * 1024 * 1024
CLIENTE_INFO = {"name": "eduit-assistente-ia", "version": "1.0.0"}
_ids = itertools.count(1)


class ErroMCP(Exception):
    def __init__(self, mensagem: str, temporario: bool = True):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.temporario = temporario


@dataclass
class Conexao:
    url: str
    headers_auth: dict[str, str]
    timeout_s: float
    versao: str | None = None
    sessao: str | None = None
    servidor: dict = field(default_factory=dict)
    criada_em: float = field(default_factory=time.monotonic)


async def _ler_resposta(resp: httpx.Response, id_req: int | None) -> dict | None:
    tipo = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
    corpo = bytearray()
    async for pedaco in resp.aiter_bytes():
        corpo += pedaco
        if len(corpo) > MAX_BYTES:
            await resp.aclose()
            raise ErroMCP("Resposta do MCP maior que o limite (2 MB).", temporario=False)
    await resp.aclose()
    if id_req is None:
        return None
    if tipo == "text/event-stream":
        for bloco in corpo.decode("utf-8", "replace").replace("\r\n", "\n").split("\n\n"):
            dados = "\n".join(l[5:].lstrip() for l in bloco.split("\n") if l.startswith("data:"))
            if not dados:
                continue
            try:
                msg = json.loads(dados)
            except ValueError:
                continue
            if isinstance(msg, dict) and msg.get("id") == id_req:
                return msg
        raise ErroMCP("O MCP não enviou a resposta do pedido.")
    if not corpo:
        raise ErroMCP("O MCP respondeu vazio.")
    try:
        msg = json.loads(bytes(corpo))
    except ValueError as e:
        raise ErroMCP("O MCP respondeu algo que não é JSON.") from e
    if isinstance(msg, list):
        msg = next((m for m in msg if isinstance(m, dict) and m.get("id") == id_req), None)
    if not isinstance(msg, dict):
        raise ErroMCP("Resposta do MCP fora do formato JSON-RPC.")
    return msg


async def _post(c: Conexao, cli: httpx.AsyncClient, metodo: str, params: dict | None, *,
                notificacao: bool = False, nome: str | None = None) -> dict | None:
    id_req = None if notificacao else next(_ids)
    corpo: dict[str, Any] = {"jsonrpc": "2.0", "method": metodo}
    if params is not None:
        corpo["params"] = params
    if id_req is not None:
        corpo["id"] = id_req
    h = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", **c.headers_auth}
    if c.versao:
        h["MCP-Protocol-Version"] = c.versao
    if c.sessao:
        h["Mcp-Session-Id"] = c.sessao
    if c.versao == VERSAO_SEM_SESSAO:
        h["Mcp-Method"] = metodo
        if nome:
            h["Mcp-Name"] = nome
    try:
        resp = await ssrf.requisicao_segura(cli, "POST", c.url, headers=h,
                                            content=json.dumps(corpo).encode(), stream=True)
    except ssrf.UrlBloqueada as e:
        raise ErroMCP(f"Endereço bloqueado: {e}", temporario=False) from e
    except httpx.TimeoutException as e:
        raise ErroMCP("O MCP não respondeu dentro do tempo limite.") from e
    except httpx.HTTPError as e:
        raise ErroMCP("Falha de conexão com o MCP.") from e
    if resp.status_code in (401, 403):
        await resp.aclose()
        raise ErroMCP("O MCP recusou a credencial (HTTP %d)." % resp.status_code, temporario=False)
    if resp.status_code == 404 and c.sessao:
        await resp.aclose()
        raise ErroMCP("sessao_expirada")
    if resp.status_code >= 400:
        texto = (await resp.aread())[:300].decode("utf-8", "replace")
        await resp.aclose()
        raise ErroMCP(f"O MCP respondeu HTTP {resp.status_code}: {redigir(texto, 200)}",
                      temporario=resp.status_code >= 500)
    if metodo == "initialize":
        sid = resp.headers.get("mcp-session-id")
        if sid:
            c.sessao = sid
    msg = await _ler_resposta(resp, id_req)
    if msg is None:
        return None
    if "error" in msg:
        err = msg["error"] or {}
        raise ErroMCP(f"Erro do MCP ({err.get('code')}): {redigir(err.get('message', ''), 300)}",
                      temporario=False) from None
    return msg.get("result") or {}


def _meta(c: Conexao) -> dict:
    return {"io.modelcontextprotocol/protocolVersion": VERSAO_SEM_SESSAO,
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": CLIENTE_INFO}


async def conectar(c: Conexao, cli: httpx.AsyncClient) -> Conexao:
    """Negocia a versão. Guarda a sessão (se houver) na conexão."""
    try:
        r = await _post(c, cli, "initialize", {
            "protocolVersion": VERSOES_COM_SESSAO[0], "capabilities": {}, "clientInfo": CLIENTE_INFO,
        })
        versao = (r or {}).get("protocolVersion") or VERSOES_COM_SESSAO[0]
        if versao not in VERSOES_COM_SESSAO and versao != VERSAO_SEM_SESSAO:
            raise ErroMCP(f"Versão do protocolo não suportada: {versao}", temporario=False)
        c.versao = versao
        c.servidor = (r or {}).get("serverInfo") or {}
        if versao != VERSAO_SEM_SESSAO:
            await _post(c, cli, "notifications/initialized", None, notificacao=True)
        return c
    except ErroMCP as e:
        if "credencial" in e.mensagem or "bloqueado" in e.mensagem.lower():
            raise
        primeiro = e
    # servidor sem sessão (2026-07-28)
    c.versao, c.sessao = VERSAO_SEM_SESSAO, None
    try:
        r = await _post(c, cli, "server/discover", {"_meta": _meta(c)})
    except ErroMCP:
        raise primeiro from None
    c.servidor = (r or {}).get("serverInfo") or (r or {}).get("_meta", {}).get("io.modelcontextprotocol/serverInfo") or {}
    return c


def _params(c: Conexao, params: dict) -> dict:
    if c.versao == VERSAO_SEM_SESSAO:
        return {**params, "_meta": _meta(c)}
    return params


async def listar_ferramentas(c: Conexao, cli: httpx.AsyncClient, max_paginas: int = 20) -> list[dict]:
    ferramentas: list[dict] = []
    cursor = None
    for _ in range(max_paginas):
        params = {"cursor": cursor} if cursor else {}
        r = await _post(c, cli, "tools/list", _params(c, params))
        ferramentas += [t for t in (r or {}).get("tools") or [] if isinstance(t, dict) and t.get("name")]
        cursor = (r or {}).get("nextCursor")
        if not cursor:
            break
    return ferramentas


async def chamar_ferramenta(c: Conexao, cli: httpx.AsyncClient, nome: str, argumentos: dict) -> dict:
    r = await _post(c, cli, "tools/call", _params(c, {"name": nome, "arguments": argumentos}), nome=nome)
    if (r or {}).get("resultType") == "input_required":
        raise ErroMCP("A ferramenta pediu interação adicional, que o assistente não suporta.", temporario=False)
    return r or {}


async def encerrar(c: Conexao, cli: httpx.AsyncClient) -> None:
    if not c.sessao:
        return
    try:
        resp = await ssrf.requisicao_segura(
            cli, "DELETE", c.url,
            headers={"Mcp-Session-Id": c.sessao, "MCP-Protocol-Version": c.versao or "", **c.headers_auth},
        )
        await resp.aclose()
    except Exception:  # noqa: BLE001
        pass
    c.sessao = None


def dados_do_resultado(r: dict) -> Any:
    """Conteúdo estruturado quando houver; senão o texto (e JSON dentro do texto, se der)."""
    if isinstance(r.get("structuredContent"), (dict, list)):
        return r["structuredContent"]
    textos = [b.get("text", "") for b in r.get("content") or [] if isinstance(b, dict) and b.get("type") == "text"]
    texto = "\n".join(textos)
    try:
        return json.loads(texto)
    except ValueError:
        return texto
