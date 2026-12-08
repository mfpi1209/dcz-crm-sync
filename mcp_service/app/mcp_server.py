"""Servidor MCP (SDK oficial `mcp` 2.x, servidor de baixo nível) sobre Streamable HTTP.

- Fala as duas eras do protocolo no mesmo endpoint (2026-07-28 sem sessão; 2025-03-26 a 2025-11-25
  com `initialize`), em modo sem estado e com resposta JSON: funciona com vários processos.
- O token vem do middleware de autenticação do SDK com o nosso verificador (tokens opacos do
  OAuth deste servidor ou credencial de automação). 401 leva `resource_metadata` (descoberta).
- `tools/list` mostra só as ferramentas que a pessoa pode chamar por esta conexão
  (cacheScope "private", ttl curto); `tools/call` decide de novo, do zero, a cada chamada.
- Sem recursos, prompts, sampling nem elicitation: nada de execução de comando, SQL livre ou proxy
  genérico para rotas internas. Só as ferramentas do catálogo.
"""
from __future__ import annotations

import json
import logging

import mcp_types as types
from mcp.server import Server, ServerRequestContext
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken, TokenVerifier

from .oauth import sessoes
from .tools import executor
from .tools.catalogo import CATALOGO, schema

log = logging.getLogger("mcp.server")
VERSAO = "1.0.0"
INSTRUCOES = (
    "Servidor do painel interno Eduit (Cruzeiro do Sul EAD). Você age em nome do usuário logado e só vê o que "
    "ele pode ver no painel, dentro do que o administrador liberou para o MCP. Venda = matrícula do relatório "
    "SIAA. Datas no formato AAAA-MM-DD (hora de Brasília). Ações que mudam dados podem voltar como 'pendente': "
    "nesse caso nada foi executado até a pessoa confirmar no painel; consulte com acao_status. Dados pessoais "
    "podem vir mascarados por política de privacidade: não tente reconstruí-los."
)


class Verificador(TokenVerifier):
    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            ident = await sessoes.verificar(token)
        except Exception:  # noqa: BLE001
            log.exception("verificação de token")
            return None
        if ident is None:
            return None
        from .config import get_config

        return AccessToken(token="[oculto]", client_id=ident.client_id, scopes=list(ident.escopos),
                           expires_at=ident.expira_em, resource=get_config().resource_url,
                           subject=str(ident.user_id), claims={"mcp": ident.para_json()})


def _identidade() -> sessoes.Identidade | None:
    tok = get_access_token()
    if tok is None or not tok.claims or "mcp" not in tok.claims:
        return None
    return sessoes.Identidade(**tok.claims["mcp"])


def _anotacoes(f) -> types.ToolAnnotations:
    return types.ToolAnnotations(
        title=f.titulo, read_only_hint=f.acao == "leitura",
        destructive_hint=f.risco in ("destrutiva", "privilegio") if f.acao == "escrita" else False,
        idempotent_hint=f.acao == "leitura", open_world_hint=False)


def _tool(f) -> types.Tool:
    return types.Tool(name=f.nome, title=f.titulo, description=f.descricao, input_schema=schema(f),
                      annotations=_anotacoes(f))


async def listar(ctx: ServerRequestContext, params: types.PaginatedRequestParams | None) -> types.ListToolsResult:
    ident = _identidade()
    if ident is None:
        return types.ListToolsResult(tools=[], ttl_ms=0, cache_scope="private")
    fs = sorted(await executor.visiveis(ident), key=lambda f: f.nome)
    return types.ListToolsResult(tools=[_tool(f) for f in fs], ttl_ms=30_000, cache_scope="private")


async def chamar(ctx: ServerRequestContext, params: types.CallToolRequestParams) -> types.CallToolResult:
    ident = _identidade()
    if ident is None:
        return types.CallToolResult(content=[types.TextContent(type="text", text="Não autenticado.")], is_error=True)
    if params.name not in CATALOGO:
        return types.CallToolResult(content=[types.TextContent(type="text", text="Ferramenta desconhecida.")],
                                    is_error=True)
    res = await executor.executar(ident, params.name, params.arguments or {})
    corpo = res.corpo()
    texto = json.dumps(corpo, ensure_ascii=False, default=str)
    return types.CallToolResult(content=[types.TextContent(type="text", text=texto)],
                                structured_content=corpo if res.ok else None, is_error=not res.ok)


def criar_servidor() -> Server:
    return Server("painel-eduit", version=VERSAO, instructions=INSTRUCOES, on_list_tools=listar, on_call_tool=chamar)
