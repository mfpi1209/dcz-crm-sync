"""Integrações MCP (só administrador): cadastro, teste, catálogo, ferramentas e erros."""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from .. import audit, db, perm
from ..deps import exige_admin
from ..mcp import classificar, service
from ..security import crypto
from ..tools import mcp_tools

router = APIRouter(prefix="/api/admin/integracoes")


class Integracao(BaseModel):
    name: str | None = Field(default=None, max_length=80)
    description: str | None = Field(default=None, max_length=1000)
    url: str | None = Field(default=None, max_length=2048)
    transport: str | None = None
    auth_type: str | None = None
    auth_header_name: str | None = Field(default=None, max_length=60)
    credencial: str | None = Field(default=None, max_length=8000)
    active: bool | None = None
    allowed_profiles: list[str] | None = None
    max_calls_per_minute: int | None = None
    timeout_s: int | None = None
    deal_url_template: str | None = Field(default=None, max_length=500)


def _detalhes(d: dict) -> dict:
    d = dict(d)
    if d.get("credencial"):
        d["credencial"] = "(alterada)"
    d.pop("credentials_enc", None)
    return d


@router.get("")
async def listar(u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch("SELECT * FROM ai_integrations ORDER BY name")
        contagem = {r["integration_id"]: dict(r) for r in await conn.fetch(
            """SELECT integration_id, COUNT(*) total, COUNT(*) FILTER (WHERE enabled) ligadas,
                      COUNT(*) FILTER (WHERE needs_review) revisar FROM ai_integration_tools
               WHERE removed_at IS NULL GROUP BY integration_id""")}
    out = []
    for r in linhas:
        d = service.publico(dict(r))
        d["ferramentas"] = contagem.get(r["id"], {"total": 0, "ligadas": 0, "revisar": 0})
        out.append(d)
    return {"integracoes": out}


@router.post("")
async def criar(dados: Integracao, request: Request, u: perm.Usuario = Depends(exige_admin)):
    bruto = dados.model_dump(exclude_none=True)
    for obrig in ("name", "url"):
        if not bruto.get(obrig):
            raise HTTPException(400, f"Campo obrigatório: {obrig}.")
    bruto.setdefault("auth_type", "bearer")
    try:
        limpos = await service.validar_cadastro(bruto)
    except (ValueError, crypto.CredencialIndisponivel) as e:
        raise HTTPException(400, str(e)) from e
    limpos.setdefault("active", False)
    cols = list(limpos)
    async with db.pool().acquire() as conn:
        try:
            r = await conn.fetchrow(
                f"INSERT INTO ai_integrations ({', '.join(cols)}, created_by) VALUES "
                f"({', '.join(f'${i + 1}' for i in range(len(cols)))}, ${len(cols) + 1}) RETURNING *",
                *[limpos[c] for c in cols], u.id)
        except Exception as e:  # noqa: BLE001
            if "unique" in str(e).lower():
                raise HTTPException(409, "Já existe integração com esse nome.") from e
            raise
    await audit.registrar("integracao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=r["id"], detalhes={"criada": _detalhes(bruto)},
                          ip=request.client.host if request.client else None)
    return service.publico(dict(r))


@router.patch("/{integ_id}")
async def alterar(integ_id: int, dados: Integracao, request: Request, u: perm.Usuario = Depends(exige_admin)):
    bruto = dados.model_dump(exclude_none=True)
    try:
        limpos = await service.validar_cadastro(bruto)
    except (ValueError, crypto.CredencialIndisponivel) as e:
        raise HTTPException(400, str(e)) from e
    if not limpos:
        raise HTTPException(400, "Nada para alterar.")
    cols = list(limpos)
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            f"UPDATE ai_integrations SET {', '.join(f'{c} = ${i + 2}' for i, c in enumerate(cols))}, updated_at = NOW() "
            f"WHERE id = $1 RETURNING *", integ_id, *[limpos[c] for c in cols])
    if not r:
        raise HTTPException(404, "Integração não encontrada.")
    await audit.registrar("integracao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=integ_id, detalhes=_detalhes(bruto),
                          ip=request.client.host if request.client else None)
    return service.publico(dict(r))


@router.delete("/{integ_id}")
async def apagar(integ_id: int, request: Request, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        r = await conn.execute("DELETE FROM ai_integrations WHERE id = $1", integ_id)
    if r.endswith(" 0"):
        raise HTTPException(404, "Integração não encontrada.")
    await audit.registrar("integracao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=integ_id, detalhes={"apagada": True},
                          ip=request.client.host if request.client else None)
    return {"ok": True}


@router.post("/{integ_id}/testar")
async def testar(integ_id: int, u: perm.Usuario = Depends(exige_admin)):
    try:
        return await service.testar(integ_id)
    except ValueError as e:
        raise HTTPException(404, str(e)) from e


@router.post("/{integ_id}/catalogo")
async def catalogo(integ_id: int, u: perm.Usuario = Depends(exige_admin)):
    try:
        r = await service.atualizar_catalogo(integ_id)
    except ValueError as e:
        raise HTTPException(502, str(e)) from e
    await audit.registrar("catalogo_atualizado", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=integ_id, detalhes=r)
    return r


def _ferramenta_publica(r) -> dict:
    d = dict(r)
    d["bloqueio"] = classificar.bloqueio(r["classification_auto"], r["classification"], r["no_comm_side_effects"])
    d["tool_key"] = mcp_tools.tool_key(r["integration_id"], r["name"])
    d["nome_no_modelo"] = mcp_tools.nome_modelo(r["integration_id"], r["name"])
    for k in ("first_seen_at", "last_seen_at", "removed_at", "updated_at"):
        d[k] = d[k].isoformat() if d.get(k) else None
    return d


@router.get("/{integ_id}/ferramentas")
async def ferramentas(integ_id: int, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch("SELECT * FROM ai_integration_tools WHERE integration_id = $1 ORDER BY name", integ_id)
    return {"ferramentas": [_ferramenta_publica(r) for r in linhas]}


@router.get("/{integ_id}/erros")
async def erros(integ_id: int, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            "SELECT at, operation, message FROM ai_integration_errors WHERE integration_id = $1 ORDER BY at DESC LIMIT 100",
            integ_id)
    return {"erros": [{"at": r["at"].isoformat(), "operacao": r["operation"], "mensagem": r["message"]} for r in linhas]}


class MudancaFerramenta(BaseModel):
    enabled: bool | None = None
    classification: str | None = None
    allowed_profiles: list[str] | None = None
    scope_policy: str | None = None
    owner_arg: str | None = Field(default=None, max_length=100)
    owner_result_path: str | None = Field(default=None, max_length=200)
    items_path: str | None = Field(default=None, max_length=200)
    deal_id_arg: str | None = Field(default=None, max_length=100)
    state_tool: str | None = Field(default=None, max_length=128)
    state_id_arg: str | None = Field(default=None, max_length=100)
    no_comm_side_effects: bool | None = None
    max_calls_per_run: int | None = Field(default=None, ge=1, le=50)
    revisada: bool | None = None


@router.patch("/ferramentas/{tool_id}")
async def alterar_ferramenta(tool_id: int, d: MudancaFerramenta, request: Request, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        atual = await conn.fetchrow("SELECT * FROM ai_integration_tools WHERE id = $1", tool_id)
    if not atual:
        raise HTTPException(404, "Ferramenta não encontrada.")
    mud = d.model_dump(exclude_none=True)
    sets: dict = {}
    if "classification" in mud:
        if mud["classification"] not in ("leitura", "escrita", "comunicacao_externa"):
            raise HTTPException(400, "Classificação inválida.")
        if atual["classification_auto"] == "comunicacao_externa" and mud["classification"] != "comunicacao_externa":
            raise HTTPException(400, "Ferramenta de comunicação com clientes não pode ser reclassificada.")
        if (atual["classification_auto"] == "escrita" and mud["classification"] == "leitura"
                and (atual["annotations"] or {}).get("readOnlyHint") is not True):
            raise HTTPException(400, "Só dá para tratar como leitura uma ferramenta que o servidor MCP declara "
                                     "como somente leitura (readOnlyHint).")
        sets["classification"] = mud["classification"]
    if "allowed_profiles" in mud:
        sets["allowed_profiles"] = sorted({p for p in mud["allowed_profiles"] if p in perm.PERFIS} | {"admin"})
    if "scope_policy" in mud:
        if mud["scope_policy"] not in ("sem_garantia", "livre", "por_dono"):
            raise HTTPException(400, "Política de escopo inválida.")
        sets["scope_policy"] = mud["scope_policy"]
    props = set(((atual["input_schema"] or {}).get("properties") or {}).keys())
    for campo in ("owner_arg", "deal_id_arg", "state_id_arg"):
        if campo in mud:
            v = mud[campo].strip() or None
            if v and campo != "state_id_arg" and v not in props:
                raise HTTPException(400, f"{campo}: '{v}' não é parâmetro desta ferramenta.")
            sets[campo] = v
    for campo in ("owner_result_path", "items_path", "state_tool"):
        if campo in mud:
            sets[campo] = mud[campo].strip() or None
    if sets.get("state_tool"):
        async with db.pool().acquire() as conn:
            leitura = await conn.fetchrow(
                "SELECT classification, classification_auto FROM ai_integration_tools WHERE integration_id = $1 "
                "AND name = $2 AND removed_at IS NULL", atual["integration_id"], sets["state_tool"])
        if not leitura or leitura["classification"] != "leitura" or leitura["classification_auto"] == "comunicacao_externa":
            raise HTTPException(400, "A ferramenta de leitura do negócio precisa existir no catálogo e ser de leitura.")
    if "no_comm_side_effects" in mud:
        sets["no_comm_side_effects"] = mud["no_comm_side_effects"]
    if "max_calls_per_run" in mud:
        sets["max_calls_per_run"] = mud["max_calls_per_run"]
    if mud.get("revisada"):
        sets["needs_review"] = False
    if "enabled" in mud:
        if mud["enabled"]:
            classe = sets.get("classification", atual["classification"])
            atestou = sets.get("no_comm_side_effects", atual["no_comm_side_effects"])
            motivo = classificar.bloqueio(atual["classification_auto"], classe, atestou)
            if motivo:
                await audit.registrar("ferramenta_bloqueada", ator_id=u.id, ator_nome=u.username,
                                      alvo_tipo="ferramenta", alvo_id=tool_id, detalhes={"motivo": motivo})
                raise HTTPException(400, motivo)
            if sets.get("needs_review", atual["needs_review"]):
                raise HTTPException(400, "O schema mudou: marque como revisada antes de ligar.")
            if atual["removed_at"]:
                raise HTTPException(400, "A ferramenta não existe mais no servidor MCP.")
        sets["enabled"] = mud["enabled"]
    if not sets:
        raise HTTPException(400, "Nada para alterar.")
    cols = list(sets)
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            f"UPDATE ai_integration_tools SET {', '.join(f'{c} = ${i + 2}' for i, c in enumerate(cols))}, "
            f"updated_at = NOW() WHERE id = $1 RETURNING *", tool_id, *[sets[c] for c in cols])
    await perm.invalidar()
    await audit.registrar("ferramenta_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="ferramenta",
                          alvo_id=f"{atual['integration_id']}:{atual['name']}", detalhes=sets,
                          ip=request.client.host if request.client else None)
    return _ferramenta_publica(r)


# ── OAuth (MCP que exige login no CRM, ex.: Bwipo) ───────────────────────────
retorno_oauth = APIRouter(prefix="/api/integracoes")


def _base_publica(request: Request) -> tuple[str, str]:
    """(endereço do retorno do login, tela para onde o navegador volta), no domínio em que o admin está."""
    import os

    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip()
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or "").split(",")[0].strip()
    if not host or "/" in host or "@" in host:
        raise HTTPException(400, "Não foi possível identificar o endereço do painel.")
    prefixo = os.environ.get("AI_PATH_PREFIX", "/ai").rstrip("/")
    return (f"{proto}://{host}{prefixo}/api/integracoes/oauth/retorno", f"{proto}://{host}/app/assistente_ia")


@router.post("/{integ_id}/oauth/iniciar")
async def oauth_iniciar(integ_id: int, request: Request, u: perm.Usuario = Depends(exige_admin)):
    from ..mcp import oauth

    redirect_uri, tela = _base_publica(request)
    try:
        url = await oauth.iniciar(integ_id, redirect_uri, u.id, u.nome or u.username, tela)
    except oauth.ErroOAuth as e:
        await service._registrar_erro(integ_id, "oauth", e.mensagem)
        raise HTTPException(400, e.mensagem) from e
    await audit.registrar("integracao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=integ_id, detalhes={"oauth": "login iniciado"},
                          ip=request.client.host if request.client else None)
    return {"url": url}


@router.post("/{integ_id}/oauth/desconectar")
async def oauth_desconectar(integ_id: int, request: Request, u: perm.Usuario = Depends(exige_admin)):
    from ..mcp import oauth

    await oauth.desconectar(integ_id)
    await audit.registrar("integracao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="integracao",
                          alvo_id=integ_id, detalhes={"oauth": "desconectado"},
                          ip=request.client.host if request.client else None)
    return {"ok": True}


@retorno_oauth.get("/oauth/retorno")
async def oauth_retorno(request: Request, state: str = "", code: str = "", iss: str | None = None,
                        error: str | None = None, error_description: str | None = None):
    """O CRM devolve o navegador aqui depois do login. Sem token do painel: quem autentica é o
    `state` de uso único, criado por um admin há menos de 10 min."""
    import json
    from html import escape
    from urllib.parse import quote

    from fastapi.responses import HTMLResponse, RedirectResponse

    from ..mcp import oauth
    from ..redis_client import chave, redis
    from ..security.redact import redigir

    def voltar(destino: str | None, ok: bool, motivo: str = ""):
        if not destino:
            texto = "Conexão feita. Pode fechar esta aba." if ok else f"Não foi possível conectar: {escape(motivo)}"
            return HTMLResponse(f"<!doctype html><meta charset=utf-8><p>{texto}</p>", status_code=200 if ok else 400)
        sufixo = "mcp=conectado" if ok else f"mcp=erro&motivo={quote(motivo[:200])}"
        return RedirectResponse(f"{destino}?{sufixo}", status_code=302)

    destino = None
    if state:
        bruto = await redis().get(chave("oauth", "estado", state))
        if bruto:
            destino = json.loads(bruto).get("retorno")
    if error:
        if state:
            await redis().delete(chave("oauth", "estado", state))
        return voltar(destino, False, redigir(error_description or error, 200))
    try:
        r = await oauth.concluir(state, code, iss)
    except oauth.ErroOAuth as e:
        return voltar(destino, False, e.mensagem)
    await service._status(r["integ_id"], True, 0, None)
    await audit.registrar("integracao_alterada", ator_id=r["user_id"], alvo_tipo="integracao", alvo_id=r["integ_id"],
                          detalhes={"oauth": "conectado"}, ip=request.client.host if request.client else None)
    return voltar(r["retorno"], True)
