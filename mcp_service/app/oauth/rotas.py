"""Servidor de autorização OAuth 2.1 do MCP (descoberta conforme a especificação MCP 2025-11-25/2026-07-28).

Fluxo:
1. o cliente descobre o servidor pelo 401 do /mcp (`resource_metadata`) ou pelos well-known;
2. `GET /oauth/authorize` confere cliente, redirect_uri, PKCE S256, `resource` e escopos, guarda o
   pedido no Redis (10 min) e manda o navegador ao painel (`/mcp/autorizar`) com o pedido assinado;
3. a pessoa confirma com login e senha do painel (a senha nunca passa por aqui);
4. o painel devolve um atestado de uso único por POST em `/oauth/retorno`; aqui conferimos a liberação
   no MCP e emitimos o código (uso único, 5 min) para o redirect_uri do cliente, com `iss` (RFC 9207);
5. `POST /oauth/token` troca o código (PKCE) por acesso (1 h) + renovação rotativa (30 dias).
"""
from __future__ import annotations

import base64
import hashlib
import html
import json
import logging
import re
import secrets
import time
from urllib.parse import urlencode, urlparse

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

from .. import audit, limits, perm, tokens
from ..config import get_config
from ..redis_client import chave, redis
from . import clientes, sessoes

log = logging.getLogger("mcp.oauth")
router = APIRouter()
_VERIFIER = re.compile(r"^[A-Za-z0-9\-._~]{43,128}$")
_CHALLENGE = re.compile(r"^[A-Za-z0-9\-_]{43}$")


def _ip(request: Request) -> str:
    return request.client.host if request.client else ""


def _sem_cache(resp):
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["Pragma"] = "no-cache"
    return resp


def _pagina_erro(msg: str, status: int = 400) -> HTMLResponse:
    corpo = (f"<!doctype html><meta charset='utf-8'><title>MCP — erro</title>"
             f"<body style='font-family:system-ui;background:#0f172a;color:#e2e8f0;padding:3rem'>"
             f"<h2>Não foi possível conectar</h2><p>{html.escape(msg)}</p></body>")
    return _sem_cache(HTMLResponse(corpo, status_code=status))


def _erro_token(codigo: str, desc: str, status: int = 400) -> JSONResponse:
    return _sem_cache(JSONResponse({"error": codigo, "error_description": desc}, status_code=status))


def _volta(redirect_uri: str, params: dict) -> RedirectResponse:
    sep = "&" if urlparse(redirect_uri).query else "?"
    return _sem_cache(RedirectResponse(redirect_uri + sep + urlencode({k: v for k, v in params.items() if v is not None}),
                                       status_code=302))


# ── descoberta ───────────────────────────────────────────────────────────
def metadados_recurso() -> dict:
    cfg = get_config()
    return {"resource": cfg.resource_url, "authorization_servers": [cfg.issuer],
            "scopes_supported": list(perm.ESCOPOS), "bearer_methods_supported": ["header"],
            "resource_name": "Painel Eduit (MCP)",
            "resource_documentation": f"{cfg.painel_public_url}/app/mcp_conexoes" if cfg.painel_public_url else None}


def metadados_servidor() -> dict:
    cfg = get_config()
    m = {"issuer": cfg.issuer,
         "authorization_endpoint": f"{cfg.issuer}/oauth/authorize",
         "token_endpoint": f"{cfg.issuer}/oauth/token",
         "revocation_endpoint": f"{cfg.issuer}/oauth/revoke",
         "response_types_supported": ["code"],
         "response_modes_supported": ["query"],
         "grant_types_supported": ["authorization_code", "refresh_token"],
         "code_challenge_methods_supported": ["S256"],
         "token_endpoint_auth_methods_supported": ["none"],
         "revocation_endpoint_auth_methods_supported": ["none"],
         "scopes_supported": list(perm.ESCOPOS),
         "client_id_metadata_document_supported": cfg.cimd_enabled,
         "authorization_response_iss_parameter_supported": True}
    if cfg.dcr_enabled:
        m["registration_endpoint"] = f"{cfg.issuer}/oauth/register"
    return m


@router.get("/.well-known/oauth-protected-resource")
@router.get("/.well-known/oauth-protected-resource/mcp")
async def prm():
    return JSONResponse({k: v for k, v in metadados_recurso().items() if v is not None},
                        headers={"Cache-Control": "public, max-age=300"})


@router.get("/.well-known/oauth-authorization-server")
@router.get("/.well-known/openid-configuration")
async def asm():
    return JSONResponse(metadados_servidor(), headers={"Cache-Control": "public, max-age=300"})


# ── registro dinâmico ────────────────────────────────────────────────────
@router.post("/oauth/register")
async def registrar(request: Request):
    cfg = get_config()
    if not cfg.dcr_enabled:
        return _erro_token("invalid_request", "Registro dinâmico desligado.", 404)
    ip = _ip(request)
    if not await limits.taxa("dcr_ip", ip or "-", cfg.max_clientes_dcr_ip_hora, 3600) or \
            not await limits.taxa("dcr_dia", "global", cfg.max_clientes_dcr_dia, 86400):
        return _erro_token("invalid_request", "Muitos registros. Tente mais tarde.", 429)
    try:
        corpo = await request.json()
    except (ValueError, json.JSONDecodeError):
        return _erro_token("invalid_client_metadata", "JSON inválido.")
    try:
        resp = await clientes.registrar(corpo, ip)
    except clientes.ClienteInvalido as e:
        return _erro_token(e.codigo, e.msg)
    await audit.registrar("cliente", "registrado", client_id=resp["client_id"], ip=ip,
                          parametros={"nome": resp["client_name"], "redirect_uris": resp["redirect_uris"]})
    return _sem_cache(JSONResponse(resp, status_code=201))


# ── autorização ──────────────────────────────────────────────────────────
@router.get("/oauth/authorize")
async def authorize(request: Request):
    cfg = get_config()
    q = request.query_params
    if not await perm.servico_ativo():
        return _pagina_erro("O acesso externo ao painel está desligado no momento.", 503)
    if not await limits.taxa("authorize_ip", _ip(request) or "-", 30):
        return _pagina_erro("Muitas tentativas. Espere um minuto.", 429)
    client_id = q.get("client_id") or ""
    cli = await clientes.obter(client_id)
    if not cli:
        return _pagina_erro("Cliente desconhecido. Registre o cliente de novo.")
    if cli["status"] != "ativo":
        return _pagina_erro("Este cliente foi bloqueado pelo administrador.", 403)
    redirect_uri = q.get("redirect_uri") or ""
    if not redirect_uri and len(cli["redirect_uris"]) == 1:
        redirect_uri = cli["redirect_uris"][0]
    if not clientes.redirect_registrado(redirect_uri, cli["redirect_uris"]) or not clientes.redirect_valido(redirect_uri):
        return _pagina_erro("Endereço de retorno não cadastrado para este cliente.")
    # Erro antes do login vira página, não redirecionamento: qualquer um registra um cliente com o endereço que
    # quiser, e devolver o erro para lá faria deste domínio um redirecionador aberto (RFC 9700, 4.11.2).
    state = q.get("state")
    if q.get("response_type") != "code":
        return _pagina_erro("Pedido inválido: response_type precisa ser code.")
    if q.get("code_challenge_method") != "S256" or not _CHALLENGE.match(q.get("code_challenge") or ""):
        return _pagina_erro("Pedido inválido: PKCE S256 obrigatório.")
    recurso = (q.get("resource") or "").rstrip("/")
    if recurso and recurso != cfg.resource_url.rstrip("/"):
        return _pagina_erro("Pedido inválido: este servidor não é o recurso pedido.")
    pedidos = [s for s in (q.get("scope") or "").split() if s]
    if any(s not in perm.ESCOPOS for s in pedidos):
        # escopo desconhecido (ex.: offline_access) é ignorado, não é erro
        pedidos = [s for s in pedidos if s in perm.ESCOPOS]
    escopos = sorted(set(pedidos) | {perm.ESCOPO_LEITURA})
    req = secrets.token_urlsafe(24)
    pedido = {"client_id": client_id, "redirect_uri": redirect_uri, "challenge": q.get("code_challenge"),
              "state": state, "resource": cfg.resource_url, "escopos": escopos, "plataforma": cli["plataforma"],
              "nome": cli["nome"], "criado": int(time.time())}
    assinado = tokens.assinar({"req": req, "cliente": cli["nome"] or "Cliente MCP", "plataforma": cli["plataforma"],
                               "redirect_uri": redirect_uri, "escopos": escopos,
                               "retorno": f"{cfg.issuer}/oauth/retorno"},
                              cfg.gateway_secret, aud=tokens.AUD_PEDIDO, iss=tokens.ISS_MCP, vida_s=cfg.pedido_ttl_s)
    pedido["pjti"] = json.loads(base64.urlsafe_b64decode(assinado.split(".")[1] + "==="))["jti"]
    await redis().set(chave("pedido", req), json.dumps(pedido), ex=cfg.pedido_ttl_s)
    return _sem_cache(RedirectResponse(f"{cfg.painel_public_url}/mcp/autorizar?{urlencode({'pedido': assinado})}",
                                       status_code=302))


@router.post("/oauth/retorno")
async def retorno(request: Request):
    cfg = get_config()
    form = await request.form()
    try:
        claims = tokens.verificar(str(form.get("atestado") or ""), cfg.panel_token_secret, aud=tokens.AUD_LOGIN,
                                  iss=tokens.ISS_PAINEL, max_vida_s=180)
    except tokens.TokenInvalido:
        return _pagina_erro("Confirmação do painel inválida ou vencida. Comece de novo pelo aplicativo.")
    r = redis()
    if not await r.set(chave("atestado", claims["jti"]), "1", ex=600, nx=True):
        return _pagina_erro("Esta confirmação já foi usada.")
    bruto = await r.getdel(chave("pedido", str(claims.get("req") or "")))
    if not bruto:
        return _pagina_erro("O pedido venceu. Comece de novo pelo aplicativo.")
    pedido = json.loads(bruto)
    if claims.get("pjti") != pedido.get("pjti"):
        return _pagina_erro("Confirmação não pertence a este pedido.")
    base = {"state": pedido.get("state"), "iss": cfg.issuer}
    if claims.get("negado"):
        await audit.registrar("login", "negado_pelo_usuario", client_id=pedido["client_id"],
                              plataforma=pedido["plataforma"], ip=_ip(request))
        return _volta(pedido["redirect_uri"], base | {"error": "access_denied"})
    uid = int(claims["sub"])
    motivo = None
    try:
        u = await perm.carregar_usuario(uid, fresca=True)
        if pedido["plataforma"] == "n8n":
            motivo = "O n8n conecta só com credencial de automação criada pela TI."
    except perm.SemAcesso as e:
        motivo = e.msg
    except Exception:  # noqa: BLE001
        log.exception("retorno do login")
        motivo = "Não foi possível conferir seu acesso agora."
    cli = await clientes.obter(pedido["client_id"])
    if not motivo and (not cli or cli["status"] != "ativo"):
        motivo = "Este cliente foi bloqueado pelo administrador."
    if motivo:
        await audit.registrar("login", "negado", user_id=uid, client_id=pedido["client_id"],
                              plataforma=pedido["plataforma"], motivo=motivo, ip=_ip(request))
        return _volta(pedido["redirect_uri"], base | {"error": "access_denied", "error_description": motivo})
    codigo = secrets.token_urlsafe(32)
    dados = {k: pedido[k] for k in ("client_id", "redirect_uri", "challenge", "resource", "escopos", "plataforma")}
    dados["user_id"] = u.id
    await r.set(chave("codigo", tokens.hash_token(codigo)), json.dumps(dados), ex=cfg.code_ttl_s)
    await audit.registrar("login", "ok", user_id=u.id, client_id=pedido["client_id"], plataforma=pedido["plataforma"],
                          parametros={"escopos": pedido["escopos"]}, ip=_ip(request))
    return _volta(pedido["redirect_uri"], base | {"code": codigo})


# ── token ────────────────────────────────────────────────────────────────
def _pkce_ok(verifier: str, challenge: str) -> bool:
    if not _VERIFIER.match(verifier or ""):
        return False
    calc = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return secrets.compare_digest(calc, challenge or "")


@router.post("/oauth/token")
async def token(request: Request):
    cfg = get_config()
    form = await request.form()
    ip = _ip(request)
    if not await limits.taxa("token_ip", ip or "-", 60):
        return _erro_token("slow_down", "Muitos pedidos.", 429)
    if not await perm.servico_ativo():
        return _erro_token("temporarily_unavailable", "Acesso externo desligado.", 503)
    grant = form.get("grant_type")
    client_id = str(form.get("client_id") or "")
    if form.get("client_secret"):
        return _erro_token("invalid_client", "Clientes públicos não usam segredo.", 401)
    recurso = str(form.get("resource") or "").rstrip("/")
    if recurso and recurso != cfg.resource_url.rstrip("/"):
        return _erro_token("invalid_target", "resource desconhecido.")
    if grant == "authorization_code":
        bruto = await redis().getdel(chave("codigo", tokens.hash_token(str(form.get("code") or ""))))
        if not bruto:
            return _erro_token("invalid_grant", "Código inválido, vencido ou já usado.")
        d = json.loads(bruto)
        if d["client_id"] != client_id or d["redirect_uri"] != str(form.get("redirect_uri") or ""):
            return _erro_token("invalid_grant", "Código não pertence a este cliente.")
        cli = await clientes.obter(client_id)
        if not cli or cli["status"] != "ativo":
            return _erro_token("invalid_client", "Cliente bloqueado pelo administrador.", 401)
        if not _pkce_ok(str(form.get("code_verifier") or ""), d["challenge"]):
            return _erro_token("invalid_grant", "PKCE inválido.")
        try:
            u = await perm.carregar_usuario(int(d["user_id"]), fresca=True)
        except perm.SemAcesso as e:
            return _erro_token("invalid_grant", e.msg)
        resp = await sessoes.nova_conexao_oauth(user_id=int(d["user_id"]), client_id=client_id,
                                                plataforma=d["plataforma"], escopos=d["escopos"],
                                                credencial_fp=u.credencial_fp)
        await audit.registrar("token", "emitido", user_id=int(d["user_id"]), client_id=client_id,
                              plataforma=d["plataforma"], session_id=resp["session_id"], ip=ip)
        resp.pop("session_id")
        return _sem_cache(JSONResponse(resp))
    if grant == "refresh_token":
        cli = await clientes.obter(client_id)
        if not cli or cli["status"] != "ativo":
            return _erro_token("invalid_client", "Cliente bloqueado pelo administrador.", 401)
        try:
            resp = await sessoes.renovar(str(form.get("refresh_token") or ""), client_id)
        except sessoes.RenovacaoInvalida as e:
            await audit.registrar("token", "renovacao_recusada", client_id=client_id, motivo=str(e), ip=ip)
            return _erro_token("invalid_grant", str(e))
        try:
            u = await perm.carregar_usuario(int(resp["user_id"]), fresca=True)
        except perm.SemAcesso as e:
            await sessoes.revogar(resp["session_id"], por=None, motivo="acesso removido")
            return _erro_token("invalid_grant", e.msg)
        if resp.get("credencial_fp") and u.credencial_fp and resp["credencial_fp"] != u.credencial_fp:
            await sessoes.revogar(resp["session_id"], por=None, motivo="senha trocada no painel")
            return _erro_token("invalid_grant", "Sua senha do painel mudou: conecte de novo.")
        await audit.registrar("token", "renovado", user_id=resp["user_id"], client_id=client_id,
                              plataforma=resp["plataforma"], session_id=resp["session_id"], ip=ip)
        for k in ("session_id", "user_id", "plataforma", "credencial_fp"):
            resp.pop(k, None)
        return _sem_cache(JSONResponse(resp))
    return _erro_token("unsupported_grant_type", "Use authorization_code ou refresh_token.")


@router.post("/oauth/revoke")
async def revoke(request: Request):
    form = await request.form()
    if await limits.taxa("revoke_ip", _ip(request) or "-", 60):
        if await sessoes.revogar_por_token(str(form.get("token") or "")):
            await audit.registrar("sessao", "revogada_pelo_cliente", client_id=str(form.get("client_id") or ""),
                                  ip=_ip(request))
    return _sem_cache(JSONResponse({}))  # RFC 7009: sempre 200
