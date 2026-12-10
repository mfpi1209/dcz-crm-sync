"""API da tela Gerenciamento MCP (só ADMIN do painel) e de "Minhas conexões MCP" (qualquer usuário).

Autenticação: token de 5 min emitido pelo painel (`GET /api/mcp/sessao`, aud `dcz-mcp-admin`). Uma
conexão MCP (token OAuth ou de automação) NUNCA chama esta API: privilégios, credenciais e políticas
só mudam por aqui, com confirmação reforçada (o corpo leva `confirmacao: "CONFIRMAR"`, digitado na tela).
"""
from __future__ import annotations

import datetime as dt
import logging
import uuid
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from . import actions, audit, db, kb, painel, perm, privacy, tokens
from .config import get_config
from .oauth import clientes, sessoes
from .redis_client import chave, redis
from .tools import locais
from .tools.catalogo import CATALOGO

log = logging.getLogger("mcp.admin")
router = APIRouter(prefix="/admin/api")
FRASE = "CONFIRMAR"


class _M(BaseModel):
    model_config = ConfigDict(extra="forbid")


async def _ator(request: Request) -> perm.Usuario:
    h = request.headers.get("authorization") or ""
    tok = h[7:].strip() if h.lower().startswith("bearer ") else ""
    try:
        claims = tokens.verificar(tok, get_config().panel_token_secret, aud=tokens.AUD_ADMIN, iss=tokens.ISS_PAINEL,
                                  max_vida_s=330)
        uid = int(claims["sub"])
    except (tokens.TokenInvalido, KeyError, TypeError, ValueError):
        raise HTTPException(401, "Sessão do painel inválida ou vencida.") from None
    try:
        # fresca: rebaixar o papel no painel vale na hora para a gestão (sem esperar o cache de 60 s)
        return await perm.carregar_usuario(uid, exigir_acesso=False, fresca=True)
    except perm.SemAcesso as e:
        raise HTTPException(403, e.msg) from None
    except painel.PainelErro as e:
        raise HTTPException(503, e.msg) from None


async def _admin(u: perm.Usuario = Depends(_ator)) -> perm.Usuario:
    if u.role != "admin":
        raise HTTPException(403, "Só administradores.")
    return u


def _confirmado(valor: str | None) -> None:
    if (valor or "").strip().upper() != FRASE:
        raise HTTPException(400, f"Confirmação reforçada: digite {FRASE}.")


def _iso(v):
    return v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v


def _linha(r) -> dict:
    return {k: (_iso(v) if not isinstance(v, uuid.UUID) else str(v)) for k, v in dict(r).items()}


# ── área do usuário ──────────────────────────────────────────────────────
@router.get("/eu")
async def eu(u: perm.Usuario = Depends(_ator)):
    cfg = get_config()
    return {"id": u.id, "nome": u.nome, "perfil": u.perfil, "role": u.role, "acesso": u.acesso, "admin": u.role == "admin",
            "pode_automacao": perm.pode_automacao(u), "mcp_url": cfg.resource_url,
            "servico_ativo": await perm.servico_ativo()}


@router.get("/minhas/conexoes")
async def minhas_conexoes(u: perm.Usuario = Depends(_ator)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """SELECT s.id, s.client_id, COALESCE(c.nome, s.client_id) AS cliente, s.plataforma, s.tipo, s.escopos,
                      s.criado_em, s.ultimo_uso_em, s.expira_em, s.revogada_em, s.motivo_revogacao
               FROM mcp_sessions s LEFT JOIN mcp_clients c ON c.client_id = s.client_id
               WHERE s.user_id = $1 ORDER BY s.criado_em DESC LIMIT 100""", u.id)
    return {"conexoes": [_linha(r) for r in rows]}


@router.post("/minhas/conexoes/{sid}/revogar")
async def revogar_minha(sid: str, u: perm.Usuario = Depends(_ator)):
    if not await sessoes.revogar(sid, por=u.id, motivo="revogada pelo usuário", so_do_usuario=u.id):
        raise HTTPException(404, "Conexão não encontrada ou já revogada.")
    await audit.registrar("sessao", "revogada", user_id=u.id, ator_id=u.id, session_id=sid)
    return {"ok": True}


@router.get("/minhas/permissoes")
async def minhas_permissoes(u: perm.Usuario = Depends(_ator)):
    return await locais.efetivas(u, None, await perm.carregar())


@router.get("/minhas/acoes")
async def minhas_acoes(u: perm.Usuario = Depends(_ator)):
    # Pedidos de privilégio aparecem para quem pediu (só acompanhar; quem confirma é outro ADMIN na gestão).
    return {"acoes": [a | {"confirma_aqui": not a["so_admin_confirma"]}
                      for a in await actions.listar(user_id=u.id, limite=50, codigo_para="solicitante")]}


class Codigo(_M):
    codigo: str | None = Field(default=None, max_length=20)


@router.post("/minhas/acoes/{aid}/confirmar")
async def confirmar_minha(aid: str, corpo: Codigo, u: perm.Usuario = Depends(_ator)):
    row = await actions.obter(aid)
    if not row or row["user_id"] != u.id or row["so_admin_confirma"]:
        raise HTTPException(404, "Ação não encontrada.")
    try:
        return await actions.confirmar(aid, u, corpo.codigo)
    except actions.AcaoErro as e:
        raise HTTPException(e.status, e.msg) from None


@router.post("/minhas/acoes/{aid}/cancelar")
async def cancelar_minha(aid: str, u: perm.Usuario = Depends(_ator)):
    try:
        return await actions.cancelar(aid, u)
    except actions.AcaoErro as e:
        raise HTTPException(e.status, e.msg) from None


@router.get("/instrucoes")
async def instrucoes(u: perm.Usuario = Depends(_ator)):
    url = get_config().resource_url
    return {"mcp_url": url, "plataformas": [
        {"id": "chatgpt", "nome": "ChatGPT", "passos": [
            "Configurações → Aplicativos e conectores → Modo de desenvolvedor ligado (planos Plus, Pro, Business, "
            "Enterprise e Edu; disponibilidade varia por região e plano).",
            f"Criar conector → URL: {url} → autenticação OAuth.",
            "Ao conectar, o ChatGPT abre o login do painel: entre com seu usuário e senha do painel."]},
        {"id": "claude", "nome": "Claude (claude.ai, Desktop e celular)", "passos": [
            "Configurações → Conectores → Adicionar conector personalizado (planos pagos; em organizações, "
            "o dono da conta libera).", f"URL: {url}", "Clique em Conectar e entre com o login do painel."]},
        {"id": "claude_code", "nome": "Claude Code", "passos": [
            f"claude mcp add --transport http painel-eduit {url}", "Rode /mcp e escolha Autenticar."]},
        {"id": "gemini", "nome": "Gemini", "passos": [
            "Gemini Enterprise/Business: o administrador do Google Workspace cadastra o servidor (Connected apps / "
            "MCP personalizado) e libera as ações; exige HTTPS com certificado público.",
            "App Gemini (web): Apps conectados → app personalizado com a URL acima. Em 12/2026 o Google limita o recurso "
            "por tipo de conta e país; confira se aparece para a sua conta.",
            f'Gemini CLI: em ~/.gemini/settings.json "mcpServers": {{"painel-eduit": {{"httpUrl": "{url}"}}}} e '
            "depois /mcp auth painel-eduit."]},
        {"id": "cursor", "nome": "Cursor", "passos": [
            f'Em mcp.json: "painel-eduit": {{"url": "{url}"}}', "O Cursor abre o login do painel ao conectar."]},
        {"id": "n8n", "nome": "n8n (só TI)", "passos": [
            "Só ADMIN da equipe de TI, com credencial de automação criada em Gerenciamento MCP → Sessões e credenciais.",
            f"Nó MCP Client Tool → Endpoint {url} → Server Transport: HTTP Streamable → "
            "Authentication: Bearer Auth com a credencial (mostrada uma vez)."]},
    ]}


# ── 1. painel (dashboard) ────────────────────────────────────────────────
@router.get("/painel")
async def resumo(u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            """SELECT (SELECT COUNT(*) FROM mcp_user_access WHERE enabled) AS liberados,
                      (SELECT COUNT(*) FROM mcp_sessions WHERE revogada_em IS NULL AND expira_em > NOW()) AS conexoes,
                      (SELECT COUNT(*) FROM mcp_audit WHERE evento = 'ferramenta' AND ts > NOW() - INTERVAL '24 hours') AS chamadas_24h,
                      (SELECT COUNT(*) FROM mcp_audit WHERE status = 'negado' AND ts > NOW() - INTERVAL '24 hours') AS negadas_24h,
                      (SELECT COUNT(*) FROM mcp_audit WHERE status = 'erro' AND ts > NOW() - INTERVAL '24 hours') AS erros_24h,
                      (SELECT COUNT(*) FROM mcp_pending_actions WHERE status = 'pendente' AND expira_em > NOW()) AS pendentes,
                      (SELECT COUNT(*) FROM mcp_clients WHERE status = 'ativo') AS clientes""")
        top = await conn.fetch(
            """SELECT ferramenta, COUNT(*) AS n, ROUND(AVG(duracao_ms)) AS ms FROM mcp_audit
               WHERE evento = 'ferramenta' AND ts > NOW() - INTERVAL '7 days' GROUP BY ferramenta ORDER BY n DESC LIMIT 10""")
        plataformas = await conn.fetch(
            """SELECT plataforma, COUNT(*) AS n FROM mcp_audit WHERE evento = 'ferramenta'
               AND ts > NOW() - INTERVAL '7 days' GROUP BY plataforma ORDER BY n DESC""")
    return {"numeros": dict(r), "top_ferramentas": [_linha(x) for x in top],
            "por_plataforma": [dict(x) for x in plataformas], "servico_ativo": await perm.servico_ativo()}


# ── 2. usuários e acessos ────────────────────────────────────────────────
@router.get("/usuarios")
async def usuarios(u: perm.Usuario = Depends(_admin)):
    try:
        do_painel = await painel.listas(u.id, "usuarios")
    except painel.PainelErro as e:
        raise HTTPException(503, e.msg) from None
    async with db.pool().acquire() as conn:
        acc = {r["user_id"]: dict(r) for r in await conn.fetch("SELECT * FROM mcp_user_access")}
        eqs: dict[int, list[str]] = {}
        for r in await conn.fetch("SELECT user_id, equipe FROM mcp_manager_teams ORDER BY equipe"):
            eqs.setdefault(r["user_id"], []).append(r["equipe"])
        con = {r["user_id"]: r["n"] for r in await conn.fetch(
            "SELECT user_id, COUNT(*) AS n FROM mcp_sessions WHERE revogada_em IS NULL AND expira_em > NOW() GROUP BY user_id")}
    out = []
    for p in do_painel:
        a = acc.get(p["id"]) or {}
        out.append({"id": p["id"], "username": p["username"], "role": p["role"], "categoria": p["categoria"],
                    "perfil_deduzido": perm.perfil_deduzido(p["role"], p["categoria"]), "perfil": a.get("perfil"),
                    "liberado": bool(a.get("enabled")), "automacao": bool(a.get("automacao")),
                    "observacao": a.get("observacao") or "", "equipes": eqs.get(p["id"], []),
                    "conexoes_ativas": con.get(p["id"], 0)})
    return {"usuarios": out}


class Acesso(_M):
    enabled: bool
    perfil: Literal["admin", "gestao", "consultor"] | None = None
    automacao: bool = False
    observacao: str = Field(default="", max_length=300)
    confirmacao: str | None = None


@router.put("/usuarios/{uid}/acesso")
async def mudar_acesso(uid: int, corpo: Acesso, u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        antes = await conn.fetchrow("SELECT * FROM mcp_user_access WHERE user_id = $1", uid)
    amplia = (corpo.enabled and not (antes and antes["enabled"])) or (corpo.automacao and not (antes and antes["automacao"])) \
        or (corpo.perfil is not None and corpo.perfil != (antes["perfil"] if antes else None))
    if amplia:
        _confirmado(corpo.confirmacao)
    if corpo.perfil == "admin" or corpo.automacao:
        alvo = await perm.carregar_usuario(uid, exigir_acesso=False)
        if alvo.role != "admin":
            raise HTTPException(400, "Perfil admin e automação exigem admin no painel.")
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO mcp_user_access (user_id, enabled, perfil, automacao, observacao, updated_by)
               VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (user_id) DO UPDATE SET enabled = EXCLUDED.enabled,
               perfil = EXCLUDED.perfil, automacao = EXCLUDED.automacao, observacao = EXCLUDED.observacao,
               updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
            uid, corpo.enabled, corpo.perfil, corpo.automacao, corpo.observacao, u.id)
    await perm.invalidar()
    await painel.esquecer_identidade(uid)
    if not corpo.enabled:
        await sessoes.revogar_do_usuario(uid, por=u.id, motivo="acesso ao MCP removido")
    if not corpo.automacao:
        await sessoes.revogar_do_usuario(uid, por=u.id, motivo="automação removida", tipo="automacao")
    await audit.registrar("permissao", "acesso_alterado", user_id=uid, ator_id=u.id,
                          parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


class Equipes(_M):
    equipes: list[str] = Field(default_factory=list, max_length=50)
    confirmacao: str | None = None


@router.put("/usuarios/{uid}/equipes")
async def mudar_equipes(uid: int, corpo: Equipes, u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        atuais = {r["equipe"] for r in await conn.fetch("SELECT equipe FROM mcp_manager_teams WHERE user_id = $1", uid)}
        novas = {e.strip()[:120] for e in corpo.equipes if e.strip()}
        if novas - atuais:
            _confirmado(corpo.confirmacao)
        async with conn.transaction():
            await conn.execute("DELETE FROM mcp_manager_teams WHERE user_id = $1", uid)
            for e in sorted(novas):
                await conn.execute("INSERT INTO mcp_manager_teams (user_id, equipe, updated_by) VALUES ($1,$2,$3)", uid, e, u.id)
    await perm.invalidar()
    await audit.registrar("permissao", "equipes_alteradas", user_id=uid, ator_id=u.id, parametros={"equipes": sorted(novas)})
    return {"ok": True}


@router.get("/equipes")
async def equipes(u: perm.Usuario = Depends(_admin)):
    try:
        return {"equipes": await painel.listas(u.id, "equipes")}
    except painel.PainelErro as e:
        raise HTTPException(503, e.msg) from None


# ── 3 e 4. permissões por perfil e individuais ───────────────────────────
@router.get("/permissoes")
async def permissoes(u: perm.Usuario = Depends(_admin)):
    c = await perm.carregar(forcar=True)
    matriz = {}
    for p in perm.PERFIS:
        for a in perm.ACOES:
            for r in perm.RECURSOS:
                matriz[f"{p}|{r}|{a}"] = {"gravado": c["perfil"].get((p, r, a)), "padrao": perm.PADRAO[(p, a)].get(r)}
    return {"recursos": perm.RECURSOS, "perfis": perm.PERFIS, "acoes": perm.ACOES, "niveis": perm.NIVEIS,
            "teto": perm.TETO, "matriz": matriz}


class NivelPerfil(_M):
    perfil: Literal["admin", "gestao", "consultor"]
    recurso: str
    acao: Literal["leitura", "escrita"]
    nivel: Literal["bloqueado", "proprio", "equipe", "total"] | None
    confirmacao: str | None = None


def _amplia(novo: str | None, atual: str | None) -> bool:
    return novo is not None and (atual is None or perm.comparar(novo, atual) > 0)


@router.put("/permissoes/perfil")
async def mudar_perfil(corpo: NivelPerfil, u: perm.Usuario = Depends(_admin)):
    if corpo.recurso not in perm.RECURSOS:
        raise HTTPException(400, "Recurso desconhecido.")
    c = await perm.carregar(forcar=True)
    padrao = perm.PADRAO[(corpo.perfil, corpo.acao)].get(corpo.recurso)
    atual = c["perfil"].get((corpo.perfil, corpo.recurso, corpo.acao)) or padrao
    if _amplia(corpo.nivel if corpo.nivel is not None else padrao, atual):  # voltar ao padrão também pode ampliar
        _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        if corpo.nivel is None:
            await conn.execute("DELETE FROM mcp_profile_permissions WHERE perfil = $1 AND recurso = $2 AND acao = $3",
                               corpo.perfil, corpo.recurso, corpo.acao)
        else:
            await conn.execute(
                """INSERT INTO mcp_profile_permissions (perfil, recurso, acao, nivel, updated_by) VALUES ($1,$2,$3,$4,$5)
                   ON CONFLICT (perfil, recurso, acao) DO UPDATE SET nivel = EXCLUDED.nivel,
                   updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
                corpo.perfil, corpo.recurso, corpo.acao, corpo.nivel, u.id)
    await perm.invalidar()
    await audit.registrar("permissao", "perfil_alterado", ator_id=u.id, parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


@router.get("/permissoes/usuario/{uid}")
async def permissoes_usuario(uid: int, u: perm.Usuario = Depends(_admin)):
    alvo = await perm.carregar_usuario(uid, exigir_acesso=False)
    c = await perm.carregar(forcar=True)
    ef = await locais.efetivas(alvo, None, c)
    ef["personalizado"] = {f"{r}|{a}": n for (x, r, a), n in c["usuario"].items() if x == uid}
    ef["ferramentas_personalizadas"] = {t: v for (x, t), v in c["ferramentas_usuario"].items() if x == uid}
    return ef


class NivelUsuario(_M):
    user_id: int
    recurso: str
    acao: Literal["leitura", "escrita"]
    nivel: Literal["bloqueado", "proprio", "equipe", "total"] | None
    confirmacao: str | None = None


@router.put("/permissoes/usuario")
async def mudar_usuario(corpo: NivelUsuario, u: perm.Usuario = Depends(_admin)):
    if corpo.recurso not in perm.RECURSOS:
        raise HTTPException(400, "Recurso desconhecido.")
    alvo = await perm.carregar_usuario(corpo.user_id, exigir_acesso=False)
    atual = await perm.nivel(alvo, corpo.recurso, corpo.acao)
    if _amplia(corpo.nivel, atual) or corpo.nivel is None:
        _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        if corpo.nivel is None:
            await conn.execute("DELETE FROM mcp_user_permissions WHERE user_id = $1 AND recurso = $2 AND acao = $3",
                               corpo.user_id, corpo.recurso, corpo.acao)
        else:
            await conn.execute(
                """INSERT INTO mcp_user_permissions (user_id, recurso, acao, nivel, updated_by) VALUES ($1,$2,$3,$4,$5)
                   ON CONFLICT (user_id, recurso, acao) DO UPDATE SET nivel = EXCLUDED.nivel,
                   updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
                corpo.user_id, corpo.recurso, corpo.acao, corpo.nivel, u.id)
    await perm.invalidar()
    await audit.registrar("permissao", "usuario_alterado", user_id=corpo.user_id, ator_id=u.id,
                          parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


class FerramentaUsuario(_M):
    user_id: int
    tool: str
    allowed: bool | None
    confirmacao: str | None = None


@router.put("/ferramentas/usuario")
async def mudar_ferramenta_usuario(corpo: FerramentaUsuario, u: perm.Usuario = Depends(_admin)):
    if corpo.tool not in CATALOGO:
        raise HTTPException(400, "Ferramenta desconhecida.")
    if corpo.allowed is True:
        raise HTTPException(400, "A personalização só restringe: para liberar, ligue a ferramenta no catálogo.")
    if corpo.allowed is None:
        _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        if corpo.allowed is None:
            await conn.execute("DELETE FROM mcp_user_tool_permissions WHERE user_id = $1 AND tool = $2", corpo.user_id, corpo.tool)
        else:
            await conn.execute(
                """INSERT INTO mcp_user_tool_permissions (user_id, tool, allowed, updated_by) VALUES ($1,$2,$3,$4)
                   ON CONFLICT (user_id, tool) DO UPDATE SET allowed = EXCLUDED.allowed, updated_by = EXCLUDED.updated_by,
                   updated_at = NOW()""", corpo.user_id, corpo.tool, corpo.allowed, u.id)
    await perm.invalidar()
    await audit.registrar("permissao", "ferramenta_usuario", user_id=corpo.user_id, ator_id=u.id,
                          parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


# ── 5. catálogo ──────────────────────────────────────────────────────────
@router.get("/ferramentas")
async def ferramentas(u: perm.Usuario = Depends(_admin)):
    c = await perm.carregar(forcar=True)
    return {"ferramentas": [{
        "nome": f.nome, "titulo": f.titulo, "descricao": f.descricao, "recurso": f.recurso, "acao": f.acao,
        "risco": f.risco, "origem": f.origem, "fonte": f.fonte, "nivel_minimo": f.nivel_minimo, "so_admin": f.so_admin,
        "precisa_contato": f.precisa_contato, "confirmacao": f.confirmacao, "padrao_ligada": f.padrao_ligada,
        "ligada": perm.ferramenta_ligada(c, f.nome, f.padrao_ligada),
        "exigir_confirmacao": perm.exige_confirmacao_extra(c, f.nome),
        "parametros": f.args.model_json_schema().get("properties", {}),
    } for f in CATALOGO.values()]}


class AjusteFerramenta(_M):
    enabled: bool
    exigir_confirmacao: bool = False
    confirmacao: str | None = None


@router.put("/ferramentas/{nome}")
async def ajustar_ferramenta(nome: str, corpo: AjusteFerramenta, u: perm.Usuario = Depends(_admin)):
    f = CATALOGO.get(nome)
    if not f:
        raise HTTPException(404, "Ferramenta desconhecida.")
    c = await perm.carregar(forcar=True)
    if corpo.enabled and not perm.ferramenta_ligada(c, nome, f.padrao_ligada) and f.acao == "escrita":
        _confirmado(corpo.confirmacao)
    if f.confirmacao and not corpo.exigir_confirmacao:
        corpo.exigir_confirmacao = False  # a confirmação do risco é fixa; este campo só acrescenta
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO mcp_tool_settings (tool, enabled, exigir_confirmacao, updated_by) VALUES ($1,$2,$3,$4)
               ON CONFLICT (tool) DO UPDATE SET enabled = EXCLUDED.enabled, exigir_confirmacao = EXCLUDED.exigir_confirmacao,
               updated_by = EXCLUDED.updated_by, updated_at = NOW()""", nome, corpo.enabled, corpo.exigir_confirmacao, u.id)
    await perm.invalidar()
    await audit.registrar("config", "ferramenta_ajustada", ator_id=u.id, ferramenta=nome,
                          parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


# ── 6. ações e confirmações ──────────────────────────────────────────────
@router.get("/acoes")
async def acoes(status: str | None = None, u: perm.Usuario = Depends(_admin)):
    return {"acoes": await actions.listar(status=status, limite=200, codigo_para="admin")}


@router.post("/acoes/{aid}/confirmar")
async def confirmar_admin(aid: str, corpo: Codigo, u: perm.Usuario = Depends(_admin)):
    row = await actions.obter(aid)
    if not row or not row["so_admin_confirma"]:
        raise HTTPException(404, "Só pedidos de privilégio são confirmados aqui; os demais, pelo próprio solicitante.")
    try:
        return await actions.confirmar(aid, u, corpo.codigo)
    except actions.AcaoErro as e:
        raise HTTPException(e.status, e.msg) from None


@router.post("/acoes/{aid}/cancelar")
async def cancelar_admin(aid: str, u: perm.Usuario = Depends(_admin)):
    try:
        return await actions.cancelar(aid, u)
    except actions.AcaoErro as e:
        raise HTTPException(e.status, e.msg) from None


# ── 7. conexões externas (clientes e regras) ─────────────────────────────
@router.get("/clientes")
async def lista_clientes(u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch("SELECT client_id, tipo, nome, redirect_uris, plataforma, status, created_at, last_used_at "
                                "FROM mcp_clients ORDER BY COALESCE(last_used_at, created_at) DESC LIMIT 500")
        regras = await conn.fetch("SELECT * FROM mcp_client_rules ORDER BY alvo, recurso")
    return {"clientes": [_linha(r) for r in rows], "regras": [_linha(r) for r in regras],
            "plataformas": clientes.PLATAFORMAS}


class StatusCliente(_M):
    status: Literal["ativo", "bloqueado"]
    plataforma: str | None = None
    confirmacao: str | None = None


@router.patch("/clientes/{client_id:path}")
async def mudar_cliente(client_id: str, corpo: StatusCliente, u: perm.Usuario = Depends(_admin)):
    if corpo.plataforma is not None and corpo.plataforma not in clientes.PLATAFORMAS:
        raise HTTPException(400, "Plataforma desconhecida.")
    async with db.pool().acquire() as conn:
        antes = await conn.fetchval("SELECT status FROM mcp_clients WHERE client_id = $1", client_id)
    if antes is None:
        raise HTTPException(404, "Cliente não encontrado.")
    if (corpo.status == "ativo" and antes != "ativo") or corpo.plataforma is not None:
        _confirmado(corpo.confirmacao)  # desbloquear ou trocar a plataforma muda quais regras valem
    async with db.pool().acquire() as conn:
        r = await conn.execute("UPDATE mcp_clients SET status = $2, plataforma = COALESCE($3, plataforma) WHERE client_id = $1",
                               client_id, corpo.status, corpo.plataforma)
    if not r.endswith(" 1"):
        raise HTTPException(404, "Cliente não encontrado.")
    n = 0
    if corpo.status == "bloqueado":
        n = await sessoes.revogar_do_cliente(client_id, por=u.id, motivo="cliente bloqueado")
    await audit.registrar("config", "cliente_" + corpo.status, ator_id=u.id, client_id=client_id,
                          parametros={"conexoes_revogadas": n, "plataforma": corpo.plataforma})
    return {"ok": True, "conexoes_revogadas": n}


class RegraCliente(_M):
    alvo: str = Field(pattern=r"^(plataforma|cliente):.{1,300}$")
    recurso: str
    leitura: bool
    escrita: bool
    confirmacao: str | None = None


@router.put("/clientes-regras")
async def regra_cliente(corpo: RegraCliente, u: perm.Usuario = Depends(_admin)):
    if corpo.recurso != "*" and corpo.recurso not in perm.RECURSOS:
        raise HTTPException(400, "Recurso desconhecido.")
    if corpo.escrita:
        _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO mcp_client_rules (alvo, recurso, leitura, escrita, updated_by) VALUES ($1,$2,$3,$4,$5)
               ON CONFLICT (alvo, recurso) DO UPDATE SET leitura = EXCLUDED.leitura, escrita = EXCLUDED.escrita,
               updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
            corpo.alvo, corpo.recurso, corpo.leitura, corpo.escrita, u.id)
    await perm.invalidar()
    await audit.registrar("config", "regra_cliente", ator_id=u.id, parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


@router.delete("/clientes-regras/{rid}")
async def apagar_regra_cliente(rid: int, confirmacao: str | None = None, u: perm.Usuario = Depends(_admin)):
    _confirmado(confirmacao)  # apagar uma regra que bloqueava amplia o acesso
    async with db.pool().acquire() as conn:
        await conn.execute("DELETE FROM mcp_client_rules WHERE id = $1", rid)
    await perm.invalidar()
    await audit.registrar("config", "regra_cliente_apagada", ator_id=u.id, parametros={"id": rid})
    return {"ok": True}


# ── 8. sessões e credenciais ─────────────────────────────────────────────
@router.get("/sessoes")
async def lista_sessoes(user_id: int | None = None, ativas: bool = True, u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """SELECT s.id, s.user_id, s.client_id, COALESCE(c.nome, s.client_id) AS cliente, s.plataforma, s.tipo,
                      s.escopos, s.criado_em, s.ultimo_uso_em, s.ultimo_ip, s.expira_em, s.revogada_em, s.motivo_revogacao
               FROM mcp_sessions s LEFT JOIN mcp_clients c ON c.client_id = s.client_id
               WHERE ($1::bigint IS NULL OR s.user_id = $1) AND (NOT $2 OR (s.revogada_em IS NULL AND s.expira_em > NOW()))
               ORDER BY s.criado_em DESC LIMIT 500""", user_id, ativas)
    return {"sessoes": [_linha(r) for r in rows]}


@router.post("/sessoes/{sid}/revogar")
async def revogar_sessao(sid: str, u: perm.Usuario = Depends(_admin)):
    if not await sessoes.revogar(sid, por=u.id, motivo="revogada pelo administrador"):
        raise HTTPException(404, "Conexão não encontrada ou já revogada.")
    await audit.registrar("sessao", "revogada", ator_id=u.id, session_id=sid)
    return {"ok": True}


@router.post("/usuarios/{uid}/revogar-tudo")
async def revogar_tudo(uid: int, u: perm.Usuario = Depends(_admin)):
    n = await sessoes.revogar_do_usuario(uid, por=u.id, motivo="revogadas pelo administrador")
    await audit.registrar("sessao", "revogadas", user_id=uid, ator_id=u.id, parametros={"quantas": n})
    return {"ok": True, "revogadas": n}


@router.get("/credenciais")
async def credenciais(u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """SELECT c.id, c.nome, c.prefixo, c.owner_user_id, c.ferramentas, c.ips, c.criado_em, s.expira_em,
                      s.revogada_em, s.ultimo_uso_em, s.id AS session_id
               FROM mcp_automation_credentials c JOIN mcp_sessions s ON s.id = c.session_id ORDER BY c.criado_em DESC""")
    return {"credenciais": [_linha(r) for r in rows], "pode_criar": perm.pode_automacao(u)}


class NovaCredencial(_M):
    nome: str = Field(min_length=3, max_length=120)
    ferramentas: list[str] = Field(min_length=1, max_length=40)
    ips: list[str] = Field(default_factory=list, max_length=20)
    dias: int = Field(default=90, ge=1, le=365)
    confirmacao: str | None = None


@router.post("/credenciais")
async def criar_credencial(corpo: NovaCredencial, u: perm.Usuario = Depends(_admin)):
    _confirmado(corpo.confirmacao)
    if not perm.pode_automacao(u):
        raise HTTPException(403, "Credencial de automação: só ADMIN da equipe de TI, liberado para automação no MCP.")
    cfg = get_config()
    if corpo.dias > cfg.automacao_max_dias:
        raise HTTPException(400, f"Validade máxima: {cfg.automacao_max_dias} dias.")
    desconhecidas = [t for t in corpo.ferramentas if t not in CATALOGO]
    if desconhecidas:
        raise HTTPException(400, "Ferramentas desconhecidas: " + ", ".join(desconhecidas))
    import ipaddress

    for ip in corpo.ips:
        try:
            ipaddress.ip_network(ip, strict=False)
        except ValueError:
            raise HTTPException(400, f"IP/faixa inválida: {ip}") from None
    r = await sessoes.criar_credencial_automacao(owner=u.id, criado_por=u.id, nome=corpo.nome,
                                                 ferramentas=sorted(set(corpo.ferramentas)), ips=corpo.ips, dias=corpo.dias,
                                                 credencial_fp=u.credencial_fp)
    await audit.registrar("credencial", "criada", user_id=u.id, ator_id=u.id, session_id=r["session_id"],
                          parametros={"nome": corpo.nome, "ferramentas": corpo.ferramentas, "ips": corpo.ips, "dias": corpo.dias})
    return {"id": r["id"], "credencial": r["credencial"], "expira_em": r["expira_em"],
            "aviso": "Copie agora: a credencial não aparece de novo."}


@router.post("/credenciais/{cid}/revogar")
async def revogar_credencial(cid: str, u: perm.Usuario = Depends(_admin)):
    try:
        cuid = uuid.UUID(cid)
    except ValueError:
        raise HTTPException(404, "Credencial não encontrada.") from None
    async with db.pool().acquire() as conn:
        sid = await conn.fetchval("SELECT session_id FROM mcp_automation_credentials WHERE id = $1", cuid)
    if not sid:
        raise HTTPException(404, "Credencial não encontrada.")
    await sessoes.revogar(str(sid), por=u.id, motivo="credencial revogada")
    await audit.registrar("credencial", "revogada", ator_id=u.id, session_id=sid)
    return {"ok": True}


# ── 9. privacidade e mascaramento ────────────────────────────────────────
@router.get("/privacidade")
async def privacidade(u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch("SELECT * FROM mcp_privacy_rules ORDER BY alvo, categoria")
    return {"regras": [_linha(r) for r in rows], "categorias": privacy.CATEGORIAS, "padrao": privacy.PADRAO,
            "teto": privacy.TETO, "modos": privacy.MODOS,
            "fixo": "Senhas, tokens, chaves e credenciais nunca saem, em nenhuma configuração."}


class RegraPrivacidade(_M):
    alvo: str = Field(pattern=r"^(global|recurso:[a-z_]{2,40}|plataforma:[a-z0-9_]{2,40}|cliente:.{1,300})$")
    categoria: str
    modo: Literal["completo", "mascarado", "bloqueado"]
    confirmacao: str | None = None


@router.put("/privacidade")
async def mudar_privacidade(corpo: RegraPrivacidade, u: perm.Usuario = Depends(_admin)):
    if corpo.categoria not in privacy.CATEGORIAS:
        raise HTTPException(400, "Categoria desconhecida.")
    teto = privacy.TETO.get(corpo.categoria)
    if teto and corpo.modo == "completo":
        raise HTTPException(400, f"{privacy.CATEGORIAS[corpo.categoria]}: no máximo {teto}.")
    if corpo.modo != "bloqueado":
        _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO mcp_privacy_rules (alvo, categoria, modo, updated_by) VALUES ($1,$2,$3,$4)
               ON CONFLICT (alvo, categoria) DO UPDATE SET modo = EXCLUDED.modo, updated_by = EXCLUDED.updated_by,
               updated_at = NOW()""", corpo.alvo, corpo.categoria, corpo.modo, u.id)
    await perm.invalidar()
    await audit.registrar("config", "privacidade", ator_id=u.id, parametros=corpo.model_dump(exclude={"confirmacao"}))
    return {"ok": True}


@router.delete("/privacidade/{rid}")
async def apagar_privacidade(rid: int, confirmacao: str | None = None, u: perm.Usuario = Depends(_admin)):
    _confirmado(confirmacao)
    async with db.pool().acquire() as conn:
        await conn.execute("DELETE FROM mcp_privacy_rules WHERE id = $1", rid)
    await perm.invalidar()
    await audit.registrar("config", "privacidade_apagada", ator_id=u.id, parametros={"id": rid})
    return {"ok": True}


# ── 10. base de conhecimento ─────────────────────────────────────────────
@router.get("/conhecimento")
async def conhecimento(u: perm.Usuario = Depends(_admin)):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch("SELECT * FROM mcp_kb_rules ORDER BY tipo, valor")
    return {"regras": [_linha(r) for r in rows], "disponivel": kb.disponivel()}


class RegraKb(_M):
    tipo: Literal["categoria", "documento"]
    valor: str = Field(min_length=1, max_length=200)


@router.post("/conhecimento")
async def nova_regra_kb(corpo: RegraKb, u: perm.Usuario = Depends(_admin)):
    if corpo.tipo == "documento" and not corpo.valor.isdigit():
        raise HTTPException(400, "Documento: informe o número (id).")
    async with db.pool().acquire() as conn:
        await conn.execute("INSERT INTO mcp_kb_rules (tipo, valor, created_by) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
                           corpo.tipo, corpo.valor, u.id)
    await perm.invalidar()
    await audit.registrar("config", "kb_restricao", ator_id=u.id, parametros=corpo.model_dump())
    return {"ok": True}


@router.delete("/conhecimento/{rid}")
async def apagar_regra_kb(rid: int, confirmacao: str | None = None, u: perm.Usuario = Depends(_admin)):
    _confirmado(confirmacao)
    async with db.pool().acquire() as conn:
        await conn.execute("DELETE FROM mcp_kb_rules WHERE id = $1", rid)
    await perm.invalidar()
    await audit.registrar("config", "kb_restricao_apagada", ator_id=u.id, parametros={"id": rid})
    return {"ok": True}


class TesteKb(_M):
    pergunta: str = Field(min_length=2, max_length=300)


@router.post("/conhecimento/testar")
async def testar_kb(corpo: TesteKb, u: perm.Usuario = Depends(_admin)):
    c = await perm.carregar()
    try:
        return await kb.buscar(u.id, corpo.pergunta, 5, c["kb"])
    except kb.KbErro as e:
        raise HTTPException(e.status if e.status < 500 else 503, e.msg) from None


# ── 11. auditoria ────────────────────────────────────────────────────────
@router.get("/auditoria")
async def auditoria(evento: str | None = None, user_id: int | None = None, ferramenta: str | None = None,
                    status: str | None = None, pagina: int = 1, u: perm.Usuario = Depends(_admin)):
    pagina = max(1, min(pagina, 500))
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """SELECT * FROM mcp_audit WHERE ($1::text IS NULL OR evento = $1) AND ($2::bigint IS NULL OR user_id = $2)
                 AND ($3::text IS NULL OR ferramenta = $3) AND ($4::text IS NULL OR status = $4)
               ORDER BY ts DESC LIMIT 101 OFFSET $5""", evento, user_id, ferramenta, status, (pagina - 1) * 100)
    return {"registros": [_linha(r) for r in rows[:100]], "pagina": pagina, "tem_mais": len(rows) > 100}


# ── 12. saúde e desligamento emergencial ─────────────────────────────────
@router.get("/saude")
async def saude(u: perm.Usuario = Depends(_admin)):
    cfg = get_config()
    out = {"configuracao_faltando": cfg.problemas(), "servico_flag": cfg.enabled, "servico_ativo": await perm.servico_ativo()}
    try:
        async with db.pool().acquire() as conn:
            await conn.fetchval("SELECT 1")
        out["banco"] = "ok"
    except Exception:  # noqa: BLE001
        out["banco"] = "fora"
    try:
        await redis().ping()
        out["redis"] = "ok"
        out["emergencia"] = await redis().get(chave("kill")) == "1"
    except Exception:  # noqa: BLE001
        out["redis"] = "fora"
    try:
        r = await painel.cliente().get("/health", timeout=5)
        out["painel"] = "ok" if r.status_code == 200 else f"http {r.status_code}"
    except Exception:  # noqa: BLE001
        out["painel"] = "fora"
    out["conhecimento"] = "configurado" if kb.disponivel() else "não configurado"
    async with db.pool().acquire() as conn:
        out["latencia_24h"] = dict(await conn.fetchrow(
            """SELECT COUNT(*) AS chamadas, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY duracao_ms) AS p50,
                      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duracao_ms) AS p95
               FROM mcp_audit WHERE evento = 'ferramenta' AND ts > NOW() - INTERVAL '24 hours'"""))
    return out


class Emergencia(_M):
    ativo: bool
    confirmacao: str | None = None


@router.post("/emergencia")
async def emergencia(corpo: Emergencia, u: perm.Usuario = Depends(_admin)):
    """Desligamento emergencial: todas as chamadas e logins param na hora (Redis + banco)."""
    _confirmado(corpo.confirmacao)
    if corpo.ativo:
        await redis().delete(chave("kill"))
    else:
        await redis().set(chave("kill"), "1")
    async with db.pool().acquire() as conn:
        await conn.execute("""INSERT INTO mcp_settings (key, value, updated_by) VALUES ('ativo', $1, $2)
                              ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_by = EXCLUDED.updated_by,
                              updated_at = NOW()""", corpo.ativo, u.id)
    await perm.invalidar()
    await audit.registrar("config", "emergencia_" + ("religado" if corpo.ativo else "desligado"), ator_id=u.id)
    return {"ok": True, "servico_ativo": await perm.servico_ativo()}


# ── importar do Assistente IA (sugestão inicial) ────────────────────────
_MAPA_RECURSOS = {"vendas": "vendas", "performance": "performance", "metas": "metas", "premiacoes": "premiacoes",
                  "financeiro": "financeiro", "academico": "academico", "inscricoes": "inscricoes",
                  "operacional": "chamados", "precos": "precos", "polos_cursos": "polos_cursos",
                  "conhecimento": "conhecimento"}
_MAPA_PERFIS = {"admin": "admin", "coordenador": "gestao", "consultor": "consultor"}


class Importar(_M):
    aplicar: bool = False
    confirmacao: str | None = None


@router.post("/importar-assistente")
async def importar_assistente(corpo: Importar, u: perm.Usuario = Depends(_admin)):
    """Lê (só leitura) as permissões do Assistente IA e devolve a sugestão; com `aplicar`, grava só leitura
    (escrita continua bloqueada) e as equipes dos coordenadores. Não libera acesso a ninguém."""
    cfg = get_config()
    if not cfg.ai_database_url:
        raise HTTPException(400, "MCP_AI_DATABASE_URL não configurada.")
    import asyncpg

    try:
        conn = await asyncpg.connect(cfg.ai_database_url, timeout=10, server_settings={"default_transaction_read_only": "on"})
    except Exception:  # noqa: BLE001
        raise HTTPException(503, "Não consegui ler o banco do assistente.") from None
    try:
        perfis = await conn.fetch("SELECT perfil, recurso, nivel FROM ai_role_permissions")
        usuarios = await conn.fetch("SELECT user_id, recurso, nivel FROM ai_user_permissions")
        equipes_ai = await conn.fetch("SELECT user_id, equipe FROM ai_user_teams")
    finally:
        await conn.close()
    sug = {
        "perfil": [{"perfil": _MAPA_PERFIS[r["perfil"]], "recurso": _MAPA_RECURSOS[r["recurso"]], "acao": "leitura",
                    "nivel": r["nivel"]} for r in perfis if r["perfil"] in _MAPA_PERFIS and r["recurso"] in _MAPA_RECURSOS],
        "usuario": [{"user_id": r["user_id"], "recurso": _MAPA_RECURSOS[r["recurso"]], "acao": "leitura", "nivel": r["nivel"]}
                    for r in usuarios if r["recurso"] in _MAPA_RECURSOS],
        "equipes": [{"user_id": r["user_id"], "equipe": r["equipe"]} for r in equipes_ai],
    }
    if not corpo.aplicar:
        return {"sugestao": sug, "aplicado": False}
    _confirmado(corpo.confirmacao)
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            for p in sug["perfil"]:
                await conn.execute(
                    """INSERT INTO mcp_profile_permissions (perfil, recurso, acao, nivel, updated_by) VALUES ($1,$2,$3,$4,$5)
                       ON CONFLICT (perfil, recurso, acao) DO UPDATE SET nivel = EXCLUDED.nivel, updated_by = EXCLUDED.updated_by,
                       updated_at = NOW()""", p["perfil"], p["recurso"], "leitura", p["nivel"], u.id)
            for p in sug["usuario"]:
                await conn.execute(
                    """INSERT INTO mcp_user_permissions (user_id, recurso, acao, nivel, updated_by) VALUES ($1,$2,$3,$4,$5)
                       ON CONFLICT (user_id, recurso, acao) DO UPDATE SET nivel = EXCLUDED.nivel, updated_by = EXCLUDED.updated_by,
                       updated_at = NOW()""", p["user_id"], p["recurso"], "leitura", p["nivel"], u.id)
            for e in sug["equipes"]:
                await conn.execute("INSERT INTO mcp_manager_teams (user_id, equipe, updated_by) VALUES ($1,$2,$3) "
                                   "ON CONFLICT DO NOTHING", e["user_id"], e["equipe"], u.id)
    await perm.invalidar()
    await audit.registrar("permissao", "importado_do_assistente", ator_id=u.id,
                          parametros={k: len(v) for k, v in sug.items()})
    return {"sugestao": sug, "aplicado": True}
