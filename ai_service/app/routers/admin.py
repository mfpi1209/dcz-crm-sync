"""Administração do assistente: Geral, Permissões, Consumo, Conversas (supervisão), Lacunas,
Indicadores, Auditoria e Saúde. Cada rota confere o nível no backend."""
from __future__ import annotations

import contextvars
import datetime as dt
import time
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from .. import audit, concurrency, db, painel, perm, settings_store
from ..config import get_config
from ..deps import exige_admin, exige_nivel, usuario_atual
from ..llm.provider import ErroModelo, Pedido, provedor
from ..redis_client import redis
from .chat import mensagens_para_tela

router = APIRouter(prefix="/api/admin")
supervisao = APIRouter(prefix="/api/supervisao")
BRT = dt.timezone(dt.timedelta(hours=-3))


def _periodo(de: str | None, ate: str | None) -> tuple[dt.datetime, dt.datetime]:
    hoje = dt.datetime.now(BRT).date()
    try:
        d1 = dt.date.fromisoformat(de) if de else hoje.replace(day=1)
        d2 = dt.date.fromisoformat(ate) if ate else hoje
    except ValueError as e:
        raise HTTPException(400, "Datas no formato AAAA-MM-DD.") from e
    ini = dt.datetime.combine(d1, dt.time.min, BRT)
    fim = dt.datetime.combine(d2 + dt.timedelta(days=1), dt.time.min, BRT)
    return ini, fim


def _num(v):
    if isinstance(v, Decimal):
        return float(v)
    return v


# ── Geral ────────────────────────────────────────────────────────────────
@router.get("/config")
async def ler_config(u: perm.Usuario = Depends(exige_admin)):
    s = await settings_store.todas()
    cfg = get_config()
    return {"config": s, "infra": {
        "max_sessoes": cfg.max_sessions, "max_geracoes": cfg.max_generations,
        "max_geracoes_por_usuario": cfg.max_generations_per_user, "max_mcp": cfg.max_mcp_calls,
        "max_painel": cfg.max_painel_calls, "db_pool_por_processo": cfg.db_pool_max,
        "timeout_db_s": cfg.db_timeout_s, "timeout_mcp_s": cfg.mcp_timeout_s, "timeout_execucao_s": cfg.run_timeout_s,
        "fila_max": cfg.queue_max, "embedding": cfg.embedding_model,
    }, "faltando": cfg.problemas()}


_ator_teste: contextvars.ContextVar[int] = contextvars.ContextVar("ator_teste", default=0)


def _png_vermelho_8x8() -> bytes:
    import io

    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", (8, 8), (255, 0, 0)).save(buf, "PNG")
    return buf.getvalue()


async def testar_imagem(model: str) -> str | None:
    """Manda um PNG 8x8 vermelho ao modelo. Devolve a mensagem de erro, ou None se ele leu a imagem."""
    import base64

    from .. import budget

    url = "data:image/png;base64," + base64.b64encode(_png_vermelho_8x8()).decode()
    p = Pedido(model=model, instructions="Responda com uma palavra.", max_output_tokens=256, input=[
        {"role": "user", "content": [{"type": "input_text", "text": "Qual a cor dominante? Uma palavra."},
                                     {"type": "input_image", "image_url": url, "detail": "low"}]}])
    try:
        _texto, uso = await provedor().completar(p)
    except ErroModelo as e:
        return e.mensagem
    await budget.registrar_uso(user_id=_ator_teste.get(), equipe=None, kind="teste_modelo", model=model, uso=uso)
    return None


@router.put("/config")
async def gravar_config(dados: dict, request: Request, u: perm.Usuario = Depends(exige_admin)):
    antes = await settings_store.todas()
    try:
        limpas = settings_store.validar(dados)
    except ValueError as e:
        raise HTTPException(400, {"erro": "Configuração inválida.", "campos": e.args[0]}) from e
    ligado = limpas.get("attachments_enabled", antes.get("attachments_enabled"))
    modelo = limpas.get("model", antes.get("model"))
    virou_ligado = ligado and not antes.get("attachments_enabled")
    trocou_modelo = "model" in limpas and limpas["model"] != antes.get("model")
    if ligado and modelo and (virou_ligado or trocou_modelo):
        _ator_teste.set(u.id)
        motivo = await testar_imagem(modelo)
        if motivo:
            raise HTTPException(400, {"erro": f"O modelo {modelo} não leu a imagem de teste: {motivo}",
                                      "campos": ["attachments_enabled"]})
    await settings_store.gravar(limpas, u.id)
    dias = limpas.get("attachments_retention_days")
    if dias is not None and dias < int(antes.get("attachments_retention_days") or dias):
        # reduzir a guarda vale para o que já está guardado (o worker apaga na próxima volta); aumentar não estende
        async with db.pool().acquire() as conn:
            await conn.execute("UPDATE ai_attachments SET expira_em = LEAST(expira_em, criado_em + "
                               "make_interval(days => $1)) WHERE apagado_em IS NULL", int(dias))
    mudou = {k: {"antes": antes.get(k), "depois": v} for k, v in limpas.items() if antes.get(k) != v}
    for k in ("instructions",):
        if k in mudou:
            mudou[k] = {"alterado": True, "tamanho": len(limpas[k])}
    await audit.registrar("config_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="config",
                          detalhes=mudou, ip=request.client.host if request.client else None)
    return {"config": await settings_store.todas()}


@router.get("/modelos")
async def modelos(u: perm.Usuario = Depends(exige_admin)):
    try:
        lista = await provedor().modelos()
    except ErroModelo as e:
        raise HTTPException(502, e.mensagem) from e
    ids = [m["id"] for m in lista]
    procurados = {nome: [i for i in ids if nome in i.lower()] for nome in ("luna", "sol")}
    return {"modelos": lista, "procurados": procurados,
            "aviso": "A lista vem da própria conta da OpenAI. Os nomes 'Luna' e 'Sol' só valem se aparecerem aqui."}


class TesteModelo(BaseModel):
    model: str = Field(min_length=1, max_length=100)
    reasoning_effort: str = ""


@router.post("/modelos/testar")
async def testar_modelo(dados: TesteModelo, u: perm.Usuario = Depends(exige_admin)):
    from .. import budget

    inicio = time.monotonic()
    p = Pedido(model=dados.model, instructions="Responda apenas: ok", input=[{"role": "user", "content": "teste"}],
               max_output_tokens=256, reasoning_effort=dados.reasoning_effort)
    try:
        texto, uso = await provedor().completar(p)
    except ErroModelo as e:
        return {"ok": False, "erro": e.mensagem}
    await budget.registrar_uso(user_id=u.id, equipe=None, kind="teste_modelo", model=dados.model, uso=uso)
    return {"ok": True, "resposta": texto[:200], "latencia_ms": int((time.monotonic() - inicio) * 1000),
            "uso": uso.__dict__}


# ── Permissões ───────────────────────────────────────────────────────────
@router.get("/permissoes")
async def ler_permissoes(u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        perfil = [dict(r) for r in await conn.fetch("SELECT perfil, recurso, nivel FROM ai_role_permissions")]
        usuario = [dict(r) for r in await conn.fetch("SELECT user_id, recurso, nivel FROM ai_user_permissions")]
        perfis = [dict(r) for r in await conn.fetch("SELECT user_id, perfil FROM ai_user_profiles")]
        equipes = [dict(r) for r in await conn.fetch("SELECT user_id, equipe FROM ai_user_teams")]
        ferramentas = [dict(r) for r in await conn.fetch("SELECT user_id, tool_key, allowed FROM ai_user_tool_permissions")]
    return {"recursos": perm.RECURSOS, "niveis": perm.NIVEIS, "perfis": perm.PERFIS, "padrao": perm.PADRAO,
            "teto": perm.TETO, "matriz": perfil, "usuarios": usuario, "perfis_usuario": perfis,
            "equipes_usuario": equipes, "ferramentas_usuario": ferramentas}


class MudancaPerfil(BaseModel):
    perfil: str
    recurso: str
    nivel: str


@router.put("/permissoes/perfil")
async def gravar_perfil(d: MudancaPerfil, u: perm.Usuario = Depends(exige_admin)):
    if d.perfil not in perm.PERFIS or d.recurso not in perm.RECURSOS or d.nivel not in perm.NIVEIS:
        raise HTTPException(400, "Perfil, recurso ou nível inválido.")
    if d.perfil == "admin" and d.recurso == "configuracao" and d.nivel != "total":
        raise HTTPException(400, "Não é possível tirar a configuração do perfil admin.")
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_role_permissions (perfil, recurso, nivel, updated_by) VALUES ($1,$2,$3,$4)
               ON CONFLICT (perfil, recurso) DO UPDATE SET nivel = EXCLUDED.nivel, updated_by = EXCLUDED.updated_by,
               updated_at = NOW()""", d.perfil, d.recurso, d.nivel, u.id)
    await perm.invalidar()
    await audit.registrar("permissao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="perfil",
                          alvo_id=d.perfil, detalhes=d.model_dump())
    return {"ok": True}


class MudancaUsuario(BaseModel):
    user_id: int
    recurso: str
    nivel: str | None = None


@router.put("/permissoes/usuario")
async def gravar_usuario(d: MudancaUsuario, u: perm.Usuario = Depends(exige_admin)):
    if d.recurso not in perm.RECURSOS or (d.nivel is not None and d.nivel not in perm.NIVEIS):
        raise HTTPException(400, "Recurso ou nível inválido.")
    async with db.pool().acquire() as conn:
        if d.nivel is None:
            await conn.execute("DELETE FROM ai_user_permissions WHERE user_id = $1 AND recurso = $2", d.user_id, d.recurso)
        else:
            await conn.execute(
                """INSERT INTO ai_user_permissions (user_id, recurso, nivel, updated_by) VALUES ($1,$2,$3,$4)
                   ON CONFLICT (user_id, recurso) DO UPDATE SET nivel = EXCLUDED.nivel,
                   updated_by = EXCLUDED.updated_by, updated_at = NOW()""", d.user_id, d.recurso, d.nivel, u.id)
    await perm.invalidar()
    await audit.registrar("permissao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="usuario",
                          alvo_id=d.user_id, detalhes=d.model_dump())
    return {"ok": True}


class PerfilUsuario(BaseModel):
    perfil: str | None = None


@router.put("/usuarios/{user_id}/perfil")
async def gravar_perfil_usuario(user_id: int, d: PerfilUsuario, u: perm.Usuario = Depends(exige_admin)):
    if d.perfil is not None and d.perfil not in perm.PERFIS:
        raise HTTPException(400, "Perfil inválido.")
    async with db.pool().acquire() as conn:
        if d.perfil is None:
            await conn.execute("DELETE FROM ai_user_profiles WHERE user_id = $1", user_id)
        else:
            await conn.execute(
                """INSERT INTO ai_user_profiles (user_id, perfil, updated_by) VALUES ($1,$2,$3)
                   ON CONFLICT (user_id) DO UPDATE SET perfil = EXCLUDED.perfil, updated_by = EXCLUDED.updated_by,
                   updated_at = NOW()""", user_id, d.perfil, u.id)
    await perm.invalidar()
    await audit.registrar("permissao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="perfil_usuario",
                          alvo_id=user_id, detalhes={"perfil": d.perfil})
    return {"ok": True, "aviso": "Perfil admin no assistente só vale para quem é admin no painel."}


class EquipesUsuario(BaseModel):
    equipes: list[str] = Field(default_factory=list, max_length=50)


@router.put("/usuarios/{user_id}/equipes")
async def gravar_equipes(user_id: int, d: EquipesUsuario, u: perm.Usuario = Depends(exige_admin)):
    nomes = sorted({e.strip() for e in d.equipes if e.strip()})
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM ai_user_teams WHERE user_id = $1", user_id)
            for e in nomes:
                await conn.execute("INSERT INTO ai_user_teams (user_id, equipe, updated_by) VALUES ($1,$2,$3)",
                                   user_id, e, u.id)
    await perm.invalidar()
    await audit.registrar("permissao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="equipes_usuario",
                          alvo_id=user_id, detalhes={"equipes": nomes})
    return {"ok": True}


class FerramentaUsuario(BaseModel):
    tool_key: str = Field(min_length=1, max_length=300)
    allowed: bool | None = None


@router.put("/usuarios/{user_id}/ferramentas")
async def gravar_ferramenta_usuario(user_id: int, d: FerramentaUsuario, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        if d.allowed is None:
            await conn.execute("DELETE FROM ai_user_tool_permissions WHERE user_id = $1 AND tool_key = $2",
                               user_id, d.tool_key)
        else:
            await conn.execute(
                """INSERT INTO ai_user_tool_permissions (user_id, tool_key, allowed, updated_by) VALUES ($1,$2,$3,$4)
                   ON CONFLICT (user_id, tool_key) DO UPDATE SET allowed = EXCLUDED.allowed,
                   updated_by = EXCLUDED.updated_by, updated_at = NOW()""", user_id, d.tool_key, d.allowed, u.id)
    await perm.invalidar()
    await audit.registrar("permissao_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="ferramenta_usuario",
                          alvo_id=user_id, detalhes=d.model_dump())
    return {"ok": True}


@router.get("/painel/{o_que}")
async def listas_do_painel(o_que: str, u: perm.Usuario = Depends(exige_admin)):
    if o_que not in ("usuarios", "equipes"):
        raise HTTPException(404, "Lista desconhecida.")
    try:
        return await painel.listar(u.id, o_que)
    except painel.PainelErro as e:
        raise HTTPException(502, e.mensagem) from e


# ── Consumo ──────────────────────────────────────────────────────────────
@router.get("/consumo")
async def consumo(de: str | None = None, ate: str | None = None, u: perm.Usuario = Depends(exige_admin)):
    ini, fim = _periodo(de, ate)
    async with db.pool().acquire() as conn:
        total = await conn.fetchrow(
            """SELECT COALESCE(SUM(input_tokens),0) entrada, COALESCE(SUM(cached_input_tokens),0) cache,
                      COALESCE(SUM(output_tokens),0) saida, COALESCE(SUM(reasoning_tokens),0) raciocinio,
                      COALESCE(SUM(cost_usd),0) custo, COUNT(*) FILTER (WHERE cost_usd IS NULL) sem_tarifa,
                      COUNT(DISTINCT run_id) FILTER (WHERE kind='resposta') perguntas,
                      COUNT(DISTINCT user_id) usuarios
               FROM ai_usage WHERE created_at >= $1 AND created_at < $2""", ini, fim)
        por_usuario = await conn.fetch(
            """SELECT user_id, COALESCE(SUM(input_tokens),0) entrada, COALESCE(SUM(output_tokens),0) saida,
                      COALESCE(SUM(cost_usd),0) custo, COUNT(DISTINCT run_id) FILTER (WHERE kind='resposta') perguntas
               FROM ai_usage WHERE created_at >= $1 AND created_at < $2 GROUP BY user_id ORDER BY custo DESC, entrada DESC""",
            ini, fim)
        por_equipe = await conn.fetch(
            """SELECT COALESCE(equipe, '(sem equipe)') equipe, COALESCE(SUM(input_tokens+output_tokens),0) tokens,
                      COALESCE(SUM(cost_usd),0) custo, COUNT(DISTINCT run_id) FILTER (WHERE kind='resposta') perguntas
               FROM ai_usage WHERE created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY custo DESC""", ini, fim)
        por_modelo = await conn.fetch(
            """SELECT model, kind, COALESCE(SUM(input_tokens),0) entrada, COALESCE(SUM(output_tokens),0) saida,
                      COALESCE(SUM(cost_usd),0) custo FROM ai_usage WHERE created_at >= $1 AND created_at < $2
               GROUP BY model, kind ORDER BY model, kind""", ini, fim)
        por_dia = await conn.fetch(
            """SELECT (created_at AT TIME ZONE 'UTC' - INTERVAL '3 hours')::date dia,
                      COALESCE(SUM(input_tokens+output_tokens),0) tokens, COALESCE(SUM(cost_usd),0) custo
               FROM ai_usage WHERE created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY 1""", ini, fim)
    conv = lambda rows: [{k: _num(v) for k, v in dict(r).items()} for r in rows]  # noqa: E731
    return {"periodo": {"de": ini.date().isoformat(), "ate": (fim - dt.timedelta(days=1)).date().isoformat()},
            "total": {k: _num(v) for k, v in dict(total).items()}, "por_usuario": conv(por_usuario),
            "por_equipe": conv(por_equipe), "por_modelo": conv(por_modelo),
            "por_dia": [{"dia": r["dia"].isoformat(), "tokens": r["tokens"], "custo": _num(r["custo"])} for r in por_dia]}


@router.get("/limites")
async def ler_limites(u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch("SELECT * FROM ai_usage_limits ORDER BY scope, scope_id")
    return {"limites": [{k: _num(v) for k, v in dict(r).items() if k not in ("updated_at",)} for r in linhas]}


class Limite(BaseModel):
    scope: str
    scope_id: str = ""
    monthly_budget_usd: float | None = Field(default=None, ge=0)
    daily_budget_usd: float | None = Field(default=None, ge=0)
    monthly_requests: int | None = Field(default=None, ge=0)
    daily_requests: int | None = Field(default=None, ge=0)
    monthly_tokens: int | None = Field(default=None, ge=0)


@router.put("/limites")
async def gravar_limite(d: Limite, u: perm.Usuario = Depends(exige_admin)):
    if d.scope not in ("global", "usuario", "equipe"):
        raise HTTPException(400, "Escopo inválido.")
    sid = "" if d.scope == "global" else d.scope_id.strip()
    if d.scope == "usuario" and not sid.isdigit():
        raise HTTPException(400, "Informe o id do usuário.")
    if d.scope == "equipe" and not sid:
        raise HTTPException(400, "Informe o nome da equipe.")
    vazio = all(v is None for v in (d.monthly_budget_usd, d.daily_budget_usd, d.monthly_requests,
                                     d.daily_requests, d.monthly_tokens))
    async with db.pool().acquire() as conn:
        if vazio:
            await conn.execute("DELETE FROM ai_usage_limits WHERE scope = $1 AND scope_id = $2", d.scope, sid)
        else:
            await conn.execute(
                """INSERT INTO ai_usage_limits (scope, scope_id, monthly_budget_usd, daily_budget_usd, monthly_requests,
                       daily_requests, monthly_tokens, updated_by) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                   ON CONFLICT (scope, scope_id) DO UPDATE SET monthly_budget_usd=EXCLUDED.monthly_budget_usd,
                     daily_budget_usd=EXCLUDED.daily_budget_usd, monthly_requests=EXCLUDED.monthly_requests,
                     daily_requests=EXCLUDED.daily_requests, monthly_tokens=EXCLUDED.monthly_tokens,
                     updated_by=EXCLUDED.updated_by, updated_at=NOW()""",
                d.scope, sid, d.monthly_budget_usd, d.daily_budget_usd, d.monthly_requests, d.daily_requests,
                d.monthly_tokens, u.id)
    await audit.registrar("limite_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo=d.scope, alvo_id=sid,
                          detalhes=d.model_dump())
    return {"ok": True}


@router.get("/tarifas")
async def ler_tarifas(u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch("SELECT * FROM ai_model_prices ORDER BY model, effective_from DESC")
    return {"tarifas": [{k: (_num(v) if not isinstance(v, (dt.date, dt.datetime)) else v.isoformat())
                         for k, v in dict(r).items()} for r in linhas],
            "aviso": "Cadastre só tarifas oficiais, com a data de vigência e a fonte (ex.: página de preços da OpenAI)."}


class Tarifa(BaseModel):
    model: str = Field(min_length=1, max_length=100)
    input_per_1m: float = Field(ge=0)
    cached_input_per_1m: float = Field(default=0, ge=0)
    output_per_1m: float = Field(ge=0)
    effective_from: str
    source: str = Field(min_length=3, max_length=300)


@router.post("/tarifas")
async def gravar_tarifa(d: Tarifa, u: perm.Usuario = Depends(exige_admin)):
    try:
        quando = dt.date.fromisoformat(d.effective_from)
    except ValueError as e:
        raise HTTPException(400, "Data de vigência AAAA-MM-DD.") from e
    async with db.pool().acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_model_prices (model, input_per_1m, cached_input_per_1m, output_per_1m, effective_from,
                   source, created_by) VALUES ($1,$2,$3,$4,$5,$6,$7)
               ON CONFLICT (model, effective_from) DO UPDATE SET input_per_1m=EXCLUDED.input_per_1m,
                 cached_input_per_1m=EXCLUDED.cached_input_per_1m, output_per_1m=EXCLUDED.output_per_1m,
                 source=EXCLUDED.source, created_by=EXCLUDED.created_by""",
            d.model, Decimal(str(d.input_per_1m)), Decimal(str(d.cached_input_per_1m)),
            Decimal(str(d.output_per_1m)), quando, d.source, u.id)
    await audit.registrar("preco_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="tarifa",
                          alvo_id=d.model, detalhes=d.model_dump())
    return {"ok": True}


@router.delete("/tarifas/{tarifa_id}")
async def apagar_tarifa(tarifa_id: int, u: perm.Usuario = Depends(exige_admin)):
    async with db.pool().acquire() as conn:
        usada = await conn.fetchval("SELECT 1 FROM ai_usage WHERE price_id = $1 LIMIT 1", tarifa_id)
        if usada:
            raise HTTPException(409, "Tarifa já usada em cálculos; cadastre uma nova vigência em vez de apagar.")
        await conn.execute("DELETE FROM ai_model_prices WHERE id = $1", tarifa_id)
    await audit.registrar("preco_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="tarifa",
                          alvo_id=tarifa_id, detalhes={"apagada": True})
    return {"ok": True}


# ── Indicadores ──────────────────────────────────────────────────────────
@router.get("/indicadores")
async def indicadores(de: str | None = None, ate: str | None = None, u: perm.Usuario = Depends(exige_admin)):
    ini, fim = _periodo(de, ate)
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            """SELECT COUNT(DISTINCT user_id) FILTER (WHERE role='user') ativos,
                      COUNT(*) FILTER (WHERE role='user') perguntas,
                      COUNT(*) FILTER (WHERE role='assistant' AND ungrounded) sem_fundamento,
                      COUNT(*) FILTER (WHERE role='assistant' AND status='erro') erros,
                      COUNT(*) FILTER (WHERE role='assistant') respostas,
                      AVG(latency_ms) FILTER (WHERE role='assistant' AND status='ok') latencia_media
               FROM ai_messages WHERE created_at >= $1 AND created_at < $2""", ini, fim)
        por_usuario = await conn.fetch(
            """SELECT user_id, COUNT(*) perguntas FROM ai_messages WHERE role='user' AND created_at >= $1
               AND created_at < $2 GROUP BY user_id ORDER BY perguntas DESC LIMIT 100""", ini, fim)
        ferramentas = await conn.fetch(
            """SELECT source, tool_name, COUNT(*) total, COUNT(*) FILTER (WHERE status <> 'ok' AND status <> 'proposta') falhas,
                      AVG(duration_ms) ms FROM ai_tool_executions WHERE created_at >= $1 AND created_at < $2
               GROUP BY source, tool_name ORDER BY total DESC LIMIT 50""", ini, fim)
        falhas_integ = await conn.fetch(
            """SELECT i.name, COUNT(e.id) falhas FROM ai_integration_errors e JOIN ai_integrations i
               ON i.id = e.integration_id WHERE e.at >= $1 AND e.at < $2 GROUP BY i.name ORDER BY falhas DESC""", ini, fim)
        avaliacoes = await conn.fetchrow(
            """SELECT COUNT(*) FILTER (WHERE rating = 1) positivas, COUNT(*) FILTER (WHERE rating = -1) negativas
               FROM ai_feedback WHERE created_at >= $1 AND created_at < $2""", ini, fim)
        custo_usuario = await conn.fetch(
            """SELECT user_id, COALESCE(SUM(cost_usd),0) custo, COALESCE(SUM(input_tokens+output_tokens),0) tokens
               FROM ai_usage WHERE created_at >= $1 AND created_at < $2 GROUP BY user_id ORDER BY custo DESC LIMIT 100""",
            ini, fim)
        assuntos = await conn.fetch(
            """SELECT palavra, COUNT(*) n FROM (
                   SELECT unnest(tsvector_to_array(to_tsvector('portuguese', content))) palavra
                   FROM ai_messages WHERE role='user' AND created_at >= $1 AND created_at < $2) x
               WHERE length(palavra) > 3 GROUP BY palavra ORDER BY n DESC LIMIT 25""", ini, fim)
    conv = lambda rows: [{k: _num(v) for k, v in dict(x).items()} for x in rows]  # noqa: E731
    base = {k: _num(v) for k, v in dict(r).items()}
    base["latencia_media"] = round(base["latencia_media"] or 0)
    return {"resumo": base, "por_usuario": conv(por_usuario), "ferramentas": conv(ferramentas),
            "falhas_integracao": conv(falhas_integ), "avaliacoes": dict(avaliacoes),
            "custo_por_usuario": conv(custo_usuario), "assuntos": conv(assuntos)}


# ── Auditoria ────────────────────────────────────────────────────────────
@router.get("/auditoria")
async def auditoria(acao: str | None = None, ator: int | None = None, de: str | None = None, ate: str | None = None,
                    pagina: int = Query(1, ge=1, le=1000), u: perm.Usuario = Depends(exige_admin)):
    ini, fim = _periodo(de, ate)
    conds, args = ["at >= $1", "at < $2"], [ini, fim]
    if acao:
        args.append(acao)
        conds.append(f"action = ${len(args)}")
    if ator:
        args.append(ator)
        conds.append(f"actor_id = ${len(args)}")
    args += [100, (pagina - 1) * 100]
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            f"""SELECT id, at, actor_id, actor_name, action, target_type, target_id, details, ip
                FROM ai_audit_logs WHERE {' AND '.join(conds)} ORDER BY at DESC LIMIT ${len(args) - 1}
                OFFSET ${len(args)}""", *args)
    return {"eventos": [{**dict(r), "at": r["at"].isoformat()} for r in linhas], "pagina": pagina}


# ── Saúde ────────────────────────────────────────────────────────────────
_saude_openai: dict = {"em": 0.0, "dados": None}


@router.get("/saude")
async def saude(u: perm.Usuario = Depends(exige_admin)):
    out: dict = {"servico": {"ligado": get_config().enabled, "faltando": get_config().problemas()}}
    t = time.monotonic()
    try:
        await redis().ping()
        out["redis"] = {"ok": True, "ms": int((time.monotonic() - t) * 1000)}
    except Exception as e:  # noqa: BLE001
        out["redis"] = {"ok": False, "erro": type(e).__name__}
    t = time.monotonic()
    try:
        async with db.pool().acquire() as conn:
            await conn.fetchval("SELECT 1")
            out["banco"] = {"ok": True, "ms": int((time.monotonic() - t) * 1000), "pool": db.pool().get_size(),
                            "pgvector": await db.tem_pgvector()}
            ult = await conn.fetchrow(
                """SELECT AVG(latency_ms) FILTER (WHERE status='ok') lat, COUNT(*) total,
                          COUNT(*) FILTER (WHERE status='erro') erros
                   FROM ai_messages WHERE role='assistant' AND created_at > NOW() - INTERVAL '24 hours'""")
            out["execucoes_24h"] = {"latencia_media_ms": round(ult["lat"] or 0), "total": ult["total"],
                                    "erros": ult["erros"],
                                    "taxa_erro": round(100 * ult["erros"] / ult["total"], 1) if ult["total"] else 0}
            out["mcps"] = [dict(r) | {"last_check_at": r["last_check_at"].isoformat() if r["last_check_at"] else None}
                           for r in await conn.fetch(
                               """SELECT id, name, active, last_status, last_error, last_latency_ms, last_check_at
                                  FROM ai_integrations ORDER BY name""")]
            out["indexacao"] = dict(await conn.fetchrow(
                """SELECT COUNT(*) FILTER (WHERE status='aguardando_indexacao') aguardando,
                          COUNT(*) FILTER (WHERE status='indexando') indexando,
                          COUNT(*) FILTER (WHERE status='erro') erro
                   FROM ai_knowledge_documents WHERE deleted_at IS NULL"""))
            a = await conn.fetchrow(
                """SELECT COUNT(*) n, COALESCE(SUM(tamanho), 0) bytes,
                          COUNT(*) FILTER (WHERE expira_em BETWEEN NOW() AND NOW() + INTERVAL '7 days') vencendo
                   FROM ai_attachments WHERE apagado_em IS NULL""")
            out["anexos"] = {"quantidade": a["n"], "mb": round(float(a["bytes"]) / 1048576, 1),
                             "vencendo_7d": a["vencendo"]}
    except Exception as e:  # noqa: BLE001
        out["banco"] = {"ok": False, "erro": type(e).__name__}
    try:
        out["ocupacao"] = await concurrency.ocupacao()
    except Exception:  # noqa: BLE001
        out["ocupacao"] = None
    # 1ª leitura sempre consulta: em máquina recém-ligada o relógio monotônico pode estar abaixo de 60 s
    if _saude_openai["dados"] is None or time.monotonic() - _saude_openai["em"] > 60:
        t = time.monotonic()
        try:
            await provedor().modelos()
            _saude_openai["dados"] = {"ok": True, "ms": int((time.monotonic() - t) * 1000)}
        except ErroModelo as e:
            _saude_openai["dados"] = {"ok": False, "erro": e.mensagem}
        _saude_openai["em"] = time.monotonic()
    out["openai"] = _saude_openai["dados"]
    out["painel"] = await painel.saude()
    return out


# ── Supervisão (admin: todos; coordenador: a própria equipe) ─────────────
async def _alvos_supervisao(u: perm.Usuario) -> perm.Escopo:
    esc = await perm.escopo(u, "supervisao")
    if esc.nivel not in ("equipe", "total"):
        await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username, alvo_tipo="supervisao")
        raise HTTPException(403, "Sem permissão para supervisionar conversas.")
    return esc


async def pode_supervisionar(u: perm.Usuario, dono_id: int) -> bool:
    """Nível total, ou dono entre os membros do escopo de equipe e diferente de quem pergunta.
    Sem permissão de supervisão devolve False (não levanta 403)."""
    esc = await perm.escopo(u, "supervisao")
    if esc.nivel == "total":
        return True
    return esc.nivel == "equipe" and dono_id in esc.app_user_ids and dono_id != u.id


@supervisao.get("/conversas")
async def sup_listar(usuario: int | None = None, de: str | None = None, ate: str | None = None,
                     busca: str = Query("", max_length=200), u: perm.Usuario = Depends(usuario_atual)):
    esc = await _alvos_supervisao(u)
    ini, fim = _periodo(de, ate)
    conds, args = ["c.updated_at >= $1", "c.created_at < $2"], [ini, fim]
    if esc.nivel != "total":
        membros = [x for x in esc.app_user_ids if x != u.id]
        args.append(membros)
        conds.append(f"c.user_id = ANY(${len(args)}::int[])")
    if usuario:
        args.append(usuario)
        conds.append(f"c.user_id = ${len(args)}")
    if busca.strip():
        args.append(f"%{busca.strip()}%")
        # só títulos e perguntas: respostas que o supervisor não pode ver não entram na busca
        conds.append(f"(c.title ILIKE ${len(args)} OR EXISTS (SELECT 1 FROM ai_messages m WHERE "
                     f"m.conversation_id = c.id AND m.role = 'user' AND m.content ILIKE ${len(args)}))")
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            f"""SELECT c.id, c.user_id, c.title, c.created_at, c.updated_at, c.deleted_at,
                       (SELECT COUNT(*) FROM ai_messages m WHERE m.conversation_id = c.id) mensagens
                FROM ai_conversations c WHERE {' AND '.join(conds)} ORDER BY c.updated_at DESC LIMIT 300""", *args)
    return {"conversas": [{"id": r["id"], "user_id": r["user_id"], "titulo": r["title"], "mensagens": r["mensagens"],
                           "atualizada_em": r["updated_at"].isoformat(), "excluida": r["deleted_at"] is not None}
                          for r in linhas], "escopo": esc.nivel}


@supervisao.get("/conversas/{conversa_id}")
async def sup_abrir(conversa_id: int, request: Request, u: perm.Usuario = Depends(usuario_atual)):
    esc = await _alvos_supervisao(u)
    async with db.pool().acquire() as conn:
        c = await conn.fetchrow("SELECT id, user_id, title, deleted_at FROM ai_conversations WHERE id = $1", conversa_id)
    if not c or not await pode_supervisionar(u, c["user_id"]):
        await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username, alvo_tipo="conversa",
                              alvo_id=conversa_id)
        raise HTTPException(404, "Conversa não encontrada.")
    await audit.registrar("supervisao_visualizacao", ator_id=u.id, ator_nome=u.username, alvo_tipo="conversa",
                          alvo_id=conversa_id, detalhes={"dono": c["user_id"]},
                          ip=request.client.host if request.client else None)
    return {"id": c["id"], "user_id": c["user_id"], "titulo": c["title"], "excluida": c["deleted_at"] is not None,
            "mensagens": await mensagens_para_tela(u, conversa_id, supervisao=True)}


@router.delete("/conversas/{conversa_id}")
async def apagar_conversa(conversa_id: int, request: Request, u: perm.Usuario = Depends(exige_admin)):
    """Exclusão administrativa definitiva (proteção de dados). Fica na auditoria."""
    async with db.pool().acquire() as conn:
        dono = await conn.fetchval("SELECT user_id FROM ai_conversations WHERE id = $1", conversa_id)
        if dono is None:
            raise HTTPException(404, "Conversa não encontrada.")
        await conn.execute("DELETE FROM ai_conversations WHERE id = $1", conversa_id)
    await audit.registrar("conversa_excluida", ator_id=u.id, ator_nome=u.username, alvo_tipo="conversa",
                          alvo_id=conversa_id, detalhes={"tipo": "definitiva", "dono": dono},
                          ip=request.client.host if request.client else None)
    return {"ok": True}


@supervisao.get("/lacunas")
async def lacunas(status: str = "aberta", u: perm.Usuario = Depends(usuario_atual)):
    if status not in ("aberta", "resolvida", "ignorada"):
        raise HTTPException(400, "Status inválido.")
    esc = await _alvos_supervisao(u)
    args: list = [status]
    filtro = ""
    if esc.nivel != "total":
        args.append(esc.app_user_ids)
        filtro = "AND g.user_id = ANY($2::int[])"
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            f"""SELECT g.id, g.user_id, g.conversation_id, g.question, g.reason, g.detail, g.status, g.created_at,
                       g.resolved_doc_id FROM ai_knowledge_gaps g WHERE g.status = $1 {filtro}
                ORDER BY g.created_at DESC LIMIT 300""", *args)
    return {"lacunas": [{**dict(r), "created_at": r["created_at"].isoformat()} for r in linhas]}


class MudancaLacuna(BaseModel):
    status: str
    doc_id: int | None = None


@supervisao.patch("/lacunas/{lacuna_id}")
async def mudar_lacuna(lacuna_id: int, d: MudancaLacuna, u: perm.Usuario = Depends(usuario_atual)):
    esc = await _alvos_supervisao(u)
    if d.status not in ("aberta", "resolvida", "ignorada"):
        raise HTTPException(400, "Status inválido.")
    async with db.pool().acquire() as conn:
        g = await conn.fetchrow("SELECT user_id FROM ai_knowledge_gaps WHERE id = $1", lacuna_id)
        if not g or (esc.nivel != "total" and g["user_id"] not in esc.app_user_ids):
            raise HTTPException(404, "Lacuna não encontrada.")
        aberta = d.status == "aberta"
        await conn.execute("UPDATE ai_knowledge_gaps SET status = $2, resolved_by = $3, resolved_doc_id = $4 "
                           "WHERE id = $1", lacuna_id, d.status, None if aberta else u.id,
                           None if aberta else d.doc_id)
    await audit.registrar("lacuna_alterada", ator_id=u.id, ator_nome=u.username, alvo_tipo="lacuna",
                          alvo_id=lacuna_id, detalhes=d.model_dump())
    return {"ok": True}


exige_supervisao = exige_nivel("supervisao", "equipe")
