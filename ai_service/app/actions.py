"""Ações no CRM com confirmação explícita.

A proposta fica presa a: usuário, conversa, ferramenta, parâmetros exatos (hash) e estado do
negócio (hash). Na confirmação:
1. só o dono da proposta confirma; vencida = expirada;
2. as permissões são conferidas DE NOVO (identidade fresca, nível, ferramenta ainda liberada);
3. o negócio é lido de novo: se mudou, a proposta vira "reconfirmar" com os valores novos;
4. a troca pendente → executando é atômica (UPDATE ... WHERE status='pendente'): duas
   confirmações ao mesmo tempo executam uma vez só;
5. o resultado mostrado é o que o CRM devolveu; nunca se simula sucesso.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import uuid

from . import audit, db, perm, settings_store
from .mcp import classificar, client, service
from .tools import base, mcp_tools


def _hash(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def _antes_depois(args: dict, estado: dict, deal_arg: str) -> tuple[dict, dict]:
    antes, depois = {}, {}
    for k, v in args.items():
        if k == deal_arg:
            continue
        depois[k] = v
        antes[k] = estado.get(k) if isinstance(estado, dict) else None
    return antes, depois


def _publica(r) -> dict:
    return {
        "id": str(r["id"]), "status": r["status"], "ferramenta": r["tool_name"], "negocio": r["deal_id"],
        "deal_url": r["deal_url"], "antes": r["before_values"], "depois": r["after_values"],
        "resumo": r["summary"], "consequencias": r["consequences"],
        "expira_em": r["expires_at"].isoformat(), "resultado": r["result"], "erro": r["error"],
    }


async def propor(ctx, t: dict, args: dict, deal_id: str, estado: dict) -> dict:
    s = await settings_store.todas()
    antes, depois = _antes_depois(args, estado, t["deal_id_arg"])
    url = t["deal_url_template"].replace("{id}", deal_id) if t.get("deal_url_template") else None
    consequencias = (
        f"O negócio {deal_id} será alterado no CRM pela ferramenta '{t['name']}' com a sua identidade de "
        "integração. Automações do CRM ligadas a esses campos podem rodar. Nenhuma mensagem é enviada ao cliente "
        "pelo assistente."
    )
    resumo = f"{t['name']} no negócio {deal_id}: " + ", ".join(f"{k} → {v}" for k, v in depois.items())[:500]
    args_hash = _hash({"tool": t["name"], "integ": t["integration_id"], "args": args})
    async with db.pool().acquire() as conn:
        existente = await conn.fetchrow(
            """SELECT * FROM ai_pending_actions WHERE user_id = $1 AND tool_name = $2 AND args_hash = $3
               AND status IN ('pendente', 'executando')""", ctx.usuario.id, t["name"], args_hash)
        if existente and existente["expires_at"] > dt.datetime.now(dt.timezone.utc):
            return _publica(existente)
        if existente:
            await conn.execute("UPDATE ai_pending_actions SET status = 'expirada' WHERE id = $1", existente["id"])
        r = await conn.fetchrow(
            """INSERT INTO ai_pending_actions (id, user_id, conversation_id, message_id, integration_id, tool_name,
                   args, args_hash, deal_id, deal_url, state_hash, before_values, after_values, summary,
                   consequences, expires_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15, NOW() + make_interval(mins => $16))
               RETURNING *""",
            uuid.uuid4(), ctx.usuario.id, ctx.conversation_id, ctx.message_id, t["integration_id"], t["name"],
            args, args_hash, deal_id, url, _hash(estado), antes, depois, resumo, consequencias,
            int(s["action_ttl_minutes"]))
    await audit.registrar("acao_proposta", ator_id=ctx.usuario.id, ator_nome=ctx.usuario.username,
                          alvo_tipo="negocio", alvo_id=deal_id,
                          detalhes={"acao": str(r["id"]), "ferramenta": t["name"], "depois": depois})
    return _publica(r)


async def _ferramenta_atual(integ_id: int, nome: str):
    async with db.pool().acquire() as conn:
        return await conn.fetchrow(
            """SELECT t.*, i.active AS integ_ativa, i.allowed_profiles AS integ_perfis, i.deal_url_template,
                      i.name AS integ_nome
               FROM ai_integration_tools t JOIN ai_integrations i ON i.id = t.integration_id
               WHERE t.integration_id = $1 AND t.name = $2""", integ_id, nome)


class AcaoErro(Exception):
    def __init__(self, mensagem: str, status_http: int = 400, acao: dict | None = None):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status_http = status_http
        self.acao = acao


async def confirmar(user_id: int, acao_id: str) -> dict:
    try:
        aid = uuid.UUID(acao_id)
    except ValueError as e:
        raise AcaoErro("Ação inválida.", 404) from e
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow("SELECT * FROM ai_pending_actions WHERE id = $1", aid)
    if not r or r["user_id"] != user_id:
        raise AcaoErro("Ação não encontrada.", 404)
    if r["status"] in ("executada", "falhou", "executando"):
        return _publica(r)  # idempotente: não executa de novo
    if r["status"] in ("cancelada", "expirada"):
        raise AcaoErro(f"Esta proposta está {r['status']}. Peça ao assistente para propor de novo.", 409, _publica(r))
    if r["expires_at"] <= dt.datetime.now(dt.timezone.utc):
        async with db.pool().acquire() as conn:
            await conn.execute("UPDATE ai_pending_actions SET status = 'expirada' WHERE id = $1 AND status IN "
                               "('pendente','reconfirmar')", aid)
        raise AcaoErro("A confirmação expirou. Peça ao assistente para propor de novo.", 409)
    # 2. permissões de novo, com identidade fresca
    u = await perm.carregar_usuario(user_id, fresca=True)
    t = await _ferramenta_atual(r["integration_id"], r["tool_name"])
    motivo = None
    if not u.pode_assistente:
        motivo = "Você não tem mais acesso ao assistente."
    elif not t or not t["integ_ativa"] or not t["enabled"] or t["needs_review"] or t["removed_at"]:
        motivo = "A ferramenta não está mais disponível."
    elif classificar.bloqueio(t["classification_auto"], t["classification"], t["no_comm_side_effects"]):
        motivo = "A ferramenta foi bloqueada."
    elif t["classification"] != "escrita":
        motivo = "A ferramenta não é mais de escrita."
    else:
        individual = await perm.ferramenta_liberada_para_usuario(u, mcp_tools.tool_key(t["integration_id"], t["name"]))
        if individual is False or (individual is None and (u.perfil not in t["integ_perfis"]
                                                           or u.perfil not in t["allowed_profiles"])):
            motivo = "Sua permissão para esta ferramenta foi retirada."
    esc = await perm.escopo(u, "crm_escrita")
    if motivo is None and (esc.bloqueado or (t["scope_policy"] != "por_dono" and esc.nivel != "total")):
        motivo = "Sua permissão para alterar o CRM foi retirada."
    if motivo:
        await audit.registrar("acesso_negado", ator_id=user_id, ator_nome=u.username, alvo_tipo="acao",
                              alvo_id=acao_id, detalhes={"motivo": motivo})
        async with db.pool().acquire() as conn:
            await conn.execute("UPDATE ai_pending_actions SET status = 'cancelada', error = $2, decided_at = NOW() "
                               "WHERE id = $1", aid, motivo)
        raise AcaoErro(motivo, 403)
    # 3. o negócio mudou?
    try:
        estado = await mcp_tools.ler_estado(dict(t), esc, r["deal_id"])
    except base.ErroFerramenta as e:
        raise AcaoErro(e.mensagem, 403 if e.status == "negado" else 502) from e
    if _hash(estado) != r["state_hash"]:
        antes, depois = _antes_depois(r["args"], estado, t["deal_id_arg"])
        async with db.pool().acquire() as conn:
            novo = await conn.fetchrow(
                """UPDATE ai_pending_actions SET status = 'pendente', state_hash = $2, before_values = $3,
                       expires_at = NOW() + make_interval(mins => $4)
                   WHERE id = $1 AND status IN ('pendente','reconfirmar') RETURNING *""",
                aid, _hash(estado), antes, int((await settings_store.todas())["action_ttl_minutes"]))
        if not novo:  # outra confirmação já executou (o estado mudou por causa dela): devolve como está
            async with db.pool().acquire() as conn:
                return _publica(await conn.fetchrow("SELECT * FROM ai_pending_actions WHERE id = $1", aid))
        raise AcaoErro("O negócio mudou desde a proposta. Confira os valores atualizados e confirme de novo.",
                       409, _publica(novo))
    # 4. pendente -> executando (uma vez só)
    async with db.pool().acquire() as conn:
        pegou = await conn.fetchrow(
            """UPDATE ai_pending_actions SET status = 'executando', decided_at = NOW()
               WHERE id = $1 AND status IN ('pendente','reconfirmar') AND expires_at > NOW() RETURNING *""", aid)
    if not pegou:
        async with db.pool().acquire() as conn:
            return _publica(await conn.fetchrow("SELECT * FROM ai_pending_actions WHERE id = $1", aid))
    await audit.registrar("acao_confirmada", ator_id=user_id, ator_nome=u.username, alvo_tipo="negocio",
                          alvo_id=r["deal_id"], detalhes={"acao": acao_id, "ferramenta": r["tool_name"]})
    # 5. executa de verdade
    async with db.pool().acquire() as conn:
        integ = await service.obter(conn, r["integration_id"])
    try:
        res = await service.chamar(integ, r["tool_name"], r["args"])
        ok = not res.get("isError")
        dados = client.dados_do_resultado(res)
        erro = None if ok else ("O CRM recusou a alteração: " + str(dados)[:300])
    except client.ErroMCP as e:
        ok, dados, erro = False, None, f"Falha ao executar no CRM: {e.mensagem}. Nada foi confirmado como feito."
    async with db.pool().acquire() as conn:
        fim = await conn.fetchrow(
            """UPDATE ai_pending_actions SET status = $2, executed_at = NOW(), result = $3, error = $4
               WHERE id = $1 RETURNING *""",
            aid, "executada" if ok else "falhou", {"dados": dados} if ok else None, erro)
    await audit.registrar("acao_executada" if ok else "acao_falhou", ator_id=user_id, ator_nome=u.username,
                          alvo_tipo="negocio", alvo_id=r["deal_id"], detalhes={"acao": acao_id, "erro": erro})
    return _publica(fim)


async def cancelar(user_id: int, acao_id: str) -> dict:
    try:
        aid = uuid.UUID(acao_id)
    except ValueError as e:
        raise AcaoErro("Ação inválida.", 404) from e
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            """UPDATE ai_pending_actions SET status = 'cancelada', decided_at = NOW()
               WHERE id = $1 AND user_id = $2 AND status IN ('pendente','reconfirmar') RETURNING *""", aid, user_id)
        if not r:
            r = await conn.fetchrow("SELECT * FROM ai_pending_actions WHERE id = $1 AND user_id = $2", aid, user_id)
    if not r:
        raise AcaoErro("Ação não encontrada.", 404)
    await audit.registrar("acao_cancelada", ator_id=user_id, alvo_tipo="acao", alvo_id=acao_id)
    return _publica(r)
