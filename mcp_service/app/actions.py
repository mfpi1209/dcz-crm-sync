"""Ações que pedem confirmação humana no painel (riscos sensível, destrutivo e privilégio).

Registro: solicitante, conexão, cliente, ferramenta, argumentos (hash), prévia antes/depois, hash do
estado original, código de confirmação e validade (`MCP_CONFIRMACAO_TTL_S`, 15 min). O mesmo pedido
pendente não duplica (índice único em usuário + ferramenta + hash dos argumentos).

Confirmação (só pela tela do painel, nunca por ferramenta MCP):
- sensível: o próprio solicitante confirma;
- destrutiva: o solicitante confirma digitando o código;
- privilégio: só um ADMIN do painel confirma, digitando o código; se a mudança é para o próprio
  solicitante, tem de ser OUTRO admin (a IA externa nunca amplia sozinha os próprios privilégios).
Na confirmação: troca atômica `pendente → executando` (execução única), permissões e conexão
conferidas de novo, prévia refeita e comparada com o hash do estado original (mudou → `estado_mudou`,
nada é executado), execução real e resultado real gravado (`executada` ou `falhou`).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import secrets
import uuid
from typing import Any

from . import audit, db, painel, perm, privacy
from .config import get_config
from .oauth.sessoes import Identidade

log = logging.getLogger("mcp.acoes")


class AcaoErro(Exception):
    def __init__(self, msg: str, status: int = 400):
        super().__init__(msg)
        self.msg = msg
        self.status = status


def _hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def _publico(row, *, com_codigo: bool = False) -> dict:
    d = dict(row)
    out = {k: d.get(k) for k in ("tool", "risco", "status", "previa", "resultado", "erro", "plataforma",
                                 "client_id", "user_id", "confirmado_por", "so_admin_confirma", "exige_outro_admin")}
    out["id"] = str(d["id"])
    for k in ("criado_em", "expira_em", "confirmado_em", "finalizado_em"):
        out[k] = d[k].isoformat() if d.get(k) else None
    out["args"] = privacy.aplicar(d.get("args") or {}, privacy.RESTRITA)
    if d.get("risco") in ("destrutiva", "privilegio"):
        out["precisa_codigo"] = True
        if com_codigo and d.get("status") == "pendente":
            out["codigo"] = d["codigo"]  # só na tela do painel; nunca vai para o cliente MCP
    return out


async def _previa(u: perm.Usuario, f, args: dict, esc, pol) -> dict:
    from .tools import locais

    if f.origem == "local":
        return await locais.previa(f.nome, u, args)
    if f.previa:
        r = await painel.ferramenta(u.id, f.nome, args, esc.para_token(), [], rota="previas")
        return r.get("dados") or {}
    return {"antes": None, "estado": None}


async def propor(u: perm.Usuario, ident: Identidade, f, args: dict, esc, pol) -> dict:
    cfg = get_config()
    previa = await _previa(u, f, args, esc, pol)
    estado = previa.pop("estado", None)
    previa["depois"] = previa.get("depois") or {"ferramenta": f.titulo, "parametros": args}
    previa = privacy.aplicar(previa, pol)
    privilegio = f.risco == "privilegio"
    outro_admin = privilegio and int(args.get("user_id") or 0) == u.id
    aid = uuid.uuid4()
    codigo = secrets.token_hex(3).upper()
    expira = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=cfg.confirmacao_ttl_s)
    async with db.pool().acquire() as conn:
        await conn.execute("UPDATE mcp_pending_actions SET status = 'expirada', finalizado_em = NOW() "
                           "WHERE status = 'pendente' AND expira_em < NOW() AND user_id = $1", u.id)
        row = await conn.fetchrow(
            """INSERT INTO mcp_pending_actions (id, user_id, session_id, client_id, plataforma, tool, risco, args,
                   args_hash, estado_hash, previa, status, codigo, so_admin_confirma, exige_outro_admin, expira_em)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'pendente',$12,$13,$14,$15)
               ON CONFLICT (user_id, tool, args_hash) WHERE status = 'pendente' DO NOTHING RETURNING *""",
            aid, u.id, uuid.UUID(ident.session_id), ident.client_id, ident.plataforma, f.nome, f.risco, args,
            _hash(args), _hash(estado) if estado is not None else None, previa, codigo, privilegio, outro_admin, expira)
        if row is None:
            row = await conn.fetchrow("SELECT * FROM mcp_pending_actions WHERE user_id = $1 AND tool = $2 "
                                      "AND args_hash = $3 AND status = 'pendente'", u.id, f.nome, _hash(args))
    painel_url = cfg.painel_public_url
    onde = "Gerenciamento MCP → Ações e confirmações" if privilegio else "Minhas conexões MCP → Ações"
    return {
        "status": "pendente", "acao_id": str(row["id"]), "expira_em": row["expira_em"].isoformat(),
        "previa": row["previa"],
        "confirmar_em": f"{painel_url}/app/{'mcp_gestao' if privilegio else 'mcp_conexoes'}?acao={row['id']}",
        "mensagem": (f"Nada foi executado ainda. A ação precisa ser confirmada no painel ({onde})"
                     + (" por um administrador" if privilegio else " por você")
                     + (", digitando o código mostrado lá" if f.risco in ("destrutiva", "privilegio") else "")
                     + (". Como a mudança é para o próprio solicitante, outro administrador precisa confirmar"
                        if outro_admin else "")
                     + ". Depois, consulte o resultado com a ferramenta acao_status."),
    }


async def obter(aid: str) -> dict | None:
    try:
        u = uuid.UUID(str(aid))
    except ValueError:
        return None
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM mcp_pending_actions WHERE id = $1", u)
    return dict(row) if row else None


async def status_para(aid: str, uid: int) -> dict:
    row = await obter(aid)
    if not row or row["user_id"] != uid:
        raise AcaoErro("Ação não encontrada.", 404)
    if row["status"] == "pendente" and row["expira_em"] < dt.datetime.now(dt.timezone.utc):
        await _finalizar(row["id"], "expirada", None, None)
        row["status"] = "expirada"
    out = _publico(row)
    out.pop("args", None)
    return out


async def listar(*, user_id: int | None = None, status: str | None = None, so_privilegio: bool = False,
                 limite: int = 100, codigo_para: str | None = None) -> list[dict]:
    """codigo_para: "solicitante" (mostra o código das destrutivas) ou "admin" (dos pedidos de privilégio)."""
    async with db.pool().acquire() as conn:
        await conn.execute("UPDATE mcp_pending_actions SET status = 'expirada', finalizado_em = NOW() "
                           "WHERE status = 'pendente' AND expira_em < NOW()")
        # processo que caiu no meio da execução: não fica "executando" para sempre (conferir no painel)
        await conn.execute("UPDATE mcp_pending_actions SET status = 'falhou', finalizado_em = NOW(), "
                           "erro = 'Execução interrompida; confira no painel se a mudança aconteceu antes de pedir de novo.' "
                           "WHERE status = 'executando' AND confirmado_em < NOW() - INTERVAL '10 minutes'")
        rows = await conn.fetch(
            """SELECT * FROM mcp_pending_actions
               WHERE ($1::bigint IS NULL OR user_id = $1) AND ($2::text IS NULL OR status = $2)
                 AND (NOT $3 OR so_admin_confirma) ORDER BY criado_em DESC LIMIT $4""",
            user_id, status, so_privilegio, max(1, min(limite, 500)))
    return [_publico(r, com_codigo=(codigo_para == "solicitante" and not r["so_admin_confirma"])
                     or (codigo_para == "admin" and r["so_admin_confirma"])) for r in rows]


async def _finalizar(aid, status: str, resultado: Any, erro: str | None) -> None:
    async with db.pool().acquire() as conn:
        await conn.execute("UPDATE mcp_pending_actions SET status = $2, resultado = $3, erro = $4, finalizado_em = NOW() "
                           "WHERE id = $1", aid, status, resultado, erro)


async def cancelar(aid: str, ator: perm.Usuario) -> dict:
    row = await obter(aid)
    if not row:
        raise AcaoErro("Ação não encontrada.", 404)
    if row["user_id"] != ator.id and not (row["so_admin_confirma"] and ator.role == "admin"):
        raise AcaoErro("Ação não encontrada.", 404)
    async with db.pool().acquire() as conn:
        r = await conn.execute("UPDATE mcp_pending_actions SET status = 'cancelada', finalizado_em = NOW(), "
                               "confirmado_por = $2 WHERE id = $1 AND status = 'pendente'", row["id"], ator.id)
    if not r.endswith(" 1"):
        raise AcaoErro("A ação não está mais pendente.", 409)
    await audit.registrar("confirmacao", "cancelada", user_id=row["user_id"], ator_id=ator.id, ferramenta=row["tool"],
                          session_id=row["session_id"], client_id=row["client_id"])
    return _publico(await obter(aid))


async def _identidade_da_sessao(row) -> Identidade | None:
    async with db.pool().acquire() as conn:
        s = await conn.fetchrow(
            """SELECT s.*, c.ferramentas FROM mcp_sessions s LEFT JOIN mcp_automation_credentials c ON c.session_id = s.id
               WHERE s.id = $1 AND s.revogada_em IS NULL AND s.expira_em > NOW()""", row["session_id"])
    if not s:
        return None
    return Identidade(session_id=str(s["id"]), user_id=int(s["user_id"]), client_id=s["client_id"],
                      plataforma=s["plataforma"], tipo=s["tipo"], escopos=list(s["escopos"]),
                      ferramentas=list(s["ferramentas"]) if s["ferramentas"] is not None else None,
                      credencial_fp=s["credencial_fp"])


async def confirmar(aid: str, ator: perm.Usuario, codigo: str | None) -> dict:
    """`ator` vem do token da tela do painel (nunca de uma conexão MCP)."""
    from .tools import executor, locais
    from .tools.catalogo import CATALOGO

    row = await obter(aid)
    if not row:
        raise AcaoErro("Ação não encontrada.", 404)
    if row["so_admin_confirma"]:
        if ator.role != "admin" or ator.perfil != "admin":
            raise AcaoErro("Só um administrador confirma mudanças de privilégio.", 403)
        if row["exige_outro_admin"] and ator.id == row["user_id"]:
            raise AcaoErro("Mudança para o próprio solicitante: outro administrador precisa confirmar.", 403)
    elif row["user_id"] != ator.id:
        raise AcaoErro("Ação não encontrada.", 404)
    if row["risco"] in ("destrutiva", "privilegio") and (codigo or "").strip().upper() != row["codigo"]:
        raise AcaoErro("Código de confirmação incorreto.", 400)
    if not await perm.servico_ativo():
        raise AcaoErro("O acesso externo está desligado (emergência): nenhuma ação pedida pelo MCP é executada.", 503)
    async with db.pool().acquire() as conn:
        trocou = await conn.fetchrow(
            """UPDATE mcp_pending_actions SET status = 'executando', confirmado_por = $2, confirmado_em = NOW()
               WHERE id = $1 AND status = 'pendente' AND expira_em > NOW() RETURNING *""", row["id"], ator.id)
    if not trocou:
        atual = await obter(aid)
        if atual["status"] == "pendente":
            await _finalizar(atual["id"], "expirada", None, None)
            raise AcaoErro("A confirmação venceu. Peça a ação de novo.", 410)
        return _publico(atual)  # já processada: devolve o estado (idempotente)
    f = CATALOGO.get(row["tool"])
    meta = {"user_id": row["user_id"], "ator_id": ator.id, "ferramenta": row["tool"], "session_id": row["session_id"],
            "client_id": row["client_id"], "plataforma": row["plataforma"]}
    try:
        ident = await _identidade_da_sessao(row)
        if ident is None or f is None:
            raise executor.Negado("A conexão que pediu a ação foi revogada ou venceu.")
        solicitante = await perm.carregar_usuario(row["user_id"], fresca=True)
        from .oauth.sessoes import senha_conferida

        if not await senha_conferida(ident, solicitante):
            raise executor.Negado("A senha do painel mudou depois do pedido: a conexão foi revogada.")
        c = await perm.carregar(forcar=True)
        esc = await executor.autorizar(solicitante, ident, f, c)
        pol = executor.politica_para(c, ident, f)
        nova = await _previa(solicitante, f, row["args"], esc, pol)
        if row["estado_hash"] is not None and _hash(nova.get("estado")) != row["estado_hash"]:
            await _finalizar(row["id"], "estado_mudou", {"previa_atual": privacy.aplicar(nova, pol)}, None)
            await audit.registrar("confirmacao", "estado_mudou", **meta)
            return _publico(await obter(aid))
        if f.origem == "local":
            resultado = await locais.aplicar(f.nome, solicitante, ator, row["args"])
        else:
            r = await painel.ferramenta(solicitante.id, f.nome, row["args"], esc.para_token(), [], rota="acoes",
                                        acao="escrita")
            resultado = privacy.aplicar(r.get("dados"), pol)
        await _finalizar(row["id"], "executada", resultado, None)
        await audit.registrar("confirmacao", "executada", **meta)
    except (executor.Negado, perm.SemAcesso) as e:
        await _finalizar(row["id"], "negada", None, e.msg)
        await audit.registrar("confirmacao", "negada", motivo=e.msg, **meta)
    except painel.PainelErro as e:
        await _finalizar(row["id"], "falhou", None, privacy.limpar_erro(e.msg))
        await audit.registrar("confirmacao", "falhou", motivo=e.msg, **meta)
    except Exception as e:  # noqa: BLE001
        log.exception("execução da ação %s", aid)
        await _finalizar(row["id"], "falhou", None, "Erro interno ao executar.")
        await audit.registrar("confirmacao", "falhou", motivo=type(e).__name__, **meta)
    return _publico(await obter(aid))
