"""Ferramentas do próprio MCP (sem dado de negócio do painel) e as mudanças de privilégio.

As mudanças de privilégio (`mcp_admin_propor_permissao`, `mcp_admin_revogar_sessoes`) só chegam a
`aplicar` depois da confirmação reforçada de um ADMIN no painel (actions.confirmar).
"""
from __future__ import annotations

from typing import Any

from .. import actions, audit, db, painel, perm
from ..oauth import sessoes


async def efetivas(u: perm.Usuario, ident: sessoes.Identidade | None, c: dict) -> dict:
    from . import executor
    from .catalogo import CATALOGO

    recursos = {}
    for r, meta in perm.RECURSOS.items():
        recursos[r] = {"rotulo": meta["rotulo"], "leitura": await perm.nivel(u, r, "leitura"),
                       "escrita": await perm.nivel(u, r, "escrita")}
    ferramentas = []
    # Sem conexão (tela do painel): confere catálogo, personalização, perfil e níveis; as regras por
    # cliente e o escopo OAuth dependem de cada conexão e aparecem só pela ferramenta mcp_minhas_permissoes.
    alvo = ident or sessoes.Identidade(session_id="", user_id=u.id, client_id="-", plataforma="-", tipo="oauth",
                                       escopos=list(perm.ESCOPOS))
    for f in CATALOGO.values():
        motivo = None
        try:
            await executor.autorizar(u, alvo, f, c)
        except executor.Negado as e:
            motivo = e.msg
        except (painel.PainelErro, perm.SemAcesso):
            motivo = "Não foi possível conferir agora."
        ferramentas.append({"nome": f.nome, "titulo": f.titulo, "acao": f.acao, "risco": f.risco,
                            "liberada": motivo is None, "motivo": motivo})
    return {"usuario": {"id": u.id, "nome": u.nome, "perfil": u.perfil, "equipes_que_gerencia": u.equipes},
            "recursos": recursos, "ferramentas": ferramentas,
            "conexao": {"plataforma": ident.plataforma, "tipo": ident.tipo, "escopos": ident.escopos} if ident else None}


async def executar(nome: str, u: perm.Usuario, ident: sessoes.Identidade, args: dict, c: dict) -> Any:
    if nome == "mcp_minhas_permissoes":
        return await efetivas(u, ident, c)
    if nome == "acao_status":
        try:
            return await actions.status_para(args["acao_id"], u.id)
        except actions.AcaoErro as e:
            from .executor import Negado

            raise Negado(e.msg, "acao") from e
    if nome == "mcp_admin_usuarios":
        async with db.pool().acquire() as conn:
            rows = await conn.fetch(
                """SELECT a.user_id, a.enabled, a.perfil, a.automacao,
                          (SELECT COUNT(*) FROM mcp_sessions s WHERE s.user_id = a.user_id AND s.revogada_em IS NULL
                             AND s.expira_em > NOW()) AS conexoes
                   FROM mcp_user_access a ORDER BY a.user_id""")
        return {"usuarios": [dict(r) for r in rows]}
    if nome == "mcp_admin_auditoria":
        async with db.pool().acquire() as conn:
            rows = await conn.fetch(
                """SELECT ts, evento, user_id, plataforma, ferramenta, escopo, status, motivo, duracao_ms FROM mcp_audit
                   WHERE ($1::bigint IS NULL OR user_id = $1) AND ($2::text IS NULL OR ferramenta = $2)
                     AND ($3::text IS NULL OR status = $3) ORDER BY ts DESC LIMIT $4""",
                args.get("user_id"), args.get("ferramenta"), args.get("status"), args.get("limite", 50))
        return {"registros": [dict(r) | {"ts": r["ts"].isoformat()} for r in rows]}
    raise ValueError(f"ferramenta local desconhecida: {nome}")


def _valida_privilegio(args: dict) -> None:
    from .catalogo import CATALOGO
    from .executor import Negado

    tipo = args.get("tipo")
    if tipo == "acesso" and args.get("habilitar") is None:
        raise Negado("Informe habilitar (true/false).", "parametros")
    if tipo == "nivel" and (args.get("recurso") not in perm.RECURSOS or not args.get("acao") or not args.get("nivel")):
        raise Negado("Informe recurso, acao e nivel válidos.", "parametros")
    if tipo == "ferramenta" and (args.get("ferramenta") not in CATALOGO or args.get("permitir") is None):
        raise Negado("Informe ferramenta e permitir válidos.", "parametros")


async def previa(nome: str, u: perm.Usuario, args: dict) -> dict:
    if nome == "mcp_admin_revogar_sessoes":
        async with db.pool().acquire() as conn:
            n = await conn.fetchval("SELECT COUNT(*) FROM mcp_sessions WHERE user_id = $1 AND revogada_em IS NULL "
                                    "AND expira_em > NOW()", args["user_id"])
        estado = {"conexoes_ativas": int(n)}
        return {"antes": estado, "depois": {"conexoes_ativas": 0}, "estado": estado}
    if nome == "mcp_admin_propor_permissao":
        _valida_privilegio(args)
        uid = args["user_id"]
        async with db.pool().acquire() as conn:
            if args["tipo"] == "acesso":
                atual = await conn.fetchval("SELECT enabled FROM mcp_user_access WHERE user_id = $1", uid)
                estado = {"acesso": bool(atual)}
                depois = {"acesso": bool(args["habilitar"])}
            elif args["tipo"] == "nivel":
                atual = await conn.fetchval("SELECT nivel FROM mcp_user_permissions WHERE user_id = $1 AND recurso = $2 "
                                            "AND acao = $3", uid, args["recurso"], args["acao"])
                estado = {"recurso": args["recurso"], "acao": args["acao"], "personalizado": atual}
                depois = {"recurso": args["recurso"], "acao": args["acao"], "personalizado": args["nivel"]}
            else:
                atual = await conn.fetchval("SELECT allowed FROM mcp_user_tool_permissions WHERE user_id = $1 "
                                            "AND tool = $2", uid, args["ferramenta"])
                estado = {"ferramenta": args["ferramenta"], "personalizado": atual}
                depois = {"ferramenta": args["ferramenta"], "personalizado": bool(args["permitir"])}
        return {"antes": estado | {"user_id": uid}, "depois": depois | {"user_id": uid},
                "justificativa": args.get("justificativa"), "estado": estado}
    return {"antes": None, "estado": None}


async def aplicar(nome: str, solicitante: perm.Usuario, ator: perm.Usuario, args: dict) -> dict:
    uid = int(args["user_id"])
    if nome == "mcp_admin_revogar_sessoes":
        n = await sessoes.revogar_do_usuario(uid, por=ator.id, motivo=args.get("motivo") or "revogação pelo MCP")
        await audit.registrar("sessao", "revogadas", user_id=uid, ator_id=ator.id, parametros={"quantas": n})
        return {"conexoes_revogadas": n}
    if nome == "mcp_admin_propor_permissao":
        _valida_privilegio(args)
        async with db.pool().acquire() as conn:
            if args["tipo"] == "acesso":
                await conn.execute(
                    """INSERT INTO mcp_user_access (user_id, enabled, updated_by) VALUES ($1,$2,$3)
                       ON CONFLICT (user_id) DO UPDATE SET enabled = EXCLUDED.enabled, updated_by = EXCLUDED.updated_by,
                           updated_at = NOW()""", uid, bool(args["habilitar"]), ator.id)
            elif args["tipo"] == "nivel":
                await conn.execute(
                    """INSERT INTO mcp_user_permissions (user_id, recurso, acao, nivel, updated_by) VALUES ($1,$2,$3,$4,$5)
                       ON CONFLICT (user_id, recurso, acao) DO UPDATE SET nivel = EXCLUDED.nivel,
                           updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
                    uid, args["recurso"], args["acao"], args["nivel"], ator.id)
            else:
                await conn.execute(
                    """INSERT INTO mcp_user_tool_permissions (user_id, tool, allowed, updated_by) VALUES ($1,$2,$3,$4)
                       ON CONFLICT (user_id, tool) DO UPDATE SET allowed = EXCLUDED.allowed,
                           updated_by = EXCLUDED.updated_by, updated_at = NOW()""",
                    uid, args["ferramenta"], bool(args["permitir"]), ator.id)
        await perm.invalidar()
        if args["tipo"] == "acesso" and not args["habilitar"]:
            await sessoes.revogar_do_usuario(uid, por=ator.id, motivo="acesso ao MCP removido")
        await audit.registrar("permissao", "alterada", user_id=uid, ator_id=ator.id,
                              parametros={k: v for k, v in args.items() if k != "justificativa"},
                              motivo=f"pedido via MCP por {solicitante.id}")
        return {"aplicado": True}
    raise ValueError(f"ação local desconhecida: {nome}")
