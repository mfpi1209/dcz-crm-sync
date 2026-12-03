"""Ferramentas de análise de planilhas grandes. A API só repassa pela fila do Redis (`planilhas.fila`); a consulta
roda no worker. O modelo recebe só o resultado mascarado; o XLSX exportado vira anexo da resposta (nunca vai ao
modelo, que recebe só id e nome). Oferecidas pelo `executor` só a quem tem `planilhas` diferente de bloqueado e
numa conversa com planilha em análise."""
from __future__ import annotations

import re

from .. import audit, perm
from ..config import get_config
from ..planilhas import fila, referencias
from ..planilhas.consulta import ErroConsulta
from .base import ErroFerramenta, Ferramenta, Resultado

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_NUMERO = re.compile(r"\d(?:[\d.\-/() ]*\d)?")
_CHAVES_MODELO = ("tabelas_usadas", "colunas", "linhas", "total", "truncado", "ms")


def sql_para_auditoria(sql: str) -> str:
    """SQL sem valores que pareçam dado pessoal: e-mails e números com 6+ dígitos (mesmo com pontos, traços,
    espaços ou parênteses, como CPF e telefone) viram '?'."""
    s = _EMAIL.sub("?", sql or "")
    s = _NUMERO.sub(lambda m: "?" if sum(ch.isdigit() for ch in m.group()) >= 6 else m.group(), s)
    return s[:4000]


async def _tags_das_referencias(u: perm.Usuario, tabelas: list[str]) -> list[str]:
    """Marcas de escopo das referências usadas: a resposta some se o acesso a elas for revogado."""
    tags = []
    for nome in tabelas:
        ref = referencias.CATALOGO.get(nome)
        if ref:
            tags.append((await perm.escopo(u, ref.recurso)).tag())
    return tags


def _erro(e: ErroConsulta) -> ErroFerramenta:
    msg = str(e)
    return ErroFerramenta(msg, "timeout" if msg == fila.MSG_SEM_RESPOSTA else "erro")


async def _consultar(ctx, args: dict, esc: perm.Escopo, f=None) -> Resultado:
    u = ctx.usuario
    exportar = bool(args.get("exportar"))
    dados = {"user_id": u.id, "conversation_id": ctx.conversation_id, "message_id": ctx.message_id,
             "sql": args["sql"], "exportar": exportar}
    try:
        r = await fila.pedir("consultar", dados, get_config().planilhas_espera_s)
    except ErroConsulta as e:
        raise _erro(e) from None
    modelo = {k: r[k] for k in _CHAVES_MODELO if k in r}
    if r.get("arquivo"):
        modelo["arquivo"] = {"id": r["arquivo"]["id"], "nome": r["arquivo"]["nome"]}
    await audit.registrar(
        "planilha_consulta", ator_id=u.id, ator_nome=u.username, alvo_tipo="conversa", alvo_id=ctx.conversation_id,
        detalhes={"anexos": list(r.get("anexos") or []), "tabelas": list(r.get("tabelas_usadas") or []),
                  "linhas": len(r.get("linhas") or []), "total": r.get("total"), "exportou": "arquivo" in modelo,
                  "ms": r.get("ms"), "sql": sql_para_auditoria(args["sql"])})
    escopos = [esc.tag()] + await _tags_das_referencias(u, list(r.get("tabelas_usadas") or []))
    return Resultado(dados=modelo, escopos=escopos, max_chars=fila.LIMITE_CHARS + 4000)


async def _referencias(ctx, args: dict, esc: perm.Escopo, f=None) -> Resultado:
    try:
        r = await fila.pedir("referencias", {"user_id": ctx.usuario.id}, get_config().planilhas_espera_s)
    except ErroConsulta as e:
        raise _erro(e) from None
    return Resultado(dados=r, escopos=[esc.tag()], max_chars=30000)   # colunas descritas de 11 referências


def ferramentas() -> list[Ferramenta]:
    return [
        Ferramenta(
            nome="planilha_consultar",
            descricao=(
                "Roda UMA consulta SQL (DuckDB, só SELECT ou WITH … SELECT) sobre as planilhas em análise desta "
                "conversa e as referências do painel. Tabelas: `p1`, `p2`… (ordem de envio; `p<n>_<aba>` quando há "
                "várias abas), `planilha` (a mais recente) e `ref_*` (veja `planilha_referencias`). Devolve até "
                "200 linhas (com o total) e mascara CPF, telefone e e-mail. Para cruzar CPF, telefone ou e-mail use "
                "as colunas `_hash`. Com `exportar=true` gera um XLSX com o resultado inteiro anexado à resposta."),
            parametros={"type": "object", "properties": {
                "sql": {"type": "string", "maxLength": 6000, "description": "Uma consulta SELECT do DuckDB."},
                "exportar": {"type": "boolean",
                             "description": "true para anexar o resultado inteiro (até 100 mil linhas) em XLSX."},
            }, "required": ["sql"], "additionalProperties": False},
            recurso="planilhas", origem="planilha", rotulo_status="Analisando a planilha",
            executar=_consultar, max_por_execucao=6,
        ),
        Ferramenta(
            nome="planilha_referencias",
            descricao=(
                "Lista as tabelas de referência do painel (`ref_*`) que podem ser cruzadas com a planilha: "
                "descrição, colunas, linhas, atualização e se o usuário tem acesso. Sem acesso = não consultada; "
                "nunca conclua que um dado não existe a partir dela."),
            parametros={"type": "object", "properties": {}, "additionalProperties": False},
            recurso="planilhas", origem="planilha", rotulo_status="Consultando referências",
            executar=_referencias, max_por_execucao=2,
        ),
    ]
