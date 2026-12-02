"""Ferramentas MCP oferecidas ao modelo, já filtradas pelo sistema (não pelo modelo).

Uma ferramenta só aparece se: integração ativa e liberada para o perfil (ou para o usuário),
ferramenta ligada, sem revisão pendente, sem bloqueio de comunicação, e com uma política de
escopo que garanta o que o usuário pode ver:
- `livre`: sem dado pessoal; qualquer nível acima de "bloqueado";
- `por_dono`: o serviço força o dono no argumento (quando configurado) e CONFERE o dono em
  cada item da resposta, descartando o que não for do escopo; item sem dono é descartado;
- `sem_garantia`: só para quem tem nível "total".
Escrita nunca executa aqui: vira uma ação pendente que o usuário confirma na tela.
"""
from __future__ import annotations

import re
from typing import Any

from .. import db, perm
from ..mcp import classificar, client, service
from . import base

_RX = re.compile(r"[^a-zA-Z0-9_-]")


def nome_modelo(integ_id: int, nome: str) -> str:
    return f"mcp{integ_id}_{_RX.sub('_', nome)}"[:64]


def tool_key(integ_id: int, nome: str) -> str:
    return f"mcp:{integ_id}:{nome}"


def caminho(obj: Any, path: str | None) -> Any:
    if not path:
        return obj
    for parte in path.split("."):
        if isinstance(obj, dict):
            obj = obj.get(parte)
        elif isinstance(obj, list) and parte.isdigit() and int(parte) < len(obj):
            obj = obj[int(parte)]
        else:
            return None
    return obj


def filtrar_por_dono(dados: Any, items_path: str | None, owner_path: str, esc: perm.Escopo,
                     manter_escalares: bool = False) -> tuple[Any, int]:
    """Mantém só os itens do escopo. Devolve (dados filtrados, quantos saíram).

    `manter_escalares`: a consulta já saiu com o dono forçado pelo serviço (owner_arg), então os
    números e textos soltos ao lado da lista (total, hasMore, nextCursor) são do próprio escopo
    e ficam; listas e objetos irmãos continuam saindo."""
    if esc.nivel == "total":
        return dados, 0
    alvo = caminho(dados, items_path) if items_path else dados
    if isinstance(alvo, list):
        mantidos = [i for i in alvo if isinstance(i, dict) and esc.permite_bwipo(caminho(i, owner_path))]
        removidos = len(alvo) - len(mantidos)
        if items_path and isinstance(dados, dict):
            # só a lista filtrada volta: chaves irmãs e totais podem ter dado de outros donos
            novo: dict = {}
            pai = novo
            partes = items_path.split(".")
            for p in partes[:-1]:
                pai[p] = {}
                pai = pai[p]
            original = caminho(dados, ".".join(partes[:-1])) if len(partes) > 1 else dados
            if manter_escalares and isinstance(original, dict):
                for k, v in original.items():
                    if k != partes[-1] and (v is None or isinstance(v, (str, int, float, bool))):
                        pai[k] = v
            pai[partes[-1]] = mantidos
            return novo, removidos
        return mantidos, removidos
    if isinstance(alvo, dict):
        return (dados, 0) if esc.permite_bwipo(caminho(alvo, owner_path)) else (None, 1)
    return None, 1


def com_links(dados: Any, template: str | None, items_path: str | None) -> Any:
    if not template:
        return dados
    alvo = caminho(dados, items_path) if items_path else dados
    itens = alvo if isinstance(alvo, list) else [alvo] if isinstance(alvo, dict) else []
    for i in itens:
        if isinstance(i, dict) and i.get("id") is not None and str(i["id"]).replace("-", "").isalnum():
            i["_link_crm"] = template.replace("{id}", str(i["id"]))
    return dados


async def carregar(u: perm.Usuario) -> list[base.Ferramenta]:
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            """SELECT t.*, i.name AS integ_nome, i.allowed_profiles AS integ_perfis, i.deal_url_template
               FROM ai_integration_tools t JOIN ai_integrations i ON i.id = t.integration_id
               WHERE i.active AND t.enabled AND NOT t.needs_review AND t.removed_at IS NULL
               ORDER BY i.id, t.name""")
    out = []
    for t in linhas:
        k = tool_key(t["integration_id"], t["name"])
        individual = await perm.ferramenta_liberada_para_usuario(u, k)
        if individual is False:
            continue
        if individual is None and (u.perfil not in t["integ_perfis"] or u.perfil not in t["allowed_profiles"]):
            continue
        if classificar.bloqueio(t["classification_auto"], t["classification"], t["no_comm_side_effects"]):
            continue
        recurso = "crm_escrita" if t["classification"] == "escrita" else "crm_leitura"
        esc_nivel = await perm.nivel(u, recurso)
        if esc_nivel == "bloqueado":
            continue
        politica = t["scope_policy"]
        if politica == "por_dono" and not t["owner_result_path"]:
            politica = "sem_garantia"
        if t["classification"] == "escrita" and politica != "por_dono":
            politica = "sem_garantia"
        if politica == "sem_garantia" and esc_nivel != "total":
            continue
        if t["classification"] == "escrita" and not (t["deal_id_arg"] and t["state_tool"] and t["state_id_arg"]):
            continue  # sem como ler o estado do negócio, não dá para confirmar com segurança
        schema = t["input_schema"] if isinstance(t["input_schema"], dict) else {}
        if schema.get("type") != "object":
            schema = {"type": "object", "properties": {}}
        desc = (t["description"] or t["title"] or t["name"])
        if t["classification"] == "escrita":
            desc = "[PROPÕE alteração: só executa depois que o usuário confirmar no cartão] " + desc
        out.append(base.Ferramenta(
            nome=nome_modelo(t["integration_id"], t["name"]), descricao=f"{t['integ_nome']}: {desc}",
            parametros=schema, recurso=recurso, origem="mcp", classificacao=t["classification"],
            rotulo_status="Consultando CRM" if t["classification"] == "leitura" else "Preparando alteração no CRM",
            max_por_execucao=t["max_calls_per_run"],
            executar=_executar_leitura if t["classification"] == "leitura" else _propor,
            extra={"row": dict(t), "politica": politica, "tool_key": k},
        ))
    return out


async def _integ(integ_id: int):
    async with db.pool().acquire() as conn:
        return await service.obter(conn, integ_id)


def _forcar_dono(args: dict, t: dict, esc: perm.Escopo) -> dict:
    """Dono no argumento: quem decide é o serviço. Valor fora do escopo = negado."""
    arg = t.get("owner_arg")
    if not arg or esc.nivel == "total":
        return args
    prop = ((t.get("input_schema") or {}).get("properties") or {}).get(arg) or {}
    pedido = args.get(arg)
    if pedido not in (None, "", []):
        valores = pedido if isinstance(pedido, list) else [pedido]
        if not all(esc.permite_bwipo(v) for v in valores):
            raise base.ErroFerramenta("Você não tem acesso aos negócios desse responsável.", "negado")
        return args
    if not esc.bwipo_ids:
        raise base.ErroFerramenta("Seu usuário não está ligado a um responsável no CRM.", "negado")
    args = dict(args)
    if prop.get("type") == "array":
        args[arg] = list(esc.bwipo_ids)
    elif len(esc.bwipo_ids) == 1:
        args[arg] = esc.bwipo_ids[0]
    else:
        raise base.ErroFerramenta("Informe de qual consultor da sua equipe são os negócios.", "erro")
    return args


async def _executar_leitura(ctx, args: dict, esc: perm.Escopo, f: base.Ferramenta) -> base.Resultado:
    t = f.extra["row"]
    integ = await _integ(t["integration_id"])
    if f.extra["politica"] == "por_dono":
        args = _forcar_dono(args, t, esc)
    try:
        r = await service.chamar(integ, t["name"], args)
    except client.ErroMCP as e:
        raise base.ErroFerramenta(f"CRM indisponível: {e.mensagem}", "erro") from e
    if r.get("isError"):
        detalhe = str(client.dados_do_resultado(r))[:300] if esc.nivel == "total" else "sem detalhes"
        raise base.ErroFerramenta("O CRM recusou a consulta: " + detalhe, "erro")
    dados = client.dados_do_resultado(r)
    removidos = 0
    if f.extra["politica"] == "por_dono":
        # owner_arg configurado = _forcar_dono garantiu que a consulta só pediu donos do escopo
        dados, removidos = filtrar_por_dono(dados, t.get("items_path"), t["owner_result_path"], esc,
                                            manter_escalares=bool(t.get("owner_arg")))
    dados = com_links(dados, t.get("deal_url_template"), t.get("items_path"))
    vazio = dados in (None, [], {}, "")
    resposta = {"dados": dados}
    if removidos:
        resposta["observacao"] = f"{removidos} item(ns) fora do seu acesso foram omitidos."
    return base.Resultado(
        dados=resposta, fontes=[{"tipo": "crm", "titulo": f"{t['integ_nome']} · {t['name']}"}],
        escopos=[f"crm_leitura:{esc.nivel}", f"integracao:{t['integration_id']}"], sem_resultado=vazio)


async def ler_estado(t: dict, esc: perm.Escopo, deal_id: str) -> dict:
    """Estado atual do negócio pela ferramenta de leitura configurada, conferindo o escopo."""
    async with db.pool().acquire() as conn:
        leitura = await conn.fetchrow(
            "SELECT classification, classification_auto FROM ai_integration_tools WHERE integration_id = $1 "
            "AND name = $2 AND removed_at IS NULL", t["integration_id"], t["state_tool"])
    if not leitura or leitura["classification"] != "leitura" or leitura["classification_auto"] == "comunicacao_externa":
        raise base.ErroFerramenta("A leitura do negócio não está configurada com uma ferramenta de leitura.", "bloqueado")
    integ = await _integ(t["integration_id"])
    try:
        r = await service.chamar(integ, t["state_tool"], {t["state_id_arg"]: deal_id})
    except client.ErroMCP as e:
        raise base.ErroFerramenta(f"Não foi possível ler o negócio no CRM: {e.mensagem}", "erro") from e
    if r.get("isError"):
        raise base.ErroFerramenta("O CRM não encontrou o negócio.", "erro")
    estado = client.dados_do_resultado(r)
    if not isinstance(estado, dict):
        raise base.ErroFerramenta("O CRM devolveu o negócio num formato inesperado.", "erro")
    dono_path = t.get("owner_result_path")
    if esc.nivel != "total":
        if not dono_path or not esc.permite_bwipo(caminho(estado, dono_path)):
            raise base.ErroFerramenta("Esse negócio não está no seu escopo.", "negado")
    return estado


async def _propor(ctx, args: dict, esc: perm.Escopo, f: base.Ferramenta) -> base.Resultado:
    from .. import actions

    t = f.extra["row"]
    declarados = set(((t.get("input_schema") or {}).get("properties") or {}).keys())
    extras = set(args) - declarados
    if extras:
        raise base.ErroFerramenta(f"Parâmetros não aceitos nesta alteração: {', '.join(sorted(extras))}.", "bloqueado")
    if classificar.args_parecem_comunicacao(args):
        raise base.ErroFerramenta("Alterações que enviam mensagem ao cliente são proibidas.", "bloqueado")
    if t.get("owner_arg") and t["owner_arg"] in args and esc.nivel != "total":
        valores = args[t["owner_arg"]] if isinstance(args[t["owner_arg"]], list) else [args[t["owner_arg"]]]
        if not all(esc.permite_bwipo(v) for v in valores):
            raise base.ErroFerramenta("Você não pode passar o negócio para fora do seu escopo.", "negado")
    deal_id = args.get(t["deal_id_arg"])
    if deal_id in (None, ""):
        raise base.ErroFerramenta(f"Informe o negócio ({t['deal_id_arg']}).", "erro")
    estado = await ler_estado(t, esc, str(deal_id))
    acao = await actions.propor(ctx, t, args, str(deal_id), estado)
    return base.Resultado(
        dados={"status": "aguardando_confirmacao", "acao_id": acao["id"],
               "mensagem": "A alteração foi PROPOSTA e aparece num cartão para o usuário confirmar. "
                           "Ela ainda NÃO foi feita. Não diga que foi concluída."},
        fontes=[{"tipo": "crm", "titulo": f"{t['integ_nome']} · negócio {deal_id}", "link": acao.get("deal_url")}],
        escopos=[f"crm_escrita:{esc.nivel}"], acao=acao)
