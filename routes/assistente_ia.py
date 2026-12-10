"""Assistente IA: ponte entre o painel e o serviço do assistente (`ai_service/`, processo separado).

O Flask só faz duas coisas aqui (decisão de 30/11/2026, ver AGENTS.md):

1. **Sessão do assistente** (`GET /api/assistente/sessao`): para quem está logado e tem a
   página `assistente_ia` (ou é admin), emite um token curto (5 min) assinado com
   `ASSISTENTE_IA_TOKEN_SECRET`. O navegador fala direto com o serviço (`/ai/...`), então a
   geração da resposta nunca ocupa uma das 4 threads do Gunicorn.

2. **Gateway interno** (`/api/assistente/interno/*`): o serviço pede dados em nome de um
   usuário com um token de 60 s (`ASSISTENTE_IA_GATEWAY_SECRET`). O gateway roda as MESMAS
   rotas dos dashboards com a sessão desse usuário (mesmas regras, números e permissões do
   painel) e, antes de devolver, aplica o escopo do assistente (próprio / equipe / total) e
   tira CPF, telefone e e-mail. Só leitura: nenhuma rota de escrita do painel é chamada.

Feature flag: `ASSISTENTE_IA_ENABLED=1`. Desligada, o menu esconde a tela, a sessão não é
emitida e o gateway responde 404 — nenhuma outra parte do painel muda.
"""
from __future__ import annotations

import logging
import os
import re
import unicodedata
from typing import Any

from flask import Blueprint, Response, abort, current_app, jsonify, request, session

import assistente_ia_tokens as tokens
from db import get_conn
from permissoes import exige_pagina

logger = logging.getLogger(__name__)
assistente_ia_bp = Blueprint("assistente_ia", __name__)

PAGINA = "assistente_ia"
_PII = re.compile(r"(cpf|telefone|phone|celular|whats|e-?mail|email|rg_doc|documento)", re.I)
_LIMITE_ITENS = 50


def ligado() -> bool:
    return (os.environ.get("ASSISTENTE_IA_ENABLED") or "").strip() == "1"


def _segredo(nome: str) -> str:
    return (os.environ.get(nome) or "").strip()


# ── 1. sessão do navegador ───────────────────────────────────────────────
@assistente_ia_bp.route("/api/assistente/sessao")
@exige_pagina(PAGINA)
def api_assistente_sessao():
    if not ligado():
        return jsonify({"ativo": False, "error": "O Assistente IA está desligado."}), 404
    uid = session.get("user_id")
    if not uid:
        # login de emergência não tem usuário no banco: o assistente precisa de um usuário real
        return jsonify({"ativo": False, "error": "Entre com um usuário do painel para usar o assistente."}), 403
    segredo = _segredo("ASSISTENTE_IA_TOKEN_SECRET")
    if len(segredo) < 32:
        logger.error("ASSISTENTE_IA_TOKEN_SECRET ausente ou curta")
        return jsonify({"ativo": False, "error": "Assistente sem configuração no servidor."}), 503
    claims = {"sub": str(uid)}
    original = session.get("admin_original") or {}
    if original.get("user_id") is not None:
        claims["adm"] = original.get("user_id")  # "Entrar como": a auditoria do assistente registra
    vida = 300
    tok = tokens.assinar(claims, segredo, aud=tokens.AUD_SERVICO, iss="painel", vida_s=vida)
    return jsonify({
        "ativo": True,
        "token": tok,
        "expira_em_s": vida,
        "url": (os.environ.get("ASSISTENTE_IA_PUBLIC_URL") or "/ai").rstrip("/"),
    })


# ── 2. gateway interno ───────────────────────────────────────────────────
def _servico() -> dict:
    """Confere o token do serviço do assistente. Sem token válido: 401/403, nunca dados."""
    if not ligado():
        abort(404)
    h = request.headers.get("Authorization") or ""
    tok = h[7:].strip() if h.lower().startswith("bearer ") else ""
    try:
        claims = tokens.verificar(tok, _segredo("ASSISTENTE_IA_GATEWAY_SECRET"), aud=tokens.AUD_GATEWAY, iss="dcz-ai")
        claims["_uid"] = int(claims["sub"])
    except (tokens.TokenInvalido, KeyError, ValueError, TypeError):
        abort(403)
    return claims


def _usuario(uid: int) -> dict | None:
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, username, role, COALESCE(categoria, ''), kommo_user_id FROM app_users WHERE id = %s",
                (uid,),
            )
            r = cur.fetchone()
            trocar = False
            if r:
                try:  # troca de senha obrigatória (troca_senha.py): sem a coluna, segue como antes
                    cur.execute("SELECT COALESCE(precisa_trocar_senha, FALSE) FROM app_users WHERE id = %s", (uid,))
                    trocar = bool((cur.fetchone() or [False])[0])
                except Exception:  # noqa: BLE001
                    conn.rollback()
    finally:
        conn.close()
    if not r:
        return None
    return {"id": r[0], "username": r[1] or "", "role": r[2] or "", "categoria": r[3] or "", "kommo_user_id": r[4],
            "precisa_trocar_senha": trocar}


def _rodar_como(u: dict, caminho: str, query: dict | None = None):
    """Roda uma rota GET existente do painel com a sessão do usuário. Devolve (status, json)."""
    app = current_app._get_current_object()
    with app.app_context():
        with app.test_request_context(caminho, method="GET", query_string={k: v for k, v in (query or {}).items()
                                                                           if v not in (None, "")},
                                      headers={"Accept": "application/json"}):
            session["authenticated"] = True
            session["user_id"] = u["id"]
            session["username"] = u["username"]
            session["role"] = u["role"]
            resp = app.full_dispatch_request()
            return resp.status_code, resp.get_json(silent=True)


def _menu(u: dict):
    """Menu do painel para o usuário (mesma regra do /api/me), sem depender da sessão do pedido."""
    app = current_app._get_current_object()
    import navegacao

    with app.app_context():
        with app.test_request_context("/"):
            session["authenticated"] = True
            session["user_id"] = u["id"]
            session["username"] = u["username"]
            session["role"] = u["role"]
            return navegacao.menu_do_usuario()


def _bwipo_ids(cur, kommo_uids: list[int]) -> list[str]:
    if not kommo_uids:
        return []
    try:
        cur.execute("SELECT bwipo_user_id FROM bwipo_kommo_user_depara WHERE kommo_user_id = ANY(%s)",
                    ([int(k) for k in kommo_uids],))
        return sorted({str(r[0]) for r in cur.fetchall() if r[0]})
    except Exception:  # noqa: BLE001
        cur.connection.rollback()
        logger.exception("depara bwipo")
        return []


_SQL_CAMPANHA_GRUPOS = """
    SELECT c.id FROM premiacao_campanha c
    WHERE EXISTS (SELECT 1 FROM premiacao_grupo g WHERE g.campanha_id = c.id)
    ORDER BY c.dt_inicio DESC, c.id DESC LIMIT 1
"""


def _equipes_do_membro(cur, kommo_uid) -> list[str]:
    if not kommo_uid:
        return []
    try:
        cur.execute(
            f"""SELECT DISTINCT g.nome FROM premiacao_grupo g JOIN premiacao_grupo_membro m ON m.grupo_id = g.id
                WHERE m.kommo_user_id = %s AND g.campanha_id = ({_SQL_CAMPANHA_GRUPOS}) ORDER BY g.nome""",
            (int(kommo_uid),),
        )
        return [r[0] for r in cur.fetchall()]
    except Exception:  # noqa: BLE001
        cur.connection.rollback()
        return []


@assistente_ia_bp.route("/api/assistente/interno/identidade")
def api_interno_identidade():
    claims = _servico()
    u = _usuario(claims["_uid"])
    if not u:
        return jsonify({"error": "Usuário não existe"}), 404
    menu = _menu(u)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            bwipo = _bwipo_ids(cur, [u["kommo_user_id"]] if u["kommo_user_id"] else [])
            equipes = _equipes_do_membro(cur, u["kommo_user_id"])
    finally:
        conn.close()
    from helpers import display_name_from_login

    return jsonify({
        "user_id": u["id"],
        "username": u["username"],
        "nome": display_name_from_login(u["username"]) if u["username"] else "",
        "role": u["role"],
        "categoria": u["categoria"],
        "kommo_user_id": u["kommo_user_id"],
        "bwipo_user_ids": bwipo,
        "equipes_membro": equipes,
        "paginas": menu.paginas_permitidas(),
        # quem precisa trocar a senha não usa o painel; também não usa o assistente
        "pode_assistente": ligado() and menu.pode(PAGINA) and not u.get("precisa_trocar_senha"),
    })


@assistente_ia_bp.route("/api/assistente/interno/equipes", methods=["POST"])
def api_interno_equipes():
    _servico()
    nomes = [str(n)[:120] for n in ((request.get_json(silent=True) or {}).get("equipes") or [])][:50]
    return jsonify(membros_das_equipes(nomes))


def membros_das_equipes(nomes: list[str]) -> dict:
    """Membros (Kommo, app_users e Bwipo) das equipes da Premiação. Também usado pelo MCP externo."""
    if not nomes:
        return {"kommo_uids": [], "app_user_ids": [], "bwipo_ids": [], "membros": []}
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT DISTINCT m.kommo_user_id FROM premiacao_grupo g
                    JOIN premiacao_grupo_membro m ON m.grupo_id = g.id
                    WHERE g.nome = ANY(%s) AND g.campanha_id = ({_SQL_CAMPANHA_GRUPOS})""",
                (nomes,),
            )
            kommo = sorted({int(r[0]) for r in cur.fetchall() if r[0]})
            membros = []
            if kommo:
                cur.execute("SELECT id, username, kommo_user_id FROM app_users WHERE kommo_user_id = ANY(%s)", (kommo,))
                membros = [{"user_id": r[0], "username": r[1], "kommo_user_id": r[2]} for r in cur.fetchall()]
            bwipo = _bwipo_ids(cur, kommo)
    finally:
        conn.close()
    return {"kommo_uids": kommo, "app_user_ids": sorted(m["user_id"] for m in membros),
            "bwipo_ids": bwipo, "membros": membros}


@assistente_ia_bp.route("/api/assistente/interno/listas/<o_que>")
def api_interno_listas(o_que: str):
    claims = _servico()
    u = _usuario(claims["_uid"])
    if not u or u["role"] != "admin":
        return jsonify({"error": "Só admin"}), 403
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if o_que == "usuarios":
                cur.execute("SELECT id, username, role, COALESCE(categoria, ''), kommo_user_id FROM app_users ORDER BY username")
                itens = [{"id": r[0], "username": r[1], "role": r[2], "categoria": r[3], "kommo_user_id": r[4]}
                         for r in cur.fetchall()]
            elif o_que == "equipes":
                cur.execute(
                    f"""SELECT g.nome, COUNT(m.id) FROM premiacao_grupo g
                        LEFT JOIN premiacao_grupo_membro m ON m.grupo_id = g.id
                        WHERE g.campanha_id = ({_SQL_CAMPANHA_GRUPOS}) GROUP BY g.nome ORDER BY g.nome""")
                itens = [{"nome": r[0], "membros": r[1]} for r in cur.fetchall()]
            else:
                return jsonify({"error": "Lista desconhecida"}), 404
    finally:
        conn.close()
    return jsonify({"itens": itens})


# ── ferramentas de dados (só leitura) ────────────────────────────────────
class Negado(Exception):
    def __init__(self, msg: str, status: int = 403):
        super().__init__(msg)
        self.msg = msg
        self.status = status


def sem_pii(obj: Any) -> Any:
    """Tira campos de dado pessoal de contato (CPF, telefone, e-mail) antes de ir ao modelo."""
    if isinstance(obj, dict):
        return {k: sem_pii(v) for k, v in obj.items() if not _PII.search(str(k))}
    if isinstance(obj, list):
        return [sem_pii(v) for v in obj]
    return obj


def _fold(s: str) -> str:
    return unicodedata.normalize("NFD", s or "").encode("ascii", "ignore").decode("ascii").lower()


def _chamar(u: dict, caminho: str, query: dict | None = None, nome_tela: str = "") -> dict:
    status, dados = _rodar_como(u, caminho, query)
    if status == 403:
        raise Negado(f"No painel, seu usuário não tem acesso a {nome_tela or 'esta informação'}.")
    if status >= 400 or not isinstance(dados, dict):
        msg = (dados or {}).get("error") if isinstance(dados, dict) else None
        raise Negado(msg or f"O painel não conseguiu responder ({status}).", 502 if status >= 500 else 400)
    return dados


def _pagina(lista: list, pagina) -> tuple[list, dict]:
    p = max(1, min(int(pagina or 1), 200))
    ini = (p - 1) * _LIMITE_ITENS
    return lista[ini:ini + _LIMITE_ITENS], {"pagina": p, "por_pagina": _LIMITE_ITENS, "total": len(lista),
                                            "tem_mais": ini + _LIMITE_ITENS < len(lista)}


def _no_escopo(esc: dict, kommo_uid) -> bool:
    if esc.get("nivel") == "total":
        return True
    try:
        return int(kommo_uid) in {int(x) for x in esc.get("kommo_uids") or []}
    except (TypeError, ValueError):
        return False


def _exige_total(esc: dict, o_que: str) -> None:
    if esc.get("nivel") != "total":
        raise Negado(f"{o_que} é um dado agregado da empresa: só para quem tem acesso total.")


def _vendas(u, a, esc):
    dados = _chamar(u, "/api/bwipo/painel", {"dt_ini": a.get("dt_ini"), "dt_fim": a.get("dt_fim"),
                                             "polo": a.get("polo"), "nivel": a.get("nivel")},
                    "Dashboard Comercial Bwipo")
    ranking = dados.get("ranking") or []
    return dados, ranking, [r for r in ranking if _no_escopo(esc, r.get("user_id"))]


def t_vendas_resumo(u, a, esc):
    dados, ranking, meus = _vendas(u, a, esc)
    campos = ("agente", "matriculas", "evasao", "pos", "aberto", "perdido", "conv", "meta", "intermediaria",
              "supermeta")
    linhas = [{k: r.get(k) for k in campos} | {"posicao": ranking.index(r) + 1} for r in meus]
    if esc.get("nivel") == "total":
        return {"periodo": [a.get("dt_ini"), a.get("dt_fim")], "kpis": dados.get("kpis"),
                "ranking": linhas[:60], "polos": (dados.get("polos") or [])[:30],
                "por_dia": dados.get("evolucao")}
    soma = {k: sum((r.get(k) or 0) for r in meus) for k in ("matriculas", "evasao", "pos", "aberto", "perdido")}
    return {"periodo": [a.get("dt_ini"), a.get("dt_fim")], "escopo": esc.get("nivel"),
            "consultores": linhas, "soma_do_escopo": soma,
            "observacao": "Mostra só os consultores do seu escopo; totais da empresa exigem acesso total."}


def t_vendas_matriculas(u, a, esc):
    dados, _ranking, meus = _vendas(u, a, esc)
    nomes = {r.get("agente") for r in meus}
    linhas = dados.get("linhas") or []
    if esc.get("nivel") != "total":
        linhas = [ln for ln in linhas if ln.get("agente") in nomes]
    if a.get("consultor"):
        alvo = _fold(a["consultor"])
        linhas = [ln for ln in linhas if alvo in _fold(ln.get("agente") or "")]
    if a.get("situacao"):
        alvo = _fold(a["situacao"])
        linhas = [ln for ln in linhas if alvo in _fold(ln.get("situacao") or "")]
    if a.get("tipo"):
        alvo = _fold(a["tipo"])
        linhas = [ln for ln in linhas if alvo in _fold(ln.get("tipo") or "")]
    campos = ("rgm", "nome", "situacao", "data", "polo", "nivel", "tipo", "curso", "agente", "conta")
    pagina, info = _pagina([{k: ln.get(k) for k in campos} for ln in linhas], a.get("pagina"))
    return {"matriculas": pagina, "paginacao": info}


def t_consultar_rgm(u, a, esc):
    dados = _chamar(u, "/api/bwipo/painel/rgm", {"rgm": a.get("rgm")}, "Consultar RGM")
    if not _no_escopo(esc, dados.get("user_id")):
        raise Negado("Esse RGM é de uma venda fora do seu escopo.")
    out = {k: dados.get(k) for k in ("rgm", "agente", "fonte", "resolucao", "contar_venda")}
    if esc.get("nivel") == "total":
        out["candidatos"] = (dados.get("candidatos") or [])[:20]
    return out


def t_performance(u, a, esc):
    proprio = u.get("kommo_user_id")
    alvo = a.get("kommo_uid") or proprio
    if not alvo:
        raise Negado("Seu usuário não está ligado a um consultor no painel.", 400)
    if not _no_escopo(esc, alvo):
        raise Negado("Essa performance é de um consultor fora do seu escopo.")
    if proprio is None or int(alvo) != int(proprio):
        pode_escolher = u["role"] == "admin" or "premiacao_admin" in _menu(u).pages
        if not pode_escolher:
            raise Negado("No painel, só quem administra a Premiação vê a performance de outro consultor.")
    dados = _chamar(u, "/api/minha-performance/insights", {"kommo_uid": alvo, "campanha_id": a.get("campanha_id")},
                    "Minha Performance")
    chaves = ("agent_name", "campanha", "total_matriculas", "metas", "tier", "pct", "pace_atual", "pace_necessario",
              "projecao", "projecao_tier", "hoje", "sequencia", "tier_progress", "premiacao", "ranking", "conquistas")
    out = {k: dados.get(k) for k in chaves if k in dados}
    mats = dados.get("matriculas") or []
    out["matriculas"] = [{k: m.get(k) for k in ("rgm", "nome", "situacao", "polo", "nivel", "data_matricula",
                                                "conta_para_meta") if k in m} for m in mats[:_LIMITE_ITENS]]
    out["matriculas_total"] = len(mats)
    return out


def t_metas(u, a, esc):
    dados = _chamar(u, "/api/comercial-rgm/metas", {"dt_ini": a.get("dt_ini"), "dt_fim": a.get("dt_fim")}, "Metas")
    metas = [m for m in dados.get("metas") or [] if _no_escopo(esc, m.get("user_id"))]
    campos = ("user_name", "meta", "meta_intermediaria", "supermeta", "dt_inicio", "dt_fim", "categoria")
    return {"metas": [{k: m.get(k) for k in campos} for m in metas][:100]}


def t_campanhas(u, a, esc):
    dados = _chamar(u, "/api/minha-performance/campanhas", None, "Campanhas")
    return {"campanhas": [{k: c.get(k) for k in ("id", "nome", "dt_inicio", "dt_fim", "ativa")}
                          for c in dados.get("campanhas") or []][:50]}


def t_precos(u, a, esc):
    dados = _chamar(u, "/api/bwipo-precos/painel", {"canal": a.get("canal")}, "Preços Bwipo")
    linhas = dados.get("linhas") or []
    if a.get("busca"):
        alvo = _fold(a["busca"])
        linhas = [ln for ln in linhas if alvo in _fold(f"{ln.get('curso', '')} {ln.get('label', '')}")]
    campos = ("curso", "grau", "label", "base", "desconto", "final", "anterior", "delta", "menor_6m", "quando")
    pagina, info = _pagina([{k: ln.get(k) for k in campos} for ln in linhas], a.get("pagina"))
    return {"canal": dados.get("canal"), "canais": dados.get("canais"), "precos": pagina, "paginacao": info}


def _polos_do_painel_bwipo() -> list[str]:
    """Polos do Dashboard Comercial atual (tabela pronta `bwipo_painel_base`, uma linha por RGM)."""
    from helpers import normalize_polo_display

    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT polo FROM bwipo_painel_base WHERE COALESCE(polo, '') <> ''")
            nomes = {normalize_polo_display(r[0]) for r in cur.fetchall()}
    finally:
        conn.close()
    return sorted(n for n in nomes if n)


def t_polos_filtros(u, a, esc):
    dados = _chamar(u, "/api/comercial-rgm/filters", None, "filtros do comercial")
    out = {k: dados.get(k) for k in ("polos", "niveis", "ciclos")}
    # 09/12/2026: a rota lê os polos de `comercial_rgm_atual` (Dashboard Comercial antigo, Kommo), que parou de
    # ser alimentada com a troca para o Bwipo, e voltava vazia. Os polos vêm do painel Bwipo (mesma normalização).
    try:
        polos = _polos_do_painel_bwipo()
    except Exception:  # noqa: BLE001
        logger.exception("assistente/mcp: polos do painel Bwipo")
        polos = []
    if polos:
        out["polos"] = polos
    return out


def t_academico(u, a, esc):
    _exige_total(esc, "O resumo acadêmico")
    dados = _chamar(u, "/api/dashboard/students", {"ciclo": a.get("ciclo"), "nivel": a.get("nivel")},
                    "Dashboard Acadêmico")
    out = {k: dados.get(k) for k in ("totals", "grand_total", "by_situacao", "by_nivel", "by_tipo_detail", "filter")}
    out["by_polo"] = (dados.get("by_polo") or [])[:40] if isinstance(dados.get("by_polo"), list) else dados.get("by_polo")
    return out


def t_inadimplencia(u, a, esc):
    _exige_total(esc, "A inadimplência")
    return _chamar(u, "/api/inadimplencia/atual", None, "Inadimplência")


def t_repasse(u, a, esc):
    proprio = u.get("kommo_user_id")
    alvo = a.get("kommo_uid") or proprio
    if not alvo:
        raise Negado("Seu usuário não está ligado a um consultor no painel.", 400)
    if not _no_escopo(esc, alvo):
        raise Negado("Esse repasse é de um consultor fora do seu escopo.")
    dados = _chamar(u, "/api/repasse/detalhe", {"kommo_uid": alvo, "ciclo": a.get("ciclo"), "tipo": a.get("tipo")},
                    "Repasse")
    taxa = (_chamar(u, "/api/repasse/taxa", None, "Repasse").get("taxa") or 0)
    alunos = dados.get("alunos") or []
    admin = u["role"] == "admin"
    itens = []
    for al in alunos:
        item = {k: al.get(k) for k in ("rgm", "nome", "tipo", "turma", "ciclo") if k in al}
        valor = float(al.get("valor") or 0)
        item["repasse"] = round(valor * float(taxa) / 100, 2)
        if admin:
            item["valor_recebido"] = valor
        itens.append(item)
    pagina, info = _pagina(itens, 1)
    return {"taxa_pct": taxa, "alunos": pagina, "paginacao": info,
            "repasse_total": round(sum(i["repasse"] for i in itens), 2)}


def t_inscricoes(u, a, esc):
    _exige_total(esc, "O resumo de inscrições")
    dados = _chamar(u, "/api/inscricao", {"view": "home", "from": a.get("de"), "to": a.get("ate")}, "Inscrições")
    return {k: dados.get(k) for k in ("metrics", "tipo_inscricao", "department", "errors_breakdown")}


def t_chamados(u, a, esc):
    dados = _chamar(u, "/api/solicitacoes_ti/meus", {"status": a.get("status"), "limit": 50}, "Meus chamados")
    itens = dados.get("itens") or dados.get("chamados") or dados.get("solicitacoes") or []
    campos = ("id", "titulo", "status", "categoria", "departamento", "prioridade", "created_at", "updated_at",
              "responsavel")
    return {"chamados": [{k: c.get(k) for k in campos if k in c} for c in itens][:_LIMITE_ITENS]}


FERRAMENTAS = {
    "painel_vendas_resumo": (t_vendas_resumo, "vendas", "Dashboard Comercial Bwipo", "/app/bwipo_comercial"),
    "painel_vendas_matriculas": (t_vendas_matriculas, "vendas", "Dashboard Comercial Bwipo", "/app/bwipo_comercial"),
    "painel_consultar_rgm": (t_consultar_rgm, "vendas", "Consultar RGM", "/app/bwipo_comercial"),
    "painel_performance": (t_performance, "performance", "Minha Performance", "/app/minha_performance"),
    "painel_metas": (t_metas, "metas", "Metas do Comercial", None),
    "painel_campanhas": (t_campanhas, "premiacoes", "Campanhas de premiação", "/app/minha_performance"),
    "painel_precos": (t_precos, "precos", "Preços Bwipo", "/#precos_bwipo"),
    "painel_polos_filtros": (t_polos_filtros, "polos_cursos", "Filtros do comercial", None),
    "painel_academico_resumo": (t_academico, "academico", "Dashboard Acadêmico", "/app/dashboard"),
    "painel_inadimplencia": (t_inadimplencia, "financeiro", "Inadimplência", "/app/inadimplencia"),
    "painel_repasse": (t_repasse, "financeiro", "Repasse", "/app/repasse"),
    "painel_inscricoes_resumo": (t_inscricoes, "inscricoes", "Inscrições", "/#inscricao"),
    "painel_meus_chamados": (t_chamados, "operacional", "Meus chamados", "/#meus_chamados_ti"),
}


@assistente_ia_bp.route("/api/assistente/interno/ferramentas/<nome>", methods=["POST"])
def api_interno_ferramenta(nome: str):
    claims = _servico()
    if nome not in FERRAMENTAS:
        return jsonify({"error": "Ferramenta desconhecida"}), 404
    func, recurso, fonte, link = FERRAMENTAS[nome]
    esc = claims.get("escopo") or {}
    if esc.get("recurso") != recurso or esc.get("nivel") not in ("proprio", "equipe", "total"):
        return jsonify({"error": "Sem permissão para esta informação no assistente."}), 403
    u = _usuario(claims["_uid"])
    if not u:
        return jsonify({"error": "Usuário não existe"}), 404
    if u.get("precisa_trocar_senha"):
        return jsonify({"error": "Troque sua senha no painel antes de consultar dados."}), 403
    args = (request.get_json(silent=True) or {}).get("args") or {}
    if not isinstance(args, dict):
        return jsonify({"error": "Argumentos inválidos"}), 400
    try:
        dados = sem_pii(func(u, args, esc))
    except Negado as e:
        return jsonify({"error": e.msg}), e.status
    except Exception:  # noqa: BLE001
        logger.exception("assistente: ferramenta %s", nome)
        return jsonify({"error": "Falha ao consultar o painel."}), 500
    vazio = not any(v for v in dados.values()) if isinstance(dados, dict) else not dados
    return jsonify({"dados": dados, "fonte": fonte, "link": link, "vazio": vazio,
                    "escopos": [f"{recurso}:{esc.get('nivel')}"]})


@assistente_ia_bp.route("/api/assistente/interno/referencias/<nome>")
def api_interno_referencia(nome: str):
    """CSV gzip de uma referência do painel (sem CPF/telefone/e-mail em claro; só hashes). 304 se a versão não mudou."""
    if ligado() and not (request.headers.get("Authorization") or "").lower().startswith("bearer "):
        abort(401)
    claims = _servico()
    u = _usuario(claims["_uid"])
    if not u or not _menu(u).pode(PAGINA):
        return jsonify({"error": "Sem permissão para o assistente."}), 403
    from services import assistente_referencias as refs

    if nome not in refs.fontes():
        return jsonify({"error": "Referência desconhecida"}), 404
    atual = refs.versao_atual(nome)
    if atual is None:
        return jsonify({"error": "Referência ainda não gerada"}), 404
    if (request.args.get("versao") or "") == atual:
        return Response(status=304, headers={"X-Ref-Versao": atual})
    pronta = refs.ler(nome)
    if pronta is None:
        return jsonify({"error": "Referência ainda não gerada"}), 404
    versao, linhas, conteudo = pronta
    return Response(conteudo, status=200, mimetype="application/gzip",
                    headers={"X-Ref-Versao": versao, "X-Ref-Linhas": str(linhas)})
