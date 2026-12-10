"""MCP externo: ponte entre o painel e o serviço `mcp_service/` (processo separado).

Decisão de 08/12/2026 (AGENTS.md). O painel faz quatro coisas aqui, e só elas:

1. **Login do OAuth** (`GET/POST /mcp/autorizar`): o servidor MCP manda o navegador para cá com um
   pedido assinado (`MCP_GATEWAY_SECRET`, aud `painel-mcp-pedido`). A pessoa confirma com o login e a
   senha do painel (a senha nunca sai do painel). Sucesso → um atestado de uso único, de 2 min,
   assinado com `MCP_PANEL_TOKEN_SECRET` (aud `dcz-mcp-login`), volta ao servidor MCP por POST.
   Recusados: login de emergência (`user_id` 0), sessão "Entrar como", troca de senha pendente.
2. **Sessão da gestão** (`GET /api/mcp/sessao`): token de 5 min para a tela Gerenciamento MCP e
   "Minhas conexões" falarem direto com o serviço (aud `dcz-mcp-admin`).
3. **Gateway interno** (`/api/mcp/interno/*`): o serviço pede dados em nome de um usuário com um
   token de 60 s (`MCP_GATEWAY_SECRET`, aud `painel-mcp-gateway`). Roda as MESMAS rotas do painel
   com a sessão desse usuário (mesmas regras, números e permissões) e aplica o escopo do MCP.
   As ferramentas de leitura são as do Assistente IA (`routes/assistente_ia.FERRAMENTAS`), sem cópia.
4. **Ações** (`/api/mcp/interno/acoes/<nome>`): as poucas escritas liberadas, também com a sessão do
   usuário. O serviço só chama depois da autorização e, quando a ação exige, da confirmação humana.

Feature flag: `MCP_ENABLED=1`. Desligada, tudo aqui responde 404 e nada mais no painel muda.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import threading
import time
from typing import Any
from urllib.parse import urlparse

from flask import Blueprint, abort, current_app, jsonify, render_template, request, session

import assistente_ia_tokens as tokens
from db import get_conn
from routes import assistente_ia as aia

logger = logging.getLogger(__name__)
mcp_externo_bp = Blueprint("mcp_externo", __name__)

AUD_GATEWAY = "painel-mcp-gateway"
AUD_PEDIDO = "painel-mcp-pedido"
AUD_LOGIN = "dcz-mcp-login"
AUD_ADMIN = "dcz-mcp-admin"
ISS_MCP = "dcz-mcp"
ISS_PAINEL = "painel"

# Campos que nunca saem do painel por este gateway, em qualquer nível (segredos e credenciais).
_SEGREDO = re.compile(r"(senha|password|pw_hash|token|secret|segredo|api[_-]?key|authorization|cookie|hash_senha)", re.I)
_CPF_RX = re.compile(r"\D")


def ligado() -> bool:
    return (os.environ.get("MCP_ENABLED") or "").strip() == "1"


def _segredo(nome: str) -> str:
    return (os.environ.get(nome) or "").strip()


def _url_publica() -> str:
    return (os.environ.get("MCP_PUBLIC_URL") or "").strip().rstrip("/")


# ── 1. login do OAuth ────────────────────────────────────────────────────
_TENTATIVAS: dict[str, list[float]] = {}
_TENTATIVAS_LOCK = threading.Lock()
_MAX_FALHAS = 5
_JANELA_S = 900


def _chave_tentativa(login: str) -> str:
    # O último item do X-Forwarded-For é o que o proxy do EasyPanel acrescentou; o primeiro, o cliente escolhe.
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[-1].strip()
    return hashlib.sha256(f"{ip}|{(login or '').strip().lower()}".encode()).hexdigest()


def _bloqueado(chave: str) -> bool:
    agora = time.time()
    with _TENTATIVAS_LOCK:
        falhas = [t for t in _TENTATIVAS.get(chave, []) if agora - t < _JANELA_S]
        _TENTATIVAS[chave] = falhas
        if len(_TENTATIVAS) > 5000:  # memória limitada: descarta as chaves mais antigas
            for k in list(_TENTATIVAS)[:1000]:
                _TENTATIVAS.pop(k, None)
        return len(falhas) >= _MAX_FALHAS


def _registrar_falha(chave: str) -> None:
    with _TENTATIVAS_LOCK:
        _TENTATIVAS.setdefault(chave, []).append(time.time())


def _limpar_falhas(chave: str) -> None:
    with _TENTATIVAS_LOCK:
        _TENTATIVAS.pop(chave, None)


def _ler_pedido(bruto: str) -> dict:
    """Pedido de autorização assinado pelo servidor MCP. Inválido → 400 (nunca segue)."""
    try:
        claims = tokens.verificar(bruto or "", _segredo("MCP_GATEWAY_SECRET"), aud=AUD_PEDIDO, iss=ISS_MCP)
    except tokens.TokenInvalido:
        abort(400)
    retorno = str(claims.get("retorno") or "")
    publica = _url_publica()
    if not publica or not retorno.startswith(publica + "/"):
        logger.warning("mcp: pedido com retorno fora de MCP_PUBLIC_URL")
        abort(400)
    if not str(claims.get("req") or ""):
        abort(400)
    return claims


def _sessao_valida_para_mcp() -> tuple[int | None, str]:
    """Usuário logado que pode conectar (sem emergência, sem "Entrar como")."""
    if not session.get("authenticated"):
        return None, ""
    uid = session.get("user_id")
    if not uid:
        return None, "O login de emergência não pode conectar clientes externos."
    if (session.get("admin_original") or {}).get("user_id") is not None:
        return None, "Você está usando \"Entrar como\". Volte ao seu usuário para conectar um cliente externo."
    return int(uid), ""


def _tela(pedido_bruto: str, pedido: dict, erro: str | None = None, status: int = 200):
    uid, aviso = _sessao_valida_para_mcp()
    nonce = secrets.token_urlsafe(16)
    session["mcp_autorizar_nonce"] = nonce
    redirect_host = urlparse(str(pedido.get("redirect_uri") or "")).netloc
    return render_template(
        "mcp_autorizar.html",
        error=erro,
        aviso=aviso,
        pedido=pedido_bruto,
        nonce=nonce,
        cliente=str(pedido.get("cliente") or "Cliente externo")[:120],
        plataforma=str(pedido.get("plataforma") or "outro")[:40],
        destino=redirect_host[:200],
        escopos=[str(s)[:40] for s in (pedido.get("escopos") or [])][:10],
        logado=uid is not None,
        usuario=session.get("username") if uid else "",
    ), status


@mcp_externo_bp.after_app_request
def _cabecalhos_do_consentimento(resp):
    """A tela de login/consentimento nunca vai em iframe (clickjacking) nem fica em cache."""
    if request.path == "/mcp/autorizar":
        resp.headers["X-Frame-Options"] = "DENY"
        resp.headers["Content-Security-Policy"] = "frame-ancestors 'none'"
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["Referrer-Policy"] = "no-referrer"
    return resp


@mcp_externo_bp.route("/mcp/autorizar", methods=["GET", "POST"])
def mcp_autorizar():
    if not ligado():
        abort(404)
    if len(_segredo("MCP_GATEWAY_SECRET")) < 32 or len(_segredo("MCP_PANEL_TOKEN_SECRET")) < 32:
        logger.error("mcp: segredos ausentes ou curtos")
        return "MCP sem configuração no servidor.", 503
    bruto = request.values.get("pedido") or ""
    pedido = _ler_pedido(bruto)
    if request.method == "GET":
        return _tela(bruto, pedido)

    nonce = session.pop("mcp_autorizar_nonce", None)
    if not nonce or not secrets.compare_digest(str(nonce), str(request.form.get("nonce") or "")):
        return _tela(bruto, pedido, "A página expirou. Confirme de novo.", 400)

    if request.form.get("acao") == "negar":
        return _devolver(pedido, None, negado=True)

    uid_sessao, _aviso = _sessao_valida_para_mcp()
    login = (request.form.get("username") or "").strip() if uid_sessao is None else (session.get("username") or "")
    senha = request.form.get("password") or ""
    chave = _chave_tentativa(login)
    if _bloqueado(chave):
        return _tela(bruto, pedido, "Muitas tentativas. Espere 15 minutos.", 429)
    from routes.auth import _db_auth

    db_user = _db_auth(login, senha) if login and senha else None
    if not db_user:
        _registrar_falha(chave)
        return _tela(bruto, pedido, "Usuário ou senha incorretos.", 401)
    if uid_sessao is not None and int(db_user["id"]) != uid_sessao:
        _registrar_falha(chave)
        return _tela(bruto, pedido, "A senha não é a do usuário logado.", 401)
    _limpar_falhas(chave)
    u = aia._usuario(int(db_user["id"]))
    if not u:
        return _tela(bruto, pedido, "Usuário não encontrado.", 403)
    if u.get("precisa_trocar_senha"):
        return _tela(bruto, pedido, "Troque sua senha no painel antes de conectar um cliente externo.", 403)
    return _devolver(pedido, u)


def _devolver(pedido: dict, u: dict | None, negado: bool = False):
    claims = {"req": str(pedido["req"]), "pjti": str(pedido.get("jti") or "")}
    if negado:
        claims.update({"sub": "0", "negado": True})
    else:
        claims["sub"] = str(u["id"])
        claims["autenticado_em"] = int(time.time())
    atestado = tokens.assinar(claims, _segredo("MCP_PANEL_TOKEN_SECRET"), aud=AUD_LOGIN, iss=ISS_PAINEL, vida_s=120)
    resp = current_app.make_response(render_template("mcp_autorizar_retorno.html", retorno=pedido["retorno"],
                                                     atestado=atestado))
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["Referrer-Policy"] = "no-referrer"
    return resp


# ── 2. sessão da gestão / minhas conexões ────────────────────────────────
@mcp_externo_bp.route("/api/mcp/sessao")
def api_mcp_sessao():
    if not ligado():
        return jsonify({"ativo": False, "error": "O MCP externo está desligado."}), 404
    if not session.get("authenticated"):
        return jsonify({"error": "Não autenticado"}), 401
    uid, aviso = _sessao_valida_para_mcp()
    if uid is None:
        return jsonify({"ativo": False, "error": aviso}), 403
    segredo = _segredo("MCP_PANEL_TOKEN_SECRET")
    if len(segredo) < 32:
        return jsonify({"ativo": False, "error": "MCP sem configuração no servidor."}), 503
    vida = 300
    tok = tokens.assinar({"sub": str(uid)}, segredo, aud=AUD_ADMIN, iss=ISS_PAINEL, vida_s=vida)
    return jsonify({"ativo": True, "token": tok, "expira_em_s": vida,
                    "url": (os.environ.get("MCP_ADMIN_PUBLIC_URL") or _url_publica()).rstrip("/"),
                    "mcp_url": _url_publica() + "/mcp" if _url_publica() else ""})


# ── 3. gateway interno ───────────────────────────────────────────────────
def _servico() -> dict:
    if not ligado():
        abort(404)
    h = request.headers.get("Authorization") or ""
    tok = h[7:].strip() if h.lower().startswith("bearer ") else ""
    try:
        claims = tokens.verificar(tok, _segredo("MCP_GATEWAY_SECRET"), aud=AUD_GATEWAY, iss=ISS_MCP)
        claims["_uid"] = int(claims["sub"])
    except (tokens.TokenInvalido, KeyError, ValueError, TypeError):
        abort(403)
    return claims


@mcp_externo_bp.route("/api/mcp/interno/identidade")
def api_mcp_identidade():
    claims = _servico()
    u = aia._usuario(claims["_uid"])
    if not u:
        return jsonify({"error": "Usuário não existe"}), 404
    menu = aia._menu(u)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            bwipo = aia._bwipo_ids(cur, [u["kommo_user_id"]] if u["kommo_user_id"] else [])
            equipes = aia._equipes_do_membro(cur, u["kommo_user_id"])
            cur.execute("SELECT pw_hash FROM app_users WHERE id = %s", (u["id"],))
            pw = (cur.fetchone() or [None])[0] or ""
    finally:
        conn.close()
    from helpers import display_name_from_login

    return jsonify({
        "user_id": u["id"], "username": u["username"],
        # Impressão (não o hash) da senha: o MCP derruba as conexões quando a senha muda no painel.
        "credencial_fp": hashlib.sha256(f"mcp-fp:{pw}".encode()).hexdigest()[:16] if pw else "",
        "nome": display_name_from_login(u["username"]) if u["username"] else "",
        "role": u["role"], "categoria": u["categoria"], "kommo_user_id": u["kommo_user_id"],
        "bwipo_user_ids": bwipo, "equipes_membro": equipes,
        "paginas": menu.paginas_permitidas(),
        "precisa_trocar_senha": bool(u.get("precisa_trocar_senha")),
        "pode_mcp": ligado() and not u.get("precisa_trocar_senha"),
    })


@mcp_externo_bp.route("/api/mcp/interno/equipes", methods=["POST"])
def api_mcp_equipes():
    _servico()
    nomes = [str(n)[:120] for n in ((request.get_json(silent=True) or {}).get("equipes") or [])][:50]
    return jsonify(aia.membros_das_equipes(nomes))


@mcp_externo_bp.route("/api/mcp/interno/listas/<o_que>")
def api_mcp_listas(o_que: str):
    claims = _servico()
    u = aia._usuario(claims["_uid"])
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
                        WHERE g.campanha_id = ({aia._SQL_CAMPANHA_GRUPOS}) GROUP BY g.nome ORDER BY g.nome""")
                itens = [{"nome": r[0], "membros": r[1]} for r in cur.fetchall()]
            else:
                return jsonify({"error": "Lista desconhecida"}), 404
    finally:
        conn.close()
    return jsonify({"itens": itens})


# ── proteção de dados do lado do painel (primeira camada) ────────────────
def mascarar_cpf(valor: Any) -> str:
    d = _CPF_RX.sub("", str(valor or ""))
    if len(d) != 11:
        return "***" if d else ""
    return f"***.{d[3:6]}.{d[6:9]}-**"


def sem_segredos(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: sem_segredos(v) for k, v in obj.items() if not _SEGREDO.search(str(k))}
    if isinstance(obj, list):
        return [sem_segredos(v) for v in obj]
    return obj


def _rodar(u: dict, caminho: str, metodo: str = "GET", query: dict | None = None, corpo: dict | None = None):
    """Roda uma rota existente do painel com a sessão do usuário. Devolve (status, json)."""
    app = current_app._get_current_object()
    kwargs: dict[str, Any] = {"method": metodo, "headers": {"Accept": "application/json"},
                              "query_string": {k: v for k, v in (query or {}).items() if v not in (None, "")}}
    if corpo is not None:
        kwargs["json"] = corpo
    with app.app_context():
        with app.test_request_context(caminho, **kwargs):
            session["authenticated"] = True
            session["user_id"] = u["id"]
            session["username"] = u["username"]
            session["role"] = u["role"]
            resp = app.full_dispatch_request()
            return resp.status_code, resp.get_json(silent=True)


def _chamar(u, caminho, metodo="GET", query=None, corpo=None, nome_tela=""):
    status, dados = _rodar(u, caminho, metodo, query, corpo)
    if status == 403:
        raise aia.Negado(f"No painel, seu usuário não tem acesso a {nome_tela or 'esta informação'}.")
    if status >= 400 or not isinstance(dados, dict) or dados.get("ok") is False:
        msg = None
        if isinstance(dados, dict):
            msg = dados.get("error") or dados.get("message")
        raise aia.Negado(str(msg or f"O painel não conseguiu responder ({status})."), 502 if status >= 500 else 400)
    return dados


# ── ferramentas novas (as do Assistente IA são reaproveitadas abaixo) ────
# 09/12/2026: no primeiro teste real, o ChatGPT leu `aberto` como "matrículas em aberto" e `perdido` como
# "valor perdido (R$)". Os números estavam certos; os nomes curtos é que eram ambíguos. O MCP devolve os
# mesmos números com nomes autoexplicativos e uma legenda (o Assistente IA e o painel não mudam).
_KPIS = {
    "matriculas": ("matriculas_no_periodo", "Matrículas (RGMs) com data de matrícula no período. Venda = matrícula do SIAA."),
    "em_curso": ("matriculas_que_contam", "Matrículas do período que contam como venda (EM CURSO no último relatório)."),
    "evasao": ("evasao_transferidos", "Matrículas do período que viraram TRANSFERIDO (saíram do relatório ou nunca entraram)."),
    "aberto": ("negocios_em_aberto_na_carteira", "QUANTIDADE de negócios em aberto (nem ganhos nem perdidos) na carteira "
               "ATUAL do Pipeline Principal do Bwipo. Não depende do período e não são matrículas."),
    "perdido": ("negocios_perdidos_na_carteira", "QUANTIDADE de negócios perdidos na carteira ATUAL do Pipeline Principal. "
                "Não depende do período e não é valor em dinheiro."),
    "media": ("media_de_matriculas_por_dia_com_venda", "Matrículas que contam divididas pelos dias do período que tiveram matrícula."),
    "dias": ("dias_com_matricula", "Dias do período com pelo menos uma matrícula que conta."),
    "ticket": ("valor_medio_do_negocio_em_reais", "Média do valor (R$) dos negócios do Bwipo das matrículas que contam."),
    "fora_padrao": ("rgms_fora_do_padrao", "RGMs com prefixo fora do padrão do ciclo (conferir no painel)."),
    "prefixo": ("prefixo_rgm_do_ciclo", "Prefixo de RGM dominante do ciclo."),
    "vendas_6m": ("matriculas_mesmo_periodo_6_meses_antes", "Matrículas no mesmo intervalo, 6 meses antes."),
    "vendas_1a": ("matriculas_mesmo_periodo_1_ano_antes", "Matrículas no mesmo intervalo, 1 ano antes."),
    "pct_6m": ("variacao_percentual_vs_6_meses", "Variação % das matrículas contra 6 meses antes."),
    "pct_1a": ("variacao_percentual_vs_1_ano", "Variação % das matrículas contra 1 ano antes."),
    "delta_6m": ("diferenca_vs_6_meses", "Diferença em matrículas contra 6 meses antes."),
    "delta_1a": ("diferenca_vs_1_ano", "Diferença em matrículas contra 1 ano antes."),
    "compare_6m_period": ("periodo_comparado_6_meses", "Intervalo usado na comparação de 6 meses."),
    "compare_1a_period": ("periodo_comparado_1_ano", "Intervalo usado na comparação de 1 ano."),
}
_RANKING = {
    "agente": ("consultor", "Consultor dono da venda (regra do dono da venda do painel)."),
    "matriculas": ("matriculas_que_contam", "Matrículas do período que contam como venda."),
    "evasao": ("evasao_transferidos", "Matrículas do período que viraram TRANSFERIDO."),
    "pos": ("matriculas_de_pos", "Das matrículas que contam, quantas são de Pós-Graduação."),
    "aberto": ("negocios_em_aberto_na_carteira", "QUANTIDADE de negócios em aberto na carteira ATUAL do consultor."),
    "perdido": ("negocios_perdidos_na_carteira", "QUANTIDADE de negócios perdidos na carteira ATUAL do consultor."),
    "conv": ("conversao_percentual", "Matrículas ÷ leads criados no Pipeline Principal no período, em %."),
    "meta": ("meta", "Meta de matrículas do período."),
    "intermediaria": ("meta_intermediaria", "Meta intermediária do período."),
    "supermeta": ("supermeta", "Supermeta do período."),
    "posicao": ("posicao_no_ranking", "Posição no ranking geral do período."),
}


def _renomear(d: dict, mapa: dict, descartar=("sem_data",)) -> dict:
    return {mapa[k][0] if k in mapa else k: v for k, v in (d or {}).items() if k not in descartar}


def t_vendas_resumo(u, a, esc):
    dados = dict(aia.t_vendas_resumo(u, a, esc))
    if isinstance(dados.get("kpis"), dict):
        dados["indicadores"] = _renomear(dados.pop("kpis"), _KPIS)
    for chave in ("ranking", "consultores"):
        if isinstance(dados.get(chave), list):
            dados[chave] = [_renomear(r, _RANKING) for r in dados[chave]]
    if isinstance(dados.get("soma_do_escopo"), dict):
        dados["soma_do_escopo"] = _renomear(dados["soma_do_escopo"], _RANKING)
    if isinstance(dados.get("polos"), list):
        dados["matriculas_por_polo"] = dados.pop("polos")
    if isinstance(dados.get("por_dia"), list):
        dados["matriculas_por_dia"] = dados.pop("por_dia")
    dados["legenda"] = {novo: texto for novo, texto in list(_RANKING.values()) + list(_KPIS.values())}
    return dados


# ── unidades explícitas (09/12): o modelo externo não pode confundir R$ com quantidade ──────────────
def _ren(d: Any, mapa: dict) -> Any:
    if not isinstance(d, dict):
        return d
    return {mapa.get(k, k): v for k, v in d.items()}


_LEGENDA_UNIDADES = "Sufixos: _em_reais = dinheiro (R$); _percentual = %; _matriculas/_qtd/_dias = quantidades."


def t_performance(u, a, esc):
    """Minha Performance com a unidade no nome de cada campo (premiação em R$ separada das quantidades)."""
    d = dict(aia.t_performance(u, a, esc))
    out = _ren(d, {
        "agent_name": "consultor", "total_matriculas": "matriculas_que_contam_na_campanha",
        "metas": "metas_da_campanha_matriculas", "tier": "faixa_atual", "pct": "meta_atingida_percentual",
        "pace_atual": "ritmo_atual_matriculas_por_dia", "projecao": "projecao_matriculas_no_fim_da_campanha",
        "projecao_tier": "faixa_projetada", "sequencia": "sequencia_dias_batendo_meta_diaria",
        "hoje": "hoje", "tier_progress": "faixas", "premiacao": "premiacao",
        "matriculas_total": "matriculas_total_qtd",
    })
    if isinstance(out.get("hoje"), dict):
        out["hoje"] = _ren(out["hoje"], {
            "meta": "meta_diaria_matriculas", "realizadas": "matriculas_hoje", "aceites_fila": "aceites_na_fila_qtd",
            "aceites_hoje": "aceites_hoje_qtd", "bonus_fixo": "bonus_pix_hoje_em_reais",
            "bonus_extra": "bonus_extra_hoje_em_reais", "ontem_realizadas": "matriculas_ontem"})
    if isinstance(out.get("faixas"), list):
        out["faixas"] = [_ren(f, {"tier": "faixa", "target": "alvo_matriculas", "pct": "alvo_atingido_percentual",
                                  "valor_por_mat": "reais_por_matricula_em_reais", "ganho": "ganho_na_faixa_em_reais"})
                         for f in out["faixas"]]
    p = out.get("premiacao")
    if isinstance(p, dict):
        p = _ren(p, {
            "tier_bonus": "bonus_da_faixa_em_reais", "tier_valor_por_mat": "reais_por_matricula_na_faixa_atual_em_reais",
            "daily_bonus": "bonus_pix_diario_em_reais", "daily_dias_batidos": "dias_meta_diaria_batida_dias",
            "daily_dias_total": "dias_com_meta_diaria_dias", "daily_breakdown": "pix_diario_por_dia",
            "receb_bonus": "bonus_recebimento_em_reais", "receb_total_valor": "valor_recebido_dos_alunos_em_reais",
            "total": "premiacao_total_acumulada_em_reais", "potenciais": "potencial_por_faixa",
            "desbloqueie": "proximas_faixas"})
        if isinstance(p.get("pix_diario_por_dia"), list):
            p["pix_diario_por_dia"] = [_ren(x, {"realizadas": "matriculas_no_dia", "meta": "meta_do_dia_matriculas",
                                                "bonus_fixo": "bonus_fixo_em_reais", "bonus_extra": "bonus_extra_em_reais",
                                                "total": "total_do_dia_em_reais"}) for x in p["pix_diario_por_dia"]]
        if isinstance(p.get("potencial_por_faixa"), dict):
            p["potencial_por_faixa"] = {k: _ren(v, {"valor_por_mat": "reais_por_matricula_em_reais",
                                                    "total_tier": "total_da_faixa_em_reais",
                                                    "total_com_diaria": "total_com_pix_e_recebimento_em_reais"})
                                        for k, v in p["potencial_por_faixa"].items()}
        if isinstance(p.get("proximas_faixas"), list):
            p["proximas_faixas"] = [_ren(x, {"tier": "faixa", "target": "alvo_matriculas", "falta": "faltam_matriculas",
                                             "valor_por_mat": "reais_por_matricula_em_reais",
                                             "ganho_total": "ganho_total_em_reais",
                                             "ganho_adicional": "ganho_adicional_em_reais"})
                                    for x in p["proximas_faixas"]]
        out["premiacao"] = p
    out["legenda"] = {
        "unidades": _LEGENDA_UNIDADES,
        "premiacao_total_acumulada_em_reais": "Prêmio em R$ acumulado na campanha = bônus da faixa + PIX diário + bônus "
                                              "de recebimento.",
        "bonus_da_faixa_em_reais": "R$ por matrícula da faixa atingida × matrículas que contam.",
        "valor_recebido_dos_alunos_em_reais": "R$ pagos pelos alunos do consultor (base do bônus de recebimento); "
                                              "não é prêmio.",
        "faixa_atual": "Faixa de premiação atingida (base, intermediaria, meta, supermeta).",
        "metas_da_campanha_matriculas": "Metas da campanha em QUANTIDADE de matrículas.",
    }
    return out


def t_metas(u, a, esc):
    d = dict(aia.t_metas(u, a, esc))
    d["legenda"] = {"meta, meta_intermediaria, supermeta": "QUANTIDADES na unidade da categoria da meta (ex.: "
                    "categoria matriculas = número de matrículas). Não são valores em R$."}
    return d


def t_leads_novos(u, a, esc):
    """Rotas que o painel já tem (home): leads novos de hoje, ontem e anteontem, e negócios ganhos ontem."""
    aia._exige_total(esc, "Os leads novos da empresa")
    hoje = _chamar(u, "/api/kommo/new-leads-today", nome_tela="Dashboard (funil)")
    ontem = (_chamar(u, "/api/kommo/yesterday-summary", nome_tela="Dashboard (funil)").get("data") or {})
    return {
        "novos_leads_hoje_qtd": hoje.get("count"),
        "dia_de_ontem": ontem.get("date"),
        "novos_leads_ontem_qtd": ontem.get("leads"),
        "novos_leads_anteontem_qtd": ontem.get("leads_prev"),
        "variacao_leads_ontem_vs_anteontem_percentual": ontem.get("leads_delta_pct"),
        "negocios_ganhos_ontem_no_bwipo_qtd": ontem.get("vendas"),
        "legenda": {
            "novos_leads_*": "QUANTIDADE de negócios criados no dia no Pipeline Principal do Bwipo (espelho do painel), "
                             "a mesma do 'Novos leads' da home.",
            "negocios_ganhos_ontem_no_bwipo_qtd": "QUANTIDADE de negócios marcados como GANHO no Bwipo ontem. Não são "
                                                  "matrículas do SIAA: matrícula (venda) vem de vendas_resumo.",
            "unidades": _LEGENDA_UNIDADES,
        },
    }


def t_repasse(u, a, esc):
    """Repasse do Assistente, sem a taxa para quem não é admin (com taxa e repasse por aluno, daria para
    calcular o valor recebido, que é só de admin)."""
    dados = dict(aia.t_repasse(u, a, esc))
    if u["role"] != "admin":
        dados.pop("taxa_pct", None)
    dados = _ren(dados, {"taxa_pct": "taxa_de_repasse_percentual", "repasse_total": "repasse_total_em_reais"})
    if isinstance(dados.get("alunos"), list):
        dados["alunos"] = [_ren(x, {"repasse": "repasse_em_reais", "valor_recebido": "valor_recebido_em_reais"})
                           for x in dados["alunos"]]
    dados["legenda"] = {"unidades": _LEGENDA_UNIDADES,
                        "repasse_em_reais": "R$ de repasse do consultor por aluno (valor recebido × taxa).",
                        "valor_recebido_em_reais": "R$ pago pelo aluno (só para admin)."}
    return dados


def t_evasao(u, a, esc):
    return aia.t_vendas_matriculas(u, dict(a, situacao="TRANSFERIDO"), esc)


def t_contatos_vendas(u, a, esc):
    """Nome, telefone e CPF mascarado das matrículas do escopo (para o consultor contatar o aluno)."""
    pedidos = []
    for item in (a.get("rgms") or [])[:50]:
        d = _CPF_RX.sub("", str(item))
        if len(d) == 8:
            pedidos.append(d)
    if not pedidos:
        raise aia.Negado("Informe de 1 a 50 RGMs de 8 dígitos.", 400)
    dados, _ranking, meus = aia._vendas(u, a, esc)
    nomes = {r.get("agente") for r in meus}
    linhas = dados.get("linhas") or []
    permitidos = {}
    for ln in linhas:
        if esc.get("nivel") == "total" or ln.get("agente") in nomes:
            permitidos[str(ln.get("rgm") or "")] = ln
    alvo = [r for r in pedidos if r in permitidos]
    fora = [r for r in pedidos if r not in permitidos]
    contatos = {}
    if alvo:
        resp = _chamar(u, "/api/bwipo/painel/contatos", "POST", corpo={"rgms": alvo}, nome_tela="Dashboard Comercial Bwipo")
        brutos = resp.get("contatos") or {}
        for rgm in alvo:
            c = brutos.get(rgm) or {}
            contatos[rgm] = {"nome": permitidos[rgm].get("nome"), "agente": permitidos[rgm].get("agente"),
                             "telefone": c.get("telefone") or "", "cpf": mascarar_cpf(c.get("cpf"))}
    return {"contatos": contatos, "fora_do_escopo_ou_periodo": fora,
            "observacao": "Só RGMs de matrículas do período e do seu escopo. CPF sai mascarado."}


def t_chamados_fila(u, a, esc):
    aia._exige_total(esc, "A fila de chamados")
    dados = _chamar(u, "/api/solicitacoes_ti/chamados", query={"status": a.get("status") or "abertos",
                                                               "departamento": a.get("departamento")},
                    nome_tela="Fila de chamados")
    itens = dados.get("chamados") or dados.get("itens") or []
    campos = ("id", "protocolo", "titulo", "status", "departamento", "categoria", "urgencia", "setor",
              "created_at", "updated_at", "responsavel_username")
    lista = [{k: c.get(k) for k in campos if k in c} for c in itens]
    pagina, info = aia._pagina(lista, a.get("pagina"))
    return {"chamados": pagina, "paginacao": info}


def t_distribuicao_regras(u, a, esc):
    aia._exige_total(esc, "A distribuição comercial")
    dados = _chamar(u, "/api/dist-comercial/rules", nome_tela="Distribuição Comercial")
    regras = dados.get("rules") or dados.get("regras") or []
    return {"regras": regras[:100], "total": len(regras)}


def t_sync_status(u, a, esc):
    aia._exige_total(esc, "O estado das sincronizações")
    dados = _chamar(u, "/api/bwipo/status", nome_tela="Sync Bwipo")
    d = dados.get("data") or {}
    return {k: d.get(k) for k in ("entities", "deals", "contacts", "depara", "new_today", "won") if k in d}


# ── ações (escrita) ──────────────────────────────────────────────────────
def a_chamado_abrir(u, a, esc):
    from helpers import display_name_from_login

    corpo = {
        "departamento": a.get("departamento") or "TI",
        "solicitante": display_name_from_login(u["username"]) or u["username"],
        "setor": a.get("setor"), "categoria": a.get("categoria"), "urgencia": a.get("urgencia") or "Média",
        "titulo": a.get("titulo"), "descricao": a.get("descricao"), "observacoes": a.get("observacoes") or "",
        "prazo_desejado": a.get("prazo_desejado") or "",
    }
    if a.get("briefing"):
        corpo["briefing"] = a.get("briefing")
    dados = _chamar(u, "/api/solicitacoes_ti/submit", "POST", corpo=corpo, nome_tela="Abrir chamado")
    return {k: dados.get(k) for k in ("ok", "id", "protocolo", "message") if k in dados}


def a_lead_atualizar(u, a, esc):
    aia._exige_total(esc, "Atualizar um negócio do Bwipo")
    corpo = {"number": a.get("numero")} if a.get("numero") else {"rgm": a.get("rgm")}
    dados = _chamar(u, "/api/bwipo/painel/mini-sync", "POST", corpo=corpo, nome_tela="Atualizar lead")
    return {k: dados.get(k) for k in ("number", "title", "rgm", "etapa", "agente", "pinned", "msg", "pick") if k in dados}


def a_conflito_creditar(u, a, esc):
    aia._exige_total(esc, "Creditar uma venda")
    corpo = {"rgm": a.get("rgm"), "user_id": a.get("kommo_uid"), "user_name": a.get("nome_consultor") or ""}
    dados = _chamar(u, "/api/bwipo/painel/conflitos/resolver", "POST", corpo=corpo, nome_tela="Conflitos de venda")
    return {k: dados.get(k) for k in ("rgm", "user_id") if k in dados}


def a_conflito_desfazer(u, a, esc):
    aia._exige_total(esc, "Desfazer a decisão de uma venda")
    dados = _chamar(u, "/api/bwipo/painel/conflitos/resolver", "DELETE", corpo={"rgm": a.get("rgm")},
                    nome_tela="Conflitos de venda")
    return {k: dados.get(k) for k in ("rgm", "acao") if k in dados}


def a_sync_incremental(u, a, esc):
    aia._exige_total(esc, "Disparar a sincronização")
    dados = _chamar(u, "/api/kommo/funnel-espelho", "POST", corpo={}, nome_tela="Sincronização do Bwipo")
    return {k: dados.get(k) for k in ("ok", "rodando", "em_andamento", "recente", "ultimo", "msg") if k in dados}


# Prévia (antes/depois e estado para o hash) das ações que pedem confirmação.
def p_venda(u, a, esc):
    atual = aia.t_consultar_rgm(u, {"rgm": a.get("rgm")}, esc)
    estado = {k: atual.get(k) for k in ("rgm", "agente", "fonte", "resolucao", "contar_venda")}
    return {"antes": estado, "estado": estado}


# nome → (função, recurso no MCP, fonte, link, tipo)   tipo: leitura | escrita
FERRAMENTAS: dict[str, tuple] = {
    "vendas_resumo": (t_vendas_resumo, "vendas", "Dashboard Comercial Bwipo", "/app/bwipo_comercial", "leitura"),
    "vendas_matriculas": (aia.t_vendas_matriculas, "vendas", "Dashboard Comercial Bwipo", "/app/bwipo_comercial", "leitura"),
    "vendas_evasao": (t_evasao, "vendas", "Dashboard Comercial Bwipo (evasão)", "/app/bwipo_comercial", "leitura"),
    "vendas_consultar_rgm": (aia.t_consultar_rgm, "vendas", "Consultar RGM", "/app/bwipo_comercial", "leitura"),
    "vendas_contatos": (t_contatos_vendas, "vendas", "Contatos das matrículas", "/app/bwipo_comercial", "leitura"),
    "performance_consultor": (t_performance, "performance", "Minha Performance", "/app/minha_performance", "leitura"),
    "metas_consultar": (t_metas, "metas", "Metas do Comercial", None, "leitura"),
    "premiacoes_campanhas": (aia.t_campanhas, "premiacoes", "Campanhas de premiação", "/app/minha_performance", "leitura"),
    "precos_cursos": (aia.t_precos, "precos", "Preços dos cursos", "/app/precos_bwipo", "leitura"),
    "polos_niveis_ciclos": (aia.t_polos_filtros, "polos_cursos", "Filtros do comercial", None, "leitura"),
    "academico_resumo": (aia.t_academico, "academico", "Dashboard Acadêmico", "/app/dashboard", "leitura"),
    "inadimplencia_resumo": (aia.t_inadimplencia, "inadimplencia", "Inadimplência", "/app/inadimplencia", "leitura"),
    "repasse_consultor": (t_repasse, "financeiro", "Repasse", "/app/repasse", "leitura"),
    "inscricoes_resumo": (aia.t_inscricoes, "inscricoes", "Inscrições", "/app/inscricao", "leitura"),
    "chamados_meus": (aia.t_chamados, "chamados", "Meus chamados", "/app/meus_chamados_ti", "leitura"),
    "chamados_fila": (t_chamados_fila, "chamados", "Fila de chamados", "/app/chamados_ti", "leitura"),
    "distribuicao_regras": (t_distribuicao_regras, "distribuicao", "Distribuição Comercial", "/app/dist_comercial", "leitura"),
    "leads_novos": (t_leads_novos, "vendas", "Dashboard (novos leads da home)", "/app/dashboard", "leitura"),
    "sync_status": (t_sync_status, "automacoes", "Sync Bwipo", "/app/bwipo_sync", "leitura"),
    "chamado_abrir": (a_chamado_abrir, "chamados", "Abrir chamado", "/app/solicitacoes_ti", "escrita"),
    "lead_atualizar_bwipo": (a_lead_atualizar, "vendas", "Atualizar lead (mini-sync)", "/app/bwipo_comercial", "escrita"),
    "venda_creditar_consultor": (a_conflito_creditar, "vendas", "Conflitos de venda", "/app/bwipo_comercial", "escrita"),
    "venda_desfazer_decisao": (a_conflito_desfazer, "vendas", "Conflitos de venda", "/app/bwipo_comercial", "escrita"),
    "sync_bwipo_incremental": (a_sync_incremental, "automacoes", "Sync Bwipo", "/app/bwipo_sync", "escrita"),
}
PREVIAS = {
    "venda_creditar_consultor": p_venda,
    "venda_desfazer_decisao": p_venda,
    "lead_atualizar_bwipo": lambda u, a, esc: (p_venda(u, a, esc) if a.get("rgm") else {"antes": {"numero": a.get("numero")},
                                                                                        "estado": {"numero": a.get("numero")}}),
}
# Ferramentas que podem devolver telefone completo (categoria "contato" autorizada pelo serviço).
_COM_CONTATO = {"vendas_contatos"}
_PII_CONTATO = re.compile(r"(telefone|phone|celular|whats|e-?mail|email)", re.I)
_PII_DOC = re.compile(r"(cpf|rg_doc|documento)", re.I)


def _filtrar_pii(nome: str, dados: Any, pii: set[str]) -> Any:
    """Contato só sai quando a ferramenta precisa E o serviço autorizou; documento só mascarado."""
    if nome in _COM_CONTATO and "contato" in pii:
        def limpar(obj):
            if isinstance(obj, dict):
                out = {}
                for k, v in obj.items():
                    if _PII_DOC.search(str(k)):
                        out[k] = mascarar_cpf(v) if isinstance(v, str) and "*" not in v else v
                    else:
                        out[k] = limpar(v)
                return out
            if isinstance(obj, list):
                return [limpar(v) for v in obj]
            return obj
        return sem_segredos(limpar(dados))
    return sem_segredos(aia.sem_pii(dados))


def _executar(nome: str, previa: bool = False):
    claims = _servico()
    if nome not in FERRAMENTAS:
        return jsonify({"error": "Ferramenta desconhecida"}), 404
    func, recurso, fonte, link, tipo = FERRAMENTAS[nome]
    if previa:
        func = PREVIAS.get(nome)
        if func is None:
            return jsonify({"error": "Ferramenta sem prévia"}), 404
    esc = claims.get("escopo") or {}
    if (claims.get("ferramenta") != nome or esc.get("recurso") != recurso
            or esc.get("nivel") not in ("proprio", "equipe", "total")):
        return jsonify({"error": "Sem permissão para esta informação no MCP."}), 403
    if tipo == "escrita" and not previa and claims.get("acao") != "escrita":
        return jsonify({"error": "Escrita sem autorização do serviço."}), 403
    u = aia._usuario(claims["_uid"])
    if not u:
        return jsonify({"error": "Usuário não existe"}), 404
    if u.get("precisa_trocar_senha"):
        return jsonify({"error": "Troque sua senha no painel antes de usar o MCP."}), 403
    args = (request.get_json(silent=True) or {}).get("args") or {}
    if not isinstance(args, dict):
        return jsonify({"error": "Argumentos inválidos"}), 400
    try:
        dados = _filtrar_pii(nome, func(u, args, esc), set(claims.get("pii") or []))
    except aia.Negado as e:
        return jsonify({"error": e.msg}), e.status
    except Exception:  # noqa: BLE001
        logger.exception("mcp: ferramenta %s", nome)
        return jsonify({"error": "Falha ao consultar o painel."}), 500
    vazio = not any(v for v in dados.values()) if isinstance(dados, dict) else not dados
    return jsonify({"dados": dados, "fonte": fonte, "link": link, "vazio": vazio,
                    "escopo": f"{recurso}:{esc.get('nivel')}"})


@mcp_externo_bp.route("/api/mcp/interno/ferramentas/<nome>", methods=["POST"])
def api_mcp_ferramenta(nome: str):
    if nome in FERRAMENTAS and FERRAMENTAS[nome][4] == "escrita":
        return jsonify({"error": "Use a rota de ações."}), 400
    return _executar(nome)


@mcp_externo_bp.route("/api/mcp/interno/acoes/<nome>", methods=["POST"])
def api_mcp_acao(nome: str):
    if nome in FERRAMENTAS and FERRAMENTAS[nome][4] != "escrita":
        return jsonify({"error": "Não é uma ação."}), 400
    return _executar(nome)


@mcp_externo_bp.route("/api/mcp/interno/previas/<nome>", methods=["POST"])
def api_mcp_previa(nome: str):
    return _executar(nome, previa=True)


def catalogo() -> list[dict]:
    """Usado no teste de contrato com o serviço (mesmos nomes, recursos e tipos)."""
    return [{"nome": n, "recurso": v[1], "tipo": v[4], "previa": n in PREVIAS} for n, v in sorted(FERRAMENTAS.items())]
