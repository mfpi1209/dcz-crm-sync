"""MCP externo (08/12/2026) no painel: login/consentimento do OAuth, sessão da gestão, gateway interno,
escopo, ações e feature flag. Sem Postgres: o banco é simulado. O serviço (mcp_service/) tem testes próprios."""
from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
from pathlib import Path
from unittest.mock import patch

import flask
import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import assistente_ia_tokens as tokens  # noqa: E402
import routes.assistente_ia as aia  # noqa: E402
import routes.mcp_externo as mcp  # noqa: E402

GATEWAY = "g" * 40
PAINEL = "p" * 40
PUBLICA = "https://mcp.eduit.teste"
CONTRATO = RAIZ / "mcp_service" / "tests" / "fixtures" / "contrato_painel.json"

USUARIOS = {
    1: {"id": 1, "username": "admin@eduit.com.br", "role": "admin", "categoria": "TI", "kommo_user_id": None,
        "precisa_trocar_senha": False},
    10: {"id": 10, "username": "ana@eduit.com.br", "role": "viewer", "categoria": "Comercial", "kommo_user_id": 110,
         "precisa_trocar_senha": False},
    11: {"id": 11, "username": "bia@eduit.com.br", "role": "viewer", "categoria": "Comercial", "kommo_user_id": 111,
         "precisa_trocar_senha": True},
}
RANKING = {
    "ok": True, "kpis": {"matriculas": 2},
    "ranking": [{"agente": "Bia", "user_id": 111, "matriculas": 1}, {"agente": "Ana", "user_id": 110, "matriculas": 1}],
    "linhas": [
        {"rgm": "50000001", "nome": "Aluno 1", "agente": "Ana", "situacao": "EM CURSO", "cpf": "123", "senha": "x"},
        {"rgm": "50000002", "nome": "Aluno 2", "agente": "Bia", "situacao": "TRANSFERIDO", "telefone": "999"},
    ],
}


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("MCP_ENABLED", "1")
    monkeypatch.setenv("MCP_GATEWAY_SECRET", GATEWAY)
    monkeypatch.setenv("MCP_PANEL_TOKEN_SECRET", PAINEL)
    monkeypatch.setenv("MCP_PUBLIC_URL", PUBLICA)
    mcp._TENTATIVAS.clear()


def _app():
    app = flask.Flask(__name__, template_folder=str(RAIZ / "templates"))
    app.secret_key = "t"
    app.register_blueprint(mcp.mcp_externo_bp)
    gravado = {}

    @app.route("/api/bwipo/painel")
    def fake_painel():
        return flask.jsonify(RANKING)

    @app.route("/api/bwipo/painel/contatos", methods=["POST"])
    def fake_contatos():
        rgms = (flask.request.get_json() or {}).get("rgms") or []
        return flask.jsonify({"ok": True, "contatos": {r: {"cpf": "12345678901", "telefone": "11987654321"} for r in rgms}})

    @app.route("/api/solicitacoes_ti/submit", methods=["POST"])
    def fake_submit():
        gravado["chamado"] = (flask.session.get("user_id"), flask.request.get_json())
        return flask.jsonify({"ok": True, "id": 7, "protocolo": "TI-0007"})

    app.gravado = gravado
    return app


def _gw(uid, ferramenta=None, escopo=None, acao="leitura", pii=None, segredo=GATEWAY, aud=mcp.AUD_GATEWAY):
    claims = {"sub": str(uid), "acao": acao}
    if ferramenta:
        claims["ferramenta"] = ferramenta
    if escopo:
        claims["escopo"] = escopo
    if pii is not None:
        claims["pii"] = pii
    return {"Authorization": "Bearer " + tokens.assinar(claims, segredo, aud=aud, iss=mcp.ISS_MCP, vida_s=60)}


def _pedido(retorno=f"{PUBLICA}/oauth/retorno", segredo=GATEWAY) -> str:
    return tokens.assinar({"req": "R1", "cliente": "Claude", "plataforma": "claude",
                           "redirect_uri": "https://claude.ai/api/mcp/auth_callback",
                           "escopos": ["painel.leitura"], "retorno": retorno}, segredo,
                          aud=mcp.AUD_PEDIDO, iss=mcp.ISS_MCP, vida_s=600)


# ── tokens: o painel e o serviço se entendem ─────────────────────────────
def test_tokens_cruzados_com_o_servico():
    spec = importlib.util.spec_from_file_location("tok_mcp", RAIZ / "mcp_service" / "app" / "tokens.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert (mod.AUD_GATEWAY, mod.AUD_PEDIDO, mod.AUD_LOGIN, mod.AUD_ADMIN) == \
        (mcp.AUD_GATEWAY, mcp.AUD_PEDIDO, mcp.AUD_LOGIN, mcp.AUD_ADMIN)
    t = tokens.assinar({"sub": "10"}, PAINEL, aud=mcp.AUD_LOGIN, iss=mcp.ISS_PAINEL, vida_s=120)
    assert mod.verificar(t, PAINEL, aud=mod.AUD_LOGIN, iss=mod.ISS_PAINEL)["sub"] == "10"
    t2 = mod.assinar({"sub": "10"}, GATEWAY, aud=mod.AUD_GATEWAY, iss=mod.ISS_MCP, vida_s=60)
    assert tokens.verificar(t2, GATEWAY, aud=mcp.AUD_GATEWAY, iss=mcp.ISS_MCP)["sub"] == "10"


def test_contrato_com_o_servico():
    """Os nomes, recursos e tipos das ferramentas do gateway batem com o catálogo do serviço."""
    atual = mcp.catalogo()
    if os.environ.get("ATUALIZAR_CONTRATO") == "1":
        CONTRATO.parent.mkdir(parents=True, exist_ok=True)
        CONTRATO.write_text(json.dumps(atual, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    assert json.loads(CONTRATO.read_text(encoding="utf-8")) == atual


# ── login e consentimento do OAuth ───────────────────────────────────────
def test_autorizar_desligado_ou_pedido_invalido(env, monkeypatch):
    cli = _app().test_client()
    assert cli.get("/mcp/autorizar?pedido=" + _pedido(segredo="z" * 40)).status_code == 400
    assert cli.get("/mcp/autorizar?pedido=" + _pedido(retorno="https://evil.com/oauth/retorno")).status_code == 400
    monkeypatch.setenv("MCP_ENABLED", "0")
    assert cli.get("/mcp/autorizar?pedido=" + _pedido()).status_code == 404


def _nonce(html: str) -> str:
    return re.search(r'name="nonce" value="([^"]+)"', html).group(1)


def test_autorizar_sem_sessao_pede_login_e_senha(env):
    cli = _app().test_client()
    r = cli.get("/mcp/autorizar?pedido=" + _pedido())
    html = r.get_data(as_text=True)
    assert r.status_code == 200 and "Claude" in html and 'name="username"' in html
    assert r.headers["X-Frame-Options"] == "DENY" and r.headers["Cache-Control"] == "no-store"
    assert "frame-ancestors 'none'" in r.headers["Content-Security-Policy"]
    with patch("routes.auth._db_auth", return_value=None):
        r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "username": "ana", "password": "x"})
    assert r.status_code == 401
    html = r.get_data(as_text=True)
    with patch("routes.auth._db_auth", return_value={"id": 10, "username": "ana", "role": "viewer"}), \
            patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "username": "ana", "password": "ok"})
    html = r.get_data(as_text=True)
    assert r.status_code == 200 and f'action="{PUBLICA}/oauth/retorno"' in html
    assert r.headers["Cache-Control"] == "no-store"
    at = re.search(r'name="atestado" value="([^"]+)"', html).group(1)
    c = tokens.verificar(at, PAINEL, aud=mcp.AUD_LOGIN, iss=mcp.ISS_PAINEL)
    assert c["sub"] == "10" and c["req"] == "R1" and c["exp"] - c["iat"] == 120
    assert "ok" not in json.dumps(c)  # a senha nunca vai no atestado


def test_autorizar_nonce_obrigatorio(env):
    cli = _app().test_client()
    r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": "falso", "username": "ana", "password": "ok"})
    assert r.status_code == 400


def test_autorizar_bloqueia_forca_bruta(env):
    cli = _app().test_client()
    with patch("routes.auth._db_auth", return_value=None):
        for _ in range(5):
            html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
            cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "username": "ana", "password": "x"})
    html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    with patch("routes.auth._db_auth", return_value={"id": 10, "username": "ana", "role": "viewer"}):
        r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "username": "ana", "password": "ok"})
    assert r.status_code == 429


def test_autorizar_com_sessao_confere_que_a_senha_e_do_usuario_logado(env):
    cli = _app().test_client()
    with cli.session_transaction() as s:
        s.update(authenticated=True, user_id=10, username="ana", role="viewer")
    html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    assert "Entrando como" in html and 'name="username"' not in html
    with patch("routes.auth._db_auth", return_value={"id": 1, "username": "admin", "role": "admin"}):
        r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "password": "da-outra-pessoa"})
    assert r.status_code == 401


def test_autorizar_recusa_entrar_como_emergencia_e_troca_de_senha(env):
    cli = _app().test_client()
    with cli.session_transaction() as s:
        s.update(authenticated=True, user_id=10, username="ana", role="viewer",
                 admin_original={"user_id": 1, "username": "admin", "role": "admin"})
    html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    assert "Entrar como" in html  # aviso; e a sessão não é usada: pede login
    assert 'name="username"' in html
    with cli.session_transaction() as s:
        s.clear()
        s.update(authenticated=True, user_id=0, username="emergencia", role="admin")
    html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    assert "emergência" in html
    cli2 = _app().test_client()
    html = cli2.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    with patch("routes.auth._db_auth", return_value={"id": 11, "username": "bia", "role": "viewer"}), \
            patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        r = cli2.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "username": "bia", "password": "ok"})
    assert r.status_code == 403 and "Troque sua senha" in r.get_data(as_text=True)


def test_autorizar_negar(env):
    cli = _app().test_client()
    html = cli.get("/mcp/autorizar?pedido=" + _pedido()).get_data(as_text=True)
    r = cli.post("/mcp/autorizar", data={"pedido": _pedido(), "nonce": _nonce(html), "acao": "negar"})
    at = re.search(r'name="atestado" value="([^"]+)"', r.get_data(as_text=True)).group(1)
    assert tokens.verificar(at, PAINEL, aud=mcp.AUD_LOGIN, iss=mcp.ISS_PAINEL)["negado"] is True


# ── sessão da gestão ─────────────────────────────────────────────────────
def test_sessao_da_gestao(env):
    cli = _app().test_client()
    assert cli.get("/api/mcp/sessao").status_code == 401
    with cli.session_transaction() as s:
        s.update(authenticated=True, user_id=10, username="ana", role="viewer")
    d = cli.get("/api/mcp/sessao").get_json()
    assert d["url"] == PUBLICA and d["mcp_url"] == f"{PUBLICA}/mcp"
    assert tokens.verificar(d["token"], PAINEL, aud=mcp.AUD_ADMIN, iss=mcp.ISS_PAINEL)["sub"] == "10"
    with cli.session_transaction() as s:
        s["admin_original"] = {"user_id": 1}
    assert cli.get("/api/mcp/sessao").status_code == 403
    with cli.session_transaction() as s:
        s.clear()
        s.update(authenticated=True, user_id=0, username="emergencia", role="admin")
    assert cli.get("/api/mcp/sessao").status_code == 403


# ── gateway ──────────────────────────────────────────────────────────────
def test_gateway_sem_token_desligado_ou_token_de_outra_audiencia(env, monkeypatch):
    cli = _app().test_client()
    assert cli.get("/api/mcp/interno/identidade").status_code == 403
    assert cli.get("/api/mcp/interno/identidade", headers=_gw(10, aud=mcp.AUD_PEDIDO)).status_code == 403
    # o token do gateway do Assistente IA não serve aqui (outra audiência e outro segredo)
    tok = tokens.assinar({"sub": "10"}, GATEWAY, aud=tokens.AUD_GATEWAY, iss="dcz-ai", vida_s=60)
    assert cli.get("/api/mcp/interno/identidade", headers={"Authorization": f"Bearer {tok}"}).status_code == 403
    monkeypatch.setenv("MCP_ENABLED", "0")
    assert cli.get("/api/mcp/interno/identidade", headers=_gw(10)).status_code == 404


def test_gateway_aplica_escopo_e_tira_pii_e_segredos(env):
    cli = _app().test_client()
    esc = {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [110]}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        r = cli.post("/api/mcp/interno/ferramentas/vendas_matriculas", headers=_gw(10, "vendas_matriculas", esc),
                     json={"args": {"dt_ini": "2026-10-01", "dt_fim": "2026-10-18"}})
    d = r.get_json()
    assert r.status_code == 200 and [m["rgm"] for m in d["dados"]["matriculas"]] == ["50000001"]
    texto = json.dumps(d)
    assert "cpf" not in texto and "senha" not in texto
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        r = cli.post("/api/mcp/interno/ferramentas/vendas_evasao", headers=_gw(1, "vendas_evasao",
                     {"recurso": "vendas", "nivel": "total"}), json={"args": {}})
    assert [m["rgm"] for m in r.get_json()["dados"]["matriculas"]] == ["50000002"]


def test_gateway_confere_ferramenta_recurso_e_nivel_do_token(env):
    cli = _app().test_client()
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        # token para outra ferramenta
        r = cli.post("/api/mcp/interno/ferramentas/vendas_matriculas", headers=_gw(10, "precos_cursos",
                     {"recurso": "vendas", "nivel": "total"}), json={"args": {}})
        assert r.status_code == 403
        # recurso errado
        r = cli.post("/api/mcp/interno/ferramentas/vendas_matriculas", headers=_gw(10, "vendas_matriculas",
                     {"recurso": "precos", "nivel": "total"}), json={"args": {}})
        assert r.status_code == 403
        r = cli.post("/api/mcp/interno/ferramentas/vendas_matriculas", headers=_gw(10, "vendas_matriculas",
                     {"recurso": "vendas", "nivel": "bloqueado"}), json={"args": {}})
        assert r.status_code == 403
        # troca de senha pendente
        r = cli.post("/api/mcp/interno/ferramentas/vendas_matriculas", headers=_gw(11, "vendas_matriculas",
                     {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [111]}), json={"args": {}})
        assert r.status_code == 403


def test_gateway_agregado_exige_total(env):
    cli = _app().test_client()
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        r = cli.post("/api/mcp/interno/ferramentas/academico_resumo", headers=_gw(10, "academico_resumo",
                     {"recurso": "academico", "nivel": "proprio", "kommo_uids": [110]}), json={"args": {}})
    assert r.status_code == 403


def test_contatos_so_do_escopo_e_cpf_mascarado(env):
    cli = _app().test_client()
    esc = {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [110]}
    args = {"args": {"dt_ini": "2026-10-01", "dt_fim": "2026-10-18", "rgms": ["50000001", "50000002"]}}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        sem = cli.post("/api/mcp/interno/ferramentas/vendas_contatos", headers=_gw(10, "vendas_contatos", esc, pii=[]),
                       json=args).get_json()
        com = cli.post("/api/mcp/interno/ferramentas/vendas_contatos", headers=_gw(10, "vendas_contatos", esc,
                       pii=["contato"]), json=args).get_json()
    assert list(sem["dados"]["contatos"]) == ["50000001"] and sem["dados"]["fora_do_escopo_ou_periodo"] == ["50000002"]
    assert "telefone" not in sem["dados"]["contatos"]["50000001"]  # sem autorização do serviço: sai
    assert com["dados"]["contatos"]["50000001"]["telefone"] == "11987654321"
    assert com["dados"]["contatos"]["50000001"]["cpf"] == "***.456.789-**"


def test_acao_so_com_autorizacao_de_escrita(env):
    app = _app()
    cli = app.test_client()
    esc = {"recurso": "chamados", "nivel": "proprio"}
    corpo = {"args": {"setor": "Comercial", "categoria": "Acesso", "titulo": "Sem acesso", "descricao": "Não entro no CRM."}}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        assert cli.post("/api/mcp/interno/ferramentas/chamado_abrir", headers=_gw(10, "chamado_abrir", esc, "escrita"),
                        json=corpo).status_code == 400  # escrita não passa pela rota de leitura
        assert cli.post("/api/mcp/interno/acoes/chamado_abrir", headers=_gw(10, "chamado_abrir", esc, "leitura"),
                        json=corpo).status_code == 403
        r = cli.post("/api/mcp/interno/acoes/chamado_abrir", headers=_gw(10, "chamado_abrir", esc, "escrita"), json=corpo)
    assert r.status_code == 200 and r.get_json()["dados"]["protocolo"] == "TI-0007"
    uid, enviado = app.gravado["chamado"]
    assert uid == 10 and enviado["solicitante"] and enviado["departamento"] == "TI"


def test_rotas_do_gateway_passam_no_guarda_de_permissao():
    """O teste de rotas exige checagem própria: o gateway confere o token com abort(403)."""
    texto = (RAIZ / "routes" / "mcp_externo.py").read_text(encoding="utf-8")
    assert "abort(403)" in texto and "abort(404)" in texto

def test_repasse_sem_taxa_para_quem_nao_e_admin(env):
    cli = _app().test_client()
    dados = {"taxa_pct": 10, "alunos": [{"rgm": "1", "repasse": 50.0}], "repasse_total": 50.0}
    esc = {"recurso": "financeiro", "nivel": "proprio", "kommo_uids": [110]}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "t_repasse", side_effect=lambda *_: dict(dados)):
        r = cli.post("/api/mcp/interno/ferramentas/repasse_consultor", headers=_gw(10, "repasse_consultor", esc),
                     json={"args": {}}).get_json()
        assert "taxa_pct" not in r["dados"] and "taxa_de_repasse_percentual" not in r["dados"]
        assert r["dados"]["repasse_total_em_reais"] == 50.0 and r["dados"]["alunos"][0]["repasse_em_reais"] == 50.0
        r = cli.post("/api/mcp/interno/ferramentas/repasse_consultor", headers=_gw(1, "repasse_consultor",
                     {"recurso": "financeiro", "nivel": "total"}), json={"args": {}}).get_json()
        assert r["dados"]["taxa_de_repasse_percentual"] == 10


def test_limite_de_tentativas_usa_o_ip_do_proxy(env):
    with _app().test_request_context("/mcp/autorizar", headers={"X-Forwarded-For": "1.2.3.4, 10.0.0.9"}):
        a = mcp._chave_tentativa("ana")
    with _app().test_request_context("/mcp/autorizar", headers={"X-Forwarded-For": "9.9.9.9, 10.0.0.9"}):
        b = mcp._chave_tentativa("ana")
    assert a == b  # o primeiro item é do cliente (forjável); vale o último, que o proxy acrescentou

def test_polos_vem_do_painel_bwipo(env):
    """09/12: /api/comercial-rgm/filters lê polos do dashboard antigo (vazio); o MCP usa os do painel Bwipo."""
    app = _app()

    @app.route("/api/comercial-rgm/filters")
    def fake_filters():
        return flask.jsonify({"ok": True, "polos": [], "niveis": ["GRADUAÇÃO", "PÓS"], "ciclos": ["2026/1"]})

    cli = app.test_client()
    esc = {"recurso": "polos_cursos", "nivel": "total"}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "_polos_do_painel_bwipo", return_value=["POLO CENTRO", "POLO SUL"]):
        d = cli.post("/api/mcp/interno/ferramentas/polos_niveis_ciclos", headers=_gw(10, "polos_niveis_ciclos", esc),
                     json={"args": {}}).get_json()["dados"]
    assert d["polos"] == ["POLO CENTRO", "POLO SUL"] and d["niveis"] == ["GRADUAÇÃO", "PÓS"]
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "_polos_do_painel_bwipo", side_effect=RuntimeError("banco fora")):
        d = cli.post("/api/mcp/interno/ferramentas/polos_niveis_ciclos", headers=_gw(10, "polos_niveis_ciclos", esc),
                     json={"args": {}}).get_json()["dados"]
    assert d["polos"] == [] and d["ciclos"] == ["2026/1"]  # sem o Bwipo, fica o que a rota trouxe

def test_resumo_de_vendas_com_nomes_claros_e_legenda(env):
    """09/12: o ChatGPT leu `aberto` como matrículas e `perdido` como dinheiro; o MCP passa a dar nomes claros."""
    cli = _app().test_client()
    bruto = {"periodo": ["2026-12-01", "2026-12-08"],
             "kpis": {"matriculas": 345, "em_curso": 334, "evasao": 15, "aberto": 2856, "perdido": 104, "media": 47.7,
                      "dias": 7, "ticket": 199.9, "sem_data": 0},
             "ranking": [{"agente": "Ana", "matriculas": 10, "aberto": 50, "perdido": 3, "conv": 4.2, "pos": 1,
                          "posicao": 1}],
             "polos": [{"polo": "Vila Mariana", "total": 9}], "por_dia": [{"dia": "2026-12-01", "total": 40}]}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "t_vendas_resumo", return_value=bruto):
        d = cli.post("/api/mcp/interno/ferramentas/vendas_resumo", headers=_gw(1, "vendas_resumo",
                     {"recurso": "vendas", "nivel": "total"}), json={"args": {}}).get_json()["dados"]
    ind = d["indicadores"]
    assert ind["negocios_em_aberto_na_carteira"] == 2856 and ind["negocios_perdidos_na_carteira"] == 104
    assert ind["matriculas_no_periodo"] == 345 and ind["valor_medio_do_negocio_em_reais"] == 199.9
    assert "aberto" not in ind and "perdido" not in ind and "sem_data" not in ind and "kpis" not in d
    assert d["ranking"][0]["conversao_percentual"] == 4.2 and d["ranking"][0]["consultor"] == "Ana"
    assert d["matriculas_por_polo"] and d["matriculas_por_dia"]
    assert "não são matrículas" in d["legenda"]["negocios_em_aberto_na_carteira"]
    assert "dinheiro" in d["legenda"]["negocios_perdidos_na_carteira"]

def test_premiacao_com_unidade_no_nome(env):
    """09/12: R$ e quantidades da premiação precisam ser inconfundíveis para o modelo externo."""
    cli = _app().test_client()
    bruto = {"agent_name": "Ana", "total_matriculas": 42, "tier": "intermediaria", "pct": 33.6, "pace_atual": 5.2,
             "projecao": 120, "metas": {"meta": 125},
             "hoje": {"meta": 6, "realizadas": 3, "bonus_fixo": 50.0, "bonus_extra": 0},
             "tier_progress": [{"tier": "meta", "target": 125, "pct": 34, "atingido": False, "valor_por_mat": 10.0,
                                "ganho": 420.0}],
             "premiacao": {"tier_bonus": 336.0, "daily_bonus": 150.0, "daily_dias_batidos": 3, "receb_bonus": 20.0,
                           "receb_total_valor": 4000.0, "total": 506.0,
                           "daily_breakdown": [{"data": "2026-12-01", "realizadas": 7, "meta": 6, "bonus_fixo": 50.0,
                                                "total": 50.0}],
                           "desbloqueie": [{"tier": "meta", "target": 125, "falta": 83, "ganho_adicional": 84.0}]},
             "matriculas": [], "matriculas_total": 42}
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "t_performance", return_value=bruto):
        d = cli.post("/api/mcp/interno/ferramentas/performance_consultor", headers=_gw(10, "performance_consultor",
                     {"recurso": "performance", "nivel": "proprio", "kommo_uids": [110]}), json={"args": {}}).get_json()["dados"]
    p = d["premiacao"]
    assert p["premiacao_total_acumulada_em_reais"] == 506.0 and p["bonus_pix_diario_em_reais"] == 150.0
    assert p["valor_recebido_dos_alunos_em_reais"] == 4000.0 and p["dias_meta_diaria_batida_dias"] == 3
    assert p["pix_diario_por_dia"][0]["matriculas_no_dia"] == 7 and p["pix_diario_por_dia"][0]["total_do_dia_em_reais"] == 50.0
    assert p["proximas_faixas"][0]["faltam_matriculas"] == 83 and p["proximas_faixas"][0]["ganho_adicional_em_reais"] == 84.0
    assert d["matriculas_que_contam_na_campanha"] == 42 and d["meta_atingida_percentual"] == 33.6
    assert d["hoje"]["bonus_pix_hoje_em_reais"] == 50.0 and d["hoje"]["matriculas_hoje"] == 3
    assert d["faixas"][0]["ganho_na_faixa_em_reais"] == 420.0 and d["faixas"][0]["alvo_matriculas"] == 125
    texto = json.dumps(d)
    for curto in ('"total":', '"ganho":', '"tier_bonus"', '"daily_bonus"', '"receb_bonus"', '"valor_por_mat"'):
        assert curto not in texto, curto
    assert "R$" in d["legenda"]["premiacao_total_acumulada_em_reais"]


def test_leads_novos_reaproveita_a_home(env):
    app = _app()

    @app.route("/api/kommo/new-leads-today")
    def fake_hoje():
        return flask.jsonify({"ok": True, "count": 465, "source": "db", "cached": True})

    @app.route("/api/kommo/yesterday-summary")
    def fake_ontem():
        return flask.jsonify({"ok": True, "data": {"date": "2026-12-08", "vendas": 31, "leads": 610, "leads_prev": 580,
                                                   "leads_delta_pct": 5.2}})

    cli = app.test_client()
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        d = cli.post("/api/mcp/interno/ferramentas/leads_novos", headers=_gw(1, "leads_novos",
                     {"recurso": "vendas", "nivel": "total"}), json={"args": {}}).get_json()["dados"]
        negado = cli.post("/api/mcp/interno/ferramentas/leads_novos", headers=_gw(10, "leads_novos",
                          {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [110]}), json={"args": {}})
    assert d["novos_leads_hoje_qtd"] == 465 and d["novos_leads_ontem_qtd"] == 610
    assert d["negocios_ganhos_ontem_no_bwipo_qtd"] == 31 and "Não são matrículas" in d["legenda"]["negocios_ganhos_ontem_no_bwipo_qtd"]
    assert negado.status_code == 403  # número da empresa: só com acesso total


def test_metas_avisam_que_sao_quantidades(env):
    cli = _app().test_client()
    with patch.object(aia, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(aia, "t_metas", return_value={"metas": [{"user_name": "Ana", "meta": 125}]}):
        d = cli.post("/api/mcp/interno/ferramentas/metas_consultar", headers=_gw(1, "metas_consultar",
                     {"recurso": "metas", "nivel": "total"}), json={"args": {}}).get_json()["dados"]
    assert d["metas"][0]["meta"] == 125 and "Não são valores em R$" in next(iter(d["legenda"].values()))

def test_lista_de_matriculas_filtra_por_tipo_com_total_exato(env):
    """Novas matrículas de um mês: o MCP usa a coluna tipo do painel e devolve o total em paginacao.total."""
    linhas = [{"rgm": f"5000{i:04d}", "agente": "Ana", "situacao": "EM CURSO",
               "tipo": "NOVA MATRICULA" if i % 3 else "RECOMPRA"} for i in range(1, 121)]
    with patch.object(aia, "_vendas", return_value=({"linhas": linhas}, [], [])):
        d = aia.t_vendas_matriculas({"id": 1}, {"tipo": "nova matrícula"}, {"nivel": "total"})
    assert d["paginacao"]["total"] == 80 and len(d["matriculas"]) == 50
    assert {m["tipo"] for m in d["matriculas"]} == {"NOVA MATRICULA"}
