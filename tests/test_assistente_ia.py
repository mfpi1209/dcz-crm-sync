"""Assistente IA (30/11/2026): sessão do navegador, gateway interno, escopo e feature flag no painel.

Sem Postgres: o banco é simulado. O serviço em si (ai_service/) tem testes próprios.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from unittest.mock import patch

import flask
import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

import assistente_ia_tokens as tokens  # noqa: E402
import navegacao  # noqa: E402
import routes.assistente_ia as ai  # noqa: E402

TOKEN = "t" * 40
GATEWAY = "g" * 40


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "1")
    monkeypatch.setenv("ASSISTENTE_IA_TOKEN_SECRET", TOKEN)
    monkeypatch.setenv("ASSISTENTE_IA_GATEWAY_SECRET", GATEWAY)


USUARIOS = {
    1: {"id": 1, "username": "admin@eduit.com.br", "role": "admin", "categoria": "", "kommo_user_id": None},
    10: {"id": 10, "username": "ana@eduit.com.br", "role": "viewer", "categoria": "Comercial", "kommo_user_id": 110},
    11: {"id": 11, "username": "bia@eduit.com.br", "role": "viewer", "categoria": "Comercial", "kommo_user_id": 111},
}

RANKING = {
    "ok": True, "kpis": {"matriculas": 30},
    "ranking": [
        {"agente": "Bia", "user_id": 111, "matriculas": 20, "evasao": 1, "pos": 2, "aberto": 5, "perdido": 1},
        {"agente": "Ana", "user_id": 110, "matriculas": 10, "evasao": 0, "pos": 1, "aberto": 3, "perdido": 2},
    ],
    "linhas": [
        {"rgm": "50000001", "nome": "Aluno 1", "agente": "Ana", "situacao": "EM CURSO", "cpf": "123"},
        {"rgm": "50000002", "nome": "Aluno 2", "agente": "Bia", "situacao": "EM CURSO", "telefone": "999"},
    ],
}


def _app():
    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(ai.assistente_ia_bp)

    @app.route("/api/bwipo/painel")
    def fake_painel():
        if flask.session.get("user_id") not in (1, 10, 11):
            return flask.jsonify({"error": "x"}), 401
        if flask.session.get("role") != "admin" and flask.session.get("user_id") == 10:
            return flask.jsonify({"ok": False, "error": "Sem permissão para esta ação."}), 403
        return flask.jsonify(RANKING)

    @app.route("/api/minha-performance/insights")
    def fake_insights():
        return flask.jsonify({"agent_name": f"uid {flask.request.args.get('kommo_uid')} visto por "
                                            f"{flask.session.get('user_id')}", "total_matriculas": 7,
                              "matriculas": [{"rgm": "1", "nome": "A", "cpf": "x"}]})

    @app.route("/api/comercial-rgm/metas")
    def fake_metas():
        return flask.jsonify({"metas": [{"user_id": 110, "user_name": "Ana", "meta": 10},
                                        {"user_id": 111, "user_name": "Bia", "meta": 12}]})
    return app


def _gw(uid: int, escopo: dict | None = None, segredo: str = GATEWAY, aud=tokens.AUD_GATEWAY) -> dict:
    claims = {"sub": str(uid)}
    if escopo:
        claims["escopo"] = escopo
    return {"Authorization": "Bearer " + tokens.assinar(claims, segredo, aud=aud, iss="dcz-ai", vida_s=60)}


# ── tokens ───────────────────────────────────────────────────────────────
def test_token_do_painel_e_igual_ao_do_servico():
    """As duas cópias do módulo precisam se entender (o serviço verifica o que o painel assina)."""
    spec = importlib.util.spec_from_file_location("tok_servico", RAIZ / "ai_service" / "app" / "security" / "tokens.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    t = tokens.assinar({"sub": "10"}, TOKEN, aud=tokens.AUD_SERVICO, iss="painel", vida_s=300)
    assert mod.verificar(t, TOKEN, aud=mod.AUD_SERVICO, iss="painel")["sub"] == "10"
    t2 = mod.assinar({"sub": "10"}, GATEWAY, aud=mod.AUD_GATEWAY, iss="dcz-ai", vida_s=60)
    assert tokens.verificar(t2, GATEWAY, aud=tokens.AUD_GATEWAY, iss="dcz-ai")["sub"] == "10"


def test_token_recusa_audiencia_algoritmo_e_vencido():
    t = tokens.assinar({"sub": "1"}, TOKEN, aud=tokens.AUD_SERVICO, iss="painel", vida_s=60)
    with pytest.raises(tokens.TokenInvalido):
        tokens.verificar(t, TOKEN, aud=tokens.AUD_GATEWAY)
    with pytest.raises(tokens.TokenInvalido):
        tokens.verificar(t, "z" * 40, aud=tokens.AUD_SERVICO)
    cab, corpo, sig = t.split(".")
    nenhum = tokens._b64(b'{"alg":"none","typ":"JWT"}')
    with pytest.raises(tokens.TokenInvalido):
        tokens.verificar(f"{nenhum}.{corpo}.", TOKEN, aud=tokens.AUD_SERVICO)
    vencido = tokens.assinar({"sub": "1"}, TOKEN, aud=tokens.AUD_SERVICO, iss="painel", vida_s=-120)
    with pytest.raises(tokens.TokenInvalido):
        tokens.verificar(vencido, TOKEN, aud=tokens.AUD_SERVICO)
    with pytest.raises(tokens.TokenInvalido):  # vida longa demais
        tokens.verificar(tokens.assinar({"sub": "1"}, TOKEN, aud=tokens.AUD_SERVICO, iss="painel", vida_s=3600),
                         TOKEN, aud=tokens.AUD_SERVICO)


# ── feature flag e menu ──────────────────────────────────────────────────
def test_flag_desligada_esconde_do_menu_ate_do_admin(monkeypatch):
    monkeypatch.delenv("ASSISTENTE_IA_ENABLED", raising=False)
    assert not navegacao.Menu("admin", set(), "", "a").pode("assistente_ia")
    assert not navegacao.Menu("viewer", {"assistente_ia"}, "Comercial", "a").pode("assistente_ia")


def test_flag_ligada_segue_a_permissao_da_pagina(monkeypatch):
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "1")
    assert navegacao.Menu("admin", set(), "", "a").pode("assistente_ia")
    assert navegacao.Menu("viewer", {"assistente_ia"}, "Comercial", "a").pode("assistente_ia")
    assert not navegacao.Menu("viewer", {"minha_performance"}, "Comercial", "a").pode("assistente_ia")
    assert navegacao.Menu("viewer", {"assistente_ia"}, "", "a").secoes()["ferramentas"]


# ── sessão do navegador ──────────────────────────────────────────────────
def _cli_sessao(uid, role="viewer", tem_pagina=True):
    app = _app()
    cli = app.test_client()
    with cli.session_transaction() as s:
        s.update(authenticated=True, user_id=uid, role=role, username="x")
    return cli, patch("permissoes.tem_alguma_pagina", return_value=tem_pagina or role == "admin")


def test_sessao_emite_token_curto(env):
    cli, p = _cli_sessao(10)
    with p:
        r = cli.get("/api/assistente/sessao")
    assert r.status_code == 200
    d = r.get_json()
    assert d["ativo"] and d["url"] == "/ai" and d["expira_em_s"] == 300
    claims = tokens.verificar(d["token"], TOKEN, aud=tokens.AUD_SERVICO, iss="painel")
    assert claims["sub"] == "10" and claims["exp"] - claims["iat"] == 300


def test_sessao_sem_pagina_flag_ou_segredo(env, monkeypatch):
    cli, p = _cli_sessao(10, tem_pagina=False)
    with p:
        assert cli.get("/api/assistente/sessao").status_code == 403
    cli, p = _cli_sessao(10)
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "0")
    with p:
        assert cli.get("/api/assistente/sessao").status_code == 404
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "1")
    monkeypatch.setenv("ASSISTENTE_IA_TOKEN_SECRET", "curta")
    with p:
        assert cli.get("/api/assistente/sessao").status_code == 503


def test_sessao_login_de_emergencia_nao_usa(env):
    cli, p = _cli_sessao(0, role="admin")
    with p:
        assert cli.get("/api/assistente/sessao").status_code == 403


def test_sessao_entrar_como_vai_no_token(env):
    cli, p = _cli_sessao(10)
    with cli.session_transaction() as s:
        s["admin_original"] = {"user_id": 1, "username": "admin", "role": "admin"}
    with p:
        d = cli.get("/api/assistente/sessao").get_json()
    assert tokens.verificar(d["token"], TOKEN, aud=tokens.AUD_SERVICO)["adm"] == 1


# ── gateway: autenticação ────────────────────────────────────────────────
def test_gateway_sem_token_ou_token_errado(env):
    cli = _app().test_client()
    assert cli.get("/api/assistente/interno/identidade").status_code == 403
    assert cli.get("/api/assistente/interno/identidade", headers=_gw(10, segredo="z" * 40)).status_code == 403
    # token do navegador (outra audiência) não serve no gateway
    tok = tokens.assinar({"sub": "10"}, GATEWAY, aud=tokens.AUD_SERVICO, iss="dcz-ai", vida_s=60)
    assert cli.get("/api/assistente/interno/identidade", headers={"Authorization": f"Bearer {tok}"}).status_code == 403


def test_gateway_desligado_responde_404(env, monkeypatch):
    monkeypatch.setenv("ASSISTENTE_IA_ENABLED", "0")
    cli = _app().test_client()
    assert cli.get("/api/assistente/interno/identidade", headers=_gw(10)).status_code == 404


def test_require_auth_libera_so_o_prefixo_do_gateway():
    src = (RAIZ / "routes" / "auth.py").read_text(encoding="utf-8")
    assert 'request.path.startswith("/api/assistente/interno/")' in src
    assert 'startswith("/api/assistente/")' not in src.replace('startswith("/api/assistente/interno/")', "")


# ── gateway: ferramentas e escopo ────────────────────────────────────────
def _ferr(cli, uid, nome, args, escopo):
    with patch.object(ai, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        return cli.post(f"/api/assistente/interno/ferramentas/{nome}", json={"args": args}, headers=_gw(uid, escopo))


def test_ferramenta_exige_escopo_do_recurso_certo(env):
    cli = _app().test_client()
    r = _ferr(cli, 1, "painel_vendas_resumo", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
              {"recurso": "performance", "nivel": "total"})
    assert r.status_code == 403
    r = _ferr(cli, 1, "painel_vendas_resumo", {}, {"recurso": "vendas", "nivel": "bloqueado"})
    assert r.status_code == 403
    assert _ferr(cli, 1, "nao_existe", {}, {"recurso": "vendas", "nivel": "total"}).status_code == 404


def test_vendas_total_x_proprio_e_sem_pii(env):
    cli = _app().test_client()
    total = _ferr(cli, 1, "painel_vendas_matriculas", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
                  {"recurso": "vendas", "nivel": "total"}).get_json()
    assert {m["rgm"] for m in total["dados"]["matriculas"]} == {"50000001", "50000002"}
    assert "cpf" not in str(total) and "telefone" not in str(total)
    # usuário 11 (Bia), nível próprio: só as dela
    proprio = _ferr(cli, 11, "painel_vendas_matriculas", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
                    {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [111]}).get_json()
    assert [m["rgm"] for m in proprio["dados"]["matriculas"]] == ["50000002"]
    resumo = _ferr(cli, 11, "painel_vendas_resumo", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
                   {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [111]}).get_json()["dados"]
    assert [c["agente"] for c in resumo["consultores"]] == ["Bia"]
    assert "kpis" not in resumo  # total da empresa não vaza para quem não tem acesso total


def test_permissao_do_painel_continua_valendo(env):
    """O gateway roda a rota original com a sessão do usuário: sem a página no painel, 403."""
    cli = _app().test_client()
    r = _ferr(cli, 10, "painel_vendas_resumo", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
              {"recurso": "vendas", "nivel": "proprio", "kommo_uids": [110]})
    assert r.status_code == 403
    assert "Dashboard Comercial Bwipo" in r.get_json()["error"]


def test_performance_de_outro_consultor(env):
    cli = _app().test_client()
    # consultor pedindo o colega: fora do escopo
    r = _ferr(cli, 10, "painel_performance", {"kommo_uid": 111}, {"recurso": "performance", "nivel": "proprio",
                                                                 "kommo_uids": [110]})
    assert r.status_code == 403
    # a própria: roda como ele mesmo, sem CPF
    with patch.object(ai, "_menu", return_value=navegacao.Menu("viewer", {"minha_performance"}, "Comercial", "a")):
        r = _ferr(cli, 10, "painel_performance", {}, {"recurso": "performance", "nivel": "proprio", "kommo_uids": [110]})
    d = r.get_json()["dados"]
    assert d["agent_name"] == "uid 110 visto por 10" and "cpf" not in str(d)
    # coordenador com escopo de equipe mas sem a Premiação no painel: o painel não deixa escolher outro
    with patch.object(ai, "_menu", return_value=navegacao.Menu("viewer", set(), "Supervisor Comercial", "c")):
        r = _ferr(cli, 10, "painel_performance", {"kommo_uid": 111},
                  {"recurso": "performance", "nivel": "equipe", "kommo_uids": [110, 111]})
    assert r.status_code == 403 and "Premiação" in r.get_json()["error"]


def test_metas_filtradas_pela_equipe(env):
    cli = _app().test_client()
    d = _ferr(cli, 1, "painel_metas", {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"},
              {"recurso": "metas", "nivel": "equipe", "kommo_uids": [111]}).get_json()["dados"]
    assert [m["user_name"] for m in d["metas"]] == ["Bia"]


def test_agregados_da_empresa_exigem_total(env):
    cli = _app().test_client()
    for nome, rec in (("painel_inadimplencia", "financeiro"), ("painel_academico_resumo", "academico"),
                      ("painel_inscricoes_resumo", "inscricoes")):
        r = _ferr(cli, 10, nome, {}, {"recurso": rec, "nivel": "proprio", "kommo_uids": [110]})
        assert r.status_code == 403, nome


def test_sem_pii_recursivo():
    d = ai.sem_pii({"a": 1, "cpf": "x", "lista": [{"Telefone": "1", "nome": "n", "email_aluno": "e"}]})
    assert d == {"a": 1, "lista": [{"nome": "n"}]}


def test_identidade(env):
    cli = _app().test_client()
    menu = navegacao.Menu("viewer", {"assistente_ia", "minha_performance"}, "Comercial", "ana")

    class _Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, p=None): self.sql = sql
        def fetchall(self):
            return [("b10",)] if "depara" in self.sql else [("Equipe Norte",)]

    class _Conn:
        def cursor(self): return _Cur()
        def close(self): pass

    with patch.object(ai, "_usuario", side_effect=lambda u: USUARIOS.get(u)), \
            patch.object(ai, "_menu", return_value=menu), patch.object(ai, "get_conn", return_value=_Conn()):
        d = cli.get("/api/assistente/interno/identidade", headers=_gw(10)).get_json()
        assert cli.get("/api/assistente/interno/identidade", headers=_gw(999)).status_code == 404
    assert d["pode_assistente"] and d["kommo_user_id"] == 110 and d["bwipo_user_ids"] == ["b10"]
    assert d["equipes_membro"] == ["Equipe Norte"] and "assistente_ia" in d["paginas"]
    assert "pw_hash" not in d and "email" not in str(d).lower().replace("@eduit", "")


def test_troca_de_senha_obrigatoria_bloqueia_o_gateway(env):
    cli = _app().test_client()
    preso = dict(USUARIOS[11], precisa_trocar_senha=True)
    with patch.object(ai, "_usuario", return_value=preso):
        r = cli.post("/api/assistente/interno/ferramentas/painel_metas", json={"args": {}},
                     headers=_gw(11, {"recurso": "metas", "nivel": "total"}))
    assert r.status_code == 403 and "senha" in r.get_json()["error"]


def test_listas_so_admin(env):
    cli = _app().test_client()
    with patch.object(ai, "_usuario", side_effect=lambda u: USUARIOS.get(u)):
        assert cli.get("/api/assistente/interno/listas/usuarios", headers=_gw(10)).status_code == 403


def test_rodar_como_usa_a_sessao_do_usuario_e_nao_vaza_para_o_pedido(env):
    app = _app()
    with app.test_request_context("/x"):
        flask.session["user_id"] = 999
        status, dados = ai._rodar_como(USUARIOS[11], "/api/minha-performance/insights", {"kommo_uid": 111})
        assert status == 200 and dados["agent_name"] == "uid 111 visto por 11"
        assert flask.session["user_id"] == 999
