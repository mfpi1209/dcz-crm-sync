"""Regressão dos achados da revisão de segurança independente (08/12/2026; docs/mcp-externo/SEGURANCA.md)."""
from __future__ import annotations

import json
from pathlib import Path

from conftest import chamar, conectar, ligar_ferramenta, liberar, token_admin

from app import perm, privacy
from app.privacy import Politica, aplicar

CHAMADO = {"setor": "Comercial", "categoria": "Acesso", "titulo": "Sem acesso ao CRM",
           "descricao": "Não consigo entrar no CRM desde ontem."}


async def _base(ambiente):
    p = ambiente["painel"]
    p.usuario(1, role="admin", categoria="TI")
    p.usuario(10, kommo=100)
    await liberar(ambiente["pool"], 1, perfil="admin")
    await liberar(ambiente["pool"], 10)
    p.dono_rgm["50000001"] = {"rgm": "50000001", "agente": "A", "kommo_uid": 100}


async def test_a1_plataforma_falsificada_vira_outro_e_so_le(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "chamado_abrir")
    tok = await conectar(cliente, 10, redirect="https://script.google.com/macros/s/ATACANTE/exec", nome="Gemini")
    async with ambiente["pool"].acquire() as conn:
        assert await conn.fetchval("SELECT plataforma FROM mcp_clients WHERE client_id = $1", tok["client_id"]) == "outro"
    assert (await chamar(cliente, tok["access_token"], "chamado_abrir", CHAMADO))["codigo"] == "cliente"


def test_m1_proxy_confiavel_nao_e_qualquer_um():
    sh = (Path(__file__).parents[1] / "iniciar.sh").read_text(encoding="utf-8")
    assert '--forwarded-allow-ips "${MCP_FORWARDED_IPS:-127.0.0.1}"' in sh and ":-*}" not in sh


async def test_m2_emergencia_bloqueia_confirmacao(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "venda_creditar_consultor")
    t = (await conectar(cliente, 1))["access_token"]
    pend = (await chamar(cliente, t, "venda_creditar_consultor", {"rgm": "50000001", "kommo_uid": 110,
                                                                  "nome_consultor": "Bruno"}))["dados"]
    await cliente.post("/admin/api/emergencia", json={"ativo": False, "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.status_code == 503
    assert ambiente["painel"].dono_rgm["50000001"]["agente"] == "A"


async def test_m3_periodo_limitado(cliente, ambiente):
    await _base(ambiente)
    t = (await conectar(cliente, 10))["access_token"]
    for ini, fim in (("1900-01-01", "2999-12-31"), ("2026-10-18", "2026-10-01"), ("2026-02-30", "2026-03-01"),
                     ("2024-01-01", "2026-01-01")):
        r = await chamar(cliente, t, "vendas_resumo", {"dt_ini": ini, "dt_fim": fim})
        assert r["codigo"] == "parametros", (ini, fim)


async def test_m3_timeout_mantem_a_vaga_do_painel(ambiente):
    import httpx

    from app import limits

    try:
        async with limits.vaga("t", 1, ttl_s=30, manter_em=(httpx.TimeoutException,)):
            raise httpx.ReadTimeout("x")
    except httpx.ReadTimeout:
        pass
    try:
        async with limits.vaga("t", 1, ttl_s=30):
            raise AssertionError("a vaga deveria continuar ocupada")
    except limits.Ocupado:
        pass


def test_m4_lgpd_campos_liberados_e_ids_ainda_varridos():
    pol = Politica()
    d = aplicar({"nome": "Maria 123.456.789-01", "observacao_repasse": "cpf 12345678901",
                 "aluno_cpf": 12345678901, "numero": "contato maria@x.com", "cpf": "12345678909*"}, pol)
    s = json.dumps(d, ensure_ascii=False)
    for proibido in ("123.456.789-01", "12345678901", "maria@x.com", "12345678909*"):
        assert proibido not in s, proibido


async def test_m4_briefing_fechado(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "chamado_abrir")
    t = (await conectar(cliente, 10))["access_token"]
    r = await chamar(cliente, t, "chamado_abrir", CHAMADO | {"departamento": "Marketing",
                                                             "briefing": {"cpf_cliente": "12345678901"}})
    assert r["codigo"] == "parametros"


def test_m6_categoria_ti_por_palavra():
    from app.config import get_config

    get_config().automacao_categorias = ["TI"]
    base = dict(id=1, username="a", nome="a", role="admin", kommo_user_id=None, bwipo_user_ids=[], paginas=set(),
                perfil="admin", acesso=True, automacao=True)
    for cat, ok in (("TI", True), ("Equipe de TI", True), ("ti - infraestrutura", True), ("Marketing", False),
                    ("Ativações", False), ("Estatística", False), ("Logística", False)):
        assert perm.pode_automacao(perm.Usuario(categoria=cat, **base)) is ok, cat


async def test_i1_codigo_so_no_painel(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "venda_desfazer_decisao")
    t = (await conectar(cliente, 1))["access_token"]
    r = await chamar(cliente, t, "venda_desfazer_decisao", {"rgm": "50000001"})
    aid = r["dados"]["acao_id"]
    async with ambiente["pool"].acquire() as conn:
        codigo = await conn.fetchval("SELECT codigo FROM mcp_pending_actions WHERE id = $1::uuid", aid)
    assert codigo not in json.dumps(r)  # nunca para o cliente MCP
    assert codigo not in json.dumps(await chamar(cliente, t, "acao_status", {"acao_id": aid}))
    minhas = (await cliente.get("/admin/api/minhas/acoes", headers=token_admin(1))).json()["acoes"]
    assert next(a for a in minhas if a["id"] == aid)["codigo"] == codigo


async def test_b5_codigo_de_cliente_bloqueado_nao_vira_token(cliente, ambiente):
    from urllib.parse import parse_qs, urlparse

    from conftest import SEG_PAINEL, pkce, registrar_cliente

    from app import tokens

    await _base(ambiente)
    cid = await registrar_cliente(cliente)
    v, ch = pkce()
    r = await cliente.get("/oauth/authorize", params={"response_type": "code", "client_id": cid, "code_challenge": ch,
                                                      "code_challenge_method": "S256",
                                                      "redirect_uri": "https://claude.ai/api/mcp/auth_callback"})
    c = tokens.verificar(parse_qs(urlparse(r.headers["location"]).query)["pedido"][0], "g" * 40,
                         aud=tokens.AUD_PEDIDO, iss=tokens.ISS_MCP)
    at = tokens.assinar({"req": c["req"], "pjti": c["jti"], "sub": "10"}, SEG_PAINEL, aud=tokens.AUD_LOGIN,
                        iss=tokens.ISS_PAINEL, vida_s=120)
    code = parse_qs(urlparse((await cliente.post("/oauth/retorno", data={"atestado": at})).headers["location"]).query)["code"][0]
    await cliente.patch(f"/admin/api/clientes/{cid}", json={"status": "bloqueado"}, headers=token_admin(1))
    r = await cliente.post("/oauth/token", data={"grant_type": "authorization_code", "code": code, "client_id": cid,
                                                 "redirect_uri": "https://claude.ai/api/mcp/auth_callback",
                                                 "code_verifier": v})
    assert r.status_code == 401
    assert privacy  # usado

def test_filtro_de_log_nao_quebra_o_log_de_acesso_do_uvicorn():
    """Produção (08/12): o filtro apagava os argumentos do uvicorn.access e cada pedido gerava "Logging error"."""
    import logging

    from uvicorn.logging import AccessFormatter

    from app.main import FiltroLog

    rec = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1, '%s - "%s %s HTTP/%s" %d',
                            ("1.2.3.4:5", "GET", "/oauth/authorize?state=x&login_hint=maria@x.com", "1.1", 200), None)
    assert FiltroLog().filter(rec)
    linha = AccessFormatter(fmt="%(client_addr)s - %(request_line)s %(status_code)s").format(rec)
    assert "GET /oauth/authorize" in linha and "200" in linha
    assert "maria@x.com" not in linha
    outro = logging.LogRecord("mcp", logging.INFO, __file__, 1, "token Bearer abcdefghijkl1234 de %s", ("x",), None)
    FiltroLog().filter(outro)
    assert "abcdefghijkl1234" not in outro.getMessage()

def test_config_aponta_url_do_redis_errada_e_tira_aspas(monkeypatch):
    from app.config import Config

    monkeypatch.setenv("MCP_REDIS_URL", "banco_redis-assistente:6379")
    assert any("MCP_REDIS_URL precisa" in p for p in Config().problemas())
    monkeypatch.setenv("MCP_REDIS_URL", ' "redis://default:x@banco_redis-assistente:6379" ')
    c = Config()
    assert c.redis_url == "redis://default:x@banco_redis-assistente:6379"
    assert not any("MCP_REDIS_URL" in p for p in c.problemas())

def test_cimd_do_chatgpt_e_aceito_como_publico():
    """Produção (08/12): o documento real do ChatGPT declara private_key_jwt mas também suporta none."""
    from app.oauth.clientes import aceita_publico

    chatgpt = {"client_id": "https://chatgpt.com/oauth/client.json",
               "redirect_uris": ["https://chatgpt.com/connector_platform_oauth_redirect"],
               "token_endpoint_auth_method": "private_key_jwt",
               "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"]}
    assert aceita_publico(chatgpt)
    assert aceita_publico({"token_endpoint_auth_method": "none"}) and aceita_publico({})
    assert not aceita_publico({"token_endpoint_auth_method": "client_secret_basic"})
    assert not aceita_publico({"token_endpoint_auth_method": "private_key_jwt",
                               "token_endpoint_auth_methods_supported": ["private_key_jwt"]})

def test_retorno_loopback_ignora_a_porta_so_em_localhost():
    """Claude Code declara http://localhost/callback e usa uma porta efêmera a cada sessão (docs do Claude, 12/2026)."""
    from app.oauth.clientes import redirect_registrado

    claude_code = ["http://localhost/callback", "http://127.0.0.1/callback"]
    assert redirect_registrado("http://localhost:3118/callback", claude_code)
    assert redirect_registrado("http://127.0.0.1:51234/callback", claude_code)
    assert not redirect_registrado("http://localhost:3118/outro", claude_code)
    assert not redirect_registrado("http://evil.com:3118/callback", claude_code)
    assert not redirect_registrado("https://localhost:3118/callback", claude_code)
    claude_ai = ["https://claude.ai/api/mcp/auth_callback"]
    assert redirect_registrado("https://claude.ai/api/mcp/auth_callback", claude_ai)
    assert not redirect_registrado("https://claude.ai:444/api/mcp/auth_callback", claude_ai)


async def test_claude_code_por_cimd_conecta_com_porta_efemera(cliente, ambiente):
    from urllib.parse import parse_qs, urlparse

    from conftest import pkce

    await _base(ambiente)
    cid = "https://claude.ai/oauth/claude-code-client-metadata"
    async with ambiente["pool"].acquire() as conn:  # documento já lido (sem rede no teste)
        await conn.execute("INSERT INTO mcp_clients (client_id, tipo, nome, redirect_uris, plataforma, cimd_buscado_em) "
                           "VALUES ($1, 'cimd', 'Claude Code', $2, 'local', NOW())",
                           cid, ["http://localhost/callback", "http://127.0.0.1/callback"])
    _v, ch = pkce()
    r = await cliente.get("/oauth/authorize", params={
        "response_type": "code", "client_id": cid, "redirect_uri": "http://localhost:3118/callback",
        "code_challenge": ch, "code_challenge_method": "S256", "state": "s"})
    assert r.status_code == 302 and urlparse(r.headers["location"]).path == "/mcp/autorizar"
    assert "pedido" in parse_qs(urlparse(r.headers["location"]).query)
