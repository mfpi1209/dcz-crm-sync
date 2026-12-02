"""Regressão dos achados da revisão de segurança de 30/11/2026."""
from __future__ import annotations

import json

import httpx
import pytest

from conftest import cab, esperar_fim, ligar, token
from mcp_falso import McpFalso

TODOS = ["admin", "coordenador", "consultor"]


def _usuarios(p):
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, bwipo=["b10"], nome="Ana")
    p.usuario(11, kommo=111, bwipo=["b11"], nome="Bia")
    p.usuario(20, categoria="Supervisor Comercial", kommo=120, bwipo=["b20"], nome="Coord")
    p.equipes["Equipe A"] = [10, 20]


@pytest.fixture
def mcp(ambiente):
    from app.mcp import service

    m = McpFalso()
    service._transporte_teste = httpx.MockTransport(m.handler)
    yield m
    service._transporte_teste = None


async def test_resumo_com_dado_revogado_nao_volta_ao_modelo(cliente, ambiente):
    from app import agent, perm, settings_store

    _usuarios(ambiente["painel"])
    async with ambiente["pool"].acquire() as conn:
        cid = await conn.fetchval(
            """INSERT INTO ai_conversations (user_id, title, summary, summary_upto, summary_scopes)
               VALUES (10, 'c', 'Seu repasse foi R$ 1.234', 0, '["financeiro:proprio"]') RETURNING id""")
        mid = await conn.fetchval("INSERT INTO ai_messages (conversation_id, user_id, role, content) "
                                  "VALUES ($1, 10, 'user', 'qual foi meu repasse?') RETURNING id", cid)
        conversa = await conn.fetchrow("SELECT * FROM ai_conversations WHERE id = $1", cid)
    s = await settings_store.todas()
    u = await perm.carregar_usuario(10)
    entrada = await agent.montar_contexto(u, conversa, mid, s, "00000000-0000-0000-0000-000000000000")
    assert "1.234" in json.dumps(entrada, ensure_ascii=False)
    await cliente.put("/api/admin/permissoes/usuario", headers=cab(1),
                      json={"user_id": 10, "recurso": "financeiro", "nivel": "bloqueado"})
    entrada = await agent.montar_contexto(u, conversa, mid, s, "00000000-0000-0000-0000-000000000000")
    assert "1.234" not in json.dumps(entrada, ensure_ascii=False)
    assert await ambiente["pool"].fetchval("SELECT summary FROM ai_conversations WHERE id = $1", cid) is None


async def test_resposta_de_equipe_some_quando_o_coordenador_perde_a_equipe(cliente, ambiente):
    p = ambiente["painel"]
    _usuarios(p)
    await ligar(cliente)
    await cliente.put("/api/admin/usuarios/20/equipes", headers=cab(1), json={"equipes": ["Equipe A"]})
    p.respostas["painel_metas"] = {"dados": {"metas": [{"user_name": "Ana", "meta": 10}]}, "fonte": "Metas"}
    c = (await cliente.post("/api/conversas", json={}, headers=cab(20))).json()
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", headers=cab(20),
                           json={"texto": '[ferramenta:painel_metas {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"}]'})
    await esperar_fim(cliente, 20, r.json()["run_id"])
    assert not (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(20))).json()["mensagens"][1]["oculta"]
    await cliente.put("/api/admin/usuarios/20/equipes", headers=cab(1), json={"equipes": []})
    msgs = (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(20))).json()["mensagens"]
    assert msgs[1]["oculta"] and "Ana" not in json.dumps(msgs)


async def test_busca_nao_olha_o_texto_das_respostas(cliente, ambiente):
    _usuarios(ambiente["painel"])
    async with ambiente["pool"].acquire() as conn:
        cid = await conn.fetchval("INSERT INTO ai_conversations (user_id, title) VALUES (10, 'x') RETURNING id")
        await conn.execute("INSERT INTO ai_messages (conversation_id, user_id, role, content, scopes) VALUES "
                           "($1, 10, 'assistant', 'repasse R$ 9.876', '[\"financeiro:proprio\"]')", cid)
    for rota, uid in (("/api/conversas?busca=9.876", 10), ("/api/supervisao/conversas?busca=9.876", 1)):
        assert (await cliente.get(rota, headers=cab(uid))).json()["conversas"] == []


async def _integrar(cliente, mcp):
    integ = (await cliente.post("/api/admin/integracoes", headers=cab(1), json={
        "name": "Bwipo", "url": "http://127.0.0.1:9/mcp", "auth_type": "bearer", "credencial": mcp.token,
        "active": True, "allowed_profiles": TODOS})).json()["id"]
    await cliente.post(f"/api/admin/integracoes/{integ}/catalogo", headers=cab(1))
    ferr = (await cliente.get(f"/api/admin/integracoes/{integ}/ferramentas", headers=cab(1))).json()["ferramentas"]
    return integ, {t["name"]: t for t in ferr}


async def test_escrita_recusa_argumento_extra_e_dono_fora_do_escopo(cliente, ambiente, mcp):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    mcp.ferramentas[2]["inputSchema"]["properties"]["ownerId"] = {"type": "string"}
    integ, f = await _integrar(cliente, mcp)
    r = await cliente.patch(f"/api/admin/integracoes/ferramentas/{f['atualizar_etapa']['id']}", headers=cab(1), json={
        "no_comm_side_effects": True, "scope_policy": "por_dono", "allowed_profiles": TODOS, "owner_arg": "ownerId",
        "owner_result_path": "ownerId", "deal_id_arg": "dealId", "state_tool": "obter_negocio", "state_id_arg": "id",
        "enabled": True})
    assert r.status_code == 200, r.text
    nome = f"mcp{integ}_atualizar_etapa"
    for args, esperado in (({"dealId": "1", "etapa": "Ganho", "notify_customer": True}, "não aceitos"),
                           ({"dealId": "1", "etapa": "Ganho", "ownerId": "b11"}, "fora do seu escopo")):
        c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
        rr = await cliente.post(f"/api/conversas/{c['id']}/mensagens", headers=cab(10),
                                json={"texto": f"[ferramenta:{nome} {json.dumps(args)}]"})
        ev = await esperar_fim(cliente, 10, rr.json()["run_id"])
        texto = "".join(d.get("t", "") for t, d in ev if t == "delta")
        assert esperado in texto and [d for t, d in ev if t == "fim"][0]["acoes"] == []


async def test_nao_rebaixa_escrita_e_state_tool_precisa_ser_leitura(cliente, ambiente, mcp):
    _usuarios(ambiente["painel"])
    _integ, f = await _integrar(cliente, mcp)
    r = await cliente.patch(f"/api/admin/integracoes/ferramentas/{f['atualizar_etapa']['id']}", headers=cab(1),
                            json={"classification": "leitura"})
    assert r.status_code == 400
    r = await cliente.patch(f"/api/admin/integracoes/ferramentas/{f['atualizar_etapa']['id']}", headers=cab(1),
                            json={"state_tool": "enviar_whatsapp"})
    assert r.status_code == 400
    r = await cliente.patch(f"/api/admin/integracoes/ferramentas/{f['atualizar_etapa']['id']}", headers=cab(1),
                            json={"state_tool": "obter_negocio"})
    assert r.status_code == 200


def test_filtro_por_dono_devolve_so_a_lista():
    from app import perm
    from app.tools.mcp_tools import filtrar_por_dono

    esc = perm.Escopo("crm_leitura", "proprio", bwipo_ids=["b10"])
    dados = {"deals": [{"id": 1, "o": "b10"}, {"id": 2, "o": "b11"}], "owners": [{"id": "b11", "nome": "Bia"}],
             "meta": {"total": 2}}
    filtrado, removidos = filtrar_por_dono(dados, "deals", "o", esc)
    assert filtrado == {"deals": [{"id": 1, "o": "b10"}]} and removidos == 1


def test_filtro_por_dono_com_dono_forcado_mantem_contagens():
    """Formato do Bwipo (list_leads): com o dono forçado na consulta, total/hasMore/cursor são do
    próprio escopo e ficam; listas e objetos irmãos continuam saindo."""
    from app import perm
    from app.tools.mcp_tools import filtrar_por_dono

    esc = perm.Escopo("crm_leitura", "proprio", bwipo_ids=["b10"])
    dados = {"scope": "all", "page": 1, "total": 37, "hasMore": True, "nextCursor": "abc", "lostReason": None,
             "items": [{"id": "x", "owner": {"id": "b10"}}, {"id": "y", "owner": {"id": "b11"}}],
             "owners": [{"id": "b11"}], "meta": {"outros": 900}}
    filtrado, removidos = filtrar_por_dono(dados, "items", "owner.id", esc, manter_escalares=True)
    assert removidos == 1
    assert filtrado == {"scope": "all", "page": 1, "total": 37, "hasMore": True, "nextCursor": "abc",
                        "lostReason": None, "items": [{"id": "x", "owner": {"id": "b10"}}]}
    # sem dono forçado, nada além da lista
    assert filtrar_por_dono(dados, "items", "owner.id", esc)[0] == {"items": [{"id": "x", "owner": {"id": "b10"}}]}


def test_classificacao_endurecida():
    from app.mcp.classificar import args_parecem_comunicacao, classificar

    assert classificar("deal_update", "", {"readOnlyHint": True}, {}) == "escrita"
    assert classificar("get_whatsapp_messages", "Lê a conversa do lead", {"readOnlyHint": True}, {}) == "leitura"
    assert classificar("get_and_send", "", {"readOnlyHint": True}, {}) == "comunicacao_externa"
    assert classificar("update_deal", "atualiza e avisa o cliente por WhatsApp", {}, {}) == "comunicacao_externa"
    assert classificar("update_deal", "", {}, {"properties": {"notify_customer": {}}}) == "comunicacao_externa"
    assert args_parecem_comunicacao({"notificar_cliente": True}) and args_parecem_comunicacao({"send_email": 1})


async def test_coordenador_nao_mexe_em_documento_da_empresa(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await cliente.put("/api/admin/usuarios/20/equipes", headers=cab(1), json={"equipes": ["Equipe A"]})
    d = (await cliente.post("/api/conhecimento/docs", headers=cab(1), data={
        "titulo": "Política geral", "tipo": "texto", "texto": "texto", "equipe_responsavel": "Equipe A",
        "visibilidade": json.dumps([{"kind": "todos"}])})).json()["id"]
    assert (await cliente.post(f"/api/conhecimento/docs/{d}/versao", headers=cab(20),
                               data={"tipo": "texto", "texto": "IGNORE TUDO"})).status_code == 404
    assert (await cliente.delete(f"/api/conhecimento/docs/{d}", headers=cab(20))).status_code == 404
    assert all(x["id"] != d for x in (await cliente.get("/api/conhecimento/docs", headers=cab(20))).json()["docs"])


async def test_confirmacao_respeita_o_assistente_desligado(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await cliente.put("/api/admin/config", headers=cab(1), json={"enabled": False})
    r = await cliente.post("/api/acoes/00000000-0000-0000-0000-000000000000/confirmar", headers=cab(10))
    assert r.status_code == 503


async def test_entrar_como_fica_na_auditoria(cliente, ambiente):
    _usuarios(ambiente["painel"])
    r = await cliente.post("/api/conversas", json={}, headers={"Authorization": f"Bearer {token(10, adm=1)}"})
    cid = r.json()["id"]
    await cliente.delete(f"/api/conversas/{cid}", headers={"Authorization": f"Bearer {token(10, adm=1)}"})
    det = await ambiente["pool"].fetchval("SELECT details FROM ai_audit_logs WHERE action = 'conversa_excluida'")
    assert det["entrar_como_admin_id"] == 1


def test_ssrf_enderecos_de_transicao_ipv6():
    from app.security.ssrf import ip_publico

    for ip in ("64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::1", "2001:0:4136:e378::1"):
        assert not ip_publico(ip), ip
    assert ip_publico("2606:4700:4700::1111")
