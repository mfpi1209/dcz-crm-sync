"""Permissões (matriz, teto do perfil, personalização), ferramentas do painel com escopo,
supervisão, orçamento e configurações administrativas."""
from __future__ import annotations

import json

import httpx

from conftest import cab, esperar_fim, ligar


def _usuarios(p):
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, nome="Ana")
    p.usuario(11, kommo=111, nome="Bia")
    p.usuario(20, categoria="Supervisor Comercial", kommo=120, nome="Coord")
    p.usuario(30, categoria="Supervisor Comercial", kommo=None, nome="Coord sem equipe")
    p.equipes["Equipe A"] = [10, 20]
    p.equipes["Equipe B"] = [11]


async def _perguntar(cliente, uid, texto):
    c = (await cliente.post("/api/conversas", json={}, headers=cab(uid))).json()
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": texto}, headers=cab(uid))
    assert r.status_code == 200, r.text
    ev = await esperar_fim(cliente, uid, r.json()["run_id"])
    return c["id"], ev, "".join(d.get("t", "") for t, d in ev if t == "delta")


async def test_perfil_deduzido_e_teto(ambiente):
    from app import perm

    _usuarios(ambiente["painel"])
    assert (await perm.carregar_usuario(1)).perfil == "admin"
    assert (await perm.carregar_usuario(10)).perfil == "consultor"
    coord = await perm.carregar_usuario(20)
    assert coord.perfil == "coordenador"
    # personalização não passa do teto do perfil
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO ai_user_permissions (user_id, recurso, nivel) VALUES (10, 'vendas', 'total')")
        await conn.execute("INSERT INTO ai_user_profiles (user_id, perfil) VALUES (11, 'admin')")
    await perm.invalidar()
    ana = await perm.carregar_usuario(10)
    assert await perm.nivel(ana, "vendas") == "proprio"
    assert await perm.nivel(ana, "precos") == "total"  # catálogo não tem dado pessoal
    assert await perm.nivel(ana, "configuracao") == "bloqueado"
    bia = await perm.carregar_usuario(11)
    assert bia.perfil == "coordenador"  # perfil admin no assistente exige admin no painel
    # coordenador sem equipe cadastrada: "equipe" vira "próprio"
    e = await perm.escopo(coord, "vendas")
    assert e.nivel == "proprio" and e.kommo_uids == [120]
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO ai_user_teams (user_id, equipe) VALUES (20, 'Equipe A')")
    await perm.invalidar()
    coord = await perm.carregar_usuario(20)
    e = await perm.escopo(coord, "vendas")
    assert e.nivel == "equipe" and sorted(e.kommo_uids) == [110, 120] and 11 not in e.app_user_ids


async def test_matriz_so_admin_altera_e_registra(cliente, ambiente):
    _usuarios(ambiente["painel"])
    body = {"perfil": "consultor", "recurso": "precos", "nivel": "bloqueado"}
    assert (await cliente.put("/api/admin/permissoes/perfil", headers=cab(10), json=body)).status_code == 403
    assert (await cliente.put("/api/admin/permissoes/perfil", headers=cab(20), json=body)).status_code == 403
    assert (await cliente.put("/api/admin/permissoes/perfil", headers=cab(1), json=body)).status_code == 200
    assert (await cliente.put("/api/admin/permissoes/perfil", headers=cab(1),
                              json={"perfil": "admin", "recurso": "configuracao", "nivel": "bloqueado"})).status_code == 400
    from app import perm

    assert await perm.nivel(await perm.carregar_usuario(10), "precos") == "bloqueado"
    acoes = [r["action"] for r in await ambiente["pool"].fetch("SELECT action FROM ai_audit_logs")]
    assert "permissao_alterada" in acoes and acoes.count("acesso_negado") >= 2


async def test_ferramentas_do_painel_levam_o_escopo_certo(cliente, ambiente):
    p = ambiente["painel"]
    _usuarios(p)
    await ligar(cliente)
    await cliente.put("/api/admin/usuarios/20/equipes", headers=cab(1), json={"equipes": ["Equipe A"]})
    p.respostas["painel_performance"] = {"dados": {"total_matriculas": 7}, "fonte": "Minha Performance",
                                        "link": "/app/minha_performance", "escopos": []}
    for uid, nivel, uids in ((10, "proprio", [110]), (20, "equipe", [110, 120]), (1, "total", [])):
        _c, ev, texto = await _perguntar(cliente, uid, "[ferramenta:painel_performance {}]")
        assert "total_matriculas" in texto
        token = [c for caminho, c in p.chamadas if caminho.endswith("/painel_performance")][-1]["claims"]
        assert token["escopo"]["nivel"] == nivel and sorted(token["escopo"]["kommo_uids"]) == uids
        assert token["sub"] == str(uid)
        fim = [d for t, d in ev if t == "fim"][0]
        assert fim["fontes"][0]["link"] == "/app/minha_performance"


async def test_recurso_bloqueado_nem_e_oferecido_ao_modelo(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    from app import perm
    from app.executor import montar

    nomes = set(await montar(await perm.carregar_usuario(10)))
    assert "painel_academico_resumo" not in nomes and "painel_inscricoes_resumo" not in nomes
    assert "painel_performance" in nomes and "buscar_conhecimento" in nomes
    # mesmo pedindo pelo nome, não executa
    _c, _ev, texto = await _perguntar(cliente, 10, "[ferramenta:painel_academico_resumo {}]")
    assert "indisponível" in texto
    assert not any(c.endswith("/painel_academico_resumo") for c, _ in ambiente["painel"].chamadas)


async def test_painel_nega_e_fica_fora_do_ar(cliente, ambiente):
    p = ambiente["painel"]
    _usuarios(p)
    await ligar(cliente)
    p.respostas["painel_vendas_resumo"] = httpx.Response(403, json={"error": "No painel, seu usuário não tem acesso a Dashboard Comercial Bwipo."})
    _c, ev, texto = await _perguntar(cliente, 10, '[ferramenta:painel_vendas_resumo {"dt_ini": "2026-11-01", "dt_fim": "2026-11-30"}]')
    assert "não tem acesso a Dashboard Comercial Bwipo" in texto and ev[-1][0] == "fim"
    st = await ambiente["pool"].fetchval("SELECT status FROM ai_tool_executions ORDER BY id DESC LIMIT 1")
    assert st == "negado"
    # argumentos fora do schema: nem chama o painel
    _c, _ev, texto = await _perguntar(cliente, 10, '[ferramenta:painel_vendas_resumo {"dt_ini": "ontem", "dt_fim": "2026-11-30"}]')
    assert "formato inválido" in texto


async def test_limite_de_chamadas_de_ferramenta(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente, max_tool_calls=0)
    _c, _ev, texto = await _perguntar(cliente, 10, "[ferramenta:painel_campanhas {}]")
    assert "Resultado da ferramenta" not in texto  # com 0 chamadas, nenhuma ferramenta é oferecida


async def test_supervisao_coordenador_so_da_equipe(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    await cliente.put("/api/admin/usuarios/20/equipes", headers=cab(1), json={"equipes": ["Equipe A"]})
    conv_ana, _e, _t = await _perguntar(cliente, 10, "minha pergunta")
    conv_bia, _e, _t = await _perguntar(cliente, 11, "pergunta da bia")
    assert (await cliente.get("/api/supervisao/conversas", headers=cab(10))).status_code == 403
    lista = (await cliente.get("/api/supervisao/conversas", headers=cab(20))).json()["conversas"]
    assert {c["id"] for c in lista} == {conv_ana}
    assert (await cliente.get(f"/api/supervisao/conversas/{conv_bia}", headers=cab(20))).status_code == 404
    det = (await cliente.get(f"/api/supervisao/conversas/{conv_ana}", headers=cab(20))).json()
    assert det["mensagens"][0]["conteudo"] == "minha pergunta" and "ferramentas" in det["mensagens"][1]
    todas = (await cliente.get("/api/supervisao/conversas", headers=cab(1))).json()["conversas"]
    assert {conv_ana, conv_bia} <= {c["id"] for c in todas}
    audit = await ambiente["pool"].fetch("SELECT action, actor_id, target_id FROM ai_audit_logs WHERE action = "
                                         "'supervisao_visualizacao'")
    assert [(a["actor_id"], a["target_id"]) for a in audit] == [(20, str(conv_ana))]
    # exclusão definitiva só admin
    assert (await cliente.delete(f"/api/admin/conversas/{conv_ana}", headers=cab(20))).status_code == 403
    assert (await cliente.delete(f"/api/admin/conversas/{conv_ana}", headers=cab(1))).status_code == 200
    assert (await cliente.get(f"/api/conversas/{conv_ana}", headers=cab(10))).status_code == 404


async def test_orcamento_sem_tarifa_bloqueia_e_motivo_aparece(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    r = await cliente.put("/api/admin/limites", headers=cab(1), json={"scope": "global", "monthly_budget_usd": 10})
    assert r.status_code == 200
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(10))
    assert r.status_code == 402 and "Sem tarifa" in r.json()["erro"]


async def test_orcamento_esgotado_e_reserva_concorrente(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente, max_output_tokens=1000, max_input_tokens=10000, max_tool_rounds=1)
    r = await cliente.post("/api/admin/tarifas", headers=cab(1), json={
        "model": "simulado-1", "input_per_1m": 1, "cached_input_per_1m": 0.1, "output_per_1m": 4,
        "effective_from": "2026-01-01", "source": "tarifa de teste"})
    assert r.status_code == 200
    # pior caso por pergunta: (10000 * 2 * 1 + 1000 * 2 * 4) / 1e6 = 0,028 USD
    await cliente.put("/api/admin/limites", headers=cab(1), json={"scope": "usuario", "scope_id": "10",
                                                                  "monthly_budget_usd": 0.05})
    import asyncio

    convs = [(await cliente.post("/api/conversas", json={}, headers=cab(10))).json()["id"] for _ in range(1)]
    r1 = await cliente.post(f"/api/conversas/{convs[0]}/mensagens", json={"texto": "a"}, headers=cab(10))
    assert r1.status_code == 200
    await esperar_fim(cliente, 10, r1.json()["run_id"])
    gasto = float(await ambiente["pool"].fetchval("SELECT SUM(cost_usd) FROM ai_usage WHERE user_id = 10"))
    assert 0 < gasto < 0.001  # o custo real é o uso devolvido, não a reserva
    # limite de pedidos: 2 por dia, 3 pedidos em paralelo de usuários diferentes com limite global
    await cliente.put("/api/admin/limites", headers=cab(1), json={"scope": "global", "daily_requests": 2})
    cs = {u: (await cliente.post("/api/conversas", json={}, headers=cab(u))).json()["id"] for u in (1, 11, 20)}
    rs = await asyncio.gather(*(cliente.post(f"/api/conversas/{cs[u]}/mensagens", json={"texto": "b"}, headers=cab(u))
                                for u in (1, 11, 20)))
    codigos = sorted(r.status_code for r in rs)
    assert codigos == [200, 402, 402]  # 1 já usado hoje + 1 agora = 2
    bloqueado = [r for r in rs if r.status_code == 402][0].json()["erro"]
    assert "Limite de perguntas geral do assistente do dia" in bloqueado
    for u, r in zip((1, 11, 20), rs):
        if r.status_code == 200:
            await esperar_fim(cliente, u, r.json()["run_id"])
    acoes = [r["action"] for r in await ambiente["pool"].fetch("SELECT action FROM ai_audit_logs")]
    assert "limite_atingido" in acoes


async def test_custo_com_cache_e_raciocinio():
    from decimal import Decimal

    from app.budget import Tarifa, custo
    from app.llm.provider import Uso

    t = Tarifa(1, "m", Decimal("2"), Decimal("0.5"), Decimal("8"))
    u = Uso(input_tokens=1_000_000, cached_input_tokens=400_000, output_tokens=500_000, reasoning_tokens=300_000)
    # 600k*2 + 400k*0,5 + 500k*8 (raciocínio já dentro da saída) = 1,2 + 0,2 + 4 = 5,4
    assert custo(t, u) == Decimal("5.4")
    assert custo(None, u) is None


async def test_config_validacao_auditoria_e_o_modelo_nao_muda_config(cliente, ambiente):
    _usuarios(ambiente["painel"])
    r = await cliente.put("/api/admin/config", headers=cab(1), json={"max_tool_calls": 999, "inexistente": 1})
    assert r.status_code == 400 and set(r.json()["campos"]) == {"max_tool_calls", "inexistente"}
    assert (await cliente.put("/api/admin/config", headers=cab(20), json={"enabled": True})).status_code == 403
    r = await cliente.put("/api/admin/config", headers=cab(1), json={"enabled": True, "model": "simulado-1",
                                                                      "instructions": "Seja breve."})
    assert r.status_code == 200
    det = await ambiente["pool"].fetchval("SELECT details::text FROM ai_audit_logs WHERE action = 'config_alterada'")
    assert "simulado-1" in det and "Seja breve" not in det  # instruções: só registra que mudou
    # nenhuma ferramenta oferecida ao modelo mexe em configuração ou permissão
    from app import perm
    from app.executor import montar

    nomes = " ".join(await montar(await perm.carregar_usuario(1)))
    for proibido in ("config", "permiss", "modelo", "instru"):
        assert proibido not in nomes


async def test_modelos_e_saude(cliente, ambiente):
    _usuarios(ambiente["painel"])
    r = (await cliente.get("/api/admin/modelos", headers=cab(1))).json()
    assert r["modelos"][0]["id"] == "simulado-1" and r["procurados"] == {"luna": [], "sol": []}
    s = (await cliente.get("/api/admin/saude", headers=cab(1))).json()
    assert s["redis"]["ok"] and s["banco"]["ok"] and s["banco"]["pgvector"] in (True, False)
    assert s["openai"]["ok"] and "ocupacao" in s
    r = (await cliente.post("/api/admin/modelos/testar", headers=cab(1), json={"model": "simulado-1"})).json()
    assert r["ok"]


async def test_consumo_indicadores_e_auditoria(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    await _perguntar(cliente, 10, "Qual o preço de administração?")
    c = (await cliente.get("/api/admin/consumo", headers=cab(1))).json()
    assert c["total"]["perguntas"] == 1 and c["por_usuario"][0]["user_id"] == 10
    i = (await cliente.get("/api/admin/indicadores", headers=cab(1))).json()
    assert i["resumo"]["ativos"] == 1 and i["resumo"]["perguntas"] == 1
    assert any(a["palavra"].startswith("administr") for a in i["assuntos"])
    a = (await cliente.get("/api/admin/auditoria?acao=config_alterada", headers=cab(1))).json()
    assert a["eventos"] and all(e["action"] == "config_alterada" for e in a["eventos"])
    assert (await cliente.get("/api/admin/consumo", headers=cab(20))).status_code == 403
    assert json.dumps(c)  # serializável (Decimal convertido)
