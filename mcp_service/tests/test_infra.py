"""Automação (n8n), desligamento emergencial, limites, cache isolado, base de conhecimento, protocolo e saúde."""
from __future__ import annotations

import asyncio
import json

import httpx
from conftest import PUBLICA, SEM_SEGREDO, chamar, conectar, ferramentas, liberar, rpc, token_admin

from app import limits, perm

PER = {"dt_ini": "2026-10-01", "dt_fim": "2026-10-18"}


async def _admin_ti(ambiente, uid=1, categoria="TI", automacao=True):
    ambiente["painel"].usuario(uid, role="admin", categoria=categoria)
    await liberar(ambiente["pool"], uid, perfil="admin", automacao=automacao)


async def test_credencial_de_automacao(cliente, ambiente):
    await _admin_ti(ambiente)
    corpo = {"nome": "n8n relatórios", "ferramentas": ["vendas_resumo"], "dias": 30}
    assert (await cliente.post("/admin/api/credenciais", json=corpo, headers=token_admin(1))).status_code == 400
    r = await cliente.post("/admin/api/credenciais", json=corpo | {"confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert r.status_code == 200, r.text
    cred = r.json()["credencial"]
    assert cred.startswith("mcpn8n_")
    # a lista e o banco nunca devolvem a credencial
    lista = (await cliente.get("/admin/api/credenciais", headers=token_admin(1))).text
    assert cred not in lista
    assert await ferramentas(cliente, cred) == ["vendas_resumo"]
    assert not (await chamar(cliente, cred, "vendas_resumo", PER))["erro"]
    assert (await chamar(cliente, cred, "precos_cursos", {}))["erro"]
    cid = r.json()["id"]
    assert (await cliente.post(f"/admin/api/credenciais/{cid}/revogar", headers=token_admin(1))).status_code == 200
    assert (await rpc(cliente, cred, "tools/list")).status_code == 401


async def test_automacao_so_admin_de_ti(cliente, ambiente):
    await _admin_ti(ambiente, uid=2, categoria="Diretoria")
    r = await cliente.post("/admin/api/credenciais", json={"nome": "x n8n", "ferramentas": ["vendas_resumo"],
                                                           "confirmacao": "CONFIRMAR"}, headers=token_admin(2))
    assert r.status_code == 403
    await _admin_ti(ambiente, uid=3, automacao=False)
    r = await cliente.post("/admin/api/credenciais", json={"nome": "x n8n", "ferramentas": ["vendas_resumo"],
                                                           "confirmacao": "CONFIRMAR"}, headers=token_admin(3))
    assert r.status_code == 403


async def test_automacao_perde_valor_quando_dono_perde_automacao(cliente, ambiente):
    await _admin_ti(ambiente)
    r = await cliente.post("/admin/api/credenciais", json={"nome": "n8n", "ferramentas": ["vendas_resumo"],
                                                           "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    cred = r.json()["credencial"]
    r = await cliente.put("/admin/api/usuarios/1/acesso", json={"enabled": True, "perfil": "admin", "automacao": False},
                          headers=token_admin(1))
    assert r.status_code == 200
    assert (await rpc(cliente, cred, "tools/list")).status_code == 401


async def test_automacao_com_lista_de_ips(cliente, ambiente):
    await _admin_ti(ambiente)
    r = await cliente.post("/admin/api/credenciais", json={"nome": "n8n", "ferramentas": ["vendas_resumo"],
                                                           "ips": ["198.51.100.0/24"], "confirmacao": "CONFIRMAR"},
                           headers=token_admin(1))
    cred = r.json()["credencial"]
    assert (await rpc(cliente, cred, "tools/list")).status_code == 401  # o teste chama de 203.0.113.9


async def test_desligamento_emergencial(cliente, ambiente):
    await _admin_ti(ambiente)
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    t = (await conectar(cliente, 10))["access_token"]
    r = await cliente.post("/admin/api/emergencia", json={"ativo": False, "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert r.json()["servico_ativo"] is False
    assert (await rpc(cliente, t, "tools/list")).status_code == 503
    r = await cliente.get("/oauth/authorize", params={"client_id": "x"})
    assert r.status_code == 503
    await cliente.post("/admin/api/emergencia", json={"ativo": True, "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert (await rpc(cliente, t, "tools/list")).status_code == 200


async def test_limite_por_usuario(cliente, ambiente):
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    ambiente["cfg"].rate_usuario_min = 3
    t = (await conectar(cliente, 10))["access_token"]
    codigos = [(await chamar(cliente, t, "polos_niveis_ciclos", {})).get("codigo") for _ in range(5)]
    assert codigos.count("limite") == 2
    async with ambiente["pool"].acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM mcp_audit WHERE status = 'limitado'") == 2


async def test_cache_isolado_por_usuario(cliente, ambiente):
    p = ambiente["painel"]
    p.usuario(10, kommo=100)
    p.usuario(12, kommo=120)
    for u in (10, 12):
        await liberar(ambiente["pool"], u)
    p.vendas = [{"rgm": "50000001", "nome": "A", "agente": "A", "kommo_uid": 100, "situacao": "EM CURSO", "cpf": "", "telefone": ""},
                {"rgm": "50000003", "nome": "C", "agente": "C", "kommo_uid": 120, "situacao": "EM CURSO", "cpf": "", "telefone": ""}]
    ta = (await conectar(cliente, 10))["access_token"]
    tc = (await conectar(cliente, 12))["access_token"]
    ra = await chamar(cliente, ta, "vendas_matriculas", PER)
    ra2 = await chamar(cliente, ta, "vendas_matriculas", PER)
    rc = await chamar(cliente, tc, "vendas_matriculas", PER)
    assert ra2.get("cache") is True
    assert [m["rgm"] for m in ra["dados"]["matriculas"]] == ["50000001"]
    assert [m["rgm"] for m in rc["dados"]["matriculas"]] == ["50000003"]
    # mudança de permissão invalida o cache (versão entra na chave)
    await perm.invalidar()
    assert (await chamar(cliente, ta, "vendas_matriculas", PER)).get("cache") is None


async def test_painel_ocupado_nao_sobrecarrega(cliente, ambiente):
    p = ambiente["painel"]
    p.usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    ambiente["cfg"].painel_espera_s = 0
    ambiente["cfg"].concorrencia_usuario = 10
    t = (await conectar(cliente, 10))["access_token"]
    p.chamadas.clear()
    async with limits.vaga("painel", 2), limits.vaga("painel", 2):  # as 2 vagas ocupadas
        r = await chamar(cliente, t, "precos_cursos", {"pagina": 3})
    assert r["erro"] and "ocupado" in r["erro"]
    assert not [c for c in p.chamadas if c["caminho"].endswith("/precos_cursos")]


async def test_painel_fora_do_ar(cliente, ambiente):
    p = ambiente["painel"]
    p.usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    t = (await conectar(cliente, 10))["access_token"]
    await ferramentas(cliente, t)
    p.fora_do_ar = True
    r = await chamar(cliente, t, "precos_cursos", {"pagina": 2})
    assert r["erro"]


async def test_base_de_conhecimento(cliente, ambiente):
    await _admin_ti(ambiente)
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    ambiente["kb"].docs = [{"id": 1, "titulo": "Política de bolsas", "categoria": "comercial", "texto": "Bolsa de 30%",
                            "usuarios": [10, 1]},
                           {"id": 2, "titulo": "Interno TI", "categoria": "ti", "texto": "Senha do wifi: token=abcd1234",
                            "usuarios": [1]}]
    t = (await conectar(cliente, 10))["access_token"]
    r = await chamar(cliente, t, "conhecimento_buscar", {"pergunta": "bolsa"})
    assert [d["doc_id"] for d in r["dados"]["resultados"]] == [1]
    assert (await chamar(cliente, t, "conhecimento_ler", {"doc_id": 2}))["erro"]
    # restrição só do MCP
    await cliente.post("/admin/api/conhecimento", json={"tipo": "categoria", "valor": "comercial"}, headers=token_admin(1))
    r = await chamar(cliente, t, "conhecimento_buscar", {"pergunta": "bolsa"})
    assert r["dados"]["resultados"] == []
    ta = (await conectar(cliente, 1))["access_token"]
    r = await chamar(cliente, ta, "conhecimento_ler", {"doc_id": 2})
    assert "abcd1234" not in json.dumps(r)


async def test_auditoria_registra_e_nao_guarda_token(cliente, ambiente):
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    t = (await conectar(cliente, 10))["access_token"]
    await chamar(cliente, t, "precos_cursos", {"busca": "Direito"})
    await chamar(cliente, t, "academico_resumo", {})
    async with ambiente["pool"].acquire() as conn:
        rows = [dict(r) for r in await conn.fetch("SELECT * FROM mcp_audit ORDER BY id")]
    eventos = {(r["evento"], r["status"]) for r in rows}
    assert {("login", "ok"), ("token", "emitido"), ("ferramenta", "ok"), ("ferramenta", "negado")} <= eventos
    ok = next(r for r in rows if r["ferramenta"] == "precos_cursos")
    assert ok["user_id"] == 10 and ok["escopo"] == "precos:leitura:total" and ok["duracao_ms"] is not None
    assert ok["plataforma"] == "claude" and ok["parametros"]["busca"] == "Direito"
    assert not SEM_SEGREDO.search(json.dumps(rows, default=str))


async def test_protocolo_2026_e_legado(cliente, ambiente):
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    t = (await conectar(cliente, 10))["access_token"]
    meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": {"name": "t", "version": "1"}}
    r = await rpc(cliente, t, "tools/call", {"_meta": meta, "name": "polos_niveis_ciclos", "arguments": {}},
                  protocolo="2026-07-28", headers={"Mcp-Method": "tools/call", "Mcp-Name": "polos_niveis_ciclos"})
    assert r.status_code == 200 and r.json()["result"]["isError"] is False
    r = await rpc(cliente, t, "tools/list", {"_meta": meta}, protocolo="2026-07-28", headers={"Mcp-Method": "tools/list"})
    assert r.json()["result"]["cacheScope"] == "private"
    r = await rpc(cliente, t, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                             "clientInfo": {"name": "x", "version": "1"}})
    assert r.status_code == 200 and r.json()["result"]["serverInfo"]["name"] == "painel-eduit"
    # Origin desconhecido é recusado (DNS rebinding)
    r = await rpc(cliente, t, "tools/list", headers={"Origin": "https://evil.com"})
    assert r.status_code == 403


async def test_ferramentas_tem_schema_estrito(cliente, ambiente):
    ambiente["painel"].usuario(10, kommo=100)
    await liberar(ambiente["pool"], 10)
    t = (await conectar(cliente, 10))["access_token"]
    r = await rpc(cliente, t, "tools/list")
    for tool in r.json()["result"]["tools"]:
        assert tool["inputSchema"]["additionalProperties"] is False
        assert tool["description"] and tool["annotations"]["readOnlyHint"] in (True, False)


async def test_saude(cliente, ambiente):
    await _admin_ti(ambiente)
    assert (await cliente.get("/health")).json() == {"ok": True}
    assert (await cliente.get("/ready")).status_code == 200
    r = (await cliente.get("/admin/api/saude", headers=token_admin(1))).json()
    assert r["banco"] == "ok" and r["redis"] == "ok" and r["painel"] == "ok"
    assert r["configuracao_faltando"] == []


async def test_concorrencia_muitos_usuarios(cliente, ambiente):
    """Carga leve em processo: 20 usuários x 5 chamadas; o painel nunca recebe mais que 2 ao mesmo tempo."""
    p = ambiente["painel"]
    ativos = {"agora": 0, "pico": 0}
    original = p.handler

    async def lento(request: httpx.Request):
        if "/ferramentas/" in request.url.path:
            ativos["agora"] += 1
            ativos["pico"] = max(ativos["pico"], ativos["agora"])
            await asyncio.sleep(0.02)
            try:
                return await original(request)
            finally:
                ativos["agora"] -= 1
        return await original(request)

    from app import painel

    painel.set_cliente(httpx.AsyncClient(transport=httpx.MockTransport(lento), base_url="http://painel.interno"))
    ambiente["cfg"].cache_ttl_s = 0
    ambiente["cfg"].max_clientes_dcr_ip_hora = 100
    toks = []
    for uid in range(100, 120):
        p.usuario(uid, kommo=uid)
        await liberar(ambiente["pool"], uid)
        toks.append((await conectar(cliente, uid))["access_token"])
    rs = await asyncio.gather(*[chamar(cliente, t, "precos_cursos", {"pagina": i + 1}) for t in toks for i in range(5)])
    assert ativos["pico"] <= 2
    assert sum(1 for r in rs if not r["erro"]) >= 90
    assert PUBLICA
