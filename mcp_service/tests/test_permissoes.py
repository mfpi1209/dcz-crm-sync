"""Isolamento entre consultores e equipes, acesso total do admin, revogação imediata, manipulação de
parâmetros, regras por cliente e tentativas de elevação de privilégio."""
from __future__ import annotations

from conftest import PAINEL_PUB, chamar, conectar, ferramentas, liberar, rpc, token_admin

from app import perm

PER = {"dt_ini": "2026-10-01", "dt_fim": "2026-10-18"}


def _cenario(p):
    p.usuario(1, role="admin", categoria="TI")
    p.usuario(10, kommo=100, categoria="Comercial")          # consultora A
    p.usuario(11, kommo=110, categoria="Comercial")          # consultor B (mesma equipe de A)
    p.usuario(12, kommo=120, categoria="Comercial")          # consultor C (outra equipe)
    p.usuario(20, kommo=200, categoria="Supervisor Comercial")
    p.equipes = {"Equipe Sol": [10, 11], "Equipe Lua": [12]}
    p.vendas = [
        {"rgm": "50000001", "nome": "Aluno A", "agente": "A", "kommo_uid": 100, "situacao": "EM CURSO", "cpf": "12345678901", "telefone": "11987654321"},
        {"rgm": "50000002", "nome": "Aluno B", "agente": "B", "kommo_uid": 110, "situacao": "EM CURSO", "cpf": "22345678901", "telefone": "11912345678"},
        {"rgm": "50000003", "nome": "Aluno C", "agente": "C", "kommo_uid": 120, "situacao": "EM CURSO", "cpf": "32345678901", "telefone": "11999990000"},
    ]


async def _todos(ambiente):
    _cenario(ambiente["painel"])
    for uid, perfil in ((1, "admin"), (10, None), (11, None), (12, None), (20, None)):
        await liberar(ambiente["pool"], uid, perfil=perfil)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO mcp_manager_teams (user_id, equipe) VALUES (20, 'Equipe Sol')")
    await perm.invalidar()


def _rgms(r):
    return sorted(m["rgm"] for m in r["dados"]["matriculas"])


async def test_isolamento_entre_consultores(cliente, ambiente):
    await _todos(ambiente)
    ta = (await conectar(cliente, 10))["access_token"]
    tc = (await conectar(cliente, 12))["access_token"]
    assert _rgms(await chamar(cliente, ta, "vendas_matriculas", PER)) == ["50000001"]
    assert _rgms(await chamar(cliente, tc, "vendas_matriculas", PER)) == ["50000003"]
    # o escopo mandado ao painel é o próprio
    ult = [c for c in ambiente["painel"].chamadas if c["caminho"].endswith("/vendas_matriculas")][-1]
    assert ult["claims"]["escopo"]["nivel"] == "proprio" and ult["claims"]["escopo"]["kommo_uids"] == [120]


async def test_parametro_manipulado_nao_amplia_escopo(cliente, ambiente):
    await _todos(ambiente)
    ta = (await conectar(cliente, 10))["access_token"]
    for args in ({**PER, "escopo": {"nivel": "total"}}, {**PER, "kommo_uids": [110, 120]}, {**PER, "user_id": 1}):
        r = await chamar(cliente, ta, "vendas_matriculas", args)
        assert r["erro"] and r["codigo"] == "parametros"
    r = await chamar(cliente, ta, "vendas_matriculas", {"dt_ini": "2026-10-01'; DROP TABLE x;--", "dt_fim": "2026-10-18"})
    assert r["erro"] and r["codigo"] == "parametros"
    r = await chamar(cliente, ta, "vendas_matriculas", {**PER, "pagina": 10_000})
    assert r["erro"]
    # consultar RGM de outro consultor: negado pelo escopo
    ambiente["painel"].dono_rgm["50000003"] = {"rgm": "50000003", "agente": "C", "kommo_uid": 120}
    r = await chamar(cliente, ta, "vendas_consultar_rgm", {"rgm": "50000003"})
    assert r["erro"] and "fora do seu escopo" in r["erro"]


async def test_isolamento_entre_equipes_e_gestor(cliente, ambiente):
    await _todos(ambiente)
    tg = (await conectar(cliente, 20))["access_token"]
    assert _rgms(await chamar(cliente, tg, "vendas_matriculas", PER)) == ["50000001", "50000002"]
    # gestor sem equipe cadastrada: cai para "próprio" (não dá para garantir a equipe)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("DELETE FROM mcp_manager_teams WHERE user_id = 20")
    await perm.invalidar()
    assert _rgms(await chamar(cliente, tg, "vendas_matriculas", PER)) == []


async def test_admin_total(cliente, ambiente):
    await _todos(ambiente)
    t = (await conectar(cliente, 1))["access_token"]
    assert _rgms(await chamar(cliente, t, "vendas_matriculas", PER)) == ["50000001", "50000002", "50000003"]
    assert not (await chamar(cliente, t, "academico_resumo", {}))["erro"]


async def test_consultor_nao_ve_agregados_da_empresa(cliente, ambiente):
    await _todos(ambiente)
    ta = (await conectar(cliente, 10))["access_token"]
    nomes = await ferramentas(cliente, ta)
    for proibida in ("academico_resumo", "inadimplencia_resumo", "inscricoes_resumo", "sync_status", "chamados_fila",
                     "distribuicao_regras", "mcp_admin_usuarios", "mcp_admin_propor_permissao"):
        assert proibida not in nomes
        assert (await chamar(cliente, ta, proibida, {}))["erro"]


async def test_personalizacao_nao_passa_do_teto(cliente, ambiente):
    await _todos(ambiente)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO mcp_user_permissions (user_id, recurso, acao, nivel) VALUES (10, 'vendas', 'leitura', 'total')")
    await perm.invalidar()
    ta = (await conectar(cliente, 10))["access_token"]
    assert _rgms(await chamar(cliente, ta, "vendas_matriculas", PER)) == ["50000001"]


async def test_perfil_admin_no_mcp_exige_admin_no_painel(cliente, ambiente):
    await _todos(ambiente)
    await liberar(ambiente["pool"], 10, perfil="admin")  # gravado à mão no banco
    ta = (await conectar(cliente, 10))["access_token"]
    assert "academico_resumo" not in await ferramentas(cliente, ta)
    r = await cliente.put("/admin/api/usuarios/10/acesso", json={"enabled": True, "perfil": "admin", "confirmacao": "CONFIRMAR"},
                          headers=token_admin(1))
    assert r.status_code == 400


async def test_revogacao_imediata_ao_remover_acesso(cliente, ambiente):
    await _todos(ambiente)
    ta = (await conectar(cliente, 10))["access_token"]
    assert (await rpc(cliente, ta, "tools/list")).status_code == 200
    r = await cliente.put("/admin/api/usuarios/10/acesso", json={"enabled": False}, headers=token_admin(1))
    assert r.status_code == 200, r.text
    assert (await rpc(cliente, ta, "tools/list")).status_code == 401


async def test_mudanca_de_permissao_vale_na_hora(cliente, ambiente):
    await _todos(ambiente)
    ta = (await conectar(cliente, 10))["access_token"]
    assert not (await chamar(cliente, ta, "precos_cursos", {}))["erro"]
    r = await cliente.put("/admin/api/permissoes/usuario", json={"user_id": 10, "recurso": "precos", "acao": "leitura",
                                                                "nivel": "bloqueado"}, headers=token_admin(1))
    assert r.status_code == 200, r.text
    r = await chamar(cliente, ta, "precos_cursos", {})
    assert r["erro"] and "Sem permissão" in r["erro"]


async def test_ferramenta_desligada_e_cliente_bloqueado(cliente, ambiente):
    await _todos(ambiente)
    tok = await conectar(cliente, 10)
    ta = tok["access_token"]
    r = await cliente.put("/admin/api/ferramentas/precos_cursos", json={"enabled": False}, headers=token_admin(1))
    assert r.status_code == 200
    assert "precos_cursos" not in await ferramentas(cliente, ta)
    assert (await chamar(cliente, ta, "precos_cursos", {}))["codigo"] == "desligada"
    r = await cliente.put("/admin/api/clientes-regras", json={"alvo": "plataforma:claude", "recurso": "vendas",
                                                             "leitura": False, "escrita": False}, headers=token_admin(1))
    assert r.status_code == 200
    assert (await chamar(cliente, ta, "vendas_matriculas", PER))["codigo"] == "cliente"
    r = await cliente.patch(f"/admin/api/clientes/{tok['client_id']}", json={"status": "bloqueado"}, headers=token_admin(1))
    assert r.json()["conexoes_revogadas"] == 1
    assert (await rpc(cliente, ta, "tools/list")).status_code == 401


async def test_conexao_so_leitura_nao_escreve(cliente, ambiente):
    await _todos(ambiente)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO mcp_tool_settings (tool, enabled) VALUES ('chamado_abrir', TRUE)")
    await perm.invalidar()
    ta = (await conectar(cliente, 10, escopo="painel.leitura"))["access_token"]
    r = await chamar(cliente, ta, "chamado_abrir", {"setor": "Comercial", "categoria": "Acesso", "titulo": "Sem acesso ao CRM",
                                                    "descricao": "Não consigo entrar no CRM desde ontem."})
    assert r["erro"] and r["codigo"] == "escopo"


async def test_token_mcp_nao_acessa_a_api_de_gestao(cliente, ambiente):
    await _todos(ambiente)
    t = (await conectar(cliente, 1))["access_token"]
    r = await cliente.get("/admin/api/usuarios", headers={"Authorization": f"Bearer {t}"})
    assert r.status_code == 401
    r = await cliente.get("/admin/api/usuarios", headers=token_admin(10))  # consultor com token do painel
    assert r.status_code == 403
    r = await cliente.get("/admin/api/usuarios", headers=token_admin(1, vida=900))  # vida longa demais
    assert r.status_code == 401


async def test_confirmacao_reforcada_para_ampliar(cliente, ambiente):
    await _todos(ambiente)
    h = token_admin(1)
    r = await cliente.put("/admin/api/usuarios/12/acesso", json={"enabled": True, "perfil": "gestao"}, headers=h)
    assert r.status_code == 400  # trocar o perfil é mudança de privilégio
    r = await cliente.put("/admin/api/usuarios/12/acesso", json={"enabled": True, "perfil": "gestao",
                                                                "confirmacao": "CONFIRMAR"}, headers=h)
    assert r.status_code == 200
    r = await cliente.put("/admin/api/usuarios/12/acesso", json={"enabled": False, "perfil": "gestao"}, headers=h)
    assert r.status_code == 200  # tirar acesso não precisa
    r = await cliente.put("/admin/api/permissoes/perfil", json={"perfil": "consultor", "recurso": "academico",
                                                               "acao": "leitura", "nivel": "proprio"}, headers=h)
    assert r.status_code == 400 and "CONFIRMAR" in r.json()["erro"]
    r = await cliente.put("/admin/api/ferramentas/chamado_abrir", json={"enabled": True}, headers=h)
    assert r.status_code == 400
    r = await cliente.put("/admin/api/ferramentas/chamado_abrir", json={"enabled": True, "confirmacao": "CONFIRMAR"}, headers=h)
    assert r.status_code == 200


async def test_minhas_conexoes_revoga_so_as_proprias(cliente, ambiente):
    await _todos(ambiente)
    await conectar(cliente, 10)
    await conectar(cliente, 12)
    r = await cliente.get("/admin/api/minhas/conexoes", headers=token_admin(10))
    conexoes = r.json()["conexoes"]
    assert len(conexoes) == 1
    r12 = (await cliente.get("/admin/api/minhas/conexoes", headers=token_admin(12))).json()["conexoes"][0]
    assert (await cliente.post(f"/admin/api/minhas/conexoes/{r12['id']}/revogar", headers=token_admin(10))).status_code == 404
    assert (await cliente.post(f"/admin/api/minhas/conexoes/{conexoes[0]['id']}/revogar", headers=token_admin(10))).status_code == 200


async def test_cors_so_para_o_painel(cliente, ambiente):
    r = await cliente.options("/admin/api/eu", headers={"Origin": PAINEL_PUB, "Access-Control-Request-Method": "GET"})
    assert r.headers.get("access-control-allow-origin") == PAINEL_PUB
    r = await cliente.options("/admin/api/eu", headers={"Origin": "https://evil.com", "Access-Control-Request-Method": "GET"})
    assert r.headers.get("access-control-allow-origin") is None


async def test_individual_nao_liga_escrita_desligada(cliente, ambiente):
    await _todos(ambiente)
    r = await cliente.put("/admin/api/ferramentas/usuario", json={"user_id": 10, "tool": "chamado_abrir", "allowed": True,
                                                                  "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert r.status_code == 400  # a personalização só restringe
    async with ambiente["pool"].acquire() as conn:  # nem gravado direto no banco liga
        await conn.execute("INSERT INTO mcp_user_tool_permissions (user_id, tool, allowed) VALUES (10, 'chamado_abrir', TRUE)")
    await perm.invalidar()
    ta = (await conectar(cliente, 10))["access_token"]
    assert "chamado_abrir" not in await ferramentas(cliente, ta)
    ef = (await cliente.get("/admin/api/minhas/permissoes", headers=token_admin(10))).json()
    assert next(f for f in ef["ferramentas"] if f["nome"] == "chamado_abrir")["liberada"] is False
    assert next(f for f in ef["ferramentas"] if f["nome"] == "vendas_matriculas")["liberada"] is True


async def test_voltar_ao_padrao_e_apagar_regra_exigem_confirmacao(cliente, ambiente):
    await _todos(ambiente)
    h = token_admin(1)
    corpo = {"perfil": "consultor", "recurso": "precos", "acao": "leitura"}
    assert (await cliente.put("/admin/api/permissoes/perfil", json=corpo | {"nivel": "bloqueado"}, headers=h)).status_code == 200
    r = await cliente.put("/admin/api/permissoes/perfil", json=corpo | {"nivel": None}, headers=h)
    assert r.status_code == 400  # o padrão (total) amplia o bloqueio gravado
    await cliente.put("/admin/api/clientes-regras", json={"alvo": "plataforma:claude", "recurso": "vendas",
                                                          "leitura": False, "escrita": False}, headers=h)
    rid = (await cliente.get("/admin/api/clientes", headers=h)).json()["regras"]
    rid = next(x["id"] for x in rid if x["alvo"] == "plataforma:claude")
    assert (await cliente.delete(f"/admin/api/clientes-regras/{rid}", headers=h)).status_code == 400
    assert (await cliente.delete(f"/admin/api/clientes-regras/{rid}?confirmacao=CONFIRMAR", headers=h)).status_code == 200
    r = await cliente.get("/admin/api/rota-que-nao-existe", headers=h)
    assert r.status_code == 404
