"""Escrita: nasce desligada, operacional direto (sem repetir), sensível/destrutiva/privilégio com
confirmação no painel, expiração, estado mudado, idempotência e elevação de privilégio."""
from __future__ import annotations

from conftest import chamar, conectar, ferramentas, ligar_ferramenta, liberar, token_admin

from app import perm

CHAMADO = {"setor": "Comercial", "categoria": "Acesso", "titulo": "Sem acesso ao CRM",
           "descricao": "Não consigo entrar no CRM desde ontem."}


async def _base(ambiente):
    p = ambiente["painel"]
    p.usuario(1, role="admin", categoria="TI")
    p.usuario(2, role="admin", categoria="Diretoria")
    p.usuario(10, kommo=100)
    for uid, perfil in ((1, "admin"), (2, "admin"), (10, None)):
        await liberar(ambiente["pool"], uid, perfil=perfil)
    p.dono_rgm["50000001"] = {"rgm": "50000001", "agente": "A", "kommo_uid": 100}


async def test_escrita_nasce_desligada(cliente, ambiente):
    await _base(ambiente)
    t = (await conectar(cliente, 1))["access_token"]
    nomes = await ferramentas(cliente, t)
    for f in ("chamado_abrir", "venda_creditar_consultor", "venda_desfazer_decisao", "sync_bwipo_incremental",
              "lead_atualizar_bwipo", "mcp_admin_propor_permissao"):
        assert f not in nomes
        assert (await chamar(cliente, t, f, {}))["codigo"] == "desligada"


async def test_operacional_direto_sem_repetir(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "chamado_abrir")
    t = (await conectar(cliente, 10))["access_token"]
    r1 = await chamar(cliente, t, "chamado_abrir", CHAMADO)
    assert not r1["erro"] and r1["dados"]["protocolo"] == "TI-1"
    r2 = await chamar(cliente, t, "chamado_abrir", CHAMADO)
    assert "nada foi executado de novo" in r2["aviso"]
    acoes = [c for c in ambiente["painel"].chamadas if "/acoes/" in c["caminho"]]
    assert len(acoes) == 1 and acoes[0]["claims"]["acao"] == "escrita"


async def _pendente(cliente, ambiente, uid=1, ferramenta="venda_creditar_consultor", args=None):
    await ligar_ferramenta(ambiente["pool"], ferramenta)
    t = (await conectar(cliente, uid))["access_token"]
    args = args or {"rgm": "50000001", "kommo_uid": 110, "nome_consultor": "Bruno"}
    r = await chamar(cliente, t, ferramenta, args)
    assert not r["erro"], r
    return t, r["dados"]


async def test_sensivel_vira_pendente_e_so_o_solicitante_confirma(cliente, ambiente):
    await _base(ambiente)
    t, pend = await _pendente(cliente, ambiente)
    assert pend["status"] == "pendente" and pend["previa"]["antes"]["agente"] == "A"
    assert ambiente["painel"].dono_rgm["50000001"]["agente"] == "A"  # nada executado
    # pedir de novo não duplica
    r = await chamar(cliente, t, "venda_creditar_consultor", {"rgm": "50000001", "kommo_uid": 110, "nome_consultor": "Bruno"})
    assert r["dados"]["acao_id"] == pend["acao_id"]
    # outro usuário (mesmo admin) não confirma a ação de outra pessoa
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(2))
    assert r.status_code == 404
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.status_code == 200 and r.json()["status"] == "executada", r.text
    assert ambiente["painel"].dono_rgm["50000001"]["agente"] == "Bruno"
    # confirmar de novo não executa outra vez (idempotente)
    antes = len([c for c in ambiente["painel"].chamadas if "/acoes/" in c["caminho"]])
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.json()["status"] == "executada"
    assert len([c for c in ambiente["painel"].chamadas if "/acoes/" in c["caminho"]]) == antes
    st = await chamar(cliente, t, "acao_status", {"acao_id": pend["acao_id"]})
    assert st["dados"]["status"] == "executada" and st["dados"]["resultado"]["user_id"] == 110


async def test_estado_mudou_nao_executa(cliente, ambiente):
    await _base(ambiente)
    _t, pend = await _pendente(cliente, ambiente)
    ambiente["painel"].dono_rgm["50000001"] = {"rgm": "50000001", "agente": "Z", "kommo_uid": 100}
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.json()["status"] == "estado_mudou"
    assert ambiente["painel"].dono_rgm["50000001"]["agente"] == "Z"


async def test_destrutiva_exige_codigo(cliente, ambiente):
    await _base(ambiente)
    _t, pend = await _pendente(cliente, ambiente, ferramenta="venda_desfazer_decisao", args={"rgm": "50000001"})
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={"codigo": "ERRADO"},
                           headers=token_admin(1))
    assert r.status_code == 400
    async with ambiente["pool"].acquire() as conn:
        codigo = await conn.fetchval("SELECT codigo FROM mcp_pending_actions WHERE id = $1::uuid", pend["acao_id"])
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={"codigo": codigo.lower()},
                           headers=token_admin(1))
    assert r.json()["status"] == "executada"


async def test_expirada(cliente, ambiente):
    await _base(ambiente)
    _t, pend = await _pendente(cliente, ambiente)
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("UPDATE mcp_pending_actions SET expira_em = NOW() - INTERVAL '1 minute' WHERE id = $1::uuid",
                           pend["acao_id"])
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.status_code == 410


async def test_permissao_revalidada_na_confirmacao(cliente, ambiente):
    await _base(ambiente)
    _t, pend = await _pendente(cliente, ambiente)
    await ligar_ferramenta(ambiente["pool"], "venda_creditar_consultor", False)  # admin desligou no meio
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.json()["status"] == "negada"
    assert ambiente["painel"].dono_rgm["50000001"]["agente"] == "A"


async def test_conexao_revogada_antes_de_confirmar(cliente, ambiente):
    await _base(ambiente)
    _t, pend = await _pendente(cliente, ambiente)
    r = await cliente.post("/admin/api/usuarios/1/revogar-tudo", headers=token_admin(2))
    assert r.json()["revogadas"] == 1
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={}, headers=token_admin(1))
    assert r.json()["status"] == "negada"


async def test_privilegio_para_si_exige_outro_admin(cliente, ambiente):
    await _base(ambiente)
    args = {"user_id": 1, "tipo": "nivel", "recurso": "vendas", "acao": "escrita", "nivel": "total",
            "justificativa": "teste de elevação"}
    t, pend = await _pendente(cliente, ambiente, ferramenta="mcp_admin_propor_permissao", args=args)
    assert pend["status"] == "pendente" and "outro administrador" in pend["mensagem"]
    # não dá para confirmar pela área do usuário, nem pelo próprio admin
    assert (await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={},
                               headers=token_admin(1))).status_code == 404
    async with ambiente["pool"].acquire() as conn:
        codigo = await conn.fetchval("SELECT codigo FROM mcp_pending_actions WHERE id = $1::uuid", pend["acao_id"])
    r = await cliente.post(f"/admin/api/acoes/{pend['acao_id']}/confirmar", json={"codigo": codigo}, headers=token_admin(1))
    assert r.status_code == 403
    r = await cliente.post(f"/admin/api/acoes/{pend['acao_id']}/confirmar", json={"codigo": codigo}, headers=token_admin(2))
    assert r.json()["status"] == "executada", r.text
    async with ambiente["pool"].acquire() as conn:
        assert await conn.fetchval("SELECT nivel FROM mcp_user_permissions WHERE user_id = 1 AND recurso = 'vendas' "
                                   "AND acao = 'escrita'") == "total"
    # não existe ferramenta MCP que confirme
    assert "confirmar" not in " ".join(await ferramentas(cliente, t))


async def test_consultor_nao_propoe_privilegio(cliente, ambiente):
    await _base(ambiente)
    await ligar_ferramenta(ambiente["pool"], "mcp_admin_propor_permissao")
    t = (await conectar(cliente, 10))["access_token"]
    r = await chamar(cliente, t, "mcp_admin_propor_permissao", {"user_id": 10, "tipo": "acesso", "habilitar": True,
                                                                "justificativa": "quero mais"})
    assert r["erro"] and "administradores" in r["erro"]
    async with ambiente["pool"].acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM mcp_pending_actions") == 0


async def test_revogar_sessoes_pelo_mcp(cliente, ambiente):
    await _base(ambiente)
    t10 = (await conectar(cliente, 10))["access_token"]
    _t, pend = await _pendente(cliente, ambiente, ferramenta="mcp_admin_revogar_sessoes",
                               args={"user_id": 10, "motivo": "saiu da empresa"})
    assert pend["previa"]["antes"]["conexoes_ativas"] == 1
    async with ambiente["pool"].acquire() as conn:
        codigo = await conn.fetchval("SELECT codigo FROM mcp_pending_actions WHERE id = $1::uuid", pend["acao_id"])
    r = await cliente.post(f"/admin/api/minhas/acoes/{pend['acao_id']}/confirmar", json={"codigo": codigo},
                           headers=token_admin(1))
    assert r.json().get("resultado", {}).get("conexoes_revogadas") == 1, r.json()
    from conftest import rpc

    assert (await rpc(cliente, t10, "tools/list")).status_code == 401
    assert perm  # usado
