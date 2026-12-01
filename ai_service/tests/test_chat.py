"""Fluxo completo do chat: token do painel → serviço → banco → streaming → histórico."""
from __future__ import annotations

import asyncio

from conftest import cab, esperar_fim, ligar, token


def _usuarios(p):
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, bwipo=["b10"], nome="Consultor A")
    p.usuario(11, kommo=111, bwipo=["b11"], nome="Consultor B")


async def test_sem_token_e_token_invalido(cliente, ambiente):
    _usuarios(ambiente["painel"])
    assert (await cliente.get("/api/conversas")).status_code == 401
    r = await cliente.get("/api/conversas", headers={"Authorization": "Bearer abc.def.ghi"})
    assert r.status_code == 401
    falso = token(10, segredo="z" * 40)
    assert (await cliente.get("/api/conversas", headers={"Authorization": f"Bearer {falso}"})).status_code == 401
    vencido = token(10, vida=-100)
    assert (await cliente.get("/api/conversas", headers={"Authorization": f"Bearer {vencido}"})).status_code == 401


async def test_sem_pagina_no_painel_nao_entra(cliente, ambiente):
    ambiente["painel"].usuario(20, pode=False)
    r = await cliente.get("/api/conversas", headers=cab(20))
    assert r.status_code == 403


async def test_desligado_bloqueia_conversa_mas_nao_a_gestao(cliente, ambiente):
    _usuarios(ambiente["painel"])
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(10))
    assert r.status_code == 503
    assert (await cliente.get("/api/admin/config", headers=cab(1))).status_code == 200


async def test_fluxo_completo_com_streaming_e_historico(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "Quanto vendi hoje?"}, headers=cab(10))
    assert r.status_code == 200, r.text
    run = r.json()
    assert run["titulo"] == "Quanto vendi hoje?"
    eventos = await esperar_fim(cliente, 10, run["run_id"])
    tipos = [t for t, _ in eventos]
    assert "delta" in tipos and tipos[-1] == "fim"
    texto = "".join(d["t"] for t, d in eventos if t == "delta")
    assert "Quanto vendi hoje?" in texto
    conv = (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(10))).json()
    assert [m["papel"] for m in conv["mensagens"]] == ["user", "assistant"]
    assert conv["mensagens"][1]["status"] == "ok"
    assert conv["mensagens"][1]["conteudo"] == texto
    lista = (await cliente.get("/api/conversas", headers=cab(10))).json()["conversas"]
    assert lista[0]["titulo"] == "Quanto vendi hoje?"
    # busca no histórico (título e conteúdo)
    assert len((await cliente.get("/api/conversas?busca=vendi", headers=cab(10))).json()["conversas"]) == 1
    assert len((await cliente.get("/api/conversas?busca=inexistente", headers=cab(10))).json()["conversas"]) == 0
    # uso registrado com os tokens devolvidos pelo provedor
    async with ambiente["pool"].acquire() as conn:
        n = await conn.fetchval("SELECT COUNT(*) FROM ai_usage WHERE user_id = 10 AND kind = 'resposta'")
    assert n == 1


async def test_renomear_excluir_e_idor(cliente, ambiente):
    _usuarios(ambiente["painel"])
    c = (await cliente.post("/api/conversas", json={"titulo": "Minha"}, headers=cab(10))).json()
    # outro consultor não vê, não renomeia, não exclui
    assert (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(11))).status_code == 404
    assert (await cliente.patch(f"/api/conversas/{c['id']}", json={"titulo": "x"}, headers=cab(11))).status_code == 404
    assert (await cliente.delete(f"/api/conversas/{c['id']}", headers=cab(11))).status_code == 404
    assert (await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "a"}, headers=cab(11))).status_code in (404, 503)
    assert (await cliente.patch(f"/api/conversas/{c['id']}", json={"titulo": "Renomeada"}, headers=cab(10))).status_code == 200
    assert (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(10))).json()["titulo"] == "Renomeada"
    assert (await cliente.delete(f"/api/conversas/{c['id']}", headers=cab(10))).status_code == 200
    assert (await cliente.get("/api/conversas", headers=cab(10))).json()["conversas"] == []


async def test_uma_geracao_por_usuario_e_cancelamento(cliente, ambiente):
    from app.llm import provider

    provider.set_provedor(provider.ProvedorSimulado(atraso_s=0.3, pedacos=20))
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    r1 = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "primeira pergunta longa"}, headers=cab(10))
    assert r1.status_code == 200
    r2 = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "segunda"}, headers=cab(10))
    assert r2.status_code == 409
    assert r2.json()["codigo"] == "usuario_ocupado"
    # outro usuário não cancela
    assert (await cliente.post(f"/api/execucoes/{r1.json()['run_id']}/cancelar", headers=cab(11))).status_code == 404
    await asyncio.sleep(0.5)
    assert (await cliente.post(f"/api/execucoes/{r1.json()['run_id']}/cancelar", headers=cab(10))).status_code == 200
    eventos = await esperar_fim(cliente, 10, r1.json()["run_id"])
    assert eventos[-1][0] == "cancelada"
    conv = (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(10))).json()
    assert conv["mensagens"][-1]["status"] == "cancelada"
    # depois de cancelar, a vaga do usuário volta
    r3 = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "terceira"}, headers=cab(10))
    assert r3.status_code == 200


async def test_erro_da_openai_e_tentar_de_novo(cliente, ambiente):
    from app.llm import provider

    _usuarios(ambiente["painel"])
    await ligar(cliente)
    provider.set_provedor(provider.ProvedorSimulado(falhar="A OpenAI não respondeu. Tente de novo."))
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    run = (await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "pergunta"}, headers=cab(10))).json()
    eventos = await esperar_fim(cliente, 10, run["run_id"])
    assert eventos[-1][0] == "erro"
    assert "OpenAI" in eventos[-1][1]["erro"]
    provider.set_provedor(provider.ProvedorSimulado())
    r = await cliente.post(f"/api/mensagens/{run['mensagem_id']}/tentar-de-novo", headers=cab(10))
    assert r.status_code == 200
    eventos = await esperar_fim(cliente, 10, r.json()["run_id"])
    assert eventos[-1][0] == "fim"


async def test_avaliacao_negativa_vira_lacuna(cliente, ambiente):
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    run = (await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "qual a regra do PIX?"}, headers=cab(10))).json()
    await esperar_fim(cliente, 10, run["run_id"])
    assert (await cliente.post(f"/api/mensagens/{run['mensagem_id']}/avaliacao", json={"nota": -1, "comentario": "errado"},
                               headers=cab(11))).status_code == 404
    assert (await cliente.post(f"/api/mensagens/{run['mensagem_id']}/avaliacao", json={"nota": -1, "comentario": "errado"},
                               headers=cab(10))).status_code == 200
    lac = (await cliente.get("/api/supervisao/lacunas", headers=cab(1))).json()["lacunas"]
    assert lac and lac[0]["question"] == "qual a regra do PIX?" and lac[0]["reason"] == "avaliacao_negativa"


async def test_stream_sobrevive_ao_redis_estourar_o_tempo(cliente, ambiente, monkeypatch):
    """Produção (01/12/2026): o cliente Redis tem socket_timeout de 5 s e o XREAD esperava 5000 ms.
    Com o modelo 5 s calado (pensando ou numa ferramenta) o Redis estourava, o stream mandava
    "erro" e a tela ficava presa em "Pensando". Agora a espera é menor e o estouro só repete."""
    from redis.exceptions import ConnectionError as RedisConexao
    from redis.exceptions import TimeoutError as RedisTimeout

    from app.redis_client import redis
    from app.routers import chat

    assert chat.ESPERA_EVENTO_MS < 5000  # abaixo do socket_timeout do cliente Redis
    _usuarios(ambiente["painel"])
    await ligar(cliente)
    r = redis()
    original = r.xread
    vez = {"n": 0}

    async def xread_instavel(streams, count=None, block=None):
        vez["n"] += 1
        if vez["n"] == 1:
            raise RedisTimeout("Timeout reading from socket")
        if vez["n"] == 2:
            raise RedisConexao("conexão caiu")
        return await original(streams, count=count, block=block)

    monkeypatch.setattr(r, "xread", xread_instavel)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    run = (await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(10))).json()
    tipos = [t for t, _ in await esperar_fim(cliente, 10, run["run_id"])]
    assert "erro" not in tipos and tipos[-1] == "fim"


async def test_redis_fora_fecha_o_stream_sem_marcar_erro(cliente, ambiente, monkeypatch):
    """Redis fora de vez: o stream fecha sem "erro" (a resposta pode estar sendo gerada);
    a tela reconecta a partir do último evento."""
    from redis.exceptions import ConnectionError as RedisConexao

    from app.redis_client import redis

    _usuarios(ambiente["painel"])
    await ligar(cliente)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(10))).json()
    run = (await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(10))).json()
    await esperar_fim(cliente, 10, run["run_id"])

    async def xread_fora(*a, **k):
        raise RedisConexao("fora")

    monkeypatch.setattr(redis(), "xread", xread_fora)
    assert await esperar_fim(cliente, 10, run["run_id"]) == []
