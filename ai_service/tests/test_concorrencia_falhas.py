"""Carga e falhas com integrações simuladas: 20 usuários, sobrecarga de 30+, limites global e
individual, Redis/banco/painel/OpenAI fora do ar, recuperação após reinício e desligamento."""
from __future__ import annotations

import asyncio
import time

import pytest

from conftest import cab, esperar_fim, ligar


class ProvedorMedido:
    """Simulado com latência que mede quantas gerações rodam ao mesmo tempo."""

    def __init__(self, atraso_s=0.05, pedacos=6):
        from app.llm.provider import ProvedorSimulado

        self.base = ProvedorSimulado(atraso_s=atraso_s, pedacos=pedacos)
        self.ativas = 0
        self.pico = 0

    async def gerar(self, p):
        self.ativas += 1
        self.pico = max(self.pico, self.ativas)
        try:
            async for ev in self.base.gerar(p):
                yield ev
        finally:
            self.ativas -= 1

    async def completar(self, p):
        return await self.base.completar(p)

    async def embeddings(self, *a):
        return await self.base.embeddings(*a)

    async def modelos(self):
        return await self.base.modelos()


def _usuarios(p, n):
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    for i in range(100, 100 + n):
        p.usuario(i, kommo=1000 + i, nome=f"Consultor {i}")


sessoes_recusadas: list[int] = []


async def _rodada(cliente, uids, texto="Como estou na campanha?"):
    sessoes_recusadas.clear()
    async def um(uid):
        c = (await cliente.post("/api/conversas", json={}, headers=cab(uid))).json()
        inicio = time.monotonic()
        r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": texto}, headers=cab(uid))
        if r.status_code != 200:
            return uid, r.status_code, None, time.monotonic() - inicio
        run = r.json()["run_id"]
        for _ in range(200):  # sessão de streaming recusada (limite de sessões): espera e reconecta
            try:
                ev = await esperar_fim(cliente, uid, run, timeout=60)
                return uid, ev[-1][0], ev[-1][1], time.monotonic() - inicio
            except AssertionError as e:
                if "sessoes" not in str(e):
                    raise
                sessoes_recusadas.append(uid)
                await asyncio.sleep(0.2)
        raise AssertionError("não conseguiu sessão de streaming")

    return await asyncio.gather(*(um(u) for u in uids))


async def _vagas_livres(ambiente):
    from app import concurrency

    o = await concurrency.ocupacao()
    return o["gen:global"] == 0 and o["fila_geracao"] == 0 and o["sess"] == 0


async def test_vinte_usuarios_simultaneos(cliente, ambiente):
    from app.llm import provider

    _usuarios(ambiente["painel"], 20)
    await ligar(cliente)
    med = ProvedorMedido()
    provider.set_provedor(med)
    res = await _rodada(cliente, range(100, 120))
    assert [r[1] for r in res].count("fim") == 20, res
    assert med.pico <= 20
    tempos = sorted(r[3] for r in res)
    print(f"\n20 usuários: p50={tempos[9]:.2f}s p95={tempos[18]:.2f}s pico de gerações={med.pico}")
    assert await _vagas_livres(ambiente)
    async with ambiente["pool"].acquire() as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM ai_messages WHERE status = 'ok' AND role = 'assistant'") == 20


async def test_sobrecarga_trinta_e_cinco_usuarios_com_limite_global(cliente, ambiente):
    from app.llm import provider

    _usuarios(ambiente["painel"], 35)
    await ligar(cliente)
    cfg = ambiente["cfg"]
    cfg.max_generations, cfg.queue_max, cfg.queue_wait_s = 20, 10, 0.6
    med = ProvedorMedido(atraso_s=0.15, pedacos=6)  # ~1 s por resposta: a fila não esvazia a tempo
    provider.set_provedor(med)
    res = await _rodada(cliente, range(100, 135))
    finais = [r[1] for r in res]
    assert med.pico <= 20
    assert finais.count("fim") >= 20
    recusados = [r for r in res if r[1] == "erro"]
    assert recusados, "com 35 pedidos e capacidade 20 + fila 10, alguém precisa receber 'ocupado'"
    assert all("muitos pedidos" in r[2]["erro"] for r in recusados)
    print(f"\n35 usuários: {finais.count('fim')} respondidos, {len(recusados)} recusados com aviso, pico={med.pico}, "
          f"sessões de streaming recusadas e reconectadas={len(sessoes_recusadas)}")
    assert await _vagas_livres(ambiente)


async def test_limite_global_configuravel(cliente, ambiente):
    from app.llm import provider

    _usuarios(ambiente["painel"], 8)
    await ligar(cliente)
    ambiente["cfg"].max_generations = 3
    ambiente["cfg"].queue_wait_s = 30
    med = ProvedorMedido(atraso_s=0.03)
    provider.set_provedor(med)
    res = await _rodada(cliente, range(100, 108))
    assert [r[1] for r in res].count("fim") == 8 and med.pico == 3


async def test_redis_fora_do_ar(cliente, ambiente):
    import redis.asyncio as aioredis

    from app import redis_client

    _usuarios(ambiente["painel"], 1)
    await ligar(cliente)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(100))).json()
    redis_client.set_redis(aioredis.from_url("redis://127.0.0.1:1", socket_connect_timeout=0.2, socket_timeout=0.2))
    # histórico continua (cache e versões degradam para o banco); gerar resposta recusa com aviso claro
    assert (await cliente.get("/api/conversas", headers=cab(100))).status_code == 200
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(100))
    assert r.status_code == 503 and "indisponível" in r.json()["erro"]
    redis_client.set_redis(ambiente["redis"])
    r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "oi"}, headers=cab(100))
    assert r.status_code == 200
    await esperar_fim(cliente, 100, r.json()["run_id"])


async def test_banco_fora_do_ar(cliente, ambiente):
    from app import db

    _usuarios(ambiente["painel"], 1)

    class PoolQuebrado:
        def acquire(self):
            raise ConnectionRefusedError("banco fora")

    db.set_pool(PoolQuebrado())
    try:
        r = await cliente.get("/api/conversas", headers=cab(100))
        assert r.status_code == 503 and "não respondeu" not in r.text or r.status_code == 503
        assert "fora do ar" in r.json()["erro"] or "banco" in r.json()["erro"]
    finally:
        db.set_pool(ambiente["pool"])
    assert (await cliente.get("/api/conversas", headers=cab(100))).status_code == 200


async def test_painel_fora_do_ar(cliente, ambiente):
    _usuarios(ambiente["painel"], 1)
    ambiente["painel"].fora_do_ar = True
    r = await cliente.get("/api/conversas", headers=cab(100))
    assert r.status_code == 503 and "confirmar seu acesso" in r.json()["erro"]


async def test_painel_lento_respeita_o_limite_de_threads(cliente, ambiente):
    """No máximo AI_MAX_PAINEL_CALLS chamadas ao painel ao mesmo tempo (o painel tem 4 threads)."""
    p = ambiente["painel"]
    _usuarios(p, 6)
    await ligar(cliente)
    p.respostas["painel_campanhas"] = {"dados": {"campanhas": []}, "fonte": "Campanhas"}
    ativos = {"agora": 0, "pico": 0}
    original = p.handler

    async def lento(request):
        if "/ferramentas/" in request.url.path:
            ativos["agora"] += 1
            ativos["pico"] = max(ativos["pico"], ativos["agora"])
            await asyncio.sleep(0.2)
            try:
                return await original(request)
            finally:
                ativos["agora"] -= 1
        return await original(request)

    import httpx

    from app import painel

    painel.set_cliente(httpx.AsyncClient(transport=httpx.MockTransport(lento), base_url="http://painel.teste"))
    res = await _rodada(cliente, range(100, 106), "[ferramenta:painel_campanhas {}]")
    assert [r[1] for r in res].count("fim") == 6
    assert ativos["pico"] <= ambiente["cfg"].max_painel_calls == 2


async def test_recuperacao_apos_reinicio(cliente, ambiente):
    from app import concurrency, runs
    from app.redis_client import chave

    _usuarios(ambiente["painel"], 1)
    c = (await cliente.post("/api/conversas", json={}, headers=cab(100))).json()
    async with ambiente["pool"].acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_messages (conversation_id, user_id, role, status, run_id, heartbeat_at)
               VALUES ($1, 100, 'assistant', 'gerando', gen_random_uuid(), NOW() - INTERVAL '10 minutes')""", c["id"])
    # vaga presa de um processo que morreu (prazo vencido)
    await ambiente["redis"].zadd(chave("sem", "gen:global"), {"processo-morto": 1})
    assert await runs.recuperar_orfas() == 1
    msgs = (await cliente.get(f"/api/conversas/{c['id']}", headers=cab(100))).json()["mensagens"]
    assert msgs[0]["status"] == "erro" and "reiniciou" in msgs[0]["erro"]
    v = await concurrency.tentar("gen:global", 1)
    assert v is not None  # a vaga vencida não segura ninguém
    await v.liberar()


async def test_servico_desligado_por_variavel(cliente, ambiente):
    _usuarios(ambiente["painel"], 1)
    ambiente["cfg"].enabled = False
    assert (await cliente.get("/api/conversas", headers=cab(100))).status_code == 503
    assert (await cliente.get("/health")).json() == {"ok": True, "ligado": False}


@pytest.mark.parametrize("n", [5])
async def test_cancelamento_em_massa_libera_vagas(cliente, ambiente, n):
    from app.llm import provider

    _usuarios(ambiente["painel"], n)
    await ligar(cliente)
    provider.set_provedor(provider.ProvedorSimulado(atraso_s=0.3, pedacos=30))
    runs_ = []
    for u in range(100, 100 + n):
        c = (await cliente.post("/api/conversas", json={}, headers=cab(u))).json()
        r = await cliente.post(f"/api/conversas/{c['id']}/mensagens", json={"texto": "pergunta longa"}, headers=cab(u))
        runs_.append((u, r.json()["run_id"]))
    await asyncio.sleep(0.5)
    for u, run in runs_:
        assert (await cliente.post(f"/api/execucoes/{run}/cancelar", headers=cab(u))).status_code == 200
    fins = await asyncio.gather(*(esperar_fim(cliente, u, run) for u, run in runs_))
    assert all(f[-1][0] == "cancelada" for f in fins)
    assert await _vagas_livres(ambiente)
