"""Bancada local do teste de carga (máquina de dev; requirements-dev + psutil): Postgres (pgserver), Redis TCP (fakeredis), painel simulado e o
serviço real em 2 processos uvicorn. Mede CPU/RAM/conexões do serviço com 20 e 30 usuários."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import asyncpg
import psutil
import uvicorn
from fakeredis import TcpFakeServer
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

AI = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(AI))
sys.path.insert(0, str(AI / "scripts"))
from app.security import tokens  # noqa: E402

SEG_T, SEG_G = "t" * 40, "g" * 40
os.environ["ASSISTENTE_IA_TOKEN_SECRET"] = SEG_T


async def identidade(request: Request):
    uid = int(tokens.verificar(request.headers["authorization"][7:], SEG_G, aud=tokens.AUD_GATEWAY)["sub"])
    admin = uid == 1
    return JSONResponse({"user_id": uid, "username": f"u{uid}", "nome": f"Usuário {uid}",
                         "role": "admin" if admin else "viewer", "categoria": "" if admin else "Comercial",
                         "kommo_user_id": 1000 + uid, "bwipo_user_ids": [f"b{uid}"], "equipes_membro": [],
                         "paginas": ["assistente_ia"], "pode_assistente": True})


async def ferramenta(request: Request):
    await asyncio.sleep(0.08)  # como uma rota do painel com cache
    return JSONResponse({"dados": {"campanhas": [{"id": 1, "nome": "Novembro", "ativa": True}]},
                         "fonte": "Campanhas", "vazio": False})


async def saude(request: Request):
    return JSONResponse({"ok": True})


painel = Starlette(routes=[
    Route("/api/assistente/interno/identidade", identidade),
    Route("/api/assistente/interno/ferramentas/{nome}", ferramenta, methods=["POST"]),
    Route("/health", saude),
])


def servir_painel():
    uvicorn.run(painel, host="127.0.0.1", port=5099, log_level="warning")


def amostrar(pid: int, parar: threading.Event, saida: list):
    pai = psutil.Process(pid)
    vistos = {}
    while not parar.is_set():
        procs = []
        for p in [pai] + pai.children(recursive=True):
            if p.pid not in vistos:
                vistos[p.pid] = p
                p.cpu_percent(None)
            procs.append(vistos[p.pid])
        cpu = rss = 0.0
        for p in procs:
            try:
                cpu += p.cpu_percent(None)
                rss += p.memory_info().rss
            except psutil.Error:
                pass
        saida.append((cpu, rss / 1024 / 1024, len(procs)))
        time.sleep(0.5)


async def conexoes(dsn: str) -> int:
    c = await asyncpg.connect(dsn)
    n = await c.fetchval("SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = 'dcz-ai'")
    await c.close()
    return n


async def main():
    import pgserver

    srv = pgserver.get_server(tempfile.mkdtemp(prefix="carga-pg-"), cleanup_mode="stop")
    base = srv.get_uri()
    c = await asyncpg.connect(base)
    await c.execute("DROP DATABASE IF EXISTS dczai_carga")
    await c.execute("CREATE DATABASE dczai_carga")
    await c.close()
    dsn = base.rsplit("/", 1)[0] + "/dczai_carga"
    redis_srv = TcpFakeServer(("127.0.0.1", 6390), server_type="redis")
    threading.Thread(target=redis_srv.serve_forever, daemon=True).start()
    threading.Thread(target=servir_painel, daemon=True).start()
    from cryptography.fernet import Fernet

    env = dict(os.environ, AI_DATABASE_URL=dsn, AI_REDIS_URL="redis://127.0.0.1:6390/0",
               ASSISTENTE_IA_TOKEN_SECRET=SEG_T, ASSISTENTE_IA_GATEWAY_SECRET=SEG_G,
               AI_CREDENTIALS_KEY=Fernet.generate_key().decode(), AI_LLM_PROVIDER="fake",
               PAINEL_INTERNAL_URL="http://127.0.0.1:5099", AI_FAKE_DELAY_S="0.15", AI_FAKE_CHUNKS="10",
               AI_DB_POOL_MAX="2", AI_LOG_LEVEL="WARNING", AI_RATE_PER_MINUTE="100", AI_QUEUE_WAIT_S="20")
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--port", "8090",
                             "--workers", "2", "--log-level", "warning"], cwd=str(AI), env=env)
    import httpx

    try:
        async with httpx.AsyncClient(base_url="http://127.0.0.1:8090") as cli:
            for _ in range(60):
                try:
                    if (await cli.get("/health")).status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.5)
            h = {"Authorization": "Bearer " + tokens.assinar({"sub": "1"}, SEG_T, aud=tokens.AUD_SERVICO, iss="painel", vida_s=300)}
            r = await cli.put("/api/admin/config", headers=h, json={"enabled": True, "model": "simulado-1",
                                                                     "rate_per_minute": 100})
            assert r.status_code == 200, r.text
        import carga

        resultados = {}
        parado = []
        ev = threading.Event()
        t = threading.Thread(target=amostrar, args=(proc.pid, ev, parado))
        t.start()
        time.sleep(3)
        ev.set()
        t.join()
        resultados["ocioso"] = {"cpu_pct": round(sum(x[0] for x in parado[1:]) / max(len(parado) - 1, 1), 1),
                                "ram_mb": round(max(x[1] for x in parado), 1), "processos": parado[-1][2]}
        for nome, faixa, pergunta in (("20_usuarios", "101-120", "[ferramenta:painel_campanhas {}] Como estou?"),
                                      ("30_usuarios", "201-230", "[ferramenta:painel_campanhas {}] Como estou?")):
            amostras = []
            ev = threading.Event()
            t = threading.Thread(target=amostrar, args=(proc.pid, ev, amostras))
            t.start()
            conns = []

            async def vigiar_conexoes(parar):
                while not parar.is_set():
                    conns.append(await conexoes(dsn))
                    await asyncio.sleep(0.5)

            parar = asyncio.Event()
            vc = asyncio.create_task(vigiar_conexoes(parar))

            class A:
                url = "http://127.0.0.1:8090"
                usuarios = faixa
                painel = "http://127.0.0.1:5099/health"

            A.pergunta = pergunta
            r = await carga.principal(A)
            parar.set()
            await vc
            ev.set()
            t.join()
            r["cpu_pct_medio"] = round(sum(x[0] for x in amostras[1:]) / max(len(amostras) - 1, 1), 1)
            r["cpu_pct_pico"] = round(max(x[0] for x in amostras), 1)
            r["ram_mb_pico"] = round(max(x[1] for x in amostras), 1)
            r["conexoes_pg_pico"] = max(conns) if conns else None
            resultados[nome] = r
        print("RESULTADO=" + json.dumps(resultados, ensure_ascii=False))
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()


asyncio.run(main())
