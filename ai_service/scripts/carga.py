"""Teste de carga do Assistente IA (usar com integrações simuladas antes das reais).

Simula N usuários perguntando ao mesmo tempo, lê o streaming até o fim e mede a latência.
Em paralelo, mede a latência do painel (`--painel`, ex.: https://<painel>/health) antes e durante,
para comparar a degradação. Não chama a OpenAI se o serviço estiver com AI_LLM_PROVIDER=fake.

Uso:
  ASSISTENTE_IA_TOKEN_SECRET=... python scripts/carga.py --url http://127.0.0.1:8090 \
      --usuarios 101-120 --painel http://127.0.0.1:5001/health

Os ids de usuário precisam existir no painel e ter a página assistente_ia.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.security import tokens  # noqa: E402


def _token(uid: int) -> str:
    return tokens.assinar({"sub": str(uid)}, os.environ["ASSISTENTE_IA_TOKEN_SECRET"], aud=tokens.AUD_SERVICO,
                          iss="painel", vida_s=300)


async def um_usuario(cli: httpx.AsyncClient, uid: int, pergunta: str) -> dict:
    h = {"Authorization": f"Bearer {_token(uid)}"}
    inicio = time.monotonic()
    c = await cli.post("/api/conversas", json={}, headers=h)
    if c.status_code != 200:
        return {"uid": uid, "fim": f"http {c.status_code}", "s": 0}
    r = await cli.post(f"/api/conversas/{c.json()['id']}/mensagens", json={"texto": pergunta}, headers=h)
    if r.status_code != 200:
        return {"uid": uid, "fim": f"http {r.status_code}", "erro": r.text[:200], "s": time.monotonic() - inicio}
    run = r.json()["run_id"]
    primeiro = None
    for _ in range(100):
        async with cli.stream("GET", f"/api/execucoes/{run}/eventos", headers=h, timeout=180) as s:
            if s.status_code == 503:
                await asyncio.sleep(0.5)
                continue
            tipo = None
            async for linha in s.aiter_lines():
                if linha.startswith("event:"):
                    tipo = linha[6:].strip()
                    if tipo == "delta" and primeiro is None:
                        primeiro = time.monotonic() - inicio
                elif linha.startswith("data:") and tipo in ("fim", "erro", "cancelada"):
                    d = json.loads(linha[5:])
                    return {"uid": uid, "fim": tipo, "erro": d.get("erro"), "s": time.monotonic() - inicio,
                            "primeiro_s": primeiro}
    return {"uid": uid, "fim": "sem sessão", "s": time.monotonic() - inicio}


async def medir_painel(cli: httpx.AsyncClient, url: str, parar: asyncio.Event, amostras: list) -> None:
    while not parar.is_set():
        t = time.monotonic()
        try:
            await cli.get(url, timeout=10)
            amostras.append(time.monotonic() - t)
        except httpx.HTTPError:
            amostras.append(10.0)
        await asyncio.sleep(0.25)


def resumo(xs: list[float]) -> str:
    if not xs:
        return "-"
    xs = sorted(xs)
    p = lambda q: xs[min(len(xs) - 1, int(q * len(xs)))]  # noqa: E731
    return f"n={len(xs)} p50={p(0.5) * 1000:.0f}ms p95={p(0.95) * 1000:.0f}ms máx={xs[-1] * 1000:.0f}ms"


async def principal(a) -> dict:
    ini, fim = (int(x) for x in a.usuarios.split("-"))
    uids = list(range(ini, fim + 1))
    async with httpx.AsyncClient(base_url=a.url, timeout=60) as cli, httpx.AsyncClient() as cp:
        antes, durante = [], []
        if a.painel:
            parar = asyncio.Event()
            t = asyncio.create_task(medir_painel(cp, a.painel, parar, antes))
            await asyncio.sleep(5)
            parar.set()
            await t
        parar = asyncio.Event()
        tp = asyncio.create_task(medir_painel(cp, a.painel, parar, durante)) if a.painel else None
        inicio = time.monotonic()
        res = await asyncio.gather(*(um_usuario(cli, u, a.pergunta) for u in uids))
        total = time.monotonic() - inicio
        parar.set()
        if tp:
            await tp
    finais = [r["fim"] for r in res]
    out = {
        "usuarios": len(uids), "duracao_s": round(total, 2),
        "respondidas": finais.count("fim"), "recusadas": len(uids) - finais.count("fim"),
        "motivos": sorted({str(r.get("erro"))[:80] for r in res if r["fim"] != "fim"}),
        "latencia_total": resumo([r["s"] for r in res if r["fim"] == "fim"]),
        "primeiro_pedaco": resumo([r["primeiro_s"] for r in res if r.get("primeiro_s")]),
        "painel_antes": resumo(antes), "painel_durante": resumo(durante),
    }
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", required=True)
    p.add_argument("--usuarios", default="101-120")
    p.add_argument("--pergunta", default="Como está minha performance nesta campanha?")
    p.add_argument("--painel", default="")
    asyncio.run(principal(p.parse_args()))
