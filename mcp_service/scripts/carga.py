"""Carga controlada contra um servidor MCP já implantado (piloto), medindo o painel ao mesmo tempo.

Uso (fora do horário de pico; só ferramentas de leitura):
    python scripts/carga.py --mcp https://mcp.exemplo.com/mcp --token <token de acesso de teste> \
        --usuarios 10 --chamadas 5 --ferramenta polos_niveis_ciclos --painel https://painel.exemplo.com/health

Não guarde o token em arquivo nem no histórico do shell: prefira a variável MCP_CARGA_TOKEN.
Mede: chamadas ok / recusadas (limite, ocupado), latência p50/p95 do MCP e do /health do painel.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import time

import httpx


async def chamar(cli: httpx.AsyncClient, url: str, token: str, ferramenta: str, args: dict, i: int) -> tuple[float, str]:
    t0 = time.perf_counter()
    r = await cli.post(url, headers={"Authorization": f"Bearer {token}", "Accept": "application/json, text/event-stream",
                                     "MCP-Protocol-Version": "2025-06-18"},
                       json={"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": {"name": ferramenta, "arguments": args}})
    dt = time.perf_counter() - t0
    if r.status_code != 200:
        return dt, f"http {r.status_code}"
    res = r.json().get("result") or {}
    if res.get("isError"):
        try:
            return dt, json.loads(res["content"][0]["text"]).get("codigo") or "erro"
        except Exception:  # noqa: BLE001
            return dt, "erro"
    return dt, "ok"


async def medir_painel(cli: httpx.AsyncClient, url: str, parar: asyncio.Event, amostras: list[float]) -> None:
    while not parar.is_set():
        t0 = time.perf_counter()
        try:
            await cli.get(url, timeout=10)
            amostras.append(time.perf_counter() - t0)
        except httpx.HTTPError:
            amostras.append(10.0)
        await asyncio.sleep(0.5)


def pct(v: list[float], p: float) -> float:
    if not v:
        return 0.0
    v = sorted(v)
    return v[min(len(v) - 1, int(round(p / 100 * (len(v) - 1))))]


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mcp", required=True)
    ap.add_argument("--token", default=os.environ.get("MCP_CARGA_TOKEN", ""))
    ap.add_argument("--usuarios", type=int, default=10)
    ap.add_argument("--chamadas", type=int, default=5)
    ap.add_argument("--ferramenta", default="polos_niveis_ciclos")
    ap.add_argument("--args", default="{}")
    ap.add_argument("--painel", default="")
    a = ap.parse_args()
    if not a.token:
        raise SystemExit("Informe --token ou MCP_CARGA_TOKEN.")
    args = json.loads(a.args)
    async with httpx.AsyncClient(timeout=60) as cli:
        painel: list[float] = []
        parar = asyncio.Event()
        tarefa = asyncio.create_task(medir_painel(cli, a.painel, parar, painel)) if a.painel else None
        res = await asyncio.gather(*[chamar(cli, a.mcp, a.token, a.ferramenta, args, i)
                                     for i in range(a.usuarios * a.chamadas)])
        parar.set()
        if tarefa:
            await tarefa
    lat = [d for d, s in res if s == "ok"]
    contagem: dict[str, int] = {}
    for _, s in res:
        contagem[s] = contagem.get(s, 0) + 1
    print(json.dumps({"total": len(res), "resultado": contagem,
                      "mcp_p50_s": round(statistics.median(lat), 3) if lat else None, "mcp_p95_s": round(pct(lat, 95), 3),
                      "painel_health_p50_s": round(statistics.median(painel), 3) if painel else None,
                      "painel_health_p95_s": round(pct(painel, 95), 3) if painel else None}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
