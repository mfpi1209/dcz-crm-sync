"""Processo de fundo do assistente: indexação da base e monitoramento dos MCPs.

Separado do processo web e com prioridade menor (nice 10): indexar documentos nunca disputa
CPU com as respostas. Concorrência limitada (AI_INDEX_CONCURRENCY, padrão 1).
Fila: Redis (acorda o processo) + banco (fonte da verdade; documento esquecido na fila do
Redis é achado pela varredura a cada 30 s). Documento preso em "indexando" volta sozinho.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import time

from . import db
from .config import get_config
from .knowledge import service as ks
from .mcp import service as mcp_service
from .redis_client import chave, redis
from .security.redact import instalar_filtro

log = logging.getLogger("ai.worker")


async def proximo_do_banco() -> int | None:
    async with db.pool().acquire() as conn:
        return await conn.fetchval(
            """SELECT id FROM ai_knowledge_documents WHERE status = 'aguardando_indexacao' AND deleted_at IS NULL
               ORDER BY updated_at LIMIT 1""")


async def ciclo_indexacao(parar: asyncio.Event, sem: asyncio.Semaphore) -> None:
    ultima_varredura = 0.0
    while not parar.is_set():
        doc_id = None
        with contextlib.suppress(Exception):
            # abaixo do socket_timeout (5 s) do cliente Redis, senão a espera estoura como erro
            item = await redis().brpop(chave("idx", "fila"), timeout=2)
            if item:
                doc_id = int(item[1])
        if doc_id is None and time.monotonic() - ultima_varredura > 30:
            ultima_varredura = time.monotonic()
            with contextlib.suppress(Exception):
                await ks.recuperar_presos()
            doc_id = await proximo_do_banco()
        if doc_id is None:
            continue
        async with sem:
            inicio = time.monotonic()
            resultado = await ks.indexar(doc_id)
            log.info("documento %s: %s em %.1fs", doc_id, resultado, time.monotonic() - inicio)


def bater() -> None:
    """Batimento lido pelo HEALTHCHECK (app/healthcheck.py): o worker não abre porta."""
    from .healthcheck import ARQUIVO_BATIMENTO

    with contextlib.suppress(OSError):
        with open(ARQUIVO_BATIMENTO, "w", encoding="ascii") as f:
            f.write(str(int(time.time())))


async def ciclo_batimento(parar: asyncio.Event) -> None:
    while not parar.is_set():
        bater()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(parar.wait(), timeout=30)


async def ciclo_monitoramento(parar: asyncio.Event) -> None:
    intervalo = int(os.environ.get("AI_MCP_CHECK_MIN", "10")) * 60
    while not parar.is_set():
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(parar.wait(), timeout=intervalo)
        if parar.is_set():
            return
        with contextlib.suppress(Exception):
            await mcp_service.verificar_todas()


async def limpar_anexos() -> tuple[int, int]:
    """Anexo vencido perde o conteúdo (a linha fica, marcada como apagada); anexo solto há mais de 24 h some."""
    from .anexos import servico

    async with db.pool().acquire() as conn:
        vencidos = [str(r["id"]) for r in await conn.fetch(
            "SELECT id FROM ai_attachments WHERE apagado_em IS NULL AND expira_em < NOW()")]
        for aid in vencidos:
            async with conn.transaction():
                await servico.expirar(conn, aid)
        soltos = await conn.fetch(
            """DELETE FROM ai_attachments a WHERE a.conversation_id IS NULL AND a.criado_em < NOW() - INTERVAL '24 hours'
               AND NOT EXISTS (SELECT 1 FROM ai_message_attachments ma WHERE ma.attachment_id = a.id) RETURNING a.id""")
    return len(vencidos), len(soltos)


async def ciclo_anexos(parar: asyncio.Event) -> None:
    intervalo = float(os.environ.get("AI_ATTACH_CLEAN_HOURS", "6")) * 3600
    espera = 60.0  # o primeiro ciclo roda 60 s depois de subir
    while not parar.is_set():
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(parar.wait(), timeout=espera)
        if parar.is_set():
            return
        espera = intervalo
        try:
            vencidos, soltos = await limpar_anexos()
            if vencidos or soltos:
                log.info("anexos: %d vencidos, %d soltos apagados", vencidos, soltos)
        except Exception:  # noqa: BLE001
            log.exception("falha na limpeza de anexos")


async def principal() -> None:
    logging.basicConfig(level=os.environ.get("AI_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    instalar_filtro()
    bater()  # já conta como vivo durante as migrations do boot
    with contextlib.suppress(Exception):
        os.nice(10)
    cfg = get_config()
    await db.abrir_pool(max_size=1)
    async with db.pool().acquire() as conn:
        await db.migrar(conn)
    parar = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, parar.set)
    sem = asyncio.Semaphore(max(1, cfg.index_concurrency))
    log.info("processo de fundo no ar (indexação: %d por vez)", cfg.index_concurrency)
    tarefas = [asyncio.create_task(ciclo_indexacao(parar, sem)) for _ in range(max(1, cfg.index_concurrency))]
    tarefas.append(asyncio.create_task(ciclo_monitoramento(parar)))
    tarefas.append(asyncio.create_task(ciclo_anexos(parar)))
    tarefas.append(asyncio.create_task(ciclo_batimento(parar)))
    await parar.wait()
    for t in tarefas:
        t.cancel()
    await db.fechar_pool()


if __name__ == "__main__":
    asyncio.run(principal())
