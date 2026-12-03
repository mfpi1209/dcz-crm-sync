"""Processo de fundo do assistente: indexação da base, monitoramento dos MCPs e planilhas grandes (preparo e
consultas pedidas pela API na fila do Redis, ver `planilhas/fila.py`).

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
from pathlib import Path

from . import db
from .config import get_config
from .knowledge import service as ks
from .knowledge.extract import ConteudoInvalido
from .mcp import service as mcp_service
from .planilhas import fila as planilhas_fila
from .planilhas import ingestao as planilhas_ingestao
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


MSG_ERRO_PREPARO = "Não foi possível preparar a planilha para análise. Tente enviar o arquivo de novo."


async def _reservar_planilha() -> tuple[str, str] | None:
    """Pega a planilha pendente mais antiga e a marca `preparando` (FOR UPDATE SKIP LOCKED: duas varreduras
    nunca pegam a mesma). Antes, devolve a `pendente` as que ficaram presas em `preparando` (worker que morreu)."""
    async with db.pool().acquire() as conn:
        await conn.execute(
            """UPDATE ai_attachments SET analise = 'pendente', analise_em = NOW()
               WHERE analise = 'preparando' AND analise_em < NOW() - INTERVAL '10 minutes'""")
        async with conn.transaction():
            r = await conn.fetchrow(
                """SELECT id, nome FROM ai_attachments
                   WHERE analise = 'pendente' AND apagado_em IS NULL
                   ORDER BY criado_em LIMIT 1 FOR UPDATE SKIP LOCKED""")
            if r is None:
                return None
            await conn.execute("UPDATE ai_attachments SET analise = 'preparando', analise_erro = NULL, "
                               "analise_em = NOW() WHERE id = $1", r["id"])
            return str(r["id"]), r["nome"]


async def _preparar_uma(anexo_id: str, nome: str) -> None:
    cfg = get_config()
    try:
        async with db.pool().acquire() as conn:
            dados = await conn.fetchval(
                "SELECT original FROM ai_attachment_blobs WHERE attachment_id = $1::uuid", anexo_id)
        if dados is None:
            raise ConteudoInvalido("Anexo expirado ou apagado.")
        perfil = await asyncio.wait_for(
            asyncio.to_thread(planilhas_ingestao.preparar_em_cache, anexo_id, nome, bytes(dados)),
            timeout=max(cfg.planilhas_preparo_s * 4, 60))
        estado, erro = "pronta", None
    except ConteudoInvalido as e:
        perfil, estado, erro = None, "erro", str(e)
    except Exception:  # noqa: BLE001
        log.exception("planilha %s: falha ao preparar", anexo_id)
        perfil, estado, erro = None, "erro", MSG_ERRO_PREPARO
    async with db.pool().acquire() as conn:
        await conn.execute(
            """UPDATE ai_attachments SET analise = $2, analise_erro = $3, perfil = $4, analise_em = NOW(),
                      conteudo_hash = CASE WHEN $2 = 'pronta' THEN sha256 ELSE NULL END
               WHERE id = $1::uuid""", anexo_id, estado, erro, perfil)


async def preparar_pendentes() -> int:
    """Prepara todas as planilhas `pendente` (uma por vez) e devolve quantas processou."""
    feitas = 0
    while True:
        reservada = await _reservar_planilha()
        if reservada is None:
            return feitas
        inicio = time.monotonic()
        await _preparar_uma(*reservada)
        feitas += 1
        log.info("planilha %s preparada em %.1fs", reservada[0], time.monotonic() - inicio)


async def ciclo_planilhas(parar: asyncio.Event) -> None:
    """Acordado pela fila do Redis (BRPOP de 2 s, abaixo do socket_timeout) e, de qualquer jeito, varre o banco
    a cada 30 s. Nunca morre: qualquer exceção vira log e o ciclo continua."""
    ultima_varredura = 0.0
    while not parar.is_set():
        acordou = False
        try:
            item = await redis().brpop(chave("planilhas", "preparar"), timeout=2)
            acordou = bool(item)
        except Exception:  # noqa: BLE001
            await asyncio.sleep(2)  # Redis fora: não gira à toa; a varredura do banco continua valendo
        agora = time.monotonic()
        if not acordou and agora - ultima_varredura < 30:
            continue
        ultima_varredura = agora
        try:
            await preparar_pendentes()
        except Exception:  # noqa: BLE001
            log.exception("falha no ciclo de preparo de planilhas")
            await asyncio.sleep(2)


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
        soltos = await servico.apagar_soltos(conn, criados_ha_horas=24)
    for r in soltos:
        planilhas_ingestao.apagar_cache(str(r["id"]))
    with contextlib.suppress(Exception):
        await limpar_cache_orfao()
    return len(vencidos), len(soltos)


async def limpar_cache_orfao() -> int:
    """Remove do cache local os Parquet de anexos que já não existem ou foram apagados (o dono pode apagar
    pela API, que roda em outro processo e não enxerga este disco)."""
    base = Path(get_config().planilhas_dir) / "anexos"
    if not base.is_dir():
        return 0
    ids = [p.name for p in base.iterdir() if p.is_dir() and ".novo-" not in p.name]
    if not ids:
        return 0
    async with db.pool().acquire() as conn:
        vivos = {str(r["id"]) for r in await conn.fetch(
            "SELECT id FROM ai_attachments WHERE apagado_em IS NULL AND id::text = ANY($1::text[])", ids)}
    sobras = [i for i in ids if i not in vivos]
    for i in sobras:
        planilhas_ingestao.apagar_cache(i)
    return len(sobras)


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
    await db.abrir_pool(max_size=2)  # preparo e consultas de planilha usam o banco ao mesmo tempo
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
    tarefas.append(asyncio.create_task(ciclo_planilhas(parar)))
    sem_planilhas = asyncio.Semaphore(max(1, cfg.planilhas_concorrencia))
    tarefas.append(asyncio.create_task(planilhas_fila.atender(parar, sem_planilhas)))
    tarefas.append(asyncio.create_task(ciclo_batimento(parar)))
    await parar.wait()
    for t in tarefas:
        t.cancel()
    await db.fechar_pool()


if __name__ == "__main__":
    asyncio.run(principal())
