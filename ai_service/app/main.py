"""Serviço do Assistente IA (FastAPI). Processo independente do painel.

Uso:  uvicorn app.main:app --host 0.0.0.0 --port 8090 --workers 2
O processo de fundo (indexação e monitoramento) é `python -m app.worker`.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import db, runs
from .config import get_config
from .redis_client import fechar as fechar_redis
from .redis_client import redis
from .routers import admin, anexos, chat, conhecimento, integracoes, interno_mcp
from .security.redact import instalar_filtro

log = logging.getLogger("ai")


async def _manutencao() -> None:
    while True:
        await asyncio.sleep(60)
        with contextlib.suppress(Exception):
            await runs.recuperar_orfas()


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=os.environ.get("AI_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    instalar_filtro()
    cfg = get_config()
    faltam = cfg.problemas()
    if faltam:
        log.warning("configuração incompleta: %s", ", ".join(faltam))
    tarefa = None
    if cfg.database_url and not getattr(app.state, "sem_banco", False):
        await db.abrir_pool()
        if os.environ.get("AI_RUN_MIGRATIONS", "1") == "1":
            async with db.pool().acquire() as conn:
                await db.migrar(conn)
        with contextlib.suppress(Exception):
            n = await runs.recuperar_orfas()
            if n:
                log.warning("%d geração(ões) interrompida(s) marcadas como erro", n)
        tarefa = asyncio.create_task(_manutencao())
    yield
    if tarefa:
        tarefa.cancel()
    await runs.aguardar_todas(10)
    await db.fechar_pool()
    await fechar_redis()


def criar_app() -> FastAPI:
    app = FastAPI(title="Assistente IA Eduit", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    cfg = get_config()
    prefixo = os.environ.get("AI_PATH_PREFIX", "/ai").rstrip("/")
    # Antes de `seguranca`: fica por dentro dela e já vê o caminho sem o prefixo.
    app.add_middleware(anexos.LimiteDoEnvio)

    @app.middleware("http")
    async def seguranca(request: Request, call_next):
        # EasyPanel pode encaminhar /ai/... sem tirar o prefixo: o serviço aceita os dois.
        if prefixo and request.scope["path"].startswith(prefixo + "/"):
            request.scope["path"] = request.scope["path"][len(prefixo):]
        resp = await call_next(request)
        resp.headers.setdefault("X-Content-Type-Options", "nosniff")
        resp.headers.setdefault("Referrer-Policy", "no-referrer")
        resp.headers.setdefault("Cache-Control", "no-store")
        resp.headers.setdefault("X-Frame-Options", "DENY")
        return resp

    if cfg.cors_origins:
        app.add_middleware(CORSMiddleware, allow_origins=cfg.cors_origins, allow_credentials=False,
                           allow_methods=["GET", "POST", "PATCH", "PUT", "DELETE"],
                           allow_headers=["Authorization", "Content-Type", "Last-Event-ID"])

    @app.exception_handler(HTTPException)
    async def http_erro(request: Request, exc: HTTPException):
        corpo = exc.detail if isinstance(exc.detail, dict) else {"erro": exc.detail}
        return JSONResponse(corpo, status_code=exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def validacao(request: Request, exc: RequestValidationError):
        campos = [".".join(str(p) for p in e.get("loc", [])[1:]) for e in exc.errors()]
        return JSONResponse({"erro": "Dados inválidos.", "campos": campos}, status_code=422)

    import asyncpg
    from redis.exceptions import RedisError

    @app.exception_handler(RedisError)
    async def redis_fora(request: Request, exc: RedisError):
        log.error("Redis indisponível em %s: %s", request.url.path, type(exc).__name__)
        return JSONResponse({"erro": "O assistente está temporariamente indisponível (fila de controle). "
                                     "Tente de novo em instantes.", "codigo": "redis"}, status_code=503)

    @app.exception_handler(asyncpg.PostgresError)
    async def banco_erro(request: Request, exc: asyncpg.PostgresError):
        log.error("erro de banco em %s: %s", request.url.path, type(exc).__name__)
        return JSONResponse({"erro": "O banco do assistente não respondeu. Tente de novo em instantes.",
                             "codigo": "banco"}, status_code=503)

    @app.exception_handler(OSError)
    async def rede_erro(request: Request, exc: OSError):
        log.error("falha de conexão em %s: %s", request.url.path, type(exc).__name__)
        return JSONResponse({"erro": "Uma dependência do assistente está fora do ar. Tente de novo em instantes.",
                             "codigo": "dependencia"}, status_code=503)

    @app.exception_handler(Exception)
    async def inesperado(request: Request, exc: Exception):
        log.exception("erro não tratado em %s", request.url.path)
        return JSONResponse({"erro": "Erro interno do assistente."}, status_code=500)

    @app.get("/health")
    async def health():
        return {"ok": True, "ligado": cfg.enabled}

    @app.get("/ready")
    async def ready():
        try:
            async with db.pool().acquire() as conn:
                await conn.fetchval("SELECT 1")
            await redis().ping()
        except Exception:  # noqa: BLE001
            return JSONResponse({"ok": False}, status_code=503)
        return {"ok": True}

    for r in (chat.router, admin.router, admin.supervisao, integracoes.router, integracoes.retorno_oauth,
              conhecimento.router, anexos.router, anexos.supervisao, interno_mcp.router):
        app.include_router(r)
    return app


app = criar_app()
