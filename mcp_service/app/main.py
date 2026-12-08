"""Servidor MCP externo do painel Eduit (FastAPI + SDK oficial do MCP). Processo independente do painel.

Uso:  uvicorn app.main:app --host 0.0.0.0 --port 8095 --workers 2 --proxy-headers
Rotas: /mcp (MCP Streamable HTTP), /oauth/* e /.well-known/* (OAuth 2.1), /admin/api/* (tela do painel),
/health e /ready (sem token).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from mcp.server.auth.settings import AuthSettings
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl

from . import admin_api, audit, db, perm
from .config import get_config
from .mcp_server import Verificador, criar_servidor
from .oauth import rotas as oauth_rotas
from .oauth.sessoes import ip_do_pedido
from .privacy import RESTRITA, limpar_texto
from .redis_client import chave
from .redis_client import fechar as fechar_redis
from .redis_client import redis

log = logging.getLogger("mcp")


class FiltroLog(logging.Filter):
    """Logs passam pela mesma proteÃ§Ã£o de dados (segredos sempre; dado pessoal mascarado)."""

    def filter(self, record: logging.LogRecord) -> bool:  # noqa: A003
        # O log de acesso do uvicorn formata a linha com os próprios argumentos (IP, método, caminho, versão,
        # status): apagar `args` quebrava a formatação (08/12, "not enough values to unpack"). Ele não leva
        # corpo nem cabeçalho; o caminho passa pela proteção sem mexer na estrutura.
        if record.name == "uvicorn.access":
            if isinstance(record.args, tuple) and len(record.args) == 5:
                a = list(record.args)
                a[2] = limpar_texto(str(a[2]), RESTRITA)[:2000]
                record.args = tuple(a)
            return True
        try:
            record.msg = limpar_texto(record.getMessage(), RESTRITA)[:8000]
            record.args = ()
            if record.exc_info:  # traceback também passa pela proteção (pode trazer valores de variáveis)
                record.exc_text = limpar_texto(logging.Formatter().formatException(record.exc_info), RESTRITA)[:20000]
                record.exc_info = None
        except Exception:  # noqa: BLE001
            pass
        return True


def _instalar_filtro() -> None:
    raiz = logging.getLogger()
    alvos = [raiz, *raiz.handlers]
    for nome in ("uvicorn", "uvicorn.error", "uvicorn.access", "mcp"):
        lg = logging.getLogger(nome)
        alvos += [lg, *lg.handlers]
    for alvo in alvos:
        if not any(isinstance(f, FiltroLog) for f in alvo.filters):
            alvo.addFilter(FiltroLog())


class PortaMcp:
    """Na frente do /mcp: IP do pedido (credencial de automaÃ§Ã£o com IPs), desligamento emergencial e
    corpo limitado. O resto (token, Origin, Host) Ã© do SDK."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].rstrip("/") == "/mcp":
            cliente = scope.get("client") or ("", 0)
            ip_do_pedido.set(cliente[0] or "")
            if not await perm.servico_ativo():
                corpo = json.dumps({"erro": "O acesso externo ao painel estÃ¡ desligado."}).encode()
                await send({"type": "http.response.start", "status": 503,
                            "headers": [(b"content-type", b"application/json"), (b"retry-after", b"300")]})
                await send({"type": "http.response.body", "body": corpo})
                return
        await self.app(scope, receive, send)


async def _manutencao() -> None:
    while True:
        await asyncio.sleep(3600)
        with contextlib.suppress(Exception):
            if await redis().set(chave("limpeza"), "1", ex=82800, nx=True):
                n = await audit.limpar_antigos(get_config().audit_dias)
                log.info("auditoria: %d registros antigos apagados", n)


def criar_app() -> FastAPI:
    cfg = get_config()
    servidor = criar_servidor()
    publica = cfg.public_url or "http://127.0.0.1:8095"
    sec = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=cfg.hosts_permitidos() or ["127.0.0.1:*", "localhost:*"],
        allowed_origins=[publica] + cfg.admin_origins)
    auth = AuthSettings(issuer_url=AnyHttpUrl(publica), resource_server_url=AnyHttpUrl(f"{publica}/mcp"),
                        required_scopes=[perm.ESCOPO_LEITURA], validate_token_resource=True)
    mcp_app = servidor.streamable_http_app(streamable_http_path="/mcp", json_response=True, stateless_http=True,
                                           transport_security=sec, auth=auth, token_verifier=Verificador(),
                                           host="0.0.0.0", max_request_body_size=256 * 1024)

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        logging.basicConfig(level=os.environ.get("MCP_LOG_LEVEL", "INFO"),
                            format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        _instalar_filtro()
        faltam = cfg.problemas()
        if faltam:
            log.warning("configuraÃ§Ã£o incompleta: %s", ", ".join(faltam))
        tarefa = None
        if cfg.database_url and not getattr(app.state, "sem_banco", False):
            await db.abrir_pool()
            if os.environ.get("MCP_RUN_MIGRATIONS", "1") == "1":
                async with db.pool().acquire() as conn:
                    await db.migrar(conn)
            tarefa = asyncio.create_task(_manutencao())
        async with servidor.session_manager.run():
            yield
        if tarefa:
            tarefa.cancel()
        await db.fechar_pool()
        await fechar_redis()
        from . import painel

        await painel.fechar()

    app = FastAPI(title="MCP Painel Eduit", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def seguranca(request: Request, call_next):
        resp = await call_next(request)
        resp.headers.setdefault("X-Content-Type-Options", "nosniff")
        resp.headers.setdefault("Referrer-Policy", "no-referrer")
        resp.headers.setdefault("X-Frame-Options", "DENY")
        if not request.url.path.startswith("/.well-known/"):
            resp.headers.setdefault("Cache-Control", "no-store")
        return resp

    if cfg.admin_origins:
        app.add_middleware(CORSMiddleware, allow_origins=cfg.admin_origins, allow_credentials=False,
                           allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
                           allow_headers=["Authorization", "Content-Type"])

    from starlette.exceptions import HTTPException as StarletteHTTPException

    @app.exception_handler(StarletteHTTPException)
    async def http_erro(request: Request, exc: StarletteHTTPException):
        corpo = exc.detail if isinstance(exc.detail, dict) else {"erro": exc.detail}
        return JSONResponse(corpo, status_code=exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def validacao(request: Request, exc: RequestValidationError):
        campos = [".".join(str(p) for p in e.get("loc", [])[1:]) for e in exc.errors()]
        return JSONResponse({"erro": "Dados invÃ¡lidos.", "campos": campos}, status_code=422)

    @app.exception_handler(Exception)
    async def inesperado(request: Request, exc: Exception):
        log.exception("erro nÃ£o tratado em %s", request.url.path)
        return JSONResponse({"erro": "Erro interno do servidor MCP."}, status_code=500)

    @app.get("/health")
    async def health():
        return {"ok": True}

    @app.get("/ready")
    async def ready():
        try:
            async with db.pool().acquire() as conn:
                await conn.fetchval("SELECT 1")
            await redis().ping()
        except Exception:  # noqa: BLE001
            return JSONResponse({"ok": False}, status_code=503)
        return {"ok": True, "ativo": await perm.servico_ativo()}

    app.include_router(oauth_rotas.router)
    app.include_router(admin_api.router)
    app.mount("/", PortaMcp(mcp_app))
    app.state.servidor_mcp = servidor
    return app


app = criar_app()
