"""Anexos do chat: envio, download do original, miniatura e exclusão administrativa."""
from __future__ import annotations

import asyncio
from urllib.parse import quote

import anyio.to_thread
import asyncpg
from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .. import audit, concurrency, db, perm, settings_store
from ..anexos import ingestao, servico
from ..config import get_config
from ..deps import exige_admin, usuario_atual, usuario_com_assistente_ligado
from ..knowledge.extract import ConteudoInvalido

router = APIRouter(prefix="/api/anexos")
supervisao = APIRouter(prefix="/api/supervisao")
# Decodificar imagem/PDF é pesado em CPU e memória: um por vez em cada processo.
_decodificar = asyncio.Semaphore(1)
_CABECALHOS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}
MSG_GRANDE = "Arquivo grande demais."


def limite_do_corpo() -> int:
    """Teto do corpo do envio: o maior anexo aceito + 1 MB para o envelope multipart."""
    cfg = get_config()
    return (max(cfg.attach_image_max_mb, cfg.upload_max_mb) + 1) * 1024 * 1024


class LimiteDoEnvio:
    """Middleware ASGI: limita o corpo de `POST /api/anexos` ANTES do multipart ser lido (o Starlette grava o
    corpo todo em disco). Recusa na hora pelo Content-Length e conta os bytes recebidos para o corpo sem
    Content-Length ou com valor falso. Precisa ficar por dentro do middleware que tira o prefixo `/ai`."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (scope["type"] != "http" or scope.get("method") != "POST"
                or scope.get("path", "").rstrip("/") != router.prefix):
            await self.app(scope, receive, send)
            return
        limite = limite_do_corpo()
        try:
            declarado = int(Headers(scope=scope).get("content-length") or -1)
        except ValueError:
            declarado = -1
        if declarado > limite:
            await JSONResponse({"erro": MSG_GRANDE}, status_code=413, headers=_CABECALHOS)(scope, receive, send)
            return
        recebidos = 0

        async def receber() -> Message:
            nonlocal recebidos
            msg = await receive()
            if msg["type"] == "http.request":
                recebidos += len(msg.get("body", b""))
                if recebidos > limite:
                    raise HTTPException(413, MSG_GRANDE)
            return msg

        await self.app(scope, receber, send)


@router.post("")
async def enviar(arquivo: UploadFile = File(...), u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    s = await settings_store.todas()
    if not s.get("attachments_enabled"):
        raise HTTPException(403, "Anexos desligados pelo administrador.")
    cfg = get_config()
    try:
        await concurrency.limite_taxa(u.id, cfg.attach_uploads_per_min, escopo="anexo",
                                      motivo="Muitos anexos em pouco tempo. Espere um minuto e tente de novo.")
    except concurrency.Ocupado as e:
        raise HTTPException(429, {"erro": e.motivo, "codigo": e.codigo}) from e
    await servico.conferir_cota(u)
    limite = max(cfg.attach_image_max_mb, cfg.upload_max_mb) * 1024 * 1024
    dados = await arquivo.read(limite + 1)  # um byte a mais basta para a ingestão recusar com a mensagem certa
    nome = ingestao.nome_seguro(arquivo.filename or "", arquivo.content_type or "")
    try:
        async with _decodificar:
            p = await anyio.to_thread.run_sync(ingestao.preparar, nome, dados)
    except ConteudoInvalido as e:
        raise HTTPException(400, str(e)) from e
    return await servico.gravar(u, p)


async def _servir(u: perm.Usuario, anexo_id: str, *, miniatura: bool) -> Response:
    a = await servico.obter_visivel(u, anexo_id)
    if miniatura and a["tipo"] != "imagem":
        raise HTTPException(404, "Este anexo não tem miniatura.")
    async with db.pool().acquire() as conn:
        b = await conn.fetchrow("SELECT original, para_modelo FROM ai_attachment_blobs WHERE attachment_id = $1::uuid",
                                anexo_id)
    dados = (b["para_modelo"] if miniatura else b["original"]) if b else None
    if dados is None:
        raise HTTPException(410, "Anexo expirado ou apagado.")
    if a["user_id"] != u.id:
        await audit.registrar("anexo_baixado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo",
                              alvo_id=anexo_id, detalhes={"dono": a["user_id"], "nome": a["nome"]})
    if miniatura:
        mime = "image/png" if dados.startswith(b"\x89PNG") else "image/jpeg"
        disp = "inline"
    else:
        mime = a["mime"] or "application/octet-stream"
        disp = f"attachment; filename*=UTF-8''{quote(a['nome'] or 'anexo', safe='')}"
    return Response(dados, media_type=mime, headers={**_CABECALHOS, "Content-Disposition": disp})


# Ver/baixar não exige o assistente ligado: a supervisão continua com ele desligado (o acesso é de obter_visivel).
@router.get("/{anexo_id}")
async def baixar(anexo_id: str, u: perm.Usuario = Depends(usuario_atual)):
    return await _servir(u, anexo_id, miniatura=False)


@router.get("/{anexo_id}/estado")
async def estado(anexo_id: str, u: perm.Usuario = Depends(usuario_atual)):
    """Estado da preparação para análise (planilha grande): mesma visibilidade do download."""
    a = await servico.obter_visivel(u, anexo_id)
    perfil = a["perfil"]
    linhas = perfil["linhas"] if a["analise"] == "pronta" and perfil else a["linhas"]
    return JSONResponse({"analise": a["analise"], "linhas": linhas, "erro": a["analise_erro"]},
                        headers=_CABECALHOS)


@router.get("/{anexo_id}/miniatura")
async def miniatura(anexo_id: str, u: perm.Usuario = Depends(usuario_atual)):
    return await _servir(u, anexo_id, miniatura=True)


@router.delete("/{anexo_id}")
async def apagar_solto(anexo_id: str, u: perm.Usuario = Depends(usuario_atual)):
    """O dono tira da barra um anexo que ainda não foi enviado: apaga linha e bytes e libera a cota."""
    await servico.apagar_solto_do_dono(u, anexo_id)
    return {"ok": True}


@supervisao.delete("/anexos/{anexo_id}")
async def apagar(anexo_id: str, request: Request, u: perm.Usuario = Depends(exige_admin)):
    a = None
    try:
        async with db.pool().acquire() as conn, conn.transaction():
            a = await conn.fetchrow("SELECT user_id, nome FROM ai_attachments WHERE id = $1::uuid", anexo_id)
            if a:
                await servico.expirar(conn, anexo_id)
    except asyncpg.DataError:
        a = None  # id que não é UUID
    if not a:
        raise HTTPException(404, "Anexo não encontrado.")
    await audit.registrar("anexo_apagado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo", alvo_id=anexo_id,
                          detalhes={"dono": a["user_id"], "nome": a["nome"]},
                          ip=request.client.host if request.client else None)
    return {"ok": True}
