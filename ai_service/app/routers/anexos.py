"""Anexos do chat: envio, download do original, miniatura e exclusão administrativa."""
from __future__ import annotations

import asyncio
from urllib.parse import quote

import anyio.to_thread
import asyncpg
from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from fastapi.responses import Response

from .. import audit, db, perm, settings_store
from ..anexos import ingestao, servico
from ..config import get_config
from ..deps import exige_admin, usuario_com_assistente_ligado
from ..knowledge.extract import ConteudoInvalido

router = APIRouter(prefix="/api/anexos")
supervisao = APIRouter(prefix="/api/supervisao")
# Decodificar imagem/PDF é pesado em CPU e memória: um por vez em cada processo.
_decodificar = asyncio.Semaphore(1)
_CABECALHOS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}


@router.post("")
async def enviar(arquivo: UploadFile = File(...), u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    s = await settings_store.todas()
    if not s.get("attachments_enabled"):
        raise HTTPException(403, "Anexos desligados pelo administrador.")
    cfg = get_config()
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


@router.get("/{anexo_id}")
async def baixar(anexo_id: str, u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    return await _servir(u, anexo_id, miniatura=False)


@router.get("/{anexo_id}/miniatura")
async def miniatura(anexo_id: str, u: perm.Usuario = Depends(usuario_com_assistente_ligado)):
    return await _servir(u, anexo_id, miniatura=True)


@supervisao.delete("/anexos/{anexo_id}")
async def apagar(anexo_id: str, request: Request, u: perm.Usuario = Depends(exige_admin)):
    a = None
    try:
        async with db.pool().acquire() as conn, conn.transaction():
            a = await conn.fetchrow("SELECT user_id, nome FROM ai_attachments WHERE id = $1::uuid", anexo_id)
            if a:
                await conn.execute("DELETE FROM ai_attachment_blobs WHERE attachment_id = $1::uuid", anexo_id)
                await conn.execute("UPDATE ai_attachments SET texto_extraido = NULL, "
                                   "apagado_em = COALESCE(apagado_em, NOW()) WHERE id = $1::uuid", anexo_id)
    except asyncpg.DataError:
        a = None  # id que não é UUID
    if not a:
        raise HTTPException(404, "Anexo não encontrado.")
    await audit.registrar("anexo_apagado", ator_id=u.id, ator_nome=u.username, alvo_tipo="anexo", alvo_id=anexo_id,
                          detalhes={"dono": a["user_id"], "nome": a["nome"]},
                          ip=request.client.host if request.client else None)
    return {"ok": True}
