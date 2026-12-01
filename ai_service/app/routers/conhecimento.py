"""Gestão da base de conhecimento. Admin: tudo. Coordenador: só documentos das próprias equipes,
visíveis só para as próprias equipes. Consultor: não gerencia (consulta pelo chat)."""
from __future__ import annotations

import json

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from fastapi.responses import Response
from pydantic import BaseModel, Field

from .. import audit, db, perm
from ..config import get_config
from ..deps import usuario_atual
from ..knowledge import chunking, extract
from ..knowledge import service as ks

router = APIRouter(prefix="/api/conhecimento")


async def _gestao(u: perm.Usuario) -> ks.Gestao:
    n = await perm.nivel(u, "conhecimento_gestao")
    if n == "total":
        return ks.Gestao(True, [])
    if n == "equipe" and u.equipes:
        return ks.Gestao(False, list(u.equipes))
    await audit.registrar("acesso_negado", ator_id=u.id, ator_nome=u.username, alvo_tipo="conhecimento")
    raise HTTPException(403, "Sem permissão para gerenciar a base de conhecimento.")


def _doc(r, perms=None) -> dict:
    d = {k: r[k] for k in ("id", "title", "description", "category", "source_type", "source_ref", "original_name",
                           "mime", "size_bytes", "author_id", "author_name", "owner_team", "version", "status",
                           "index_error", "indexed_version", "publish_requested")}
    for k in ("valid_until", "created_at", "updated_at", "published_at"):
        d[k] = r[k].isoformat() if r[k] else None
    if perms is not None:
        d["visibilidade"] = perms
    return d


async def _carregar(conn, doc_id: int, g: ks.Gestao):
    r = await conn.fetchrow("SELECT * FROM ai_knowledge_documents WHERE id = $1 AND deleted_at IS NULL", doc_id)
    if not r or not ks.pode_gerir_doc(g, r):
        raise HTTPException(404, "Documento não encontrado.")
    if not g.total:
        # documento com visibilidade além das equipes do coordenador é do admin (não republica para a empresa)
        fora = await conn.fetchval(
            "SELECT 1 FROM ai_knowledge_permissions WHERE doc_id = $1 AND NOT (kind = 'equipe' AND value = ANY($2::text[]))",
            doc_id, g.equipes)
        if fora:
            raise HTTPException(404, "Documento não encontrado.")
    return r


@router.get("/docs")
async def listar(u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        if g.total:
            linhas = await conn.fetch("SELECT * FROM ai_knowledge_documents WHERE deleted_at IS NULL ORDER BY updated_at DESC")
        else:
            linhas = await conn.fetch(
                """SELECT * FROM ai_knowledge_documents d WHERE d.deleted_at IS NULL AND d.owner_team = ANY($1::text[])
                   AND NOT EXISTS (SELECT 1 FROM ai_knowledge_permissions p WHERE p.doc_id = d.id
                                   AND NOT (p.kind = 'equipe' AND p.value = ANY($1::text[])))
                   ORDER BY d.updated_at DESC""", g.equipes)
        perms: dict[int, list] = {}
        for p in await conn.fetch("SELECT doc_id, kind, value FROM ai_knowledge_permissions WHERE doc_id = ANY($1::bigint[])",
                                  [r["id"] for r in linhas]):
            perms.setdefault(p["doc_id"], []).append({"kind": p["kind"], "value": p["value"]})
        categorias = [r["category"] for r in await conn.fetch(
            "SELECT DISTINCT category FROM ai_knowledge_documents WHERE deleted_at IS NULL ORDER BY 1")]
    return {"docs": [_doc(r, perms.get(r["id"], [])) for r in linhas], "categorias": categorias,
            "gestao": {"total": g.total, "equipes": g.equipes}}


async def _conteudo(tipo: str, texto: str | None, link: str | None, arquivo: UploadFile | None
                    ) -> tuple[str, str, bytes | None, dict]:
    """(tipo final, texto extraído, bytes originais, metadados)."""
    if tipo == "link":
        if not link:
            raise HTTPException(400, "Informe o link.")
        try:
            corpo, mime = await extract.baixar_link(link)
        except extract.ConteudoInvalido as e:
            raise HTTPException(400, str(e)) from e
        return "link", corpo, None, {"source_ref": link, "mime": mime}
    if arquivo is not None and arquivo.filename:
        maximo = get_config().upload_max_mb * 1024 * 1024
        dados = await arquivo.read(maximo + 1)
        if len(dados) > maximo:
            raise HTTPException(413, f"Arquivo maior que {get_config().upload_max_mb} MB.")
        try:
            t = extract.tipo_por_nome(arquivo.filename)
            corpo = extract.extrair(t, dados)
        except extract.ConteudoInvalido as e:
            raise HTTPException(400, str(e)) from e
        return t, corpo, dados, {"original_name": arquivo.filename[:200], "mime": arquivo.content_type,
                                 "size_bytes": len(dados)}
    if texto and texto.strip():
        if len(texto) > 500_000:
            raise HTTPException(413, "Texto longo demais.")
        return ("markdown" if tipo == "markdown" else "texto"), texto.strip(), None, {"size_bytes": len(texto.encode())}
    raise HTTPException(400, "Envie um texto, um arquivo ou um link.")


def _visibilidade(bruto: str | None) -> list[dict]:
    if not bruto:
        return []
    try:
        v = json.loads(bruto)
    except ValueError as e:
        raise HTTPException(400, "Visibilidade em formato inválido.") from e
    if not isinstance(v, list):
        raise HTTPException(400, "Visibilidade em formato inválido.")
    return v


async def _gravar_perms(conn, doc_id: int, pares: list[tuple[str, str]]) -> None:
    await conn.execute("DELETE FROM ai_knowledge_permissions WHERE doc_id = $1", doc_id)
    for kind, value in pares:
        await conn.execute("INSERT INTO ai_knowledge_permissions (doc_id, kind, value) VALUES ($1,$2,$3)",
                           doc_id, kind, value)


@router.post("/docs")
async def criar(titulo: str = Form(..., max_length=200), descricao: str = Form("", max_length=2000),
                categoria: str = Form("Geral", max_length=80), tipo: str = Form("texto"),
                texto: str | None = Form(None), link: str | None = Form(None, max_length=2048),
                equipe_responsavel: str | None = Form(None, max_length=120),
                visibilidade: str | None = Form(None), validade: str | None = Form(None),
                arquivo: UploadFile | None = File(None), u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    if tipo not in ks.TIPOS:
        raise HTTPException(400, "Tipo de fonte inválido.")
    try:
        pares = ks.validar_visibilidade(g, _visibilidade(visibilidade), equipe_responsavel)
    except ks.SemPermissao as e:
        raise HTTPException(403, str(e)) from e
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    tipo_final, corpo, bruto, meta = await _conteudo(tipo, texto, link, arquivo)
    import datetime as dt

    try:
        val = dt.date.fromisoformat(validade) if validade else None
    except ValueError as e:
        raise HTTPException(400, "Validade AAAA-MM-DD.") from e
    h = chunking.hash_texto(corpo)
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            r = await conn.fetchrow(
                """INSERT INTO ai_knowledge_documents (title, description, category, source_type, source_ref,
                       original_name, mime, size_bytes, author_id, author_name, owner_team, valid_until, content_hash)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) RETURNING *""",
                titulo.strip(), descricao, categoria.strip() or "Geral", tipo_final, meta.get("source_ref"),
                meta.get("original_name"), meta.get("mime"), meta.get("size_bytes"), u.id, u.nome,
                (equipe_responsavel or "").strip() or None, val, h)
            await conn.execute(
                """INSERT INTO ai_knowledge_versions (doc_id, version, content, content_hash, file_bytes, created_by)
                   VALUES ($1, 1, $2, $3, $4, $5)""", r["id"], corpo, h, bruto, u.id)
            await _gravar_perms(conn, r["id"], pares)
    await audit.registrar("conhecimento_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="documento",
                          alvo_id=r["id"], detalhes={"criado": titulo, "tipo": tipo_final, "visibilidade": pares})
    return _doc(r, [{"kind": k, "value": v} for k, v in pares])


class Metadados(BaseModel):
    titulo: str | None = Field(default=None, max_length=200)
    descricao: str | None = Field(default=None, max_length=2000)
    categoria: str | None = Field(default=None, max_length=80)
    equipe_responsavel: str | None = Field(default=None, max_length=120)
    validade: str | None = None
    visibilidade: list[dict] | None = None


@router.patch("/docs/{doc_id}")
async def alterar(doc_id: int, d: Metadados, u: perm.Usuario = Depends(usuario_atual)):
    import datetime as dt

    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        atual = await _carregar(conn, doc_id, g)
        equipe = d.equipe_responsavel if d.equipe_responsavel is not None else atual["owner_team"]
        pares = None
        if d.visibilidade is not None or d.equipe_responsavel is not None:
            vis = d.visibilidade
            if vis is None:
                vis = [{"kind": p["kind"], "value": p["value"]} for p in await conn.fetch(
                    "SELECT kind, value FROM ai_knowledge_permissions WHERE doc_id = $1", doc_id)]
            try:
                pares = ks.validar_visibilidade(g, vis, (equipe or "").strip() or None)
            except ks.SemPermissao as e:
                raise HTTPException(403, str(e)) from e
            except ValueError as e:
                raise HTTPException(400, str(e)) from e
        try:
            val = dt.date.fromisoformat(d.validade) if d.validade else None
        except ValueError as e:
            raise HTTPException(400, "Validade AAAA-MM-DD.") from e
        async with conn.transaction():
            await conn.execute(
                """UPDATE ai_knowledge_documents SET title = COALESCE($2, title), description = COALESCE($3, description),
                       category = COALESCE($4, category), owner_team = $5,
                       valid_until = CASE WHEN $7 THEN $6 ELSE valid_until END, updated_at = NOW() WHERE id = $1""",
                doc_id, d.titulo, d.descricao, d.categoria, (equipe or "").strip() or None, val, d.validade is not None)
            if pares is not None:
                await _gravar_perms(conn, doc_id, pares)
        r = await conn.fetchrow("SELECT * FROM ai_knowledge_documents WHERE id = $1", doc_id)
        perms = [{"kind": p["kind"], "value": p["value"]} for p in await conn.fetch(
            "SELECT kind, value FROM ai_knowledge_permissions WHERE doc_id = $1", doc_id)]
    await audit.registrar("conhecimento_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="documento",
                          alvo_id=doc_id, detalhes=d.model_dump(exclude_none=True))
    return _doc(r, perms)


@router.post("/docs/{doc_id}/versao")
async def nova_versao(doc_id: int, tipo: str = Form("texto"), texto: str | None = Form(None),
                      link: str | None = Form(None, max_length=2048), arquivo: UploadFile | None = File(None),
                      u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        atual = await _carregar(conn, doc_id, g)
    tem_arquivo = arquivo is not None and bool(arquivo.filename)
    if atual["source_type"] == "link" and tipo != "link" and not tem_arquivo and not (texto or "").strip():
        tipo = "link"
    tipo_final, corpo, bruto, meta = await _conteudo(tipo, texto, link or atual["source_ref"], arquivo)
    h = chunking.hash_texto(corpo)
    if h == atual["content_hash"]:
        return {"ok": True, "sem_mudanca": True, "versao": atual["version"]}
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            v = await conn.fetchval(
                """UPDATE ai_knowledge_documents SET version = version + 1, content_hash = $2, updated_at = NOW(),
                       source_type = $3, original_name = COALESCE($4, original_name), mime = COALESCE($5, mime),
                       size_bytes = COALESCE($6, size_bytes),
                       status = CASE WHEN status IN ('publicado','aguardando_indexacao','indexando','erro')
                                     THEN 'aguardando_indexacao' ELSE status END
                   WHERE id = $1 RETURNING version""",
                doc_id, h, tipo_final, meta.get("original_name"), meta.get("mime"), meta.get("size_bytes"))
            await conn.execute(
                """INSERT INTO ai_knowledge_versions (doc_id, version, content, content_hash, file_bytes, created_by)
                   VALUES ($1,$2,$3,$4,$5,$6)""", doc_id, v, corpo, h, bruto, u.id)
            st = await conn.fetchval("SELECT status FROM ai_knowledge_documents WHERE id = $1", doc_id)
    if st == "aguardando_indexacao":
        await ks.enfileirar(doc_id)
    await audit.registrar("conhecimento_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="documento",
                          alvo_id=doc_id, detalhes={"nova_versao": v})
    return {"ok": True, "versao": v}


async def _mudar_status(doc_id: int, u: perm.Usuario, acao: str) -> dict:
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        atual = await _carregar(conn, doc_id, g)
        if acao == "publicar":
            n_perm = await conn.fetchval("SELECT COUNT(*) FROM ai_knowledge_permissions WHERE doc_id = $1", doc_id)
            if not n_perm:
                raise HTTPException(400, "Defina quem pode ver o conteúdo antes de publicar.")
            pronto = atual["indexed_version"] == atual["version"]
            await conn.execute(
                """UPDATE ai_knowledge_documents SET publish_requested = TRUE, updated_at = NOW(),
                       status = $2, published_at = CASE WHEN $2 = 'publicado' THEN NOW() ELSE published_at END
                   WHERE id = $1""", doc_id, "publicado" if pronto else "aguardando_indexacao")
            if not pronto:
                await ks.enfileirar(doc_id)
        elif acao == "despublicar":
            await conn.execute("UPDATE ai_knowledge_documents SET status = 'inativo', publish_requested = FALSE, "
                               "updated_at = NOW() WHERE id = $1", doc_id)
        elif acao == "reindexar":
            await conn.execute("UPDATE ai_knowledge_documents SET status = 'aguardando_indexacao', index_attempts = 0, "
                               "indexed_version = NULL, updated_at = NOW() WHERE id = $1", doc_id)
            await ks.enfileirar(doc_id)
        r = await conn.fetchrow("SELECT * FROM ai_knowledge_documents WHERE id = $1", doc_id)
    await audit.registrar("conhecimento_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="documento",
                          alvo_id=doc_id, detalhes={"acao": acao})
    return _doc(r)


@router.post("/docs/{doc_id}/publicar")
async def publicar(doc_id: int, u: perm.Usuario = Depends(usuario_atual)):
    return await _mudar_status(doc_id, u, "publicar")


@router.post("/docs/{doc_id}/despublicar")
async def despublicar(doc_id: int, u: perm.Usuario = Depends(usuario_atual)):
    return await _mudar_status(doc_id, u, "despublicar")


@router.post("/docs/{doc_id}/reindexar")
async def reindexar(doc_id: int, u: perm.Usuario = Depends(usuario_atual)):
    return await _mudar_status(doc_id, u, "reindexar")


@router.delete("/docs/{doc_id}")
async def apagar(doc_id: int, u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        await _carregar(conn, doc_id, g)
        async with conn.transaction():
            await conn.execute("UPDATE ai_knowledge_documents SET deleted_at = NOW(), status = 'inativo' WHERE id = $1",
                               doc_id)
            await conn.execute("DELETE FROM ai_knowledge_chunks WHERE doc_id = $1", doc_id)
    await audit.registrar("conhecimento_alterado", ator_id=u.id, ator_nome=u.username, alvo_tipo="documento",
                          alvo_id=doc_id, detalhes={"apagado": True})
    return {"ok": True}


@router.get("/docs/{doc_id}")
async def detalhe(doc_id: int, u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        r = await _carregar(conn, doc_id, g)
        versoes = await conn.fetch(
            "SELECT version, content_hash, created_by, created_at, length(content) chars, file_bytes IS NOT NULL arquivo "
            "FROM ai_knowledge_versions WHERE doc_id = $1 ORDER BY version DESC", doc_id)
        perms = [{"kind": p["kind"], "value": p["value"]} for p in await conn.fetch(
            "SELECT kind, value FROM ai_knowledge_permissions WHERE doc_id = $1", doc_id)]
        trechos = await conn.fetchval("SELECT COUNT(*) FROM ai_knowledge_chunks WHERE doc_id = $1", doc_id)
        previa = await conn.fetchval("SELECT left(content, 3000) FROM ai_knowledge_versions WHERE doc_id = $1 AND version = $2",
                                     doc_id, r["version"])
    d = _doc(r, perms)
    d.update(versoes=[{**dict(v), "created_at": v["created_at"].isoformat()} for v in versoes], trechos=trechos,
             previa=previa)
    return d


@router.get("/docs/{doc_id}/original")
async def original(doc_id: int, versao: int | None = None, u: perm.Usuario = Depends(usuario_atual)):
    g = await _gestao(u)
    async with db.pool().acquire() as conn:
        r = await _carregar(conn, doc_id, g)
        v = await conn.fetchrow("SELECT content, file_bytes FROM ai_knowledge_versions WHERE doc_id = $1 AND version = $2",
                                doc_id, versao or r["version"])
    if not v:
        raise HTTPException(404, "Versão não encontrada.")
    if v["file_bytes"] is not None:
        nome = (r["original_name"] or f"documento-{doc_id}").replace('"', "")
        return Response(v["file_bytes"], media_type="application/octet-stream",
                        headers={"Content-Disposition": f'attachment; filename="{nome}"',
                                 "X-Content-Type-Options": "nosniff"})
    return Response(v["content"], media_type="text/plain; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="documento-{doc_id}.txt"'})
