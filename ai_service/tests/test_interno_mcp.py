"""Base de conhecimento para o MCP externo (08/12/2026): token próprio, visibilidade igual à do chat,
restrições do MCP no SQL e só documentos publicados."""
from __future__ import annotations

from app.security import tokens

SEG_KB = "k" * 40


def _tok(uid: int, segredo: str = SEG_KB, aud: str = "dcz-ai-kb", iss: str = "dcz-mcp", vida: int = 60) -> dict:
    return {"Authorization": "Bearer " + tokens.assinar({"sub": str(uid)}, segredo, aud=aud, iss=iss, vida_s=vida)}


async def _doc(pool, titulo, texto, *, categoria="Geral", status="publicado", visivel=("todos", "")):
    async with pool.acquire() as conn:
        did = await conn.fetchval(
            """INSERT INTO ai_knowledge_documents (title, category, source_type, author_id, status, indexed_version,
                   publish_requested) VALUES ($1, $2, 'texto', 1, $3, 1, TRUE) RETURNING id""", titulo, categoria, status)
        await conn.execute("INSERT INTO ai_knowledge_versions (doc_id, version, content, content_hash, created_by) "
                           "VALUES ($1, 1, $2, 'h', 1)", did, texto)
        await conn.execute("INSERT INTO ai_knowledge_chunks (doc_id, version, ord, content, content_hash) "
                           "VALUES ($1, 1, 0, $2, 'h')", did, texto)
        if visivel:
            await conn.execute("INSERT INTO ai_knowledge_permissions (doc_id, kind, value) VALUES ($1, $2, $3)", did, *visivel)
    return did


async def test_rota_desligada_sem_segredo(cliente, ambiente):
    ambiente["cfg"].mcp_kb_secret = ""
    r = await cliente.post("/api/interno/mcp/conhecimento/buscar", json={"pergunta": "bolsa"}, headers=_tok(10))
    assert r.status_code == 404


async def test_token_errado(cliente, ambiente):
    ambiente["cfg"].mcp_kb_secret = SEG_KB
    for h in (_tok(10, segredo="z" * 40), _tok(10, aud="dcz-ai"), _tok(10, iss="painel"), _tok(10, vida=300), {}):
        r = await cliente.post("/api/interno/mcp/conhecimento/buscar", json={"pergunta": "bolsa"}, headers=h)
        assert r.status_code == 403


async def test_busca_respeita_visibilidade_e_restricoes(cliente, ambiente):
    ambiente["cfg"].mcp_kb_secret = SEG_KB
    p = ambiente["painel"]
    p.usuario(10, categoria="Comercial", kommo=110)
    pool = ambiente["pool"]
    a = await _doc(pool, "Política de bolsas", "A bolsa de estudos comercial é de 30 por cento", categoria="comercial")
    await _doc(pool, "Rascunho bolsas", "bolsa secreta em rascunho", status="rascunho")
    await _doc(pool, "Bolsas da diretoria", "bolsa da diretoria", visivel=("usuario", "99"))
    r = await cliente.post("/api/interno/mcp/conhecimento/buscar", json={"pergunta": "bolsa"}, headers=_tok(10))
    assert r.status_code == 200, r.text
    assert [x["doc_id"] for x in r.json()["resultados"]] == [a]
    r = await cliente.post("/api/interno/mcp/conhecimento/buscar",
                           json={"pergunta": "bolsa", "excluir_categorias": ["comercial"]}, headers=_tok(10))
    assert r.json()["resultados"] == []
    r = await cliente.post("/api/interno/mcp/conhecimento/buscar",
                           json={"pergunta": "bolsa", "excluir_docs": [a]}, headers=_tok(10))
    assert r.json()["resultados"] == []
    r = await cliente.post("/api/interno/mcp/conhecimento/ler", json={"doc_id": a, "limite": 200}, headers=_tok(10))
    assert r.status_code == 200 and r.json()["texto"].startswith("A bolsa")
    r = await cliente.post("/api/interno/mcp/conhecimento/buscar", json={"pergunta": "bolsa", "campo_extra": 1},
                           headers=_tok(10))
    assert r.status_code in (200, 422)  # campo extra ignorado pelo modelo; nunca amplia acesso


async def test_ler_documento_invisivel_404(cliente, ambiente):
    ambiente["cfg"].mcp_kb_secret = SEG_KB
    ambiente["painel"].usuario(10, categoria="Comercial", kommo=110)
    d = await _doc(ambiente["pool"], "Só do 99", "texto", visivel=("usuario", "99"))
    r = await cliente.post("/api/interno/mcp/conhecimento/ler", json={"doc_id": d}, headers=_tok(10))
    assert r.status_code == 404
