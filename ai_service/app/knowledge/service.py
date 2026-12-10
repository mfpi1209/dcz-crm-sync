"""Base de conhecimento: cadastro com escopo, versões, publicação explícita, indexação e busca.

Nada entra na base sozinho: só o que alguém cadastra e publica. A busca filtra a autorização
NO SQL, antes de escolher os trechos que vão ao modelo (documento publicado, dentro da
validade, versão indexada atual e visível para o perfil/equipe/usuário).
"""
from __future__ import annotations

import datetime as dt
import logging
import math
from dataclasses import dataclass

from .. import db
from ..config import get_config
from ..llm.provider import Uso, provedor
from ..perm import Usuario
from ..redis_client import chave, redis
from . import chunking

log = logging.getLogger("ai.conhecimento")
TIPOS = ("texto", "pdf", "docx", "planilha", "txt", "markdown", "link", "dados")
ESTADOS = ("rascunho", "aguardando_indexacao", "indexando", "publicado", "inativo", "erro")


class SemPermissao(Exception):
    pass


@dataclass
class Gestao:
    """O que o usuário pode fazer na gestão da base."""
    total: bool
    equipes: list[str]

    @property
    def pode(self) -> bool:
        return self.total or bool(self.equipes)


def pode_gerir_doc(g: Gestao, doc) -> bool:
    return g.total or (doc["owner_team"] is not None and doc["owner_team"] in g.equipes)


def validar_visibilidade(g: Gestao, visibilidade: list[dict], owner_team: str | None) -> list[tuple[str, str]]:
    """Coordenador só publica para as próprias equipes: não amplia a visibilidade."""
    out = []
    for v in visibilidade or []:
        kind, value = str(v.get("kind") or ""), str(v.get("value") or "")
        if kind not in ("todos", "perfil", "equipe", "usuario"):
            raise ValueError("Visibilidade inválida.")
        if kind == "todos":
            value = ""
        if kind == "perfil" and value not in ("admin", "coordenador", "consultor"):
            raise ValueError("Perfil inválido.")
        if kind == "usuario" and not value.isdigit():
            raise ValueError("Usuário inválido.")
        if not g.total and not (kind == "equipe" and value in g.equipes):
            raise SemPermissao("Coordenador só pode liberar o conteúdo para as próprias equipes.")
        out.append((kind, value))
    if not g.total:
        if not owner_team or owner_team not in g.equipes:
            raise SemPermissao("Escolha uma das suas equipes como responsável.")
    return sorted(set(out))


def _filtro_visivel(u: Usuario, inicio: int) -> tuple[str, list]:
    """Cláusula SQL (documento `d`) do que o usuário pode consultar."""
    if u.perfil == "admin":
        return "TRUE", []
    equipes = sorted(set(u.equipes) | set(getattr(u, "equipes_membro", []) or []))
    i = inicio
    sql = (f"""EXISTS (SELECT 1 FROM ai_knowledge_permissions p WHERE p.doc_id = d.id AND (
               p.kind = 'todos' OR (p.kind = 'perfil' AND p.value = ${i})
               OR (p.kind = 'equipe' AND p.value = ANY(${i + 1}::text[]))
               OR (p.kind = 'usuario' AND p.value = ${i + 2})))""")
    return sql, [u.perfil, equipes, str(u.id)]


async def doc_visivel(u: Usuario, doc_id: int) -> bool:
    filtro, args = _filtro_visivel(u, 2)
    async with db.pool().acquire() as conn:
        return bool(await conn.fetchval(
            f"""SELECT 1 FROM ai_knowledge_documents d WHERE d.id = $1 AND d.deleted_at IS NULL
                AND d.status = 'publicado' AND (d.valid_until IS NULL OR d.valid_until >= CURRENT_DATE)
                AND {filtro}""", doc_id, *args))


async def enfileirar(doc_id: int) -> None:
    try:
        r = redis()
        if await r.llen(chave("idx", "fila")) < get_config().index_queue_max:
            await r.lpush(chave("idx", "fila"), doc_id)
            await r.expire(chave("idx", "fila"), 86400)
    except Exception:  # noqa: BLE001
        log.warning("fila de indexação indisponível; o processo de fundo pega pelo banco")


def _vetor_sql(v: list[float]) -> str:
    return "[" + ",".join(f"{x:.7f}" for x in v) + "]"


async def indexar(doc_id: int) -> str:
    """Indexa a versão atual. Chamado só pelo processo de indexação (prioridade baixa)."""
    cfg = get_config()
    async with db.pool().acquire() as conn:
        doc = await conn.fetchrow(
            """UPDATE ai_knowledge_documents SET status = 'indexando', index_started_at = NOW(),
                   index_attempts = index_attempts + 1, index_error = NULL
               WHERE id = $1 AND deleted_at IS NULL AND status = 'aguardando_indexacao'
               RETURNING *""", doc_id)
        if not doc:
            return "ignorado"
        versao = await conn.fetchrow(
            "SELECT content FROM ai_knowledge_versions WHERE doc_id = $1 AND version = $2", doc_id, doc["version"])
    try:
        trechos = chunking.dividir(versao["content"])[:2000]
        vetores: list[list[float]] = []
        uso = Uso()
        for i in range(0, len(trechos), 64):
            lote, tokens = await provedor().embeddings(cfg.embedding_model, trechos[i:i + 64], cfg.embedding_dims)
            vetores += lote
            uso.input_tokens += tokens
        com_vetor = await db.tem_pgvector()
        async with db.pool().acquire() as conn:
            async with conn.transaction():
                await conn.execute("DELETE FROM ai_knowledge_chunks WHERE doc_id = $1 AND version = $2",
                                   doc_id, doc["version"])
                for ordem, (t, v) in enumerate(zip(trechos, vetores)):
                    if com_vetor:
                        await conn.execute(
                            """INSERT INTO ai_knowledge_chunks (doc_id, version, ord, content, content_hash, embedding,
                                   embedding_vec) VALUES ($1,$2,$3,$4,$5,$6,$7::vector)""",
                            doc_id, doc["version"], ordem, t, chunking.hash_texto(t), v, _vetor_sql(v))
                    else:
                        await conn.execute(
                            """INSERT INTO ai_knowledge_chunks (doc_id, version, ord, content, content_hash, embedding)
                               VALUES ($1,$2,$3,$4,$5,$6)""",
                            doc_id, doc["version"], ordem, t, chunking.hash_texto(t), v)
                # índices de versões antigas saem (obsoletos)
                await conn.execute("DELETE FROM ai_knowledge_chunks WHERE doc_id = $1 AND version <> $2",
                                   doc_id, doc["version"])
                novo = "publicado" if doc["publish_requested"] else "rascunho"
                await conn.execute(
                    """UPDATE ai_knowledge_documents SET status = $2, indexed_version = version, updated_at = NOW(),
                           published_at = CASE WHEN $2 = 'publicado' THEN NOW() ELSE published_at END
                       WHERE id = $1""", doc_id, novo)
        from .. import budget

        if uso.input_tokens:
            await budget.registrar_uso(user_id=doc["author_id"], equipe=doc["owner_team"],
                                       kind="embedding_indexacao", model=cfg.embedding_model, uso=uso)
        return novo
    except Exception as e:  # noqa: BLE001
        from ..security.redact import redigir

        log.exception("indexação do documento %s", doc_id)
        async with db.pool().acquire() as conn:
            await conn.execute(
                "UPDATE ai_knowledge_documents SET status = 'erro', index_error = $2, updated_at = NOW() WHERE id = $1",
                doc_id, redigir(getattr(e, "mensagem", None) or str(e) or type(e).__name__, 500))
        return "erro"


def _cos(a: list[float], b: list[float]) -> float:
    s = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a)) or 1.0
    nb = math.sqrt(sum(x * x for x in b)) or 1.0
    return s / (na * nb)


async def buscar(u: Usuario, pergunta: str, k: int = 6) -> tuple[list[dict], Uso]:
    """Busca híbrida (vetorial + textual, fusão por posição). Só trechos autorizados."""
    cfg = get_config()
    vetores, tokens = await provedor().embeddings(cfg.embedding_model, [pergunta[:2000]], cfg.embedding_dims)
    q = vetores[0]
    uso = Uso(input_tokens=tokens)
    filtro, args = _filtro_visivel(u, 2)
    base = f"""FROM ai_knowledge_chunks c JOIN ai_knowledge_documents d ON d.id = c.doc_id
               WHERE d.deleted_at IS NULL AND d.status = 'publicado' AND c.version = d.indexed_version
                 AND (d.valid_until IS NULL OR d.valid_until >= CURRENT_DATE) AND {filtro}
                 AND $1::text IS NOT NULL"""
    campos = "c.id, c.doc_id, c.content, d.title, d.category, d.updated_at, d.version, d.source_type, d.source_ref"
    async with db.pool().acquire() as conn:
        textuais = await conn.fetch(
            f"""SELECT {campos}, ts_rank(c.tsv, plainto_tsquery('portuguese', $1)) AS nota {base}
                AND c.tsv @@ plainto_tsquery('portuguese', $1) ORDER BY nota DESC LIMIT 20""",
            pergunta[:500], *args)
        if await db.tem_pgvector():
            vetoriais = await conn.fetch(
                f"""SELECT {campos}, 1 - (c.embedding_vec <=> ${len(args) + 2}::vector) AS nota {base}
                    ORDER BY c.embedding_vec <=> ${len(args) + 2}::vector LIMIT 20""",
                pergunta[:500], *args, _vetor_sql(q))
        else:
            todos = await conn.fetch(f"SELECT {campos}, c.embedding {base} LIMIT 5000",
                                     pergunta[:500], *args)
            vetoriais = sorted(todos, key=lambda r: -_cos(q, r["embedding"] or []))[:20]
    pont: dict[int, float] = {}
    linhas: dict[int, dict] = {}
    for lista in (vetoriais, textuais):
        for pos, r in enumerate(lista):
            pont[r["id"]] = pont.get(r["id"], 0) + 1 / (60 + pos)
            linhas[r["id"]] = dict(r)
    melhores = sorted(pont, key=lambda i: -pont[i])[:k]
    out = []
    for i in melhores:
        r = linhas[i]
        out.append({"doc_id": r["doc_id"], "titulo": r["title"], "categoria": r["category"],
                    "versao": r["version"], "atualizado_em": r["updated_at"].date().isoformat(),
                    "trecho": r["content"]})
    return out, uso


def _filtro_exclusao(inicio: int, excluir_categorias: list[str] | None, excluir_docs: list[int] | None):
    """Restrições do MCP externo (categorias/documentos fora do MCP), aplicadas no SQL antes do limite."""
    return (f"AND NOT (COALESCE(d.category, '') = ANY(${inicio}::text[])) AND NOT (d.id = ANY(${inicio + 1}::bigint[]))",
            [[str(c) for c in (excluir_categorias or [])], [int(i) for i in (excluir_docs or [])]])


async def buscar_texto(u: Usuario, pergunta: str, k: int = 5, *, excluir_categorias: list[str] | None = None,
                       excluir_docs: list[int] | None = None, max_trecho: int = 1200) -> list[dict]:
    """Busca só textual (sem embedding: sem custo de modelo), para o MCP externo.

    Mesmo filtro de autorização da `buscar` (publicado, validade, versão indexada, visibilidade),
    mais as exclusões do MCP. Nunca devolve documento não publicado.
    """
    filtro, args = _filtro_visivel(u, 2)
    excl, args_excl = _filtro_exclusao(2 + len(args), excluir_categorias, excluir_docs)
    k = max(1, min(int(k or 5), 10))
    async with db.pool().acquire() as conn:
        linhas = await conn.fetch(
            f"""SELECT c.doc_id, c.content, d.title, d.category, d.updated_at, d.version, d.source_type, d.source_ref,
                       ts_rank(c.tsv, plainto_tsquery('portuguese', $1)) AS nota
                FROM ai_knowledge_chunks c JOIN ai_knowledge_documents d ON d.id = c.doc_id
                WHERE d.deleted_at IS NULL AND d.status = 'publicado' AND c.version = d.indexed_version
                  AND (d.valid_until IS NULL OR d.valid_until >= CURRENT_DATE) AND {filtro} {excl}
                  AND c.tsv @@ plainto_tsquery('portuguese', $1)
                ORDER BY nota DESC LIMIT $%d""" % (2 + len(args) + len(args_excl)),
            pergunta[:500], *args, *args_excl, k)
    return [{"doc_id": r["doc_id"], "titulo": r["title"], "categoria": r["category"], "versao": r["version"],
             "atualizado_em": r["updated_at"].date().isoformat(), "fonte": r["source_type"],
             "referencia": r["source_ref"] if (r["source_type"] or "") == "link" else None,
             "trecho": (r["content"] or "")[:max_trecho]} for r in linhas]


async def ler_publicado(u: Usuario, doc_id: int, *, inicio: int = 0, limite: int = 4000,
                        excluir_categorias: list[str] | None = None, excluir_docs: list[int] | None = None) -> dict | None:
    """Texto da versão publicada e indexada de um documento visível (paginado por caracteres)."""
    filtro, args = _filtro_visivel(u, 2)
    excl, args_excl = _filtro_exclusao(2 + len(args), excluir_categorias, excluir_docs)
    async with db.pool().acquire() as conn:
        r = await conn.fetchrow(
            f"""SELECT d.id, d.title, d.category, d.version, d.updated_at, d.source_type, d.source_ref, v.content
                FROM ai_knowledge_documents d
                JOIN ai_knowledge_versions v ON v.doc_id = d.id AND v.version = d.indexed_version
                WHERE d.id = $1 AND d.deleted_at IS NULL AND d.status = 'publicado'
                  AND (d.valid_until IS NULL OR d.valid_until >= CURRENT_DATE) AND {filtro} {excl}""",
            int(doc_id), *args, *args_excl)
    if not r:
        return None
    texto = r["content"] or ""
    inicio = max(0, int(inicio or 0))
    limite = max(200, min(int(limite or 4000), 8000))
    return {"doc_id": r["id"], "titulo": r["title"], "categoria": r["category"], "versao": r["version"],
            "atualizado_em": r["updated_at"].date().isoformat(), "fonte": r["source_type"],
            "referencia": r["source_ref"] if (r["source_type"] or "") == "link" else None,
            "texto": texto[inicio:inicio + limite], "inicio": inicio, "total_caracteres": len(texto),
            "tem_mais": inicio + limite < len(texto)}


async def recuperar_presos() -> int:
    """Recuperação de falhas: documento 'indexando' há mais de 15 min volta para a fila."""
    async with db.pool().acquire() as conn:
        r = await conn.execute(
            """UPDATE ai_knowledge_documents SET status = 'aguardando_indexacao'
               WHERE status = 'indexando' AND index_started_at < NOW() - INTERVAL '15 minutes'
                 AND index_attempts < 5""")
        await conn.execute(
            """UPDATE ai_knowledge_documents SET status = 'erro', index_error = 'Falhou 5 vezes; revise o conteúdo.'
               WHERE status = 'indexando' AND index_started_at < NOW() - INTERVAL '15 minutes'
                 AND index_attempts >= 5""")
    return int(r.split()[-1])


def hoje() -> dt.date:
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=-3))).date()
