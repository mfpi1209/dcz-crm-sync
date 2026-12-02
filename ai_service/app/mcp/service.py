"""Integrações MCP: cadastro, teste de conexão, descoberta controlada do catálogo e chamadas.

- A URL passa pela validação contra SSRF no cadastro E em cada chamada.
- A credencial é cifrada (Fernet) e só decifrada na hora da chamada.
- O catálogo não muda sozinho: "Atualizar catálogo" grava as ferramentas novas DESLIGADAS,
  marca as que mudaram de schema para revisão (e as desliga) e as que sumiram como removidas.
- Limites: semáforo global de chamadas MCP (AI_MAX_MCP_CALLS), limite por minuto por
  integração e timeout próprio.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time

import httpx

from .. import concurrency, db
from ..config import get_config
from ..redis_client import chave, redis
from ..security import crypto, ssrf
from ..security.redact import redigir
from . import classificar, client

log = logging.getLogger("ai.mcp")
CAMPOS_PUBLICOS = (
    "id", "name", "description", "url", "transport", "auth_type", "auth_header_name", "active",
    "allowed_profiles", "max_calls_per_minute", "timeout_s", "deal_url_template", "protocol_version",
    "server_info", "last_check_at", "last_status", "last_error", "last_latency_ms", "catalog_updated_at",
    "created_at", "updated_at",
)
_NOME_HEADER = r"^[A-Za-z0-9-]{1,60}$"


def hash_schema(t: dict) -> str:
    base = json.dumps({"d": t.get("description") or "", "s": t.get("inputSchema") or {},
                       "a": t.get("annotations") or {}}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(base.encode()).hexdigest()


def publico(row) -> dict:
    d = {k: row[k] for k in CAMPOS_PUBLICOS if k in row}
    g = row.get if hasattr(row, "get") else (lambda k: row[k])
    d["tem_credencial"] = bool(g("credentials_enc"))
    # OAuth: só o estado da conexão; tokens nunca saem do servidor
    d["oauth_conectado"] = bool(g("oauth_access_enc"))
    d["oauth_conectado_por"] = g("oauth_connected_by_name")
    em = g("oauth_connected_at")
    d["oauth_conectado_em"] = em.isoformat() if em else None
    vence = g("oauth_expires_at")
    d["oauth_expira_em"] = vence.isoformat() if vence else None
    d["oauth_renovavel"] = bool(g("oauth_refresh_enc"))
    return d


async def validar_cadastro(dados: dict) -> dict:
    import re

    out = {}
    if "name" in dados:
        nome = str(dados["name"] or "").strip()
        if not (1 <= len(nome) <= 80):
            raise ValueError("Nome de 1 a 80 caracteres.")
        out["name"] = nome
    if "description" in dados:
        out["description"] = str(dados["description"] or "")[:1000]
    if "url" in dados:
        url = str(dados["url"] or "").strip()
        try:
            await ssrf.resolver(url)
        except ssrf.UrlBloqueada as e:
            raise ValueError(f"URL recusada: {e}") from e
        out["url"] = url
    if "transport" in dados:
        if dados["transport"] != "streamable_http":
            raise ValueError("Transporte suportado: streamable_http (HTTP do MCP).")
        out["transport"] = "streamable_http"
    if "auth_type" in dados:
        if dados["auth_type"] not in ("none", "bearer", "header", "oauth"):
            raise ValueError("Autenticação: none, bearer, header ou oauth.")
        out["auth_type"] = dados["auth_type"]
    if "auth_header_name" in dados:
        h = str(dados["auth_header_name"] or "").strip()
        if h and (not re.match(_NOME_HEADER, h) or h.lower() in ("host", "content-length", "cookie")):
            raise ValueError("Nome de cabeçalho inválido.")
        out["auth_header_name"] = h or None
    if "active" in dados:
        out["active"] = bool(dados["active"])
    if "allowed_profiles" in dados:
        perfis = [p for p in dados["allowed_profiles"] or [] if p in ("admin", "coordenador", "consultor")]
        out["allowed_profiles"] = sorted(set(perfis) | {"admin"})
    if "max_calls_per_minute" in dados:
        out["max_calls_per_minute"] = max(1, min(600, int(dados["max_calls_per_minute"])))
    if "timeout_s" in dados:
        out["timeout_s"] = max(1, min(120, int(dados["timeout_s"])))
    if "deal_url_template" in dados:
        t = str(dados["deal_url_template"] or "").strip()
        if t and (not t.startswith("https://") or "{id}" not in t):
            raise ValueError("Link do negócio: https://... com {id} no lugar do número do negócio.")
        out["deal_url_template"] = t or None
    if "credencial" in dados and dados["credencial"]:
        out["credentials_enc"] = crypto.cifrar(str(dados["credencial"]))
    if out.get("auth_type") in ("none", "oauth"):
        out["credentials_enc"] = None  # sem token fixo: a credencial guardada é apagada
    if out.get("auth_type") == "header" and not out.get("auth_header_name"):
        raise ValueError("Com autenticação por cabeçalho, informe o nome do cabeçalho.")
    return out


async def obter(conn, integ_id: int):
    return await conn.fetchrow("SELECT * FROM ai_integrations WHERE id = $1", integ_id)


async def _headers(row) -> dict:
    if row["auth_type"] == "oauth":
        from . import oauth

        try:
            return {"Authorization": f"Bearer {await oauth.access_token(row)}"}
        except oauth.ErroOAuth as e:
            raise client.ErroMCP(e.mensagem, temporario=False) from e
    if row["auth_type"] == "none" or not row["credentials_enc"]:
        return {}
    cred = crypto.decifrar(row["credentials_enc"])
    if row["auth_type"] == "bearer":
        return {"Authorization": f"Bearer {cred}"}
    if not row["auth_header_name"]:
        raise crypto.CredencialIndisponivel("integração sem o nome do cabeçalho de autenticação")
    return {row["auth_header_name"]: cred}


_transporte_teste: httpx.AsyncBaseTransport | None = None  # testes: MCP simulado em memória


async def _conectar(row, cli: httpx.AsyncClient, timeout: float) -> client.Conexao:
    """Abre a conexão MCP. Com OAuth, um 401 renova o acesso uma vez e tenta de novo."""
    c = client.Conexao(url=row["url"], headers_auth=await _headers(row), timeout_s=timeout)
    try:
        return await client.conectar(c, cli)
    except client.ErroMCP as e:
        if row["auth_type"] != "oauth" or "credencial" not in e.mensagem:
            raise
    from . import oauth

    try:
        novo = await oauth.renovar(row["id"])
    except oauth.ErroOAuth as e:
        raise client.ErroMCP(e.mensagem, temporario=False) from e
    c = client.Conexao(url=row["url"], headers_auth={"Authorization": f"Bearer {novo}"}, timeout_s=timeout)
    return await client.conectar(c, cli)


def _cliente(timeout_s: float) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=httpx.Timeout(timeout_s, connect=min(10, timeout_s)),
                             follow_redirects=False, trust_env=False, transport=_transporte_teste)


async def _registrar_erro(integ_id: int, operacao: str, msg: str) -> None:
    try:
        async with db.pool().acquire() as conn:
            await conn.execute(
                "INSERT INTO ai_integration_errors (integration_id, operation, message) VALUES ($1, $2, $3)",
                integ_id, operacao, redigir(msg, 500),
            )
            await conn.execute(
                """DELETE FROM ai_integration_errors WHERE integration_id = $1 AND id NOT IN (
                       SELECT id FROM ai_integration_errors WHERE integration_id = $1 ORDER BY at DESC LIMIT 200)""",
                integ_id,
            )
    except Exception:  # noqa: BLE001
        log.exception("falha ao gravar erro da integração")


async def _status(integ_id: int, ok: bool, latencia_ms: int, erro: str | None, versao: str | None = None,
                  servidor: dict | None = None) -> None:
    async with db.pool().acquire() as conn:
        await conn.execute(
            """UPDATE ai_integrations SET last_check_at = NOW(), last_status = $2, last_error = $3,
                   last_latency_ms = $4, protocol_version = COALESCE($5, protocol_version),
                   server_info = COALESCE($6, server_info) WHERE id = $1""",
            integ_id, "ok" if ok else "erro", redigir(erro, 500) if erro else None, latencia_ms, versao, servidor,
        )


async def testar(integ_id: int) -> dict:
    async with db.pool().acquire() as conn:
        row = await obter(conn, integ_id)
    if not row:
        raise ValueError("Integração não encontrada.")
    inicio = time.monotonic()
    try:
        async with _cliente(row["timeout_s"]) as cli:
            c = await _conectar(row, cli, row["timeout_s"])
            ferramentas = await client.listar_ferramentas(c, cli)
            await client.encerrar(c, cli)
        ms = int((time.monotonic() - inicio) * 1000)
        await _status(integ_id, True, ms, None, c.versao, c.servidor)
        return {"ok": True, "versao": c.versao, "servidor": c.servidor, "ferramentas": len(ferramentas),
                "latencia_ms": ms}
    except (client.ErroMCP, crypto.CredencialIndisponivel) as e:
        ms = int((time.monotonic() - inicio) * 1000)
        msg = getattr(e, "mensagem", str(e))
        await _status(integ_id, False, ms, msg)
        await _registrar_erro(integ_id, "teste", msg)
        return {"ok": False, "erro": msg, "latencia_ms": ms}


async def atualizar_catalogo(integ_id: int) -> dict:
    """Descobre as ferramentas e aplica as mudanças de forma controlada."""
    async with db.pool().acquire() as conn:
        row = await obter(conn, integ_id)
    if not row:
        raise ValueError("Integração não encontrada.")
    try:
        async with _cliente(row["timeout_s"]) as cli:
            c = await _conectar(row, cli, row["timeout_s"])
            descobertas = await client.listar_ferramentas(c, cli)
            await client.encerrar(c, cli)
    except (client.ErroMCP, crypto.CredencialIndisponivel) as e:
        msg = getattr(e, "mensagem", str(e))
        await _registrar_erro(integ_id, "catalogo", msg)
        raise ValueError(msg) from e
    novas = alteradas = removidas = 0
    vistos = set()
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            atuais = {r["name"]: r for r in await conn.fetch(
                "SELECT * FROM ai_integration_tools WHERE integration_id = $1", integ_id)}
            for t in descobertas[:500]:
                nome = str(t["name"])[:128]
                vistos.add(nome)
                h = hash_schema(t)
                auto = classificar.classificar(nome, t.get("description") or "", t.get("annotations"),
                                               t.get("inputSchema"))
                if nome not in atuais:
                    await conn.execute(
                        """INSERT INTO ai_integration_tools (integration_id, name, title, description, input_schema,
                               annotations, schema_hash, classification, classification_auto, enabled)
                           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,FALSE)""",
                        integ_id, nome, t.get("title"), (t.get("description") or "")[:4000],
                        t.get("inputSchema") or {}, t.get("annotations") or {}, h, auto,
                    )
                    novas += 1
                    continue
                atual = atuais[nome]
                if atual["schema_hash"] != h:
                    # mudou: volta desligada e pede revisão; comunicação nunca baixa de classe
                    classe = "comunicacao_externa" if auto == "comunicacao_externa" else atual["classification"]
                    await conn.execute(
                        """UPDATE ai_integration_tools SET description=$3, input_schema=$4, annotations=$5,
                               schema_hash=$6, classification_auto=$7, classification=$8, enabled=FALSE,
                               needs_review=TRUE, removed_at=NULL, last_seen_at=NOW(), updated_at=NOW(), title=$9
                           WHERE integration_id=$1 AND name=$2""",
                        integ_id, nome, (t.get("description") or "")[:4000], t.get("inputSchema") or {},
                        t.get("annotations") or {}, h, auto, classe, t.get("title"),
                    )
                    alteradas += 1
                else:
                    await conn.execute(
                        """UPDATE ai_integration_tools SET last_seen_at = NOW(), removed_at = NULL
                           WHERE integration_id=$1 AND name=$2""", integ_id, nome)
            for nome in set(atuais) - vistos:
                if atuais[nome]["removed_at"] is None:
                    await conn.execute(
                        """UPDATE ai_integration_tools SET removed_at = NOW(), enabled = FALSE
                           WHERE integration_id=$1 AND name=$2""", integ_id, nome)
                    removidas += 1
            await conn.execute("UPDATE ai_integrations SET catalog_updated_at = NOW() WHERE id = $1", integ_id)
    return {"ok": True, "novas": novas, "alteradas": alteradas, "removidas": removidas,
            "total": len(descobertas)}


async def chamar(integ_row, nome_ferramenta: str, args: dict) -> dict:
    """Chamada real ao MCP (já autorizada pelo executor). Aplica limites e timeout."""
    cfg = get_config()
    integ_id = integ_row["id"]
    k = chave("mcp", "rpm", integ_id, int(time.time() // 60))
    n = await redis().incr(k)
    if n == 1:
        await redis().expire(k, 70)
    if n > integ_row["max_calls_per_minute"]:
        raise client.ErroMCP("Limite de chamadas por minuto desta integração atingido.")
    timeout = min(float(integ_row["timeout_s"]), cfg.mcp_timeout_s)
    vaga = await concurrency.adquirir("mcp", cfg.max_mcp_calls, espera_s=10,
                                      motivo="Muitas consultas ao CRM ao mesmo tempo; tente em instantes.",
                                      ttl_s=int(timeout) + 10)
    inicio = time.monotonic()
    try:
        async with _cliente(timeout) as cli:
            c = await _conectar(integ_row, cli, timeout)
            try:
                r = await client.chamar_ferramenta(c, cli, nome_ferramenta, args)
            finally:
                await client.encerrar(c, cli)
        await _status(integ_id, True, int((time.monotonic() - inicio) * 1000), None)
        return r
    except client.ErroMCP as e:
        await _registrar_erro(integ_id, f"chamada {nome_ferramenta}", e.mensagem)
        if e.temporario:
            await _status(integ_id, False, int((time.monotonic() - inicio) * 1000), e.mensagem)
        raise
    finally:
        await vaga.liberar()


async def verificar_todas() -> None:
    """Monitoramento: testa as integrações ativas (chamado periodicamente pelo processo de fundo)."""
    async with db.pool().acquire() as conn:
        ids = [r["id"] for r in await conn.fetch("SELECT id FROM ai_integrations WHERE active")]
    for i in ids:
        try:
            await testar(i)
        except Exception:  # noqa: BLE001
            log.exception("verificação da integração %s", i)
