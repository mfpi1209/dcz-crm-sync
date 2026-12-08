"""Conexões (sessões) e tokens opacos do MCP.

- Acesso (`mcpat_...`, 1 h) e renovação (`mcprt_...`, 30 dias, rotativa): só o hash vai ao banco.
- Renovação reapresentada depois de usada = possível roubo → a conexão inteira é revogada.
- Credencial de automação (`mcpn8n_...`): conexão do tipo automação, com lista própria de ferramentas,
  IPs permitidos e validade; só ADMIN da equipe de TI cria (na tela, com confirmação reforçada).
- Revogar marca a conexão no banco e no Redis (`revogada:<sessão>`), e a verificação confere os dois:
  vale na hora, em todos os processos.
"""
from __future__ import annotations

import contextvars
import datetime as dt
import ipaddress
import json
import logging
import uuid
from dataclasses import dataclass, field

from .. import db, perm, tokens
from ..config import get_config
from ..redis_client import chave, redis

log = logging.getLogger("mcp.sessoes")
ip_do_pedido: contextvars.ContextVar[str] = contextvars.ContextVar("mcp_ip", default="")


@dataclass
class Identidade:
    session_id: str
    user_id: int
    client_id: str
    plataforma: str
    tipo: str
    escopos: list[str]
    ferramentas: list[str] | None = None   # só na automação
    ips: list[str] = field(default_factory=list)
    expira_em: int = 0
    credencial_fp: str | None = None

    def para_json(self) -> dict:
        return self.__dict__.copy()


def _agora() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


async def criar_sessao(conn, *, user_id: int, client_id: str, plataforma: str, tipo: str, escopos: list[str],
                       expira_em: dt.datetime, credencial_fp: str | None = None) -> uuid.UUID:
    sid = uuid.uuid4()
    await conn.execute(
        """INSERT INTO mcp_sessions (id, user_id, client_id, plataforma, tipo, escopos, expira_em, credencial_fp)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""", sid, user_id, client_id, plataforma, tipo, escopos, expira_em,
        credencial_fp or None)
    return sid


async def emitir_par(conn, sid: uuid.UUID, sessao_expira: dt.datetime) -> tuple[str, str, int]:
    cfg = get_config()
    acesso = tokens.novo_segredo("mcpat")
    renov = tokens.novo_segredo("mcprt")
    exp_a = min(_agora() + dt.timedelta(seconds=cfg.access_ttl_s), sessao_expira)
    exp_r = min(_agora() + dt.timedelta(days=cfg.refresh_ttl_dias), sessao_expira)
    await conn.execute("INSERT INTO mcp_tokens (hash, session_id, tipo, expira_em) VALUES ($1,$2,'acesso',$3)",
                       tokens.hash_token(acesso), sid, exp_a)
    await conn.execute("INSERT INTO mcp_tokens (hash, session_id, tipo, expira_em) VALUES ($1,$2,'renovacao',$3)",
                       tokens.hash_token(renov), sid, exp_r)
    return acesso, renov, max(1, int((exp_a - _agora()).total_seconds()))


async def nova_conexao_oauth(*, user_id: int, client_id: str, plataforma: str, escopos: list[str],
                             credencial_fp: str | None = None) -> dict:
    expira = _agora() + dt.timedelta(days=90)  # teto absoluto da conexão; depois, novo login
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            sid = await criar_sessao(conn, user_id=user_id, client_id=client_id, plataforma=plataforma,
                                     tipo="oauth", escopos=escopos, expira_em=expira, credencial_fp=credencial_fp)
            acesso, renov, vida = await emitir_par(conn, sid, expira)
            await conn.execute("UPDATE mcp_clients SET last_used_at = NOW() WHERE client_id = $1", client_id)
    return {"session_id": str(sid), "access_token": acesso, "refresh_token": renov, "expires_in": vida,
            "scope": " ".join(escopos), "token_type": "Bearer"}


class RenovacaoInvalida(Exception):
    pass


async def renovar(refresh: str, client_id: str) -> dict:
    h = tokens.hash_token(refresh or "")
    reuso = None
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """SELECT t.hash, t.usado_em, t.expira_em, s.id AS sid, s.user_id, s.client_id, s.plataforma, s.escopos,
                          s.revogada_em, s.expira_em AS sessao_expira, s.credencial_fp
                   FROM mcp_tokens t JOIN mcp_sessions s ON s.id = t.session_id
                   WHERE t.hash = $1 AND t.tipo = 'renovacao' FOR UPDATE OF t""", h)
            if not row or row["client_id"] != client_id:
                raise RenovacaoInvalida("Renovação inválida.")
            if row["usado_em"] is not None:
                reuso = row["sid"]
            elif row["revogada_em"] is not None or row["expira_em"] < _agora() or row["sessao_expira"] < _agora():
                raise RenovacaoInvalida("Conexão revogada ou vencida. Conecte de novo.")
            else:
                await conn.execute("UPDATE mcp_tokens SET usado_em = NOW() WHERE hash = $1", h)
                acesso, renov, vida = await emitir_par(conn, row["sid"], row["sessao_expira"])
        if reuso is not None:
            # fora da transação de cima: a revogação não pode ser desfeita junto com o erro
            await _revogar_conn(conn, reuso, None, "renovação reutilizada (possível roubo)")
    if reuso is not None:
        await _marcar_revogada(str(reuso))
        raise RenovacaoInvalida("Renovação já usada: a conexão foi revogada por segurança.")
    return {"session_id": str(row["sid"]), "user_id": row["user_id"], "access_token": acesso, "refresh_token": renov,
            "expires_in": vida, "scope": " ".join(row["escopos"]), "token_type": "Bearer",
            "plataforma": row["plataforma"], "credencial_fp": row["credencial_fp"]}


async def _marcar_revogada(sid: str) -> None:
    try:
        await redis().set(chave("revogada", sid), "1", ex=max(7200, get_config().access_ttl_s * 2))
    except Exception:  # noqa: BLE001
        log.warning("Redis indisponível ao revogar %s: vale pelo banco", sid)


async def _revogar_conn(conn, sid, por: int | None, motivo: str) -> bool:
    r = await conn.execute(
        """UPDATE mcp_sessions SET revogada_em = NOW(), revogada_por = $2, motivo_revogacao = $3
           WHERE id = $1 AND revogada_em IS NULL""", sid, por, motivo[:200])
    return r.endswith(" 1")


async def revogar(sid: str, *, por: int | None, motivo: str, so_do_usuario: int | None = None) -> bool:
    try:
        u = uuid.UUID(str(sid))
    except ValueError:
        return False
    async with db.pool().acquire() as conn:
        if so_do_usuario is not None:
            dono = await conn.fetchval("SELECT user_id FROM mcp_sessions WHERE id = $1", u)
            if dono != so_do_usuario:
                return False
        ok = await _revogar_conn(conn, u, por, motivo)
    await _marcar_revogada(str(u))
    return ok


async def revogar_do_usuario(user_id: int, *, por: int | None, motivo: str, tipo: str | None = None) -> int:
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """UPDATE mcp_sessions SET revogada_em = NOW(), revogada_por = $2, motivo_revogacao = $3
               WHERE user_id = $1 AND revogada_em IS NULL AND ($4::text IS NULL OR tipo = $4) RETURNING id""",
            user_id, por, motivo[:200], tipo)
    for r in rows:
        await _marcar_revogada(str(r["id"]))
    return len(rows)


async def revogar_do_cliente(client_id: str, *, por: int | None, motivo: str) -> int:
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            """UPDATE mcp_sessions SET revogada_em = NOW(), revogada_por = $2, motivo_revogacao = $3
               WHERE client_id = $1 AND revogada_em IS NULL RETURNING id""", client_id, por, motivo[:200])
    for r in rows:
        await _marcar_revogada(str(r["id"]))
    return len(rows)


async def revogar_por_token(token: str) -> bool:
    h = tokens.hash_token(token or "")
    async with db.pool().acquire() as conn:
        sid = await conn.fetchval("SELECT session_id FROM mcp_tokens WHERE hash = $1", h)
        if not sid:
            return False
        await _revogar_conn(conn, sid, None, "revogado pelo cliente (RFC 7009)")
    await _marcar_revogada(str(sid))
    return True


def _ip_permitido(ip: str, lista: list[str]) -> bool:
    if not lista:
        return True
    try:
        end = ipaddress.ip_address(ip)
    except ValueError:
        return False
    for faixa in lista:
        try:
            if end in ipaddress.ip_network(faixa, strict=False):
                return True
        except ValueError:
            continue
    return False


async def verificar(token: str) -> Identidade | None:
    """Token de acesso ou credencial de automação → identidade. None = 401."""
    if not token or len(token) > 300 or not token.startswith(("mcpat_", "mcpn8n_")):
        return None
    h = tokens.hash_token(token)
    r = redis()
    ident: Identidade | None = None
    try:
        em_cache = await r.get(chave("tok", h))
        if em_cache:
            ident = Identidade(**json.loads(em_cache))
    except Exception:  # noqa: BLE001
        ident = None
    if ident is None:
        async with db.pool().acquire() as conn:
            row = await conn.fetchrow(
                """SELECT s.id, s.user_id, s.client_id, s.plataforma, s.tipo, s.escopos, t.expira_em,
                          c.ferramentas, c.ips, s.credencial_fp
                   FROM mcp_tokens t JOIN mcp_sessions s ON s.id = t.session_id
                   LEFT JOIN mcp_automation_credentials c ON c.session_id = s.id
                   WHERE t.hash = $1 AND t.tipo IN ('acesso', 'automacao') AND t.expira_em > NOW()
                     AND s.revogada_em IS NULL AND s.expira_em > NOW()""", h)
        if not row:
            return None
        if (row["tipo"] == "automacao") != token.startswith("mcpn8n_"):
            return None
        ident = Identidade(session_id=str(row["id"]), user_id=int(row["user_id"]), client_id=row["client_id"],
                           plataforma=row["plataforma"], tipo=row["tipo"], escopos=list(row["escopos"]),
                           ferramentas=list(row["ferramentas"]) if row["ferramentas"] is not None else None,
                           ips=list(row["ips"] or []), expira_em=int(row["expira_em"].timestamp()),
                           credencial_fp=row["credencial_fp"])
        try:
            vida = max(1, min(60, ident.expira_em - int(_agora().timestamp())))
            await r.set(chave("tok", h), json.dumps(ident.para_json()), ex=vida)
        except Exception:  # noqa: BLE001
            pass
    if ident.expira_em <= int(_agora().timestamp()):
        return None
    try:
        if await r.get(chave("revogada", ident.session_id)):
            return None
    except Exception:  # noqa: BLE001
        return None  # sem Redis não dá para garantir revogação imediata: nega
    if ident.tipo == "automacao" and not _ip_permitido(ip_do_pedido.get(), ident.ips):
        return None
    try:
        c = await perm.carregar()
        if not (c["acesso"].get(ident.user_id) or {}).get("enabled"):
            return None  # acesso removido: vale na hora
    except Exception:  # noqa: BLE001
        return None
    return ident


async def senha_conferida(ident: Identidade, u) -> bool:
    """False (e a conexão revogada) se a senha do painel mudou depois que a conexão foi criada."""
    if ident.credencial_fp and u.credencial_fp and ident.credencial_fp != u.credencial_fp:
        await revogar(ident.session_id, por=None, motivo="senha trocada no painel")
        return False
    return True


async def tocar(ident: Identidade) -> None:
    """Último uso (no máximo uma escrita por minuto por conexão)."""
    try:
        if not await redis().set(chave("tocou", ident.session_id), "1", ex=60, nx=True):
            return
        async with db.pool().acquire() as conn:
            await conn.execute("UPDATE mcp_sessions SET ultimo_uso_em = NOW(), ultimo_ip = $2 WHERE id = $1",
                               uuid.UUID(ident.session_id), (ip_do_pedido.get() or "")[:64])
    except Exception:  # noqa: BLE001
        pass


async def criar_credencial_automacao(*, owner: int, criado_por: int, nome: str, ferramentas: list[str],
                                     ips: list[str], dias: int, credencial_fp: str | None = None) -> dict:
    expira = _agora() + dt.timedelta(days=dias)
    segredo = tokens.novo_segredo("mcpn8n", 36)
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            sid = await criar_sessao(conn, user_id=owner, client_id="automacao:n8n", plataforma="n8n",
                                     tipo="automacao", escopos=[perm.ESCOPO_LEITURA, perm.ESCOPO_ESCRITA],
                                     expira_em=expira, credencial_fp=credencial_fp)
            await conn.execute("INSERT INTO mcp_tokens (hash, session_id, tipo, expira_em) VALUES ($1,$2,'automacao',$3)",
                               tokens.hash_token(segredo), sid, expira)
            cid = uuid.uuid4()
            await conn.execute(
                """INSERT INTO mcp_automation_credentials (id, session_id, owner_user_id, nome, prefixo, ferramentas,
                       ips, criado_por) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""",
                cid, sid, owner, nome[:120], segredo[:14], ferramentas, ips, criado_por)
    return {"id": str(cid), "session_id": str(sid), "credencial": segredo, "expira_em": expira.isoformat()}
