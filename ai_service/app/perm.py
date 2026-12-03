"""Permissões do assistente: perfil, matriz por perfil, personalização por usuário e escopo.

Ordem de decisão (sempre no backend, antes de buscar dados e de novo antes de executar ações):
1. o painel decide se a pessoa usa o assistente (página `assistente_ia`, ou admin) e se a
   rota de dados responde para ela (mesmas páginas de sempre);
2. o nível do recurso: personalização do usuário > matriz do perfil > padrão do código;
3. o teto do perfil: consultor nunca passa de "proprio" e coordenador de "equipe" em dado
   pessoal (a personalização não amplia a hierarquia);
4. "equipe" sem equipe cadastrada vira "proprio"; sem vínculo Kommo, "proprio" fica vazio.
Na dúvida (erro ao ler, valor desconhecido), "bloqueado".

Revogação: cada mudança incrementa `perm:versao` no Redis; os processos recarregam na hora.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

from . import db, painel
from .redis_client import chave, redis

log = logging.getLogger("ai.perm")

NIVEIS = ("bloqueado", "proprio", "equipe", "total")
_ORDEM = {n: i for i, n in enumerate(NIVEIS)}
PERFIS = ("admin", "coordenador", "consultor")

# tipo: pessoal = dado de consultor/cliente (teto do perfil vale);
#       catalogo = sem dado pessoal (preço, polo, conhecimento publicado);
#       sistema = funções do próprio assistente.
RECURSOS: dict[str, dict] = {
    "vendas":        {"rotulo": "Matrículas e vendas", "tipo": "pessoal"},
    "performance":   {"rotulo": "Performance e indicadores", "tipo": "pessoal"},
    "metas":         {"rotulo": "Metas", "tipo": "pessoal"},
    "premiacoes":    {"rotulo": "Premiações e campanhas", "tipo": "pessoal"},
    "financeiro":    {"rotulo": "Financeiro (repasse, inadimplência)", "tipo": "pessoal"},
    "academico":     {"rotulo": "Acadêmico", "tipo": "pessoal"},
    "inscricoes":    {"rotulo": "Inscrições", "tipo": "pessoal"},
    "operacional":   {"rotulo": "Operacional (chamados)", "tipo": "pessoal"},
    "precos":        {"rotulo": "Preços, cursos e modalidades", "tipo": "catalogo"},
    "polos_cursos":  {"rotulo": "Polos, níveis e ciclos", "tipo": "catalogo"},
    "conhecimento":  {"rotulo": "Consultar a base de conhecimento", "tipo": "catalogo"},
    "crm_leitura":   {"rotulo": "CRM: consultar negócios e atendimentos", "tipo": "pessoal"},
    "crm_escrita":   {"rotulo": "CRM: propor alterações (com confirmação)", "tipo": "pessoal"},
    "supervisao":    {"rotulo": "Supervisionar conversas", "tipo": "pessoal"},
    "conhecimento_gestao": {"rotulo": "Cadastrar e publicar conhecimento", "tipo": "pessoal"},
    "planilhas":     {"rotulo": "Analisar planilhas grandes", "tipo": "pessoal"},
    "configuracao":  {"rotulo": "Configurar o assistente", "tipo": "sistema"},
}

PADRAO: dict[str, dict[str, str]] = {
    "admin": {r: "total" for r in RECURSOS},
    "coordenador": {
        "vendas": "equipe", "performance": "equipe", "metas": "equipe", "premiacoes": "equipe",
        "financeiro": "bloqueado", "academico": "bloqueado", "inscricoes": "bloqueado",
        "operacional": "proprio", "precos": "total", "polos_cursos": "total", "conhecimento": "total",
        "crm_leitura": "equipe", "crm_escrita": "equipe", "supervisao": "equipe",
        "conhecimento_gestao": "equipe", "planilhas": "equipe", "configuracao": "bloqueado",
    },
    "consultor": {
        "vendas": "proprio", "performance": "proprio", "metas": "proprio", "premiacoes": "proprio",
        "financeiro": "proprio", "academico": "bloqueado", "inscricoes": "bloqueado",
        "operacional": "proprio", "precos": "total", "polos_cursos": "total", "conhecimento": "total",
        "crm_leitura": "proprio", "crm_escrita": "proprio", "supervisao": "bloqueado",
        "conhecimento_gestao": "bloqueado", "planilhas": "bloqueado", "configuracao": "bloqueado",
    },
}
TETO = {"admin": "total", "coordenador": "equipe", "consultor": "proprio"}

CATEGORIAS_COORDENADOR = ("supervisor", "coordenador", "coordenadora", "gerente", "gestor")


def minimo(a: str, b: str) -> str:
    return a if _ORDEM.get(a, 0) <= _ORDEM.get(b, 0) else b


@dataclass
class Usuario:
    id: int
    username: str
    nome: str
    role: str
    categoria: str
    kommo_user_id: int | None
    bwipo_user_ids: list[str]
    paginas: set[str]
    pode_assistente: bool
    perfil: str = "consultor"
    equipes: list[str] = field(default_factory=list)        # equipes que coordena (cadastro do assistente)
    equipes_membro: list[str] = field(default_factory=list)  # equipes das quais é membro (Premiação)
    impersonado_por: int | None = None

    @property
    def is_admin(self) -> bool:
        return self.perfil == "admin"


@dataclass
class Escopo:
    recurso: str
    nivel: str
    kommo_uids: list[int] = field(default_factory=list)   # vazio + nivel total = todos
    app_user_ids: list[int] = field(default_factory=list)
    bwipo_ids: list[str] = field(default_factory=list)
    equipes: list[str] = field(default_factory=list)

    @property
    def bloqueado(self) -> bool:
        return self.nivel == "bloqueado"

    def para_token(self) -> dict:
        return {"recurso": self.recurso, "nivel": self.nivel, "kommo_uids": self.kommo_uids,
                "bwipo_ids": self.bwipo_ids}

    def permite_kommo(self, uid) -> bool:
        if self.nivel == "total":
            return True
        try:
            return int(uid) in set(self.kommo_uids)
        except (TypeError, ValueError):
            return False

    def permite_usuario(self, app_user_id: int) -> bool:
        return self.nivel == "total" or app_user_id in set(self.app_user_ids)

    def permite_bwipo(self, owner_id) -> bool:
        return self.nivel == "total" or (owner_id is not None and str(owner_id) in set(self.bwipo_ids))

    def tag(self) -> str:
        return f"{self.recurso}:{self.nivel}"


# ── cache da matriz (recarrega quando a versão no Redis muda) ─────────────
_cache: dict = {"versao": None, "lido_em": 0.0, "perfil": {}, "usuario": {}, "perfis": {}, "equipes": {},
                "ferramentas": {}}


async def versao_atual() -> str:
    try:
        return str(await redis().get(chave("perm", "versao")) or "0")
    except Exception:  # noqa: BLE001
        return "erro"


async def invalidar() -> None:
    await redis().incr(chave("perm", "versao"))


async def _carregar() -> dict:
    v = await versao_atual()
    agora = time.monotonic()
    if v != "erro" and v == _cache["versao"] and agora - _cache["lido_em"] < 60:
        return _cache
    async with db.pool().acquire() as conn:
        perfil = {(r["perfil"], r["recurso"]): r["nivel"] for r in await conn.fetch(
            "SELECT perfil, recurso, nivel FROM ai_role_permissions")}
        usuario = {(r["user_id"], r["recurso"]): r["nivel"] for r in await conn.fetch(
            "SELECT user_id, recurso, nivel FROM ai_user_permissions")}
        perfis = {r["user_id"]: r["perfil"] for r in await conn.fetch(
            "SELECT user_id, perfil FROM ai_user_profiles")}
        equipes: dict[int, list[str]] = {}
        for r in await conn.fetch("SELECT user_id, equipe FROM ai_user_teams ORDER BY equipe"):
            equipes.setdefault(r["user_id"], []).append(r["equipe"])
        ferramentas = {(r["user_id"], r["tool_key"]): r["allowed"] for r in await conn.fetch(
            "SELECT user_id, tool_key, allowed FROM ai_user_tool_permissions")}
    _cache.update(versao=v, lido_em=agora, perfil=perfil, usuario=usuario, perfis=perfis,
                  equipes=equipes, ferramentas=ferramentas)
    return _cache


def perfil_deduzido(role: str, categoria: str) -> str:
    if role == "admin":
        return "admin"
    cat = (categoria or "").strip().lower()
    if any(p in cat for p in CATEGORIAS_COORDENADOR):
        return "coordenador"
    return "consultor"


async def carregar_usuario(user_id: int, *, impersonado_por: int | None = None, fresca: bool = False) -> Usuario:
    ident = await painel.identidade(user_id, fresca=fresca)
    c = await _carregar()
    role = ident.get("role") or ""
    perfil = c["perfis"].get(user_id) or perfil_deduzido(role, ident.get("categoria") or "")
    if perfil == "admin" and role != "admin":
        perfil = "coordenador"  # perfil admin no assistente exige admin no painel
    return Usuario(
        id=user_id,
        username=ident.get("username") or "",
        nome=ident.get("nome") or ident.get("username") or "",
        role=role,
        categoria=ident.get("categoria") or "",
        kommo_user_id=ident.get("kommo_user_id"),
        bwipo_user_ids=[str(b) for b in ident.get("bwipo_user_ids") or []],
        paginas=set(ident.get("paginas") or []),
        pode_assistente=bool(ident.get("pode_assistente")),
        perfil=perfil,
        equipes=list(c["equipes"].get(user_id, [])),
        equipes_membro=[str(e) for e in ident.get("equipes_membro") or []],
        impersonado_por=impersonado_por,
    )


async def nivel(u: Usuario, recurso: str) -> str:
    if recurso not in RECURSOS:
        return "bloqueado"
    try:
        c = await _carregar()
    except Exception:  # noqa: BLE001
        log.exception("permissões indisponíveis: negando")
        return "bloqueado"
    n = c["usuario"].get((u.id, recurso)) or c["perfil"].get((u.perfil, recurso)) or PADRAO[u.perfil][recurso]
    if n not in _ORDEM:
        return "bloqueado"
    if RECURSOS[recurso]["tipo"] != "catalogo":
        n = minimo(n, TETO[u.perfil])
    if recurso == "configuracao" and u.perfil != "admin":
        n = "bloqueado"
    return n


async def escopo(u: Usuario, recurso: str) -> Escopo:
    n = await nivel(u, recurso)
    if n == "equipe" and not u.equipes:
        n = "proprio"
    e = Escopo(recurso=recurso, nivel=n)
    if n in ("total", "bloqueado"):
        return e
    if u.kommo_user_id:
        e.kommo_uids = [int(u.kommo_user_id)]
    e.bwipo_ids = list(u.bwipo_user_ids)
    e.app_user_ids = [u.id]
    if n == "equipe":
        membros = await painel.equipes(u.id, u.equipes)
        e.equipes = list(u.equipes)
        e.kommo_uids = sorted(set(e.kommo_uids) | {int(x) for x in membros.get("kommo_uids", [])})
        e.bwipo_ids = sorted(set(e.bwipo_ids) | {str(x) for x in membros.get("bwipo_ids", [])})
        e.app_user_ids = sorted(set(e.app_user_ids) | {int(x) for x in membros.get("app_user_ids", [])})
    return e


async def ferramenta_liberada_para_usuario(u: Usuario, tool_key: str) -> bool | None:
    """Personalização individual de ferramenta: True/False, ou None (segue o perfil)."""
    c = await _carregar()
    return c["ferramentas"].get((u.id, tool_key))
