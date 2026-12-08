"""Permissões do MCP externo: independentes do Assistente IA (podem ser importadas dele como sugestão).

Ordem de decisão, sempre no backend e a cada execução (antes de consultar ou executar):
1. serviço ligado e sem desligamento emergencial;
2. o painel reconhece o usuário (existe, sem troca de senha pendente, MCP ligado no painel);
3. liberação individual (`mcp_user_access.enabled`); sem linha = bloqueado;
4. ferramenta ligada (global ou personalizada para o usuário); escrita nasce desligada;
5. nível do recurso para a ação (leitura/escrita): personalização do usuário > perfil > padrão;
6. teto do perfil (consultor ≤ próprio, gestão ≤ equipe) em dado pessoal; recursos de sistema só admin;
7. regra do cliente externo (plataforma/cliente) para o recurso e a ação;
8. escopo OAuth do token (escrita exige `painel.escrita`) e, na automação, a lista da credencial.
Na dúvida (erro ao ler, valor desconhecido, escopo que não dá para garantir), bloqueado.

Revogação: toda mudança incrementa `perm:versao` no Redis; os processos recarregam na hora.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

from . import db, painel
from .config import get_config
from .redis_client import chave, redis

log = logging.getLogger("mcp.perm")

NIVEIS = ("bloqueado", "proprio", "equipe", "total")
_ORDEM = {n: i for i, n in enumerate(NIVEIS)}
PERFIS = ("admin", "gestao", "consultor")
ACOES = ("leitura", "escrita")
ESCOPO_LEITURA = "painel.leitura"
ESCOPO_ESCRITA = "painel.escrita"
ESCOPOS = (ESCOPO_LEITURA, ESCOPO_ESCRITA)

# tipo: pessoal = dado de consultor/aluno (teto do perfil vale); catalogo = sem dado pessoal;
#       sistema = operação do próprio painel/MCP (só admin).
RECURSOS: dict[str, dict] = {
    "vendas":         {"rotulo": "Matrículas, vendas, conversão e evasão", "tipo": "pessoal"},
    "performance":    {"rotulo": "Performance individual e de equipe", "tipo": "pessoal"},
    "metas":          {"rotulo": "Metas", "tipo": "pessoal"},
    "premiacoes":     {"rotulo": "Premiações e campanhas", "tipo": "pessoal"},
    "financeiro":     {"rotulo": "Repasse", "tipo": "pessoal"},
    "inadimplencia":  {"rotulo": "Inadimplência", "tipo": "pessoal"},
    "academico":      {"rotulo": "Dashboard acadêmico", "tipo": "pessoal"},
    "inscricoes":     {"rotulo": "Inscrições", "tipo": "pessoal"},
    "chamados":       {"rotulo": "Chamados de TI e Marketing", "tipo": "pessoal"},
    "distribuicao":   {"rotulo": "Distribuição comercial", "tipo": "pessoal"},
    "precos":         {"rotulo": "Cursos e preços", "tipo": "catalogo"},
    "polos_cursos":   {"rotulo": "Polos, níveis e ciclos", "tipo": "catalogo"},
    "conhecimento":   {"rotulo": "Base de conhecimento", "tipo": "catalogo"},
    "automacoes":     {"rotulo": "Automações e sincronizações", "tipo": "sistema"},
    "administracao":  {"rotulo": "Administração do MCP", "tipo": "sistema"},
}


def _padrao() -> dict[tuple[str, str], dict[str, str]]:
    todos = {r: "total" for r in RECURSOS}
    gestao_l = {"vendas": "equipe", "performance": "equipe", "metas": "equipe", "premiacoes": "equipe",
                "financeiro": "bloqueado", "inadimplencia": "bloqueado", "academico": "bloqueado",
                "inscricoes": "bloqueado", "chamados": "proprio", "distribuicao": "bloqueado", "precos": "total",
                "polos_cursos": "total", "conhecimento": "total", "automacoes": "bloqueado", "administracao": "bloqueado"}
    consultor_l = dict(gestao_l, vendas="proprio", performance="proprio", metas="proprio", premiacoes="proprio",
                       financeiro="proprio")
    escrita_nao_admin = {r: "bloqueado" for r in RECURSOS} | {"chamados": "proprio"}
    return {("admin", "leitura"): dict(todos), ("admin", "escrita"): dict(todos),
            ("gestao", "leitura"): gestao_l, ("gestao", "escrita"): dict(escrita_nao_admin),
            ("consultor", "leitura"): consultor_l, ("consultor", "escrita"): dict(escrita_nao_admin)}


PADRAO = _padrao()
TETO = {"admin": "total", "gestao": "equipe", "consultor": "proprio"}
CATEGORIAS_GESTAO = ("supervisor", "supervisora", "coordenador", "coordenadora", "gerente", "gestor", "gestora")


def minimo(a: str, b: str) -> str:
    return a if _ORDEM.get(a, 0) <= _ORDEM.get(b, 0) else b


class SemAcesso(Exception):
    def __init__(self, msg: str, codigo: str = "sem_acesso"):
        super().__init__(msg)
        self.msg = msg
        self.codigo = codigo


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
    perfil: str
    acesso: bool
    automacao: bool
    equipes: list[str] = field(default_factory=list)
    equipes_membro: list[str] = field(default_factory=list)
    credencial_fp: str = ""

    @property
    def is_admin(self) -> bool:
        return self.perfil == "admin"


@dataclass
class Escopo:
    recurso: str
    acao: str
    nivel: str
    kommo_uids: list[int] = field(default_factory=list)
    app_user_ids: list[int] = field(default_factory=list)
    bwipo_ids: list[str] = field(default_factory=list)
    equipes: list[str] = field(default_factory=list)

    def para_token(self) -> dict:
        return {"recurso": self.recurso, "nivel": self.nivel, "kommo_uids": self.kommo_uids, "bwipo_ids": self.bwipo_ids}

    def tag(self) -> str:
        return f"{self.recurso}:{self.acao}:{self.nivel}"

    def chave_cache(self) -> str:
        return f"{self.nivel}|{','.join(map(str, sorted(self.kommo_uids)))}|{','.join(sorted(self.bwipo_ids))}"


# ── cache das tabelas (recarrega quando a versão no Redis muda, ou a cada 30 s) ──
_cache: dict = {"versao": None, "lido_em": 0.0}


async def versao_atual() -> str:
    try:
        return str(await redis().get(chave("perm", "versao")) or "0")
    except Exception:  # noqa: BLE001
        return "erro"


async def invalidar() -> None:
    await redis().incr(chave("perm", "versao"))


async def carregar(forcar: bool = False) -> dict:
    v = await versao_atual()
    agora = time.monotonic()
    if not forcar and v != "erro" and v == _cache["versao"] and agora - _cache["lido_em"] < 30:
        return _cache
    async with db.pool().acquire() as conn:
        dados = {
            "perfil": {(r["perfil"], r["recurso"], r["acao"]): r["nivel"] for r in await conn.fetch(
                "SELECT perfil, recurso, acao, nivel FROM mcp_profile_permissions")},
            "usuario": {(r["user_id"], r["recurso"], r["acao"]): r["nivel"] for r in await conn.fetch(
                "SELECT user_id, recurso, acao, nivel FROM mcp_user_permissions")},
            "acesso": {r["user_id"]: dict(r) for r in await conn.fetch(
                "SELECT user_id, enabled, perfil, automacao FROM mcp_user_access")},
            "equipes": {},
            "ferramentas": {r["tool"]: dict(r) for r in await conn.fetch(
                "SELECT tool, enabled, exigir_confirmacao FROM mcp_tool_settings")},
            "ferramentas_usuario": {(r["user_id"], r["tool"]): r["allowed"] for r in await conn.fetch(
                "SELECT user_id, tool, allowed FROM mcp_user_tool_permissions")},
            "clientes": {(r["alvo"], r["recurso"]): (r["leitura"], r["escrita"]) for r in await conn.fetch(
                "SELECT alvo, recurso, leitura, escrita FROM mcp_client_rules")},
            "privacidade": {},
            "kb": {"categoria": set(), "documento": set()},
            "ajustes": {r["key"]: r["value"] for r in await conn.fetch("SELECT key, value FROM mcp_settings")},
        }
        for r in await conn.fetch("SELECT user_id, equipe FROM mcp_manager_teams ORDER BY equipe"):
            dados["equipes"].setdefault(r["user_id"], []).append(r["equipe"])
        for r in await conn.fetch("SELECT alvo, categoria, modo FROM mcp_privacy_rules"):
            dados["privacidade"].setdefault(r["alvo"], {})[r["categoria"]] = r["modo"]
        for r in await conn.fetch("SELECT tipo, valor FROM mcp_kb_rules"):
            dados["kb"][r["tipo"]].add(r["valor"])
    _cache.clear()
    _cache.update(dados, versao=v, lido_em=agora)
    return _cache


def perfil_deduzido(role: str, categoria: str) -> str:
    if role == "admin":
        return "admin"
    cat = (categoria or "").strip().lower()
    if any(p in cat for p in CATEGORIAS_GESTAO):
        return "gestao"
    return "consultor"


async def servico_ativo() -> bool:
    cfg = get_config()
    if not cfg.enabled:
        return False
    try:
        if await redis().get(chave("kill")) == "1":
            return False
        c = await carregar()
    except Exception:  # noqa: BLE001
        log.exception("não consegui ler o estado do serviço: negando")
        return False
    return c["ajustes"].get("ativo", True) is not False


async def carregar_usuario(uid: int, *, fresca: bool = False, exigir_acesso: bool = True) -> Usuario:
    try:
        ident = await painel.identidade(uid, fresca=fresca)
    except painel.PainelErro as e:
        if e.status == 404:
            raise SemAcesso("Usuário não encontrado no painel ou MCP desligado no painel.", "painel") from e
        raise
    if not ident.get("pode_mcp"):
        raise SemAcesso("O painel não liberou este usuário (troca de senha pendente ou MCP desligado).", "painel")
    c = await carregar()
    acc = c["acesso"].get(uid) or {}
    role = ident.get("role") or ""
    perfil = acc.get("perfil") or perfil_deduzido(role, ident.get("categoria") or "")
    if perfil == "admin" and role != "admin":
        perfil = "gestao"  # perfil admin no MCP exige admin no painel
    u = Usuario(
        id=uid, username=ident.get("username") or "", nome=ident.get("nome") or ident.get("username") or "",
        role=role, categoria=ident.get("categoria") or "", kommo_user_id=ident.get("kommo_user_id"),
        bwipo_user_ids=[str(b) for b in ident.get("bwipo_user_ids") or []], paginas=set(ident.get("paginas") or []),
        perfil=perfil, acesso=bool(acc.get("enabled")), automacao=bool(acc.get("automacao")),
        equipes=list(c["equipes"].get(uid, [])), equipes_membro=[str(e) for e in ident.get("equipes_membro") or []],
        credencial_fp=str(ident.get("credencial_fp") or ""),
    )
    if exigir_acesso and not u.acesso:
        raise SemAcesso("Seu usuário não está liberado para o MCP. Peça ao administrador.", "sem_liberacao")
    return u


def pode_automacao(u: Usuario) -> bool:
    """Credencial de automação (n8n): só ADMIN do painel, perfil admin no MCP, equipe de TI e liberado."""
    import re

    cat = (u.categoria or "").lower()
    # palavra inteira: "TI" não casa com "Marketing", "Ativações" nem "Estatística" (revisão de 08/12)
    eh_ti = any(c and re.search(rf"(^|[^\wà-ú]){re.escape(c.lower())}([^\wà-ú]|$)", cat)
                for c in get_config().automacao_categorias)
    return u.role == "admin" and u.perfil == "admin" and u.acesso and u.automacao and eh_ti


async def nivel(u: Usuario, recurso: str, acao: str = "leitura") -> str:
    if recurso not in RECURSOS or acao not in ACOES:
        return "bloqueado"
    try:
        c = await carregar()
    except Exception:  # noqa: BLE001
        log.exception("permissões indisponíveis: negando")
        return "bloqueado"
    n = (c["usuario"].get((u.id, recurso, acao)) or c["perfil"].get((u.perfil, recurso, acao))
         or PADRAO[(u.perfil, acao)].get(recurso, "bloqueado"))
    if n not in _ORDEM:
        return "bloqueado"
    tipo = RECURSOS[recurso]["tipo"]
    if tipo == "sistema" and u.perfil != "admin":
        return "bloqueado"
    if tipo != "catalogo":
        n = minimo(n, TETO[u.perfil])
    if acao == "escrita":
        n = minimo(n, await nivel(u, recurso, "leitura"))  # escrever nunca alcança mais que ler
    return n


async def escopo(u: Usuario, recurso: str, acao: str = "leitura") -> Escopo:
    n = await nivel(u, recurso, acao)
    if n == "equipe" and not u.equipes:
        n = "proprio"  # gestor sem equipe cadastrada: não dá para garantir a equipe
    e = Escopo(recurso=recurso, acao=acao, nivel=n)
    if n in ("total", "bloqueado"):
        return e
    if RECURSOS[recurso]["tipo"] == "pessoal" and not u.kommo_user_id and not u.bwipo_user_ids and n == "proprio":
        # sem vínculo com consultor: "próprio" não tem como ser garantido nos dados de venda
        e.app_user_ids = [u.id]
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


def ferramenta_ligada(c: dict, nome: str, padrao: bool) -> bool:
    linha = c["ferramentas"].get(nome)
    return bool(linha["enabled"]) if linha is not None else padrao


def exige_confirmacao_extra(c: dict, nome: str) -> bool:
    linha = c["ferramentas"].get(nome)
    return bool(linha and linha.get("exigir_confirmacao"))


def ferramenta_do_usuario(c: dict, uid: int, nome: str) -> bool | None:
    return c["ferramentas_usuario"].get((uid, nome))


def cliente_permite(c: dict, *, client_id: str, plataforma: str, recurso: str, acao: str) -> bool:
    """Regra mais específica vence: cliente > plataforma; recurso exato > '*'. Sem regra = permitido."""
    idx = 0 if acao == "leitura" else 1
    for alvo in (f"cliente:{client_id}", f"plataforma:{plataforma}"):
        for rec in (recurso, "*"):
            regra = c["clientes"].get((alvo, rec))
            if regra is not None:
                return bool(regra[idx])
    return True


def comparar(a: str, b: str) -> int:
    return _ORDEM.get(a, 0) - _ORDEM.get(b, 0)
