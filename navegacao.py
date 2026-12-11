"""Regra do menu: quais telas o usuário logado vê (Fase 4, etapa 1, 27/11/2026).

Antes ficava dentro do `app.inject_nav_perms` e só existia na hora de montar o
HTML com Jinja. Aqui ela vale para os dois lados:

- o Jinja (`app.inject_nav_perms`) continua recebendo `nav_can`, `nav_is_admin`...;
- o `/api/me` devolve o mesmo resultado no bloco `nav`, para o front novo montar o menu.

A regra em si não mudou. Quem decide se a API responde é `permissoes.exige_pagina`;
isto aqui só decide o que aparece no menu.
"""
from __future__ import annotations

import unicodedata

from dataclasses import dataclass, field

from flask import session

from db import get_conn
from helpers import ALL_PAGES
from helpers import can_access_subir_blog
from telas_aposentadas import paginas_aposentadas


def assistente_ia_ligado() -> bool:
    """Feature flag global do Assistente IA (ASSISTENTE_IA_ENABLED=1)."""
    import os

    return (os.environ.get("ASSISTENTE_IA_ENABLED") or "").strip() == "1"


def mcp_externo_ligado() -> bool:
    """Feature flag global do MCP externo (MCP_ENABLED=1), a mesma de routes/mcp_externo.ligado()."""
    import os

    return (os.environ.get("MCP_ENABLED") or "").strip() == "1"


# MCP externo (08/12/2026): telas novas, escondidas sem a flag. "Minhas conexões" vale para todo usuário
# logado (o serviço decide o resto); "Gerenciamento MCP" é só admin (SO_ADMIN).
TELAS_MCP = frozenset({"mcp_gestao", "mcp_conexoes"})

# Páginas pessoais — sempre visíveis (exceto regras específicas, ex: comercial sem dashboard)
# Chamados NÃO entram aqui: `solicitacoes_ti` depende da categoria
# (CHAMADOS_ABRIR_CATEGORIAS), `meus_chamados_ti` da categoria ou de já ter
# chamado, e `chamados_ti` (fila) da allowlist — tudo reconciliado em
# _ensure_chamados_ti_page.
SEMPRE = ("avisos", "profile")
# Páginas restritas a admin — nunca visíveis para outros perfis, mesmo com permissão explícita.
SO_ADMIN = frozenset({"siaa_consulta", "siaa_sessao", "match_inadimplentes", "materias_alunos", "tracker_tarefas", "conexao_siaa", "telas_aposentadas", "config", "mcp_gestao"})  # 03/12: Configurações só admin; 08/12: Gerenciamento MCP
# Conjunto completo conhecido pelo front (PAGES no utils.js + páginas pessoais)
CONHECIDAS = sorted(set(ALL_PAGES) | set(SEMPRE) | {"dashboard"})

# 04/12/2026: telas que já existem no front novo (/app/<tela>). Espelho de TELAS_NOVAS em
# frontend/src/telas.tsx (tests/test_front_novo.py confere). Com a troca do painel, o painel antigo
# manda essas telas para o /app/; a que falta (Atualizar Preço) segue em /#atualizar_preco.
TELAS_FRONT_NOVO = frozenset({
    "academico_interacoes", "ajustes_matricula", "aprovacao_premiacoes", "assistente_ia",
    "ativacoes", "avisos", "bwipo_comercial", "bwipo_sync", "cadastro_leads", "captacao",
    "chamados_ti", "clicks", "comercial_dashboard", "comparar_cursos", "conexao_siaa", "config",
    "dashboard", "disparador_whatsapp", "dist_comercial", "dist_consultor", "distribuicao",
    "feedback", "financeiro", "financeiro_dashboards", "financeiro_simulador", "ia_comercial", "inadimplencia", "info_cursos", "inscricao", "inscricao_automatica",
    "intelligence", "kommo_dispatcher", "kommo_sync", "leads_inscricao", "leads_parados",
    "leads_promotores", "localizacao_polos", "logs", "match_inadimplentes", "match_merge",
    "materias_alunos", "mcp_conexoes", "mcp_gestao", "meta-campaigns", "campanhas_midia", "meus_atendimentos", "meus_chamados_ti",
    "minha_performance", "motor_ativacoes", "page_views", "pipeline", "precos_bwipo",
    "premiacao_admin", "premiacoes_internas", "profile", "recadastros", "recomendacao_cursos",
    "rematricula", "repasse", "schedule", "search", "siaa_consulta", "siaa_sessao", "simulador_academico", "simulador_comercial",
    "solicitacoes_ti", "subir_blog", "sync", "telas_aposentadas", "tracker_tarefas", "update",
    "vocacional",
})

# Grupos do menu lateral: o grupo aparece se o usuário vê pelo menos uma tela dele.
# Eram `{% set _show_... %}` no _sidebar.html; os casos especiais estão em `secoes()`.
GRUPOS: dict[str, tuple[str, ...]] = {
    "academico": (
        "ativacoes", "motor_ativacoes", "distribuicao", "intelligence", "inadimplencia",
        "feedback", "macro_email", "meus_atendimentos", "rematricula",
        "disparador_whatsapp", "academico_interacoes", "simulador_academico",
    ),
    "ferramentas": (
        "comparar_cursos", "recomendacao_cursos", "localizacao_polos", "info_cursos",
        "leads_inscricao", "cadastro_leads", "subir_blog", "assistente_ia",
        "mcp_conexoes", "mcp_gestao",
    ),
    "comercial": (
        "dist_consultor", "comercial_rgm", "bwipo_comercial", "dist_comercial",
        "inscricao_automatica", "recadastros", "comercial_dashboard", "auditoria_comercial",
        "atualizar_preco", "precos_bwipo", "leads_parados", "repasse", "captacao", "clicks",
        "leads_promotores", "premiacao_admin", "simulador_comercial",
    ),
    "vocacional": ("vocacional",),
    "meta": ("meta-campaigns", "campanhas_midia"),
    "ti": (
        "ia_comercial", "page_views", "match_inadimplentes", "materias_alunos",
        "tracker_tarefas", "conexao_siaa",
    ),
    "chamados": ("solicitacoes_ti", "meus_chamados_ti", "chamados_ti"),
    "financeiro": ("financeiro", "financeiro_dashboards", "financeiro_simulador"),
    "sistema": (
        "pipeline", "update", "ajustes_matricula", "kommo_sync", "bwipo_sync", "match_merge",
        "config", "schedule", "kommo_dispatcher", "logs", "telas_aposentadas",
    ),
    # Subgrupos dentro de Sistema.
    "sistema_crm": ("pipeline", "update", "ajustes_matricula", "kommo_sync", "bwipo_sync", "match_merge"),
    "sistema_geral": ("config", "schedule", "kommo_dispatcher", "logs", "telas_aposentadas"),
    "premiacoes_internas": ("premiacoes_internas", "aprovacao_premiacoes"),
}


PAGINAS_POR_CATEGORIA = frozenset({"simulador_academico", "simulador_academico_supervisor"})


def paginas_por_categoria(categoria: str) -> set:
    """Páginas liberadas pela categoria, sem checkbox (Avaliação Acadêmica, 10/12/2026)."""
    n = unicodedata.normalize("NFD", categoria or "").encode("ascii", "ignore").decode("ascii").strip().lower()
    if n == "supervisor academico":
        return {"simulador_academico", "simulador_academico_supervisor"}
    if n == "academico":
        return {"simulador_academico"}
    return set()


def carregar_usuario() -> tuple[str, set, str]:
    """Retorna (role, set(pages), categoria) do usuário logado, com fallback seguro."""
    from permissoes import filtrar_financeiro
    role, pages, categoria = _carregar_usuario()
    return role, filtrar_financeiro(pages), categoria


def _carregar_usuario() -> tuple[str, set, str]:
    if not session.get("authenticated"):
        return "", set(), ""
    role = (session.get("role") or "").strip()
    uid = session.get("user_id", 0)
    if role == "admin" or uid == 0:
        return (role or "admin"), set(ALL_PAGES), ""
    pages = set()
    categoria = ""
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT categoria FROM app_users WHERE id = %s", (uid,))
            r = cur.fetchone()
            if r and r[0]:
                categoria = r[0]
            cur.execute("SELECT page FROM user_permissions WHERE user_id = %s", (uid,))
            pages = {row[0] for row in cur.fetchall()}
        conn.close()
    except Exception:
        pages = set()
    # Promove sub-permissoes "disparador_whatsapp_*" pra master "disparador_whatsapp"
    # — o sidebar/nav_can testa a master pra decidir se mostra o link no menu
    # do Acadêmico. Ter qualquer sub equivale a ter acesso ao modulo.
    if any(p.startswith("disparador_whatsapp_") for p in pages):
        pages.add("disparador_whatsapp")
    # Inscrição - Automática: quem administra também opera (o menu testa a master).
    if "inscricao_automatica_admin" in pages:
        pages.add("inscricao_automatica")
    # Fila de chamados é uma página só, escopada por departamento no backend.
    # Quem tem a fila de Marketing (`chamados_marketing`) precisa abrir a
    # mesma página `chamados_ti` — lá só verá os chamados de Marketing.
    if "chamados_marketing" in pages:
        pages.add("chamados_ti")
    # Avaliação Acadêmica (10/12/2026): liberada por categoria, sem marcar checkbox.
    # Acadêmico e Supervisor Acadêmico veem a aba; só o supervisor vê Resultados.
    pages |= paginas_por_categoria(categoria)
    # Financeiro: qualquer subpermissão mostra a página (cada aba confere a sua no servidor).
    if any(p.startswith("financeiro_") and p not in ("financeiro_dashboards", "financeiro_simulador") for p in pages):
        pages.add("financeiro")
    # Quem consulta o financeiro também vê os dashboards e simula (salvar exige a permissão própria).
    if "financeiro_consultar" in pages:
        pages.add("financeiro_dashboards")
        pages.add("financeiro_simulador")
    return role, pages, categoria


@dataclass
class Menu:
    role: str
    pages: set
    categoria: str
    username: str
    is_admin: bool = field(init=False)
    is_comercial: bool = field(init=False)
    is_suporte_comercial: bool = field(init=False)
    pode_chamado: bool = field(init=False)

    def __post_init__(self):
        from helpers import (
            is_suporte_comercial_categoria,
            is_suporte_comercial_login,
            pode_abrir_chamado,
        )

        cat = (self.categoria or "").strip().lower()
        self.is_admin = self.role == "admin"
        self.is_comercial = (not self.is_admin) and cat == "comercial"
        self.is_suporte_comercial = (not self.is_admin) and (
            is_suporte_comercial_categoria(self.categoria)
            or is_suporte_comercial_login(self.username)
        )
        self.pode_chamado = pode_abrir_chamado(self.role, self.categoria)

    @property
    def perf_home(self) -> bool:
        return self.is_comercial or self.is_suporte_comercial

    def pode(self, page: str) -> bool:
        """A tela aparece no menu? (era o `nav_can` do Jinja)"""
        if page == "subir_blog":
            return can_access_subir_blog(self.role, self.username, self.pages)
        if page == "assistente_ia" and not assistente_ia_ligado():
            return False  # feature flag: desligado, ninguém vê (nem admin)
        if page in TELAS_MCP and not mcp_externo_ligado():
            return False  # feature flag do MCP externo: desligado, ninguém vê (nem admin)
        if page == "mcp_conexoes":
            return True  # todo usuário logado; liberar o acesso é no Gerenciamento MCP
        if self.is_admin:
            return True
        if page in SO_ADMIN:
            return False
        # Abrir chamado segue a categoria (mesma regra do gate no POST).
        if page == "solicitacoes_ti":
            return self.pode_chamado
        # Quem perdeu o direito de abrir continua acompanhando o histórico.
        if page == "meus_chamados_ti":
            return self.pode_chamado or ("meus_chamados_ti" in self.pages)
        if self.perf_home and page == "dashboard":
            return False
        if page in SEMPRE:
            return True
        if (not self.perf_home) and page == "dashboard":
            return True
        return page in self.pages

    def visivel(self, page: str) -> bool:
        """A tela pode aparecer em Fixadas/Mais usadas? Segue o menu.

        `pode` sozinho deixa passar telas que o menu esconde (ex.: tela do grupo TI
        para quem não é admin): aqui o grupo da tela também precisa estar visível.
        """
        if not self.pode(page):
            return False
        secoes = self.secoes()
        return all(secoes.get(grupo, True) for grupo, paginas in GRUPOS.items() if page in paginas)

    @property
    def pagina_inicial(self) -> str:
        cat = (self.categoria or "").strip().lower()
        academico_simples = (
            (not self.is_admin)
            and cat in ("acadêmico", "academico")
            and ("meus_atendimentos" in self.pages)
        )
        if self.perf_home:
            return "minha_performance"
        if academico_simples:
            return "meus_atendimentos"
        return "dashboard"

    def paginas_permitidas(self) -> list[str]:
        return sorted(p for p in CONHECIDAS if self.pode(p))

    def secoes(self) -> dict[str, bool]:
        """Quais grupos do menu lateral aparecem."""
        algum = {nome: any(self.pode(p) for p in paginas) for nome, paginas in GRUPOS.items()}
        # Minha Performance fica no grupo Comercial só para quem não a tem como home.
        minha_perf_no_comercial = (not self.is_comercial) and self.pode("minha_performance")
        algum["minha_perf_no_comercial"] = minha_perf_no_comercial
        algum["comercial"] = algum["comercial"] or minha_perf_no_comercial
        # Acadêmico: admin vê o grupo mesmo sem nenhuma tela marcada.
        algum["academico"] = algum["academico"] or self.is_admin
        # TI: só admin.
        algum["ti"] = self.is_admin and algum["ti"]
        return algum

    def para_api(self) -> dict:
        """Bloco `nav` do /api/me: o que o front novo precisa para montar o menu."""
        return {
            "is_admin": self.is_admin,
            "is_comercial": self.is_comercial,
            "is_suporte_comercial": self.is_suporte_comercial,
            "pagina_inicial": self.pagina_inicial,
            "paginas": self.paginas_permitidas(),
            "secoes": self.secoes(),
            # Telas fora do menu (página `telas_aposentadas`): o front esconde, mas a rota segue aberta.
            "aposentadas": sorted(paginas_aposentadas()),
            # Telas visíveis de cada grupo, na ordem do menu (o front não repete GRUPOS).
            "grupos": {
                nome: [p for p in paginas if self.pode(p)] for nome, paginas in GRUPOS.items()
            },
        }


def menu_do_usuario() -> Menu:
    role, pages, categoria = carregar_usuario()
    return Menu(role, pages, categoria, (session.get("username") or "").strip())
