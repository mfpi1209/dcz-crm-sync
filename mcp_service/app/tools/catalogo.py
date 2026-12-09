"""Catálogo das ferramentas do MCP externo. Fonte única: a matriz de cobertura (docs/mcp-externo/CATALOGO.md)
e o teste de contrato com o painel (`routes/mcp_externo.FERRAMENTAS`) leem daqui.

Cada ferramenta tem: nome, título, descrição, parâmetros (Pydantic, campos extras proibidos), recurso,
ação (leitura/escrita), risco, nível mínimo, fonte, origem dos dados e limites.

Riscos:
- consulta: executa direto quando autorizada;
- operacional: escrita simples, executa direto quando autorizada;
- sensivel: escrita que pede confirmação do próprio operador no painel;
- destrutiva: confirmação reforçada (digitar o código) no painel;
- privilegio: muda permissões/credenciais; só um ADMIN confirma no painel, com código, e se a mudança
  for para o próprio solicitante, outro ADMIN. Uma IA externa nunca amplia sozinha os próprios privilégios.
Toda ferramenta de escrita nasce desligada (`padrao_ligada=False`) até o ADMIN ligar.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Annotated, Literal

import datetime as _dt

from pydantic import BaseModel, ConfigDict, Field, model_validator

DATA = r"^\d{4}-\d{2}-\d{2}$"
RGM = r"^\d{8}$"


class _Base(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Vazio(_Base):
    pass


MAX_DIAS = 400  # período longo demais vira consulta pesada no painel (1 worker, 4 threads)


def _datas(ini: str | None, fim: str | None) -> None:
    try:
        d1 = _dt.date.fromisoformat(ini) if ini else None
        d2 = _dt.date.fromisoformat(fim) if fim else None
    except ValueError as e:
        raise ValueError("data inválida") from e
    if d1 and d2:
        if d1 > d2:
            raise ValueError("data inicial depois da final")
        if (d2 - d1).days > MAX_DIAS:
            raise ValueError(f"período maior que {MAX_DIAS} dias")
    for d in (d1, d2):
        if d and not (_dt.date(2015, 1, 1) <= d <= _dt.date.today() + _dt.timedelta(days=366)):
            raise ValueError("data fora do intervalo aceito")


class Periodo(_Base):
    dt_ini: str = Field(pattern=DATA, description="Data inicial (AAAA-MM-DD), data da matrícula.")
    dt_fim: str = Field(pattern=DATA, description="Data final (AAAA-MM-DD).")
    polo: str | None = Field(default=None, max_length=120, description="Filtrar por polo (nome exato do filtro).")
    nivel: str | None = Field(default=None, max_length=40, description="GRADUAÇÃO, PÓS etc.")

    @model_validator(mode="after")
    def _periodo(self):
        _datas(self.dt_ini, self.dt_fim)
        return self


class Matriculas(Periodo):
    consultor: str | None = Field(default=None, max_length=120, description="Parte do nome do consultor.")
    situacao: str | None = Field(default=None, max_length=40, description="EM CURSO, TRANSFERIDO etc.")
    tipo: str | None = Field(default=None, max_length=40,
                             description="Tipo de matrícula, como na coluna do painel (ex.: NOVA MATRICULA, RECOMPRA).")
    pagina: int = Field(default=1, ge=1, le=200)


class Evasao(Periodo):
    consultor: str | None = Field(default=None, max_length=120)
    pagina: int = Field(default=1, ge=1, le=200)


class ConsultaRgm(_Base):
    rgm: str = Field(pattern=RGM, description="RGM de 8 dígitos.")


class Contatos(Periodo):
    rgms: list[Annotated[str, Field(pattern=RGM)]] = Field(min_length=1, max_length=50,
                                                         description="RGMs (8 dígitos) de matrículas do período.")


class Performance(_Base):
    kommo_uid: int | None = Field(default=None, ge=1, description="Outro consultor (só quem administra a Premiação).")
    campanha_id: int | None = Field(default=None, ge=1)


class MetasArgs(_Base):
    dt_ini: str | None = Field(default=None, pattern=DATA)
    dt_fim: str | None = Field(default=None, pattern=DATA)

    @model_validator(mode="after")
    def _periodo(self):
        _datas(self.dt_ini, self.dt_fim)
        return self


class Precos(_Base):
    canal: str | None = Field(default=None, max_length=60, description="Canal de preço (ex.: APROVADOS).")
    busca: str | None = Field(default=None, max_length=120, description="Parte do nome do curso.")
    pagina: int = Field(default=1, ge=1, le=200)


class Academico(_Base):
    ciclo: str | None = Field(default=None, max_length=40)
    nivel: str | None = Field(default=None, max_length=40)


class Repasse(_Base):
    kommo_uid: int | None = Field(default=None, ge=1)
    ciclo: str | None = Field(default=None, max_length=40)
    tipo: str | None = Field(default=None, max_length=40)


class Inscricoes(_Base):
    de: str | None = Field(default=None, pattern=DATA)
    ate: str | None = Field(default=None, pattern=DATA)

    @model_validator(mode="after")
    def _periodo(self):
        _datas(self.de, self.ate)
        return self


class ChamadosMeus(_Base):
    status: str | None = Field(default=None, max_length=40)


class ChamadosFila(_Base):
    status: str | None = Field(default=None, max_length=40, description="abertos (padrão), todos, ou uma fase.")
    departamento: Literal["TI", "Marketing"] | None = None
    pagina: int = Field(default=1, ge=1, le=200)


class Busca(_Base):
    pergunta: str = Field(min_length=2, max_length=500)
    k: int = Field(default=4, ge=1, le=5, description="Quantos trechos (no máximo 5).")


class Leitura(_Base):
    doc_id: int = Field(ge=1)
    inicio: int = Field(default=0, ge=0, le=5_000_000, description="Posição (caracteres) para continuar a leitura.")
    limite: int = Field(default=3000, ge=200, le=6000)


class AcaoId(_Base):
    acao_id: str = Field(pattern=r"^[0-9a-fA-F-]{36}$")


class Briefing(_Base):
    """Campos fechados do briefing de Marketing (nada de chaves livres: elas iriam para a auditoria)."""
    bandeira: str | None = Field(default=None, max_length=120)
    publico_alvo: str | None = Field(default=None, max_length=300)
    objetivo: str | None = Field(default=None, max_length=1000)
    formato: str | None = Field(default=None, max_length=200)
    referencias: str | None = Field(default=None, max_length=1000)
    canais: str | None = Field(default=None, max_length=300)


class AbrirChamado(_Base):
    departamento: Literal["TI", "Marketing"] = "TI"
    setor: str = Field(min_length=2, max_length=80, description="Setor (lista da tela Abrir chamado).")
    categoria: str = Field(min_length=2, max_length=80, description="Categoria do departamento.")
    titulo: str = Field(min_length=5, max_length=160)
    descricao: str = Field(min_length=10, max_length=4000)
    urgencia: Literal["Baixa", "Média", "Alta", "Urgente"] = "Média"
    observacoes: str | None = Field(default=None, max_length=1000)
    prazo_desejado: str | None = Field(default=None, pattern=DATA)
    briefing: Briefing | None = Field(default=None, description="Só Marketing.")


class AtualizarLead(_Base):
    numero: int | None = Field(default=None, ge=1, description="Número do card no Bwipo.")
    rgm: str | None = Field(default=None, pattern=RGM)


class Creditar(_Base):
    rgm: str = Field(pattern=RGM)
    kommo_uid: int = Field(ge=1, description="Id (Kommo) do consultor que recebe a venda.")
    nome_consultor: str = Field(min_length=2, max_length=120)


class DesfazerDecisao(_Base):
    rgm: str = Field(pattern=RGM)


class AdminAuditoria(_Base):
    user_id: int | None = Field(default=None, ge=1)
    ferramenta: str | None = Field(default=None, max_length=80)
    status: str | None = Field(default=None, max_length=40)
    limite: int = Field(default=50, ge=1, le=200)


class ProporPermissao(_Base):
    user_id: int = Field(ge=1)
    tipo: Literal["acesso", "nivel", "ferramenta"]
    habilitar: bool | None = Field(default=None, description="tipo=acesso: liberar (true) ou bloquear (false).")
    recurso: str | None = Field(default=None, max_length=40)
    acao: Literal["leitura", "escrita"] | None = None
    nivel: Literal["bloqueado", "proprio", "equipe", "total"] | None = None
    ferramenta: str | None = Field(default=None, max_length=80)
    permitir: bool | None = None
    justificativa: str = Field(min_length=5, max_length=500)


class RevogarSessoes(_Base):
    user_id: int = Field(ge=1)
    motivo: str = Field(min_length=5, max_length=300)


Risco = Literal["consulta", "operacional", "sensivel", "destrutiva", "privilegio"]


@dataclass(frozen=True)
class Ferramenta:
    nome: str
    titulo: str
    descricao: str
    args: type[BaseModel]
    recurso: str | None           # None = ferramenta do próprio MCP, sem dado de negócio
    acao: Literal["leitura", "escrita"]
    risco: Risco
    origem: Literal["painel", "conhecimento", "local"]
    fonte: str
    nivel_minimo: str = "proprio"
    precisa_contato: bool = False
    so_admin: bool = False
    previa: bool = False
    cache: bool = True
    timeout_s: int = 25
    padrao_ligada: bool = field(default=True)

    @property
    def confirmacao(self) -> bool:
        return self.risco in ("sensivel", "destrutiva", "privilegio")


def _f(*a, **k) -> Ferramenta:
    f = Ferramenta(*a, **k)
    if f.acao == "escrita" and f.padrao_ligada:
        raise ValueError(f"{f.nome}: escrita nasce desligada")
    return f


CATALOGO: dict[str, Ferramenta] = {f.nome: f for f in [
    # ── Dashboard comercial, matrículas, conversão e evasão ──
    _f("vendas_resumo", "Resumo de vendas do período",
       "Matrículas (venda = matrícula do SIAA), em curso, evasão, conversão, ranking e evolução diária no período. "
       "Com acesso total traz os indicadores da empresa; abaixo disso, só os consultores do seu escopo. "
       "A resposta traz uma `legenda`: negócios em aberto/perdidos são QUANTIDADES da carteira atual do Bwipo "
       "(não são matrículas nem dinheiro); o único valor em reais é valor_medio_do_negocio_em_reais.",
       Periodo, "vendas", "leitura", "consulta", "painel", "Dashboard Comercial Bwipo"),
    _f("vendas_matriculas", "Lista de matrículas",
       "Matrículas do período (RGM, nome, situação, polo, curso, consultor, tipo de matrícula), paginadas de 50 em 50. "
       "O TOTAL exato depois dos filtros está em paginacao.total (não é preciso contar as páginas). "
       "Sem CPF, telefone ou e-mail.", Matriculas, "vendas", "leitura", "consulta", "painel", "Dashboard Comercial Bwipo"),
    _f("vendas_evasao", "Evasão (transferidos)",
       "Matrículas que viraram TRANSFERIDO (saíram do relatório SIAA ou nunca entraram), paginadas.",
       Evasao, "vendas", "leitura", "consulta", "painel", "Dashboard Comercial Bwipo"),
    _f("vendas_consultar_rgm", "Quem recebeu a venda de um RGM",
       "Dono da venda de um RGM, fonte da decisão (manual, Bwipo, Kommo) e se conta como venda.",
       ConsultaRgm, "vendas", "leitura", "consulta", "painel", "Consultar RGM"),
    _f("vendas_contatos", "Contato dos alunos matriculados",
       "Nome, telefone e CPF (sempre mascarado) de até 50 RGMs de matrículas do período e do seu escopo, "
       "para o consultor falar com o aluno. O telefone só sai completo se o administrador liberou.",
       Contatos, "vendas", "leitura", "consulta", "painel", "Dashboard Comercial Bwipo", precisa_contato=True,
       cache=False),
    # ── Performance, metas e premiações ──
    _f("performance_consultor", "Minha performance",
       "Meta, ritmo, projeção, faixa de premiação, premiação e matrículas do consultor (você, ou outro se o painel "
       "permitir). Cada campo traz a unidade no nome: _em_reais = dinheiro (R$); _matriculas/_qtd/_dias = quantidade; "
       "_percentual = %. Veja a `legenda` da resposta antes de interpretar.",
       Performance, "performance", "leitura", "consulta", "painel", "Minha Performance"),
    _f("metas_consultar", "Metas do comercial",
       "Metas, meta intermediária e supermeta por consultor no período. São QUANTIDADES (ex.: matrículas), não R$.",
       MetasArgs, "metas", "leitura", "consulta", "painel", "Metas do Comercial"),
    _f("premiacoes_campanhas", "Campanhas de premiação", "Campanhas de premiação (nome, período, se está ativa).",
       Vazio, "premiacoes", "leitura", "consulta", "painel", "Campanhas de premiação"),
    _f("leads_novos", "Novos leads (hoje, ontem e anteontem)",
       "Os mesmos números da home do painel: QUANTIDADE de negócios criados no Pipeline Principal do Bwipo hoje, "
       "ontem e anteontem, e negócios marcados como GANHO no Bwipo ontem (não são matrículas do SIAA; matrícula vem "
       "de vendas_resumo). Só com acesso total.", Vazio, "vendas", "leitura", "consulta", "painel",
       "Dashboard (novos leads da home)", nivel_minimo="total", cache=False),
    # ── Cursos, preços e polos ──
    _f("precos_cursos", "Preços dos cursos",
       "Preço base, desconto e valor final por curso e canal, com o histórico (anterior, menor em 6 meses).",
       Precos, "precos", "leitura", "consulta", "painel", "Preços dos cursos"),
    _f("polos_niveis_ciclos", "Polos, níveis e ciclos", "Listas de polos, níveis e ciclos comerciais usados nos filtros.",
       Vazio, "polos_cursos", "leitura", "consulta", "painel", "Filtros do comercial"),
    # ── Acadêmico, inadimplência, repasse, inscrições ──
    _f("academico_resumo", "Resumo acadêmico",
       "Totais de alunos por situação, nível, tipo e polo (Dashboard Acadêmico). Só com acesso total.",
       Academico, "academico", "leitura", "consulta", "painel", "Dashboard Acadêmico", nivel_minimo="total",
       timeout_s=30),
    _f("inadimplencia_resumo", "Inadimplência atual", "Resumo da inadimplência atual. Só com acesso total.",
       Vazio, "inadimplencia", "leitura", "consulta", "painel", "Inadimplência", nivel_minimo="total"),
    _f("repasse_consultor", "Repasse do consultor",
       "Alunos e valor de repasse do consultor no ciclo (o valor recebido só aparece para admin). Valores com sufixo "
       "_em_reais são R$; taxa_de_repasse_percentual é %.",
       Repasse, "financeiro", "leitura", "consulta", "painel", "Repasse"),
    _f("inscricoes_resumo", "Resumo de inscrições",
       "Métricas de inscrições por tipo, departamento e erros, sem a lista de pessoas. Só com acesso total.",
       Inscricoes, "inscricoes", "leitura", "consulta", "painel", "Inscrições", nivel_minimo="total"),
    # ── Chamados, distribuição, automações ──
    _f("chamados_meus", "Meus chamados", "Chamados de TI e Marketing abertos por você, com a fase atual.",
       ChamadosMeus, "chamados", "leitura", "consulta", "painel", "Meus chamados", cache=False),
    _f("chamados_fila", "Fila de chamados",
       "Fila de chamados de TI/Marketing (só para quem atende a fila no painel), paginada.",
       ChamadosFila, "chamados", "leitura", "consulta", "painel", "Fila de chamados", nivel_minimo="total",
       cache=False),
    _f("distribuicao_regras", "Regras da distribuição comercial",
       "Regras de turno da distribuição comercial de leads. Só com acesso total.",
       Vazio, "distribuicao", "leitura", "consulta", "painel", "Distribuição Comercial", nivel_minimo="total"),
    _f("sync_status", "Estado das sincronizações",
       "Estado do espelho do Bwipo (último sync, negócios, contatos, novos hoje). Só admin.",
       Vazio, "automacoes", "leitura", "consulta", "painel", "Sync Bwipo", nivel_minimo="total", so_admin=True,
       cache=False),
    # ── Base de conhecimento ──
    _f("conhecimento_buscar", "Buscar na base de conhecimento",
       "Busca objetiva nos documentos publicados da base de conhecimento (só os visíveis para você). "
       "Devolve até 5 trechos curtos, com título, versão e data.",
       Busca, "conhecimento", "leitura", "consulta", "conhecimento", "Base de conhecimento"),
    _f("conhecimento_ler", "Ler um documento da base",
       "Lê a versão publicada de um documento visível, em partes (use `inicio` para continuar).",
       Leitura, "conhecimento", "leitura", "consulta", "conhecimento", "Base de conhecimento"),
    # ── Do próprio MCP ──
    _f("mcp_minhas_permissoes", "Minhas permissões no MCP",
       "O que você pode consultar e fazer por este cliente (recursos, níveis e ferramentas ligadas).",
       Vazio, None, "leitura", "consulta", "local", "MCP", cache=False),
    _f("acao_status", "Situação de uma ação pedida",
       "Situação e resultado real de uma ação que pediu confirmação (pendente, executada, falhou...).",
       AcaoId, None, "leitura", "consulta", "local", "MCP", cache=False),
    # ── Escritas (nascem desligadas) ──
    _f("chamado_abrir", "Abrir chamado de TI ou Marketing",
       "Abre um chamado em seu nome, como na tela Abrir chamado (mesmas regras: só supervisor ou acima).",
       AbrirChamado, "chamados", "escrita", "operacional", "painel", "Abrir chamado", cache=False,
       padrao_ligada=False),
    _f("lead_atualizar_bwipo", "Atualizar um negócio do Bwipo no painel",
       "Relê um negócio do Bwipo (número do card ou RGM) para o espelho do painel. Em Ganho com RGM, fixa a venda "
       "no responsável. Pede confirmação no painel.", AtualizarLead, "vendas", "escrita", "sensivel", "painel",
       "Atualizar lead (mini-sync)", nivel_minimo="total", previa=True, cache=False, padrao_ligada=False),
    _f("venda_creditar_consultor", "Creditar a venda de um RGM para um consultor",
       "Fixa manualmente o dono da venda (conflito). Muda ranking, metas e premiação: pede confirmação no painel.",
       Creditar, "vendas", "escrita", "sensivel", "painel", "Conflitos de venda", nivel_minimo="total", previa=True,
       cache=False, padrao_ligada=False),
    _f("venda_desfazer_decisao", "Desfazer a decisão manual de uma venda",
       "Remove a decisão manual do RGM e volta à regra automática. Confirmação reforçada no painel.",
       DesfazerDecisao, "vendas", "escrita", "destrutiva", "painel", "Conflitos de venda", nivel_minimo="total",
       previa=True, cache=False, padrao_ligada=False),
    _f("sync_bwipo_incremental", "Disparar o sync incremental do Bwipo",
       "Começa o Incremental do espelho do Bwipo (não começa outro se já há um rodando ou se terminou há < 60 s).",
       Vazio, "automacoes", "escrita", "operacional", "painel", "Sync Bwipo", nivel_minimo="total", so_admin=True,
       cache=False, padrao_ligada=False),
    # ── Administração do MCP pelo MCP (só ADMIN; privilégio = confirmação reforçada no painel) ──
    _f("mcp_admin_usuarios", "Usuários com acesso ao MCP", "Quem está liberado no MCP, perfil e conexões ativas.",
       Vazio, "administracao", "leitura", "consulta", "local", "Gerenciamento MCP", nivel_minimo="total",
       so_admin=True, cache=False, padrao_ligada=False),
    _f("mcp_admin_auditoria", "Auditoria do MCP", "Últimos registros da auditoria (parâmetros já sanitizados).",
       AdminAuditoria, "administracao", "leitura", "consulta", "local", "Gerenciamento MCP", nivel_minimo="total",
       so_admin=True, cache=False, padrao_ligada=False),
    _f("mcp_admin_propor_permissao", "Propor mudança de permissão",
       "Registra um pedido de mudança de acesso/permissão. Só é aplicado depois que um ADMIN confirma no painel "
       "(outro ADMIN, se for para você mesmo).", ProporPermissao, "administracao", "escrita", "privilegio", "local",
       "Gerenciamento MCP", nivel_minimo="total", so_admin=True, cache=False, padrao_ligada=False),
    _f("mcp_admin_revogar_sessoes", "Revogar as conexões de um usuário",
       "Pede a revogação de todas as conexões MCP de um usuário. Confirmação reforçada no painel.",
       RevogarSessoes, "administracao", "escrita", "destrutiva", "local", "Gerenciamento MCP", nivel_minimo="total",
       so_admin=True, cache=False, padrao_ligada=False),
]}


def schema(f: Ferramenta) -> dict:
    s = f.args.model_json_schema()
    s.pop("title", None)
    s.setdefault("properties", {})
    s["additionalProperties"] = False
    return s
