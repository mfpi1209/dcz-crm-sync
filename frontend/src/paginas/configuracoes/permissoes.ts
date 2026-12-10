/**
 * Permissões por página do editor de usuários (porta de static/js/config.js: PAGE_LABELS,
 * CATEGORY_PRESETS e PAGE_GROUPS_CONFIG). A lista de páginas existentes vem do servidor
 * (`all_pages` do GET /api/users); aqui só ficam os rótulos, os grupos e os presets.
 */

export const PAGE_LABELS: Record<string, string> = {
  dashboard: "Dashboard", search: "Buscar", sync: "Sync/Delta CRM Acadêmico",
  kommo_sync: "Sync/Delta CRM Comercial",
  bwipo_sync: "Sync Bwipo",
  bwipo_comercial: "Dashboard Comercial Bwipo",
  update: "Upload Acadêmico", pipeline: "Atualização CRM Acadêmico",
  match_merge: "Upload Comercial", comercial_rgm: "Comercial RGM",
  logs: "Logs / Relatórios", distribuicao: "Distribuição",
  ativacoes: "Ativações Acadêmicas",
  motor_ativacoes: "Motor de Ativações",
  intelligence: "Inteligência", inadimplencia: "Inadimplência",
  feedback: "Feedback", config: "Configurações", schedule: "Agendamento",
  inscricao: "Inscrições",
  inscricao_automatica: "Inscrição - Automática",
  inscricao_automatica_admin: "Inscrição - Automática · administrar",
  comparar_cursos: "Comparar Cursos",
  recomendacao_cursos: "Recomendação",
  localizacao_polos: "Localização",
  info_cursos: "Informações de Cursos",
  leads_inscricao: "Leads em Inscrição Automática",
  cadastro_leads: "Cadastro de Leads",
  subir_blog: "Subir Blog",
  assistente_ia: "Assistente IA",
  mcp_gestao: "Gerenciamento MCP (só admin)",
  mcp_conexoes: "Minhas conexões MCP (todos, com o MCP ligado)",
  avisos: "Avisos",
  kommo_dispatcher: "Monitor de Conversas",
  minha_performance: "Minha Performance",
  leads_parados: "Leads Parados",
  premiacao_admin: "Premiação (Admin)",
  ajustes_matricula: "Ajustes de Matrícula",
  macro_email: "Macro Email",
  repasse: "Repasse",
  financeiro: "Financeiro",
  financeiro_consultar: "Financeiro · consultar",
  financeiro_importar: "Financeiro · importar relatório",
  financeiro_conciliar: "Financeiro · conciliar e repasses",
  financeiro_regras: "Financeiro · regras, turmas e custos",
  financeiro_reprocessar: "Financeiro · reprocessar",
  financeiro_dashboards: "Dashboards Financeiros",
  financeiro_simulador: "Planejamento e Simulação (salvar cenários e metas)",
  dist_consultor: "Distribuição Consultor",
  recadastros: "Recadastros",
  vocacional: "Dashboard Vocacional",
  comercial_dashboard: "Dashboard Atendimentos",
  auditoria_comercial: "Feedback Comercial",
  "meta-campaigns": "Campaign Performance",
  campanhas_midia: "Campanhas",
  dist_comercial: "Distribuição Comercial",
  atualizar_preco: "Atualizar Preço",
  precos_bwipo: "Preços dos cursos (Bwipo)",
  captacao: "Captação Externa",
  clicks: "QR Codes",
  leads_promotores: "Leads · Promotores",
  meus_atendimentos: "Meus Atendimentos",
  academico_interacoes: "Interações Acadêmicas",
  premiacoes_internas: "Premiações (Gestores)",
  aprovacao_premiacoes: "Central de Aprovação de Premiações",
  rematricula: "Rematrícula",
  disparador_whatsapp: "Disparador WhatsApp (acesso geral)",
  disparador_whatsapp_disparador: "Disparador WhatsApp · Disparador",
  disparador_whatsapp_painel: "Disparador WhatsApp · Painel",
  disparador_whatsapp_metas: "Disparador WhatsApp · Metas",
  disparador_whatsapp_alunos: "Disparador WhatsApp · Alunos",
  disparador_whatsapp_calendario: "Disparador WhatsApp · Calendário",
  disparador_whatsapp_bases: "Disparador WhatsApp · Bases",
  disparador_whatsapp_relatorios: "Disparador WhatsApp · Relatórios",
  disparador_whatsapp_conversao: "Disparador WhatsApp · Conversão",
  disparador_whatsapp_meu_painel: "Disparador WhatsApp · Meu Painel",
  disparador_whatsapp_regras: "Disparador WhatsApp · Regras",
  solicitacoes_ti: "Abrir chamado (formulário TI/Marketing)",
  meus_chamados_ti: "Meus chamados",
  chamados_ti: "Fila de chamados · TI",
  chamados_marketing: "Fila de chamados · Marketing",
  tracker_tarefas: "Tracker de Tarefas - TI",
  conexao_siaa: "Conexão SIAA",
  simulador_comercial_supervisor: "Avaliação Comercial · Resultados",
  simulador_academico: "Avaliação Acadêmica",
  simulador_academico_supervisor: "Avaliação Acadêmica · Resultados",
};

export const CATEGORIAS = [
  "Comercial",
  "Suporte Comercial",
  "Supervisor Comercial",
  "Acadêmico",
  "Supervisor Acadêmico",
  "TI",
  "Marketing",
] as const;

export const NIVEIS: { valor: string; rotulo: string }[] = [
  { valor: "viewer", rotulo: "Visualizador" },
  { valor: "editor", rotulo: "Editor" },
  { valor: "admin", rotulo: "Administrador" },
];

const FERRAMENTAS_FULL = ["comparar_cursos", "recomendacao_cursos", "localizacao_polos", "info_cursos", "leads_inscricao"];
const FERRAMENTAS_BASIC = ["comparar_cursos", "recomendacao_cursos", "localizacao_polos", "info_cursos"];

/** Cada preset substitui por completo as permissões marcadas. */
export const CATEGORY_PRESETS: Record<string, string[]> = {
  Comercial: [...FERRAMENTAS_FULL, "minha_performance", "repasse", "dist_consultor", "search", "avisos"],
  Acadêmico: [...FERRAMENTAS_BASIC, "meus_atendimentos", "academico_interacoes", "search", "avisos"],
  "Suporte Comercial": [...FERRAMENTAS_BASIC, "minha_performance", "premiacao_admin", "search", "avisos"],
  "Supervisor Comercial": [
    "dashboard", "search", "avisos",
    ...FERRAMENTAS_FULL,
    "dist_consultor", "comercial_rgm", "dist_comercial", "inscricao",
    "recadastros", "comercial_dashboard", "auditoria_comercial",
    "leads_parados", "minha_performance", "repasse",
    "solicitacoes_ti", "meus_chamados_ti",
  ],
  "Supervisor Acadêmico": [
    "dashboard", "search", "avisos",
    "ativacoes", "distribuicao", "intelligence", "inadimplencia",
    "feedback", "macro_email", "meus_atendimentos", "rematricula",
    "academico_interacoes",
    ...FERRAMENTAS_BASIC,
    "solicitacoes_ti", "meus_chamados_ti",
  ],
  TI: ["dashboard", "search", "avisos", "chamados_ti", "meus_chamados_ti"],
  Marketing: ["dashboard", "avisos", "solicitacoes_ti", "meus_chamados_ti", "chamados_marketing"],
};

export interface GrupoPaginas {
  label: string;
  section?: string;
  icon: string;
  pages: string[];
  subItems?: { icon: string; label: string }[];
}

/** Espelho dos grupos do menu antigo (a mesma ordem; as cores saem do tema). */
export const PAGE_GROUPS_CONFIG: GrupoPaginas[] = [
  { label: "Geral", icon: "dashboard", pages: ["dashboard", "search", "avisos"] },
  {
    label: "Acadêmico", section: "Operação", icon: "school",
    pages: [
      "meus_atendimentos", "academico_interacoes", "ativacoes", "motor_ativacoes", "distribuicao", "intelligence",
      "inadimplencia", "feedback", "macro_email", "rematricula", "disparador_whatsapp",
      "simulador_academico", "simulador_academico_supervisor",
      "disparador_whatsapp_painel", "disparador_whatsapp_metas",
      "disparador_whatsapp_disparador", "disparador_whatsapp_alunos",
      "disparador_whatsapp_calendario", "disparador_whatsapp_bases",
      "disparador_whatsapp_relatorios", "disparador_whatsapp_conversao",
      "disparador_whatsapp_meu_painel", "disparador_whatsapp_regras",
    ],
  },
  {
    label: "Ferramentas", section: "Operação", icon: "lightbulb",
    pages: ["assistente_ia", "mcp_conexoes", "mcp_gestao", "subir_blog", "comparar_cursos", "recomendacao_cursos", "localizacao_polos", "info_cursos", "leads_inscricao", "cadastro_leads"],
  },
  {
    label: "Comercial", section: "Operação", icon: "trending_up",
    pages: [
      "dist_consultor", "comercial_rgm", "bwipo_comercial", "premiacao_admin", "dist_comercial", "inscricao",
      "inscricao_automatica", "inscricao_automatica_admin",
      "recadastros", "comercial_dashboard", "auditoria_comercial",
      "atualizar_preco", "precos_bwipo", "leads_parados", "minha_performance", "repasse",
      "captacao", "clicks", "leads_promotores", "simulador_comercial", "simulador_comercial_supervisor",
    ],
  },
  {
    label: "Vocacional", section: "Operação", icon: "psychology",
    pages: ["vocacional"],
    subItems: [
      { icon: "filter_alt", label: "Visão Geral do Funil" },
      { icon: "ads_click", label: "Análise de Tráfego" },
      { icon: "quiz", label: "Comportamento Quiz" },
      { icon: "person_add", label: "Conversão de Leads" },
      { icon: "school", label: "Interesse em Cursos" },
      { icon: "swap_horiz", label: "Funil por Canal" },
      { icon: "phone_in_talk", label: "Status Comercial" },
    ],
  },
  { label: "Campanhas", section: "Operação", icon: "pie_chart", pages: ["meta-campaigns", "campanhas_midia"] },
  {
    label: "Chamados", section: "Operação", icon: "support_agent",
    pages: ["solicitacoes_ti", "meus_chamados_ti", "chamados_ti", "chamados_marketing"],
  },
  {
    label: "Financeiro", section: "Operação", icon: "account_balance",
    pages: [
      "financeiro_consultar", "financeiro_importar", "financeiro_conciliar", "financeiro_regras", "financeiro_reprocessar",
      "financeiro_dashboards", "financeiro_simulador",
    ],
  },
  { label: "TI", section: "Operação", icon: "developer_board", pages: ["tracker_tarefas", "conexao_siaa"] },
  {
    label: "Premiações Internas", section: "Operação", icon: "workspace_premium",
    pages: ["premiacoes_internas", "aprovacao_premiacoes"],
  },
  {
    label: "Sistema", section: "Sistema", icon: "settings",
    pages: ["config", "schedule", "kommo_dispatcher", "logs", "ajustes_matricula"],
  },
  {
    label: "Sistema — CRM", section: "Sistema", icon: "sync_alt",
    pages: ["pipeline", "update", "kommo_sync", "bwipo_sync", "match_merge"],
  },
];

export const DISPARADOR_MASTER = "disparador_whatsapp";
export const DISPARADOR_WHATSAPP_CHILDREN = [
  "disparador_whatsapp_painel",
  "disparador_whatsapp_metas",
  "disparador_whatsapp_disparador",
  "disparador_whatsapp_alunos",
  "disparador_whatsapp_calendario",
  "disparador_whatsapp_bases",
  "disparador_whatsapp_relatorios",
  "disparador_whatsapp_conversao",
  "disparador_whatsapp_meu_painel",
  "disparador_whatsapp_regras",
];

export const ehFilhoDisparador = (slug: string) => DISPARADOR_WHATSAPP_CHILDREN.includes(slug);

/** Rótulo curto dos filhos do Disparador (sem o prefixo). */
export function rotuloCurto(slug: string): string {
  const r = PAGE_LABELS[slug] || slug;
  return r.replace(/^Disparador WhatsApp\s*·\s*/, "").replace(/^Disparador WhatsApp\s+/, "");
}

export const rotuloPagina = (slug: string) => PAGE_LABELS[slug] || slug;

export function slugDoGrupo(label: string): string {
  return (
    String(label)
      .toLowerCase()
      .normalize("NFD")
      .replace(/[̀-ͯ]/g, "")
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/(^-|-$)/g, "") || "grp"
  );
}

export interface ItemPagina {
  slug: string;
  /** Mestre do Disparador: leva os filhos junto. */
  filhos?: string[];
}

export interface GrupoMontado {
  label: string;
  slug: string;
  icon: string;
  itens: ItemPagina[];
  subItems?: { icon: string; label: string }[];
}

export interface SecaoMontada {
  chave: string;
  label: string | null;
  grupos: GrupoMontado[];
}

function montarGrupo(g: GrupoPaginas, todas: string[]): GrupoMontado | null {
  const doGrupo = g.pages.filter((p) => todas.includes(p));
  if (!doGrupo.length) return null;
  const itens: ItemPagina[] = [];
  for (const p of doGrupo) {
    if (p === DISPARADOR_MASTER) {
      itens.push({ slug: p, filhos: DISPARADOR_WHATSAPP_CHILDREN.filter((c) => todas.includes(c)) });
    } else if (!ehFilhoDisparador(p)) {
      itens.push({ slug: p });
    }
  }
  return { label: g.label, slug: slugDoGrupo(g.label), icon: g.icon, itens, subItems: g.subItems };
}

/**
 * Monta as seções do editor na mesma ordem da antiga: grupos por seção (na ordem em que a
 * seção aparece), só com as páginas que o servidor devolveu, e um grupo "Outras" no fim com o
 * que não está em nenhum grupo (para não sumir em silêncio).
 */
export function montarSecoes(todas: string[]): SecaoMontada[] {
  const secoes: SecaoMontada[] = [];
  const mapa = new Map<string, SecaoMontada>();
  for (const g of PAGE_GROUPS_CONFIG) {
    const chave = g.section || "__top";
    let s = mapa.get(chave);
    if (!s) {
      s = { chave, label: g.section || null, grupos: [] };
      mapa.set(chave, s);
      secoes.push(s);
    }
    const m = montarGrupo(g, todas);
    if (m) s.grupos.push(m);
  }
  const resultado = secoes.filter((s) => s.grupos.length);
  const agrupadas = new Set<string>();
  for (const g of PAGE_GROUPS_CONFIG) for (const p of g.pages) agrupadas.add(p);
  const sobras = todas.filter((p) => !agrupadas.has(p) && !ehFilhoDisparador(p));
  if (sobras.length) {
    const extra = montarGrupo({ label: "Outras", icon: "more_horiz", pages: sobras }, todas);
    if (extra) resultado.push({ chave: "__outras", label: null, grupos: [extra] });
  }
  return resultado;
}

/** Slugs na ordem em que as caixas aparecem na tela (é a ordem em que a antiga envia `pages`). */
export function slugsNaOrdem(secoes: SecaoMontada[]): string[] {
  const lista: string[] = [];
  for (const s of secoes)
    for (const g of s.grupos)
      for (const i of g.itens) {
        lista.push(i.slug);
        if (i.filhos) lista.push(...i.filhos);
      }
  return lista;
}

/** Slugs das caixas de um grupo. */
export function slugsDoGrupo(g: GrupoMontado): string[] {
  return g.itens.flatMap((i) => [i.slug, ...(i.filhos ?? [])]);
}
