/** Formato das respostas de /api/campanhas-midia/* (routes/campanhas_midia.py). */

export type Serie = Record<string, number[]>;
export type Indisponivel = { disponivel: false; motivo: string };

export interface Hoje {
  /** Dia mostrado (AAAA-MM-DD) e se é hoje (até agora) ou um dia passado (inteiro). */
  dia?: string;
  e_hoje?: boolean;
  /** Séries acumuladas por hora: hoje, ontem e semana_-1 (mesmo dia da semana passada). */
  por_hora: Serie;
  /** Leads por dia nos últimos 30 dias (hoje incluído, até agora), por origem. */
  por_dia?: { dia: string; total: number; por_origem: Record<string, number> }[];
  por_origem: Record<string, Serie>;
  por_curso: Record<string, Serie>;
  /** Leads do mesmo dia do mês anterior (31 → último dia do mês), até a mesma hora quando é hoje. */
  mes_anterior?: Indisponivel | { disponivel: true; dia: string; total: number };
  /** Leads (dia de entrada, BRT) e matrículas (dia da matrícula) por dia, desde 01/10/2026 até o dia mostrado. */
  /** gasto_meta e leads_meta (leads do CRM com origem Meta) só vêm quando o gasto da Meta está sincronizado. */
  evolucao?: { dia: string; leads: number; matriculas: number; gasto_meta?: number; leads_meta?: number }[];
  investimento_meta?: InvestimentoDia;
  recebidos_por_atendente: { atendente: string; recebidos: number; tocados: number | null }[];
  fila: Indisponivel | { disponivel: true; itens: { atendente: string; leads: number; espera_max_s: number }[] };
  mediana_primeiro_contato: Indisponivel | { disponivel: true; hoje_s: number | null; semanas_anteriores_s: Record<string, number> };
}

export interface Etapa { etapa: string; total: number; taxa_desde_anterior: number | null; disponivel: boolean }
export interface Semana { semana: string; leads: number; matriculas: number; taxa: number | null }
/** Matrículas por canal que converteu (último toque antes da matrícula) e por primeiro toque. */
export interface Atribuicao {
  total: number;
  por_origem: { origem: string; matriculas: number; participacao: number | null; primeiro_toque: number }[];
  canais: { "1": number; "2": number; "3+": number; sem_origem: number };
  caminhos: { caminho: string[]; matriculas: number }[];
}
export interface Funil {
  atribuicao?: Atribuicao;
  /** Leads criados no período por origem do lead. */
  leads_por_origem?: Record<string, number>;
  /** "Outras" aberto pela fonte real (utm_source ou outro rastro): leads da janela e matrículas desses leads. */
  outras_detalhe?: { fonte: string; site?: string | null; leads: number; matriculas: number }[];
  /** Google Ads aberto pelo site (mesma regra da aba Campanhas). */
  google_detalhe?: { fonte: string; leads: number; matriculas: number }[];
  /** Orgânico por onde entrou: indicação de consultor, site do formulário, WhatsApp do site, página ou origem no CRM. */
  organico_detalhe?: { fonte: string; leads: number; matriculas: number }[];
  /** Primeiro dia (AAAA-MM-DD) dos leads contados: início da janela de 12 semanas ou 01/10/2026. */
  desde?: string;
  /** Último dia (AAAA-MM-DD) dos leads contados. */
  ate?: string;
  etapas: Etapa[];
  mediana_dias_entre_etapas: Record<string, number>;
  motivos_perda: { etapa: string; origem: string; motivo: string; total: number }[];
  semanas: { maduras: Semana[]; maturando: Semana[] };
}

export interface Lado { leads: number; matriculas: number; taxa: number | null }
/** Gasto da Meta ligado a uma linha (anúncio pelo id; conjunto e campanha pelo nome). */
export interface InvestimentoItem {
  gasto: number; gasto_maduras: number; impressoes: number; cliques: number; conversas: number; leads_meta: number;
  /** gasto do período ÷ leads do período (maduras + maturando) */
  custo_lead: number | null;
  /** gasto das semanas maduras ÷ matrículas dessas semanas */
  custo_matricula: number | null;
}
export type InvestimentoMeta = Indisponivel | (InvestimentoItem & {
  disponivel: true; leads_crm: number; leads_crm_maduras: number; matriculas_maduras: number; atualizado_em: string | null;
});
export type InvestimentoDia = Indisponivel | {
  disponivel: true; dia: string; gasto: number; gasto_ontem: number; leads_meta: number; conversas: number;
  custo_lead: number | null; atualizado_em: string | null;
};
export interface ItemMidia {
  chave: string; maduras: Lado; maturando: Lado;
  /** Meta: nome do anúncio (a chave é o id), gasto e custos; sem_lead = gastou e não trouxe lead no período. */
  nome?: string; investimento?: InvestimentoItem; sem_lead?: boolean;
  /** Só nas campanhas: site de onde veio a maior parte dos leads e em quantos sites ela apareceu. */
  site?: string | null; sites?: number;
}
/** Datas (AAAA-MM-DD) que a aba Mídia considera, pela data de entrada do lead. */
export interface Periodo {
  ini?: string; fim?: string; escolhido?: boolean;
  /** null quando o período escolhido não tem esse lado (só semanas maduras, ou só recentes). */
  maduras_ini: string | null; maduras_fim: string | null; maturando_ini: string | null; maturando_fim: string | null;
  dias_maturacao: number;
}
export interface Midia {
  google: Record<string, ItemMidia[]>;
  meta: { [dim: string]: ItemMidia[] | InvestimentoMeta | undefined; investimento?: InvestimentoMeta };
  whatsapp_site: Record<string, unknown> & { fonte: string; conversas_com_ref: number };
  /** Leads × matrículas por canal de origem (todas as origens). */
  por_canal?: ItemMidia[];
  periodo?: Periodo;
}

export interface ItemAceite {
  id: string;
  titulo: string;
  valor_painel: number | null;
  valor_referencia: number | null;
  diferenca_pct: number | null;
  limite_pct: number;
  ok: boolean | null;
  sql: string;
  fonte: string;
  motivo: string | null;
}
export interface Aceite { dia: string; itens: ItemAceite[] }

/** /api/campanhas-midia/rastreio?dias=7|30|90|0: entradas nos sites (campanhas_google) ligadas ao CRM pelo telefone. */
export interface ContagemCanais { google: number; meta: number; outras: number; organico: number }
export interface Rastreio {
  periodo: { ini: string; fim: string; dias: number | null };
  atualizado: { ultima_entrada: string | null; sincronizado_em: string | null };
  kpis: {
    entradas: number; pessoas: number; recadastros: number; novos: number; rastreadas: number;
    pct_rastreadas: number | null; google: number; pessoas_no_crm: number; pct_no_crm: number | null;
  };
  por_dia: (ContagemCanais & { dia: string; recadastros: number })[];
  por_site: (ContagemCanais & { site: string; entradas: number; pessoas: number; recadastros: number; pct_rastreadas: number | null; matriculas: number })[];
  atribuicao: {
    total: number;
    por_canal: { canal: string; ultimo: number; participacao: number | null; primeiro: number }[];
    toques: { "1": number; "2": number; "3+": number; sem_rastro: number };
    passou_site: number;
    recadastrou: number;
    /** Pessoas com clique no WhatsApp do site antes da matrícula (só com contact_id em ref-falou). */
    clicou_whatsapp?: number;
    caminhos: { caminho: string[]; matriculas: number }[];
  };
  cliques_whatsapp?: CliquesWhatsapp;
  /** Filtro aplicado: todos, só campanha ou só orgânico (formulários e cliques). */
  tipo?: "todos" | "campanha" | "organico";
}

/** Cliques no botão de WhatsApp dos sites (n8n whatsapp-clique). `conversaram` null = sem a tabela ref-falou. */
export type CliquesWhatsapp = Indisponivel | {
  disponivel: true;
  desde: string | null;
  total: number;
  conversaram: number | null;
  pct_conversaram: number | null;
  com_campanha: number;
  pct_com_campanha: number | null;
  ligado_a_matricula: boolean;
  por_canal: ContagemCanais;
  por_dia: (ContagemCanais & { dia: string })[];
  por_pagina: { pagina: string; cliques: number; conversaram: number | null }[];
  por_campanha: { campanha: string; canal: string; cliques: number; conversaram: number | null }[];
  por_site: { site: string; cliques: number; conversaram: number | null }[];
};
