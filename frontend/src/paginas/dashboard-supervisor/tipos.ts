/** GET /api/dashboard/supervisor (routes/supervisor_dashboard.py) */
export interface Kpi {
  valor?: number;
  delta_pct?: number | null;
}

export interface LinhaRanking {
  posicao: number;
  nome?: string;
  vendas?: number;
  leads?: number;
  conversao?: number;
  tier?: string;
  meta_target?: number;
  progresso?: number;
}

export interface MediaPar {
  atual?: number;
  m6?: number;
  y1?: number;
}

export interface RespSupervisor {
  ok: boolean;
  error?: string;
  periodo?: { dt_ini?: string; dt_fim?: string; label?: string };
  kpis?: { novos_leads?: Kpi; vendas?: Kpi; aceites_pendentes?: Kpi; leads_parados?: Kpi };
  performance_diaria?: { labels?: string[]; leads?: number[]; vendas?: number[]; leads_yoy?: number[]; vendas_yoy?: number[] };
  medias?: { leads_dia?: MediaPar; vendas_total?: MediaPar };
  ranking?: LinhaRanking[];
  totais?: { total_vendas?: number; media_analista?: number; meta_global_pct?: number | null; status_campanha?: string };
  campanha?: { nome?: string } | null;
}

/** GET /api/distribuicao (webhook do n8n repassado pelo painel). */
export interface RespDistribuicao {
  fila_atendimento?: number;
  distribuicao?: { status?: string; fila?: number | string }[];
}

/** GET /api/lista-alunos/latest */
export interface RespInadimplencia {
  ok: boolean;
  has_data?: boolean;
  snapshot?: { uploaded_at?: string; row_count?: number };
  inadimplentes?: number;
  total_alunos?: number;
  pct_inadimplencia?: number | null;
}

/** GET /api/dashboard/students (só o que o painel acadêmico usa). */
export interface RespAlunos {
  grand_total?: number;
  totals?: { rematricula?: number };
  by_situacao?: Record<string, number>;
  by_polo?: Record<string, number>;
}

/** GET /api/dashboard/timeline */
export interface RespLinhaDoTempo {
  periods?: string[];
  series?: { novos?: number[]; rematricula?: number[]; regresso?: number[]; recompra?: number[] };
}
