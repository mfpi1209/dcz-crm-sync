/** Respostas de /api/inadimplencia/historico/* (routes/inad_historico.py). */

export type Situacao = "pagou" | "saiu" | "sem_matricula" | "devendo" | "entrou";

export interface RodadaLista {
  id: number;
  data: string;
  arquivos: { competencia: string; nome?: string; titulos?: number }[];
}

export interface PontoResumo {
  rodada_id: number;
  data: string;
  competencia: string;
  alunos_devendo: number;
  valor_aberto: number;
  /** Especulação: valor em aberto × pct_repasse_especulado (30%). */
  repasse_aberto: number;
  media_por_aluno: number;
  pct_recuperado_alunos: number;
  pct_recuperado_valor: number;
  [campo: string]: number | string;
}

export interface LinhaTabela {
  competencia: string;
  label: string;
  base_alunos: number;
  base_valor: number;
  alunos_devendo: number;
  valor_aberto: number;
  pagaram_total: number;
  sairam_total: number;
  sem_matricula_total: number;
  valor_recuperado: number;
  pct_recuperado_alunos: number;
  pct_recuperado_valor: number;
  repasse_aberto: number;
  /** Real: planilha de comissão, só de quem pagou a dívida. */
  repasse_recuperado: number;
  pagou_sem_comissao: number;
}

export interface Resumo {
  rodadas: { id: number; data: string }[];
  competencias: { value: string; label: string }[];
  series: { competencia: string; label: string; pontos: PontoResumo[] }[];
  posicao: null | {
    data: string;
    cartoes: {
      alunos_devendo: number;
      valor_aberto: number;
      pagaram: number;
      valor_pago: number;
      sairam: number;
      sem_matricula: number;
      entraram: number;
      valor_recuperado: number;
      repasse_aberto: number;
      repasse_recuperado: number;
      pagou_sem_comissao: number;
    };
    tabela: LinhaTabela[];
  };
  pct_repasse_especulado: number;
  /** false para quem não é admin: o servidor tira os valores (R$, repasse) da resposta. */
  completo?: boolean;
}

export interface AlunoHistorico {
  rgm: string;
  nome: string;
  polo: string;
  curso: string;
  competencia: string;
  valor_aberto: number;
  valor_anterior: number | null;
  situacao: Situacao;
  situacao_matriculado: string | null;
}

export interface PaginaAlunos {
  alunos: AlunoHistorico[];
  total: number;
  pagina: number;
  por_pagina: number;
}

export const H = "/api/inadimplencia/historico/";

/** 1234.5 → "R$ 1.234,50" (espaço comum, para casar com o texto da tela). */
export function reais(v: number | null | undefined): string {
  if (v == null) return "—";
  return "R$ " + Number(v).toLocaleString("pt-BR", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

/** "2027-01-09" → "09/01/27" (eixo dos gráficos). */
export function dataCurta(iso: string): string {
  const [a, m, d] = iso.split("-");
  return `${d}/${m}/${a.slice(2)}`;
}
