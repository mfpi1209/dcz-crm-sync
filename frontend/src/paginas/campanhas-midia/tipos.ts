/** Formato das respostas de /api/campanhas-midia/* (routes/campanhas_midia.py). */

export type Serie = Record<string, number[]>;
export type Indisponivel = { disponivel: false; motivo: string };

export interface Hoje {
  por_hora: Serie;
  por_origem: Record<string, Serie>;
  por_curso: Record<string, Serie>;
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
  /** Primeiro dia (AAAA-MM-DD) dos leads contados: início da janela de 12 semanas ou 01/10/2026. */
  desde?: string;
  etapas: Etapa[];
  mediana_dias_entre_etapas: Record<string, number>;
  motivos_perda: { etapa: string; origem: string; motivo: string; total: number }[];
  semanas: { maduras: Semana[]; maturando: Semana[] };
}

export interface Lado { leads: number; matriculas: number; taxa: number | null }
export interface ItemMidia { chave: string; maduras: Lado; maturando: Lado }
/** Datas (AAAA-MM-DD) que a aba Mídia considera, pela data de entrada do lead. */
export interface Periodo { maduras_ini: string; maduras_fim: string; maturando_ini: string; maturando_fim: string; dias_maturacao: number }
export interface Midia {
  google: Record<string, ItemMidia[]>;
  meta: Record<string, ItemMidia[]>;
  whatsapp_site: Record<string, unknown> & { fonte: string; conversas_com_ref: number };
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
