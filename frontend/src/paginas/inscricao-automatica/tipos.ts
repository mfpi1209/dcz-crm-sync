import type { Saude } from "./api";

export interface ProgressoJob { pct?: number; etapa?: string }

export interface Job {
  id: string;
  status: string;
  code?: string;
  modo?: string;
  origem?: string;
  engine?: string;
  failoverUsado?: boolean;
  criadoEm?: string;
  ms?: number | null;
  dealId?: string | number | null;
  temPayload?: boolean;
  progresso?: ProgressoJob | null;
  /** Pedido da loja que recusou a inscrição (JA_INSCRITO_FORMA); pode ser um pedido sem registro no SIAA. */
  bloqueio?: { orderId: string; inscricaoSIAA: string | null; forma: string; ciclo: string } | null;
  resumo?: { primeiroNome?: string; cpf?: string; curso?: string; polo?: string; forma?: string };
  resultado?: { polo?: string; linkAluno?: string; linkTipo?: string; inscricaoSIAA?: string; numeroInscricao?: string };
}

export interface RespostaFila { ok: boolean; jobs: Job[] }

export interface MotorSaude {
  available?: boolean;
  runs?: number;
  score?: number;
  consecutiveFails?: number;
  lastSuccessAt?: number | string | null;
}

/** `orq/health` completo (a casca só usa modo e simulação). */
export interface SaudeDetalhada extends Saude {
  engines?: string[];
  motores?: Record<string, MotorSaude>;
  fila?: {
    naFila?: number;
    rodando?: number;
    concorrencia?: number;
    mediaMs?: number;
    etaMs?: number;
    porStatus?: Record<string, number>;
  };
}

export interface ConfigMotores {
  ok: boolean;
  config?: { motores?: { ordem?: string[]; habilitados?: string[]; fallback?: boolean } };
}

export interface ItemAcompanhamento {
  id: string;
  regresso?: boolean;
  resultado?: string | null;
  abriu?: boolean;
  naoAbriu?: boolean;
  abriuSemTerminar?: boolean;
}
export interface RespostaAcompanhamento { ok: boolean; acompanhamento?: { lista?: ItemAcompanhamento[] } }

export interface ItemRetorno {
  jobId?: string;
  dealId?: string | number;
  desfecho?: string;
  estado?: string;
  tentativas?: number;
  motivo?: string;
  etapaId?: string | number;
  ultimaEm?: string;
  criadoEm?: string;
}
export interface Retorno {
  ativo?: boolean;
  crm1Configurado?: boolean;
  contagem?: { falhou?: number; pulado?: number };
  itens?: ItemRetorno[];
}
export interface RespostaRetorno { ok: boolean; retorno?: Retorno }
