import type { Saude } from "./api";

export interface ProgressoJob { pct?: number; etapa?: string }

/** Notas do ENEM lidas do boletim que o candidato mandou no WhatsApp. */
export interface NotasBoletim { linguagens: number; humanas: number; natureza: number; matematica: number; redacao: number }

export interface BoletimLido {
  mensagemId?: string;
  recebidoEm?: string;
  mimeType?: string;
  ano?: number;
  notas?: Partial<NotasBoletim>;
  media?: number;
  modelo?: string;
}

/** Quando a leitura do boletim não deu certo: quantos anexos foram lidos e por quê. */
export interface BoletimTentativa { anexosLidos: number; motivo: string }

/** Resposta de `GET orq/fila/<J>/boletim`. */
export interface RespostaBoletim { ok: boolean; mimeType: string; base64: string }

/** Tentativa anterior de um mesmo negócio (o serviço reabre o mesmo job a cada novo disparo). */
export interface TentativaAnterior {
  status: string;
  code?: string | null;
  motivo?: string | null;
  engine?: string | null;
  concluidoEm?: string | null;
  bloqueio?: { orderId: string; inscricaoSIAA?: string | null; forma?: string; ciclo?: string } | null;
}

export type EstadoTratativa = "em_analise" | "revisado" | "resolvido";

export interface Tratativa {
  estado: EstadoTratativa | "pendente";
  por?: string | null;
  em?: string | null;
  nota?: string | null;
}

export interface Job {
  id: string;
  status: string;
  /** Nº da tentativa deste negócio; ausente = 1. */
  tentativa?: number;
  historico?: TentativaAnterior[];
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
  /** Notas lidas do boletim do ENEM por IA (só quando a inscrição chegou sem notas). */
  boletim?: BoletimLido | null;
  boletimTentativa?: BoletimTentativa | null;
  resumo?: { primeiroNome?: string; cpf?: string; curso?: string; polo?: string; forma?: string };
  /** Marcada por um admin como "não vinculou ao SIAA": libera reescrever a inscrição na loja. */
  naoVinculou?: { orderId: string; inscricaoSIAA?: string | null; por?: string | null; em?: string | null; motivo?: string | null } | null;
  /** Tratativa da equipe (painel): em análise, revisado ou resolvido; sem ela, pendente. */
  tratativa?: Tratativa | null;
  /** Histórico das marcações de tratativa (últimas 20). */
  tratativas?: Tratativa[];
  /** Tirada da lista; só aparece em Fila > Arquivados. */
  arquivado?: { por?: string | null; em?: string | null } | null;
  resultado?: { orderId?: string; polo?: string; linkAluno?: string; linkTipo?: string; inscricaoSIAA?: string; numeroInscricao?: string };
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
  /** Matrícula concluída na loja (vestibular). */
  matriculado?: boolean;
  /** Inscrição sem prova (ENEM, Segunda Graduação, Transferência, Pós): só o status da loja. */
  semProva?: boolean;
  enemComNota?: boolean;
  /** statusGraduacao do lead na loja (null antes da 1ª consulta). */
  status?: number | null;
  consultadoEm?: string | null;
  /** Transferência e Segunda Graduação: próxima consulta à loja (horários fixos). */
  proximaConsulta?: string | null;
  /** Tag de situação atual e próximo aviso ao atendente (com os follow-ups ligados). */
  situacao?: { id?: string; tag: string; desde: string; proximo?: { em: string; passo: number; total: number; quem?: "aluno" | "atendente" } | null } | null;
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
