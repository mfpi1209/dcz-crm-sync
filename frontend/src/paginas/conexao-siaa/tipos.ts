/**
 * Respostas de /api/conexao-siaa/* (routes/conexao_siaa.py, lista branca do servidor).
 * Quase tudo pode vir null: o servidor devolve null para campo ausente ou fora do formato.
 */

export type ModuloStatus = "academico" | "financeiro" | "inscricoes";
export type ModuloRenov = "academico" | "financeiro" | "inscricoes";

export interface Resultado {
  em: string | null;
  classe: string | null;
  motivo: string | null;
  etapa: string | null;
  modo: string | null;
  status_http: number | null;
  duracao_ms: number | null;
  origem: string | null;
}

export interface Modulo {
  estado: string | null;
  ultima_confirmacao: string | null;
  ultima_verificacao: string | null;
  proxima_execucao: string | null;
  modo_usado: string | null;
  precisa_renovacao: boolean | null;
  ultimo_resultado: Resultado | null;
}

export interface Agenda {
  ativa: boolean | null;
  dias: number[] | null;
  inicio: string | null;
  fim: string | null;
  fuso?: string | null;
  intervalo_s: number | null;
  versao: number | null;
  atualizada_em?: string | null;
  intervalo_modo: string | null;
  intervalo_min_min: number | null;
  intervalo_max_min: number | null;
  aberta_agora: boolean | null;
  proxima_mudanca: string | null;
  ilegivel: boolean | null;
}

export interface Pausa {
  ativa: boolean | null;
  desde: string | null;
  motivo: string | null;
  versao: number | null;
  ilegivel: boolean | null;
}

export interface Worker {
  visto_em: string | null;
  iniciado_em: string | null;
  modo: string | null;
  intervalo_s: number | null;
  intervalo_modo: string | null;
  intervalo_min_s: number | null;
  intervalo_max_s: number | null;
  intervalo_sorteado_s: number | null;
  proxima_execucao: string | null;
}

export interface StatusConexao {
  ok: true;
  gerado_em: string | null;
  worker: Worker;
  agenda: Agenda;
  pausa_manual: Pausa;
  disponibilidade?: { estado: string | null; motivo: string | null };
  modulos: Partial<Record<ModuloStatus, Modulo>>;
  fora_da_agenda: string[] | null;
}

export interface ItemHistorico extends Resultado {
  modulo: string | null;
}

export interface Pagina<T> {
  ok: true;
  itens: T[];
  proximo_antes: string | null;
}

// ── Renovação automática ──
export interface ModuloExec {
  coleta: string | null;
  http: number | null;
  publicacao: string | null;
  vinculo?: string | null;
  sessao_validada: boolean | null;
  situacao?: string | null;
  motivo_situacao?: string | null;
}

export interface Execucao {
  id: string | null;
  tipo: string | null;
  estado: string | null;
  gatilho: { modulos: string[]; motivo: string | null } | null;
  criada_em: string | null;
  inicio: string | null;
  fim?: string | null;
  duracao_ms: number | null;
  ultimo_progresso: { etapa: string | null; em: string | null } | null;
  janela_fechou_durante: boolean | null;
  login: string | null;
  modulos: Partial<Record<ModuloRenov, ModuloExec>> | null;
  erro: string | null;
  proxima_acao?: string | null;
  modulos_solicitados?: string[] | null;
  resultado?: string | null;
}

export interface EstadoModuloEpisodio {
  tentativas_automaticas: number | null;
  bloqueado: boolean | null;
  bloqueio_motivo: string | null;
  resolvido: boolean | null;
  resolvido_em: string | null;
  liberado_em: string | null;
  reexpirado_em?: string | null;
}

export interface Tentativas {
  compartilhado: boolean | null;
  usadas: number | null;
  limite: number | null;
  restantes: number | null;
}

/** Visão por módulo do episódio (API com a política de repetição; ausente em API antiga). */
export interface VisaoModulo {
  estado: string | null;
  motivo: string | null;
  ultima_falha: string | null;
  proxima_tentativa: string | null;
  proxima_verificacao: { em: string | null; motivo: string | null } | null;
  tentativas: Tentativas | null;
  repeticao_ativa: boolean | null;
  acao_manual: boolean | null;
}

export interface Repeticao {
  politica_ativa: boolean | null;
  limite: number | null;
  execucoes: number | null;
  saldo: number | null;
  proxima_tentativa_em: string | null;
  aguardando_repeticao: string[] | null;
  confirmando_recuperacao: string[] | null;
  intervencao_necessaria: boolean | null;
  ultima_falha: string | null;
  liberacoes: number | null;
}

export interface Funcoes {
  repeticao_automatica: boolean | null;
  espacamento_pings: boolean | null;
  renovacao_inscricoes: boolean | null;
}

export interface Episodio {
  id: string | null;
  desde: string | null;
  modulos: string[];
  motivo: string | null;
  tentativas_automaticas: number | null;
  bloqueado: boolean | null;
  bloqueio_motivo: string | null;
  liberado_em: string | null;
  modulos_estado?: Partial<Record<ModuloRenov, EstadoModuloEpisodio>> | null;
  modulos_visao?: Partial<Record<ModuloRenov, VisaoModulo>> | null;
  repeticao?: Repeticao | null;
}

export interface Alvos {
  renovar_agora: string[] | null;
  liberar: string[] | null;
  automatica: string[] | null;
}

export interface StatusRenovacao {
  ok: true;
  gerado_em: string | null;
  estado: string | null;
  motivo_estado: string | null;
  config: { ativa: boolean | null; suspensa: boolean | null; versao: number | null; atualizada_em?: string | null };
  executor: { visto_em: string | null; ocupado: boolean | null };
  episodio: Episodio | null;
  execucao_atual: Execucao | null;
  ultima_execucao: Execucao | null;
  ultima_renovacao_ok: string | null;
  proxima_acao: string | null;
  alvos?: Alvos | null;
  funcoes?: Funcoes | null;
}

// ── Incidentes ──
export interface IncidenteAberto {
  tipo: string | null;
  titulo: string | null;
  modulo: string | null;
  motivo: string | null;
  aberto_em: string | null;
}

export interface AvisoIncidente {
  tipo: string | null;
  estado: string | null;
  titulo: string | null;
  modulo: string | null;
  motivo: string | null;
  aberto_em: string | null;
  recuperado_em: string | null;
  tem_aviso: boolean;
  lidos: number;
  destinatarios: number;
  fora_da_api: boolean;
}

export interface Incidentes {
  ok: true;
  geracao_ativa: boolean;
  erro_api: string | null;
  destinatarios_configurados: string[];
  avaliado_em: string | null;
  abertos: IncidenteAberto[] | null;
  destinatarios_ausentes: string[] | null;
  destinatarios_encontrados?: number | null;
  avisos: AvisoIncidente[] | null;
  ultima_sincronizacao: string | null;
  erro_sincronizacao: string | null;
}
