/** Formatos das respostas do serviço usadas pelos Relatórios (as mesmas da tela atual). */

export interface ItemContagem {
  nome: string;
  n: number;
}

export interface RegistroRecente {
  em: string;
  origem?: string | null;
  modo?: string | null;
  motor?: string | null;
  nome?: string | null;
  cpf?: string | null;
  forma?: string | null;
  curso?: string | null;
  polo?: string | null;
  ok?: boolean;
  status?: string | number | null;
  erro?: string | null;
  siaa?: string | null;
  orderId?: string | null;
  s?: number | null;
}

/** GET painel?de=&ate=&busca=&erros= */
export interface PainelResposta {
  ok?: boolean;
  periodo?: { de?: string; ate?: string };
  tempoMedioS?: number | null;
  total?: number;
  sucesso?: number;
  falha?: number;
  real?: number;
  ensaio?: number;
  erros?: ItemContagem[];
  porForma?: ItemContagem[];
  porDepartamento?: ItemContagem[];
  ultimos?: RegistroRecente[];
}

/** GET afiliados?de=&ate= (sem `chave`, a integração com o Supabase não está configurada). */
export interface AfiliadosResposta {
  ok?: boolean;
  chave?: string | null;
  valor?: number | null;
  totalIndicados?: number;
  periodo?: { afiliados: number; inscricoes: number } | null;
}

export interface SessaoSiaa {
  definida?: boolean;
  valida?: boolean;
  motivo?: string;
  por?: string;
  em?: string;
}

export interface LinhaRelatorio {
  criadoEm?: string;
  primeiroNome?: string | null;
  cpf?: string | null;
  curso?: string | null;
  polo?: string | null;
  status: string;
  motor?: string | null;
  inscricaoMotor?: string | null;
  conferencia?: string | null;
  inscricaoSiaa?: string | null;
  conferidoEm?: string | null;
}

/** GET orq/relatorio/inscricoes?... */
export interface RelatorioResposta {
  ok?: boolean;
  sessaoSiaa?: SessaoSiaa;
  totais?: { conferencia?: Record<string, number>; status?: Record<string, number> };
  linhas?: LinhaRelatorio[];
}

export interface UltimaConferencia {
  ok?: boolean;
  em?: string;
  por?: string;
  motivo?: string;
  jobs?: number;
  contagem?: Record<string, number>;
}

/** GET orq/conferencia/siaa */
export interface ConferenciaResposta {
  ok?: boolean;
  emAndamento?: boolean;
  desde?: string | null;
  ultima?: UltimaConferencia | null;
}
