export type ModoInscricao = "validar" | "ensaio" | "real";
export type Motor = "http" | "auto" | "playwright";

export interface CampoExtra {
  key: string;
  label: string;
  tipo: string;
  obrigatorio?: boolean;
}

export interface Forma {
  id: string;
  label: string;
  formaIngresso?: string;
  departamento?: string;
  camposExtras?: CampoExtra[];
  cupom: boolean;
  ensaio?: { ok: boolean; em: string } | null;
}

/** Resposta de `status` (o que o servidor deixa fazer neste formulário). */
export interface StatusNova {
  ok: boolean;
  modos?: { real?: boolean; ensaio?: boolean };
  loja?: { producao: boolean; conta?: string };
  operador?: boolean;
  ocupado?: boolean;
  motores?: Partial<Record<Motor, boolean>>;
  formas?: Forma[];
}

export interface Curso {
  nome: string;
  skuId: string | number;
  nivel?: string;
  formas?: string[];
}
export interface Polo {
  id: string | number;
  nome: string;
  cidade?: string;
}
export interface Campanha {
  ok?: boolean;
  cupom?: string;
  obrigatorio?: boolean;
  descricao?: string;
}

export interface Verificacao {
  nome: string;
  ok: boolean;
  detalhe?: string;
}
export interface Etapa {
  nome: string;
  status?: number | null;
}
export interface EventoJob {
  em: string;
  texto: string;
}
export interface Resultado {
  ok?: boolean;
  status?: string;
  motor?: string;
  fallbackDe?: { status?: string };
  tentativas?: { motor: string; tipo: string; status: string }[];
  orderId?: string;
  numeroInscricao?: string;
  linkProva?: string;
  siaa?: string;
  polo_gravado?: string;
  cupom?: string;
  afiliado?: boolean;
  afiliadoErro?: string;
  item?: string;
  operador?: boolean;
  erro?: string;
  s?: number;
  linkAluno?: string;
  linkTipo?: string;
}
export interface Execucao {
  ok?: boolean;
  id: string;
  status: string;
  modo?: string;
  motor?: string;
  nome?: string;
  forma?: string;
  curso?: string;
  polo?: string;
  cupom?: string;
  criadoEm: string;
  etapas?: Etapa[];
  eventos?: EventoJob[];
  resultado?: Resultado;
}
