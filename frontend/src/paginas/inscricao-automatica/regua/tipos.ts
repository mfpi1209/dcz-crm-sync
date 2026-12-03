/** Formato de `GET orq/regua` (notas geradas pelo código real do serviço). */
export type EstadoMensagem = "ligada" | "desligada" | "falta" | "sem leitura" | "informativo";

export interface FaseRef {
  id: string;
  nome?: string;
}

export interface ServicoCard {
  fase?: FaseRef | null;
  tags?: string[];
  situacao?: string;
  nota?: string;
}

export interface MensagemRegua {
  chave: string;
  estado: EstadoMensagem;
  modelo?: string;
  previa?: string;
  cabecalho?: string;
  botaoTexto?: string;
  botao?: string;
  atrasoMin?: number;
  tag?: string;
  motivo?: string;
  automacao?: { id?: string; nome?: string; ultimoEnvio?: { executedAt?: string } | null } | null;
}

/** A régua inteira como UMA automação no CRM Bwipo, com uma rota por tag. */
/** Rota (caminho por tag) da automação única, como o serviço devolve. */
export interface RotaUnica {
  chave: string;
  tagName: string;
  ligada: boolean;
  templateName?: string | null;
  languageCode?: string | null;
  ultimoEnvio?: { executedAt: string; dealId?: string | null; dealNumber?: number | null } | null;
}

export interface AutomacaoUnica {
  automacaoId: string;
  /** null quando o serviço não conseguiu ler o CRM Bwipo agora. */
  nome: string | null;
  ativa: boolean | null;
  rotas: RotaUnica[];
  ligadas: number;
  /** "condicao" = gatilho por uma tag + nó Condição; "tagRoutes" = formato antigo (um caminho por tag). */
  formato?: "condicao" | "tagRoutes" | null;
  gatilho?: { tagName: string } | null;
}

export interface EventoRegua {
  id: string;
  titulo: string;
  quando: string;
  gatilho: string;
  servico?: ServicoCard | null;
  porForma?: Record<string, ServicoCard>;
  mensagem?: MensagemRegua | null;
}

export interface FormaRegua {
  chave: string;
  nome: string;
  linkTipo?: string;
  mensagem?: string;
}

export interface FaseCrm {
  id: string;
  nome: string;
  funil?: string;
}

export interface AutomacaoCrm {
  id: string;
  nome: string;
  ativa: boolean;
}

export type Editavel = Record<string, unknown>;

/** Um passo de follow-up: aviso ao atendente ou mensagem ao aluno, `horas` depois de entrar na situação. */
export interface PassoFollowup {
  id: string;
  quem: "aluno" | "atendente";
  horas: number;
  /** "HH:MM" = espera esse horário do dia; vazio = assim que vencer. */
  hora: string;
  ligado: boolean;
  modelo: string;
  /** Mensagem pronta do CRM de onde o texto (`previa`) foi copiado: "interno:<id>" ou "rapida:<id>". */
  pronta?: string;
  previa: string;
  botaoProva: boolean;
  texto: string;
}

/** Config `followups` do serviço (em `editavel.followups`). */
export interface ConfigFollowups {
  ativo: boolean;
  horario?: { inicio: string; fim: string; dias: number[] };
  tagAtendente?: string;
  limiteAlunoDia?: number;
  situacoes?: Record<string, { passos?: PassoFollowup[]; atendente?: number[]; tag?: string }>;
}

export interface MensagemEnvio {
  ativa?: boolean;
  modelo?: string;
  previa?: string;
  botao?: string;
  /** Mensagem pronta do CRM usada no envio direto ("interno:<id>" ou "rapida:<id>") e a cópia do texto. */
  pronta?: string;
  prontaTexto?: string;
}

/** Config `regua` do serviço no que toca ao envio direto (em `editavel.regua`). */
export interface ConfigEnvio {
  envio?: "crm" | "sombra" | "direto";
  canalId?: string;
  /** Ativo: envio direto e follow-ups só neste negócio. Ativo sem número: ninguém. */
  bloqueio?: { ativo: boolean; numero: string; finalTelefone: string };
  mensagens?: Record<string, MensagemEnvio>;
}

export interface ItemEnvio {
  chave: string;
  jobId: string;
  mensagem: string;
  /** Follow-up: a situação ("ENEM · Aguardando nota"). */
  rotulo?: string;
  estado: string;
  motivo?: string | null;
  tentadoEm?: string;
  criadoEm: string;
  reenviadaComo?: string;
}

export interface PreviaTeste {
  modelo: string;
  texto?: string | null;
  canal: string;
  contato?: { nome?: string | null; finalTelefone?: string | null };
}

/** Situações de uma forma, com a tag e a cadência padrão (dias) do aviso ao atendente. */
export interface SituacoesDaForma {
  forma: string;
  grupo: string;
  situacoes: { id: string; rotulo: string; tag: string; acao: string; cadenciaPadrao: number[]; passosPadrao?: PassoFollowup[] }[];
}

export interface Regua {
  geradoEm?: string;
  crm1?: { ok: boolean; motivo?: string };
  fases: { id?: string; nome?: string; eventos: EventoRegua[] }[];
  formas: FormaRegua[];
  cenarios?: unknown;
  editavel: Editavel;
  resumo?: Partial<Record<EstadoMensagem, number>>;
  fasesCrm1?: FaseCrm[];
  automacoesCrm1?: AutomacaoCrm[];
  /** `null`: ainda não foi juntada (cada mensagem é uma automação). Ausente: serviço antigo. */
  unica?: AutomacaoUnica | null;
  podeUnificar?: boolean;
  /** Ordem das condições no CRM (estágio mais adiantado primeiro). */
  ordemMensagens?: string[];
  /** Ausente: serviço sem follow-ups. */
  situacoesFollowup?: SituacoesDaForma[];
}

export interface RespostaRegua {
  ok: boolean;
  regua: Regua;
}

/** Mensagem pronta do CRM (modelo interno ou resposta rápida): texto livre, vale até 24 h da última mensagem do aluno. */
export interface MensagemPronta {
  id: string;
  tipo: "interno" | "rapida";
  nome: string;
  categoria: string;
  corpo: string;
  temArquivo: boolean;
}

export interface ModeloMeta {
  nome: string;
  idioma?: string;
  status?: string;
  categoria?: string;
  cabecalho?: string;
  corpo?: string;
  botaoTexto?: string;
  motivoRecusa?: string;
}

export interface Op {
  forma: string;
  inscricao: string;
  abre: string;
  resultado: string;
}
