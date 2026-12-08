/** Respostas de routes/bwipo_precos.py e routes/atualizar_preco_app.py (só leitura dos formatos). */

export interface CanalPlanilha {
  canal: string;
  label: string;
  base?: boolean;
  cursos?: number;
}

export interface CotaCurso {
  canal: string;
  label: string;
  desconto: number;
  final: number;
}

export type AcaoGrad = "atualizar" | "criar" | "pular";

export interface LinhaPreview {
  chave: string;
  curso: string;
  grau: string;
  sub: string;
  duracao?: string | number | null;
  base: number;
  desconto: number;
  final: number;
  acao: AcaoGrad;
  aviso: string | null;
  nome_planilha: string;
  produto: string | null;
  cotas: CotaCurso[];
}

/** POST /api/bwipo-precos/preview */
export interface PreviewGrad {
  ok: boolean;
  error?: string;
  cursos: number;
  atualizar: number;
  criar: number;
  pular: number;
  canais: CanalPlanilha[];
  conflitos: string[];
  ignorados: { curso: string; grau?: string }[];
  linhas: LinhaPreview[];
}

/** POST /api/bwipo-precos/aplicar */
export interface RespostaAplicar {
  ok: boolean;
  error?: string;
  snapshot_id: number;
  resumo: { cursos?: number; ok?: number; erro?: number; pulado?: number; ignorados?: number; somente_historico?: boolean; sem_cota?: boolean };
  resultados: { curso?: string; grau?: string; ok: boolean; acao?: string; erro?: string }[];
}

export interface LinhaPainel {
  curso: string;
  grau: string;
  label: string;
  base: number;
  desconto: number;
  final: number | null;
  anterior: number | null;
  delta: number | null;
  menor_6m: number | null;
  quando: string | null;
}

/** GET /api/bwipo-precos/painel */
export interface Painel {
  ok: boolean;
  error?: string;
  canal: string;
  subiu: number;
  caiu: number;
  igual: number;
  linhas: LinhaPainel[];
  canais: { canal: string; label: string }[];
  snapshots: unknown[];
}

/** Respostas das rotas de site e da IA (Graduação e Pós). */
export interface LinhaSite {
  chave: string;
  de: string | number | null;
  para: string | number;
  ok: boolean;
  erro?: string;
  dur_de?: string | number | null;
  dur_para?: string | number | null;
}

export interface RespostaSite {
  error?: string;
  atualizados?: number;
  iguais?: number;
  erros?: number;
  ultimo_erro?: string;
  linhas?: LinhaSite[];
  duracao_ambigua?: string[];
  sem_chave?: string[];
  sem_preco?: string[];
  sem_duracao?: string[];
  nao_encontrados?: string[];
  /** eduit.com.br Pós (08/12): ofertas que mudaram de duração, foram criadas ou mudaram a duração exibida. */
  ajustes?: string[];
}

export interface LinhaPos {
  sku: string;
  curso: string;
  duracao: string;
  parcelas?: number | null;
  base: number;
  desconto: number;
  final: number;
  acao: "atualizar" | "sem_produto";
  produto: string | null;
}

/** POST /api/bwipo-precos/pos/preview */
export interface PreviewPos {
  ok: boolean;
  error?: string;
  cursos: number;
  atualizar: number;
  sem_produto: number;
  /** Produtos que vão ter o nome corrigido pela coluna CURSOS (acento e maiúsculas). */
  renomear?: number;
  renomear_exemplos?: { de: string; para: string }[];
  inativos: number;
  sem_sku: string[];
  conflitos: string[];
  canais: CanalPlanilha[];
  amostra: { produto: string; sku?: string; level?: string | null; campos?: string[]; cotas?: string[] } | null;
  linhas: LinhaPos[];
}

export interface CampoSite {
  key: string;
  label: string;
}

/** POST /api/bwipo-precos/pos/aplicar */
export interface RespostaPosAplicar {
  ok: boolean;
  error?: string;
  job_id: string;
  total: number;
}

/** GET /api/bwipo-precos/pos/aplicar/<job_id>?desde=N */
export interface JobPos {
  ok: boolean;
  error?: string;
  status: "rodando" | "fim" | "erro";
  total: number;
  feitos: number;
  resultados: { sku?: string; curso?: string; duracao?: string; ok: boolean; acao?: string; erro?: string; nome?: string; nome_antes?: string }[];
  resumo: { ok?: number; erro?: number; sem_produto?: number } | null;
  erro: string | null;
}

export interface Duplicata {
  id: string | number;
  nome: string;
  sku: string;
  preco: number | null;
  grau: string;
  mantem_id: string | number | null;
  mantem_nome: string | null;
}

/** GET /api/bwipo-precos/duplicatas */
export interface Duplicatas {
  ok: boolean;
  error?: string;
  apagar: Duplicata[];
  outros?: Duplicata[];
  sem_base: Duplicata[];
}

/** POST /api/bwipo-precos/duplicatas/apagar */
export interface RespostaApagar {
  ok: boolean;
  error?: string;
  apagados: number;
  erros: number;
  resultados: { id: string; nome?: string; mantem_nome?: string; ok: boolean; erro?: string }[];
}

export type TipoLog = "ok" | "erro" | "info";

export interface LinhaLog {
  id: number;
  hora: string;
  alvo: string;
  texto: string;
  tipo: TipoLog;
}
