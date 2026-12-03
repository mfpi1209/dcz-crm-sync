/**
 * Match & Merge (Upload Comercial): endereços, tipos e contas puras. Tudo aqui repete a tela antiga
 * (static/js/match_merge.js); nada fala com o servidor. O destino é sempre o Bwipo.
 */

export const INTERVALO_PROCESSAMENTO_MS = 1500; // logs + status do pipeline (antiga: setInterval 1500)
export const INTERVALO_EXECUCAO_MS = 1000; // exec-status (antiga: setInterval 1000)
export const TEMPO_BARRA_UPLOAD_MS = 3000; // a barra de envio some 3 s depois da resposta

export const CONFIRMA_LIMPAR = "Limpar todos os uploads e resultados?";

export type Tipo = "candidatos" | "matriculados";
export type Nivel = "grad" | "pos";

export interface Arquivo {
  name: string;
  size: number;
  nivel: string;
}
export type InfoArquivos = Partial<Record<Tipo, Arquivo[]>>;

export interface DataCorte {
  ok?: boolean;
  hoje?: string;
  dia_semana?: string;
  data_corte?: string;
  regra?: string;
  override_ativo?: boolean;
}

export interface Status {
  running?: boolean;
  has_result?: boolean;
}
export interface Logs {
  lines?: string[];
  total?: number;
}
export interface ResultadoExec {
  ok?: number;
  erro?: number;
  skip?: number;
  error?: string;
}
export interface StatusExec extends Logs {
  running?: boolean;
  result?: ResultadoExec | null;
}

export interface Acao {
  acao?: string;
  nome?: string;
  cpf?: string;
  curso_siaa?: string;
  polo?: string;
  situacao_siaa?: string;
  situacao_bwipo?: string;
  data_inscr?: string;
  lead_fase?: string;
  match_tipo?: string;
  lead_id?: string | number | null;
  dup_lead_ids?: (string | number)[] | null;
}
export interface Previa {
  error?: string;
  running?: boolean;
  stats?: { inscritos?: number; matriculados?: number; match?: { com_match?: number; lead_fechado?: number; sem_match?: number } };
  acoes_total?: number;
  acoes_por_tipo?: Record<string, number>;
  acoes?: Acao[];
  page?: number;
  pages?: number;
}

export const FILTROS_ACAO: { valor: string; rotulo: string }[] = [
  { valor: "NOVO", rotulo: "Novos (criar)" },
  { valor: "ATUALIZAR", rotulo: "Atualizar" },
  { valor: "MATRICULADO", rotulo: "Matriculados" },
  { valor: "MOVER_PERDIDO", rotulo: "Mover perdido" },
  { valor: "RESTAURAR", rotulo: "Restaurar" },
];

/** Cor de cada ação (variável do tema); ação desconhecida fica cinza, como na antiga. */
export const COR_ACAO: Record<string, string> = {
  NOVO: "var(--positivo)",
  ATUALIZAR: "var(--aviso)",
  MATRICULADO: "var(--grafico-novos)",
  MOVER_PERDIDO: "var(--negativo)",
  RESTAURAR: "var(--grafico-regresso)",
  UNIFICAR: "var(--destaque)",
};

/** `2026-12-02` vira `02/12/2026`; qualquer outra coisa volta como veio (igual à `br` da antiga). */
export function dataBr(s: string | undefined): string | undefined {
  if (!s || s.length !== 10) return s;
  const [y, m, d] = s.split("-");
  return `${d}/${m}/${y}`;
}

export function textoCorte(d: DataCorte): string {
  return `Hoje: ${dataBr(d.hoje)} (${d.dia_semana}) · Corte: ${dataBr(d.data_corte)} — ${d.regra}`;
}

/** Endereço do negócio no Bwipo (comercialcruzeiro). */
export function enderecoLead(id: string | number): string {
  return `https://comercialcruzeiro.bwipo.com/pipeline?deal=${encodeURIComponent(String(id))}`;
}

export const ERRO_LIMITE = "Limite precisa ser maior que zero";

/** Limite da execução: vazio é "sem limite"; 0, negativo ou texto sem número é erro (o servidor também recusa). */
export function lerLimite(valor: string): { limite: number | null; erro: string | null } {
  if (!valor.trim()) return { limite: null, erro: null };
  const n = parseInt(valor);
  if (!(n > 0)) return { limite: null, erro: ERRO_LIMITE };
  return { limite: n, erro: null };
}

export function textoConfirmaExecucao(filtro: string, limite: number | null): string {
  return `Executar atualizações no Bwipo${filtro ? " (" + filtro + ")" : ""}${limite ? " — limite " + limite : ""}?`;
}

/** Tira a hora do começo da linha do log (a antiga: `^\d{2}:\d{2}:\d{2}\s*`). */
export const semHora = (linha: string) => linha.replace(/^\d{2}:\d{2}:\d{2}\s*/, "");

export const numero = (n: number | undefined) => (n || 0).toLocaleString("pt-BR");
