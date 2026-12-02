/** Regras da tela Inteligência copiadas da antiga (static/js/intelligence.js). Funções puras. */

export const TIPOS = ["matriculados", "inadimplentes", "concluintes", "acesso_ava", "sem_rematricula"] as const;
export type Tipo = (typeof TIPOS)[number];

export const ROTULO_TIPO: Record<Tipo, string> = {
  matriculados: "Matriculados",
  inadimplentes: "Inadimplentes",
  concluintes: "Concluintes",
  acesso_ava: "Acesso AVA",
  sem_rematricula: "Sem Rematrícula",
};

/** Cor de cada base (variáveis do tema, claro e escuro). */
export const COR_TIPO: Record<Tipo, string> = {
  matriculados: "var(--positivo)",
  inadimplentes: "var(--grafico-4)",
  concluintes: "var(--grafico-6)",
  acesso_ava: "var(--grafico-9)",
  sem_rematricula: "var(--grafico-1)",
};

export const NIVEL_GRAD = "Graduação";
export const NIVEL_POS = "Pós-Graduação";

/** Cruzamentos dos cartões, na ordem da tela. */
export const CRUZAMENTOS: { b: Tipo; rotulo: string }[] = [
  { b: "inadimplentes", rotulo: "Matriculados com dívida" },
  { b: "acesso_ava", rotulo: "Matriculados no AVA" },
  { b: "sem_rematricula", rotulo: "Matr. sem rematrícula" },
  { b: "concluintes", rotulo: "Matr. concluintes" },
];

export const urlCross = (b: string, nivel = "") => `/api/snapshots/crossref?tipo_a=matriculados&tipo_b=${b}${nivel ? `&nivel=${encodeURIComponent(nivel)}` : ""}`;
export const urlCompare = (tipo: string, periodo: string) => `/api/snapshots/compare?tipo=${tipo}&periodo=${periodo}`;
export const urlScores = (nivel: string) => `/api/engagement/scores?per_page=1${nivel ? `&nivel=${encodeURIComponent(nivel)}` : ""}`;
export const urlLog = (canal: string) => `/api/comm/log?limit=30&channel=${encodeURIComponent(canal)}`;
export const URL_FILA = "/api/comm/queue?limit=100";
export const urlExportCross = (params: string) => `/api/snapshots/crossref/export?${params}`;
export const urlExportSemAva = (nivel: string) => `/api/engagement/export-sem-ava${nivel ? `?nivel=${encodeURIComponent(nivel)}` : ""}`;

export const n = (v: unknown) => Number(v || 0).toLocaleString("pt-BR");
/** Percentual com ponto decimal, como a tela antiga (toFixed). */
export const pct = (parte: number, total: number) => (total > 0 ? ((parte / total) * 100).toFixed(1) : "0");

export interface Cruzamento {
  total_a?: number;
  total_b?: number;
  em_ambos?: number;
  apenas_a?: number;
  apenas_b?: number;
}

export type Nivel = "high" | "medium" | "low";
export interface Alerta {
  nivel: Nivel;
  titulo: string;
  desc: string;
  exportar?: string;
}

const gravidade = (p: string, alto: number, medio: number): Nivel => (Number(p) > alto ? "high" : Number(p) > medio ? "medium" : "low");

/** Alertas a partir dos cruzamentos. `undefined` = a consulta falhou (a antiga tratava como objeto vazio). */
export function montarAlertas(c: {
  inad?: Cruzamento;
  grad?: Cruzamento;
  pos?: Cruzamento;
  ava?: Cruzamento;
  sem?: Cruzamento;
}): Alerta[] {
  const inad = c.inad ?? {};
  const grad = c.grad ?? {};
  const pos = c.pos ?? {};
  const ava = c.ava ?? {};
  const sem = c.sem ?? {};
  const alertas: Alerta[] = [];
  if ((grad.em_ambos ?? 0) > 0) {
    const p = pct(grad.em_ambos!, Math.max(grad.total_a ?? 0, 1));
    alertas.push({
      nivel: gravidade(p, 20, 10),
      titulo: `Graduação: ${n(grad.em_ambos)} inadimplentes (${p}%)`,
      desc: `De ${n(grad.total_a)} matriculados de graduação, ${n(grad.em_ambos)} possuem títulos em aberto.`,
      exportar: "tipo_a=matriculados&tipo_b=inadimplentes&subset=em_ambos&nivel=Gradua%C3%A7%C3%A3o",
    });
  }
  if ((pos.em_ambos ?? 0) > 0) {
    const p = pct(pos.em_ambos!, Math.max(pos.total_a ?? 0, 1));
    alertas.push({
      nivel: gravidade(p, 20, 10),
      titulo: `Pós-Graduação: ${n(pos.em_ambos)} inadimplentes (${p}%)`,
      desc: `De ${n(pos.total_a)} matriculados de pós, ${n(pos.em_ambos)} possuem títulos em aberto.`,
      exportar: "tipo_a=matriculados&tipo_b=inadimplentes&subset=em_ambos&nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o",
    });
  } else if ((inad.em_ambos ?? 0) > 0 && !grad.em_ambos) {
    const p = pct(inad.em_ambos!, Math.max(inad.total_a ?? 0, 1));
    alertas.push({
      nivel: gravidade(p, 20, 10),
      titulo: `${n(inad.em_ambos)} alunos inadimplentes (${p}%)`,
      desc: `De ${n(inad.total_a)} matriculados, ${n(inad.em_ambos)} possuem títulos em aberto.`,
      exportar: "tipo_a=matriculados&tipo_b=inadimplentes&subset=em_ambos",
    });
  }
  if ((inad.apenas_b ?? 0) > 0) {
    alertas.push({
      nivel: "medium",
      titulo: `${n(inad.apenas_b)} inadimplentes não encontrados como matriculados`,
      desc: "Alunos na base de inadimplentes que não constam na base de matriculados ativos.",
      exportar: "tipo_a=matriculados&tipo_b=inadimplentes&subset=apenas_b",
    });
  }
  if ((ava.total_a ?? 0) > 0 && (ava.apenas_a ?? 0) > 0) {
    const p = pct(ava.apenas_a!, Math.max(ava.total_a!, 1));
    alertas.push({
      nivel: gravidade(p, 30, 15),
      titulo: `${n(ava.apenas_a)} matriculados sem registro no AVA (${p}%)`,
      desc: "Esses alunos não possuem dados de acesso ao ambiente virtual de aprendizagem.",
      exportar: "tipo_a=matriculados&tipo_b=acesso_ava&subset=apenas_a",
    });
  }
  if ((sem.em_ambos ?? 0) > 0) {
    alertas.push({
      nivel: "high",
      titulo: `${n(sem.em_ambos)} alunos matriculados constam como sem rematrícula`,
      desc: "Inconsistência: presentes na base de matriculados e também na base de sem rematrícula.",
      exportar: "tipo_a=matriculados&tipo_b=sem_rematricula&subset=em_ambos",
    });
  }
  if (!alertas.length) alertas.push({ nivel: "low", titulo: "Nenhum alerta no momento", desc: "Faça upload dos snapshots para gerar alertas automáticos." });
  return alertas;
}

export const ROTULO_RISCO = { engajado: "Engajado", atencao: "Atenção", em_risco: "Em Risco", critico: "Crítico" } as const;
export const COR_RISCO = { engajado: "--positivo", atencao: "--grafico-4", em_risco: "--grafico-10", critico: "--negativo" } as const;
