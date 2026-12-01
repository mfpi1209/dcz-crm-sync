/**
 * Regras de Meus Atendimentos (static/js/meus_atendimentos.js): formato da resposta do n8n,
 * nome do consultor, nota de produtividade e série diária.
 */

export interface PontoSerie {
  data?: string;
  dia?: string;
  date?: string;
  atendimentos?: number | null;
  total?: number | null;
  qtd?: number | null;
  nota_media?: number | null;
  notas_informadas?: number;
}

export interface Metricas {
  total_atendimentos?: number | null;
  notas_informadas?: number | null;
  nota_media?: number | null;
  tempo_medio_resposta_min?: number | null;
  tempo_medio_atendimento_min?: number | null;
  feedback_geral?: string | null;
  feedback_positivo?: string | null;
  feedback_negativo?: string | null;
  serie_dia?: PontoSerie[];
}

export interface Detalhe extends Metricas {
  consultor?: string;
  metricas?: Metricas;
}

/** Resposta de GET /api/meus-atendimentos (o servidor repassa o JSON do n8n). */
export interface Payload {
  ok?: boolean;
  consultor_detalhe?: Detalhe | null;
  detalhe?: Detalhe | null;
  consultores?: Detalhe[];
  global?: (Metricas & { serie_dia_global?: PontoSerie[] }) | null;
  serie_dia?: PontoSerie[];
  serie_dia_global?: PontoSerie[];
}

// Metas absolutas da Nota de Produtividade (as mesmas constantes da tela antiga).
export const META_ATENDIMENTOS_DIA = 15;
export const META_TEMPO_RESPOSTA_MIN = 5;
export const TEMPO_RESPOSTA_LIMITE_MIN = 30;
const PESO_VOLUME = 0.4;
const PESO_TEMPO = 0.3;
const PESO_NOTA = 0.3;

const FB_CANON: Record<string, string> = {
  danubia: "Danubia",
  "danúbia": "Danubia",
  "debora mani moreira": "Débora Mani Moreira",
  "débora mani moreira": "Débora Mani Moreira",
  "emanuel felipe": "Emanuel Felipe",
  "emnauel felipe": "Emanuel Felipe",
  "maitê carine da silva": "Maitê Carine da Silva",
  "maite carine da silva": "Maitê Carine da Silva",
  felipe: "Felipe Guimarães",
  "felipe guimaraes": "Felipe Guimarães",
  "felipe guimarães": "Felipe Guimarães",
  marilia: "Marilia Souza",
  "marilia souza": "Marilia Souza",
};

export function norm(s: string | null | undefined): string {
  return (s || "").normalize("NFD").replace(/[̀-ͯ]/g, "").trim().toLowerCase();
}
export function canon<T extends string | null | undefined>(n: T): T | string {
  if (!n) return n;
  return FB_CANON[norm(n)] || n;
}
export function mesmoNome(a: string | null | undefined, b: string | null | undefined): boolean {
  return norm(canon(a)) === norm(canon(b));
}

export const fmtNum = (v: unknown): string => (v == null || Number.isNaN(Number(v)) ? "—" : new Intl.NumberFormat("pt-BR").format(Number(v)));
/** Casas decimais com ponto (toFixed), como a antiga. */
export const fmtDec = (v: unknown, d = 1): string => (v == null || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d));
export function fmtMin(v: number | null | undefined): string {
  if (v == null || Number.isNaN(v) || v < 0) return "—";
  const m = Math.floor(v);
  const s = Math.round((v - m) * 60);
  return m + "m" + (s ? " " + s + "s" : "");
}

export function isoLocal(d: Date): string {
  return d.getFullYear() + "-" + String(d.getMonth() + 1).padStart(2, "0") + "-" + String(d.getDate()).padStart(2, "0");
}

/** "YYYY-MM-DD" como data LOCAL (evita recuar um dia em BRT). */
export function dataLocal(raw: string | null | undefined): Date | null {
  if (!raw) return null;
  const s = String(raw);
  const m = s.match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (m) return new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  const d = new Date(s);
  return Number.isNaN(d.getTime()) ? null : d;
}

export function diaMes(raw: string | null | undefined): string {
  const d = dataLocal(raw);
  return d ? d.toLocaleDateString("pt-BR", { day: "2-digit", month: "short" }) : String(raw ?? "");
}

export function rotuloPonto(p: PontoSerie): string {
  return p.data || p.dia || p.date || "";
}
export function valorPonto(p: PontoSerie): number {
  return Number(p.atendimentos ?? p.total ?? p.qtd ?? 0) || 0;
}

export function pickDetalhe(data: Payload | null | undefined, alvo: string | null | undefined): Detalhe | null {
  if (!data) return null;
  if (data.consultor_detalhe) return data.consultor_detalhe;
  if (data.detalhe) return data.detalhe;
  if (Array.isArray(data.consultores) && data.consultores.length) {
    if (alvo) {
      const c = data.consultores.find((x) => mesmoNome(x.consultor, alvo));
      if (c) return c;
    }
    if (data.consultores.length === 1) return data.consultores[0];
  }
  return null;
}

export function serieDia(payload: Payload | null | undefined, det: Detalhe | null): PontoSerie[] {
  if (!payload && !det) return [];
  if (det?.serie_dia) return det.serie_dia;
  if (det?.metricas?.serie_dia) return det.metricas.serie_dia;
  if (payload?.serie_dia) return payload.serie_dia;
  if (payload?.serie_dia_global) return payload.serie_dia_global;
  if (payload?.global?.serie_dia_global) return payload.global.serie_dia_global;
  return [];
}

export function metricas(payload: Payload | null | undefined, det: Detalhe | null) {
  const m: Metricas = det?.metricas || det || {};
  const g: Metricas = payload?.global || {};
  return {
    total_atendimentos: m.total_atendimentos ?? g.total_atendimentos ?? 0,
    notas_informadas: m.notas_informadas ?? g.notas_informadas ?? 0,
    nota_media: m.nota_media ?? g.nota_media ?? null,
    tempo_medio_resposta_min: m.tempo_medio_resposta_min ?? g.tempo_medio_resposta_min ?? null,
    feedback_geral: m.feedback_geral || det?.feedback_geral || null,
    feedback_positivo: m.feedback_positivo || det?.feedback_positivo || null,
    feedback_negativo: m.feedback_negativo || det?.feedback_negativo || null,
  };
}
export type MetricasLidas = ReturnType<typeof metricas>;

/**
 * Nota de Produtividade (0 a 10): volume por dia contra a meta (peso 0,4), tempo de resposta
 * (10 até 5 min, cai linearmente até 0 em 30 min; peso 0,3) e nota média (peso 0,3). Os pesos
 * são renormalizados quando um componente não existe.
 */
export function produtividade(met: MetricasLidas, serie: PontoSerie[]): number | null {
  const dias = Array.isArray(serie) && serie.length ? serie.length : 1;
  const atendDia = (met.total_atendimentos || 0) / dias;
  const sv = Math.min(10, Math.max(0, (atendDia / META_ATENDIMENTOS_DIA) * 10));
  const t = met.tempo_medio_resposta_min;
  let st: number | null = null;
  if (t != null) {
    if (t <= META_TEMPO_RESPOSTA_MIN) st = 10;
    else if (t >= TEMPO_RESPOSTA_LIMITE_MIN) st = 0;
    else st = Math.max(0, 10 - ((t - META_TEMPO_RESPOSTA_MIN) / (TEMPO_RESPOSTA_LIMITE_MIN - META_TEMPO_RESPOSTA_MIN)) * 10);
  }
  const sn = met.nota_media != null ? Math.min(10, Math.max(0, Number(met.nota_media))) : null;
  const comps = [
    { v: sv as number | null, w: PESO_VOLUME },
    { v: st, w: PESO_TEMPO },
    { v: sn, w: PESO_NOTA },
  ].filter((c): c is { v: number; w: number } => c.v != null && !Number.isNaN(c.v));
  if (!comps.length) return null;
  const wSum = comps.reduce((a, c) => a + c.w, 0);
  const score = comps.reduce((a, c) => a + c.v * c.w, 0) / wSum;
  return Math.min(10, Math.max(0, score));
}

/** Preenche com zero os dias do período que o n8n não devolveu (o eixo X segue o filtro). */
export function expandirSerie(serie: PontoSerie[], iniIso: string, fimIso: string): PontoSerie[] {
  const idx = new Map<string, PontoSerie>();
  (serie || []).forEach((p) => {
    const raw = rotuloPonto(p);
    if (raw) idx.set(String(raw).slice(0, 10), p);
  });
  const s = dataLocal(iniIso);
  const e = dataLocal(fimIso);
  if (!s || !e || e < s) return serie || [];
  const out: PontoSerie[] = [];
  const cur = new Date(s.getTime());
  while (cur <= e) {
    const iso = isoLocal(cur);
    out.push(idx.get(iso) ?? { date: iso, atendimentos: 0, notas_informadas: 0, nota_media: null });
    cur.setDate(cur.getDate() + 1);
  }
  return out;
}

/** Período anterior de mesmo tamanho, terminando na véspera do início. */
export function periodoAnterior(iniIso: string, fimIso: string): { ini: string; fim: string } {
  const s = dataLocal(iniIso) as Date;
  const e = dataLocal(fimIso) as Date;
  const dias = Math.round((e.getTime() - s.getTime()) / 86400000);
  const fim = new Date(s.getFullYear(), s.getMonth(), s.getDate() - 1);
  const ini = new Date(fim.getFullYear(), fim.getMonth(), fim.getDate() - dias);
  return { ini: isoLocal(ini), fim: isoLocal(fim) };
}
