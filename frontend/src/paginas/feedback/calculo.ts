/** Cálculos do Feedback acadêmico (mesmas regras de static/js/feedback.js). */

export interface BrutoConsultor {
  consultor?: string;
  metricas?: Partial<Metricas>;
  [k: string]: unknown;
}
interface Metricas {
  total_atendimentos: number;
  notas_informadas: number;
  nota_media: number | null;
  tempo_medio_resposta_min: number | null;
  tempo_medio_atendimento_min: number | null;
}
export interface Consultor extends Metricas {
  consultor: string;
  nomes_originais: string[];
  nota_produtividade?: number;
  nota_geral?: number | null;
}

const semAcento = (s: string) => s.normalize("NFD").replace(/[̀-ͯ]/g, "");
const normNome = (n: string) => (n ? semAcento(n.trim().toLowerCase()) : "");
const titulo = (s: string) =>
  s ? s.trim().split(" ").map((w) => w.charAt(0).toUpperCase() + w.slice(1).toLowerCase()).join(" ") : "";
const CANON: Record<string, string> = {
  danubia: "Danubia",
  "danúbia": "Danubia",
  "debora mani moreira": "Débora Mani Moreira",
  "débora mani moreira": "Débora Mani Moreira",
  "emanuel felipe": "Emanuel Felipe",
  "emnauel felipe": "Emanuel Felipe",
  "maitê carine da silva": "Maitê Carine da Silva",
  "maite carine da silva": "Maitê Carine da Silva",
};
const canon = (n: string) => CANON[normNome(n)] || titulo(n);

const num = (v: unknown): number | null => (v == null ? null : Number(v));

function normalizar(c: BrutoConsultor): (Metricas & { consultor: string }) | null {
  if (!c) return null;
  const m = (c.metricas || {}) as Partial<Metricas>;
  const pick = (k: keyof Metricas) => num(m[k] ?? (c[k] as unknown));
  return {
    consultor: c.consultor as string,
    total_atendimentos: pick("total_atendimentos") ?? 0,
    notas_informadas: pick("notas_informadas") ?? 0,
    nota_media: pick("nota_media"),
    tempo_medio_resposta_min: pick("tempo_medio_resposta_min"),
    tempo_medio_atendimento_min: pick("tempo_medio_atendimento_min"),
  };
}

/** Junta nomes que são a mesma pessoa (acento, caixa, grafias conhecidas), com médias ponderadas. */
function unificar(arr: BrutoConsultor[] | undefined): Consultor[] {
  if (!arr || !Array.isArray(arr)) return [];
  const u: Record<string, { consultor: string; ta: number; ni: number; sn: number; str: number; atr: number; sta: number; ata: number; orig: string[] }> = {};
  for (const raw of arr) {
    const c = normalizar(raw);
    if (!c || !c.consultor) continue;
    const cn = canon(c.consultor);
    const k = normNome(cn);
    const ta = c.total_atendimentos || 0;
    const e = (u[k] ??= { consultor: cn, ta: 0, ni: 0, sn: 0, str: 0, atr: 0, sta: 0, ata: 0, orig: [] });
    e.ta += ta;
    e.ni += c.notas_informadas || 0;
    e.sn += (c.nota_media || 0) * (c.notas_informadas || 0);
    if (c.tempo_medio_resposta_min != null) {
      e.str += c.tempo_medio_resposta_min * ta;
      e.atr += ta;
    }
    if (c.tempo_medio_atendimento_min != null) {
      e.sta += c.tempo_medio_atendimento_min * ta;
      e.ata += ta;
    }
    if (!e.orig.includes(c.consultor)) e.orig.push(c.consultor);
  }
  return Object.values(u).map((e) => ({
    consultor: e.consultor,
    total_atendimentos: e.ta,
    notas_informadas: e.ni,
    nota_media: e.ni > 0 ? e.sn / e.ni : null,
    tempo_medio_resposta_min: e.atr > 0 ? e.str / e.atr : null,
    tempo_medio_atendimento_min: e.ata > 0 ? e.sta / e.ata : null,
    nomes_originais: e.orig,
  }));
}

/** Nota de produtividade (volume em raiz + tempo de resposta contra a mediana) e nota geral. */
function calcularProdutividade(arr: Consultor[]): Consultor[] {
  if (!arr.length) return arr;
  const maxTA = Math.max(...arr.map((c) => c.total_atendimentos || 0)) || 1;
  const tempos = arr.filter((c) => c.tempo_medio_resposta_min != null).map((c) => c.tempo_medio_resposta_min as number).sort((a, b) => a - b);
  const med = tempos.length ? tempos[Math.floor((tempos.length - 1) / 2)] : null;
  return arr.map((c) => {
    const sv = Math.sqrt((c.total_atendimentos || 0) / maxTA) * 10;
    let st: number | null = null;
    const t = c.tempo_medio_resposta_min;
    if (t != null && t > 0 && med) st = Math.min(10, (med / t) * 7);
    else if (t === 0) st = 10;
    const np = st != null ? sv * 0.6 + st * 0.4 : sv;
    const ng = c.nota_media != null ? (c.nota_media + np) / 2 : null;
    return { ...c, nota_produtividade: np, nota_geral: ng };
  });
}

/** Consultores de verdade (sem "Não informado", NaN, robôs), do que mais atendeu para o que menos. */
export function consultoresValidos(arr: BrutoConsultor[] | undefined): Consultor[] {
  const lista = unificar(arr)
    .filter((c) => {
      const n = c.consultor.toLowerCase();
      return c.consultor !== "NaN" && !["não informado", "nan"].includes(n) && !n.includes("consta apenas") && !n.includes("atendentes automáticos");
    })
    .sort((a, b) => b.total_atendimentos - a.total_atendimentos);
  return calcularProdutividade(lista);
}

export const fmtNum = (n: unknown) => (n == null ? "--" : new Intl.NumberFormat("pt-BR").format(Number(n)));
export const fmtDec = (n: unknown, d = 1) => (n == null ? "--" : Number(n).toFixed(d));
export function fmtTempo(m: unknown): string {
  if (m == null) return "--:--";
  const v = Number(m);
  const mins = Math.floor(v);
  return `${mins}:${String(Math.round((v - mins) * 60)).padStart(2, "0")}`;
}
export const classeNota = (n: number | null | undefined): "alta" | "media" | "baixa" => (n == null ? "media" : n >= 7 ? "alta" : n >= 5 ? "media" : "baixa");
export const iniciais = (nome: string) => (nome ? nome.split(" ").map((w) => w[0]).slice(0, 2).join("").toUpperCase() : "??");
