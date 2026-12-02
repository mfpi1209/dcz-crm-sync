import { ErroApi } from "../../api";
import type { CanalPlanilha, LinhaPainel, LinhaPreview, PreviewGrad } from "./tipos";

/** Regras puras da tela antiga (static/js/precos_bwipo.js), com os mesmos nomes de conta. */

export const SIAA = "__SIAA__";
export const SIAA_ROTULO = "Preço SIAA (sem desconto)";

/** Sites da Graduação: [nome, rota] (_bpSites). */
export const SITES_GRAD = {
  wix: ["Site Cruzeiro", "/api/atualizar_wix_canal"],
  wix2: ["Eduit-ead", "/api/atualizar_wix2_canal"],
  wix3: ["Eduit New", "/api/atualizar_wix3_canal"],
  eduit: ["eduit.com.br", "/api/atualizar_site_eduit_canal"],
} as const;
export type SiteGrad = keyof typeof SITES_GRAD;

/** Sites da Pós: [nome, campos, rota] (_bpPosSites). */
export const SITES_POS = {
  wix: ["Site Cruzeiro", "/api/listar_campos_wix_pos", "/api/atualizar_wix_pos_canais"],
  wix2: ["Eduit-ead", "/api/listar_campos_wix2_pos", "/api/atualizar_wix2_pos_canais"],
  wix3: ["Eduit New", "/api/listar_campos_wix3_pos", "/api/atualizar_wix3_pos_canais"],
  eduit: ["eduit.com.br", "/api/listar_campos_site_eduit_pos", "/api/atualizar_site_eduit_pos_canais"],
} as const;
export type SitePos = keyof typeof SITES_POS;

export interface CanalAlvo {
  canal: string;
  label: string;
  siaa?: boolean;
}

export function fold(s: unknown): string {
  return String(s || "")
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "")
    .toLowerCase()
    .trim();
}

export const ehBase = (canal: string) => fold(canal).includes("estrateg");

export function ehAprovados(canal: string) {
  const f = fold(canal);
  return f === "aprovados" || f === "mar aberto";
}

const BRL = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });

export function dinheiro(n: number | string | null | undefined): string {
  if (n == null || n === "") return "—";
  return BRL.format(Number(n));
}

export const num = (n: number | string) => Number(n).toLocaleString("pt-BR");
export const pct1 = (n: number) => n.toLocaleString("pt-BR", { maximumFractionDigits: 1 });

/** Cotas que vêm marcadas (Estratégico e Mar Aberto). */
export function sugeridas(p: PreviewGrad | null): string[] {
  return (p?.canais ?? []).filter((c) => ehBase(c.canal) || ehAprovados(c.canal)).map((c) => c.canal);
}

export function canalMarAberto(canais: CanalPlanilha[]): CanalPlanilha | undefined {
  return canais.find((c) => ehAprovados(c.canal));
}

/** A cota "Valor SIAA" do CRM (02/12) usa o mesmo id SIAA; nos seletores de site e IA
 * ela já aparece como a opção "Preço SIAA", então sai da lista de canais da planilha. */
export function semValorSiaa<T extends { canal: string }>(canais: T[]): T[] {
  return canais.filter((c) => c.canal !== SIAA);
}

export function canalAlvo(valor: string, canais: CanalPlanilha[]): CanalAlvo | null {
  if (!valor) return null;
  if (valor === SIAA) return { canal: SIAA, label: SIAA_ROTULO, siaa: true };
  return canais.find((c) => c.canal === valor) ?? null;
}

export function descreveValor(c: CanalAlvo): string {
  return c.siaa ? "o PREÇO SIAA, sem desconto e sem cota" : `o valor com desconto do canal ${c.label || c.canal}`;
}

export function rotuloCanal(canais: CanalPlanilha[], canal: string): string {
  return canais.find((c) => c.canal === canal)?.label || canal;
}

/** Cotas exibidas num curso: globais + só deste curso, sem repetir, Estratégico primeiro. */
export function cotasDoCurso(globais: string[], porCurso: string[] | undefined): string[] {
  return [...globais, ...(porCurso ?? [])]
    .filter((c, i, arr) => arr.indexOf(c) === i)
    .sort((a, b) => (ehBase(a) ? 0 : 1) - (ehBase(b) ? 0 : 1));
}

/** Opções do select de cota do histórico (bpPainel). */
export function opcoesHistorico(canais: { canal: string; label: string }[]) {
  const ordem = (c: string) => (ehBase(c) ? 0 : ehAprovados(c) ? 1 : 2);
  return canais
    .slice()
    .sort((a, b) => ordem(a.canal) - ordem(b.canal) || a.label.localeCompare(b.label, "pt-BR"))
    .map((c) => ({
      canal: c.canal,
      nome: ehBase(c.canal) ? "Balcão Estratégico" : ehAprovados(c.canal) ? "Mar Aberto" : c.label,
    }));
}

// ── Histórico ───────────────────────────────────────────────────────────────

export type ColunaHist = "curso" | "grau" | "final" | "delta" | "menor";
export type FiltroHist = "" | "subiu" | "caiu" | "igual" | "acima";
export interface Ordem {
  col: ColunaHist;
  dir: "asc" | "desc";
}

export const acimaDoMenor = (l: LinhaPainel) => l.menor_6m != null && l.final != null && l.menor_6m < l.final - 0.009;

function campo(l: LinhaPainel, col: ColunaHist) {
  if (col === "curso") return l.curso || "";
  if (col === "grau") return l.grau || "";
  if (col === "final") return l.final;
  if (col === "delta") return l.delta;
  return l.menor_6m;
}

/** bpFiltrar: busca, filtro e ordenação (vazios sempre no fim). */
export function filtrarHistorico(linhas: LinhaPainel[], busca: string, filtro: FiltroHist, ordem: Ordem): LinhaPainel[] {
  const q = busca.toLocaleLowerCase("pt-BR");
  const rows = linhas.filter((l) => {
    if (q && !(l.curso + " " + l.grau).toLocaleLowerCase("pt-BR").includes(q)) return false;
    if (filtro === "subiu") return l.delta != null && l.delta > 0.05;
    if (filtro === "caiu") return l.delta != null && l.delta < -0.05;
    if (filtro === "igual") return l.delta != null && Math.abs(l.delta) <= 0.05;
    if (filtro === "acima") return acimaDoMenor(l);
    return true;
  });
  const desc = ordem.dir === "desc";
  return rows.sort((a, b) => {
    const va = campo(a, ordem.col);
    const vb = campo(b, ordem.col);
    const na = va == null || va === "";
    const nb = vb == null || vb === "";
    if (na || nb) return Number(na) - Number(nb);
    if (typeof va === "number" && typeof vb === "number") return desc ? vb - va : va - vb;
    return desc ? String(vb).localeCompare(String(va), "pt-BR") : String(va).localeCompare(String(vb), "pt-BR");
  });
}

// ── Resumo da planilha (bpInsights) ─────────────────────────────────────────

export interface CartaoResumo {
  titulo: string;
  valor: string;
  detalhe: string;
}

const media = (nums: number[]) => (nums.length ? nums.reduce((s, n) => s + n, 0) / nums.length : null);

export function resumoPlanilha(
  preview: PreviewGrad,
  canalHistorico: string,
  historico: LinhaPainel[],
): { cartoes: CartaoResumo[]; frases: string[] } | null {
  const linhas = preview.linhas || [];
  const comBase = linhas
    .map((l) => ({ l, c: (l.cotas || []).find((c) => ehBase(c.canal)) }))
    .filter((x): x is { l: LinhaPreview; c: NonNullable<typeof x.c> } => !!x.c && x.c.final != null);
  if (!comBase.length) return null;
  const menor = comBase.reduce((a, b) => (a.c.final < b.c.final ? a : b));
  const maior = comBase.reduce((a, b) => (a.c.final > b.c.final ? a : b));
  const med = media(comBase.map((x) => x.c.final));
  const pares = linhas
    .map((l) => {
      const b = (l.cotas || []).find((c) => ehBase(c.canal));
      const a = (l.cotas || []).find((c) => ehAprovados(c.canal));
      if (!b || !a || b.final == null || a.final == null || a.final === 0) return null;
      return { dif: a.final - b.final, pct: ((a.final - b.final) / a.final) * 100 };
    })
    .filter((p): p is { dif: number; pct: number } => !!p);
  const econ = media(pares.map((p) => p.dif));
  const econPct = media(pares.map((p) => p.pct));
  const criar = linhas.filter((l) => l.acao === "criar");
  const atualizar = linhas.filter((l) => l.acao === "atualizar").length;
  const pular = linhas.filter((l) => l.acao === "pular").length;
  const cartoes: CartaoResumo[] = [
    {
      titulo: "Cursos",
      valor: String(linhas.length),
      detalhe: `${atualizar} para atualizar · ${criar.length} para criar${pular ? ` · ${pular} pulados` : ""}`,
    },
    { titulo: "Mais barato", valor: dinheiro(menor.c.final), detalhe: `${menor.l.curso} · ${num(menor.c.desconto)}%` },
    { titulo: "Mais caro", valor: dinheiro(maior.c.final), detalhe: `${maior.l.curso} · ${num(maior.c.desconto)}%` },
    {
      titulo: "Estratégico vs Mar Aberto",
      valor: econ == null ? "—" : dinheiro(econ),
      detalhe: econPct == null ? "" : `em média ${pct1(econPct)}% abaixo · média ${dinheiro(med)}`,
    },
  ];

  const frases: string[] = [];
  const desc = new Map<number, number>();
  comBase.forEach((x) => {
    const k = Number(x.c.desconto);
    desc.set(k, (desc.get(k) || 0) + 1);
  });
  const moda = [...desc.entries()].sort((a, b) => b[1] - a[1])[0];
  if (moda && moda[1] < comBase.length) {
    const outros = comBase
      .filter((x) => Number(x.c.desconto) !== moda[0])
      .slice(0, 3)
      .map((x) => `${x.l.curso} (${num(x.c.desconto)}%)`);
    frases.push(
      `O desconto de ${moda[0].toLocaleString("pt-BR")}% cobre ${moda[1]} cursos. Fora dele: ${outros.join(", ")}${comBase.length - moda[1] > 3 ? "…" : ""}.`,
    );
  }
  const digital = comBase.filter((x) => fold(x.l.sub).includes("digital"));
  const semi = comBase.filter((x) => fold(x.l.sub).includes("semi"));
  if (digital.length >= 5 && semi.length >= 5) {
    const md = media(digital.map((x) => x.c.final))!;
    const ms = media(semi.map((x) => x.c.final))!;
    const diff = ms - md;
    frases.push(
      diff > 1
        ? `Semipresencial custa em média ${dinheiro(diff)} a mais que o Digital (${dinheiro(ms)} contra ${dinheiro(md)}).`
        : `Digital e Semipresencial ficam perto: ${dinheiro(md)} e ${dinheiro(ms)} em média.`,
    );
  }
  if (criar.length) {
    frases.push(
      `${criar.length === 1 ? "Ainda não existe no CRM" : "Ainda não existem no CRM"}: ${criar
        .slice(0, 4)
        .map((l) => l.curso)
        .join(", ")}.`,
    );
  }
  if (ehBase(canalHistorico) && historico.length && pares.length) {
    const mapa = new Map(historico.map((h) => [`${fold(h.curso)}|${fold(h.grau)}`, h]));
    let caiu = 0;
    let subiu = 0;
    let igual = 0;
    let queda: { nome: string; d: number; pct: number } | null = null;
    let alta: { nome: string; d: number; pct: number } | null = null;
    comBase.forEach((x) => {
      const h = mapa.get(x.l.chave);
      if (!h || h.final == null) return;
      const d = x.c.final - Number(h.final);
      const pct = Number(h.final) ? (d / Number(h.final)) * 100 : 0;
      if (d < -0.05) {
        caiu += 1;
        if (!queda || d < queda.d) queda = { nome: x.l.curso, d, pct };
      } else if (d > 0.05) {
        subiu += 1;
        if (!alta || d > alta.d) alta = { nome: x.l.curso, d, pct };
      } else igual += 1;
    });
    if (caiu + subiu + igual) {
      let t = `Contra o último preço gravado do Balcão Estratégico: ${caiu} ficam mais baratos, ${subiu} mais caros e ${igual} iguais.`;
      const q = queda as { nome: string; pct: number } | null;
      const a = alta as { nome: string; pct: number } | null;
      if (q) t += ` Maior queda: ${q.nome} (${pct1(q.pct)}%).`;
      if (a) t += ` Maior alta: ${a.nome} (${pct1(a.pct)}%).`;
      frases.push(t);
    }
  }
  return { cartoes, frases };
}

// ── Erros ───────────────────────────────────────────────────────────────────

/**
 * Mensagem do servidor (ou da rede) para o log. Quando o servidor não manda texto
 * (o api() devolve "Erro 500"), volta null e quem chama usa o texto padrão da antiga.
 */
export function mensagem(e: unknown): string | null {
  if (e instanceof ErroApi) return /^Erro \d+$/.test(e.message) ? null : e.message;
  return (e as Error)?.message || null;
}

export const statusDe = (e: unknown) => (e instanceof ErroApi ? e.status : 0);
