/**
 * Contas da Distribuição por Consultor (porta de static/js/dist_consultor.js). Só funções puras: leitura da resposta
 * do webhook do n8n, filtros, somas e as tabelas. As regras (inclusive as esquisitas) são as da tela antiga.
 */

export const SEM_CONSULTOR = "sem consultor";

export interface Linha {
  origem: string;
  consultor: string;
  semConsultor: boolean;
  diaRaw: string | null;
  dia: string | null;
  leads: number;
  vendas: number;
}

export interface Fechada {
  do_periodo: number;
  fora_periodo: number;
  total: number;
}

export interface MatOrigem {
  origem: string;
  do_periodo?: number;
  fora_periodo?: number;
  total?: number;
  leads_fallback?: number;
}

export interface LeadSoKommo {
  id: number | string;
  name?: string | null;
  pipeline_id?: number | string | null;
  status_id?: number | null;
  created_at?: string | null;
}

export interface TotalKommo {
  ok?: boolean;
  total: number;
  total_distribuidos: number;
  total_kommo?: number;
  so_kommo?: LeadSoKommo[];
}

export type Item = Record<string, unknown>;

export const toNum = (v: unknown): number => {
  const n = Number(v);
  return Number.isFinite(n) ? n : 0;
};

export const fmtNumero = (v: unknown): string => new Intl.NumberFormat("pt-BR").format(Number(v || 0));

/** Data do webhook para exibição (UTC, como a antiga); texto que não é data volta como veio. */
export function fmtDataUtc(val: unknown): string | null {
  if (!val) return null;
  const d = new Date(val as string);
  if (isNaN(d.getTime())) return String(val);
  return d.toLocaleDateString("pt-BR", { timeZone: "UTC" });
}

// ── resposta do webhook ───────────────────────────────────────────────────

function unwrapItem(i: unknown): unknown {
  const o = i as { json?: unknown } | null;
  return o && typeof o === "object" && !Array.isArray(o) && o.json && typeof o.json === "object" && !Array.isArray(o.json) ? o.json : i;
}

/** O n8n devolve listas de listas, itens embrulhados em `json` ou um objeto com listas: tudo vira uma lista só. */
export function flattenAll(payload: unknown): unknown[] {
  if (typeof payload === "string") {
    try {
      return flattenAll(JSON.parse(payload));
    } catch {
      return [];
    }
  }
  if (Array.isArray(payload)) {
    const out: unknown[] = [];
    for (const item of payload) {
      if (Array.isArray(item)) {
        for (const sub of item) out.push(unwrapItem(sub));
      } else {
        const uw = unwrapItem(item);
        if (Array.isArray(uw)) for (const sub of uw) out.push(unwrapItem(sub));
        else out.push(uw);
      }
    }
    return out;
  }
  if (payload && typeof payload === "object") {
    const out: unknown[] = [];
    for (const val of Object.values(payload as Record<string, unknown>)) {
      if (Array.isArray(val)) for (const item of val) out.push(unwrapItem(item));
    }
    return out;
  }
  return [];
}

export const isSemConsultor = (c: unknown): boolean => !c || String(c).trim().toLowerCase() === SEM_CONSULTOR;

/** Chave de comparação do nome (a antiga junta "Kamilly" e "Kamily"). */
export function consultorKey(c: unknown): string {
  const key = String(c || "").trim().toLowerCase();
  return key === "kamilly" ? "kamily" : key;
}

export const consultorMatches = (a: unknown, b: unknown): boolean => consultorKey(a) === consultorKey(b);

/** Linhas de resumo por (consultor, origem) vêm sem `dia`; somá-las duplicaria os leads. */
const isRollupRow = (item: Item | null): boolean => !item || !item.dia || String(item.dia).trim() === "";

/** `aclNome`: para quem não é admin, só entram as linhas do próprio consultor. */
export function mapRows(raw: unknown[], aclNome: string | null): Linha[] {
  const saida: Linha[] = [];
  for (const it of raw) {
    if (!it || typeof it !== "object" || Array.isArray(it)) continue;
    const item = it as Item;
    if (isRollupRow(item)) continue;
    const origem = String(item.origem || "").trim();
    if (!origem) continue;
    const consultorStr = String(item.consultor || "").trim();
    const linha: Linha = {
      origem,
      consultor: consultorStr || "Sem consultor",
      semConsultor: isSemConsultor(consultorStr),
      diaRaw: (item.dia as string) || null,
      dia: fmtDataUtc(item.dia),
      leads: toNum(item.total_leads ?? item.total),
      vendas: toNum(item.total_vendas),
    };
    if (linha.leads <= 0) continue;
    if (aclNome && !consultorMatches(linha.consultor, aclNome)) continue;
    saida.push(linha);
  }
  return saida;
}

// ── filtros e somas ───────────────────────────────────────────────────────

export function filtrar(rows: Linha[], cf: string, of: string, excluirSem: boolean): Linha[] {
  return rows.filter((r) => {
    if (excluirSem && r.semConsultor) return false;
    if (cf && !consultorMatches(r.consultor, cf)) return false;
    if (of && r.origem !== of) return false;
    return true;
  });
}

export interface Resumo {
  totalLeads: number;
  consultores: number;
  origens: number;
  mediaPorDia: number;
  hasDias: boolean;
  totalVendas: number;
  taxaConversao: number;
}

export function resumir(todas: Linha[], doGrafico: Linha[]): Resumo {
  const totalLeads = todas.reduce((a, r) => a + r.leads, 0);
  const totalVendas = todas.reduce((a, r) => a + r.vendas, 0);
  const diasTodos = new Set(todas.map((r) => r.dia).filter(Boolean)).size;
  const diasGrafico = new Set(doGrafico.map((r) => r.dia).filter(Boolean)).size;
  return {
    totalLeads,
    consultores: new Set(doGrafico.map((r) => r.consultor)).size,
    origens: new Set(doGrafico.map((r) => r.origem)).size,
    mediaPorDia: diasTodos ? totalLeads / diasTodos : 0,
    hasDias: diasGrafico > 0,
    totalVendas,
    taxaConversao: totalLeads > 0 ? (totalVendas / totalLeads) * 100 : 0,
  };
}

export function leadsPorConsultor(filtradas: Linha[]): { consultor: string; total: number }[] {
  const g: Record<string, number> = {};
  for (const r of filtradas) g[r.consultor] = (g[r.consultor] || 0) + r.leads;
  return Object.entries(g)
    .map(([consultor, total]) => ({ consultor, total }))
    .sort((a, b) => b.total - a.total);
}

export function leadsPorOrigem(filtradas: Linha[]): { origem: string; total: number }[] {
  const g: Record<string, number> = {};
  for (const r of filtradas) g[r.origem] = (g[r.origem] || 0) + r.leads;
  return Object.entries(g)
    .map(([origem, total]) => ({ origem, total }))
    .filter((i) => i.total > 0)
    .sort((a, b) => b.total - a.total);
}

export interface DiaOrigem {
  dias: string[];
  series: { origem: string; valores: number[] }[];
}

export function leadsPorDiaOrigem(filtradas: Linha[], origens: { origem: string }[]): DiaOrigem {
  const grupos = new Map<string, { dia: string; diaRaw: string | null; v: Record<string, number> }>();
  const conhecidas = new Set(origens.map((o) => o.origem));
  for (const r of filtradas) {
    if (!r.dia || !conhecidas.has(r.origem)) continue;
    let g = grupos.get(r.dia);
    if (!g) {
      g = { dia: r.dia, diaRaw: r.diaRaw, v: {} };
      grupos.set(r.dia, g);
    }
    g.v[r.origem] = (g.v[r.origem] || 0) + r.leads;
  }
  const dias = Array.from(grupos.values()).sort((a, b) => new Date(a.diaRaw as string).getTime() - new Date(b.diaRaw as string).getTime());
  return {
    dias: dias.map((d) => d.dia),
    series: origens.map((o) => ({ origem: o.origem, valores: dias.map((d) => d.v[o.origem] || 0) })),
  };
}

/** Fechamentos do consultor; se o nome aparece mais de uma vez (Kamily/Kamilly), vale o de maior total. */
export function fechadasDoConsultor(mapa: Record<string, Fechada>, consultor: string): Fechada | null {
  if (!consultor) return null;
  let melhor = mapa[consultor] || null;
  for (const k of Object.keys(mapa)) {
    if (consultorMatches(k, consultor)) {
      const c = mapa[k];
      if (!melhor || (c.total || 0) > (melhor.total || 0)) melhor = c;
    }
  }
  return melhor;
}

// ── números do topo ───────────────────────────────────────────────────────

export interface Topo {
  leads: string;
  consultores: string;
  origens: string;
  media: string;
  matriculas: string;
  taxa: string;
  doPeriodo: number | null;
  foraPeriodo: number | null;
  /** Os leads vêm do Kommo e o cartão abre o detalhe (distribuídos × só Kommo). */
  leadsClicavel: boolean;
}

export function diasDoPeriodo(ini: string, fim: string): number {
  if (!ini || !fim) return 0;
  const d1 = new Date(ini + "T00:00:00");
  const d2 = new Date(fim + "T00:00:00");
  if (isNaN(d1.getTime()) || isNaN(d2.getTime()) || d2 < d1) return 0;
  return Math.round((d2.getTime() - d1.getTime()) / 86400000) + 1;
}

export function calcularTopo(args: {
  todas: Linha[];
  doGrafico: Linha[];
  cf: string;
  of: string;
  totalKommo: TotalKommo | null;
  fechadas: Record<string, Fechada>;
  matOrigem: MatOrigem[];
  ini: string;
  fim: string;
}): Topo {
  const { todas, doGrafico, cf, of, totalKommo, fechadas, matOrigem, ini, fim } = args;
  const s = resumir(todas, doGrafico);
  const semFiltro = !cf.trim() && !of.trim();
  const kommoNumero = semFiltro && !!totalKommo && typeof totalKommo.total === "number";
  const leads = kommoNumero ? totalKommo!.total : s.totalLeads;

  let media = "—";
  if (kommoNumero) {
    const n = diasDoPeriodo(ini.trim(), fim.trim());
    if (n > 0) media = fmtNumero((totalKommo!.total / n).toFixed(1));
  } else if (s.hasDias) {
    media = fmtNumero(s.mediaPorDia.toFixed(1));
  }

  const soma = (l: MatOrigem[], k: "total" | "do_periodo" | "fora_periodo") => l.reduce((a, r) => a + (r[k] || 0), 0);
  let total: number;
  let doPeriodo: number | null = null;
  let foraPeriodo: number | null = null;
  if (cf && of) {
    total = s.totalVendas;
  } else if (cf) {
    const fp = fechadasDoConsultor(fechadas, cf);
    total = fp ? fp.total : s.totalVendas;
    if (fp) {
      doPeriodo = fp.do_periodo;
      foraPeriodo = fp.fora_periodo;
    }
  } else if (of && matOrigem.length) {
    const f = matOrigem.filter((r) => r.origem === of);
    total = soma(f, "total");
    doPeriodo = soma(f, "do_periodo");
    foraPeriodo = soma(f, "fora_periodo");
  } else if (matOrigem.length) {
    total = soma(matOrigem, "total");
    doPeriodo = soma(matOrigem, "do_periodo");
    foraPeriodo = soma(matOrigem, "fora_periodo");
  } else {
    total = s.totalVendas;
  }

  return {
    leads: fmtNumero(leads),
    consultores: fmtNumero(s.consultores),
    origens: fmtNumero(s.origens),
    media,
    matriculas: fmtNumero(total),
    taxa: s.taxaConversao.toFixed(2) + "%",
    doPeriodo: doPeriodo !== null && foraPeriodo !== null && total > 0 ? doPeriodo : null,
    foraPeriodo: doPeriodo !== null && foraPeriodo !== null && total > 0 ? foraPeriodo : null,
    leadsClicavel: semFiltro && !!totalKommo,
  };
}

// ── tabela "Leads por origem" ─────────────────────────────────────────────

export type EstadoMatConsultor = { estado: "carregando" } | { estado: "erro"; erro: string } | { estado: "ok"; dados: MatOrigem[] };

export interface LinhaOrigem {
  origem: string;
  leads: number;
  vendas: number;
  doPeriodo: number;
  foraPeriodo: number;
  taxa: number;
}

export type TabelaOrigem = { tipo: "carregando" } | { tipo: "erro"; msg: string } | { tipo: "vazio" } | { tipo: "linhas"; linhas: LinhaOrigem[] };

export function tabelaOrigem(args: {
  filtradas: Linha[];
  cf: string;
  of: string;
  matOrigem: MatOrigem[];
  matConsultor: EstadoMatConsultor | undefined;
}): TabelaOrigem {
  const { filtradas, cf, of, matOrigem, matConsultor } = args;
  const gLeads: Record<string, number> = {};
  const gNome: Record<string, string> = {};
  for (const r of filtradas) {
    const raw = String(r.origem || "").trim();
    if (!raw) continue;
    const k = raw.toLowerCase();
    gLeads[k] = (gLeads[k] || 0) + r.leads;
    if (!gNome[k]) gNome[k] = raw;
  }

  let fonte = matOrigem;
  if (cf) {
    if (matConsultor?.estado === "erro") return { tipo: "erro", msg: matConsultor.erro };
    if (!matConsultor || matConsultor.estado === "carregando") return { tipo: "carregando" };
    fonte = matConsultor.dados;
  }
  const mat: Record<string, { total: number; do: number; fora: number }> = {};
  for (const m of fonte) {
    const raw = String(m.origem || "").trim();
    if (!raw) continue;
    const k = raw.toLowerCase();
    const p = mat[k] || { total: 0, do: 0, fora: 0 };
    mat[k] = { total: p.total + (m.total || 0), do: p.do + (m.do_periodo || 0), fora: p.fora + (m.fora_periodo || 0) };
    if (m.leads_fallback) gLeads[k] = (gLeads[k] || 0) + (m.leads_fallback || 0);
    if (!gNome[k]) gNome[k] = raw;
  }

  let chaves = new Set(Object.keys(gLeads));
  for (const k of Object.keys(mat)) chaves.add(k);
  if (of) {
    const ok = of.toLowerCase();
    chaves = new Set([ok]);
    if (!gNome[ok]) gNome[ok] = of;
  }

  const linhas = Array.from(chaves)
    .map((k) => {
      const leads = gLeads[k] || 0;
      const m = mat[k] || { total: 0, do: 0, fora: 0 };
      return {
        origem: gNome[k] || k,
        leads,
        vendas: m.total,
        doPeriodo: m.do,
        foraPeriodo: m.fora,
        taxa: leads > 0 && m.do > 0 ? (m.do / leads) * 100 : 0,
      };
    })
    .filter((d) => d.leads > 0 || d.vendas > 0)
    .sort((a, b) => b.vendas - a.vendas || b.leads - a.leads);
  return linhas.length ? { tipo: "linhas", linhas } : { tipo: "vazio" };
}

// ── cartões "Matrículas no período por consultor" ─────────────────────────

export interface CartaoConsultor {
  nome: string;
  total: number;
  doPeriodo: number;
  foraPeriodo: number;
}

export function cartoesConsultor(args: { rows: Linha[]; cf: string; of: string; fechadas: Record<string, Fechada> }): CartaoConsultor[] {
  const { rows, cf, of, fechadas } = args;
  if (of) {
    const g: Record<string, number> = {};
    for (const r of filtrar(rows, cf, of, true)) g[r.consultor] = (g[r.consultor] || 0) + r.vendas;
    return Object.entries(g)
      .map(([nome, total]) => ({ nome, total, doPeriodo: total, foraPeriodo: 0 }))
      .filter((c) => c.total > 0 && (!cf || consultorMatches(c.nome, cf)))
      .sort((a, b) => b.total - a.total);
  }
  return Object.entries(fechadas)
    .map(([nome, f]) => ({ nome, total: f.total || 0, doPeriodo: f.do_periodo || 0, foraPeriodo: f.fora_periodo || 0 }))
    .filter((c) => c.total > 0 && (!cf || consultorMatches(c.nome, cf)))
    .sort((a, b) => b.total - a.total);
}

/** Cor da pílula de conversão da tabela de origens (6%, 3%, 1%). */
export function tomTaxa(taxa: number): "ok" | "info" | "warn" | "neutral" {
  if (taxa >= 6) return "ok";
  if (taxa >= 3) return "info";
  if (taxa >= 1) return "warn";
  return "neutral";
}
