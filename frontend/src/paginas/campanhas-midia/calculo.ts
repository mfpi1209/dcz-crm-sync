/** Regras da tela Campanhas (Hoje, Funil, Mídia, Conferência). Sem rede, sem React. */
import type { ItemMidia, Serie } from "./tipos";

/** Cor fixa por origem/canal (segue a entidade, nunca a posição). Variáveis em estilo.css (claro e escuro). */
export const ORIGENS: Record<string, { rotulo: string; cor: string }> = {
  meta: { rotulo: "Meta Ads", cor: "--canal-meta" },
  google: { rotulo: "Google Ads", cor: "--canal-google" },
  siaa: { rotulo: "SIAA", cor: "--canal-siaa" },
  whatsapp: { rotulo: "WhatsApp do site", cor: "--canal-whatsapp" },
  organico: { rotulo: "Orgânico", cor: "--canal-organico" },
  outras: { rotulo: "Outras", cor: "--canal-outras" },
  pendente: { rotulo: "Aguardando origem", cor: "--canal-pendente" },
  sem_rastro: { rotulo: "Sem rastro", cor: "--canal-pendente" },
};

export function infoOrigem(chave: string) {
  return ORIGENS[chave] ?? { rotulo: chave, cor: "--canal-outras" };
}

export const ultimo = (a?: number[]) => (a && a.length ? a[a.length - 1] : 0);

/** Ontem no mesmo horário (último ponto acumulado). Sem série de ontem, null. */
function baseOntem(s: Serie): number | null {
  return s.ontem?.length ? ultimo(s.ontem) : null;
}

function variacao(atual: number, base: number | null): number | null {
  return base ? ((atual - base) / base) * 100 : null;
}

export function resumoHoje(s: Serie) {
  const hoje = ultimo(s.hoje);
  const ontem = baseOntem(s);
  return { hoje, ontem, diferenca: ontem == null ? null : hoje - ontem, variacaoPct: variacao(hoje, ontem) };
}

export function origensHoje(por: Record<string, Serie>) {
  const linhas = Object.entries(por).map(([chave, s]) => ({ chave, ...infoOrigem(chave), hoje: ultimo(s.hoje), ontem: baseOntem(s) }));
  const total = linhas.reduce((a, l) => a + l.hoje, 0);
  return linhas
    .map((l) => ({ ...l, participacao: total ? (l.hoje / total) * 100 : 0, variacaoPct: variacao(l.hoje, l.ontem) }))
    .sort((a, b) => b.hoje - a.hoje);
}

export function rankingCursos(por: Record<string, Serie>) {
  return Object.entries(por)
    .map(([curso, s]) => {
      const hoje = ultimo(s.hoje);
      const ontem = baseOntem(s);
      return { curso, hoje, ontem, variacaoPct: variacao(hoje, ontem) };
    })
    .sort((a, b) => b.hoje - a.hoje || a.curso.localeCompare(b.curso));
}

/** Origens na ordem fixa das pilhas do gráfico de leads por dia. */
export const ORIGENS_POR_DIA = ["google", "meta", "organico", "siaa", "outras", "pendente"] as const;

/** Linhas de conversão (lead × matrícula) ordenadas por leads, só semanas maduras. */
export function linhasConversao(itens: ItemMidia[]) {
  return itens
    .map((i) => ({ chave: i.chave, leads: i.maduras.leads, matriculas: i.maduras.matriculas, taxa: i.maduras.taxa, maturando: i.maturando.leads }))
    .filter((l) => l.leads > 0 || l.maturando > 0)
    .sort((a, b) => b.leads - a.leads || a.chave.localeCompare(b.chave));
}

export function totaisCanal(itens: ItemMidia[]) {
  const leads = itens.reduce((a, i) => a + i.maduras.leads, 0);
  const matriculas = itens.reduce((a, i) => a + i.maduras.matriculas, 0);
  return { leads, matriculas, taxa: leads ? matriculas / leads : null, maturando: itens.reduce((a, i) => a + i.maturando.leads, 0) };
}

export type Tom = "bom" | "medio" | "ruim";

/** Verde: na média do canal ou acima; amarelo: a partir de 60% da média; vermelho: abaixo disso. */
export function tomConversao(taxa: number | null, media: number | null): Tom | null {
  if (taxa == null || !media) return null;
  if (taxa >= media) return "bom";
  if (taxa >= media * 0.6) return "medio";
  return "ruim";
}

export type Coluna = "chave" | "leads" | "matriculas" | "taxa" | "maturando" | "gasto" | "custo_lead" | "custo_matricula";

const REAIS = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });
const REAIS_INTEIRO = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL", maximumFractionDigits: 0 });
/** R$ com centavos; `inteiro` para valores grandes em cartões e eixos. null/undefined = "—". */
export const fmtReais = (v: number | null | undefined, inteiro = false) =>
  v == null || !Number.isFinite(v) ? "—" : (inteiro ? REAIS_INTEIRO : REAIS).format(v);

function valor(i: ItemMidia, c: Coluna): number | string {
  if (c === "chave") return i.nome ?? i.chave;
  if (c === "maturando") return i.maturando.leads;
  if (c === "gasto" || c === "custo_lead" || c === "custo_matricula") return i.investimento?.[c] ?? -1;
  return i.maduras[c] ?? -1;
}

export function ordenar(itens: ItemMidia[], coluna: Coluna, desc: boolean): ItemMidia[] {
  return [...itens].sort((a, b) => {
    const va = valor(a, coluna);
    const vb = valor(b, coluna);
    const r = typeof va === "string" ? va.localeCompare(String(vb)) : va - (vb as number);
    return (desc ? -r : r) || b.maduras.leads - a.maduras.leads;
  });
}

const semAcento = (s: string) => s.normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase();

export function filtrar(itens: ItemMidia[], busca: string): ItemMidia[] {
  const b = semAcento(busca.trim());
  return b ? itens.filter((i) => semAcento(`${i.chave} ${i.nome ?? ""}`).includes(b)) : itens;
}

export function resumoConferencia(itens: { ok: boolean | null }[]) {
  return {
    ok: itens.filter((i) => i.ok === true).length,
    fora: itens.filter((i) => i.ok === false).length,
    sem: itens.filter((i) => i.ok === null).length,
  };
}

/** Divergências primeiro, depois sem veredito, por último o que está dentro do limite. */
export function ordenarConferencia<T extends { ok: boolean | null }>(itens: T[]): T[] {
  const peso = (ok: boolean | null) => (ok === false ? 0 : ok === null ? 1 : 2);
  return [...itens].sort((a, b) => peso(a.ok) - peso(b.ok));
}

export const fmtNum = (n: number | null | undefined, casas = 0) =>
  n == null ? "—" : n.toLocaleString("pt-BR", { minimumFractionDigits: casas, maximumFractionDigits: casas });

export const fmtPct = (x: number | null | undefined) => (x == null ? "—" : `${fmtNum(x * 100, 1)}%`);

/** Dimensões que existem em cada canal (a API não manda as outras). */
export const CANAIS = {
  google: { rotulo: "Google Ads", cor: "--canal-google", chave: "google" as const },
  meta: { rotulo: "Meta Ads", cor: "--canal-meta", chave: "meta" as const },
  whatsapp: { rotulo: "WhatsApp do site", cor: "--canal-whatsapp", chave: "whatsapp_site" as const },
};
export type Canal = keyof typeof CANAIS;

export const DIMENSOES: Record<Canal, [string, string][]> = {
  google: [["por_campanha", "Campanha"], ["por_curso", "Curso"], ["por_modalidade", "Modalidade"]],
  meta: [["por_campanha", "Campanha"], ["por_conjunto", "Conjunto"], ["por_anuncio", "Anúncio"], ["por_curso", "Curso"], ["por_modalidade", "Modalidade"]],
  whatsapp: [["por_ref", "Referência"], ["por_curso", "Curso"], ["por_modalidade", "Modalidade"]],
};

/** AAAA-MM-DD -> DD/MM/AAAA (sem fuso: a data já vem no dia de São Paulo). */
export const fmtData = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}/${iso.slice(0, 4)}`;

/** Nome da origem do formulário (campo `origem` que o n8n grava no contato). O que não está aqui aparece como veio. */
const SITES: Record<string, string> = {
  "form-cruzeiro": "Cruzeiro EAD (formulário)",
  "form-eduit": "Eduit (formulário)",
};
export const rotuloSite = (chave: string) => SITES[chave] ?? chave;

/** Canais da aba Rastreio, na ordem fixa das pilhas e da legenda. */
export const CANAIS_RASTREIO = ["google", "meta", "outras", "organico"] as const;

/** Períodos da aba Rastreio (dias; 0 = desde 01/10/2026). */
export const PERIODOS_RASTREIO: [number, string][] = [[7, "7 dias"], [30, "30 dias"], [90, "90 dias"], [0, "Desde 01/10"]];

/** Linhas cujo texto (campanha ou site) contém a busca, sem acento e sem caixa. */
export function filtrarPorTexto<T>(itens: T[], busca: string, texto: (i: T) => string): T[] {
  const b = semAcento(busca.trim());
  return b ? itens.filter((i) => semAcento(texto(i)).includes(b)) : itens;
}

/** Data e hora ISO -> "dd/mm hh:mm" no fuso de São Paulo. */
export function fmtDataHora(iso: string | null | undefined): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", { timeZone: "America/Sao_Paulo", day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
}

/** Grão do gráfico da aba Rastreio: semana (começa na segunda) ou mês. */
export type Grao = "semana" | "mes";

/** Início do período de um dia (AAAA-MM-DD): segunda-feira da semana ou dia 1 do mês. */
export function inicioPeriodo(dia: string, grao: Grao): string {
  if (grao === "mes") return `${dia.slice(0, 7)}-01`;
  const d = new Date(`${dia}T12:00:00Z`);
  d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7));
  return d.toISOString().slice(0, 10);
}

/** Soma séries diárias (cada uma com as suas chaves) em semanas ou meses, em ordem de data. */
export function agruparPorPeriodo(dias: { dia: string; valores: Record<string, number> }[], grao: Grao) {
  const soma = new Map<string, Record<string, number>>();
  for (const x of dias) {
    const k = inicioPeriodo(x.dia, grao);
    const alvo = soma.get(k) ?? {};
    for (const [c, v] of Object.entries(x.valores)) alvo[c] = (alvo[c] ?? 0) + (v || 0);
    soma.set(k, alvo);
  }
  return [...soma.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([inicio, valores]) => ({
    inicio, valores,
    rotulo: grao === "mes" ? `${inicio.slice(5, 7)}/${inicio.slice(0, 4)}` : `${inicio.slice(8, 10)}/${inicio.slice(5, 7)}`,
  }));
}

/** Séries do quadro "Formulários e WhatsApp" (ordem e cor fixas). */
export const SERIES_ENTRADAS = [
  { chave: "form_campanha", rotulo: "Formulário · campanha", cor: "--canal-google" },
  { chave: "form_organico", rotulo: "Formulário · orgânico", cor: "--canal-organico" },
  { chave: "whats_campanha", rotulo: "WhatsApp · campanha", cor: "--canal-whatsapp" },
  { chave: "whats_organico", rotulo: "WhatsApp · orgânico", cor: "--canal-outras" },
] as const;

/** Junta formulários e cliques no WhatsApp por dia, separando campanha (google+meta+outras) de orgânico. */
export function entradasPorDia(
  forms: { dia: string; google: number; meta: number; outras: number; organico: number }[],
  cliques: { dia: string; google: number; meta: number; outras: number; organico: number }[],
) {
  const m = new Map<string, Record<string, number>>();
  const add = (dia: string, k: string, v: number) => { const r = m.get(dia) ?? {}; r[k] = (r[k] ?? 0) + v; m.set(dia, r); };
  for (const f of forms) { add(f.dia, "form_campanha", f.google + f.meta + f.outras); add(f.dia, "form_organico", f.organico); }
  for (const c of cliques) { add(c.dia, "whats_campanha", c.google + c.meta + c.outras); add(c.dia, "whats_organico", c.organico); }
  return [...m.entries()].map(([dia, valores]) => ({ dia, valores }));
}

/** Evolução (aba Hoje): grão, quantos períodos mostrar e a série do período anterior alinhada. */
export type GraoEvolucao = "dia" | "semana" | "mes";
export type MetricaEvolucao = "leads" | "matriculas" | "leads_matriculas" | "conversao" | "gasto" | "custo_lead";
/** Métricas de cada ponto: gasto = investimento na Meta; custo_lead = gasto ÷ leads do CRM com origem Meta. */
export type ValorEvolucao = "leads" | "matriculas" | "conversao" | "gasto" | "custo_lead";
export const PERIODOS_EVOLUCAO: Record<GraoEvolucao, number> = { dia: 30, semana: 12, mes: 12 };

export interface PontoEvolucao { rotulo: string; inicio: string; leads: number; matriculas: number; gasto: number; leads_meta: number }

/** Agrupa a série diária no grão e devolve os últimos N períodos e os N anteriores (null onde não há dado). */
export function evolucaoPorGrao(
  dias: { dia: string; leads: number; matriculas: number; gasto_meta?: number; leads_meta?: number }[], grao: GraoEvolucao,
) {
  const grupos: PontoEvolucao[] = grao === "dia"
    ? dias.map((d) => ({ rotulo: `${d.dia.slice(8, 10)}/${d.dia.slice(5, 7)}`, inicio: d.dia, leads: d.leads, matriculas: d.matriculas,
      gasto: d.gasto_meta ?? 0, leads_meta: d.leads_meta ?? 0 }))
    : agruparPorPeriodo(dias.map((d) => ({ dia: d.dia, valores: { leads: d.leads, matriculas: d.matriculas, gasto: d.gasto_meta ?? 0, leads_meta: d.leads_meta ?? 0 } })), grao)
      .map((g) => ({ rotulo: g.rotulo, inicio: g.inicio, leads: g.valores.leads ?? 0, matriculas: g.valores.matriculas ?? 0,
        gasto: g.valores.gasto ?? 0, leads_meta: g.valores.leads_meta ?? 0 }));
  const n = PERIODOS_EVOLUCAO[grao];
  const atual = grupos.slice(-n);
  const fim = grupos.length - atual.length;
  const anterior: (PontoEvolucao | null)[] = atual.map((_, i) => {
    const j = fim - atual.length + i;
    return j >= 0 ? grupos[j] : null;
  });
  return { atual, anterior };
}

/** Valor da métrica num ponto (conversão em %: matrículas ÷ leads do mesmo período). */
export function valorMetrica(p: PontoEvolucao | null, m: ValorEvolucao): number | null {
  if (!p) return null;
  if (m === "conversao") return p.leads ? (p.matriculas / p.leads) * 100 : null;
  if (m === "custo_lead") return p.leads_meta ? p.gasto / p.leads_meta : null;
  return p[m];
}
