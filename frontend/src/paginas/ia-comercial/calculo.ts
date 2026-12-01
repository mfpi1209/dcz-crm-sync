/**
 * Regras da IA Comercial (static/js/ia_comercial.js + openai_pricing.js): custo, tópicos,
 * agrupamento de erros e quadros por dia.
 */

export interface Uso {
  total_tokens?: number;
  prompt_tokens?: number;
  completion_tokens?: number;
  _meta?: Meta | null;
  [k: string]: unknown;
}
interface Extra {
  usage?: Uso;
  model?: string;
}
export interface Meta {
  queryRewriteUsage?: Extra[];
  toolUsage?: Extra[];
  embeddingsUsage?: Extra[];
}
export interface Execucao {
  id: string | number;
  timestamp: string;
  userMessage: string | null;
  model: string | null;
  steps: unknown;
  toolCalls: unknown;
  response: unknown;
  error: string | null;
  totalDurationMs: number | null;
  usage: Uso;
  aiMeta: Meta | null;
}
/** Linha da tabela `mensagens_ia` no Supabase. */
export interface Linha {
  id: string | number;
  created_at: string;
  user_message: string | null;
  model: string | null;
  steps: unknown;
  tool_calls: unknown;
  response: unknown;
  error: string | null;
  total_duration_ms: number | null;
  usage: Uso | null;
}

export const SUPABASE_URL = "https://fcwuhwedretyomtrbgzb.supabase.co";
export const SUPABASE_KEY =
  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6ImZjd3Vod2VkcmV0eW9tdHJiZ3piIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NTA3OTI0NTAsImV4cCI6MjA2NjM2ODQ1MH0.IbDvSLmrg_ihyCZMhpDDeA6-solYN-2RhcY8PCHzc6I";
export const CAMPOS = "id,created_at,user_message,model,steps,tool_calls,response,error,total_duration_ms,usage";

export function urlMensagens(ini: string, fim: string): string {
  return (
    `${SUPABASE_URL}/rest/v1/mensagens_ia?select=${CAMPOS}` +
    `&created_at=gte.${encodeURIComponent(ini + "T00:00:00")}` +
    `&created_at=lte.${encodeURIComponent(fim + "T23:59:59.999")}` +
    `&order=created_at.desc&limit=500`
  );
}

export function paraExecucao(r: Linha): Execucao {
  const usage = r.usage || {};
  const aiMeta = usage && typeof usage === "object" ? usage._meta || null : null;
  return {
    id: r.id,
    timestamp: r.created_at,
    userMessage: r.user_message,
    model: r.model,
    steps: r.steps,
    toolCalls: r.tool_calls,
    response: r.response,
    error: r.error,
    totalDurationMs: r.total_duration_ms,
    usage,
    aiMeta,
  };
}

// Preços da OpenAI (USD por 1 milhão de tokens) e câmbio fixo, como em openai_pricing.js.
const USD_BRL = 5.5;
const PRECOS: Record<string, { input: number; output: number }> = {
  "gpt-4.1-mini": { input: 0.4, output: 1.6 },
  "gpt-4.1-nano": { input: 0.1, output: 0.4 },
  "gpt-4o-mini": { input: 0.15, output: 0.6 },
  "gpt-4o": { input: 2.5, output: 10.0 },
  "o3-mini": { input: 1.1, output: 4.4 },
  "text-embedding-3-small": { input: 0.02, output: 0 },
  "text-embedding-3-large": { input: 0.13, output: 0 },
};

export function custoBRL(usage: Uso | undefined | null, modelo: string | null | undefined): number {
  const p = PRECOS[modelo ?? ""] || { input: 0, output: 0 };
  const prompt = Number(usage?.prompt_tokens) || 0;
  const compl = Number(usage?.completion_tokens) || 0;
  return (((prompt * p.input + compl * p.output) / 1_000_000) * USD_BRL);
}

function tokensDe(u: Uso): number {
  return Number(u.total_tokens) || (Number(u.prompt_tokens) || 0) + (Number(u.completion_tokens) || 0);
}

export function custoExecucao(e: Execucao): number {
  let total = custoBRL(e.usage, e.model);
  const extras = [...(e.aiMeta?.queryRewriteUsage || []), ...(e.aiMeta?.toolUsage || []), ...(e.aiMeta?.embeddingsUsage || [])];
  for (const x of extras) total += custoBRL(x?.usage || {}, x?.model);
  return total;
}

export interface Componente {
  chave: string;
  rotulo: string;
  icone: string;
  cor: string;
  custo: number;
  modelos: [string, number][];
}

export function componentes(execs: Execucao[]): Componente[] {
  const agg = (extrair: (e: Execucao) => { usage: Uso; model: string }[]) => {
    const out = { custo: 0, modelos: new Map<string, number>() };
    for (const e of execs)
      for (const x of extrair(e)) {
        out.custo += custoBRL(x.usage, x.model);
        out.modelos.set(x.model, (out.modelos.get(x.model) || 0) + tokensDe(x.usage));
      }
    return out;
  };
  const extra = (chave: keyof Meta) => (e: Execucao) => (e.aiMeta?.[chave] || []).map((x) => ({ usage: x?.usage || {}, model: x?.model || "—" }));
  const orq = agg((e) => [{ usage: e.usage || {}, model: e.model || "—" }]);
  const dados = [
    { chave: "orch", rotulo: "Orquestrador", icone: "smart_toy", cor: "--grafico-3", d: orq },
    { chave: "qr", rotulo: "Reescrita de query", icone: "autorenew", cor: "--grafico-6", d: agg(extra("queryRewriteUsage")) },
    { chave: "em", rotulo: "Embeddings (RAG)", icone: "storage", cor: "--grafico-5", d: agg(extra("embeddingsUsage")) },
    { chave: "tu", rotulo: "Tools auxiliares", icone: "extension", cor: "--grafico-1", d: agg(extra("toolUsage")) },
  ];
  return dados.map((x) => ({ chave: x.chave, rotulo: x.rotulo, icone: x.icone, cor: x.cor, custo: x.d.custo, modelos: Array.from(x.d.modelos.entries()) }));
}

export const brl = (v: number) => Number(v || 0).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
export const inteiro = (n: unknown) => Number(n || 0).toLocaleString("pt-BR");
export function tokensCurto(n: number): string {
  n = Number(n) || 0;
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(2) + "M";
  if (n >= 1_000) return (n / 1_000).toFixed(2) + "k";
  return String(n);
}

export function impressao(err: unknown): string {
  return String(err || "")
    .split("\n")[0]
    .replace(/\b\d+\b/g, "N")
    .replace(/EX-[\w-]+/g, "EX-X")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 200);
}

export function tempoRelativo(iso: string | null | undefined, agora = Date.now()): string {
  if (!iso) return "-";
  const min = Math.floor((agora - new Date(iso).getTime()) / 60000);
  if (min < 1) return "agora";
  if (min < 60) return `há ${min}min`;
  const h = Math.floor(min / 60);
  if (h < 24) return `há ${h}h`;
  return `há ${Math.floor(h / 24)}d`;
}

export interface GrupoErro {
  impressao: string;
  contagem: number;
  ultima: string;
  exemplo: Execucao;
}

export function agruparErros(execs: Execucao[], agora = Date.now()) {
  const naJanela = execs.filter((e) => e.error);
  const corte = agora - 24 * 60 * 60 * 1000;
  const ultimas24h = naJanela.filter((e) => new Date(e.timestamp).getTime() >= corte);
  const mapa = new Map<string, GrupoErro>();
  for (const e of naJanela) {
    const fp = impressao(e.error);
    const g = mapa.get(fp);
    if (!g) mapa.set(fp, { impressao: fp, contagem: 1, ultima: e.timestamp, exemplo: e });
    else {
      g.contagem++;
      if (new Date(e.timestamp) > new Date(g.ultima)) {
        g.ultima = e.timestamp;
        g.exemplo = e;
      }
    }
  }
  const grupos = Array.from(mapa.values()).sort((a, b) => b.contagem - a.contagem).slice(0, 5);
  let dominante: [string, number] | null = null;
  if (ultimas24h.length) {
    const m24 = new Map<string, number>();
    for (const e of ultimas24h) m24.set(impressao(e.error), (m24.get(impressao(e.error)) || 0) + 1);
    dominante = Array.from(m24.entries()).sort((a, b) => b[1] - a[1])[0];
  }
  return { naJanela, ultimas24h, grupos, dominante };
}

export const ROTULOS_TOPICO: Record<string, string> = {
  buscar_precos: "Pediu preço",
  buscar_informacoes: "Pediu informações do curso",
  buscar_pos: "Pediu pós-graduação",
  buscar_perguntas: "Fez uma pergunta (FAQ)",
  localizacao: "Pediu polo / localização",
  inscricao: "Inscrição / matrícula",
  distribuir_humano: "Distribuição para humano",
};
/** Cores dos tópicos: variáveis do tema (estilo.css). */
export const COR_TOPICO: Record<string, string> = {
  "Pediu preço": "--grafico-7",
  "Pediu informações do curso": "--grafico-3",
  "Pediu pós-graduação": "--grafico-6",
  "Fez uma pergunta (FAQ)": "--grafico-4",
  "Pediu polo / localização": "--grafico-5",
  "Inscrição / matrícula": "--grafico-1",
  "Distribuição para humano": "--text-muted",
};
export const PALETA_RESERVA = ["--grafico-2", "--grafico-10", "--grafico-9", "--grafico-8", "--grafico-4", "--grafico-3", "--grafico-5"];
export const ROTULOS_TOOL: Record<string, string> = {
  buscar_informacoes: "Buscar Informações",
  buscar_precos: "Buscar Preços",
  buscar_perguntas: "Buscar Perguntas",
  buscar_pos: "Buscar Pós",
  localizacao: "Localização",
  distribuir_humano: "Distribuir humano",
  inscricao: "Inscrição",
  buscar_historico_conversa: "Histórico conversa",
};

function listaTools(e: Execucao): { tool?: string; name?: string; function?: string }[] {
  const tc = e.toolCalls as unknown;
  if (Array.isArray(tc)) return tc;
  if (tc && typeof tc === "object" && Array.isArray((tc as { calls?: unknown }).calls)) return (tc as { calls: never[] }).calls;
  return [];
}

/** Chamadas de tool por nome cru, da mais usada para a menos. */
export function contarTools(execs: Execucao[]): [string, number][] {
  const m = new Map<string, number>();
  for (const e of execs)
    for (const c of listaTools(e)) {
      const raw = c && (c.tool || c.name || c.function);
      if (raw) m.set(String(raw), (m.get(String(raw)) || 0) + 1);
    }
  return Array.from(m.entries()).sort((a, b) => b[1] - a[1]);
}

/** Tópicos (nome da tool traduzido), do mais pedido para o menos. */
export function contarTopicos(execs: Execucao[]): [string, number][] {
  const m = new Map<string, number>();
  for (const [raw, n] of contarTools(execs)) {
    const label = ROTULOS_TOPICO[raw] || raw;
    m.set(label, (m.get(label) || 0) + n);
  }
  return Array.from(m.entries()).sort((a, b) => b[1] - a[1]);
}

function dataLocal(iso: string): Date | null {
  if (!iso) return null;
  const d = new Date(iso + "T00:00:00");
  return Number.isNaN(d.getTime()) ? null : d;
}
export function rotuloDia(d: Date): string {
  return d.toLocaleDateString("pt-BR", { weekday: "short", day: "2-digit", month: "2-digit" }).replace(".", "");
}

/** Mensagens por dia; acima de 14 dias agrupa em blocos de `ceil(dias/14)` dias. */
export function mensagensPorDia(execs: Execucao[], iniIso: string, fimIso: string): { rotulo: string; total: number }[] {
  const ini = dataLocal(iniIso) || new Date();
  const fim = dataLocal(fimIso) || new Date();
  const dias = Math.max(1, Math.round((fim.getTime() - ini.getTime()) / 86400000) + 1);
  const tam = dias > 14 ? Math.ceil(dias / 14) : 1;
  const blocos: { ini: Date; fim: Date; rotulo: string; total: number }[] = [];
  for (let i = 0; i < dias; i += tam) {
    const bi = new Date(ini.getFullYear(), ini.getMonth(), ini.getDate() + i);
    const bf = new Date(ini.getFullYear(), ini.getMonth(), ini.getDate() + Math.min(i + tam - 1, dias - 1), 23, 59, 59, 999);
    blocos.push({ ini: bi, fim: bf, rotulo: tam === 1 ? rotuloDia(bi) : `${rotuloDia(bi)} — ${rotuloDia(bf)}`, total: 0 });
  }
  for (const e of execs) {
    const t = new Date(e.timestamp);
    const b = blocos.find((x) => t >= x.ini && t <= x.fim);
    if (b) b.total++;
  }
  return blocos.map((b) => ({ rotulo: b.rotulo, total: b.total }));
}
