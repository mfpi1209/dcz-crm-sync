/** Regras da tela Campanhas Meta (porte de static/js/meta_campaigns.js). Sem acesso à rede. */

export type Origem = "ambos" | "meta" | "google" | "sem-campanha";
export type Tom = "ok" | "aviso" | "erro" | "fraco";

export interface CampanhaBruta {
  utm_campaign?: string | null;
  utm_source?: string | null;
  utm_medium?: string | null;
  novos?: number | string;
  ganhos?: number | string;
  perdidos?: number | string;
  matriculas?: number | string;
}
export interface ItemInsight {
  nome: string;
  n?: number;
  matriculas?: number;
  conv_pct?: number;
  leads?: number;
}
export interface Insights {
  kpis?: { matriculas?: number };
  top_campanhas?: ItemInsight[];
  top_cursos?: ItemInsight[];
  top_polos?: ItemInsight[];
}
/** Resposta de uma das três rotas (/api/meta/campaigns, /api/google/campaigns, /api/sem-campanha/leads). */
export interface Resposta {
  campaigns?: CampanhaBruta[];
  status?: string;
  insights?: Insights | null;
  pendentes?: number;
  error?: string;
}
/** O que a tela guarda de cada rota: a resposta, ou o erro de quem não respondeu. */
export interface Parte {
  dados: Resposta | null;
  erro: string | null;
}
export interface Campanha {
  utm_campaign?: string | null;
  utm_source?: string | null;
  utm_medium?: string | null;
  novos: number;
  ganhos: number;
  perdidos: number;
  matriculas: number;
  has_matriculas: boolean;
  total_funil: number;
  conv_pct: number;
}
export interface Contagem {
  meta: number;
  google: number;
  semCampanha: number;
}
export interface Contagens {
  total: Contagem;
  ganhos: Contagem;
  perdidos: Contagem;
}
export interface Resultado {
  campanhas: Campanha[];
  contagens: Contagens;
  insights: Insights | null;
  status: string;
  tom: Tom;
  erros: string[];
  /** O gráfico de origens só vale com "Todos" e pelo menos duas origens com dados. */
  comparar: boolean;
}

const ROTULO_STATUS: Record<string, string> = { OK: "OK", VAZIO: "sem dados", TIMEOUT: "sem resposta", ERROR: "erro" };
const inteiro = (v: unknown) => parseInt(String(v ?? "")) || 0;

export const zerado = (): Contagens => ({
  total: { meta: 0, google: 0, semCampanha: 0 },
  ganhos: { meta: 0, google: 0, semCampanha: 0 },
  perdidos: { meta: 0, google: 0, semCampanha: 0 },
});

/** Desde 01/10 Meta e Sem Campanha vêm do Bwipo; o job ainda pode estar coletando a origem dos contatos. */
export function rotuloStatus(nome: string, st: string, dados?: Resposta | null): string {
  const pend = inteiro(dados?.pendentes);
  const extra = pend > 0 ? ` (coletando origem de ${pend} contatos)` : "";
  return `${nome}: ${ROTULO_STATUS[st] || st}${extra}`;
}

/** Junta linhas com o mesmo utm_campaign. Conversão: matrículas / leads (Google) ou ganhos / leads. */
export function consolidar(brutas: CampanhaBruta[]): Campanha[] {
  const grupos = new Map<string, Campanha>();
  for (const c of brutas) {
    const chave = c.utm_campaign || "Sem nome";
    let g = grupos.get(chave);
    if (!g) {
      g = { utm_campaign: c.utm_campaign, utm_source: c.utm_source, utm_medium: c.utm_medium, novos: 0, ganhos: 0, perdidos: 0, matriculas: 0, has_matriculas: false, total_funil: 0, conv_pct: 0 };
      grupos.set(chave, g);
    }
    g.novos += inteiro(c.novos);
    g.ganhos += inteiro(c.ganhos);
    g.perdidos += inteiro(c.perdidos);
    if (c.matriculas !== undefined) {
      g.has_matriculas = true;
      g.matriculas += inteiro(c.matriculas);
    }
  }
  return [...grupos.values()].map((g) => {
    g.total_funil = g.novos + g.ganhos + g.perdidos;
    const num = g.has_matriculas ? g.matriculas : g.ganhos;
    g.conv_pct = g.total_funil > 0 ? (num / g.total_funil) * 100 : 0;
    return g;
  });
}

export function rotuloOrigem(utmSource?: string | null): string {
  if (!utmSource) return "Meta Ads";
  const s = utmSource.toLowerCase();
  if (s === "sem_campanha") return "Sem Campanha";
  if (s.includes("google")) return "Google Ads";
  if (s.includes("facebook") || s.includes("meta") || s.includes("instagram") || s.includes("fb")) return "Meta Ads";
  return utmSource;
}

/** Formato do anúncio, lido do nome da campanha. */
export function tipoCampanha(nome?: string | null): string {
  if (!nome) return "OTHER";
  const n = nome.toLowerCase();
  if (n.includes("video")) return "VIDEO";
  if (n.includes("image") || n.includes("imagem")) return "IMAGE";
  if (n.includes("carousel") || n.includes("carrossel")) return "CAROUSEL";
  return "IMAGE";
}

function somar(contagens: Contagens, chave: keyof Contagem, lista: CampanhaBruta[]) {
  for (const c of lista) {
    const g = inteiro(c.ganhos);
    const p = inteiro(c.perdidos);
    const n = inteiro(c.novos);
    // Todas as origens por safra: total = leads criados no período (aberto + ganho + perdido).
    contagens.total[chave] += n + g + p;
    contagens.ganhos[chave] += g;
    contagens.perdidos[chave] += p;
  }
}

const ehErro = (st: string) => st === "ERROR" || st === "TIMEOUT";
const statusDe = (p: Parte) => (p.dados ? p.dados.status || "OK" : "ERROR");

/** Monta tudo o que a tela mostra a partir das respostas das rotas pedidas. */
export function montar(origem: Origem, partes: { meta?: Parte; google?: Parte; sem?: Parte }): Resultado {
  const contagens = zerado();
  const erros: string[] = [];
  const nota = (nome: string, p: Parte) => {
    const msg = p.erro || p.dados?.error;
    if (msg) erros.push(`${nome}: ${msg}`);
  };
  let brutas: CampanhaBruta[] = [];
  let insights: Insights | null = null;
  let status = "OK";
  let tom: Tom = "ok";

  if (origem !== "ambos") {
    const nome = origem === "meta" ? "Meta" : origem === "google" ? "Google" : "Sem campanha";
    const p = (origem === "meta" ? partes.meta : origem === "google" ? partes.google : partes.sem) as Parte;
    nota(nome, p);
    if (!p.dados) {
      status = "ERRO";
      tom = "erro";
    } else {
      brutas = p.dados.campaigns || [];
      if (origem === "google") insights = p.dados.insights || null;
      const st = p.dados.status || "OK";
      status = rotuloStatus(nome, st, origem === "google" ? null : p.dados);
      if (st !== "OK") tom = "aviso";
    }
    return { campanhas: consolidar(brutas), contagens, insights, status, tom, erros, comparar: false };
  }

  const meta = partes.meta as Parte;
  const google = partes.google as Parte;
  const sem = partes.sem as Parte;
  nota("Meta", meta);
  nota("Google", google);
  nota("Sem campanha", sem);
  const lm = meta.dados?.campaigns || [];
  const lg = google.dados?.campaigns || [];
  const ls = sem.dados?.campaigns || [];
  insights = google.dados?.insights || null;
  somar(contagens, "meta", lm);
  somar(contagens, "google", lg);
  somar(contagens, "semCampanha", ls);
  brutas = [...lm, ...lg, ...ls];

  const sts = [statusDe(meta), statusDe(google), statusDe(sem)];
  status = [rotuloStatus("Meta", sts[0], meta.dados), rotuloStatus("Google", sts[1]), rotuloStatus("Sem campanha", sts[2], sem.dados)].join(" · ");
  if (sts.every(ehErro)) tom = "erro";
  else if (sts.some(ehErro)) tom = "aviso";
  else if (sts.some((s) => s !== "OK")) tom = "fraco";

  // Gráfico de origens só faz sentido com 2+ origens com dados (pizza de um sabor só não diz nada).
  const comDados = (["meta", "google", "semCampanha"] as const).filter((o) => contagens.total[o] + contagens.ganhos[o] + contagens.perdidos[o] > 0).length;
  return { campanhas: consolidar(brutas), contagens, insights, status, tom, erros, comparar: comDados >= 2 };
}

export const vazio = (): Resultado => ({ campanhas: [], contagens: zerado(), insights: null, status: "—", tom: "fraco", erros: [], comparar: false });

/** Filtros da tela: formato, campanha e busca (nome, fonte e mídia). */
export function filtrar(lista: Campanha[], tipo: string, campanha: string, busca: string): Campanha[] {
  const q = busca.toLowerCase();
  return lista.filter((c) => {
    if (tipo && tipoCampanha(c.utm_campaign) !== tipo) return false;
    if (campanha && c.utm_campaign !== campanha) return false;
    if (q && !((c.utm_campaign || "").toLowerCase().includes(q) || (c.utm_source || "").toLowerCase().includes(q) || (c.utm_medium || "").toLowerCase().includes(q))) return false;
    return true;
  });
}

export interface Metricas {
  novos: number;
  ganhos: number;
  perdidos: number;
  total: number;
  ganhosPct: string;
  perdidosPct: string;
  /** Vendas Google: null quando a origem não trouxe os insights do Google. */
  vendas: { matriculas: number; conv: string; sub: string } | null;
}

export function metricas(lista: Campanha[], insights: Insights | null): Metricas {
  const novos = lista.reduce((s, c) => s + c.novos, 0);
  const ganhos = lista.reduce((s, c) => s + c.ganhos, 0);
  const perdidos = lista.reduce((s, c) => s + c.perdidos, 0);
  const total = novos + ganhos + perdidos;
  const pct = (n: number) => (total > 0 ? ((n / total) * 100).toFixed(1) : "0");
  let vendas: Metricas["vendas"] = null;
  if (insights) {
    const com = lista.filter((c) => c.has_matriculas);
    const mat = com.reduce((s, c) => s + c.matriculas, 0);
    const leads = com.reduce((s, c) => s + c.total_funil, 0);
    const k = insights.kpis;
    const sub = k && (k.matriculas ?? 0) > mat ? `matrículas vindas de anúncio Google · ${(k.matriculas ?? 0) - mat} sem campanha identificada` : "matrículas vindas de anúncio Google";
    vendas = { matriculas: mat, conv: leads ? `(${((mat / leads) * 100).toFixed(1)}%)` : "", sub };
  }
  return { novos, ganhos, perdidos, total, ganhosPct: pct(ganhos), perdidosPct: pct(perdidos), vendas };
}

export function fmtNum(n: unknown, dec = 0): string {
  return Number(n || 0).toLocaleString("pt-BR", { minimumFractionDigits: dec, maximumFractionDigits: dec });
}
