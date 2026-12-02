/**
 * Contas da tela Vocacional, iguais às do JS da tela antiga (templates/partials/_vocacional.html).
 * Tudo puro: recebe as linhas lidas do Supabase e devolve números prontos para desenhar.
 */

export interface Metadata {
  word?: string;
  total_words?: number;
  words?: unknown[];
  origin?: string;
  course_name?: string;
}
export interface Sessao {
  session_id: string;
  created_at: string;
  utm_source?: string | null;
  utm_medium?: string | null;
  utm_campaign?: string | null;
  gclid?: string | null;
  fbclid?: string | null;
}
export interface Evento {
  session_id: string;
  event_name: string;
  created_at: string;
  metadata?: Metadata | null;
}
export interface Lead {
  session_id?: string | null;
  created_at: string;
  phone?: string | null;
  name?: string | null;
  quiz_profile?: string | null;
  recommended_course?: string | null;
}
export interface Campanha {
  telefone?: string | null;
  data_criacao?: string | null;
  novo_ganho_perdido?: string | null;
}
export interface Dados {
  sessoes: Sessao[];
  eventos: Evento[];
  leads: Lead[];
  campanhas: Campanha[];
}
/** Período escolhido: sem início = "Tudo". */
export interface Faixa {
  inicio: Date | null;
  fim: Date | null;
}
export interface SessaoCat extends Sessao {
  categoria: string;
}

export const CAT_GOOGLE = "Google Ads";
export const CAT_META = "Meta Ads";
export const CAT_DIRETO = "Direto / Orgânico";

// ── utilidades ─────────────────────────────────────────────────────────────
export const pct = (a: number, b: number) => (b > 0 ? (a / b) * 100 : 0);
export const fmtPct = (v: number) => v.toFixed(1).replace(".", ",") + "%";
/** "AAAA-MM-DD" → "DD/MM" (o dia vem dos 10 primeiros caracteres do created_at, como na antiga). */
export function fmtDia(d: string): string {
  const p = d.split("-");
  return p[2] + "/" + p[1];
}
export const diaDe = (criado: string) => criado.substring(0, 10);

export function classificarOrigem(s: Sessao): string {
  if (s.gclid) return CAT_GOOGLE;
  if (s.fbclid) return CAT_META;
  if (s.utm_source) {
    const src = s.utm_source.toLowerCase();
    if (src.includes("google")) return CAT_GOOGLE;
    if (src.includes("meta") || src.includes("facebook") || src.includes("instagram") || src.includes("fb")) return CAT_META;
    return s.utm_source;
  }
  return CAT_DIRETO;
}

export function normalizarTelefone(p: unknown): string {
  if (!p) return "";
  let s = String(p).replace(/\D/g, "");
  if (s.startsWith("55") && s.length > 11) s = s.substring(2);
  if (s.length === 10) s = s.substring(0, 2) + "9" + s.substring(2);
  return s;
}

const dentro = (criado: string, f: Faixa) => {
  if (!f.inicio) return true;
  const t = new Date(criado);
  return t >= f.inicio && f.fim !== null && t <= f.fim;
};

export function sessoesUnicas(eventos: Evento[], nome: string): number {
  const ids = new Set<string>();
  for (const e of eventos) if (e.event_name === nome) ids.add(e.session_id);
  return ids.size;
}

const palavrasDoEnvio = (e: Evento) => e.metadata?.total_words || e.metadata?.words?.length || 0;

/** Eventos e leads das sessões dadas, dentro do período (como `filterByDateAndSessions`). */
function dasSessoes(d: Dados, ids: Set<string>, f: Faixa) {
  let eventos = d.eventos.filter((e) => ids.has(e.session_id));
  if (f.inicio) eventos = eventos.filter((e) => dentro(e.created_at, f));
  let leads = d.leads.filter((l) => ids.has(l.session_id ?? ""));
  if (f.inicio) leads = leads.filter((l) => dentro(l.created_at, f));
  return { eventos, leads };
}

function sessoesNoPeriodo<T extends Sessao>(sessoes: T[], f: Faixa): T[] {
  return f.inicio ? sessoes.filter((s) => dentro(s.created_at, f)) : sessoes;
}

const contar = (eventos: Evento[], nome: string, ids?: Set<string>) =>
  new Set(eventos.filter((e) => e.event_name === nome && (!ids || ids.has(e.session_id))).map((e) => e.session_id)).size;

// ── Funil ──────────────────────────────────────────────────────────────────
export function dadosFunil(d: Dados, f: Faixa, fonte: string, campanha: string) {
  let sessoes = sessoesNoPeriodo(d.sessoes, f);
  if (fonte) sessoes = sessoes.filter((s) => (s.utm_source || "") === fonte);
  if (campanha) sessoes = sessoes.filter((s) => (s.utm_campaign || "") === campanha);
  const { eventos, leads } = dasSessoes(d, new Set(sessoes.map((s) => s.session_id)), f);
  return { sessoes, eventos, leads };
}

export interface Kpis {
  landing: number;
  quiz_start: number;
  quiz_submit: number;
  leads: number;
  lead_rate: string;
  leads_dup: number;
  result_view: number;
  course_click: number;
  direct_click: number;
}

export function calcKpis(data: { eventos: Evento[]; leads: Lead[] }): Kpis {
  const landing = sessoesUnicas(data.eventos, "landing_view");
  const leadSids = new Set(data.eventos.filter((e) => e.event_name === "lead_form_submit").map((e) => e.session_id));
  const telPorSessao: Record<string, string> = {};
  for (const l of data.leads) if (l.session_id && l.phone) telPorSessao[l.session_id] = normalizarTelefone(l.phone);
  const vistos = new Set<string>();
  let unicos = 0;
  let duplicados = 0;
  leadSids.forEach((sid) => {
    const tel = telPorSessao[sid];
    if (tel) {
      if (!vistos.has(tel)) {
        vistos.add(tel);
        unicos++;
      } else duplicados++;
    } else unicos++; // sem telefone não há como deduplicar: conta como único
  });
  return {
    landing,
    quiz_start: sessoesUnicas(data.eventos, "quiz_start"),
    quiz_submit: sessoesUnicas(data.eventos, "quiz_submit"),
    leads: unicos,
    lead_rate: fmtPct(pct(unicos, landing)),
    leads_dup: duplicados,
    result_view: sessoesUnicas(data.eventos, "result_view"),
    course_click: sessoesUnicas(data.eventos, "course_click"),
    direct_click: sessoesUnicas(data.eventos, "courses_direct_click"),
  };
}

export const SERIE_FUNIL = [
  { evento: "landing_view", rotulo: "Visitantes" },
  { evento: "quiz_start", rotulo: "Quiz iniciado" },
  { evento: "quiz_submit", rotulo: "Quiz completo" },
  { evento: "lead_form_submit", rotulo: "Lead" },
  { evento: "result_view", rotulo: "Resultado" },
  { evento: "course_click", rotulo: "Clique em curso" },
] as const;

/** Sessões únicas por dia e por evento (evolução diária do funil). */
export function evolucaoFunil(eventos: Evento[]) {
  const mapa: Record<string, Record<string, Set<string>>> = {};
  const seguidos: string[] = SERIE_FUNIL.map((s) => s.evento);
  for (const e of eventos) {
    if (!seguidos.includes(e.event_name)) continue;
    const dia = diaDe(e.created_at);
    mapa[dia] ??= {};
    (mapa[dia][e.event_name] ??= new Set()).add(e.session_id);
  }
  const dias = Object.keys(mapa).sort();
  return { dias, series: SERIE_FUNIL.map((s) => ({ rotulo: s.rotulo, dados: dias.map((d) => mapa[d]?.[s.evento]?.size || 0) })) };
}

export interface LinhaCampanha {
  fonte: string;
  campanha: string;
  sessoes: number;
  quizIniciados: number;
  quizCompletos: number;
  leads: number;
  taxa: number;
}
export function tabelaCampanhas(data: { sessoes: Sessao[]; eventos: Evento[] }): LinhaCampanha[] {
  const grupos: Record<string, { fonte: string; campanha: string; ids: Set<string> }> = {};
  for (const s of data.sessoes) {
    const fonte = s.utm_source || "Direto";
    const campanha = s.utm_campaign || "—";
    const k = fonte + "||" + campanha;
    (grupos[k] ??= { fonte, campanha, ids: new Set() }).ids.add(s.session_id);
  }
  return Object.values(grupos)
    .map((g) => {
      const leads = contar(data.eventos, "lead_form_submit", g.ids);
      return {
        fonte: g.fonte,
        campanha: g.campanha,
        sessoes: g.ids.size,
        quizIniciados: contar(data.eventos, "quiz_start", g.ids),
        quizCompletos: contar(data.eventos, "quiz_submit", g.ids),
        leads,
        taxa: pct(leads, g.ids.size),
      };
    })
    .sort((a, b) => b.sessoes - a.sessoes);
}

// ── Tráfego ────────────────────────────────────────────────────────────────
export function dadosTrafego(d: Dados, f: Faixa, categoria: string) {
  let sessoes: SessaoCat[] = d.sessoes.map((s) => ({ ...s, categoria: classificarOrigem(s) }));
  sessoes = sessoesNoPeriodo(sessoes, f);
  if (categoria) sessoes = sessoes.filter((s) => s.categoria === categoria);
  const { eventos, leads } = dasSessoes(d, new Set(sessoes.map((s) => s.session_id)), f);
  return { sessoes, eventos, leads };
}

export function origemBarras(data: { sessoes: SessaoCat[]; eventos: Evento[] }) {
  const catPorSessao: Record<string, string> = {};
  const mapa: Record<string, { sessoes: number; leads: Set<string>; quiz: Set<string> }> = {};
  for (const s of data.sessoes) {
    catPorSessao[s.session_id] = s.categoria;
    (mapa[s.categoria] ??= { sessoes: 0, leads: new Set(), quiz: new Set() }).sessoes++;
  }
  for (const e of data.eventos) {
    const cat = catPorSessao[e.session_id];
    if (!cat || !mapa[cat]) continue;
    if (e.event_name === "lead_form_submit") mapa[cat].leads.add(e.session_id);
    if (e.event_name === "quiz_start") mapa[cat].quiz.add(e.session_id);
  }
  const categorias = Object.keys(mapa).sort((a, b) => mapa[b].sessoes - mapa[a].sessoes);
  return {
    categorias,
    sessoes: categorias.map((c) => mapa[c].sessoes),
    leads: categorias.map((c) => mapa[c].leads.size),
    quiz: categorias.map((c) => mapa[c].quiz.size),
  };
}

export interface LinhaTrafego extends LinhaCampanha {
  categoria: string;
  meio: string;
}
export function tabelaTrafego(data: { sessoes: SessaoCat[]; eventos: Evento[] }): LinhaTrafego[] {
  const grupos: Record<string, { categoria: string; fonte: string; meio: string; campanha: string; ids: Set<string> }> = {};
  for (const s of data.sessoes) {
    const fonte = s.utm_source || "—";
    const meio = s.utm_medium || "—";
    const campanha = s.utm_campaign || "—";
    const k = `${s.categoria}||${fonte}||${meio}||${campanha}`;
    (grupos[k] ??= { categoria: s.categoria, fonte, meio, campanha, ids: new Set() }).ids.add(s.session_id);
  }
  return Object.values(grupos)
    .map((g) => {
      const leads = contar(data.eventos, "lead_form_submit", g.ids);
      return {
        categoria: g.categoria,
        fonte: g.fonte,
        meio: g.meio,
        campanha: g.campanha,
        sessoes: g.ids.size,
        quizIniciados: contar(data.eventos, "quiz_start", g.ids),
        quizCompletos: contar(data.eventos, "quiz_submit", g.ids),
        leads,
        taxa: pct(leads, g.ids.size),
      };
    })
    .sort((a, b) => b.sessoes - a.sessoes);
}

/** Sessões por dia e por categoria (evolução por origem). */
export function evolucaoTrafego(sessoes: SessaoCat[]) {
  const mapa: Record<string, Record<string, number>> = {};
  for (const s of sessoes) {
    const dia = diaDe(s.created_at);
    mapa[s.categoria] ??= {};
    mapa[s.categoria][dia] = (mapa[s.categoria][dia] || 0) + 1;
  }
  const dias = [...new Set(sessoes.map((s) => diaDe(s.created_at)))].sort();
  const categorias = Object.keys(mapa).sort();
  return { dias, categorias, dados: categorias.map((c) => dias.map((d) => mapa[c]?.[d] || 0)) };
}

// ── Quiz ───────────────────────────────────────────────────────────────────
export function dadosPorSessoes(d: Dados, f: Faixa) {
  const sessoes = sessoesNoPeriodo(d.sessoes, f);
  const { eventos } = dasSessoes(d, new Set(sessoes.map((s) => s.session_id)), f);
  return { sessoes, eventos };
}

export function kpisQuiz(eventos: Evento[]) {
  const selecoes = eventos.filter((e) => e.event_name === "word_selected").length;
  const envios = eventos.filter((e) => e.event_name === "quiz_submit");
  const media = envios.length > 0 ? envios.reduce((s, e) => s + palavrasDoEnvio(e), 0) / envios.length : 0;
  const iniciados = sessoesUnicas(eventos, "quiz_start");
  const completos = sessoesUnicas(eventos, "quiz_submit");
  return { selecoes, media: media.toFixed(1), completos, abandono: pct(iniciados - completos, iniciados) };
}

/** Palavras mais frequentes (escolhidas ou removidas), da maior para a menor. */
export function rankingPalavras(eventos: Evento[], evento: "word_selected" | "word_unselected"): [string, number][] {
  const c: Record<string, number> = {};
  for (const e of eventos) {
    if (e.event_name !== evento) continue;
    const w = e.metadata?.word;
    if (w) c[w] = (c[w] || 0) + 1;
  }
  return Object.entries(c).sort((a, b) => b[1] - a[1]);
}

export function distribuicaoPalavras(eventos: Evento[]) {
  const dist: Record<number, number> = {};
  for (const e of eventos) {
    if (e.event_name !== "quiz_submit") continue;
    const n = palavrasDoEnvio(e);
    if (n > 0) dist[n] = (dist[n] || 0) + 1;
  }
  const chaves = Object.keys(dist).sort((a, b) => +a - +b);
  return { rotulos: chaves.map((l) => l + " palavras"), valores: chaves.map((l) => dist[+l]) };
}

export function evolucaoQuiz(eventos: Evento[]) {
  const seguidos = ["quiz_start", "quiz_submit", "word_selected"];
  const mapa: Record<string, Record<string, number>> = {};
  for (const e of eventos) {
    if (!seguidos.includes(e.event_name)) continue;
    const dia = diaDe(e.created_at);
    mapa[dia] ??= {};
    mapa[dia][e.event_name] = (mapa[dia][e.event_name] || 0) + 1;
  }
  const dias = Object.keys(mapa).sort();
  const rotulos = ["Quiz iniciado", "Quiz completo", "Seleções"];
  return { dias, series: seguidos.map((n, i) => ({ rotulo: rotulos[i], dados: dias.map((d) => mapa[d]?.[n] || 0) })) };
}

export interface LinhaQuizFonte {
  categoria: string;
  iniciados: number;
  completos: number;
  abandono: number;
  taxaAbandono: number;
  media: string;
  selecoes: number;
}
export function tabelaQuizFonte(d: Dados, data: { eventos: Evento[] }): LinhaQuizFonte[] {
  const catPorSessao: Record<string, string> = {};
  for (const s of d.sessoes) catPorSessao[s.session_id] = classificarOrigem(s);
  const grupos: Record<string, Set<string>> = {};
  const quizSids = new Set(data.eventos.filter((e) => ["quiz_start", "quiz_submit", "word_selected"].includes(e.event_name)).map((e) => e.session_id));
  quizSids.forEach((sid) => {
    const cat = catPorSessao[sid] || "Desconhecido";
    (grupos[cat] ??= new Set()).add(sid);
  });
  return Object.entries(grupos)
    .map(([categoria, sids]) => {
      const evts = data.eventos.filter((e) => sids.has(e.session_id));
      const iniciados = contar(evts, "quiz_start");
      const completos = contar(evts, "quiz_submit");
      const envios = evts.filter((e) => e.event_name === "quiz_submit");
      const abandono = iniciados - completos;
      return {
        categoria,
        iniciados,
        completos,
        abandono,
        taxaAbandono: pct(abandono, iniciados),
        media: completos > 0 ? (envios.reduce((s, e) => s + palavrasDoEnvio(e), 0) / completos).toFixed(1) : "—",
        selecoes: evts.filter((e) => e.event_name === "word_selected").length,
      };
    })
    .sort((a, b) => b.iniciados - a.iniciados);
}

// ── Leads ──────────────────────────────────────────────────────────────────
/** Leads com formulário enviado de verdade, um por sessão, dentro do período (eventos de todo o carregado). */
export function leadsReais(d: Dados, f: Faixa): Lead[] {
  const sids = new Set(d.eventos.filter((e) => e.event_name === "lead_form_submit").map((e) => e.session_id));
  let leads = d.leads.filter((l) => sids.has(l.session_id ?? ""));
  const vistos = new Set<string>();
  leads = leads.filter((l) => {
    if (!l.session_id || vistos.has(l.session_id)) return false;
    vistos.add(l.session_id);
    return true;
  });
  if (f.inicio) leads = leads.filter((l) => dentro(l.created_at, f));
  return leads;
}

export function kpisLeads(leads: Lead[], hojeUtc: string) {
  return {
    total: leads.length,
    hoje: leads.filter((l) => diaDe(l.created_at) === hojeUtc).length,
    perfis: new Set(leads.map((l) => l.quiz_profile).filter(Boolean)).size,
    cursos: new Set(leads.map((l) => l.recommended_course).filter(Boolean)).size,
  };
}

export function contagem(leads: Lead[], campo: "quiz_profile" | "recommended_course", vazio: string): [string, number][] {
  const c: Record<string, number> = {};
  for (const l of leads) {
    const k = l[campo] || vazio;
    c[k] = (c[k] || 0) + 1;
  }
  return Object.entries(c).sort((a, b) => b[1] - a[1]);
}

export function leadsPorDia(leads: Lead[]) {
  const mapa: Record<string, number> = {};
  for (const l of leads) {
    const dia = diaDe(l.created_at);
    mapa[dia] = (mapa[dia] || 0) + 1;
  }
  const dias = Object.keys(mapa).sort();
  return { dias, valores: dias.map((d) => mapa[d]) };
}

export interface LinhaLead {
  criado: string;
  nome: string;
  telefone: string;
  perfil: string;
  curso: string;
  fonte: string;
}
export function listaLeads(d: Dados, leads: Lead[]): LinhaLead[] {
  const catPorSessao: Record<string, string> = {};
  for (const s of d.sessoes) catPorSessao[s.session_id] = classificarOrigem(s);
  return [...leads]
    .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime())
    .map((l) => {
      const dt = new Date(l.created_at);
      return {
        criado: dt.toLocaleDateString("pt-BR") + " " + dt.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" }),
        nome: l.name || "—",
        telefone: l.phone || "—",
        perfil: l.quiz_profile || "",
        curso: l.recommended_course || "",
        fonte: catPorSessao[l.session_id ?? ""] || "—",
      };
    });
}

// ── Cursos ─────────────────────────────────────────────────────────────────
export function kpisCursos(eventos: Evento[]) {
  const cliques = eventos.filter((e) => e.event_name === "course_click");
  const diretos = eventos.filter((e) => e.event_name === "courses_direct_click");
  const resultados = sessoesUnicas(eventos, "result_view");
  const aposResultado = new Set(cliques.filter((e) => e.metadata?.origin === "result").map((e) => e.session_id)).size;
  const landing = sessoesUnicas(eventos, "landing_view");
  const cursos: Record<string, number> = {};
  for (const e of cliques) {
    const c = e.metadata?.course_name;
    if (c) cursos[c] = (cursos[c] || 0) + 1;
  }
  const topo = Object.entries(cursos).sort((a, b) => b[1] - a[1])[0];
  return {
    cliques: cliques.length,
    diretos: diretos.length,
    maisClicado: topo ? topo[0] : "—",
    taxaApos: pct(aposResultado, resultados),
    taxaDireto: pct(new Set(diretos.map((e) => e.session_id)).size, landing),
  };
}

export function rankingCursos(eventos: Evento[]): [string, number][] {
  const c: Record<string, number> = {};
  for (const e of eventos) {
    if (e.event_name !== "course_click") continue;
    const nome = e.metadata?.course_name || "Desconhecido";
    c[nome] = (c[nome] || 0) + 1;
  }
  return Object.entries(c).sort((a, b) => b[1] - a[1]);
}

/** "Após quiz" conta todo clique em curso (a antiga somava igual nas duas ramas do origin) e "Direto" tem uma barra só. */
export function origemCliques(eventos: Evento[]) {
  const aposQuiz: Record<string, number> = {};
  const direto: Record<string, number> = {};
  for (const e of eventos) {
    if (e.event_name === "course_click") {
      const nome = e.metadata?.course_name || "Desconhecido";
      aposQuiz[nome] = (aposQuiz[nome] || 0) + 1;
    }
  }
  for (const e of eventos) {
    if (e.event_name === "courses_direct_click") direto["Direto (sem quiz)"] = (direto["Direto (sem quiz)"] || 0) + 1;
  }
  const rotulos = [...Object.keys(aposQuiz), ...Object.keys(direto).filter((k) => !aposQuiz[k])];
  return { vazio: !rotulos.length, rotulos, apos: rotulos.map((l) => aposQuiz[l] || 0), direto: rotulos.map((l) => direto[l] || 0) };
}

export function evolucaoCursos(eventos: Evento[]) {
  const mapa: Record<string, { curso: number; direto: number }> = {};
  for (const e of eventos) {
    if (e.event_name !== "course_click" && e.event_name !== "courses_direct_click") continue;
    const dia = diaDe(e.created_at);
    mapa[dia] ??= { curso: 0, direto: 0 };
    if (e.event_name === "course_click") mapa[dia].curso++;
    else mapa[dia].direto++;
  }
  const dias = Object.keys(mapa).sort();
  return { dias, curso: dias.map((d) => mapa[d].curso), direto: dias.map((d) => mapa[d].direto) };
}

export interface LinhaCursoFonte {
  categoria: string;
  cliquesCurso: number;
  cliquesDireto: number;
  total: number;
  maisClicado: string;
  taxaApos: number;
}
export function tabelaCursosFonte(d: Dados, eventos: Evento[]): LinhaCursoFonte[] {
  const catPorSessao: Record<string, string> = {};
  for (const s of d.sessoes) catPorSessao[s.session_id] = classificarOrigem(s);
  const grupos: Record<string, { categoria: string; curso: number; direto: number; resultado: Set<string>; cursos: Record<string, number> }> = {};
  for (const e of eventos) {
    if (e.event_name !== "course_click" && e.event_name !== "courses_direct_click" && e.event_name !== "result_view") continue;
    const cat = catPorSessao[e.session_id] || "Desconhecido";
    const g = (grupos[cat] ??= { categoria: cat, curso: 0, direto: 0, resultado: new Set(), cursos: {} });
    if (e.event_name === "course_click") {
      g.curso++;
      const c = e.metadata?.course_name || "—";
      g.cursos[c] = (g.cursos[c] || 0) + 1;
    }
    if (e.event_name === "courses_direct_click") g.direto++;
    if (e.event_name === "result_view") g.resultado.add(e.session_id);
  }
  return Object.values(grupos)
    .map((g) => {
      const entradas = Object.entries(g.cursos).sort((a, b) => b[1] - a[1]);
      return {
        categoria: g.categoria,
        cliquesCurso: g.curso,
        cliquesDireto: g.direto,
        total: g.curso + g.direto,
        maisClicado: entradas.length ? entradas[0][0] : "—",
        taxaApos: pct(g.curso, g.resultado.size),
      };
    })
    .sort((a, b) => b.total - a.total);
}

// ── Funil por canal ────────────────────────────────────────────────────────
export const ETAPAS_CANAL = [
  { evento: "landing_view", rotulo: "Visitantes" },
  { evento: "quiz_start", rotulo: "Quiz iniciado" },
  { evento: "quiz_submit", rotulo: "Quiz completo" },
  { evento: "lead_form_view", rotulo: "Formulário" },
  { evento: "lead_form_submit", rotulo: "Lead" },
  { evento: "result_view", rotulo: "Resultado" },
  { evento: "course_click", rotulo: "Clique em curso" },
] as const;

export function dadosCanal(d: Dados, f: Faixa) {
  const sessoes = sessoesNoPeriodo(
    d.sessoes.map((s) => ({ ...s, categoria: classificarOrigem(s) })),
    f,
  );
  const { eventos } = dasSessoes(d, new Set(sessoes.map((s) => s.session_id)), f);
  return { sessoes, eventos };
}

export function funilPorCanal(data: { sessoes: SessaoCat[]; eventos: Evento[] }): { nome: string; contagens: number[] }[] {
  const catPorSessao: Record<string, string> = {};
  for (const s of data.sessoes) catPorSessao[s.session_id] = s.categoria;
  const canais: Record<string, Record<string, Set<string>>> = {};
  for (const s of data.sessoes) {
    canais[s.categoria] ??= {};
    for (const et of ETAPAS_CANAL) canais[s.categoria][et.evento] ??= new Set();
  }
  for (const e of data.eventos) {
    const cat = catPorSessao[e.session_id];
    if (!cat || !canais[cat]) continue;
    const et = ETAPAS_CANAL.find((x) => x.evento === e.event_name);
    if (et) canais[cat][et.evento].add(e.session_id);
  }
  return Object.entries(canais)
    .map(([nome, etapas]) => ({ nome, contagens: ETAPAS_CANAL.map((x) => etapas[x.evento]?.size || 0) }))
    .sort((a, b) => b.contagens[0] - a.contagens[0]);
}

// ── Status comercial ───────────────────────────────────────────────────────
export const STATUS = ["ganho", "perdido", "novo", "sem_match"] as const;
export type Status = (typeof STATUS)[number];
export const ROTULO_STATUS: Record<Status, string> = { ganho: "Ganho", perdido: "Perdido", novo: "Novo", sem_match: "Sem match" };

const PASSOS = ["landing_view", "quiz_start", "quiz_submit", "lead_form_view", "lead_form_submit", "result_view", "course_click"] as const;
const ROTULO_PASSO: Record<(typeof PASSOS)[number], string> = {
  landing_view: "Landing",
  quiz_start: "Quiz início",
  quiz_submit: "Quiz completo",
  lead_form_view: "Formulário",
  lead_form_submit: "Lead enviado",
  result_view: "Resultado",
  course_click: "Clique em curso",
};

export interface LeadStatus {
  data: string;
  telefone: string;
  nome: string;
  fonteUtm: string;
  meioUtm: string;
  fonte: string;
  /** Um dos quatro de `STATUS`; qualquer outro texto vindo da planilha de campanhas fica como veio. */
  status: string;
  caminho: string[];
}

export function dadosStatus(d: Dados, f: Faixa): LeadStatus[] {
  const leads = leadsReais(d, f);
  const indice: Record<string, Campanha> = {};
  for (const c of d.campanhas) {
    const tel = normalizarTelefone(c.telefone);
    if (!tel) continue;
    if (!indice[tel] || new Date(c.data_criacao as string) > new Date(indice[tel].data_criacao as string)) indice[tel] = c;
  }
  const sessaoPorId: Record<string, Sessao> = {};
  for (const s of d.sessoes) sessaoPorId[s.session_id] = s;
  const eventosPorSessao: Record<string, Set<string>> = {};
  for (const e of d.eventos) (eventosPorSessao[e.session_id] ??= new Set()).add(e.event_name);

  return leads.map((l) => {
    const tel = normalizarTelefone(l.phone);
    const achou = indice[tel];
    const sessao = sessaoPorId[l.session_id ?? ""];
    const nomes = eventosPorSessao[l.session_id ?? ""] ?? new Set<string>();
    return {
      data: diaDe(l.created_at),
      telefone: tel,
      nome: l.name || "—",
      fonteUtm: sessao?.utm_source || "—",
      meioUtm: sessao?.utm_medium || "—",
      fonte: sessao ? classificarOrigem(sessao) : "Desconhecido",
      status: achou ? (achou.novo_ganho_perdido as string) : "sem_match",
      caminho: PASSOS.filter((p) => nomes.has(p)).map((p) => ROTULO_PASSO[p]),
    };
  });
}

export function contagemStatus(dados: LeadStatus[]): Record<Status, number> {
  const c: Record<Status, number> = { ganho: 0, perdido: 0, novo: 0, sem_match: 0 };
  for (const x of dados) if (x.status in c) c[x.status as Status]++;
  return c;
}

export function statusPorDia(dados: LeadStatus[]) {
  const dias: Record<string, Record<Status, number>> = {};
  for (const x of dados) {
    dias[x.data] ??= { ganho: 0, perdido: 0, novo: 0, sem_match: 0 };
    if (x.status in dias[x.data]) dias[x.data][x.status as Status]++;
  }
  const ordenados = Object.keys(dias).sort();
  return { dias: ordenados, dados: dias };
}

export interface CaminhoStatus {
  status: Status;
  caminho: string[];
  total: number;
  taxa: number;
}
/** Até cinco caminhos mais comuns por status (o texto "Sem caminho" quando o lead não tem nenhum evento). */
export function caminhosPorStatus(dados: LeadStatus[]): { status: Status; linhas: CaminhoStatus[] }[] {
  const por: Record<string, Record<string, number>> = {};
  for (const x of dados) {
    por[x.status] ??= {};
    const k = x.caminho.join(" → ") || "Sem caminho";
    por[x.status][k] = (por[x.status][k] || 0) + 1;
  }
  const saida: { status: Status; linhas: CaminhoStatus[] }[] = [];
  for (const status of STATUS) {
    const caminhos = por[status] ?? {};
    const total = Object.values(caminhos).reduce((s, v) => s + v, 0);
    const linhas = Object.entries(caminhos)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 5)
      .map(([c, n]) => ({ status, caminho: c.split(" → "), total: n, taxa: pct(n, total) }));
    if (linhas.length) saida.push({ status, linhas });
  }
  return saida;
}

/** (11) 91234-5678 pela mesma expressão da antiga (só troca o primeiro trecho de 11 dígitos). */
export const telefoneStatus = (tel: string) => (tel ? tel.replace(/(\d{2})(\d{5})(\d{4})/, "($1) $2-$3") : "—");

// ── Período ────────────────────────────────────────────────────────────────
export type PresetId = "all" | "today" | "yesterday" | "7d" | "15d" | "30d" | "thismonth" | "lastmonth" | "custom";
export const PRESETS: { id: PresetId; rotulo: string }[] = [
  { id: "all", rotulo: "Tudo" },
  { id: "today", rotulo: "Hoje" },
  { id: "yesterday", rotulo: "Ontem" },
  { id: "7d", rotulo: "Últimos 7 dias" },
  { id: "15d", rotulo: "Últimos 15 dias" },
  { id: "30d", rotulo: "Últimos 30 dias" },
  { id: "thismonth", rotulo: "Este mês" },
  { id: "lastmonth", rotulo: "Mês passado" },
  { id: "custom", rotulo: "Personalizado" },
];

export function faixaDoPreset(id: PresetId, incluirHoje: boolean, agora: Date = new Date()): Faixa {
  const fimHoje = new Date(agora.getFullYear(), agora.getMonth(), agora.getDate(), 23, 59, 59, 999);
  const iniHoje = new Date(agora.getFullYear(), agora.getMonth(), agora.getDate());
  const fimOntem = new Date(iniHoje.getTime() - 1);
  const iniOntem = new Date(fimOntem.getFullYear(), fimOntem.getMonth(), fimOntem.getDate());
  const fim = incluirHoje ? fimHoje : fimOntem;
  const recuar = (dias: number) => {
    const s = new Date(iniHoje);
    s.setDate(s.getDate() - dias);
    return s;
  };
  switch (id) {
    case "all":
      return { inicio: null, fim: null };
    case "today":
      return { inicio: iniHoje, fim: fimHoje };
    case "yesterday":
      return { inicio: iniOntem, fim: fimOntem };
    case "7d":
      return { inicio: recuar(6), fim };
    case "15d":
      return { inicio: recuar(14), fim };
    case "30d":
      return { inicio: recuar(29), fim };
    case "thismonth":
      return { inicio: new Date(agora.getFullYear(), agora.getMonth(), 1), fim };
    case "lastmonth":
      return { inicio: new Date(agora.getFullYear(), agora.getMonth() - 1, 1), fim: new Date(agora.getFullYear(), agora.getMonth(), 0, 23, 59, 59, 999) };
    default:
      return { inicio: null, fim: null };
  }
}

export function rotuloPeriodo(id: PresetId, incluirHoje: boolean, inicio: Date | null, fim: Date | null): string {
  if (id === "custom") {
    if (inicio && fim) {
      const f = (d: Date) => d.toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" });
      return `${f(inicio)} – ${f(fim)}`;
    }
    return "Personalizado";
  }
  const p = PRESETS.find((x) => x.id === id);
  if (!p) return "Tudo";
  const sufixo = id === "7d" || id === "15d" || id === "30d" || id === "thismonth" ? (incluirHoje ? ", até hoje" : ", sem hoje") : "";
  return p.rotulo + sufixo;
}

/** Precisa buscar de novo no servidor? Só quando o novo início é mais antigo do que o já carregado (ou vira "Tudo"). */
export function precisaRecarregar(novoInicio: Date | null, carregadoDesde: Date | null | undefined): boolean {
  if (carregadoDesde === undefined) return false;
  return (novoInicio === null && carregadoDesde !== null) || (novoInicio !== null && carregadoDesde !== null && novoInicio < carregadoDesde);
}
