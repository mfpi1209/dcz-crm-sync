import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { urlLeitura } from "./Vocacional";
import {
  type Dados,
  calcKpis,
  caminhosPorStatus,
  classificarOrigem,
  dadosFunil,
  dadosStatus,
  faixaDoPreset,
  kpisCursos,
  kpisLeads,
  kpisQuiz,
  leadsReais,
  normalizarTelefone,
  precisaRecarregar,
  rotuloPeriodo,
  telefoneStatus,
} from "./vocacional/calculo";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// chart.js não desenha no jsdom: um Chart falso guarda a configuração de cada gráfico.
const graficos = vi.hoisted(() => [] as { config: any; destruido: boolean }[]);
vi.mock("chart.js", () => {
  class Chart {
    static register() {}
    config: any;
    destruido = false;
    constructor(_ctx: unknown, config: any) {
      this.config = config;
      graficos.push(this);
    }
    destroy() {
      this.destruido = true;
    }
  }
  const nada = {};
  return {
    Chart,
    ArcElement: nada,
    BarController: nada,
    BarElement: nada,
    CategoryScale: nada,
    DoughnutController: nada,
    Filler: nada,
    Legend: nada,
    LinearScale: nada,
    LineController: nada,
    LineElement: nada,
    PointElement: nada,
    Tooltip: nada,
  };
});

// Datas relativas a hoje (ao meio-dia UTC), para ficarem dentro do período padrão (15 dias).
const dia = (atras: number) => new Date(Date.now() - atras * 86400000).toISOString().substring(0, 10);
const D1 = dia(1);
const D2 = dia(2);
const em = (d: string, hora = "12:00:00") => `${d}T${hora}+00:00`;

const ev = (sid: string, nome: string, d: string, metadata?: Record<string, unknown>) => ({ session_id: sid, event_name: nome, created_at: em(d), metadata: metadata ?? null });

// S1 Google, S2 Meta (mesmo telefone do S1), S3 direto, S4 TikTok com lead sem campanha.
const SESSOES = [
  { session_id: "S1", created_at: em(D1), utm_source: "google", utm_medium: "cpc", utm_campaign: "camp1", gclid: "x" },
  { session_id: "S2", created_at: em(D1), utm_source: "meta", utm_medium: "social", utm_campaign: "camp1", fbclid: "y" },
  { session_id: "S3", created_at: em(D2) },
  { session_id: "S4", created_at: em(D2), utm_source: "tiktok", utm_campaign: "camp2" },
];
const EVENTOS = [
  ev("S1", "landing_view", D1),
  ev("S1", "quiz_start", D1),
  ev("S1", "word_selected", D1, { word: "Arte" }),
  ev("S1", "word_selected", D1, { word: "Saúde" }),
  ev("S1", "quiz_submit", D1, { total_words: 2 }),
  ev("S1", "lead_form_view", D1),
  ev("S1", "lead_form_submit", D1),
  ev("S1", "result_view", D1),
  ev("S1", "course_click", D1, { origin: "result", course_name: "Psicologia" }),
  ev("S2", "landing_view", D1),
  ev("S2", "quiz_start", D1),
  ev("S2", "word_selected", D1, { word: "Arte" }),
  ev("S2", "word_unselected", D1, { word: "Arte" }),
  ev("S2", "quiz_submit", D1, { words: [1, 2, 3] }),
  ev("S2", "lead_form_view", D1),
  ev("S2", "lead_form_submit", D1),
  ev("S2", "result_view", D1),
  ev("S2", "course_click", D1, { origin: "result", course_name: "Direito" }),
  ev("S3", "landing_view", D2),
  ev("S3", "quiz_start", D2),
  ev("S3", "courses_direct_click", D2),
  ev("S4", "landing_view", D2),
  ev("S4", "lead_form_submit", D2),
];
const LEADS = [
  { session_id: "S1", created_at: em(D1), phone: "(11) 91234-5678", name: "Ana", quiz_profile: "Criativo", recommended_course: "Psicologia" },
  { session_id: "S2", created_at: em(D1, "13:00:00"), phone: "+55 11 91234-5678", name: "Bia", quiz_profile: "Analítico", recommended_course: "Direito" },
  { session_id: "S3", created_at: em(D2), phone: "11955550000", name: "Sem envio" }, // sem lead_form_submit: não conta
  { session_id: "S4", created_at: em(D2), phone: "1133334444", name: "Caio" },
];
// Mesmo telefone duas vezes: vale a mais recente (ganho).
const CAMPANHAS = [
  { telefone: "11912345678", data_criacao: "2026-10-01", novo_ganho_perdido: "perdido" },
  { telefone: "(11) 91234-5678", data_criacao: "2026-11-01", novo_ganho_perdido: "ganho" },
];
const BASE: Dados = { sessoes: SESSOES, eventos: EVENTOS, leads: LEADS, campanhas: CAMPANHAS };
const TUDO = { inicio: null, fim: null };

describe("contas", () => {
  it("normaliza telefone: tira o 55 e põe o nono dígito", () => {
    expect(normalizarTelefone("+55 (11) 91234-5678")).toBe("11912345678");
    expect(normalizarTelefone("1133334444")).toBe("11933334444");
    expect(normalizarTelefone(null)).toBe("");
  });
  it("classifica a origem: gclid, fbclid, utm_source e direto", () => {
    expect(classificarOrigem({ session_id: "a", created_at: "", gclid: "1" })).toBe("Google Ads");
    expect(classificarOrigem({ session_id: "a", created_at: "", fbclid: "1" })).toBe("Meta Ads");
    expect(classificarOrigem({ session_id: "a", created_at: "", utm_source: "Instagram" })).toBe("Meta Ads");
    expect(classificarOrigem({ session_id: "a", created_at: "", utm_source: "tiktok" })).toBe("tiktok");
    expect(classificarOrigem({ session_id: "a", created_at: "" })).toBe("Direto / Orgânico");
  });
  it("KPIs do funil: telefones únicos, duplicados e a taxa de lead sobre os visitantes", () => {
    const k = calcKpis(dadosFunil(BASE, TUDO, "", ""));
    expect(k).toMatchObject({ landing: 4, quiz_start: 3, quiz_submit: 2, leads: 2, leads_dup: 1, lead_rate: "50,0%", result_view: 2, course_click: 2, direct_click: 1 });
  });
  it("filtro de fonte e de campanha usa o utm exato", () => {
    expect(calcKpis(dadosFunil(BASE, TUDO, "google", "")).landing).toBe(1);
    expect(calcKpis(dadosFunil(BASE, TUDO, "", "camp1")).landing).toBe(2);
    expect(calcKpis(dadosFunil(BASE, TUDO, "tiktok", "camp1")).landing).toBe(0);
  });
  it("quiz: seleções, média (total_words ou tamanho de words) e abandono", () => {
    expect(kpisQuiz(EVENTOS)).toEqual({ selecoes: 3, media: "2.5", completos: 2, abandono: (1 / 3) * 100 });
  });
  it("leads reais: só quem enviou o formulário, um por sessão", () => {
    expect(leadsReais(BASE, TUDO).map((l) => l.name)).toEqual(["Ana", "Bia", "Caio"]);
    const dobrado = { ...BASE, leads: [...LEADS, { ...LEADS[0], name: "Ana de novo" }] };
    expect(leadsReais(dobrado, TUDO).map((l) => l.name)).toEqual(["Ana", "Bia", "Caio"]);
    expect(kpisLeads(leadsReais(BASE, TUDO), D1)).toEqual({ total: 3, hoje: 2, perfis: 2, cursos: 2 });
  });
  it("cursos: cliques, curso mais clicado e taxas", () => {
    const k = kpisCursos(EVENTOS);
    expect(k).toMatchObject({ cliques: 2, diretos: 1, maisClicado: "Psicologia", taxaApos: 100, taxaDireto: 25 });
  });
  it("status: telefone na planilha mais recente, sem casamento vira sem_match, caminho na ordem do funil", () => {
    const d = dadosStatus(BASE, TUDO);
    expect(d.map((x) => [x.nome, x.status])).toEqual([["Ana", "ganho"], ["Bia", "ganho"], ["Caio", "sem_match"]]);
    expect(d[0].caminho).toEqual(["Landing", "Quiz início", "Quiz completo", "Formulário", "Lead enviado", "Resultado", "Clique em curso"]);
    expect(d[2].caminho).toEqual(["Landing", "Lead enviado"]);
    const c = caminhosPorStatus(d);
    expect(c.map((g) => [g.status, g.linhas.map((l) => [l.total, l.taxa])])).toEqual([["ganho", [[2, 100]]], ["sem_match", [[1, 100]]]]);
    expect(telefoneStatus("11912345678")).toBe("(11) 91234-5678");
    expect(telefoneStatus("")).toBe("—");
  });
  it("período: atalhos e rótulo; só recarrega quando o início fica mais antigo", () => {
    const agora = new Date(2026, 11, 2, 15, 0, 0);
    const f15 = faixaDoPreset("15d", true, agora);
    expect(f15.inicio).toEqual(new Date(2026, 10, 18));
    expect(f15.fim).toEqual(new Date(2026, 11, 2, 23, 59, 59, 999));
    expect(faixaDoPreset("7d", false, agora).fim).toEqual(new Date(2026, 11, 1, 23, 59, 59, 999));
    expect(faixaDoPreset("lastmonth", true, agora)).toEqual({ inicio: new Date(2026, 10, 1), fim: new Date(2026, 10, 30, 23, 59, 59, 999) });
    expect(faixaDoPreset("all", true, agora)).toEqual({ inicio: null, fim: null });
    expect(rotuloPeriodo("15d", true, null, null)).toBe("Últimos 15 dias, até hoje");
    expect(rotuloPeriodo("30d", false, null, null)).toBe("Últimos 30 dias, sem hoje");
    const desde = new Date(2026, 10, 18);
    expect(precisaRecarregar(new Date(2026, 10, 20), desde)).toBe(false);
    expect(precisaRecarregar(new Date(2026, 10, 1), desde)).toBe(true);
    expect(precisaRecarregar(null, desde)).toBe(true);
    expect(precisaRecarregar(null, null)).toBe(false);
  });
});

const VOC = "/api/vocacional/pagina?";

interface Opcoes {
  quiz?: (c: Chamada) => Response | undefined;
  dados?: Partial<Dados>;
}
function tela(o: Opcoes = {}) {
  const dados = { ...BASE, ...o.dados };
  return abrirTela("vocacional", (c) => {
    if (c.url.startsWith(VOC)) {
      const r = o.quiz?.(c);
      if (r) return r;
      if (c.url.includes("tabela=sessoes")) return json(dados.sessoes);
      if (c.url.includes("tabela=eventos")) return json(dados.eventos);
      if (c.url.includes("tabela=leads")) return json(dados.leads);
      if (c.url.includes("tabela=campanhas")) return json(dados.campanhas);
    }
    return undefined;
  });
}

const texto = (id: string) => document.querySelector(`[data-teste="${id}"]`)?.textContent ?? "";
const linhas = (id: string) => Array.from(document.querySelectorAll(`[data-teste="${id}"] tbody tr`)).map((tr) => Array.from(tr.querySelectorAll("td")).map((td) => td.textContent));
const kpi = (grade: string, rotulo: string) => texto(`${grade}:${rotulo}`);
const esperarCarga = async () => {
  await waitFor(() => expect(document.querySelector('[data-teste="kpis-funil"]')).not.toBeNull());
};
const abrirAba = async (nome: string) => {
  fireEvent.click(screen.getByRole("button", { name: nome }));
};

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Vocacional", () => {
  it("ao abrir, lê as quatro tabelas pelo servidor (quiz em fila e campanhas em paralelo, com o início do período), sem Supabase no navegador e sem gravar", async () => {
    const chamadas = tela();
    await esperarCarga();
    expect(chamadas.filter((c) => /supabase|^https?:/.test(c.url))).toEqual([]);
    const voc = chamadas.filter((c) => c.url.startsWith(VOC));
    const tabelas = voc.map((c) => /tabela=(\w+)/.exec(c.url)![1]);
    expect(tabelas.filter((t) => t !== "campanhas")).toEqual(["sessoes", "eventos", "leads"]);
    expect(voc.filter((c) => !c.url.includes("tabela=campanhas")).every((c) => c.url.includes("&desde=") && c.url.includes("offset=0"))).toBe(true);
    expect(voc.filter((c) => c.url.includes("tabela=campanhas")).map((c) => c.url)).toEqual([urlLeitura("campanhas", null, 0)]);
    expect(chamadas.filter((c) => c.metodo !== "GET")).toEqual([]);
    const desde = new Date("2026-11-20T03:00:00.000Z");
    expect(urlLeitura("leads", desde, 2000)).toBe("/api/vocacional/pagina?tabela=leads&offset=2000&desde=2026-11-20T03%3A00%3A00.000Z");
    expect(urlLeitura("campanhas", desde, 0)).toBe("/api/vocacional/pagina?tabela=campanhas&offset=0");
  });

  it("visão geral: KPIs, taxas, funil e tabela por fonte/campanha batem com as contas", async () => {
    tela();
    await esperarCarga();
    expect(kpi("kpis-funil", "Visitantes")).toBe("4");
    expect(kpi("kpis-funil", "Quiz iniciados")).toBe("3");
    expect(kpi("kpis-funil", "Quiz completos")).toBe("2");
    expect(kpi("kpis-funil", "Leads enviados")).toBe("2");
    expect(kpi("kpis-funil", "Taxa de lead")).toBe("50,0%");
    expect(kpi("kpis-funil", "Leads duplicados")).toBe("1");
    expect(texto("funil")).toContain("▼ -1 (75,0% de conversão)");
    expect(screen.getByText("Taxa de início do quiz").parentElement?.textContent).toContain("75,0%");
    expect(screen.getByText("3 de 4")).toBeTruthy();
    expect(linhas("tabela-campanhas")).toEqual([
      ["google", "camp1", "1", "1", "1", "1", "100,0%"],
      ["meta", "camp1", "1", "1", "1", "1", "100,0%"],
      ["Direto", "—", "1", "1", "0", "0", "0,0%"],
      ["tiktok", "camp2", "1", "0", "0", "1", "100,0%"],
    ]);
    // Gráfico de linhas: 6 séries por dia (UTC), com a legenda na cor do tema.
    const g = graficos.find((x) => x.config.type === "line")!;
    expect(g.config.data.labels).toEqual([D2, D1].map((d) => d.substring(8, 10) + "/" + d.substring(5, 7)));
    expect(g.config.data.datasets.map((s: any) => s.label)).toEqual(["Visitantes", "Quiz iniciado", "Quiz completo", "Lead", "Resultado", "Clique em curso"]);
    expect(g.config.data.datasets[0].data).toEqual([2, 2]);
    expect(g.config.data.datasets[3].data).toEqual([1, 2]);
    expect(g.config.options.plugins.legend.labels).toHaveProperty("color");
  });

  it("filtros de fonte e de campanha refazem os números sem buscar de novo", async () => {
    const chamadas = tela();
    await esperarCarga();
    const antes = chamadas.length;
    fireEvent.change(screen.getByLabelText("Fonte"), { target: { value: "google" } });
    expect(kpi("kpis-funil", "Visitantes")).toBe("1");
    fireEvent.change(screen.getByLabelText("Campanha"), { target: { value: "camp2" } });
    expect(kpi("kpis-funil", "Visitantes")).toBe("0");
    fireEvent.change(screen.getByLabelText("Fonte"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Campanha"), { target: { value: "" } });
    expect(kpi("kpis-funil", "Visitantes")).toBe("4");
    expect(chamadas.length).toBe(antes);
    // As opções vêm das sessões carregadas, sem repetir.
    expect(within(screen.getByLabelText("Fonte")).getAllByRole("option").map((o) => o.textContent)).toEqual(["Todas as fontes", "google", "meta", "tiktok"]);
  });

  it("tráfego: categorias, tabela e filtro por categoria", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Análise de tráfego");
    expect(kpi("kpis-trafego", "Fontes ativas")).toBe("4");
    expect(linhas("tabela-trafego").map((r) => r.slice(0, 5))).toEqual([
      ["Google Ads", "google", "cpc", "camp1", "1"],
      ["Meta Ads", "meta", "social", "camp1", "1"],
      ["Direto / Orgânico", "—", "—", "—", "1"],
      ["tiktok", "tiktok", "—", "camp2", "1"],
    ]);
    const barras = graficos.find((x) => x.config.type === "bar")!;
    expect(barras.config.options.indexAxis).toBe("y");
    expect(barras.config.data.datasets.map((s: any) => s.label)).toEqual(["Sessões", "Leads", "Quiz iniciados"]);
    expect(barras.config.data.datasets[1].data).toEqual([1, 1, 0, 1]);
    fireEvent.change(screen.getByLabelText("Categoria"), { target: { value: "Meta Ads" } });
    expect(kpi("kpis-trafego", "Fontes ativas")).toBe("1");
    expect(linhas("tabela-trafego")).toHaveLength(1);
  });

  it("quiz: KPIs, rankings de palavras, distribuição e tabela por fonte", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Comportamento no quiz");
    expect(kpi("kpis-quiz", "Seleções de palavras")).toBe("3");
    expect(kpi("kpis-quiz", "Média de palavras por sessão")).toBe("2.5");
    expect(kpi("kpis-quiz", "Taxa de abandono do quiz")).toBe("33,3%");
    const barras = graficos.filter((x) => x.config.type === "bar");
    expect(barras[0].config.data.labels).toEqual(["Arte", "Saúde"]);
    expect(barras[0].config.data.datasets[0].data).toEqual([2, 1]);
    expect(barras[1].config.data.labels).toEqual(["Arte"]);
    expect(barras[2].config.data.labels).toEqual(["2 palavras", "3 palavras"]);
    expect(linhas("tabela-quiz-fonte").map((r) => r.slice(1))).toEqual([
      ["1", "1", "0", "0,0%", "2.0", "2"],
      ["1", "1", "0", "0,0%", "3.0", "1"],
      ["1", "0", "1", "100,0%", "—", "0"],
    ]);
  });

  it("leads: KPIs, gráficos e lista (só quem enviou o formulário, mais recente primeiro)", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Conversão de leads");
    expect(kpi("kpis-leads", "Total de leads")).toBe("3");
    expect(kpi("kpis-leads", "Perfis diferentes")).toBe("2");
    const rosca = graficos.find((x) => x.config.type === "doughnut")!;
    expect(rosca.config.data.labels).toEqual(["Criativo", "Analítico", "Sem perfil"]);
    const lista = linhas("tabela-leads");
    expect(lista.map((r) => r.slice(1, 3))).toEqual([
      ["Bia", "+55 11 91234-5678"],
      ["Ana", "(11) 91234-5678"],
      ["Caio", "1133334444"],
    ]);
    expect(lista[2].slice(3, 5)).toEqual(["—", "—"]);
    expect(lista[0][5]).toBe("Meta Ads");
  });

  it("cursos: KPIs, ranking, origem dos cliques e tabela por fonte", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Interesse em cursos");
    expect(kpi("kpis-cursos", "Cliques em curso")).toBe("2");
    expect(kpi("kpis-cursos", "Cliques direto (sem quiz)")).toBe("1");
    expect(kpi("kpis-cursos", "Curso mais clicado")).toBe("Psicologia");
    expect(kpi("kpis-cursos", "Taxa de clique após resultado")).toBe("100,0%");
    expect(kpi("kpis-cursos", "Taxa de clique direto")).toBe("25,0%");
    const origem = graficos.filter((x) => x.config.type === "bar")[1];
    expect(origem.config.data.labels).toEqual(["Psicologia", "Direito", "Direto (sem quiz)"]);
    expect(origem.config.data.datasets.map((s: any) => s.data)).toEqual([[1, 1, 0], [0, 0, 1]]);
    expect(linhas("tabela-cursos-fonte").map((r) => r.slice(1))).toEqual([
      ["1", "0", "1", "Psicologia", "100,0%"],
      ["1", "0", "1", "Direito", "100,0%"],
      ["0", "1", "1", "—", "0,0%"],
    ]);
  });

  it("funil por canal: mapa de calor, taxas entre etapas e barras empilhadas por etapa", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Funil por canal");
    const mapa = linhas("mapa-canal");
    expect(mapa).toHaveLength(4);
    expect(mapa[0][0]).toBe("Google Ads");
    expect(mapa[0].slice(1)).toEqual(["1—", "1100,0%", "1100,0%", "1100,0%", "1100,0%", "1100,0%", "1100,0%"]);
    const taxas = linhas("taxas-canal");
    expect(taxas[0].slice(1)).toEqual(["100,0%", "100,0%", "100,0%", "100,0%", "100,0%", "100,0%"]);
    expect(taxas[2].slice(1)).toEqual(["100,0%", "0,0%", "—", "—", "—", "—"]);
    const g = graficos.find((x) => x.config.type === "bar")!;
    expect(g.config.data.datasets).toHaveLength(7);
    expect(g.config.data.labels).toEqual(["Google Ads", "Meta Ads", "Direto / Orgânico", "tiktok"]);
  });

  it("status comercial: KPIs, rosca, caminhos e detalhamento com telefone formatado", async () => {
    tela();
    await esperarCarga();
    await abrirAba("Status comercial");
    expect(kpi("kpis-status", "Leads comparados")).toBe("3");
    expect(kpi("kpis-status", "Ganhos")).toBe("2");
    expect(kpi("kpis-status", "Sem match")).toBe("1");
    const rosca = graficos.find((x) => x.config.type === "doughnut")!;
    expect(rosca.config.data.labels).toEqual(["Ganho", "Sem match"]);
    expect(rosca.config.data.datasets[0].data).toEqual([2, 1]);
    const dica = rosca.config.options.plugins.tooltip.callbacks.label({ dataset: { data: [2, 1] }, raw: 2, label: "Ganho" });
    expect(dica).toBe(" Ganho: 2 (66,7%)");
    expect(linhas("tabela-status").map((r) => [r[1], r[2], r[5]])).toEqual([
      ["(11) 91234-5678", "Ana", "Ganho"],
      ["(11) 91234-5678", "Bia", "Ganho"],
      ["(11) 93333-4444", "Caio", "Sem match"],
    ]);
    expect(linhas("tabela-caminhos")[0][0]).toBe("Ganho");
  });

  it("período: um início mais recente só filtra; um mais antigo (ou Tudo) lê de novo, por clique em Aplicar", async () => {
    const chamadas = tela();
    await esperarCarga();
    const supa = () => chamadas.filter((c) => c.url.startsWith(VOC)).length;
    expect(supa()).toBe(4);
    // Hoje: início mais novo que o carregado, sem nova leitura; os dados de ontem saem.
    fireEvent.click(screen.getByRole("button", { name: /Últimos 15 dias, até hoje/ }));
    fireEvent.change(screen.getByLabelText("Atalho"), { target: { value: "today" } });
    expect(supa()).toBe(4); // escolher não lê
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect(supa()).toBe(4);
    expect(document.querySelector('[data-teste="periodo-rotulo"]')?.textContent).toBe("Hoje");
    expect(kpi("kpis-funil", "Visitantes")).toBe("0");
    // Tudo: lê de novo as quatro tabelas, desta vez sem filtro de data.
    fireEvent.click(screen.getByRole("button", { name: /Hoje/ }));
    fireEvent.change(screen.getByLabelText("Atalho"), { target: { value: "all" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(supa()).toBe(8));
    const novas = chamadas.filter((c) => c.url.startsWith(VOC)).slice(4);
    expect(novas.filter((c) => !c.url.includes("tabela=campanhas")).every((c) => !c.url.includes("desde="))).toBe(true);
    await waitFor(() => expect(kpi("kpis-funil", "Visitantes")).toBe("4"));
  });

  it("Cancelar não muda o período", async () => {
    const chamadas = tela();
    await esperarCarga();
    fireEvent.click(screen.getByRole("button", { name: /Últimos 15 dias, até hoje/ }));
    fireEvent.change(screen.getByLabelText("Atalho"), { target: { value: "all" } });
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect(document.querySelector('[data-teste="periodo-rotulo"]')?.textContent).toBe("Últimos 15 dias, até hoje");
    expect(chamadas.filter((c) => c.url.startsWith(VOC))).toHaveLength(4);
  });

  it("Atualizar refaz as quatro leituras", async () => {
    const chamadas = tela();
    await esperarCarga();
    fireEvent.click(await screen.findByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(chamadas.filter((c) => c.url.startsWith(VOC))).toHaveLength(8));
  });

  it("mais de 1000 linhas: pede a página seguinte com offset", async () => {
    const muitas = Array.from({ length: 1000 }, (_, i) => ({ session_id: `M${i}`, created_at: em(D1) }));
    const chamadas = tela({
      quiz: (c) => {
        if (c.url.includes("tabela=sessoes")) return json(c.url.includes("offset=1000") ? SESSOES : muitas);
        return undefined;
      },
    });
    await esperarCarga();
    const pedidos = chamadas.filter((c) => c.url.includes("tabela=sessoes"));
    expect(pedidos.map((c) => /offset=(\d+)/.exec(c.url)![1])).toEqual(["0", "1000"]);
    expect(kpi("kpis-funil", "Visitantes")).toBe("4");
  });

  it("servidor ocupado (429): espera e pede a mesma página de novo, sem mostrar erro", async () => {
    let ocupado = 2;
    const chamadas = tela({ quiz: (c) => (c.url.includes("tabela=leads") && ocupado-- > 0 ? json({ error: "Vocacional ocupado, tentando de novo" }, 429) : undefined) });
    await waitFor(() => expect(document.querySelector('[data-teste="kpis-funil"]')).not.toBeNull(), { timeout: 6000 });
    expect(chamadas.filter((c) => c.url.includes("tabela=leads")).map((c) => /offset=(\d+)/.exec(c.url)![1])).toEqual(["0", "0", "0"]);
    expect(screen.queryByRole("alert")).toBeNull();
    expect(kpi("kpis-funil", "Visitantes")).toBe("4");
  }, 10000);

  it("erro numa leitura aparece na tela, com a mensagem do servidor", async () => {
    tela({ quiz: (c) => (c.url.includes("tabela=eventos") ? json({ error: "Erro ao buscar vocacional_events: 500" }, 502) : undefined) });
    const aviso = await screen.findByRole("alert");
    expect(aviso.textContent).toContain("Erro ao carregar dados");
    expect(aviso.textContent).toContain("Erro ao buscar vocacional_events: 500");
    expect(document.querySelector('[data-teste="kpis-funil"]')).toBeNull();
  });

  it("nada é escrito como HTML: texto vindo do quiz aparece como texto", async () => {
    tela({ dados: { sessoes: [{ ...SESSOES[0], utm_campaign: "<img src=x onerror=alert(1)>" }, ...SESSOES.slice(1)] } });
    await esperarCarga();
    expect(document.querySelector("img[src='x']")).toBeNull();
    expect(screen.getAllByText("<img src=x onerror=alert(1)>").length).toBeGreaterThan(0);
  });
});
