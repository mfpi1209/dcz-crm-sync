import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GRUPOS_DO_MENU } from "../menu";
import { type Chamada, abrirTela, json } from "../testeTela";
import { TITULOS } from "../titulos";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// chart.js não desenha no jsdom: um Chart falso guarda a configuração de cada gráfico.
const graficos = vi.hoisted(() => [] as { config: any }[]);
vi.mock("chart.js", () => {
  class Chart {
    static register() {}
    config: any;
    constructor(_ctx: unknown, config: any) {
      this.config = config;
      graficos.push(this);
    }
    destroy() {}
  }
  const nada = {};
  return {
    Chart, ArcElement: nada, DoughnutController: nada, PieController: nada, Tooltip: nada, LineController: nada, LineElement: nada,
    PointElement: nada, CategoryScale: nada, LinearScale: nada, BarController: nada, BarElement: nada, Filler: nada,
  };
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  graficos.length = 0;
});

const serie = (h: number, a: number, b: number) => ({ hoje: [0, h], ontem: [0, a], "semana_-1": [0, b] });
const CURSOS = Object.fromEntries(Array.from({ length: 12 }, (_, i) => [`Curso ${String(i + 1).padStart(2, "0")}`, serie(20 - i, 10, 10)]));
const HOJE = {
  ok: true,
  por_hora: { hoje: [0, 2, 5], ontem: [0, 1, 4], "semana_-1": [1, 1, 3] },
  por_dia: [
    { dia: "2026-12-09", total: 9, por_origem: { google: 6, meta: 1, pendente: 2 } },
    { dia: "2026-12-10", total: 5, por_origem: { google: 3, meta: 2 } },
  ],
  por_origem: { google: serie(3, 2, 1), meta: serie(2, 2, 2) },
  por_curso: CURSOS,
  recebidos_por_atendente: [{ atendente: "Ana", recebidos: 5, tocados: null }, { atendente: "Bia", recebidos: 2, tocados: null }],
  fila: { disponivel: false, motivo: "primeiro contato não é entregue pelo Bwipo" },
  mediana_primeiro_contato: { disponivel: false, motivo: "primeiro contato não é entregue pelo Bwipo" },
  mes_anterior: { disponivel: true, dia: "2026-11-10", total: 4 },
  evolucao: Array.from({ length: 70 }, (_, i) => {
    const d = new Date(Date.UTC(2026, 9, 1 + i));
    return { dia: d.toISOString().slice(0, 10), leads: 10 + (i % 7), matriculas: i % 3 };
  }),
};
const FUNIL = {
  ok: true,
  etapas: [
    { etapa: "criado", total: 25, taxa_desde_anterior: null, disponivel: true },
    { etapa: "primeiro_contato", total: 0, taxa_desde_anterior: null, disponivel: false },
    { etapa: "atendimento", total: 0, taxa_desde_anterior: null, disponivel: false },
    { etapa: "matricula", total: 3, taxa_desde_anterior: 0.12, disponivel: true },
  ],
  mediana_dias_entre_etapas: { criado_para_matricula: 6.5 },
  leads_por_origem: { google: 40, meta: 10, organico: 5, outras: 8 },
  organico_detalhe: [{ fonte: "Indicação de consultor", leads: 4, matriculas: 1 }, { fonte: "(sem informação)", leads: 1, matriculas: 0 }],
  google_detalhe: [{ fonte: "Cruzeiro EAD", leads: 30, matriculas: 2 }, { fonte: "Eduit", leads: 10, matriculas: 0 }],
  outras_detalhe: [{ fonte: "chatgpt.com", site: "Cruzeiro EAD", leads: 6, matriculas: 1 }, { fonte: "utm_medium: cpc", site: "(sem site)", leads: 2, matriculas: 0 }],
  atribuicao: {
    total: 4,
    por_origem: [
      { origem: "google", matriculas: 2, participacao: 0.5, primeiro_toque: 2 },
      { origem: "meta", matriculas: 1, participacao: 0.25, primeiro_toque: 0 },
      { origem: "pendente", matriculas: 1, participacao: 0.25, primeiro_toque: 0 },
      { origem: "organico", matriculas: 0, participacao: 0, primeiro_toque: 1 },
      { origem: "outras", matriculas: 1, participacao: 0.25, primeiro_toque: 0 },
    ],
    canais: { "1": 2, "2": 0, "3+": 1, sem_origem: 1 },
    caminhos: [{ caminho: ["organico", "google", "meta"], matriculas: 1 }],
  },
  motivos_perda: [
    { etapa: "Novo", origem: "google", motivo: "Sem interesse", total: 4 },
    { etapa: "Contato", origem: "meta", motivo: "Sem interesse", total: 2 },
    { etapa: "Novo", origem: "meta", motivo: "Preço", total: 3 },
  ],
  semanas: {
    maduras: [{ semana: "2026-11-23", leads: 20, matriculas: 2, taxa: 0.1 }],
    maturando: [{ semana: "2026-12-07", leads: 5, matriculas: 1, taxa: 0.2 }],
  },
};
const it_ = (chave: string, leads: number, matriculas: number, matLeads = 0) => ({
  chave,
  maduras: { leads, matriculas, taxa: leads ? matriculas / leads : null },
  maturando: { leads: matLeads, matriculas: 0, taxa: null },
});
const MIDIA = {
  ok: true,
  google: { por_campanha: [{ ...it_("camp-a", 100, 2, 7), site: "Cruzeiro EAD", sites: 2 }, { ...it_("camp-b", 50, 9), site: null, sites: 0 }], por_curso: [], por_modalidade: [], por_site: [it_("cruzeirodosul.edu.br", 120, 10), it_("(sem site)", 30, 1)] },
  meta: { por_anuncio: [it_("ad-1", 10, 1)], por_conjunto: [it_("conj-1", 10, 1)], por_campanha: [it_("meta-c", 10, 1)], por_curso: [], por_modalidade: [] },
  whatsapp_site: { fonte: "leads_midia.ref", conversas_com_ref: 4, por_ref: [it_("site-home", 4, 1)], por_curso: [], por_modalidade: [] },
  por_canal: [it_("google", 900, 18, 50), it_("meta", 40, 4), it_("organico", 60, 3), it_("pendente", 0, 0)],
  periodo: { maduras_ini: "2026-10-01", maduras_fim: "2026-11-29", maturando_ini: "2026-11-30", maturando_fim: "2026-12-10", dias_maturacao: 10 },
};
const ACEITE = {
  ok: true,
  dia: "2026-12-08",
  itens: [
    { id: "google_vs_formularios", titulo: "Leads Google do dia x formulários do Google Ads", valor_painel: 105, valor_referencia: 100, diferenca_pct: 5, limite_pct: 10, ok: true, sql: "SELECT 1", fonte: "x", motivo: null },
    { id: "meta_vs_conversas", titulo: "Leads Meta do dia x conversas iniciadas no Meta", valor_painel: 40, valor_referencia: null, diferenca_pct: null, limite_pct: 15, ok: null, sql: "SELECT 2", fonte: "x", motivo: "fonte das conversas iniciadas no Meta ainda não confirmada" },
  ],
};

const RASTREIO = {
  ok: true,
  periodo: { ini: "2026-11-11", fim: "2026-12-10", dias: 30 },
  atualizado: { ultima_entrada: "2026-12-10T15:11:02+00:00", sincronizado_em: "2026-12-10T15:15:00+00:00" },
  kpis: { entradas: 100, pessoas: 80, recadastros: 20, novos: 80, rastreadas: 90, pct_rastreadas: 0.9, google: 88, pessoas_no_crm: 76, pct_no_crm: 0.95 },
  por_dia: [
    { dia: "2026-12-09", google: 50, meta: 1, outras: 0, organico: 5, recadastros: 10 },
    { dia: "2026-12-10", google: 38, meta: 0, outras: 1, organico: 5, recadastros: 10 },
  ],
  por_site: [
    { site: "Cruzeiro EAD", entradas: 80, pessoas: 65, recadastros: 15, google: 72, meta: 1, outras: 1, organico: 6, pct_rastreadas: 0.925, matriculas: 7 },
    { site: "Eduit", entradas: 20, pessoas: 15, recadastros: 5, google: 16, meta: 0, outras: 0, organico: 4, pct_rastreadas: 0.8, matriculas: 1 },
  ],
  atribuicao: {
    total: 10,
    por_canal: [
      { canal: "google", ultimo: 6, participacao: 0.6, primeiro: 4 },
      { canal: "meta", ultimo: 2, participacao: 0.2, primeiro: 1 },
      { canal: "organico", ultimo: 1, participacao: 0.1, primeiro: 4 },
      { canal: "sem_rastro", ultimo: 1, participacao: 0.1, primeiro: 0 },
    ],
    toques: { "1": 5, "2": 3, "3+": 1, sem_rastro: 1 },
    passou_site: 8,
    recadastrou: 3,
    caminhos: [{ caminho: ["organico", "google"], matriculas: 2 }],
  },
  cliques_whatsapp: {
    disponivel: true, desde: "2026-12-07T15:30:00+00:00", total: 40, conversaram: 12, pct_conversaram: 0.3,
    com_campanha: 30, pct_com_campanha: 0.75, ligado_a_matricula: false,
    por_canal: { google: 28, meta: 2, outras: 0, organico: 10 },
    por_dia: [{ dia: "2026-12-09", google: 20, meta: 1, outras: 0, organico: 5 }, { dia: "2026-12-10", google: 8, meta: 1, outras: 0, organico: 5 }],
    por_pagina: [{ pagina: "/grad-precos", cliques: 25, conversaram: 9 }, { pagina: "/", cliques: 15, conversaram: 3 }],
    por_campanha: [{ campanha: "s_grad_estetica_semi", canal: "google", cliques: 20, conversaram: 7 }],
    por_site: [{ site: "Cruzeiro EAD", cliques: 30, conversaram: 10 }],
  },
  tipo: "todos",
};

const INV = (gasto: number, gm: number, cl: number | null, cm: number | null) => ({
  gasto, gasto_maduras: gm, impressoes: 1000, cliques: 20, conversas: 5, leads_meta: 2, custo_lead: cl, custo_matricula: cm,
});
const HOJE_INV = {
  ...HOJE,
  evolucao: HOJE.evolucao.map((e, i) => ({ ...e, gasto_meta: 100 + i, leads_meta: 4 })),
  investimento_meta: { disponivel: true, dia: "2026-12-10", gasto: 180.5, gasto_ontem: 150, leads_meta: 10, conversas: 12, custo_lead: 18.05, atualizado_em: "2026-12-10T12:00:00-03:00" },
};
const MIDIA_INV = {
  ...MIDIA,
  meta: {
    ...MIDIA.meta,
    por_anuncio: [{ ...it_("120001", 10, 1), nome: "Vídeo ADM", investimento: INV(300, 200, 30, 200) },
      { ...it_("120009", 0, 0), nome: "Carrossel Pós", sem_lead: true, investimento: INV(50, 50, null, null) }],
    por_campanha: [{ ...it_("meta-c", 10, 1), investimento: INV(350, 250, 35, 250) }],
    investimento: { disponivel: true, ...INV(350, 250, 35, 250), leads_crm: 10, leads_crm_maduras: 10, matriculas_maduras: 1, atualizado_em: "2026-12-10T12:00:00-03:00" },
  },
};

function abrir(admin = true, hoje: object = HOJE, midia: object = MIDIA) {
  return abrirTela(
    "campanhas_midia",
    (c: Chamada) => {
      if (c.url.startsWith("/api/campanhas-midia/hoje")) return json(hoje);
      if (c.url.startsWith("/api/campanhas-midia/funil")) return json(FUNIL);
      if (c.url.startsWith("/api/campanhas-midia/midia")) return json(midia);
      if (c.url.startsWith("/api/campanhas-midia/aceite")) return json(ACEITE);
      if (c.url.startsWith("/api/campanhas-midia/rastreio")) return json(RASTREIO);
      return undefined;
    },
    admin,
  );
}

async function aba(nome: string) {
  fireEvent.click(await screen.findByRole("tab", { name: nome }));
}

describe("Campanhas (Hoje, Funil, Mídia, Rastreio, Cursos e atendentes, Conferência)", () => {
  it("o menu e o título se chamam Campanhas", () => {
    expect(TITULOS.campanhas_midia).toBe("Campanhas");
    expect(GRUPOS_DO_MENU.find((g) => g.nome === "meta")?.titulo).toBe("Campanhas");
  });

  it("Hoje: ontem com a variação dentro, leads no mês (D-30) e mês anterior", async () => {
    const chamadas = abrir();
    expect((await screen.findByTestId("hoje-total")).textContent).toBe("5");
    expect(chamadas.some((c) => c.url === "/api/campanhas-midia/hoje")).toBe(true);
    expect(screen.getByTestId("hoje-ontem").textContent).toBe("4");
    expect(screen.getByTestId("hoje-variacao").textContent).toContain("+25,0%");
    expect(screen.getByTestId("hoje-mes").textContent).toBe("14");
    expect(screen.getByTestId("hoje-mes-anterior").textContent).toBe("4");
    expect(screen.getByText(/mesmo dia, 10\/11/)).toBeTruthy();
    expect(screen.queryByText("Ano anterior")).toBeNull();
    expect(screen.queryByTestId("hoje-diferenca")).toBeNull();
  });

  it("Hoje: mês anterior antes do início dos dados fica indisponível, sem zero", async () => {
    abrirTela("campanhas_midia", (c: Chamada) =>
      c.url.startsWith("/api/campanhas-midia/hoje") ? json({ ...HOJE, mes_anterior: { disponivel: false, dia: "2026-09-10", motivo: "os leads começam em 01/10/2026" } }) : undefined);
    expect((await screen.findByTestId("hoje-mes-anterior")).textContent).toBe("—");
    expect(screen.getByText("os leads começam em 01/10/2026")).toBeTruthy();
  });


  it("Hoje: evolução por dia com leads e matrículas, atual × período anterior", async () => {
    abrir();
    await screen.findByTestId("evolucao");
    await waitFor(() => expect(graficos.filter((g) => g.config.type === "line")).toHaveLength(2));
    const [leads, mats] = graficos.filter((g) => g.config.type === "line");
    expect(leads.config.data.labels).toHaveLength(30);
    expect(leads.config.data.labels.at(-1)).toBe("09/12");
    expect(leads.config.data.datasets.map((d: any) => d.label)).toEqual(["Leads", "Leads (período anterior)"]);
    expect(leads.config.data.datasets[1].borderDash).toEqual([4, 4]);
    expect(mats.config.data.datasets[0].label).toBe("Matrículas");
    expect(screen.getByTestId("evolucao-total-leads").textContent).toBe(String(leads.config.data.datasets[0].data.reduce((a: number, b: number) => a + b, 0)));
    expect(screen.getByText(/Atualizado às/)).toBeTruthy();
  });

  it("Hoje: sem leads por dia, matrículas por origem, origens dos leads, cursos e atendentes", async () => {
    abrir();
    await screen.findByTestId("hoje-total");
    expect(screen.queryByTestId("hoje-por-dia")).toBeNull();
    expect(screen.queryByTestId("matriculas-origem")).toBeNull();
    expect(screen.queryByTestId("origens-legenda")).toBeNull();
    expect(screen.queryAllByTestId("curso-linha")).toHaveLength(0);
    expect(screen.queryByText("Leads recebidos por atendente")).toBeNull();
    expect(graficos.some((g) => g.config.type === "doughnut" || g.config.type === "bar")).toBe(false);
  });

  it("Hoje: conversão por canal e Google Ads por site (vindos da Mídia)", async () => {
    abrir();
    const canais = await screen.findAllByTestId("conversao-canais-linha");
    expect(canais.map((l) => within(l).getAllByRole("cell")[0].textContent)).toEqual(["Google Ads", "Orgânico", "Meta Ads"]);
    expect(within(canais[0]).getAllByRole("cell").map((c) => c.textContent)).toEqual(["Google Ads", "900", "18", "2,0%"]);
    expect(within(canais[2]).getAllByRole("cell")[3].textContent).toBe("10,0%");
    expect(within(screen.getByTestId("conversao-canais")).getByText("2,5%")).toBeTruthy();
    const sites = screen.getAllByTestId("google-sites-linha");
    expect(sites.map((l) => within(l).getAllByRole("cell").map((c) => c.textContent))).toEqual([
      ["cruzeirodosul.edu.br", "120", "10", "8,3%"],
      ["(sem site)", "30", "1", "3,3%"],
    ]);
  });

  it("Cursos e atendentes: cursos mostram 10 e o botão abre todos", async () => {
    abrir();
    await aba("Cursos e atendentes");
    expect(await screen.findAllByTestId("curso-linha")).toHaveLength(10);
    fireEvent.click(screen.getByRole("button", { name: "Ver todos (12)" }));
    expect(screen.getAllByTestId("curso-linha")).toHaveLength(12);
    expect(screen.getByText("Leads recebidos por atendente")).toBeTruthy();
  });

  it("Cursos e atendentes: indicador indisponível aparece discreto, com o motivo e sem zero", async () => {
    abrir();
    await aba("Cursos e atendentes");
    const fila = await screen.findByTestId("bloco-fila");
    expect(within(fila).getByText(/Indisponível/)).toBeTruthy();
    expect(within(fila).getByText(/não é entregue pelo Bwipo/)).toBeTruthy();
    expect(within(fila).queryByText("0")).toBeNull();
  });

  it("Funil: indicadores, etapa indisponível e semanas maturando separadas", async () => {
    abrir();
    await aba("Detalhamento");
    expect((await screen.findByTestId("funil-leads")).textContent).toBe("25");
    expect(screen.getByTestId("funil-matriculas").textContent).toBe("3");
    expect(screen.getByTestId("funil-taxa").textContent).toBe("12,0%");
    expect(screen.getByTestId("funil-mediana").textContent).toBe("6,5 dias");
    expect(screen.queryByTestId("etapa-primeiro_contato")).toBeNull();
    expect(screen.queryByText("Matrículas por canal que converteu")).toBeNull();
    expect(screen.getByText("Matrículas por canal")).toBeTruthy();
    expect(within(screen.getByTestId("semanas-maturando")).getByText("2026-12-07")).toBeTruthy();
    expect(within(screen.getByTestId("semanas-maduras")).getByText("2026-11-23")).toBeTruthy();
    expect(screen.getByText("Ainda maturando")).toBeTruthy();
  });

  it("Funil: motivos de perda somados por motivo, do maior para o menor", async () => {
    abrir();
    await aba("Detalhamento");
    const motivos = await screen.findAllByTestId("motivo-linha");
    expect(motivos.map((m) => m.textContent)).toEqual([expect.stringContaining("Sem interesse6"), expect.stringContaining("Preço3")]);
  });

  it("Mídia: Google por campanha, ordenado por matrículas, com indicadores do canal", async () => {
    abrir();
    await aba("Campanhas");
    const linhas = await screen.findAllByTestId("ranking-linha");
    expect(linhas.map((l) => within(l).getAllByRole("cell")[0].textContent)).toEqual(["camp-b", "camp-a"]);
    expect(screen.getByTestId("canal-leads").textContent).toBe("150");
    expect(screen.getByTestId("canal-matriculas").textContent).toBe("11");
    expect(screen.getByTestId("canal-maturando").textContent).toBe("7");
    expect(within(linhas[0]).getByTestId("tom-conversao").getAttribute("title")).toBe("acima da média");
    expect(within(linhas[1]).getByTestId("tom-conversao").getAttribute("title")).toBe("abaixo da média");
    expect(within(linhas[0]).queryByText(/da média/)).toBeNull();
  });

  it("Mídia: campanha com coluna Site (o de mais leads, +N quando veio de mais de um)", async () => {
    abrir();
    await aba("Campanhas");
    const linhas = await screen.findAllByTestId("ranking-linha");
    const a = linhas.find((l) => l.textContent?.includes("camp-a"))!;
    expect(within(a).getByTestId("campanha-site").textContent).toBe("Cruzeiro EAD +1");
    const b = linhas.find((l) => l.textContent?.includes("camp-b"))!;
    expect(within(b).getByTestId("campanha-site").textContent).toBe("—");
    expect(screen.queryByTestId("conversao-canais")).toBeNull();
  });

  it("Mídia: só as dimensões do canal; troca de canal e busca", async () => {
    abrir();
    await aba("Campanhas");
    await screen.findAllByTestId("ranking-linha");
    expect(screen.queryByRole("button", { name: "Conjunto" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Meta Ads" }));
    fireEvent.click(screen.getByRole("button", { name: "Conjunto" }));
    expect(await screen.findByText("conj-1")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Google Ads" }));
    fireEvent.change(screen.getByRole("searchbox"), { target: { value: "CAMP-A" } });
    expect(screen.getAllByTestId("ranking-linha")).toHaveLength(1);
  });

  it("Funil: matrículas por canal que converteu (último toque), com primeiro toque e caminhos", async () => {
    abrir();
    await aba("Detalhamento");
    const linhas = await screen.findAllByTestId("atrib-linha");
    expect(linhas[0].textContent).toContain("Google Ads");
    expect(linhas[0].textContent).toContain("50,0%");
    expect(within(linhas[0]).getByTestId("atrib-leads").textContent).toBe("40");
    expect(linhas[0].textContent).toContain("5,0%");
    expect(within(linhas.find((l) => l.textContent?.includes("Aguardando"))!).getByTestId("atrib-leads").textContent).toBe("—");
    expect(within(linhas[1]).getByText("Meta Ads")).toBeTruthy();
    const organico = linhas.find((l) => l.textContent?.includes("Orgânico"))!;
    expect(within(organico).getByTestId("atrib-primeiro").textContent).toBe("1");
    expect(screen.getByTestId("atrib-canais-3+").textContent).toBe("1");
    expect(screen.queryAllByTestId("atrib-google")).toHaveLength(0);
    expect(screen.queryAllByTestId("atrib-outras")).toHaveLength(0);
    fireEvent.click(screen.getByTestId("atrib-abrir-google"));
    expect(screen.getByTestId("atrib-abrir-google").getAttribute("aria-expanded")).toBe("true");
    fireEvent.click(screen.getByTestId("atrib-abrir-outras"));
    expect(screen.getAllByTestId("atrib-google").map((l) => within(l).getAllByRole("cell")[0].textContent)).toEqual(["↳ Cruzeiro EAD", "↳ Eduit"]);
    expect(within(screen.getAllByTestId("atrib-google")[0]).getAllByRole("cell")[3].textContent).toBe("6,7%");
    const outras = screen.getAllByTestId("atrib-outras");
    expect(outras.map((l) => within(l).getAllByRole("cell").slice(0, 4).map((c) => c.textContent))).toEqual([
      ["↳ chatgpt.com · Cruzeiro EAD", "6", "1", "16,7%"],
      ["↳ utm_medium: cpc · (sem site)", "2", "0", "0,0%"],
    ]);
    fireEvent.click(screen.getByTestId("atrib-abrir-google"));
    expect(screen.queryAllByTestId("atrib-google")).toHaveLength(0);
    fireEvent.click(screen.getByTestId("atrib-abrir-organico"));
    expect(screen.getAllByTestId("atrib-organico").map((l) => within(l).getAllByRole("cell").slice(0, 3).map((c) => c.textContent))).toEqual([
      ["↳ Indicação de consultor", "4", "1"],
      ["↳ (sem informação)", "1", "0"],
    ]);
    expect(screen.getByTestId("atrib-caminho").textContent).toContain("Orgânico → Google Ads → Meta Ads");
  });

  it("Funil: mediana de 1 dia no singular", async () => {
    abrirTela("campanhas_midia", (c: Chamada) =>
      c.url.startsWith("/api/campanhas-midia/funil") ? json({ ...FUNIL, desde: "2026-10-01", mediana_dias_entre_etapas: { criado_para_matricula: 1 } })
        : c.url.startsWith("/api/campanhas-midia/hoje") ? json(HOJE) : undefined);
    await aba("Detalhamento");
    expect((await screen.findByTestId("funil-mediana")).textContent).toBe("1 dia");
    expect(screen.getByTestId("funil-periodo").textContent).toContain("de 01/10/2026 até hoje");
  });

  it("Funil: escolher datas refaz a consulta e explica o gráfico das semanas", async () => {
    const chamadas = abrir();
    await aba("Detalhamento");
    await screen.findByTestId("funil-mediana");
    expect(screen.getByTestId("semanas-explica").textContent).toContain("já se matricularam");
    const semanas = screen.getAllByTestId("semana-linha");
    expect(semanas.map((x) => x.textContent?.slice(0, 5))).toEqual(["23/11", "07/12"]);
    const barra = within(semanas[0]).getByTestId("semana-barra");
    expect(barra.style.width).toBe("100%");
    expect(within(barra).getByTestId("semana-barra-matriculas").style.width).toBe("10%");
    expect(within(semanas[1]).getByTestId("semana-barra").style.width).toBe("25%");
    fireEvent.mouseEnter(semanas[1]);
    expect(semanas[1].textContent).toContain("07/12 a 13/12");
    expect(screen.getByTestId("semana-dica").textContent).toContain("5 leads entraram nesta semana");
    expect(screen.getByTestId("semana-dica").textContent).toContain("provisório");
    fireEvent.change(screen.getByLabelText("Data inicial"), { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Data final"), { target: { value: "2026-11-15" } });
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/funil?ini=2026-11-01&fim=2026-11-15")).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: /Limpar/ }));
    expect(screen.queryByRole("button", { name: /Limpar/ })).toBeNull();
  });

  it("Mídia: datas escolhidas vão para a API; período sem semana madura avisa", async () => {
    const chamadas = abrirTela("campanhas_midia", (c: Chamada) =>
      c.url.startsWith("/api/campanhas-midia/midia?") ? json({ ...MIDIA, periodo: { ...MIDIA.periodo, maduras_ini: null, maduras_fim: null, maturando_ini: "2026-12-01", maturando_fim: "2026-12-08" } })
        : c.url.startsWith("/api/campanhas-midia/midia") ? json(MIDIA)
        : c.url.startsWith("/api/campanhas-midia/hoje") ? json(HOJE) : undefined);
    await aba("Campanhas");
    await screen.findByTestId("midia-periodo");
    fireEvent.change(screen.getByLabelText("Data inicial"), { target: { value: "2026-12-01" } });
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/midia?ini=2026-12-01")).toBe(true));
    await waitFor(() => expect(screen.getByTestId("midia-periodo").textContent).toContain("Nenhuma semana madura"));
  });

  it("Hoje: escolher um dia passado mostra o dia inteiro contra o dia anterior", async () => {
    const chamadas = abrirTela("campanhas_midia", (c: Chamada) =>
      c.url === "/api/campanhas-midia/hoje?dia=2026-12-03" ? json({ ...HOJE, dia: "2026-12-03", e_hoje: false })
        : c.url.startsWith("/api/campanhas-midia/hoje") ? json({ ...HOJE, dia: "2026-12-10", e_hoje: true }) : undefined);
    await screen.findByTestId("hoje-total");
    fireEvent.change(screen.getByLabelText("Dia"), { target: { value: "2026-12-03" } });
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/hoje?dia=2026-12-03")).toBe(true));
    await waitFor(() => expect(screen.getByText("Leads em 03/12")).toBeTruthy());
    expect(screen.getByTestId("hoje-seletor").textContent).toContain("comparado com o dia anterior (02/12)");
    fireEvent.click(screen.getByRole("button", { name: "Voltar para hoje" }));
    await waitFor(() => expect(screen.getByText("Leads hoje")).toBeTruthy());
  });

  it("Hoje: evolução troca métrica e granularidade", async () => {
    abrir();
    await screen.findByTestId("evolucao");
    fireEvent.click(screen.getByRole("button", { name: "Semana" }));
    await waitFor(() => {
      const l = [...graficos].reverse().find((g) => g.config.type === "line")!;
      expect(l.config.data.labels).toHaveLength(11);
    });
    fireEvent.click(screen.getByRole("button", { name: "Mês" }));
    await waitFor(() => expect([...graficos].reverse().find((g) => g.config.type === "line")!.config.data.labels).toEqual(["10/2026", "11/2026", "12/2026"]));
    fireEvent.click(screen.getByRole("button", { name: "Leads" }));
    expect(screen.queryByTestId("evolucao-painel-matriculas")).toBeNull();
    expect(screen.getByText("Média por mês")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Conversão" }));
    expect(screen.getByTestId("evolucao-painel-conversao")).toBeTruthy();
    expect(screen.getByText(/Ainda não há período anterior/)).toBeTruthy();
  });

  it("Dashboard: sem o gasto da Meta, nem card nem métricas de investimento", async () => {
    abrir();
    await screen.findByTestId("evolucao");
    expect(screen.queryByTestId("hoje-investimento")).toBeNull();
    expect(screen.queryByRole("button", { name: "Investimento Meta" })).toBeNull();
  });

  it("Dashboard: card do investimento do dia e evolução do gasto e do custo por lead", async () => {
    abrir(true, HOJE_INV);
    expect((await screen.findByTestId("hoje-investimento")).textContent).toMatch(/180,50/);
    expect(screen.getByTestId("hoje-investimento-sub").textContent).toMatch(/18,05 por lead · 10 leads Meta/);
    fireEvent.click(screen.getByRole("button", { name: "Investimento Meta" }));
    expect(screen.getByTestId("evolucao-painel-gasto")).toBeTruthy();
    expect(screen.getByText("Investido no período")).toBeTruthy();
    expect(screen.getByTestId("evolucao-explica").textContent).toMatch(/Só Meta Ads/);
    fireEvent.click(screen.getByRole("button", { name: "Custo por lead Meta" }));
    expect(screen.getByTestId("evolucao-painel-custo_lead")).toBeTruthy();
    // últimos 30 dias: gasto 140..169 (soma 4635), 4 leads Meta por dia (120) → R$ 38,63
    expect(screen.getByTestId("evolucao-total").textContent).toMatch(/38,63/);
  });

  it("Campanhas: Meta com gasto, custo por lead e por matrícula; anúncio pelo nome; gastou sem lead", async () => {
    abrir(true, HOJE, MIDIA_INV);
    await aba("Campanhas");
    await screen.findAllByTestId("ranking-linha");
    expect(screen.queryByTestId("canal-investimento")).toBeNull(); // Google não tem gasto aqui
    fireEvent.click(screen.getByRole("button", { name: "Meta Ads" }));
    expect((await screen.findByTestId("canal-investimento")).textContent).toMatch(/350/);
    expect(screen.getByTestId("canal-custos").textContent).toMatch(/35,00 por lead · R\$\s?250,00 por matrícula/);
    expect(screen.getByTestId("linha-gasto").textContent).toMatch(/350,00/);
    fireEvent.click(screen.getByRole("button", { name: "Anúncio" }));
    expect(await screen.findByText("Vídeo ADM")).toBeTruthy();
    expect(screen.getAllByTestId("linha-custo-matricula").map((c) => c.textContent)).toEqual([expect.stringMatching(/200,00/), "—"]);
    expect(screen.getByTestId("sem-lead")).toBeTruthy();
    expect(screen.getByTestId("explica-gasto").textContent).toMatch(/Custo\/matrícula = gasto das semanas maduras/);
    fireEvent.change(screen.getByRole("searchbox"), { target: { value: "carrossel" } });
    expect(screen.getAllByTestId("ranking-linha")).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Curso" }));
    expect(screen.queryByTestId("linha-gasto")).toBeNull();
  });

  it("Mídia: mostra o período considerado (data de entrada do lead)", async () => {
    abrir();
    await aba("Campanhas");
    const p = await screen.findByTestId("midia-periodo");
    expect(p.textContent).toContain("01/10/2026 a 29/11/2026");
    expect(p.textContent).toContain("matrículas até hoje");
    expect(p.textContent).toContain("30/11/2026 a 10/12/2026");
  });

  it("Mídia: sem a visão Site em nenhum canal", async () => {
    abrir();
    await aba("Campanhas");
    await screen.findAllByTestId("ranking-linha");
    expect(screen.queryByRole("button", { name: "Site" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Meta Ads" }));
    expect(screen.queryByRole("button", { name: "Site" })).toBeNull();
  });

  it("Mídia: clicar no cabeçalho reordena", async () => {
    abrir();
    await aba("Campanhas");
    await screen.findAllByTestId("ranking-linha");
    fireEvent.click(screen.getByRole("button", { name: /Leads/ }));
    expect(within(screen.getAllByTestId("ranking-linha")[0]).getAllByRole("cell")[0].textContent).toBe("camp-a");
  });

  it("Mídia: WhatsApp deixa clara a limitação e não pinta a taxa como conversão", async () => {
    abrir();
    await aba("Campanhas");
    fireEvent.click(await screen.findByRole("button", { name: "WhatsApp do site" }));
    expect(await screen.findByText(/só chega ao lead quando ele vira matrícula/)).toBeTruthy();
    const linha = screen.getAllByTestId("ranking-linha")[0];
    expect(within(linha).queryByText(/da média/)).toBeNull();
  });

  it("Conferência: resumo no topo e divergências primeiro, com a SQL recolhida", async () => {
    abrir(true);
    await aba("Conferência");
    expect((await screen.findByTestId("conf-ok")).textContent).toBe("1");
    expect(screen.getByTestId("conf-fora").textContent).toBe("0");
    expect(screen.getByTestId("conf-sem").textContent).toBe("1");
    const cartoes = screen.getAllByTestId("conf-item");
    expect(within(cartoes[0]).getByText(/Leads Meta do dia/)).toBeTruthy();
    expect(within(cartoes[0]).getByText("Sem veredito")).toBeTruthy();
    expect(screen.getByText("SELECT 1")).toBeTruthy();
  });

  it("Rastreio: indicadores, período e quantos toques (sem o último toque)", async () => {
    const chamadas = abrir(false);
    await aba("Rastreio");
    expect((await screen.findByTestId("rastreio-kpi-entradas")).textContent).toBe("100");
    expect(chamadas.some((c) => c.url === "/api/campanhas-midia/rastreio?dias=30")).toBe(true);
    expect(screen.getByTestId("rastreio-kpi-cliques").textContent).toBe("40");
    expect(screen.getByTestId("rastreio-kpi-crm").textContent).toBe("95,0%");
    expect(screen.getByTestId("rastreio-kpi-matriculas").textContent).toBe("10");
    expect(screen.getByTestId("rastreio-periodo").textContent).toContain("11/11/2026 a 10/12/2026");
    expect(screen.queryAllByTestId("rastreio-atrib-linha")).toHaveLength(0);
    expect(screen.getByTestId("rastreio-toques-3+").textContent).toBe("1");
    expect(screen.getByTestId("rastreio-caminho").textContent).toContain("Orgânico → Google Ads");
  });

  it("Rastreio: formulários e WhatsApp num gráfico só, por semana ou mês; sites sem campanha/matrícula", async () => {
    abrir(false);
    await aba("Rastreio");
    await screen.findByTestId("rastreio-kpi-entradas");
    const ultimo = () => [...graficos].reverse().find((x) => x.config.data.datasets[0]?.stack === "entradas")!;
    await waitFor(() => expect(ultimo()).toBeTruthy());
    expect(ultimo().config.data.labels).toEqual(["07/12"]);
    expect(ultimo().config.options.indexAxis).toBe("y");
    expect(ultimo().config.data.datasets.map((d: any) => d.label)).toEqual(["Formulário · campanha", "Formulário · orgânico", "WhatsApp · campanha", "WhatsApp · orgânico"]);
    expect(ultimo().config.data.datasets.map((d: any) => d.data[0])).toEqual([90, 10, 30, 10]);
    fireEvent.click(screen.getByRole("button", { name: "Mês" }));
    await waitFor(() => expect(ultimo().config.data.labels).toEqual(["12/2026"]));
    expect(screen.getByTestId("rastreio-entradas-total").textContent).toBe("140");
    const sites = screen.getAllByTestId("rastreio-site");
    expect(within(sites[0]).getByText("Cruzeiro EAD")).toBeTruthy();
    expect(within(sites[0]).queryByText("92,5%")).toBeNull();
    expect(within(sites[0]).getAllByRole("cell")).toHaveLength(5);
    expect(screen.queryByTestId("rastreio-qualidade")).toBeNull();
    expect(within(screen.getByTestId("rastreio-sites")).getByText("Recadastro")).toBeTruthy();
    expect(screen.queryByText("Formulários por site")).toBeNull();
    expect(screen.queryByTestId("rastreio-campanhas")).toBeNull();
  });

  it("Rastreio: filtro campanha × orgânico e troca de período refazem a consulta", async () => {
    const chamadas = abrir(false);
    await aba("Rastreio");
    await screen.findByTestId("rastreio-kpi-entradas");
    fireEvent.click(screen.getByRole("button", { name: "Só campanha" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/rastreio?dias=30&tipo=campanha")).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: "Só orgânico" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/rastreio?dias=30&tipo=organico")).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: "Todos" }));
    fireEvent.click(screen.getByRole("button", { name: "7 dias" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/rastreio?dias=7")).toBe(true));
    fireEvent.change(screen.getByLabelText("Data final"), { target: { value: "2026-11-30" } });
    await waitFor(() => expect(chamadas.some((c) => c.url === "/api/campanhas-midia/rastreio?dias=7&fim=2026-11-30")).toBe(true));
    expect(screen.getByRole("button", { name: "7 dias" }).getAttribute("aria-pressed")).toBe("false");
    fireEvent.click(screen.getByRole("button", { name: "30 dias" }));
    expect((screen.getByLabelText("Data final") as HTMLInputElement).value).toBe("");
  });

  it("Rastreio: cliques no WhatsApp com conversa, página e site; sem o quadro por campanha", async () => {
    abrir(false);
    await aba("Rastreio");
    expect((await screen.findByTestId("rastreio-whats-total")).textContent).toBe("40");
    expect(screen.getByTestId("rastreio-whats-conversaram").textContent).toBe("30,0%");
    expect(screen.queryByTestId("rastreio-whats-campanhas")).toBeNull();
    expect(screen.getAllByTestId("rastreio-whats-paginas-linha")).toHaveLength(2);
    expect(screen.getAllByTestId("rastreio-whats-sites-linha")).toHaveLength(1);
    expect(screen.getByTestId("rastreio-whats-nota").textContent).toContain("sem utm nem ref conta como orgânico");
    expect(screen.getByTestId("rastreio-whats-nota").textContent).toContain("07/12/2026");
  });

  it("Rastreio: sem a tabela de cliques mostra indisponível, sem zero", async () => {
    abrirTela("campanhas_midia", (c) => {
      if (c.url.startsWith("/api/campanhas-midia/hoje")) return json(HOJE);
      if (c.url.startsWith("/api/campanhas-midia/rastreio")) return json({ ...RASTREIO, cliques_whatsapp: { disponivel: false, motivo: "tabela whatsapp_clique não encontrada no banco google_ads" } });
      return undefined;
    }, false);
    await aba("Rastreio");
    expect((await screen.findByTestId("rastreio-whats-indisponivel")).textContent).toContain("whatsapp_clique não encontrada");
    expect(screen.queryByTestId("rastreio-whats-total")).toBeNull();
  });

  it("quem não é admin não vê a aba Conferência", async () => {
    abrir(false);
    await screen.findByTestId("hoje-total");
    expect(screen.queryByRole("tab", { name: "Conferência" })).toBeNull();
  });

  it("erro 502 da API aparece como mensagem", async () => {
    abrirTela("campanhas_midia", (c) => (c.url.startsWith("/api/campanhas-midia/hoje") ? json({ ok: false, error: "Falha ao consultar leads_midia." }, 502) : undefined));
    await waitFor(() => expect(screen.getByText(/Falha ao consultar leads_midia/)).toBeTruthy());
  });
});
