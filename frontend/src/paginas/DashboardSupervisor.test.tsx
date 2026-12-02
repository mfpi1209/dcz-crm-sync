import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";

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
  return { Chart, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada, BarController: nada, BarElement: nada };
});

const SUPERVISOR = {
  ok: true,
  periodo: { dt_ini: "2026-11-01", dt_fim: "2026-11-30", label: "01/11 a 30/11" },
  kpis: {
    novos_leads: { valor: 1234, delta_pct: 12.34 },
    vendas: { valor: 56, delta_pct: -3.5 },
    aceites_pendentes: { valor: 7, delta_pct: null },
    leads_parados: { valor: 9 },
  },
  performance_diaria: {
    labels: ["2026-11-01", "2026-11-02"],
    leads: [10, 20],
    vendas: [1, 2],
    leads_yoy: [8, 9],
    vendas_yoy: [0, 1],
  },
  medias: { leads_dia: { atual: 41.25, m6: 30, y1: 28.5 }, vendas_total: { atual: 56, m6: 400, y1: 380 } },
  ranking: [
    { posicao: 1, nome: "Ana <b>Lima</b>", vendas: 30, leads: 100, conversao: 30, tier: "supermeta", meta_target: 40, progresso: 75 },
    { posicao: 2, nome: "Bia", vendas: 10, leads: 80, conversao: 12.5, tier: "base", meta_target: 0, progresso: 25 },
  ],
  totais: { total_vendas: 56, media_analista: 5.6, meta_global_pct: 80, status_campanha: "Meta batida" },
  campanha: { nome: "Black November" },
};

const FUNIL = {
  ok: true,
  data: { new_today: 100, stages: [{ key: "sem_resposta", label: "Sem Resposta", count: 3000, pct: 60 }, { key: "aceite", label: "Aceite", count: 50, pct: 1 }] },
};

function rotasComercial(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return (c: Chamada) => {
    const e = extra(c);
    if (e) return e;
    if (c.url.startsWith("/api/dashboard/supervisor")) return json(SUPERVISOR);
    if (c.url.startsWith("/api/kommo/funnel-live")) return json(FUNIL);
    return undefined;
  };
}

const usar = (c: Chamada[], prefixo: string) => c.filter((x) => x.url.split("?")[0] === prefixo).map((x) => x.url);
const comercial = { categoria: "Supervisor Comercial" };
const academico = { categoria: "Supervisor Acadêmico" };
const grafico = () => graficos.filter((g) => !g.destruido).slice(-1)[0];

beforeEach(() => {
  graficos.length = 0;
  try {
    localStorage.clear();
  } catch {
    /* sem armazenamento */
  }
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  document.documentElement.classList.remove("dark");
});

describe("Painel do Supervisor Comercial", () => {
  it("abre com uma chamada ao painel e uma ao funil, e mostra os números", async () => {
    const c = abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    expect(await screen.findByRole("heading", { name: "Painel Comercial" }, { timeout: 5000 })).toBeTruthy();
    await screen.findByText("Black November", { selector: "p" });
    expect(usar(c, "/api/dashboard/supervisor")).toEqual(["/api/dashboard/supervisor"]);
    expect(usar(c, "/api/kommo/funnel-live")).toEqual(["/api/kommo/funnel-live"]);
    // KPIs com variação
    expect(screen.getByText("1.234")).toBeTruthy();
    expect(screen.getByText("+12,3%")).toBeTruthy();
    expect(screen.getByText("-3,5%")).toBeTruthy();
    expect(screen.getByText("Leads parados").parentElement?.textContent).toContain("9");
    // médias
    const leads = screen.getByRole("region", { name: "Média de leads por dia" });
    expect(within(leads).getByText("41,3")).toBeTruthy();
    expect(within(leads).getByText("28,5")).toBeTruthy();
    // totais
    const meta = screen.getByRole("region", { name: "Meta global" });
    expect(within(meta).getByText("80%")).toBeTruthy();
    expect(within(meta).getByText("Restam 20%")).toBeTruthy();
    expect(screen.getByText("Meta batida")).toBeTruthy();
    // atalhos
    expect(screen.getByRole("link", { name: /Leads Parados/ }).getAttribute("href")).toBe("/app/leads_parados");
    expect(screen.getByRole("link", { name: /Premiação/ }).getAttribute("href")).toBe("/app/premiacao_admin");
    // as outras telas da home não são chamadas
    expect(c.filter((x) => x.url.startsWith("/api/dashboard/students") || x.url === "/api/dashboard")).toEqual([]);
  });

  it("ranking: linhas, status e nome do servidor como texto (sem HTML)", async () => {
    abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    const tabela = await screen.findByRole("table", { name: "Ranking dos consultores" }, { timeout: 5000 });
    await within(tabela).findByText("Ana <b>Lima</b>");
    expect(tabela.querySelector("b")).toBeNull();
    expect(within(tabela).getByText("SUPER")).toBeTruthy();
    expect(within(tabela).getByText("BASE")).toBeTruthy();
    expect(within(tabela).getByText("30,0%")).toBeTruthy();
    expect(within(tabela).getByText("Próx: 40")).toBeTruthy();
    expect(within(tabela).getByText("75%")).toBeTruthy();
  });

  it("a data do servidor vai para os campos; Aplicar manda as datas e busca painel e funil de novo", async () => {
    const c = abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    const ini = (await screen.findByLabelText("De", {}, { timeout: 5000 })) as HTMLInputElement;
    await waitFor(() => expect(ini.value).toBe("2026-11-01"));
    expect((screen.getByLabelText("Até") as HTMLInputElement).value).toBe("2026-11-30");
    fireEvent.change(ini, { target: { value: "2026-10-01" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(usar(c, "/api/dashboard/supervisor")).toContain("/api/dashboard/supervisor?dt_ini=2026-10-01&dt_fim=2026-11-30"));
    await waitFor(() => expect(usar(c, "/api/kommo/funnel-live").length).toBe(2));
  });

  it("Aplicar sem mudar as datas também busca de novo", async () => {
    const c = abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    await screen.findByText("Black November", { selector: "p" }, { timeout: 5000 });
    await waitFor(() => expect((screen.getByLabelText("De") as HTMLInputElement).value).toBe("2026-11-01"));
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(usar(c, "/api/dashboard/supervisor").length).toBe(2));
    expect(usar(c, "/api/dashboard/supervisor")[1]).toBe("/api/dashboard/supervisor?dt_ini=2026-11-01&dt_fim=2026-11-30");
  });

  it("erro do painel e do funil aparecem na tela", async () => {
    abrirTela(
      "dashboard",
      rotasComercial((c) => {
        if (c.url.startsWith("/api/dashboard/supervisor")) return json({ ok: false, error: "banco fora do ar" }, 500);
        if (c.url.startsWith("/api/kommo/funnel-live")) return json({ ok: false, error: "Kommo sem token" });
      }),
      false,
      undefined,
      comercial,
    );
    expect(await screen.findByText("banco fora do ar", {}, { timeout: 5000 })).toBeTruthy();
    expect(await screen.findByText("Kommo sem token")).toBeTruthy();
  });

  it("funil aquecendo: avisa, sem insistir sozinho", async () => {
    const c = abrirTela(
      "dashboard",
      rotasComercial((x) => (x.url.startsWith("/api/kommo/funnel-live") ? json({ ok: false, warming: true }) : undefined)),
      false,
      undefined,
      comercial,
    );
    expect(await screen.findByText(/Funil carregando \(primeira carga\)/, {}, { timeout: 5000 })).toBeTruthy();
    await new Promise((r) => setTimeout(r, 30));
    expect(usar(c, "/api/kommo/funnel-live").length).toBe(1);
  });

  it("gráfico: quatro linhas com as cores do tema, tracejadas no ano anterior, e redesenha ao trocar o tema", async () => {
    abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    await waitFor(() => expect(grafico()).toBeTruthy(), { timeout: 5000 });
    const g = grafico();
    expect(g.config.data.labels).toEqual(["01/11", "02/11"]);
    const ds = g.config.data.datasets;
    expect(ds.map((d: any) => d.label)).toEqual(["Leads", "Vendas", "Leads 1 ano atrás", "Vendas 1 ano atrás"]);
    expect(ds[0].data).toEqual([10, 20]);
    expect(ds[2].data).toEqual([8, 9]);
    expect(ds[0].borderDash).toBeUndefined();
    expect(ds[2].borderDash).toEqual([4, 4]);
    expect(g.config.options.scales.x.ticks.maxTicksLimit).toBe(12);
    await act(async () => {
      document.documentElement.classList.add("dark");
    });
    await waitFor(() => expect(g.destruido).toBe(true));
    expect(grafico()).not.toBe(g);
  });

  it("não chama as rotas do painel acadêmico", async () => {
    const c = abrirTela("dashboard", rotasComercial(), false, undefined, comercial);
    await screen.findByText("Black November", { selector: "p" }, { timeout: 5000 });
    expect(c.filter((x) => x.url.startsWith("/api/distribuicao") || x.url.startsWith("/api/dashboard/timeline"))).toEqual([]);
  });
});

const ALUNOS = {
  grand_total: 1000,
  totals: { rematricula: 250 },
  by_situacao: { "Em Curso": 800, Cancelado: 150, "Concluído": 30 },
  by_polo: { "Polo Barra Funda": 600, "Barra Funda": 100, "Vila Mariana": 300 },
};
const INAD = { ok: true, has_data: true, snapshot: { uploaded_at: "27/11/2026 10:00", row_count: 2000 }, inadimplentes: 500, total_alunos: 2000, pct_inadimplencia: 25 };
const DIST = { fila_atendimento: 15, distribuicao: [{ status: "Ativo", fila: "10" }, { status: "Ativo", fila: 5 }, { status: "Pausado", fila: 3 }] };
const TEMPO = { periods: ["2026-05", "2026-06"], series: { novos: [10, 20], rematricula: [5, 5], regresso: [1, 2], recompra: [0, 3] } };
const CICLOS = [{ nome: "2026/2", total: 27000 }, { nome: "2026/1", total: 30000 }];

function rotasAcad(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return (c: Chamada) => {
    const e = extra(c);
    if (e) return e;
    const u = c.url.split("?")[0];
    if (u === "/api/dashboard/ciclos-distinct") return json(CICLOS);
    if (u === "/api/dashboard/students") return json(ALUNOS);
    if (u === "/api/lista-alunos/latest") return json(INAD);
    if (u === "/api/distribuicao") return json(DIST);
    if (u === "/api/dashboard/timeline") return json(TEMPO);
    return undefined;
  };
}

describe("Painel do Supervisor Acadêmico", () => {
  it("abre com o ciclo mais recente e as URLs exatas", async () => {
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    expect(await screen.findByRole("heading", { name: "Painel Acadêmico" }, { timeout: 5000 })).toBeTruthy();
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline").length).toBe(1));
    expect(usar(c, "/api/dashboard/ciclos-distinct")).toEqual(["/api/dashboard/ciclos-distinct"]);
    expect(usar(c, "/api/dashboard/students")).toEqual(["/api/dashboard/students?ciclo=2026%2F2"]);
    expect(usar(c, "/api/lista-alunos/latest")).toEqual(["/api/lista-alunos/latest?ciclo=2026%2F2"]);
    expect(usar(c, "/api/distribuicao")).toEqual(["/api/distribuicao"]);
    expect(usar(c, "/api/dashboard/timeline")).toEqual(["/api/dashboard/timeline?granularity=month&ciclo=2026%2F2"]);
    expect((screen.getByLabelText("Ciclo") as HTMLSelectElement).value).toBe("2026/2");
    expect(c.filter((x) => x.url.startsWith("/api/kommo") || x.url.startsWith("/api/dashboard/supervisor"))).toEqual([]);
  });

  it("KPIs, fila, polos (nomes juntados) e situações", async () => {
    abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await screen.findByText("27/11/2026 10:00 · 2.000 registros", {}, { timeout: 5000 });
    const cartao = (t: string) => screen.getByText(t, { selector: "p" }).parentElement as HTMLElement;
    await waitFor(() => expect(within(cartao("Matriculados")).getByText("800")).toBeTruthy());
    expect(within(cartao("Rematrículas")).getByText("25,0% do total")).toBeTruthy();
    expect(within(cartao("Concluintes")).getByText("30")).toBeTruthy();
    expect(within(cartao("Inadimplentes")).getByText("500")).toBeTruthy();
    expect(within(cartao("Inadimplentes")).getByText("25,0% de 2.000")).toBeTruthy();
    await waitFor(() => expect(within(cartao("Fila de atendimento")).getByText("15")).toBeTruthy());
    expect(within(cartao("Fila de atendimento")).getByText("2 distribuidores ativos")).toBeTruthy();
    // fila lateral: soma de todos os distribuidores (como a antiga)
    expect(screen.getByText("18")).toBeTruthy();
    const polos = screen.getByRole("table", { name: "Matrículas por polo" });
    const linhas = within(polos).getAllByRole("row").slice(1);
    expect(linhas[0].textContent).toContain("700");
    expect(linhas[1].textContent).toContain("300");
    expect(screen.getByText("Cancelado").parentElement?.textContent).toContain("150");
    expect(screen.getByRole("link", { name: /Distribuição Acadêmica/ }).getAttribute("href")).toBe("/app/distribuicao");
    expect(screen.getByRole("link", { name: /Recadastros/ }).getAttribute("href")).toBe("/app/recadastros");
  });

  it("gráfico de barras empilhadas com os totais na legenda", async () => {
    abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await waitFor(() => expect(grafico()).toBeTruthy(), { timeout: 5000 });
    const g = grafico();
    expect(g.config.type).toBe("bar");
    expect(g.config.data.labels).toEqual(["Mai/26", "Jun/26"]);
    expect(g.config.data.datasets.map((d: any) => [d.label, d.data])).toEqual([
      ["Calouros", [10, 20]],
      ["Rematrículas", [5, 5]],
      ["Regresso", [1, 2]],
      ["Recompra", [0, 3]],
    ]);
    expect(g.config.data.datasets.every((d: any) => d.stack === "mat")).toBe(true);
    expect(screen.getByText("Calouros").parentElement?.textContent).toContain("30");
    await act(async () => {
      document.documentElement.classList.add("dark");
    });
    await waitFor(() => expect(g.destruido).toBe(true));
  });

  it("ciclo salvo no navegador vale se ainda existe", async () => {
    localStorage.setItem("dsa_ciclo_v2", "2026/1");
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await waitFor(() => expect(usar(c, "/api/dashboard/students")).toEqual(["/api/dashboard/students?ciclo=2026%2F1"]), { timeout: 5000 });
  });

  it("ciclo salvo que não existe mais cai no mais recente", async () => {
    localStorage.setItem("dsa_ciclo_v2", "2020/1");
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await waitFor(() => expect(usar(c, "/api/dashboard/students")).toEqual(["/api/dashboard/students?ciclo=2026%2F2"]), { timeout: 5000 });
  });

  it("trocar o ciclo busca os quatro blocos e guarda a escolha; ciclos não são buscados de novo", async () => {
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    const sel = (await screen.findByLabelText("Ciclo", {}, { timeout: 5000 })) as HTMLSelectElement;
    await waitFor(() => expect(sel.value).toBe("2026/2"));
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline").length).toBe(1));
    fireEvent.change(sel, { target: { value: "2026/1" } });
    await waitFor(() => expect(usar(c, "/api/dashboard/students")).toContain("/api/dashboard/students?ciclo=2026%2F1"));
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline")).toContain("/api/dashboard/timeline?granularity=month&ciclo=2026%2F1"));
    expect(usar(c, "/api/lista-alunos/latest")).toContain("/api/lista-alunos/latest?ciclo=2026%2F1");
    expect(usar(c, "/api/distribuicao").length).toBe(2);
    expect(usar(c, "/api/dashboard/ciclos-distinct").length).toBe(1);
    expect(localStorage.getItem("dsa_ciclo_v2")).toBe("2026/1");
  });

  it("o nível só vale no Aplicar", async () => {
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    const nivel = (await screen.findByLabelText("Nível", {}, { timeout: 5000 })) as HTMLSelectElement;
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline").length).toBe(1));
    fireEvent.change(nivel, { target: { value: "Pós-Graduação" } });
    await new Promise((r) => setTimeout(r, 20));
    expect(usar(c, "/api/dashboard/students").length).toBe(1);
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(usar(c, "/api/dashboard/students")).toContain("/api/dashboard/students?nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o&ciclo=2026%2F2"));
    expect(usar(c, "/api/dashboard/timeline")).toContain("/api/dashboard/timeline?granularity=month&nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o&ciclo=2026%2F2");
  });

  it("granularidade busca só a evolução", async () => {
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline").length).toBe(1), { timeout: 5000 });
    fireEvent.click(screen.getByRole("button", { name: "Semanal" }));
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline")).toContain("/api/dashboard/timeline?granularity=week&ciclo=2026%2F2"));
    expect(usar(c, "/api/dashboard/students").length).toBe(1);
    expect(usar(c, "/api/distribuicao").length).toBe(1);
  });

  it("erros do servidor aparecem na tela (alunos, fila, evolução)", async () => {
    abrirTela(
      "dashboard",
      rotasAcad((c) => {
        const u = c.url.split("?")[0];
        if (u === "/api/dashboard/students") return json({ error: "SIAA indisponível" }, 500);
        if (u === "/api/distribuicao") return json({ error: "n8n fora" }, 502);
        if (u === "/api/dashboard/timeline") return json({ error: "sem linha do tempo" }, 500);
      }),
      false,
      undefined,
      academico,
    );
    expect(await screen.findByText("Erro ao carregar: SIAA indisponível", {}, { timeout: 5000 })).toBeTruthy();
    expect(await screen.findByText("Não foi possível carregar a fila: n8n fora")).toBeTruthy();
    expect(screen.getByText("serviço fora")).toBeTruthy();
    expect(await screen.findByText("Não foi possível carregar a evolução: sem linha do tempo")).toBeTruthy();
  });

  it("sem snapshot de inadimplência", async () => {
    abrirTela("dashboard", rotasAcad((c) => (c.url.startsWith("/api/lista-alunos/latest") ? json({ ok: true, has_data: false }) : undefined)), false, undefined, academico);
    expect(await screen.findByText("sem snapshot", {}, { timeout: 5000 })).toBeTruthy();
    expect(screen.getByText("Sem snapshot")).toBeTruthy();
  });

  it("falha nos ciclos: avisa e abre com todos os ciclos", async () => {
    const c = abrirTela("dashboard", rotasAcad((x) => (x.url === "/api/dashboard/ciclos-distinct" ? json({ error: "sem ciclos" }, 500) : undefined)), false, undefined, academico);
    expect(await screen.findByText(/Não foi possível carregar os ciclos: sem ciclos/, {}, { timeout: 5000 })).toBeTruthy();
    await waitFor(() => expect(usar(c, "/api/dashboard/students")).toEqual(["/api/dashboard/students"]));
  });

  it("não chama as rotas do painel comercial", async () => {
    const c = abrirTela("dashboard", rotasAcad(), false, undefined, academico);
    await waitFor(() => expect(usar(c, "/api/dashboard/timeline").length).toBe(1), { timeout: 5000 });
    expect(c.filter((x) => x.url.startsWith("/api/dashboard/supervisor") || x.url.startsWith("/api/kommo"))).toEqual([]);
  });
});

describe("outras categorias", () => {
  it("quem não é supervisor não vê nem chama o painel do supervisor", async () => {
    const c = abrirTela("dashboard", (x) => (x.url === "/api/dashboard/ciclos-distinct" ? json(CICLOS) : undefined), false, undefined, { categoria: "Comercial" });
    await waitFor(() => expect(usar(c, "/api/dashboard/ciclos-distinct").length).toBe(1), { timeout: 5000 });
    expect(screen.queryByRole("heading", { name: "Painel Comercial" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Painel Acadêmico" })).toBeNull();
    expect(c.filter((x) => x.url.startsWith("/api/dashboard/supervisor"))).toEqual([]);
  });
});
