import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../App";
import { SEM_PERMISSAO } from "../api";
import type { Me } from "../me";
import { registrarAcesso } from "../rastreio";
import type {
  Comparacao,
  ComparacaoPeriodo,
  Competencias,
  Evolucao,
  EvolucaoPorMes,
  Lado,
  Lista,
  Reincidencia,
} from "./inadimplencia/tipos";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// chart.js não desenha no jsdom (sem canvas): guardamos a configuração de cada gráfico.
/* eslint-disable @typescript-eslint/no-explicit-any */
const graficos = vi.hoisted(() => [] as { config: any; destruido: boolean }[]);
vi.mock("chart.js", () => {
  class Chart {
    config: any;
    destruido = false;
    constructor(_canvas: unknown, config: any) {
      this.config = config;
      graficos.push(this);
    }
    destroy() {
      this.destruido = true;
    }
    static register() {}
  }
  const vazio = {};
  return {
    Chart,
    BarController: vazio,
    BarElement: vazio,
    CategoryScale: vazio,
    Filler: vazio,
    LinearScale: vazio,
    LineController: vazio,
    LineElement: vazio,
    PointElement: vazio,
    Tooltip: vazio,
  };
});

function grafico(tipo: "line" | "bar") {
  const vivos = graficos.filter((g) => !g.destruido && g.config.type === tipo);
  return vivos[vivos.length - 1];
}

// ── Respostas falsas ────────────────────────────────────────────────────────

const COMPETENCIAS: Competencias = {
  competencias: [
    { value: "2026-10", label: "Outubro/2026" },
    { value: "2026-09", label: "Setembro/2026" },
  ],
};

const LISTA: Lista = {
  snapshots: [
    {
      id: 11,
      snapshot_id: 11,
      effective_date: "2026-11-27",
      uploaded_at: "2026-11-27T10:00:00-03:00",
      filename: "inad 27.11.2026.xlsx",
      inadimplentes: 1234,
      em_curso: 10000,
      taxa_pct: 12.34,
      nivel: "2026-10",
      competencia_label: "Outubro/2026",
    },
    {
      id: 10,
      snapshot_id: 10,
      effective_date: "2026-11-20",
      uploaded_at: "2026-11-20T09:00:00-03:00",
      filename: "antigo.xlsx",
      inadimplentes: 1100,
      em_curso: 10000,
      taxa_pct: 11,
      nivel: null,
      competencia_label: null,
    },
  ],
};

function lado(p: Partial<Lado>): Lado {
  return {
    snapshot_id: 1,
    snapshot_date: null,
    inadimplentes: 0,
    em_curso: 10000,
    taxa_pct: 0,
    is_fallback: false,
    requested_date: null,
    fallback_date: null,
    dias_diferenca: 0,
    ...p,
  };
}

const ATUAL: Lado = lado({ snapshot_id: 11, snapshot_date: "2026-11-27", inadimplentes: 1234, em_curso: 10000, taxa_pct: 12.34 });

const COMPARAR: Comparacao = {
  a: lado({
    snapshot_id: 9,
    snapshot_date: "2026-11-19",
    inadimplentes: 1150,
    taxa_pct: 11.5,
    is_fallback: true,
    requested_date: "2026-11-21",
    fallback_date: "2026-11-19",
    dias_diferenca: 2,
  }),
  b: lado({ snapshot_id: 11, snapshot_date: "2026-11-27", inadimplentes: 1234, taxa_pct: 12.34 }),
  delta_taxa_pct: 0.84,
  delta_inadimplentes: 84,
};

const PERIODO: ComparacaoPeriodo = {
  competencia: "2026-10",
  competencia_label: "Outubro/2026",
  snapshots_count: 3,
  primeiro: { uploaded_at: "2026-10-26T10:00:00-03:00", inadimplentes: 1500, taxa_pct: 15 },
  ultimo: { uploaded_at: "2026-11-27T10:00:00-03:00", inadimplentes: 1234, taxa_pct: 12.34 },
  variacao_pp: -2.66,
};

const EVOLUCAO: Evolucao = {
  points: [
    { date: "2026-11-20", inadimplentes: 1100, em_curso: 10000, taxa_pct: 11 },
    { date: "2026-11-27", inadimplentes: 1234, em_curso: 10000, taxa_pct: 12.34 },
  ],
};

const POR_MES: EvolucaoPorMes = {
  competencias: [
    {
      nivel: "2026-09",
      label: "Setembro/2026",
      points: [{ day: 20, date: "2026-11-20", taxa_pct: 9.5, inadimplentes: 950, em_curso: 10000 }],
    },
    {
      nivel: "2026-10",
      label: "Outubro/2026",
      points: [
        { day: 20, date: "2026-11-20", taxa_pct: 11, inadimplentes: 1100, em_curso: 10000 },
        { day: 27, date: "2026-11-27", taxa_pct: 12.34, inadimplentes: 1234, em_curso: 10000 },
      ],
    },
  ],
};

const REINC: Reincidencia = {
  buckets: { "1": 1500, "2": 300, "3": 40, "4_plus": 5 },
  competencias_usadas: ["2026-09", "2026-10"],
  rgms_analisados: 1845,
};

function me(opcoes: { admin?: boolean; temPagina?: boolean } = {}): Me {
  const admin = opcoes.admin ?? true;
  const paginas = opcoes.temPagina === false ? ["dashboard"] : ["dashboard", "inadimplencia"];
  return {
    user_id: 1,
    username: admin ? "adm" : "ana",
    role: admin ? "admin" : "viewer",
    categoria: null,
    display_name: admin ? "Adm" : "Ana",
    nav: {
      is_admin: admin,
      is_comercial: false,
      is_suporte_comercial: false,
      pagina_inicial: "dashboard",
      paginas,
      secoes: { academico: opcoes.temPagina !== false },
      grupos: { academico: opcoes.temPagina === false ? [] : ["inadimplencia"] },
    },
  };
}

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

interface Chamada {
  url: string;
  metodo: string;
}

let chamadas: Chamada[];

type Rota = (url: string) => Response;

interface Opcoes {
  admin?: boolean;
  temPagina?: boolean;
  lista?: Rota;
  atual?: Rota;
  comparar?: Rota;
  periodo?: Rota;
  evolucao?: Rota;
  porMes?: Rota;
  reinc?: Rota;
  apagar?: Rota;
  historico?: Rota;
}

const PREFIXO = "/api/inadimplencia/";

function abrir(opcoes: Opcoes = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    const metodo = (init?.method || "GET").toUpperCase();
    chamadas.push({ url, metodo });
    if (url === "/api/me") return json(me({ admin: opcoes.admin, temPagina: opcoes.temPagina }));
    if (url === "/api/me/fixadas") return json({ fixadas: [], mais_usadas: [] });
    if (url === "/api/avisos/nao-lidos") return json({ count: 0 });
    if (url.startsWith(PREFIXO + "historico/")) return (opcoes.historico ?? (() => json({}, 404)))(url);
    if (url.startsWith(PREFIXO + "snapshot/") && metodo === "DELETE")
      return (opcoes.apagar ?? (() => json({ ok: true })))(url);
    if (url === PREFIXO + "competencias") return json(COMPETENCIAS);
    if (url.startsWith(PREFIXO + "list")) return (opcoes.lista ?? (() => json(LISTA)))(url);
    if (url.startsWith(PREFIXO + "atual")) return (opcoes.atual ?? (() => json(ATUAL)))(url);
    if (url.startsWith(PREFIXO + "comparar-periodo")) return (opcoes.periodo ?? (() => json(PERIODO)))(url);
    if (url.startsWith(PREFIXO + "comparar")) return (opcoes.comparar ?? (() => json(COMPARAR)))(url);
    if (url.startsWith(PREFIXO + "evolucao-por-mes")) return (opcoes.porMes ?? (() => json(POR_MES)))(url);
    if (url.startsWith(PREFIXO + "evolucao")) return (opcoes.evolucao ?? (() => json(EVOLUCAO)))(url);
    if (url.startsWith(PREFIXO + "reincidencia")) return (opcoes.reinc ?? (() => json(REINC)))(url);
    return json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={["/inadimplencia"]} future={FUTURO_ROUTER}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

function urls(prefixo: string) {
  return chamadas.filter((c) => c.metodo === "GET" && c.url.startsWith(PREFIXO + prefixo)).map((c) => c.url);
}

/** Todas as GETs da tela, sem /competencias, na ordem. */
function urlsDados() {
  return chamadas
    .filter((c) => c.metodo === "GET" && c.url.startsWith(PREFIXO) && c.url !== PREFIXO + "competencias")
    .map((c) => c.url);
}

async function carregado() {
  await screen.findByText("inad 27.11.2026.xlsx");
  await waitFor(() => expect(grafico("bar")).toBeTruthy());
}

function cartao(nome: string) {
  return within(screen.getByRole("group", { name: nome }));
}

function secao(nome: string) {
  return within(screen.getByRole("region", { name: nome }));
}

function escolher(rotulo: string, valor: string) {
  fireEvent.change(screen.getByLabelText(rotulo), { target: { value: valor } });
}

const URLS_PADRAO = [
  "/api/inadimplencia/list?recent_months=3",
  "/api/inadimplencia/atual?recent_months=3",
  "/api/inadimplencia/comparar",
  "/api/inadimplencia/evolucao?days=all&recent_months=3",
  "/api/inadimplencia/reincidencia?recent_months=3",
];

beforeEach(() => {
  graficos.length = 0;
  vi.mocked(registrarAcesso).mockClear();
  // Só o relógio é falso (o TanStack Query continua com os timers de verdade).
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date("2026-11-28T15:00:00Z"));
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("Inadimplência: abertura", () => {
  it("busca as mesmas rotas da antiga, com os 3 meses recentes, e depois o comparativo por competência", async () => {
    abrir();
    await carregado();
    expect(urlsDados().slice(0, 5).sort()).toEqual([...URLS_PADRAO].sort());
    expect(urls("evolucao-por-mes")).toEqual(["/api/inadimplencia/evolucao-por-mes?recent_months=3"]);
    expect(urls("competencias")).toEqual(["/api/inadimplencia/competencias"]);
    expect(urlsDados()).toHaveLength(6);
  });

  it("indicadores: taxa, inadimplentes e em curso, com a variação vs 7d do /comparar", async () => {
    abrir();
    await carregado();
    expect(cartao("Taxa atual").getByText("12,34%")).toBeTruthy();
    expect(cartao("Taxa atual").getByText("+0,84% vs 7d")).toBeTruthy();
    expect(cartao("Total inadimplentes").getByText("1.234")).toBeTruthy();
    expect(cartao("Total inadimplentes").getByText("+84 vs 7d")).toBeTruthy();
    expect(cartao("Alunos em curso").getByText("10.000")).toBeTruthy();
    expect(cartao("Alunos em curso").getByText("Denominador atual")).toBeTruthy();
  });

  it("sem snapshot no lado A do /comparar, os indicadores ficam sem a variação", async () => {
    abrir({ comparar: () => json({ ...COMPARAR, a: lado({ snapshot_id: null }) }) });
    await carregado();
    expect(cartao("Taxa atual").queryByText(/vs 7d/)).toBeNull();
    expect(cartao("Total inadimplentes").queryByText(/vs 7d/)).toBeNull();
  });

  it("competências: Recentes, o mês atual no topo e as do servidor", async () => {
    abrir();
    await carregado();
    const sel = screen.getByLabelText("Competência") as HTMLSelectElement;
    await waitFor(() => expect(sel.options.length).toBe(4));
    expect(Array.from(sel.options).map((o) => [o.value, o.text])).toEqual([
      ["", "Recentes (linha do tempo)"],
      ["2026-11", "Novembro/2026 (mês atual)"],
      ["2026-10", "Outubro/2026"],
      ["2026-09", "Setembro/2026"],
    ]);
    const meses = screen.getByLabelText("Últimos meses") as HTMLSelectElement;
    expect(meses.value).toBe("3");
    expect(Array.from(meses.options).map((o) => o.text)).toEqual(["1 mês (atual)", "3 meses", "6 meses", "12 meses", "Tudo"]);
  });

  it("registra a abertura da tela", async () => {
    abrir();
    await carregado();
    expect(registrarAcesso).toHaveBeenCalledWith("inadimplencia");
  });
});

describe("Inadimplência: filtros", () => {
  it("mexer nos filtros não busca; Aplicar com competência usa comparar-periodo e tira a competência da reincidência", async () => {
    abrir();
    await carregado();
    const antes = urlsDados().length;
    escolher("Competência", "2026-10");
    expect(urlsDados().length).toBe(antes);
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    expect(urlsDados().slice(antes).sort()).toEqual(
      [
        "/api/inadimplencia/list?competencia=2026-10",
        "/api/inadimplencia/atual?competencia=2026-10",
        "/api/inadimplencia/comparar-periodo?competencia=2026-10",
        "/api/inadimplencia/evolucao?days=all&competencia=2026-10",
        "/api/inadimplencia/reincidencia",
        "/api/inadimplencia/evolucao-por-mes?competencia=2026-10",
      ].sort(),
    );
  });

  it("comparação por período: primeiro e último upload e a variação em pp; indicadores sem a variação vs 7d", async () => {
    abrir();
    await carregado();
    escolher("Competência", "2026-10");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    const comp = await screen.findByText("3 snapshots no período");
    const card = within(comp.closest("section") as HTMLElement);
    expect(card.getByText("Outubro/2026")).toBeTruthy();
    expect(card.getByText("Primeiro upload — 26/10/2026")).toBeTruthy();
    expect(card.getByText("15,00%")).toBeTruthy();
    expect(card.getByText("Último upload — 27/11/2026")).toBeTruthy();
    expect(card.getByText("-2,66 pp")).toBeTruthy();
    expect(card.getByText("pontos percentuais")).toBeTruthy();
    expect(cartao("Taxa atual").queryByText(/vs 7d/)).toBeNull();
  });

  it("comparação por período com menos de dois uploads avisa", async () => {
    abrir({ periodo: () => json({ insuficiente: true, snapshots_count: 1 }) });
    await carregado();
    escolher("Competência", "2026-10");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect(
      await screen.findByText("É necessário ter pelo menos dois uploads no período para comparar a evolução."),
    ).toBeTruthy();
    expect(screen.getByText("(1 snapshot encontrado para a competência selecionada)")).toBeTruthy();
  });

  it("datas valem sobre competência e meses: trocar data limpa a competência, e recent_months não vai", async () => {
    abrir();
    await carregado();
    escolher("Competência", "2026-10");
    escolher("Data inicial", "2026-11-01");
    expect((screen.getByLabelText("Competência") as HTMLSelectElement).value).toBe("");
    escolher("Data final", "2026-11-27");
    const antes = urlsDados().length;
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    expect(urlsDados().slice(antes).sort()).toEqual(
      [
        "/api/inadimplencia/list?date_a=2026-11-01&date_b=2026-11-27",
        "/api/inadimplencia/atual?date_a=2026-11-01&date_b=2026-11-27",
        "/api/inadimplencia/comparar",
        "/api/inadimplencia/evolucao?days=all&date_a=2026-11-01&date_b=2026-11-27",
        "/api/inadimplencia/reincidencia?date_a=2026-11-01&date_b=2026-11-27",
        "/api/inadimplencia/evolucao-por-mes?date_a=2026-11-01&date_b=2026-11-27",
      ].sort(),
    );
  });

  it("trocar competência limpa as datas; trocar últimos meses limpa competência e datas", async () => {
    abrir();
    await carregado();
    escolher("Data inicial", "2026-11-01");
    escolher("Competência", "2026-10");
    expect((screen.getByLabelText("Data inicial") as HTMLInputElement).value).toBe("");
    escolher("Data final", "2026-11-27");
    escolher("Últimos meses", "6");
    expect((screen.getByLabelText("Competência") as HTMLSelectElement).value).toBe("");
    expect((screen.getByLabelText("Data final") as HTMLInputElement).value).toBe("");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("list")).toContain("/api/inadimplencia/list?recent_months=6"));
    expect(urls("reincidencia")).toContain("/api/inadimplencia/reincidencia?recent_months=6");
    expect(urls("evolucao")).toContain("/api/inadimplencia/evolucao?days=all&recent_months=6");
  });

  it("Aplicar de novo com os mesmos filtros busca de novo; competências não", async () => {
    abrir();
    await carregado();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    expect(urls("list")).toEqual([URLS_PADRAO[0], URLS_PADRAO[0]]);
    expect(urls("competencias")).toHaveLength(1);
  });

  it("Limpar volta ao padrão (Recentes, 3 meses) e busca", async () => {
    abrir();
    await carregado();
    escolher("Competência", "2026-10");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    escolher("Últimos meses", "12");
    fireEvent.click(screen.getByRole("button", { name: "Limpar" }));
    expect((screen.getByLabelText("Últimos meses") as HTMLSelectElement).value).toBe("3");
    expect((screen.getByLabelText("Competência") as HTMLSelectElement).value).toBe("");
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(3));
    expect(urls("list").slice(-1)[0]).toBe("/api/inadimplencia/list?recent_months=3");
    expect(urls("comparar").slice(-1)[0]).toBe("/api/inadimplencia/comparar");
  });
});

describe("Inadimplência: comparar 2 datas", () => {
  it("mostra o /comparar da abertura, com o aviso de data sem upload", async () => {
    abrir();
    await carregado();
    const card = secao("Comparar 2 datas");
    expect(card.getByText("De — 19/11/2026")).toBeTruthy();
    expect(card.getByText("Sem upload em 21/11/2026 — exibindo dados de 19/11/2026 (2 dias antes)")).toBeTruthy();
    expect(card.getByText("11,50%")).toBeTruthy();
    expect(card.getByText("1.150 inadimplentes")).toBeTruthy();
    expect(card.getByText("Até — 27/11/2026")).toBeTruthy();
    expect(card.getByText("+0,84%")).toBeTruthy();
    expect(card.getByText("+84 alunos")).toBeTruthy();
  });

  it("Comparar usa as datas do cartão (padrão: 7 dias atrás e hoje, como a antiga)", async () => {
    abrir();
    await carregado();
    const card = secao("Comparar 2 datas");
    expect((card.getByLabelText("Comparar de") as HTMLInputElement).value).toBe("2026-11-21");
    expect((card.getByLabelText("Comparar até") as HTMLInputElement).value).toBe("2026-11-28");
    fireEvent.change(card.getByLabelText("Comparar de"), { target: { value: "2026-11-01" } });
    fireEvent.click(card.getByRole("button", { name: "Comparar" }));
    await waitFor(() =>
      expect(urls("comparar")).toContain("/api/inadimplencia/comparar?date_a=2026-11-01&date_b=2026-11-28"),
    );
  });

  it("sem snapshot nas duas datas avisa", async () => {
    abrir({ comparar: () => json({ ...COMPARAR, a: lado({ snapshot_id: null }), b: lado({ snapshot_id: null }) }) });
    await carregado();
    expect(secao("Comparar 2 datas").getByText("Nenhum snapshot encontrado para as datas selecionadas.")).toBeTruthy();
  });

  it("Comparar não manda a data vazia (como o _doCompare)", async () => {
    abrir();
    await carregado();
    const card = secao("Comparar 2 datas");
    fireEvent.change(card.getByLabelText("Comparar de"), { target: { value: "" } });
    fireEvent.click(card.getByRole("button", { name: "Comparar" }));
    await waitFor(() => expect(urls("comparar")).toContain("/api/inadimplencia/comparar?date_b=2026-11-28"));
    fireEvent.change(card.getByLabelText("Comparar até"), { target: { value: "" } });
    fireEvent.click(card.getByRole("button", { name: "Comparar" }));
    await waitFor(() => expect(urls("comparar").filter((u) => u === "/api/inadimplencia/comparar")).toHaveLength(2));
    expect(urls("comparar").some((u) => /date_a=(&|$)|date_b=(&|$)/.test(u))).toBe(false);
  });
});

describe("Inadimplência: gráficos, tema e saída", () => {
  it("trocar o tema destrói os gráficos e desenha de novo", async () => {
    abrir();
    await carregado();
    const linha = grafico("line");
    const barras = grafico("bar");
    document.documentElement.classList.add("dark");
    try {
      await waitFor(() => expect(linha.destruido).toBe(true));
      await waitFor(() => expect(barras.destruido).toBe(true));
      expect(grafico("line")).toBeTruthy();
      expect(grafico("line")).not.toBe(linha);
      expect(grafico("bar")).not.toBe(barras);
    } finally {
      document.documentElement.classList.remove("dark");
    }
  });

  it("sair da tela destrói todos os gráficos", async () => {
    abrir();
    await carregado();
    expect(graficos.length).toBeGreaterThan(0);
    cleanup();
    expect(graficos.every((g) => g.destruido)).toBe(true);
  });

  it("os botões de faixa não põem o Aplicar em 'Aplicando…'", async () => {
    let soltar: () => void = () => {};
    abrir();
    await carregado();
    // A evolução da faixa fica pendente enquanto conferimos o botão.
    vi.mocked(globalThis.fetch).mockImplementationOnce((entrada) => {
      chamadas.push({ url: String(entrada), metodo: "GET" });
      return new Promise<Response>((r) => (soltar = () => r(json(EVOLUCAO))));
    });
    fireEvent.click(screen.getByRole("button", { name: "30d" }));
    await waitFor(() => expect(urlsDados().slice(-1)[0]).toBe("/api/inadimplencia/evolucao?days=30&recent_months=all"));
    expect(screen.getByRole("button", { name: "Aplicar" }).hasAttribute("disabled")).toBe(false);
    expect(screen.queryByRole("button", { name: "Aplicando…" })).toBeNull();
    soltar();
  });
});

describe("Inadimplência: reincidência", () => {
  it("mostra as quatro faixas e o resumo", async () => {
    abrir();
    await carregado();
    expect(cartao("1 competência").getByText("1.500")).toBeTruthy();
    expect(cartao("2 competências").getByText("300")).toBeTruthy();
    expect(cartao("3 competências").getByText("40")).toBeTruthy();
    expect(cartao("4+ competências").getByText("5")).toBeTruthy();
    expect(
      screen.getByText("1.845 RGMs únicos analisados · 2 competências consideradas: 2026-09, 2026-10"),
    ).toBeTruthy();
  });

  it("sem competência com dados", async () => {
    abrir({ reinc: () => json({ ...REINC, competencias_usadas: [], rgms_analisados: 0 }) });
    await carregado();
    expect(screen.getByText("Nenhuma competência com dados disponível.")).toBeTruthy();
  });

  it("erro do servidor aparece no resumo", async () => {
    abrir({ reinc: () => json({ error: "falhou o banco" }, 500) });
    await carregado();
    expect(await screen.findByText("Erro: falhou o banco")).toBeTruthy();
    expect(cartao("1 competência").getByText("—")).toBeTruthy();
  });
});

describe("Inadimplência: evolução e comparativo por competência", () => {
  it("gráfico de linha com as datas dd/mm e as taxas", async () => {
    abrir();
    await carregado();
    const g = grafico("line");
    expect(g.config.data.labels).toEqual(["20/11", "27/11"]);
    expect(g.config.data.datasets[0].data).toEqual([11, 12.34]);
    const tooltip = g.config.options.plugins.tooltip.callbacks;
    expect(tooltip.label({ parsed: { y: 12.34 } })).toBe(" Taxa: 12,34%");
    expect(tooltip.afterBody([{ dataIndex: 1 }])).toEqual([" Inadimplentes: 1.234", " Em curso: 10.000"]);
  });

  it("botões 7d/30d/90d/Tudo só buscam a evolução e ignoram o filtro de cima; Aplicar desliga o botão", async () => {
    abrir();
    await carregado();
    const antes = urlsDados().length;
    fireEvent.click(screen.getByRole("button", { name: "30d" }));
    await waitFor(() => expect(urlsDados().length).toBe(antes + 1));
    expect(urlsDados().slice(-1)[0]).toBe("/api/inadimplencia/evolucao?days=30&recent_months=all");
    expect(screen.getByRole("button", { name: "30d" }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.click(screen.getByRole("button", { name: "Tudo" }));
    await waitFor(() => expect(urlsDados().slice(-1)[0]).toBe("/api/inadimplencia/evolucao?days=all&recent_months=all"));
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    expect(screen.getByRole("button", { name: "Tudo" }).getAttribute("aria-pressed")).toBe("false");
    expect(urls("evolucao").filter((u) => !u.includes("por-mes")).slice(-1)[0]).toBe(
      "/api/inadimplencia/evolucao?days=all&recent_months=3",
    );
  });

  it("evolução sem pontos avisa", async () => {
    abrir({ evolucao: () => json({ points: [] }) });
    await carregado();
    expect(screen.getByText("Sem snapshots no período selecionado.")).toBeTruthy();
    expect(grafico("line")).toBeUndefined();
  });

  it("comparativo por competência: dia mais recente, barras por competência e '(últ.)' quando falta o dia", async () => {
    abrir();
    await carregado();
    const dia = screen.getByLabelText("Dia") as HTMLInputElement;
    expect(dia.value).toBe("2026-11-27");
    expect(dia.min).toBe("2026-11-20");
    expect(dia.max).toBe("2026-11-27");
    // O gráfico é redesenhado quando o dia e os snapshots terminam de chegar: espera o estado final.
    await waitFor(() => expect(grafico("bar").config.data.datasets[0].data).toEqual([9.5, 12.34]));
    let g = grafico("bar");
    expect(g.config.data.labels).toEqual(["Setembro/2026", "Outubro/2026"]);
    expect(g.config.data.datasets[0].data).toEqual([9.5, 12.34]);
    const tick = g.config.options.scales.x.ticks.callback;
    const ctxTick = { getLabelForValue: (i: number) => g.config.data.labels[i] };
    expect(tick.call(ctxTick, 0, 0)).toEqual(["Setembro/2026", "20/11 (últ.)"]);
    expect(tick.call(ctxTick, 1, 1)).toEqual(["Outubro/2026", "27/11"]);
    const after = g.config.options.plugins.tooltip.callbacks.afterBody;
    expect(after([{ dataIndex: 0, dataset: g.config.data.datasets[0] }])).toEqual([
      " Sem snapshot em 27/11/2026 — exibindo último disponível",
      " Atualizado em: 20/11/2026",
      " Inadimplentes: 950",
      " Em curso: 10.000",
    ]);

    // Trocar o dia redesenha sem buscar de novo.
    const antes = urlsDados().length;
    fireEvent.change(dia, { target: { value: "2026-11-20" } });
    await waitFor(() => expect(grafico("bar").config.data.datasets[0].data).toEqual([9.5, 11]));
    g = grafico("bar");
    expect(g.config.options.scales.x.ticks.callback.call(ctxTick, 1, 1)).toEqual(["Outubro/2026", "20/11"]);
    expect(urlsDados().length).toBe(antes);
  });

  it("comparativo sem competências avisa", async () => {
    abrir({ porMes: () => json({ competencias: [] }) });
    await screen.findByText("inad 27.11.2026.xlsx");
    expect(await screen.findByText("Sem snapshots para comparar entre competências.")).toBeTruthy();
  });
});

describe("Inadimplência: histórico e apagar", () => {
  it("tabela com data, arquivo, competência, inadimplentes, em curso e taxa", async () => {
    abrir();
    await carregado();
    const tabela = within(screen.getByRole("table"));
    const linhas = tabela.getAllByRole("row");
    expect(linhas).toHaveLength(3);
    const l1 = within(linhas[1]);
    expect(l1.getByText("27/11/2026")).toBeTruthy();
    expect(l1.getByText("Outubro/2026")).toBeTruthy();
    expect(l1.getByText("1.234")).toBeTruthy();
    expect(l1.getByText("10.000")).toBeTruthy();
    expect(l1.getByText("12,34%")).toBeTruthy();
    const l2 = within(linhas[2]);
    expect(l2.getByText("antigo.xlsx")).toBeTruthy();
    expect(l2.getByText("—")).toBeTruthy();
    expect(l2.getByText("11,00%")).toBeTruthy();
  });

  it("Apagar pede a mesma confirmação; cancelar não apaga", async () => {
    abrir();
    await carregado();
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(false);
    const linha = screen.getByText("antigo.xlsx").closest("tr") as HTMLElement;
    fireEvent.click(within(linha).getByRole("button", { name: "Apagar" }));
    expect(confirmar).toHaveBeenCalledWith("Apagar snapshot antigo.xlsx?\nEsta ação não pode ser desfeita.");
    expect(chamadas.some((c) => c.metodo === "DELETE")).toBe(false);
  });

  it("Apagar confirmado faz DELETE e recarrega a tela, competências inclusive", async () => {
    abrir();
    await carregado();
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const linha = screen.getByText("antigo.xlsx").closest("tr") as HTMLElement;
    fireEvent.click(within(linha).getByRole("button", { name: "Apagar" }));
    await waitFor(() => expect(urls("evolucao-por-mes")).toHaveLength(2));
    expect(chamadas.filter((c) => c.metodo === "DELETE").map((c) => c.url)).toEqual([
      "/api/inadimplencia/snapshot/10",
    ]);
    expect(urls("list")).toHaveLength(2);
    expect(urls("reincidencia")).toHaveLength(2);
    await waitFor(() => expect(urls("competencias")).toHaveLength(2));
  });

  it("erro ao apagar mostra o alerta com a mensagem do servidor", async () => {
    abrir({ apagar: () => json({ error: "Snapshot não encontrado" }, 404) });
    await carregado();
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const alerta = vi.spyOn(window, "alert").mockImplementation(() => {});
    const linha = screen.getByText("antigo.xlsx").closest("tr") as HTMLElement;
    fireEvent.click(within(linha).getByRole("button", { name: "Apagar" }));
    await waitFor(() => expect(alerta).toHaveBeenCalledWith("Erro: Snapshot não encontrado"));
    expect(urls("list")).toHaveLength(1);
  });
});

describe("Inadimplência: estados", () => {
  it("sem snapshots: mensagem de vazio e sem os cartões", async () => {
    abrir({ lista: () => json({ snapshots: [] }), atual: () => json({ error: "Nenhum snapshot de inadimplentes encontrado." }, 404) });
    expect(await screen.findByText("Nenhum dado de inadimplência")).toBeTruthy();
    expect(screen.getByText(/Nenhum snapshot de inadimplência foi feito ainda\./)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(cartao("Taxa atual").getByText("—")).toBeTruthy();
    // como a antiga, o comparativo por competência só busca quando há snapshots
    expect(urls("evolucao-por-mes")).toEqual([]);
  });

  it("sem snapshots na competência escolhida", async () => {
    abrir({ lista: (u) => json(u.includes("competencia=") ? { snapshots: [] } : LISTA) });
    await carregado();
    escolher("Competência", "2026-09");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect(await screen.findByText("Sem dados para Setembro/2026")).toBeTruthy();
    expect(screen.getByText(/Nenhum snapshot de inadimplência para esta competência\./)).toBeTruthy();
  });

  it("erro do servidor na lista aparece na tela", async () => {
    abrir({ lista: () => json({ error: "banco fora do ar" }, 500) });
    expect(await screen.findByText("Não foi possível carregar: banco fora do ar")).toBeTruthy();
  });

  it("403 mostra o aviso de permissão", async () => {
    abrir({ lista: () => json({ error: "x" }, 403) });
    expect(await screen.findByText(SEM_PERMISSAO)).toBeTruthy();
  });

  it("usuário comum com a página vê a mesma tela, Apagar inclusive (a antiga não tinha modo admin)", async () => {
    abrir({ admin: false });
    await carregado();
    expect(screen.getAllByRole("button", { name: "Apagar" })).toHaveLength(2);
    expect(urlsDados().slice(0, 5).sort()).toEqual([...URLS_PADRAO].sort());
  });

  it("quem não tem a página não abre a tela nem chama as APIs", async () => {
    abrir({ temPagina: false });
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
    expect(chamadas.some((c) => c.url.startsWith(PREFIXO))).toBe(false);
  });
});

// ── Aba Histórico (09/12/2026) ──────────────────────────────────────────────

const H_RODADAS = {
  rodadas: [
    { id: 2, data: "2027-01-09", arquivos: [{ competencia: "2026-08" }] },
    { id: 1, data: "2026-12-09", arquivos: [{ competencia: "2026-08" }, { competencia: "2026-03" }] },
  ],
};
const ponto = (rodada_id: number, data: string, v: Record<string, number>) => ({
  rodada_id, data, competencia: "2026-08", alunos_devendo: 0, valor_aberto: 0, media_por_aluno: 0,
  pct_recuperado_alunos: 0, pct_recuperado_valor: 0, ...v,
});
const H_RESUMO = {
  rodadas: [{ id: 1, data: "2026-12-09" }, { id: 2, data: "2027-01-09" }],
  competencias: [{ value: "2026-08", label: "Agosto/2026" }],
  series: [{
    competencia: "2026-08",
    label: "Agosto/2026",
    pontos: [
      ponto(1, "2026-12-09", { alunos_devendo: 10, valor_aberto: 1000, repasse_aberto: 300, media_por_aluno: 100 }),
      ponto(2, "2027-01-09", { alunos_devendo: 7, valor_aberto: 800, repasse_aberto: 240, media_por_aluno: 114.29, pct_recuperado_alunos: 30, pct_recuperado_valor: 25 }),
    ],
  }],
  posicao: {
    data: "2027-01-09",
    cartoes: { alunos_devendo: 7, valor_aberto: 800, pagaram: 3, valor_pago: 300, sairam: 1, sem_matricula: 0, entraram: 0, valor_recuperado: 300, repasse_aberto: 240, repasse_recuperado: 75, pagou_sem_comissao: 1 },
    tabela: [{
      competencia: "2026-08", label: "Agosto/2026", base_alunos: 10, base_valor: 1000, alunos_devendo: 7, valor_aberto: 800,
      pagaram_total: 3, sairam_total: 1, sem_matricula_total: 0, valor_recuperado: 300, pct_recuperado_alunos: 30, pct_recuperado_valor: 25,
      repasse_aberto: 240, repasse_recuperado: 75, pagou_sem_comissao: 1,
    }],
  },
  pct_repasse_especulado: 30,
  completo: true,
};
const H_ALUNOS = {
  alunos: [{ rgm: "50000001", nome: "Ana", polo: "Polo", curso: "ADM", competencia: "2026-08", valor_aberto: 0, valor_anterior: 100, situacao: "pagou", situacao_matriculado: "EM CURSO" }],
  total: 1, pagina: 1, por_pagina: 50,
};
const rotaHistorico = (resumo: unknown = H_RESUMO): Rota => (url) => {
  if (url.startsWith(PREFIXO + "historico/rodada/")) return json({ ok: true });
  if (url.startsWith(PREFIXO + "historico/rodadas")) return json(H_RODADAS);
  if (url.startsWith(PREFIXO + "historico/resumo")) return json(resumo);
  if (url.startsWith(PREFIXO + "historico/alunos")) return json(H_ALUNOS);
  return json({}, 404);
};
const urlsHistorico = (parte = "") => chamadas.filter((c) => c.url.startsWith(PREFIXO + "historico/" + parte)).map((c) => c.url);
const ultima = (l: string[]) => l[l.length - 1];
const linhasVivas = () => graficos.filter((g) => !g.destruido && g.config.type === "line");

async function abrirHistorico(resumo?: unknown) {
  abrir({ historico: rotaHistorico(resumo) });
  await carregado();
  fireEvent.click(screen.getByRole("button", { name: "Histórico" }));
}

describe("Inadimplência: seletor Atual | Histórico", () => {
  it("abre em Atual, igual a antes, sem chamar o Histórico", async () => {
    abrir({ historico: rotaHistorico() });
    await carregado();
    expect(screen.getByRole("button", { name: "Atual" }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByRole("button", { name: "Histórico" }).getAttribute("aria-pressed")).toBe("false");
    expect(urlsDados().filter((u) => !u.includes("historico/")).slice(0, 5).sort()).toEqual([...URLS_PADRAO].sort());
    expect(urlsHistorico()).toEqual([]);
  });

  it("Histórico troca os filtros de cima e não chama mais as rotas da Atual", async () => {
    await abrirHistorico();
    const antes = chamadas.filter((c) => !c.url.includes("historico/") && c.url.startsWith(PREFIXO)).length;
    expect(await screen.findByRole("group", { name: "Devendo" })).toBeTruthy();
    expect(screen.queryByLabelText("Competência")).toBeNull();
    expect(screen.queryByLabelText("Últimos meses")).toBeNull();
    expect(screen.getByRole("group", { name: "Uploads" })).toBeTruthy();
    expect(chamadas.filter((c) => !c.url.includes("historico/") && c.url.startsWith(PREFIXO)).length).toBe(antes);
    expect(urlsHistorico("resumo")).toEqual(["/api/inadimplencia/historico/resumo"]);
    fireEvent.click(screen.getByRole("button", { name: "Atual" }));
    expect(await screen.findByLabelText("Competência")).toBeTruthy();
  });

  it("cartões com a posição mais recente", async () => {
    await abrirHistorico();
    await screen.findByRole("group", { name: "Devendo" });
    expect(cartao("Devendo").getByText("7")).toBeTruthy();
    expect(cartao("Devendo").getByText("R$ 240,00 de repasse em aberto")).toBeTruthy();
    expect(cartao("Pagaram").getByText("3")).toBeTruthy();
    expect(cartao("Saíram do curso").getByText("1")).toBeTruthy();
    expect(cartao("Sem matrícula encontrada").getByText("0")).toBeTruthy();
    expect(cartao("Repasse recuperado").getByText("R$ 75,00")).toBeTruthy();
    expect(cartao("Repasse recuperado").getByText("planilha de comissão")).toBeTruthy();
    expect(screen.queryByRole("group", { name: "Valor recuperado" })).toBeNull();
    expect(screen.getByText("Posição em 09/01/2027")).toBeTruthy();
  });

  it("alunos devendo: um quadro por mês, com zoom próprio, do primeiro ao último upload; e mais dois gráficos", async () => {
    await abrirHistorico();
    await waitFor(() => expect(linhasVivas()).toHaveLength(3));
    const [alunos, valor, pct] = linhasVivas().map((g) => g.config);
    expect(alunos.data.labels).toEqual(["09/12/26", "09/01/27"]);
    expect(alunos.data.datasets[0].data).toEqual([10, 7]);
    expect(alunos.options.scales.y.min).toBeGreaterThan(0); // zoom do quadro: não começa em zero
    expect(alunos.options.scales.y.min).toBeLessThanOrEqual(7);
    const quadro = within(within(screen.getByRole("region", { name: "Alunos devendo" })).getByRole("group", { name: "Agosto/2026" }));
    expect(quadro.getByText("10 → 7")).toBeTruthy();
    expect(quadro.getByText("−30,0%")).toBeTruthy();
    expect(valor.data.datasets[0].data).toEqual([300, 240]); // repasse em aberto (30% do valor)
    expect(valor.options.scales.y.min).toBeGreaterThan(0); // zoom próprio também no valor
    expect(pct.data.datasets[0].data).toEqual([0, 30]);
    expect(pct.options.scales.y.min).toBe(0); // % nunca abaixo de zero
    const qValor = within(within(screen.getByRole("region", { name: "Repasse em aberto (R$)" })).getByRole("group", { name: "Agosto/2026" }));
    expect(qValor.getByText("R$ 300,00 → R$ 240,00")).toBeTruthy();
    expect(within(screen.getByRole("region", { name: "Repasse em aberto (R$)" })).getByText(/Especulação: 30% de repasse/)).toBeTruthy();
    expect(qValor.getByText("−20,0%")).toBeTruthy();
    const qPct = within(within(screen.getByRole("region", { name: "% recuperado" })).getByRole("group", { name: "Agosto/2026" }));
    expect(qPct.getByText("0,00% → 30,00%")).toBeTruthy();
    expect(qPct.getByText("+30,00 p.p.")).toBeTruthy();
    expect(secao("Alunos devendo")).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Valor em aberto (R$)" })).toBeNull();
    expect(secao("% recuperado")).toBeTruthy();
  });

  it("tabela por competência", async () => {
    await abrirHistorico();
    const t = await screen.findByRole("table", { name: "Recuperação por competência" });
    const linha = within(t).getByRole("row", { name: /Agosto\/2026/ });
    expect(within(linha).getByText("10 → 7")).toBeTruthy();
    expect(within(linha).getByText("30,00%")).toBeTruthy();
    expect(within(linha).getByText("25,00%")).toBeTruthy();
    expect(within(linha).getByText("R$ 240,00")).toBeTruthy(); // repasse em aberto
    expect(within(linha).getByText("R$ 75,00")).toBeTruthy(); // repasse recuperado
    expect(within(linha).getByText("1 sem comissão")).toBeTruthy();
    const cab = within(t).getAllByRole("columnheader").map((h) => h.textContent);
    expect(cab).toContain("Repasse em aberto");
    expect(cab).toContain("Repasse recuperado");
    expect(cab).not.toContain("Valor em aberto");
    expect(cab).not.toContain("Valor recuperado");
  });

  it("lista de alunos: por competência, na rodada da posição dela; troca de aba e exporta", async () => {
    await abrirHistorico();
    expect(await screen.findByText("Ana")).toBeTruthy();
    expect(urlsHistorico("alunos")).toEqual(["/api/inadimplencia/historico/alunos?rodada=2&competencia=2026-08&situacao=pagou&pagina=1"]);
    fireEvent.click(screen.getByRole("tab", { name: "Saiu do curso" }));
    await waitFor(() => expect(ultima(urlsHistorico("alunos"))).toBe("/api/inadimplencia/historico/alunos?rodada=2&competencia=2026-08&situacao=saiu&pagina=1"));
    const exportar = screen.getByRole("link", { name: "Exportar" });
    expect(exportar.getAttribute("href")).toBe("/api/inadimplencia/historico/alunos?rodada=2&competencia=2026-08&situacao=saiu&formato=csv");
  });

  it("lista: cada competência usa a rodada da sua posição (rodada que não trouxe o mês não esvazia a lista)", async () => {
    const setembro = {
      competencia: "2026-09", label: "Setembro/2026",
      pontos: [ponto(1, "2026-12-09", { competencia: "2026-09" as never, alunos_devendo: 20 })],
    };
    const resumo = {
      ...H_RESUMO,
      competencias: [...H_RESUMO.competencias, { value: "2026-09", label: "Setembro/2026" }],
      series: [...H_RESUMO.series, setembro],
      posicao: { ...H_RESUMO.posicao, tabela: [...H_RESUMO.posicao.tabela, { ...H_RESUMO.posicao.tabela[0], competencia: "2026-09", label: "Setembro/2026" }] },
    };
    await abrirHistorico(resumo);
    await screen.findByText("Ana");
    fireEvent.change(screen.getByLabelText("Competência da lista"), { target: { value: "2026-09" } });
    await waitFor(() => expect(ultima(urlsHistorico("alunos"))).toBe("/api/inadimplencia/historico/alunos?rodada=1&competencia=2026-09&situacao=pagou&pagina=1"));
  });

  it("filtro de uploads: desmarcar uma rodada e Aplicar refaz o resumo só com as marcadas", async () => {
    await abrirHistorico();
    await screen.findByRole("group", { name: "Devendo" });
    fireEvent.click(within(screen.getByRole("group", { name: "Uploads" })).getByLabelText("09/01/2027"));
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(ultima(urlsHistorico("resumo"))).toBe("/api/inadimplencia/historico/resumo?rodadas=1"));
  });

  it("filtro de semestre: lista os semestres com dados e filtra as competências dele", async () => {
    await abrirHistorico();
    await screen.findByRole("group", { name: "Devendo" });
    const sem = screen.getByLabelText("Semestre do histórico") as HTMLSelectElement;
    expect([...sem.options].map((o) => o.text)).toEqual([
      "Todos os semestres", "2º semestre/2026 (jul–dez)", "1º semestre/2026 (jan–jun)",
    ]);
    fireEvent.change(sem, { target: { value: "2026-2" } });
    const comp = screen.getByLabelText("Competências do histórico") as HTMLSelectElement;
    expect([...comp.options].map((o) => o.value)).toEqual(["", "2026-08"]);
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(ultima(urlsHistorico("resumo"))).toBe("/api/inadimplencia/historico/resumo?competencias=2026-08"));
  });

  it("repasse recuperado acima de R$ 1 milhão: forma curta no cartão e o valor inteiro embaixo", async () => {
    const posicao = { ...H_RESUMO.posicao, cartoes: { ...H_RESUMO.posicao.cartoes, repasse_recuperado: 1481267.74 } };
    await abrirHistorico({ ...H_RESUMO, posicao });
    await screen.findByRole("group", { name: "Repasse recuperado" });
    expect(cartao("Repasse recuperado").getByText("R$ 1,48 mi")).toBeTruthy();
    expect(cartao("Repasse recuperado").getByText("R$ 1.481.267,74 · planilha de comissão")).toBeTruthy();
  });

  it("quem não é admin vê só quantidades: cartões sem valores e só o bloco Alunos devendo", async () => {
    const semValores = {
      rodadas: H_RESUMO.rodadas,
      competencias: H_RESUMO.competencias,
      series: [{ competencia: "2026-08", label: "Agosto/2026", pontos: [
        { rodada_id: 1, data: "2026-12-09", competencia: "2026-08", alunos_devendo: 10, pct_recuperado_alunos: 0 },
        { rodada_id: 2, data: "2027-01-09", competencia: "2026-08", alunos_devendo: 7, pct_recuperado_alunos: 30 },
      ] }],
      posicao: {
        data: "2027-01-09",
        cartoes: { alunos_devendo: 7, pagaram: 3, sairam: 1, sem_matricula: 0, entraram: 0 },
        tabela: [{ competencia: "2026-08", label: "Agosto/2026", base_alunos: 10, alunos_devendo: 7, pagaram_total: 3,
                   sairam_total: 1, sem_matricula_total: 0, pct_recuperado_alunos: 30 }],
      },
      completo: false,
    };
    await abrirHistorico(semValores);
    await screen.findByRole("group", { name: "Devendo" });
    expect(cartao("Devendo").getByText("7")).toBeTruthy();
    expect(cartao("Devendo").queryByText(/R\$/)).toBeNull();
    expect(screen.getByRole("group", { name: "Pagaram" })).toBeTruthy();
    expect(screen.queryByRole("group", { name: "Repasse recuperado" })).toBeNull();
    expect(screen.getByRole("region", { name: "Alunos devendo" })).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Repasse em aberto (R$)" })).toBeNull();
    expect(screen.queryByRole("region", { name: "% recuperado" })).toBeNull();
    expect(screen.queryByRole("table", { name: "Recuperação por competência" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Alunos" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Apagar última rodada/ })).toBeNull();
    expect(screen.queryByText(/Repasse/)).toBeNull();
    expect(screen.queryByText(/R\$/)).toBeNull();
    expect(urlsHistorico("alunos")).toEqual([]);
  });

  it("notas sobre acordos e juros ficam visíveis", async () => {
    await abrirHistorico();
    expect(await screen.findByText("“Pagou” inclui acordos e renegociações: a planilha não diferencia.")).toBeTruthy();
    expect(screen.getByText("Repasse em aberto é especulação: 30% de repasse sobre o valor em aberto (que inclui juros).")).toBeTruthy();
    expect(screen.getByText(/Repasse recuperado é o valor real da planilha de comissão/)).toBeTruthy();
  });

  it("apagar a última rodada: confirma, chama o DELETE dela e recarrega o resumo", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    await abrirHistorico();
    await screen.findByRole("group", { name: "Devendo" });
    const resumos = urlsHistorico("resumo").length;
    fireEvent.click(screen.getByRole("button", { name: "Apagar última rodada (09/01/2027)" }));
    expect(confirmar.mock.calls[0][0]).toContain("09/01/2027");
    await waitFor(() =>
      expect(chamadas.filter((c) => c.metodo === "DELETE").map((c) => c.url)).toEqual(["/api/inadimplencia/historico/rodada/2"]),
    );
    await waitFor(() => expect(urlsHistorico("resumo").length).toBeGreaterThan(resumos));
  });

  it("apagar sem confirmar não chama nada", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(false);
    await abrirHistorico();
    await screen.findByRole("group", { name: "Devendo" });
    fireEvent.click(screen.getByRole("button", { name: "Apagar última rodada (09/01/2027)" }));
    expect(chamadas.some((c) => c.metodo === "DELETE")).toBe(false);
  });

  it("sem rodada enviada mostra o aviso", async () => {
    await abrirHistorico({ rodadas: [], competencias: [], series: [], posicao: null });
    expect(await screen.findByText("Nenhuma rodada enviada ainda")).toBeTruthy();
  });
});
