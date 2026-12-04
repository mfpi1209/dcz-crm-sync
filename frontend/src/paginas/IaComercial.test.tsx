import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { hojeIso, somarDias } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";
import { SUPABASE_KEY, SUPABASE_URL, agruparErros, custoBRL, impressao, mensagensPorDia, urlMensagens } from "./ia-comercial/calculo";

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
  return { Chart, ArcElement: nada, DoughnutController: nada, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada, Legend: nada, Filler: nada };
});

const HOJE = hojeIso();
const INI = somarDias(HOJE, -6);
const URL_7 = urlMensagens(INI, HOJE);

const agora = new Date();
const iso = (minAtras: number) => new Date(agora.getTime() - minAtras * 60000).toISOString();
const LINHAS = [
  {
    id: "EX-1",
    created_at: iso(30),
    user_message: "Quanto custa Direito?",
    model: "gpt-4.1-mini",
    steps: [1],
    tool_calls: [{ tool: "buscar_precos" }, { name: "buscar_informacoes" }],
    response: "R$ 100",
    error: null,
    total_duration_ms: 2000,
    usage: { total_tokens: 2000, prompt_tokens: 1000000, completion_tokens: 0, _meta: { embeddingsUsage: [{ model: "text-embedding-3-small", usage: { prompt_tokens: 1000000, total_tokens: 1000000 } }] } },
  },
  {
    id: "EX-2",
    created_at: iso(60),
    user_message: "<b>oi</b>",
    model: "gpt-4.1-mini",
    steps: [],
    tool_calls: { calls: [{ tool: "buscar_precos" }, { tool: "ferramenta_nova" }] },
    response: null,
    error: "Timeout 504 na EX-99 <i>x</i>\nlinha 2",
    total_duration_ms: 4000,
    usage: { total_tokens: 1000 },
  },
  {
    id: "EX-3",
    created_at: iso(120),
    user_message: null,
    model: null,
    steps: [],
    tool_calls: null,
    response: null,
    error: "Timeout 777 na EX-5 <i>x</i>",
    total_duration_ms: null,
    usage: null,
  },
];

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "ia_comercial",
    (c) => {
      const r = resposta(c);
      if (r) return r;
      if (c.url.startsWith(SUPABASE_URL)) return json(LINHAS);
      return undefined;
    },
    admin,
    paginas,
  );
}
const sb = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith(SUPABASE_URL));
const valor = (titulo: string) => document.querySelector(`[data-kpi="${titulo}"] [data-valor]`)?.textContent;

describe("IA Comercial", () => {
  it("consulta o Supabase uma vez ao abrir, com a chave anônima e a janela de 7 dias", async () => {
    const ch = abrir();
    await waitFor(() => expect(valor("Mensagens")).toBe("3"));
    expect(sb(ch).map((c) => c.url)).toEqual([URL_7]);
    expect(URL_7).toContain(`created_at=gte.${encodeURIComponent(INI + "T00:00:00")}`);
    expect(URL_7).toContain(`created_at=lte.${encodeURIComponent(HOJE + "T23:59:59.999")}`);
    expect(URL_7).toContain("&order=created_at.desc&limit=500");
    const init = vi.mocked(globalThis.fetch).mock.calls.find((a) => String(a[0]).startsWith(SUPABASE_URL))![1] as RequestInit;
    expect(init.headers).toEqual({ apikey: SUPABASE_KEY, Authorization: `Bearer ${SUPABASE_KEY}` });
    expect(document.querySelector('[data-ia="total"]')?.textContent).toBe("3 mensagens");
    expect(document.querySelector('[data-ia="periodo"]')?.textContent).toBe(`${INI.split("-").reverse().join("/")} — ${HOJE.split("-").reverse().join("/")}`);
  });

  it("KPIs: tokens, custo (orquestrador + extras), tempo médio e erros", async () => {
    abrir();
    await waitFor(() => expect(valor("Mensagens")).toBe("3"));
    expect(valor("Tokens usados")).toBe("3.00k");
    // 1M tokens de prompt no gpt-4.1-mini (US$ 0,40) + 1M de embedding (US$ 0,02), a R$ 5,50
    expect(valor("Custo estimado")).toBe((2.31).toLocaleString("pt-BR", { style: "currency", currency: "BRL" }));
    expect(valor("Tempo médio")).toBe("3.0s");
    expect(valor("Erros")).toBe("2");
    expect(screen.getByText("66.7% do total")).toBeTruthy();
    const orq = document.querySelector('[data-componente="orch"]')?.textContent ?? "";
    expect(orq).toContain("gpt-4.1-mini · 3.000 tokens");
    expect(orq).toContain("R$");
    expect(document.querySelector('[data-componente="em"]')?.textContent).toContain("text-embedding-3-small · 1.000.000 tokens");
    expect(document.querySelector('[data-componente="qr"]')?.textContent).toContain("—");
  });

  it("erros: agrupa pela impressão, mostra texto sem HTML e o banner das últimas 24h", async () => {
    abrir();
    const banner = await screen.findByText(/Atenção: 2 erros nas últimas 24h\./);
    expect(banner.textContent).toContain('Padrão dominante: "Timeout N na EX-X <i>x</i>" (2× nas últimas 24h).');
    expect(document.querySelector("main i")).toBeNull();
    expect(document.querySelectorAll("[data-grupo-erro]")).toHaveLength(1);
    expect(document.querySelector("[data-grupo-erro]")?.textContent).toContain("2 ocorrências");
    expect(document.querySelector('[data-ia="erros-total"]')?.textContent).toBe("2 no período");
    fireEvent.click(screen.getByRole("button", { name: "Ver todos os 2 erros" }));
    expect(within(document.querySelector("[data-todos-erros]") as HTMLElement).getAllByText(/Timeout/)).toHaveLength(2);
    fireEvent.click(screen.getByRole("button", { name: "Ocultar" }));
    expect(document.querySelector("[data-todos-erros]")).toBeNull();
  });

  it("Ver execução abre o JSON como texto e fecha no X, no Esc e fora", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("button", { name: "Ver execução" }));
    const dlg = screen.getByRole("dialog");
    expect(within(dlg).getByText(/Execução EX-2/)).toBeTruthy();
    expect(within(dlg).getByText(/· ERRO/)).toBeTruthy();
    expect(document.querySelector("[data-exec-json]")?.textContent).toContain('"error": "Timeout 504 na EX-99 <i>x</i>\\nlinha 2"');
    fireEvent.click(screen.getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Ver execução" }));
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("tópicos e tools: contam as duas formas de tool_calls e traduzem os nomes", async () => {
    abrir();
    await waitFor(() => expect(document.querySelector('[data-topico="Pediu preço"]')).toBeTruthy());
    expect(document.querySelector('[data-topico="Pediu preço"]')?.textContent).toContain("2");
    expect(document.querySelector('[data-topico="Pediu preço"]')?.textContent).toContain("50%");
    expect(document.querySelector('[data-topico="ferramenta_nova"]')).toBeTruthy();
    expect(document.querySelector('[data-ia="topicos-total"]')?.textContent).toBe("3");
    expect(document.querySelector('[data-ia="tools-total"]')?.textContent).toBe("4 chamadas");
    expect(document.querySelector('[data-tool="buscar_precos"]')?.textContent).toContain("Buscar Preços");
    expect(document.querySelector('[data-tool="buscar_precos"]')?.textContent).toContain("50.0%");
    const rosca = graficos.find((g) => g.config.type === "doughnut")!.config;
    expect(rosca.data.datasets[0].data).toEqual([2, 1, 1]);
    expect(rosca.options.plugins.legend.display).toBe(false);
  });

  it("gráfico de mensagens por dia tem um ponto por dia do período", async () => {
    abrir();
    const ultima = () => graficos.filter((g) => g.config.type === "line").pop()?.config;
    await waitFor(() => expect((ultima()?.data.datasets[0].data as number[] | undefined)?.reduce((a, b) => a + b, 0)).toBe(3));
    expect(ultima().data.labels).toHaveLength(7);
  });

  it("atalho e datas refazem a consulta; mudar a data apaga o atalho; Atualizar refaz", async () => {
    const ch = abrir();
    await waitFor(() => expect(valor("Mensagens")).toBe("3"));
    fireEvent.click(screen.getByRole("button", { name: "Hoje" }));
    await waitFor(() => expect(sb(ch).map((c) => c.url)).toContain(urlMensagens(HOJE, HOJE)));
    expect(screen.getByRole("button", { name: "Hoje" }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.click(screen.getByRole("button", { name: "30 dias" }));
    await waitFor(() => expect(sb(ch).map((c) => c.url)).toContain(urlMensagens(somarDias(HOJE, -29), HOJE)));
    fireEvent.change(screen.getByLabelText("Data inicial"), { target: { value: somarDias(HOJE, -2) } });
    await waitFor(() => expect(sb(ch).map((c) => c.url)).toContain(urlMensagens(somarDias(HOJE, -2), HOJE)));
    expect(screen.getByRole("button", { name: "30 dias" }).getAttribute("aria-pressed")).toBe("false");
    const n = sb(ch).length;
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(sb(ch)).toHaveLength(n + 1));
  });

  it("falha do Supabase aparece na tela e zera os números", async () => {
    abrir((c) => (c.url.startsWith(SUPABASE_URL) ? json({ message: "RLS" }, 401) : undefined));
    expect((await screen.findByRole("alert")).textContent).toBe("Não consegui acessar a tabela mensagens_ia (HTTP 401). A leitura pública foi fechada em 04/12 (tela aposentada); para voltar a usar, leve a leitura para o servidor.");
    expect(valor("Mensagens")).toBe("0");
    expect(screen.getByText("Nenhum erro na janela selecionada.")).toBeTruthy();
    expect(screen.getByText("Sem tools chamadas no período.")).toBeTruthy();
  });

  it("período sem mensagens mostra os vazios", async () => {
    abrir((c) => (c.url.startsWith(SUPABASE_URL) ? json([]) : undefined));
    expect(await screen.findByText("Sem tópicos no período.")).toBeTruthy();
    expect(valor("Tempo médio")).toBe("0.0s");
    expect(document.querySelector('[data-ia="total"]')?.textContent).toBe("0 mensagens");
    expect(document.querySelector('[data-ia="banner"]')).toBeNull();
  });

  it("sem a página no /api/me não abre a tela nem consulta o Supabase", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 30));
    expect(screen.queryByText("Custo por componente")).toBeNull();
    expect(sb(ch)).toHaveLength(0);
  });
});

describe("IA Comercial: regras puras", () => {
  it("custo por modelo (modelo desconhecido custa zero)", () => {
    expect(custoBRL({ prompt_tokens: 1_000_000, completion_tokens: 1_000_000 }, "gpt-4o")).toBeCloseTo((2.5 + 10) * 5.5);
    expect(custoBRL({ prompt_tokens: 1_000_000 }, "modelo-x")).toBe(0);
  });
  it("impressão do erro: primeira linha, números e ids trocados", () => {
    expect(impressao("Falha 12 em EX-abc-9\nresto")).toBe("Falha N em EX-X");
  });
  it("agrupamento limita a 5 grupos e ordena pela contagem", () => {
    const e = (id: number, error: string) => ({ id, timestamp: new Date().toISOString(), error, userMessage: null, model: null, steps: null, toolCalls: null, response: null, totalDurationMs: null, usage: {}, aiMeta: null });
    const execs = [e(1, "a"), e(2, "b"), e(3, "b"), e(4, "c"), e(5, "d"), e(6, "e"), e(7, "f"), e(8, "g")];
    const r = agruparErros(execs);
    expect(r.grupos).toHaveLength(5);
    expect(r.grupos[0].impressao).toBe("b");
  });
  it("mais de 14 dias agrupa em blocos de ceil(dias/14)", () => {
    const r = mensagensPorDia([], "2026-11-01", "2026-11-30");
    expect(r).toHaveLength(10); // 30 dias em blocos de 3
  });
});
