import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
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
  return { Chart, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada };
});

beforeEach(() => {
  graficos.length = 0;
  localStorage.clear();
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const CICLOS = [
  { nome: "2026/2", rematricula: 1500, total: 9 },
  { nome: "2026/1", total: 320 },
  { nome: "2025/2" },
];
const U_CICLOS = "/api/dashboard/ciclos-distinct?tipo=rematricula";
const tl = (gran: string, extra = "") => `/api/dashboard/timeline?granularity=${gran}&scope=rematricula${extra}`;

const MENSAL = { periods: ["2026-10", "2026-11"], series: { rematricula: [10, 30] }, range: { from: "2026-10-01", to: "2026-11-30" } };
const DIARIO = { periods: ["2026-11-01", "2026-11-02", "2026-11-03"], series: { rematricula: [0, 4, 10] }, range: { from: "2026-11-01", to: "2026-11-03" } };

function api(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return (c: Chamada) => {
    const e = extra(c);
    if (e) return e;
    if (c.url === U_CICLOS) return json(CICLOS);
    if (c.url.startsWith("/api/dashboard/timeline?granularity=month")) return json(MENSAL);
    if (c.url.startsWith("/api/dashboard/timeline?granularity=day")) return json(DIARIO);
    return undefined;
  };
}
const timeline = (c: Chamada[]) => c.filter((x) => x.url.startsWith("/api/dashboard/timeline"));

describe("Rematrícula", () => {
  it("abre: ciclos uma vez, depois mensal e diária com o ciclo mais recente", async () => {
    const c = abrirTela("rematricula", api());
    await waitFor(() => expect(timeline(c).length).toBe(2), { timeout: 5000 });
    expect(c.filter((x) => x.url === U_CICLOS).length).toBe(1);
    expect(timeline(c).map((x) => x.url).sort()).toEqual([tl("day", "&ciclo=2026%2F2"), tl("month", "&ciclo=2026%2F2")].sort());
    expect(timeline(c).every((x) => x.metodo === "GET")).toBe(true);
    expect(((await screen.findByLabelText("Ciclo destino")) as HTMLSelectElement).value).toBe("2026/2");
    expect(screen.getByRole("option", { name: "2026/2 (1.500 rematr.)" })).toBeTruthy();
    expect(screen.getByRole("option", { name: "2026/1 (320 rematr.)" })).toBeTruthy();
    expect(screen.getByRole("option", { name: "2025/2" })).toBeTruthy();
    expect(localStorage.getItem("dash_ciclo_v2")).toBe("2026/2");
  });

  it("mostra total, média por dia com dado e pico a partir da série diária", async () => {
    abrirTela("rematricula", api());
    await waitFor(() => expect(screen.getByText("14").getAttribute("data-teste")).toBe("hero-total"), { timeout: 5000 });
    expect(screen.getByText("7/dia")).toBeTruthy();
    expect(screen.getByText("10").getAttribute("data-teste")).toBe("hero-pico");
    expect(screen.getByText("ciclo 2026/2 · 2026-11-01 → 2026-11-03")).toBeTruthy();
    await waitFor(() => expect(graficos.length).toBe(2));
    const diario = graficos.find((g) => g.config.data.labels.length === 3)!;
    expect(diario.config.data.labels).toEqual(["1/11", "2/11", "3/11"]);
    expect(diario.config.data.datasets[0].data).toEqual([0, 4, 10]);
    const mensal = graficos.find((g) => g.config.data.labels.length === 2)!;
    expect(mensal.config.data.labels).toEqual(["out 2026", "nov 2026"]);
    expect(mensal.config.data.datasets[0].label).toBe("Rematrículas concluídas");
  });

  it("usa o ciclo salvo se ele ainda existe", async () => {
    localStorage.setItem("dash_ciclo_v2", "2026/1");
    const c = abrirTela("rematricula", api());
    await waitFor(() => expect(timeline(c).length).toBe(2), { timeout: 5000 });
    expect(timeline(c).every((x) => x.url.includes("ciclo=2026%2F1"))).toBe(true);
  });

  it("ciclo salvo que não existe mais cai no mais recente", async () => {
    localStorage.setItem("dash_ciclo_v2", "1999/1");
    const c = abrirTela("rematricula", api());
    await waitFor(() => expect(timeline(c).length).toBe(2), { timeout: 5000 });
    expect(timeline(c).every((x) => x.url.includes("ciclo=2026%2F2"))).toBe(true);
  });

  it("trocar nível e datas refaz as duas consultas com os parâmetros na ordem da antiga; Pós vira Veteranos", async () => {
    const c = abrirTela("rematricula", api());
    await waitFor(() => expect(timeline(c).length).toBe(2), { timeout: 5000 });
    fireEvent.change(screen.getByLabelText("Nível"), { target: { value: "Pós-Graduação" } });
    await waitFor(() => expect(timeline(c).length).toBe(4));
    fireEvent.change(screen.getByLabelText("De"), { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Até"), { target: { value: "2026-11-30" } });
    await waitFor(() => expect(timeline(c).length).toBe(8));
    const ultimas = timeline(c).slice(-2).map((x) => x.url);
    expect(ultimas).toContain(tl("month", "&nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o&ciclo=2026%2F2&from=2026-11-01&to=2026-11-30"));
    expect(ultimas).toContain(tl("day", "&nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o&ciclo=2026%2F2&from=2026-11-01&to=2026-11-30"));
    await waitFor(() => expect(graficos.some((g) => g.config.data.datasets[0].label === "Veteranos")).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: "Limpar datas" }));
    await waitFor(() => expect((screen.getByLabelText("De") as HTMLInputElement).value).toBe(""));
  });

  it("clicar num mês abre os dias dele e Voltar retorna", async () => {
    const c = abrirTela("rematricula", api());
    await waitFor(() => expect(graficos.length).toBe(2), { timeout: 5000 });
    const mensal = graficos.find((g) => g.config.data.labels.length === 2)!;
    mensal.config.options.onClick({}, [{ index: 1 }]);
    await waitFor(() => expect(c.some((x) => x.url === tl("day", "&ciclo=2026%2F2&from=2026-11-01&to=2026-11-30"))).toBe(true));
    expect(await screen.findByRole("button", { name: /Voltar/ })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Voltar/ }));
    await waitFor(() => expect(screen.queryByRole("button", { name: /Voltar/ })).toBeNull());
  });

  it("erro do servidor na linha do tempo aparece na tela", async () => {
    abrirTela("rematricula", api((c) => (c.url.startsWith("/api/dashboard/timeline") ? json({ error: "banco fora" }, 500) : undefined)));
    expect((await screen.findAllByRole("alert", {}, { timeout: 5000 })).some((a) => a.textContent === "Não foi possível carregar: banco fora")).toBe(true);
  });

  it("erro nos ciclos aparece e as consultas seguem sem ciclo", async () => {
    const c = abrirTela("rematricula", api((x) => (x.url === U_CICLOS ? json({ error: "falhou" }, 500) : undefined)));
    expect((await screen.findByText("Não foi possível carregar os ciclos: falhou", {}, { timeout: 5000 })).textContent).toBeTruthy();
    await waitFor(() => expect(timeline(c).length).toBe(2));
    expect(timeline(c).map((x) => x.url).sort()).toEqual([tl("day"), tl("month")].sort());
  });

  it("sem a página na lista do usuário, não abre a tela nem consulta", async () => {
    const c = abrirTela("rematricula", api(), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 300));
    expect(screen.queryByLabelText("Ciclo destino")).toBeNull();
    expect(c.filter((x) => x.url === U_CICLOS || x.url.startsWith("/api/dashboard/timeline"))).toEqual([]);
  });
});
