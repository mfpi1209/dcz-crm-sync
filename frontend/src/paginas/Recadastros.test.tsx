import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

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
  return { Chart, DoughnutController: nada, ArcElement: nada, Tooltip: nada, Legend: nada };
});

const hoje = () => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Sao_Paulo" }).format(new Date());
const URL_HOJE = () => `/api/recadastros?from=${hoje()}&to=${hoje()}`;
const DADOS = { status: "OK", data: [{ origem: "site <b>x</b>", total_recadastros: 30 }, { site: "app", total: "10" }] };

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  graficos.length = 0;
});

const abrir = (r: (c: Chamada) => Response | undefined, admin = true, paginas?: string[]) => abrirTela("recadastros", r, admin, paginas);
const card = (k: string) => document.querySelector(`[data-card="${k}"]`)?.textContent;
const lerApi = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/recadastros"));

describe("Recadastros", () => {
  it("carrega hoje a hoje e mostra cartões, tabela e gráfico", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/recadastros") ? json(DADOS) : undefined));
    expect(await screen.findByRole("cell", { name: "site <b>x</b>" })).toBeTruthy();
    expect(lerApi(ch).map((c) => c.url)).toEqual([URL_HOJE()]);
    expect(document.querySelector("main b")).toBeNull();
    expect(card("total")).toBe("40");
    expect(card("origens")).toBe("2");
    expect(card("topo")).toBe("site <b>x</b>");
    expect(screen.getByText("30 recadastros")).toBeTruthy();
    expect(screen.getByText("75.0%")).toBeTruthy();
    expect(screen.getByText("25.0%")).toBeTruthy();
    await waitFor(() => expect(graficos).toHaveLength(1));
    expect(graficos[0].config.type).toBe("doughnut");
    expect(graficos[0].config.data.labels).toEqual(["site <b>x</b>", "app"]);
    expect(graficos[0].config.data.datasets[0].data).toEqual([30, 10]);
  });

  it("legenda usa a cor de texto dos gráficos e redesenha ao trocar o tema", async () => {
    document.documentElement.style.setProperty("--grafico-texto", "#9aabc3");
    abrir(() => json(DADOS));
    await waitFor(() => expect(graficos).toHaveLength(1));
    const labels = graficos[0].config.options.plugins.legend.labels;
    const itens = labels.generateLabels({ data: graficos[0].config.data });
    expect(itens.map((i: any) => i.fontColor)).toEqual(["#9aabc3", "#9aabc3"]);
    expect(itens.map((i: any) => i.text)).toEqual(["site <b>x</b> (75.0%)", "app (25.0%)"]);
    document.documentElement.classList.toggle("dark");
    await waitFor(() => expect(graficos).toHaveLength(2));
    expect(graficos[0].destruido).toBe(true);
    document.documentElement.classList.toggle("dark");
    document.documentElement.style.removeProperty("--grafico-texto");
  });

  it("Atualizar com novo período refaz a chamada com from e to", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/recadastros") ? json(DADOS) : undefined));
    await screen.findByRole("cell", { name: "app" });
    const [ini, fim] = Array.from(document.querySelectorAll('input[type="date"]')) as HTMLInputElement[];
    fireEvent.change(ini, { target: { value: "2026-11-01" } });
    fireEvent.change(fim, { target: { value: "2026-11-15" } });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(lerApi(ch)).toHaveLength(2));
    expect(lerApi(ch)[1].url).toBe("/api/recadastros?from=2026-11-01&to=2026-11-15");
    expect(await screen.findByText("Período: 01/11/2026 até 15/11/2026")).toBeTruthy();
  });

  it("Atualizar no mesmo período chama de novo", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/recadastros") ? json(DADOS) : undefined));
    await screen.findByRole("cell", { name: "app" });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(lerApi(ch)).toHaveLength(2));
  });

  it("sem recadastros avisa e mostra estado vazio", async () => {
    abrir((c) => (c.url.startsWith("/api/recadastros") ? json({ status: "OK", data: [] }) : undefined));
    expect(await screen.findByText("Nenhum recadastro encontrado para o período selecionado.")).toBeTruthy();
    expect(card("topo")).toBe("—");
    expect(screen.getByText("Nenhum dado encontrado para exibir.")).toBeTruthy();
    expect(graficos).toHaveLength(0);
  });

  it("status ERROR do webhook aparece na tela", async () => {
    abrir((c) => (c.url.startsWith("/api/recadastros") ? json({ data: [], status: "TIMEOUT", error: "Webhook não respondeu a tempo" }) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Webhook não respondeu a tempo");
  });

  it("erro HTTP do servidor aparece na tela", async () => {
    abrir((c) => (c.url.startsWith("/api/recadastros") ? json({ error: "quebrou" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("quebrou");
  });

  it("sem a página no /api/me não abre a tela nem chama a API", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/recadastros") ? json(DADOS) : undefined), false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 30));
    expect(screen.queryByText("Distribuição por Origem")).toBeNull();
    expect(lerApi(ch)).toHaveLength(0);
  });
});
