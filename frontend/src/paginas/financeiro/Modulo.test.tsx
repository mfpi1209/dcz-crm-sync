import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ModuloFinanceiro } from "./Modulo";
import { SimulacaoRapida } from "./SimRapida";
import { TUTORIAL_MODULO } from "./tutoriais";

vi.mock("chart.js", () => {
  class Chart { static register() {} destroy() {} }
  return { Chart, BarController: {}, BarElement: {}, BubbleController: {}, CategoryScale: {}, Legend: {}, LinearScale: {}, LineController: {}, LineElement: {}, PointElement: {}, Tooltip: {}, Filler: {}, ArcElement: {}, DoughnutController: {} };
});

function servidor(rota: (url: string, init?: RequestInit) => unknown) {
  const f = vi.fn(async (url: string, init?: RequestInit) =>
    new Response(JSON.stringify(rota(String(url), init)), { status: 200, headers: { "Content-Type": "application/json" } }));
  vi.stubGlobal("fetch", f);
  return f;
}
function montar(no: ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{no}</QueryClientProvider>);
}
afterEach(() => { cleanup(); vi.unstubAllGlobals(); window.history.replaceState(null, "", "/"); });
const STATUS = (perm: Record<string, boolean>) => ({ ok: true, instalado: true, permissoes: perm, parametros: {} });
const M = (valor: unknown, extra = {}) => ({ nome: "x", valor, unidade: "brl", status: valor === null ? "indisponivel" : "ok", motivo: valor === null ? "custo do mês não lançado" : undefined, ...extra });

describe("Módulo financeiro redesenhado", () => {
  it("mostra só as áreas que a permissão libera", async () => {
    servidor((url) => (url.endsWith("/status") ? STATUS({ financeiro_simulador: true }) : { ok: true, data: {} }));
    montar(<ModuloFinanceiro area="visao" />);
    expect(await screen.findByRole("button", { name: /Simuladores/ })).toBeTruthy();
    expect(screen.queryByRole("button", { name: /Visão geral/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /Administração/ })).toBeNull();
  });

  it("todas as áreas têm tutorial", () => {
    ["visao", "vida", "rentabilidade", "marketing", "receitas", "simuladores", "admin"].forEach((a) => expect(TUTORIAL_MODULO.abas[a]?.passos.length).toBeGreaterThan(0));
  });

  it("visão geral: período vazio dá estado vazio e CAC sem custo aparece como sem dados, nunca zero", async () => {
    const vazio = { ok: true, data: { total: { matriculas_validas: 0, indicadores: {}, custos_centavos: {}, totais_centavos: {} }, comparacao: { indicadores: {} } } };
    let resp: unknown = vazio;
    servidor((url) => (url.endsWith("/status") ? STATUS({ financeiro_dashboards: true }) : url.includes("/dash/executiva") ? resp : { ok: true, data: {} }));
    const r = montar(<ModuloFinanceiro area="visao" />);
    expect(await screen.findByText(/Nenhuma matrícula confirmada/)).toBeTruthy();
    r.unmount();
    resp = { ok: true, data: {
      coorte_de: "2026-06-01", coorte_ate: "2026-11-01", data_corte: "2026-12-09",
      total: { matriculas_validas: 10, matriculas_midia: 4, indicadores: { cac_midia: M(null), resultado_apos_aquisicao: M(null) },
        custos_centavos: { aquisicao_total: null, midia: null }, totais_centavos: { comissao_reportada: 100000, repasse_caixa: null } },
      comparacao: { coorte_de: "2026-01-01", coorte_ate: "2026-05-01", matriculas_validas: 8, indicadores: {} },
      evolucao: [], por_mes_pagamento: [], cascata: [], avisos: [],
    } };
    montar(<ModuloFinanceiro area="visao" />);
    expect(await screen.findByText("Matrículas confirmadas")).toBeTruthy();
    expect(screen.getAllByText("sem dados").length).toBeGreaterThan(0);
    expect(screen.getAllByText("custo do mês não lançado").length).toBeGreaterThan(0);
    expect(screen.queryByText("R$ 0,00")).toBeNull();
    expect(screen.getByText("não conciliado")).toBeTruthy();
  });

  it("trocar de área atualiza a URL", async () => {
    servidor((url) => (url.endsWith("/status") ? STATUS({ financeiro_dashboards: true, financeiro_simulador: true }) : { ok: true, data: {} }));
    montar(<ModuloFinanceiro area="visao" />);
    fireEvent.click(await screen.findByRole("button", { name: /Simuladores/ }));
    expect(window.location.search).toContain("area=simuladores");
  });
});

describe("Simulação rápida", () => {
  it("manda as três premissas ao servidor e mostra o caso obrigatório", async () => {
    const f = servidor(() => ({ ok: true, data: { natureza: "hipotese_simplificada", matriculas: 625, contribuicao: "268750.00", resultado_apos_aquisicao: "193750.00", ltv_cac: "3.58", investimento_usado: "75000.00" } }));
    montar(<SimulacaoRapida />);
    expect(await screen.findByText("625")).toBeTruthy();
    const corpo = JSON.parse(String((f.mock.calls[f.mock.calls.length - 1][1] as RequestInit).body));
    expect(corpo).toEqual({ orcamento: "75000", cac: "120", ltv: "430" });
    expect(screen.getByText(/193\.750/)).toBeTruthy();
    expect(screen.getByText(/3,58x/)).toBeTruthy();
  });

  it("premissa inválida limpa o resultado anterior (não mostra número velho)", async () => {
    let n = 0;
    servidor(() => (n++ === 0
      ? { ok: true, data: { matriculas: 625, contribuicao: "1", resultado_apos_aquisicao: "1", ltv_cac: "3.58", investimento_usado: "1" } }
      : { ok: false, error: "CAC precisa ser maior que zero." }));
    montar(<SimulacaoRapida />);
    expect(await screen.findByText("625")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("CAC operacional"), { target: { value: "0" } });
    expect(await screen.findByText("CAC precisa ser maior que zero.")).toBeTruthy();
    await waitFor(() => expect(screen.queryByText("625")).toBeNull());
  });
});
