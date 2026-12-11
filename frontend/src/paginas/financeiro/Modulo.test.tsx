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
    fireEvent.click(await screen.findByText("Análise por coorte de matrículas (CAC, LTV, permanência, payback)"));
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
    fireEvent.click(await screen.findByText("Análise por coorte de matrículas (CAC, LTV, permanência, payback)"));
    expect((await screen.findAllByText("Matrículas")).length).toBeGreaterThan(0);
    expect(screen.getAllByText("sem dados").length).toBeGreaterThan(0);
    expect(screen.getAllByText("custo do mês não lançado").length).toBeGreaterThan(0);
    expect(screen.queryByText("R$ 0,00")).toBeNull();
    expect(screen.getByText("não conciliado")).toBeTruthy();
  });

  it("visão geral abre no resultado do mês do repasse; sem despesas o resultado é desconhecido, nunca zero", async () => {
    const pedidos: string[] = [];
    const bloco = (mes: string, extra: object = {}) => ({ mes, tem_relatorio: true, repasse_centavos: 150000, alunos_pagantes: 10,
      repasse_medio_centavos: 15000, pago_alunos_centavos: 500000, despesas_centavos: null, resultado_centavos: null, matriculas_novas: 3, ...extra });
    servidor((url) => {
      pedidos.push(url);
      if (url.endsWith("/status")) return STATUS({ financeiro_dashboards: true });
      if (url.includes("/mes")) return { ok: true, data: { mes: "2026-11", ultimo_mes_com_repasse: "2026-11", atual: bloco("2026-11"),
        anterior: bloco("2026-10", { despesas_centavos: 50000, resultado_centavos: 100000 }), serie: [bloco("2026-10"), bloco("2026-11")],
        despesas_por_classe: [], avisos: ["Nenhuma despesa lançada com competência neste mês: o resultado fica desconhecido (Receitas e despesas)."] } };
      return { ok: true, data: {} };
    });
    montar(<ModuloFinanceiro area="visao" />);
    expect(await screen.findByText("Resultado do repasse de novembro de 2026")).toBeTruthy();
    expect(screen.getByText("desconhecido")).toBeTruthy();
    expect(screen.getAllByText("não lançadas").length).toBeGreaterThan(0);
    expect(screen.queryByText("R$ 0,00")).toBeNull();
    // a análise por coorte fica recolhida: não calcula até abrir
    expect(pedidos.some((u) => u.includes("/dash/executiva"))).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "Mês anterior" }));
    await waitFor(() => expect(pedidos.some((u) => u.includes("/mes?mes=2026-10"))).toBe(true));
  });

  it("filtro de ciclo pede os meses do ciclo e mostra o total dele", async () => {
    const pedidos: string[] = [];
    const bloco = (mes: string) => ({ mes, tem_relatorio: true, repasse_centavos: 150000, alunos_pagantes: 10, repasse_medio_centavos: 15000,
      pago_alunos_centavos: 500000, despesas_centavos: 50000, resultado_centavos: 100000, matriculas_novas: 3 });
    const ciclos = [{ nome: "26.1", rotulo: "2026/1", inicio: "2026-01", fim: "2026-06" }, { nome: "25.2", rotulo: "2025/2", inicio: "2025-07", fim: "2025-12" }];
    servidor((url) => {
      pedidos.push(url);
      if (url.endsWith("/status")) return STATUS({ financeiro_dashboards: true });
      if (url.includes("/mes")) {
        const comCiclo = url.includes("ciclo=26.1");
        return { ok: true, data: { mes: comCiclo ? "2026-06" : "2026-11", ultimo_mes_com_repasse: "2026-11", ciclos,
          ciclo: comCiclo ? ciclos[0] : null, atual: bloco("2026-06"), anterior: bloco("2026-05"), serie: [bloco("2026-05"), bloco("2026-06")],
          total: { repasse_centavos: 300000, despesas_centavos: 100000, resultado_centavos: 200000, meses: 6, meses_com_relatorio: 2, meses_completos: 2, matriculas_novas: 6 },
          despesas_por_classe: [], avisos: [] } };
      }
      return { ok: true, data: {} };
    });
    montar(<ModuloFinanceiro area="visao" />);
    await screen.findByText("Resultado do repasse de novembro de 2026");
    const sel = screen.getByLabelText("Ciclo");
    expect(screen.queryByLabelText("Total do ciclo")).toBeNull();
    fireEvent.change(sel, { target: { value: "26.1" } });
    await waitFor(() => expect(pedidos.some((u) => u.includes("/mes?ciclo=26.1"))).toBe(true));
    const total = await screen.findByLabelText("Total do ciclo");
    expect(total.textContent).toContain("Ciclo 2026/1");
    expect(total.textContent).toContain("R$");
    expect(screen.getByText("Meses do ciclo 2026/1")).toBeTruthy();
    expect(screen.queryByText("Último repasse")).toBeNull();
  });

  it("separa reportada, recebido e estimado; confere o mês e compara ciclos só no período comparável", async () => {
    const pedidos: [string, RequestInit | undefined][] = [];
    const bloco = (mes: string) => ({ mes, tem_relatorio: true, repasse_centavos: 600000, repasse_recebido_centavos: 250000,
      repasse_a_receber_centavos: 350000, alunos_pagantes: 10, repasse_medio_centavos: 60000, despesas_centavos: 300000,
      resultado_centavos: 300000, margem_pct: 50, matriculas_novas: 3, fechamento: "provisorio" });
    const ciclos = [{ nome: "26.2", rotulo: "2026/2", inicio: "2026-07", fim: "2026-12" }, { nome: "26.1", rotulo: "2026/1", inicio: "2026-01", fim: "2026-06" }];
    const ciclo = (nome: string, rotulo: string, meses: number) => ({ nome, rotulo, meses: 6, meses_completos: meses, meses_conferidos: 0,
      situacao: meses === 6 ? "completo" : "incompleto", total: { repasse_centavos: 100, repasse_recebido_centavos: 50, despesas_centavos: 50, resultado_centavos: 50, margem_pct: 50 },
      comparavel: { resultado_centavos: 40000, margem_pct: 40 }, serie: [] });
    servidor((url, init) => {
      pedidos.push([url, init]);
      if (url.endsWith("/status")) return STATUS({ financeiro_dashboards: true });
      if (url.includes("/ciclos/comparar")) return { ok: true, data: { ciclos: [ciclo("26.2", "2026/2", 2), ciclo("26.1", "2026/1", 6)],
        meses_comparaveis: 2, avisos: ["Comparação justa só nos 2 primeiros meses de cada ciclo."] } };
      if (url.includes("/fechamento/")) return { ok: true, data: { status: "conferido" } };
      if (url.includes("/mes")) return { ok: true, data: { mes: "2026-11", ultimo_mes_com_repasse: "2026-11", ciclos, atual: bloco("2026-11"),
        anterior: bloco("2026-10"), serie: [bloco("2026-11")], total: {}, despesas_por_classe: [], avisos: [],
        checklist: [{ item: "relatorio", rotulo: "Relatório de repasse importado", ok: true, obrigatorio: true },
                    { item: "repasse_recebido", rotulo: "Repasse recebido registrado e conciliado (opcional)", ok: false, obrigatorio: false }] } };
      return { ok: true, data: {} };
    });
    vi.stubGlobal("prompt", () => "conferido com o extrato");
    montar(<ModuloFinanceiro area="visao" />);
    await screen.findByText("Resultado do repasse de novembro de 2026");
    expect(screen.getAllByText("Comissão reportada").length).toBeGreaterThan(0);
    expect(screen.getAllByText("Repasse recebido").length).toBeGreaterThan(0);
    expect(screen.getByText("Resultado estimado")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Conferir mês" }));
    await waitFor(() => expect(pedidos.some(([u]) => u.includes("/fechamento/fechar"))).toBe(true));
    const [, init] = pedidos.find(([u]) => u.includes("/fechamento/fechar"))!;
    expect(JSON.parse(String(init?.body))).toEqual({ mes: "2026-11", motivo: "conferido com o extrato" });
    // comparação de ciclos: pede os dois mais recentes e avisa o período comparável
    expect(await screen.findByText("Comparação justa só nos 2 primeiros meses de cada ciclo.")).toBeTruthy();
    expect(pedidos.some(([u]) => decodeURIComponent(u).includes("/ciclos/comparar?ciclos=26.2,26.1"))).toBe(true);
    expect(screen.getByText("Comparável (2 meses)")).toBeTruthy();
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
    expect(corpo).toEqual({ orcamento: "75000", cac: "120", ltv: "430", horizonte_meses: "24", meta_ltv_cac: "3" });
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
    fireEvent.change(screen.getByLabelText("CAC operacional (R$)"), { target: { value: "0" } });
    expect(await screen.findByText("CAC precisa ser maior que zero.")).toBeTruthy();
    await waitFor(() => expect(screen.queryByText("625")).toBeNull());
  });

  it("mostra os cenários, restaura os valores iniciais e ignora resposta antiga", { timeout: 15000 }, async () => {
    const cen = (m: number) => [{ cenario: "conservador", premissa: "CAC 20% maior e LTV 15% menor", matriculas: m - 1, cac: "144.00", ltv: "365.50", resultado_apos_aquisicao: "1", ltv_cac: "2.54", atinge_meta: false, investimento_usado: "1", contribuicao: "1" },
      { cenario: "base", premissa: "valores informados", matriculas: m, cac: "120.00", ltv: "430.00", resultado_apos_aquisicao: "1", ltv_cac: "3.58", atinge_meta: true, investimento_usado: "1", contribuicao: "1" }];
    const resp = (m: number) => ({ ok: true, data: { matriculas: m, contribuicao: "1", resultado_apos_aquisicao: "1", ltv_cac: "3.58", investimento_usado: "1", horizonte_ltv_meses: 24, meta_ltv_cac: "3", atinge_meta: true, cenarios: cen(m) } });
    let lento: ((r: Response) => void) | null = null;
    const f = vi.fn((_u: string, init?: RequestInit) => {
      const corpo = JSON.parse(String(init?.body));
      if (corpo.orcamento === "1000") return new Promise<Response>((ok) => { lento = ok; });   // resposta velha que chega depois
      return Promise.resolve(new Response(JSON.stringify(resp(corpo.orcamento === "2000" ? 16 : 625)), { status: 200 }));
    });
    vi.stubGlobal("fetch", f);
    montar(<SimulacaoRapida />);
    expect(await screen.findByText("CAC 20% maior e LTV 15% menor")).toBeTruthy();
    const orc = screen.getByLabelText("Orçamento de aquisição (R$)");
    fireEvent.change(orc, { target: { value: "1000" } });
    await waitFor(() => expect(lento).not.toBeNull());
    fireEvent.change(orc, { target: { value: "2000" } });
    expect((await screen.findAllByText("16")).length).toBeGreaterThan(0);
    lento!(new Response(JSON.stringify(resp(999)), { status: 200 }));
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.queryByText("999")).toBeNull();                    // a resposta antiga não sobrescreve
    fireEvent.click(screen.getByRole("button", { name: "Restaurar valores iniciais" }));
    await waitFor(() => expect((orc as HTMLInputElement).value).toBe("75000"));
  });
});

describe("Filtros e exportação", () => {
  it("CSV leva a dimensão escolhida e filtro ativo aparece mesmo com o painel fechado", async () => {
    const f = servidor((url) => (url.endsWith("/status") ? STATUS({ financeiro_dashboards: true }) : { ok: true, data: { linhas: [] } }));
    const baixou: string[] = [];
    f.mockImplementation(async (url: string) => {
      baixou.push(String(url));
      const corpo = String(url).endsWith("/status") ? STATUS({ financeiro_dashboards: true }) : { ok: true, data: { linhas: [] } };
      return new Response(JSON.stringify(corpo), { status: 200, headers: { "Content-Type": "application/json" } });
    });
    vi.stubGlobal("URL", Object.assign(URL, { createObjectURL: () => "blob:x", revokeObjectURL: () => {} }));
    montar(<ModuloFinanceiro area="marketing" />);
    fireEvent.click(await screen.findByRole("button", { name: "Campanha" }));
    fireEvent.click(screen.getByRole("button", { name: "CSV" }));
    await waitFor(() => expect(baixou.some((u) => u.includes("/dash/canal/exportar") && u.includes("dim=campanha"))).toBe(true));
    fireEvent.click(await screen.findByRole("button", { name: "Polo" }));
    fireEvent.click(await screen.findByRole("button", { name: "CSV" }));
    await waitFor(() => expect(baixou.some((u) => u.includes("/dash/rentabilidade/exportar") && u.includes("dim=polo"))).toBe(true));
    fireEvent.change(screen.getByRole("combobox"), { target: { value: "meta" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect(await screen.findByRole("button", { name: /Canal: Meta/ })).toBeTruthy();
  });

  it("central de preparação mostra fontes, indicadores e leva à ação", async () => {
    const prep = { ok: true, data: { habilitados: 3, total_indicadores: 9, fontes: [
      { fonte: "repasses_eduit", nome: "Repasses recebidos (extrato)", obrigatoria: false, status: "ausente", meses_completos: 0, meses_parciais: 0, habilita: "caixa", acao: { area: "receitas", sub: null } }],
      configuracoes: [{ item: "Regras de comissão publicadas", valor: 0, ok: false, acao: { area: "admin", sub: "config" } }],
      pendencias_abertas: [], indicadores: [{ indicador: "LTV (entrada por aluno)", situacao: "estimado", requer: ["relatorio_repasse"] }] } };
    servidor((url) => (url.endsWith("/status") ? STATUS({ financeiro_consultar: true, financeiro_regras: true }) : url.includes("/preparacao") ? prep : { ok: true, data: {} }));
    montar(<ModuloFinanceiro area="admin" />);
    expect(await screen.findByText("Indicadores habilitados: 3 de 9")).toBeTruthy();
    expect(screen.getByText("(opcional)")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Configurar" }));
    expect(await screen.findByRole("button", { name: "Regras e calendário", pressed: true })).toBeTruthy();
  });
});
