import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Financeiro } from "./Financeiro";
import { FinanceiroDashboards } from "./FinanceiroDashboards";
import { FinanceiroSimulador } from "./FinanceiroSimulador";

// Sem canvas no jsdom: o gráfico vira um objeto vazio.
vi.mock("chart.js", () => {
  class Chart { static register() {} destroy() {} }
  return { Chart, BarController: {}, BarElement: {}, CategoryScale: {}, Legend: {}, LinearScale: {}, LineController: {}, LineElement: {}, PointElement: {}, Tooltip: {}, Filler: {}, ArcElement: {}, DoughnutController: {} };
});

type Rota = (url: string, init?: RequestInit) => unknown;
function servidor(rota: Rota) {
  const f = vi.fn(async (url: string, init?: RequestInit) =>
    new Response(JSON.stringify(rota(String(url), init)), { status: 200, headers: { "Content-Type": "application/json" } }));
  vi.stubGlobal("fetch", f);
  return f;
}
function montar(no: ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{no}</QueryClientProvider>);
}
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

const STATUS = (instalado: boolean, perm: Record<string, boolean> = {}) => ({ ok: true, instalado, permissoes: perm, parametros: {} });

describe("Financeiro (etapas 1 a 4)", () => {
  it("avisa quando o módulo não está instalado e não mostra as abas", async () => {
    servidor(() => STATUS(false));
    montar(<Financeiro />);
    expect(await screen.findByText(/ainda não foi instalado/)).toBeTruthy();
    expect(screen.queryByRole("tab", { name: "Importação" })).toBeNull();
  });

  it("sem permissão de regras não mostra o formulário; custo nulo aparece como desconhecido", async () => {
    servidor((url) => {
      if (url.endsWith("/status")) return STATUS(true, { financeiro_consultar: true });
      if (url.endsWith("/custos")) return { ok: true, data: [{ id: 1, competencia: "2026-10-01", classe: "outros", natureza: "outros", valor_centavos: null, rateio_metodo: "nenhum", fonte: "manual" }] };
      return { ok: true, data: [] };
    });
    montar(<Financeiro />);
    expect(await screen.findByText("desconhecido")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Salvar rascunho" })).toBeNull();
    expect(screen.queryByText("R$ 0,00")).toBeNull();
  });
});

describe("Financeiro: tutorial", () => {
  it("mostra o Como usar da aba aberta e troca junto com a aba", async () => {
    servidor((url) => (url.endsWith("/status") ? STATUS(true) : { ok: true, data: [] }));
    montar(<Financeiro />);
    expect(await screen.findByText("Como usar — Configurações")).toBeTruthy();
    fireEvent.click(screen.getByRole("tab", { name: "Importação" }));
    expect(await screen.findByText("Como usar — Importação")).toBeTruthy();
    expect(screen.getByText(/Clique em Gerar prévia/)).toBeTruthy();
  });
});

it("toda aba das três páginas tem tutorial", async () => {
  const t = await import("./financeiro/tutoriais");
  const abas = {
    financeiro: ["config", "importacao", "pendencias", "repasses", "cobertura", "metricas"],
    dashboards: ["executiva", "cac", "permanencia", "ltv", "payback", "canal", "rentabilidade", "qualidade"],
    simulador: ["resumo", "mensal", "caixa", "cacmax", "permanencia", "cenarios", "distribuicao", "metas", "salvos"],
  };
  const pags = { financeiro: t.TUTORIAL_FINANCEIRO, dashboards: t.TUTORIAL_DASHBOARDS, simulador: t.TUTORIAL_SIMULADOR };
  for (const [p, ks] of Object.entries(abas)) {
    for (const k of ks) expect(pags[p as keyof typeof pags].abas[k]?.passos.length, `${p}/${k}`).toBeGreaterThan(0);
  }
});

describe("Financeiro: repasses", () => {
  it("só oferece Sugerir alocação quando ainda falta alocar", async () => {
    servidor((url) => {
      if (url.endsWith("/status")) return STATUS(true, { financeiro_conciliar: true });
      if (url.endsWith("/repasses")) {
        return { ok: true, data: [
          { id: 1, data_recebimento: "2026-11-10", valor_centavos: 10000, alocado_centavos: 10000, falta_alocar_centavos: 0, situacao: "confirmado", documento: "NF-1" },
          { id: 2, data_recebimento: "2026-12-10", valor_centavos: 10000, alocado_centavos: 4000, falta_alocar_centavos: 6000, situacao: "confirmado", documento: "NF-2" },
        ] };
      }
      return { ok: true, data: [] };
    });
    montar(<Financeiro />);
    fireEvent.click(await screen.findByRole("tab", { name: "Repasses e conciliação" }));
    expect(await screen.findByText("todo alocado")).toBeTruthy();
    expect(screen.getByText(/falta alocar R\$\s60,00/)).toBeTruthy();
    expect(screen.getAllByRole("button", { name: "Sugerir alocação" })).toHaveLength(1);
  });

  it("Cancelar só aparece em repasse sem alocação e manda o motivo", async () => {
    const f = servidor((url) => {
      if (url.endsWith("/status")) return STATUS(true, { financeiro_conciliar: true });
      if (url.endsWith("/repasses")) {
        return { ok: true, data: [
          { id: 1, data_recebimento: "2026-11-10", valor_centavos: 10000, alocado_centavos: 10000, falta_alocar_centavos: 0, situacao: "confirmado" },
          { id: 3, data_recebimento: "2026-12-11", valor_centavos: 5000, alocado_centavos: 0, falta_alocar_centavos: 5000, situacao: "informado" },
          { id: 4, data_recebimento: "2026-12-12", valor_centavos: 5000, alocado_centavos: 0, falta_alocar_centavos: 5000, situacao: "cancelado" },
        ] };
      }
      return { ok: true, data: [] };
    });
    vi.stubGlobal("confirm", () => true);
    vi.stubGlobal("prompt", () => "lançado em dobro");
    montar(<Financeiro />);
    fireEvent.click(await screen.findByRole("tab", { name: "Repasses e conciliação" }));
    const bt = await screen.findByRole("button", { name: "Cancelar repasse 3" });
    expect(screen.queryByRole("button", { name: "Cancelar repasse 1" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Cancelar repasse 4" })).toBeNull();
    fireEvent.click(bt);
    await waitFor(() => expect(f.mock.calls.some(([u]) => String(u).endsWith("/repasses/3/cancelar"))).toBe(true));
    const [, init] = f.mock.calls.find(([u]) => String(u).endsWith("/repasses/3/cancelar"))!;
    expect(JSON.parse(String(init?.body))).toEqual({ motivo: "lançado em dobro" });
  });
});

describe("Financeiro: custos", () => {
  it("Editar corrige valor e competência com motivo", async () => {
    const f = servidor((url) => {
      if (url.endsWith("/status")) return STATUS(true, { financeiro_regras: true });
      if (url.endsWith("/custos")) return { ok: true, data: [{ id: 7, competencia: "2026-11-01", classe: "ferramentas", natureza: "recorrente", valor_centavos: 10000, rateio_metodo: "nenhum", fonte: "manual" }] };
      return { ok: true, data: [] };
    });
    vi.stubGlobal("prompt", () => "nota fiscal certa");
    montar(<Financeiro />);
    fireEvent.click(await screen.findByRole("button", { name: "Editar custo 7" }));
    const valor = screen.getByLabelText("Valor do custo 7") as HTMLInputElement;
    expect(valor.value).toBe("100,00");
    fireEvent.change(valor, { target: { value: "125,50" } });
    fireEvent.change(screen.getByLabelText("Competência do custo 7"), { target: { value: "2026-12" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(f.mock.calls.some(([u]) => String(u).endsWith("/custos/7/editar"))).toBe(true));
    const [, init] = f.mock.calls.find(([u]) => String(u).endsWith("/custos/7/editar"))!;
    expect(JSON.parse(String(init?.body))).toEqual({ valor: "125,50", competencia: "2026-12", motivo: "nota fiscal certa" });
  });

  it("gasto de mídia do mês edita só o valor", async () => {
    servidor((url) => {
      if (url.endsWith("/status")) return STATUS(true, { financeiro_regras: true });
      if (url.endsWith("/custos")) return { ok: true, data: [{ id: 8, competencia: "2026-11-01", classe: "midia_google", natureza: "aquisicao_direto", valor_centavos: 50000, rateio_metodo: "nenhum", fonte: "midia_mensal" }] };
      return { ok: true, data: [] };
    });
    montar(<Financeiro />);
    fireEvent.click(await screen.findByRole("button", { name: "Editar custo 8" }));
    expect(screen.getByLabelText("Valor do custo 8")).toBeTruthy();
    expect(screen.queryByLabelText("Competência do custo 8")).toBeNull();
  });
});

describe("Dashboards Financeiros (etapa 5)", () => {
  it("lê a visão executiva do servidor e mostra nulo como indisponível/desconhecido", async () => {
    const f = servidor(() => ({
      ok: true,
      data: {
        cache_gerado_em: "2026-12-09 10:00", data_corte: "2026-12-09", relogio: "pagamento", motor_versao: "m1", avisos: [],
        total: {
          matriculas_validas: 10, matriculas_midia: 4,
          totais_centavos: { recebido_aluno: 100000, comissao_reportada: 30000, repasse_caixa: null },
          indicadores: { cac_midia: { nome: "cac_midia", valor: null, unidade: "BRL", status: "indisponivel", motivo: "custo não lançado", cobertura: "parcial" } },
        },
        por_mes_pagamento: [], matriculas_por_coorte: [],
      },
    }));
    montar(<FinanceiroDashboards />);
    expect(await screen.findByText("Matrículas válidas no recorte")).toBeTruthy();
    expect(String(f.mock.calls[0][0])).toContain("/api/financeiro/dash/executiva?");
    expect(screen.getByText("cobertura de caixa não marcada")).toBeTruthy();
    expect(screen.getAllByText(/indisponível/).length).toBeGreaterThan(0);
  });
});

describe("Planejamento e Simulação (etapa 6)", () => {
  it("salvar fica desabilitado sem a permissão; simular manda as premissas e exibe a projeção", async () => {
    const f = servidor((url) => {
      if (url.endsWith("/api/financeiro/status")) return STATUS(true, { financeiro_consultar: true, financeiro_simulador: false });
      if (url.endsWith("/simulador/simular")) {
        return {
          ok: true,
          data: {
            inicio: "2027-01", horizonte_meses: 24, simulador_versao: "s1", motor_versao: "m1", avisos: [],
            unitario: { base_matriculas: 100, indicadores: {}, curva: [] },
            projecao: { meses: [{ matriculas: null, investimento_midia: null }], totais: {} },
            cac_maximo: { cac_maximo: { valor: null, status: "indisponivel" } },
          },
        };
      }
      return { ok: true, data: [] };
    });
    montar(<FinanceiroSimulador />);
    const salvar = await screen.findByRole("button", { name: "Salvar cenário" });
    await waitFor(() => expect((salvar as HTMLButtonElement).disabled).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: "Simular" }));
    expect(await screen.findByText("Matrículas no 1º mês")).toBeTruthy();
    const chamada = f.mock.calls.find((c) => String(c[0]).endsWith("/simulador/simular"))!;
    const corpo = JSON.parse(String((chamada[1] as RequestInit).body));
    expect(corpo.premissas.segmentos.map((s: { comissao_pct: string }) => s.comissao_pct)).toEqual(["30", "25"]);
    expect(screen.queryByText("R$ 0,00")).toBeNull();
  });
});
