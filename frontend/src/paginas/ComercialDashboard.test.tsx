import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { COMERCIAL_WEBHOOK_URL, processar } from "./ComercialDashboard";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const hoje = () => {
  const h = new Date();
  return `${h.getFullYear()}-${String(h.getMonth() + 1).padStart(2, "0")}-${String(h.getDate()).padStart(2, "0")}`;
};

const DADOS = [
  { teste_AB: "IA", total: 100, inscritos: 20, id_lead: 1 },
  { canal: "ia", total: 50, inscritos: 10 },
  { canal: "Salesbot X", total: 200, inscritos: 40, RGM: "123" },
  { canal: "Outro", total: 999, inscritos: 999 },
];

const webhook = (r: (c: Chamada) => Response) => (c: Chamada) => (c.url === COMERCIAL_WEBHOOK_URL ? r(c) : undefined);

describe("processar", () => {
  it("soma por canal, ignora outros e calcula taxas", () => {
    const r = processar(DADOS, "", "");
    expect(r.ia).toMatchObject({ atendimentos: 150, inscricoes: 30, matriculas: 1 });
    expect(r.salesbot).toMatchObject({ atendimentos: 200, inscricoes: 40, matriculas: 1 });
    expect(r.total).toMatchObject({ atendimentos: 350, inscricoes: 70, matriculas: 2 });
    expect(r.ia.taxaInscricao).toBeCloseTo(20);
    expect(r.total.taxaConversao).toBeCloseTo((2 / 350) * 100);
  });
  it("filtra por data_matricula; resposta única vira lista", () => {
    const itens = [
      { canal: "IA", total: 1, id_lead: 1, data_matricula: "2026-11-05" },
      { canal: "IA", total: 1, id_lead: 2, data_matricula: "2026-10-01" },
    ];
    expect(processar(itens, "2026-11-01", "2026-11-30").ia.matriculas).toBe(1);
    expect(processar({ canal: "IA", total: 3 }, "", "").ia.atendimentos).toBe(3);
  });
});

describe("Dashboard de Atendimentos", () => {
  it("ao abrir consulta uma vez com o período de um mês e mostra os totais", async () => {
    const c = abrirTela("comercial_dashboard", webhook(() => json(DADOS)));
    const ia = await screen.findByRole("region", { name: "Inteligência Artificial" }, { timeout: 5000 });
    await waitFor(() => expect(within(ia).getByText("150")).toBeTruthy());
    const chamadas = c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL);
    expect(chamadas.length).toBe(1);
    expect(chamadas[0].metodo).toBe("POST");
    const corpo = JSON.parse(chamadas[0].corpo!);
    expect(corpo.dataFim).toBe(hoje());
    expect(corpo.dataInicio < corpo.dataFim).toBe(true);
    expect(within(screen.getByRole("region", { name: "Salesbot" })).getByText("200")).toBeTruthy();
    expect(within(screen.getByRole("region", { name: "Total Geral" })).getByText("350")).toBeTruthy();
  });

  it("resposta em branco (o n8n sem resultado no período) mostra zeros, sem erro", async () => {
    abrirTela("comercial_dashboard", webhook(() => new Response("", { status: 200 })));
    await screen.findByRole("region", { name: "Inteligência Artificial" }, { timeout: 5000 });
    await waitFor(() => expect(screen.queryByText(/Carregando/)).toBeNull());
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("erro do servidor aparece na tela", async () => {
    abrirTela("comercial_dashboard", webhook(() => json({}, 500)));
    expect((await screen.findByRole("alert", {}, { timeout: 5000 })).textContent).toBe("Erro ao carregar dados. Por favor, tente novamente.");
  });

  it("Atualizar Dados consulta de novo com as datas escolhidas; sem data não chama", async () => {
    const c = abrirTela("comercial_dashboard", webhook(() => json([])));
    const ini = (await screen.findByLabelText("Data Início", {}, { timeout: 5000 })) as HTMLInputElement;
    await waitFor(() => expect(c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL).length).toBe(1));
    fireEvent.change(ini, { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Data Fim"), { target: { value: "2026-11-15" } });
    fireEvent.click(screen.getByRole("button", { name: /Atualizar Dados/ }));
    await waitFor(() => expect(c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL).length).toBe(2));
    expect(JSON.parse(c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL)[1].corpo!)).toEqual({ dataInicio: "2026-11-01", dataFim: "2026-11-15" });
    fireEvent.change(ini, { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: /Atualizar Dados/ }));
    expect((await screen.findByRole("alert")).textContent).toBe("Por favor, selecione as datas de início e fim.");
    expect(c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL).length).toBe(2);
  });

  it("sem a página na lista do usuário, não abre a tela nem consulta", async () => {
    const c = abrirTela("comercial_dashboard", webhook(() => json([])), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 300));
    expect(screen.queryByRole("button", { name: /Atualizar Dados/ })).toBeNull();
    expect(c.filter((x) => x.url === COMERCIAL_WEBHOOK_URL)).toEqual([]);
  });
});
