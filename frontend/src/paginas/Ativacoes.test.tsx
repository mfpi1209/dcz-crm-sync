import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const HOJE = "2026-11-30";
const AMANHA = "2026-12-01";

const ATUAL = {
  payload: {
    ativacoes_por_dia: [
      { dia: "30/11", total: 12 },
      { dia: "01/12", total: 8 },
    ],
    retornos_por_status: [
      { retorno: "interessado", quantidade: 5 },
      { retorno: "Sem resposta", quantidade: 9 },
    ],
  },
};
const ANTERIOR = {
  payload: { ativacoes_por_dia: [{ dia: "28/11", total: 10 }], retornos_por_status: [{ retorno: "interessado", quantidade: 10 }] },
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined) {
  vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-11-30T12:00:00Z") });
  return abrirTela("ativacoes", (c) => (c.url.startsWith("/api/ativacoes/dados") ? resposta(c) : undefined));
}
const dados = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/ativacoes/dados"));

describe("Ativações", () => {
  it("carrega o período (hoje a amanhã) e o anterior, e mostra totais e tabelas", async () => {
    const ch = abrir((c) => json(c.url.includes(`data_inicio=${HOJE}`) ? ATUAL : ANTERIOR));
    expect(await screen.findByText("INTERESSADO")).toBeTruthy();
    expect(dados(ch).map((c) => c.url)).toEqual([
      `/api/ativacoes/dados?data_inicio=${HOJE}&data_fim=${AMANHA}`,
      "/api/ativacoes/dados?data_inicio=2026-11-29&data_fim=2026-11-29",
    ]);
    expect(dados(ch).every((c) => c.metodo === "GET")).toBe(true);
    // 12 + 8 = 20 ativações (antes 10); retornos sem "sem resposta" = 5 (antes 10)
    const ativ = screen.getByTestId("kpi-ativ");
    expect(within(ativ).getByText("20")).toBeTruthy();
    expect(within(ativ).getByText("+100%")).toBeTruthy();
    const ret = screen.getByTestId("kpi-ret");
    expect(within(ret).getByText("5")).toBeTruthy();
    expect(within(ret).getByText("-50%")).toBeTruthy();
    expect(screen.getByText("SEM RESPOSTA")).toBeTruthy();
    expect(screen.getByText("30/11")).toBeTruthy();
  });

  it("aceita o payload em lista", async () => {
    abrir(() => json([{ json: { payload: ATUAL.payload } }]));
    expect(await screen.findByText("INTERESSADO")).toBeTruthy();
  });

  it("sem dados mostra aviso nas duas tabelas", async () => {
    abrir(() => json({}));
    expect((await screen.findAllByText("Sem dados disponíveis")).length).toBe(2);
  });

  it("erro do servidor aparece na tela", async () => {
    abrir(() => json({ error: "n8n fora do ar" }, 502));
    expect((await screen.findByRole("alert")).textContent).toContain("n8n fora do ar");
  });

  it("falha só no período anterior não derruba a tela", async () => {
    abrir((c) => (c.url.includes(`data_inicio=${HOJE}`) ? json(ATUAL) : json({ error: "x" }, 502)));
    expect(await screen.findByText("INTERESSADO")).toBeTruthy();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(within(screen.getByTestId("kpi-ativ")).getByText("+100%")).toBeTruthy();
  });

  it("trocar o período e Atualizar busca de novo com as datas novas", async () => {
    const ch = abrir(() => json(ATUAL));
    await screen.findByText("INTERESSADO");
    fireEvent.change(screen.getByLabelText("Início"), { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Fim"), { target: { value: "2026-11-10" } });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(dados(ch).map((c) => c.url)).toContain("/api/ativacoes/dados?data_inicio=2026-11-01&data_fim=2026-11-10"));
    // anterior: 9 dias antes de 01/11 -> 23/10 a 31/10
    await waitFor(() => expect(dados(ch).map((c) => c.url)).toContain("/api/ativacoes/dados?data_inicio=2026-10-23&data_fim=2026-10-31"));
  });

  it("período vazio não chama a API e pede o período", async () => {
    const ch = abrir(() => json(ATUAL));
    await screen.findByText("INTERESSADO");
    const antes = dados(ch).length;
    fireEvent.change(screen.getByLabelText("Início"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Selecione o período.");
    expect(dados(ch).length).toBe(antes);
  });

  it("sem permissão (403) mostra o aviso do front e nada de dados", async () => {
    abrir(() => json({ error: "Acesso negado" }, 403));
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
    expect(screen.queryByText("INTERESSADO")).toBeNull();
  });

  it("não grava nada (só GET)", async () => {
    const ch = abrir(() => json(ATUAL));
    await screen.findByText("INTERESSADO");
    expect(ch.filter((c) => c.metodo !== "GET")).toEqual([]);
  });
});
