import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const LISTA = {
  schedules: [
    { id: "sync_delta_0200", job_type: "sync_delta", cron_days: "0,1,2,3,4", cron_hour: 2, cron_minute: 5, enabled: true, last_run_at: "29/11/2026 02:05:00", next_run: "01/12/2026 02:05:00" },
    { id: "sync_full_0300", job_type: "sync_full", cron_days: "6", cron_hour: 3, cron_minute: 0, enabled: false, last_run_at: null, next_run: null },
  ],
};

let confirmar: MockInstance<(mensagem?: string) => boolean>;

beforeEach(() => {
  confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("schedule", (c) => {
    if (c.url === "/api/schedules" && c.metodo === "GET") return json(LISTA);
    return resposta(c);
  });
}

const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Agendamento", () => {
  it("carrega os agendamentos e mostra as linhas", async () => {
    const ch = abrir();
    expect(await screen.findByText("Seg — Sex às 02:05")).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/schedules").map((c) => c.metodo)).toEqual(["GET"]);
    expect(screen.getByText("Sync Delta")).toBeTruthy();
    expect(screen.getByText("Sync Full")).toBeTruthy();
    expect(screen.getByText("Dom às 03:00")).toBeTruthy();
    expect(screen.getByText(/Última execução: 29\/11\/2026 02:05:00 · Próxima: 01\/12\/2026 02:05:00/)).toBeTruthy();
    expect(screen.getByText("Nunca executado")).toBeTruthy();
    expect(screen.getByText("Ativo")).toBeTruthy();
    expect(screen.getByText("Inativo")).toBeTruthy();
  });

  it("mostra o aviso de DataCrazy desativado e o formulário travado", async () => {
    abrir();
    await screen.findByText("Sync Delta");
    expect(screen.getByText(/foram desativados/)).toBeTruthy();
    expect((screen.getByRole("button", { name: "Salvar" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("lista vazia", async () => {
    abrirTela("schedule", (c) => (c.url === "/api/schedules" ? json({ schedules: [] }) : undefined));
    expect(await screen.findByText("Nenhum agendamento configurado.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela", async () => {
    abrirTela("schedule", (c) => (c.url === "/api/schedules" ? json({ schedules: [], error: "banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });

  it("ativar/desativar manda POST toggle e relê a lista", async () => {
    const ch = abrir((c) => (c.url === "/api/schedules/sync_full_0300/toggle" ? json({ ok: true, enabled: true }) : undefined));
    await screen.findByText("Sync Full");
    fireEvent.click(screen.getByRole("button", { name: "Ativar" }));
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/schedules/sync_full_0300/toggle", metodo: "POST", corpo: null }]));
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/schedules").length).toBe(2));
    expect(await screen.findByText("Agendamento ativado.")).toBeTruthy();
    expect(confirmar).not.toHaveBeenCalled();
  });

  it("excluir pede confirmação e manda DELETE", async () => {
    const ch = abrir((c) => (c.url === "/api/schedules/sync_delta_0200" ? json({ ok: true }) : undefined));
    await screen.findByText("Sync Delta");
    fireEvent.click(screen.getAllByRole("button", { name: "Excluir" })[0]);
    expect(confirmar).toHaveBeenCalledWith("Excluir este agendamento?");
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/schedules/sync_delta_0200", metodo: "DELETE", corpo: null }]));
    expect(await screen.findByText("Agendamento excluído.")).toBeTruthy();
  });

  it("excluir recusado na confirmação não grava", async () => {
    const ch = abrir();
    await screen.findByText("Sync Delta");
    confirmar.mockReturnValueOnce(false);
    fireEvent.click(screen.getAllByRole("button", { name: "Excluir" })[0]);
    expect(escritas(ch)).toEqual([]);
  });

  it("erro ao gravar aparece na tela", async () => {
    abrir((c) => (c.url.endsWith("/toggle") ? json({ error: "Agendamento não encontrado." }, 404) : undefined));
    await screen.findByText("Sync Full");
    fireEvent.click(screen.getByRole("button", { name: "Ativar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Agendamento não encontrado.");
  });
});
