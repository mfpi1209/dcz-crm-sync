import { cleanup, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Atualização CRM Acadêmico (descontinuada)", () => {
  it("mostra o mesmo aviso do painel antigo e não chama API da tela", async () => {
    const ch = abrirTela("pipeline", () => undefined);
    expect(await screen.findByText("DataCrazy foi descontinuado nesta tela; espaço reservado para o novo CRM.")).toBeTruthy();
    expect(screen.getByText(/As operações de saneamento, pipeline e atualização no CRM acadêmico \(DataCrazy\) foram desativadas\./)).toBeTruthy();
    expect(screen.getByText(/Upload Acadêmico e dashboards continuam funcionando normalmente\./)).toBeTruthy();
    expect(ch.filter((c) => !["/api/me", "/api/me/fixadas", "/api/avisos/nao-lidos"].includes(c.url))).toEqual([]);
  });
});
