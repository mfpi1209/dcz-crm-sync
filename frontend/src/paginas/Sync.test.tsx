import { cleanup, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Sync/Delta CRM Acadêmico (descontinuado)", () => {
  it("mostra o mesmo aviso do painel antigo e não chama API da tela", async () => {
    const ch = abrirTela("sync", () => undefined);
    expect(await screen.findByText("Sync DataCrazy desativado. Use Sync/Delta CRM Comercial (Kommo) para o comercial.")).toBeTruthy();
    expect(screen.getByText("A sincronização automática e manual com o CRM acadêmico (DataCrazy) não está mais disponível.")).toBeTruthy();
    expect(ch.filter((c) => !["/api/me", "/api/me/fixadas", "/api/avisos/nao-lidos"].includes(c.url))).toEqual([]);
  });

  it("o botão leva ao Sync Comercial no painel atual", async () => {
    abrirTela("sync", () => undefined);
    const link = await screen.findByRole("link", { name: /Ir para Sync\/Delta CRM Comercial/ });
    expect(link.getAttribute("href")).toBe("/#kommo_sync");
  });
});
