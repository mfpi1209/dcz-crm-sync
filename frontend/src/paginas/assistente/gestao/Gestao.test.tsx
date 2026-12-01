import { cleanup, fireEvent, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Gestao } from "./Gestao";
import { renderizar, rotas } from "./testeUtil";

vi.mock("../cliente", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../cliente")>()),
  ia: vi.fn(),
  baixar: vi.fn(),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

function abas() {
  const nav = screen.getByRole("navigation", { name: "Abas da gestão" });
  return within(nav)
    .getAllByRole("button")
    .map((b) => b.textContent?.replace(/^[a-z_]+/, "").trim());
}

describe("Gestao: abas por permissão", () => {
  it("admin vê todas as abas", () => {
    rotas({});
    renderizar(<Gestao pode={{ configurar: true, supervisionar: true, gerir_conhecimento: true }} />);
    expect(abas()).toEqual([
      "Geral",
      "Integrações MCP",
      "Base de conhecimento",
      "Permissões",
      "Consumo",
      "Indicadores",
      "Conversas",
      "Lacunas",
      "Auditoria",
      "Saúde",
    ]);
  });

  it("coordenador que só supervisiona vê Conversas e Lacunas", () => {
    rotas({});
    renderizar(<Gestao pode={{ configurar: false, supervisionar: true, gerir_conhecimento: false }} />);
    expect(abas()).toEqual(["Conversas", "Lacunas"]);
    // A primeira aba visível abre sozinha.
    expect(screen.getByRole("button", { name: /Conversas/ }).getAttribute("aria-pressed")).toBe("true");
  });

  it("coordenador que gerencia conhecimento vê só a Base de conhecimento", () => {
    rotas({});
    renderizar(<Gestao pode={{ configurar: false, supervisionar: false, gerir_conhecimento: true }} />);
    expect(abas()).toEqual(["Base de conhecimento"]);
  });

  it("coordenador com as duas permissões", () => {
    rotas({});
    renderizar(<Gestao pode={{ configurar: false, supervisionar: true, gerir_conhecimento: true }} />);
    expect(abas()).toEqual(["Base de conhecimento", "Conversas", "Lacunas"]);
    fireEvent.click(screen.getByRole("button", { name: /Lacunas/ }));
    expect(screen.getByRole("button", { name: /Lacunas/ }).getAttribute("aria-pressed")).toBe("true");
  });

  it("sem nenhuma permissão mostra aviso", () => {
    rotas({});
    renderizar(<Gestao pode={{ configurar: false, supervisionar: false, gerir_conhecimento: false }} />);
    expect(screen.getByRole("alert").textContent).toContain("Você não tem acesso à gestão do assistente.");
  });
});

describe("Gestao: volta do login no CRM", () => {
  it("abre direto em Integrações MCP", async () => {
    rotas({ "GET /api/admin/integracoes": { integracoes: [] } });
    window.history.replaceState(null, "", "/app/assistente_ia?mcp=conectado");
    renderizar(<Gestao pode={{ configurar: true, supervisionar: true, gerir_conhecimento: true }} />);
    expect(await screen.findByText(/Integração conectada ao CRM/)).toBeTruthy();
    expect(screen.getByRole("button", { name: /Integrações MCP/ }).getAttribute("aria-pressed")).toBe("true");
    window.history.replaceState(null, "", "/");
  });
});
