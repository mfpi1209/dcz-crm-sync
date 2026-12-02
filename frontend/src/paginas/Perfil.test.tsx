import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  document.documentElement.classList.remove("dark", "light");
  localStorage.clear();
});

const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Meu Perfil", () => {
  it("mostra os dados do /api/me (admin)", async () => {
    const ch = abrirTela("profile", () => undefined);
    expect(await screen.findByText("Dados da conta")).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/me").map((c) => c.metodo)).toEqual(["GET"]);
    expect(screen.getByText("ADMINISTRADOR")).toBeTruthy();
    expect(screen.getByText("Gerencie suas informações e preferências.")).toBeTruthy();
    expect(document.querySelector('[data-valor="ID do usuário"]')?.textContent).toBe("1");
    expect(document.querySelector('[data-valor="Kommo User"]')?.textContent).toBe("—");
    expect(document.querySelector('[data-valor="Categoria"]')?.textContent).toBe("—");
    const funcao = screen.getByDisplayValue("Administrador") as HTMLInputElement;
    expect(funcao.readOnly).toBe(true);
    expect((screen.getByDisplayValue("adm") as HTMLInputElement).readOnly).toBe(true);
  });

  it("usuário sem papel de admin vê a função Visualizador", async () => {
    abrirTela("profile", () => undefined, false);
    expect(await screen.findByText("VISUALIZADOR")).toBeTruthy();
    expect(screen.getByDisplayValue("Visualizador")).toBeTruthy();
  });

  it("não tem campo editável nem chama rota que grava", async () => {
    const ch = abrirTela("profile", () => undefined);
    await screen.findByText("Dados da conta");
    for (const i of document.querySelectorAll("input")) expect((i as HTMLInputElement).readOnly).toBe(true);
    expect(escritas(ch)).toHaveLength(0);
  });

  it("links de trocar senha e sair levam às rotas atuais", async () => {
    abrirTela("profile", () => undefined);
    expect(((await screen.findByText("Trocar minha senha")) as HTMLAnchorElement).getAttribute("href")).toBe("/trocar-senha");
    expect((screen.getByText("Sair da conta") as HTMLAnchorElement).getAttribute("href")).toBe("/logout");
  });

  it("troca o tema, guarda em eduit-theme e avisa no toast", async () => {
    document.documentElement.classList.add("dark");
    const ch = abrirTela("profile", () => undefined);
    await screen.findByText("Dados da conta");
    fireEvent.click(screen.getByRole("button", { name: /Modo claro/ }));
    await waitFor(() => expect(document.documentElement.classList.contains("light")).toBe(true));
    expect(localStorage.getItem("eduit-theme")).toBe("light");
    expect(await screen.findByText("Modo claro ativado")).toBeTruthy();
    expect(screen.getByRole("button", { name: /Modo claro/ }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.click(screen.getByRole("button", { name: /Modo escuro/ }));
    expect(await screen.findByText("Modo escuro ativado")).toBeTruthy();
    expect(localStorage.getItem("eduit-theme")).toBe("dark");
    expect(escritas(ch)).toHaveLength(0);
  });

  it("erro do servidor no /api/me aparece na tela", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (e) => {
      const u = String(e);
      if (u === "/api/me/fixadas") return json({ fixadas: [], mais_usadas: [] });
      if (u === "/api/avisos/nao-lidos") return json({ count: 0 });
      return json({ error: "banco fora" }, 500);
    });
    const { QueryClient, QueryClientProvider } = await import("@tanstack/react-query");
    const { render } = await import("@testing-library/react");
    const { MemoryRouter } = await import("react-router-dom");
    const { Perfil } = await import("./Perfil");
    render(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <MemoryRouter>
          <Perfil />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });
});
