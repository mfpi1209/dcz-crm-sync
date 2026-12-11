import { cleanup, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const BASE = "https://treino.example";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta = () => json({ url: BASE, academia: "/simulador/academia", resultados: true })) {
  return abrirTela("simulador_comercial", (c) => (c.url === "/api/simulador/url" ? resposta() : undefined));
}

describe("Avaliação Comercial", () => {
  it("mostra o portal Academia de Polos servido pelo painel e busca o endereço uma vez", async () => {
    const ch = abrir();
    const quadro = (await screen.findByTitle("Academia de Polos")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe("/simulador/academia");
    expect(ch.filter((c) => c.url === "/api/simulador/url").map((c) => c.metodo)).toEqual(["GET"]);
  });

  it("Abrir em nova aba abre o portal", async () => {
    abrir();
    const link = await screen.findByRole("link", { name: "Abrir em nova aba" });
    expect(link.getAttribute("href")).toBe("/simulador/academia");
    expect(link.getAttribute("target")).toBe("_blank");
  });

  it("sem endereço configurado avisa, sem atalho", async () => {
    abrir(() => json({ url: "", academia: "", resultados: true }));
    expect(await screen.findByText("Esta ferramenta ainda não está configurada.")).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Abrir em nova aba" })).toBeNull();
  });

  it("erro do servidor aparece na tela", async () => {
    abrir(() => json({ error: "Falha ao ler o endereço" }, 500));
    expect((await screen.findByRole("alert")).textContent).toContain("Falha ao ler o endereço");
    expect(screen.queryByTitle("Academia de Polos")).toBeNull();
  });
});
