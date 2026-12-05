import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const BASE = "https://treino.example";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta = () => json({ url: BASE })) {
  return abrirTela("simulador_comercial", (c) => (c.url === "/api/simulador/url" ? resposta() : undefined));
}

describe("Simulador comercial", () => {
  it("busca o endereço uma vez e mostra o simulador no iframe", async () => {
    const ch = abrir();
    const quadro = (await screen.findByTitle("Simulador comercial")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(`${BASE}/`);
    expect(ch.filter((c) => c.url === "/api/simulador/url").map((c) => c.metodo)).toEqual(["GET"]);
  });

  it("mesmos atalhos da tela antiga: Resultados e Abrir em nova aba", async () => {
    abrir();
    const resultados = await screen.findByRole("link", { name: "Resultados" });
    expect(resultados.getAttribute("href")).toBe(`${BASE}/supervisor.html`);
    expect(resultados.getAttribute("target")).toBe("_blank");
    expect(screen.getByRole("link", { name: "Abrir em nova aba" }).getAttribute("href")).toBe(`${BASE}/`);
  });

  it("Início recria o iframe sem buscar o endereço de novo", async () => {
    const ch = abrir();
    const antes = await screen.findByTitle("Simulador comercial");
    fireEvent.click(screen.getByRole("button", { name: "Início" }));
    await waitFor(() => expect(screen.getByTitle("Simulador comercial")).not.toBe(antes));
    expect(ch.filter((c) => c.url === "/api/simulador/url")).toHaveLength(1);
  });

  it("sem endereço configurado avisa, sem atalhos", async () => {
    abrir(() => json({ url: "" }));
    expect(await screen.findByText("Esta ferramenta ainda não está configurada.")).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Resultados" })).toBeNull();
  });

  it("erro do servidor aparece na tela", async () => {
    abrir(() => json({ error: "Falha ao ler o endereço" }, 500));
    expect((await screen.findByRole("alert")).textContent).toContain("Falha ao ler o endereço");
    expect(screen.queryByTitle("Simulador comercial")).toBeNull();
  });
});
