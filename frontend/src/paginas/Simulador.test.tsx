import { cleanup, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const BASE = "https://treino.example";
const AV = `${BASE}/03_simulacoes_completas.html?painel=1`;

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta = () => json({ url: BASE, avaliacao: AV, resultados: true })) {
  return abrirTela("simulador_comercial", (c) => (c.url === "/api/simulador/url" ? resposta() : undefined));
}

describe("Avaliação Comercial", () => {
  it("busca o endereço uma vez e mostra só a Avaliação 03 no iframe", async () => {
    const ch = abrir();
    const quadro = (await screen.findByTitle("Avaliação Comercial")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(AV);
    expect(ch.filter((c) => c.url === "/api/simulador/url").map((c) => c.metodo)).toEqual(["GET"]);
  });

  it("Resultados abre a central pelo painel (sem senha) e Abrir em nova aba abre a avaliação", async () => {
    abrir();
    const resultados = await screen.findByRole("link", { name: "Resultados" });
    expect(resultados.getAttribute("href")).toBe("/simulador/resultados");
    expect(resultados.getAttribute("target")).toBe("_blank");
    expect(screen.getByRole("link", { name: "Abrir em nova aba" }).getAttribute("href")).toBe(AV);
    expect(screen.queryByRole("button", { name: "Início" })).toBeNull();
  });

  it("sem a permissão de resultados, o atalho Resultados não aparece", async () => {
    abrir(() => json({ url: BASE, avaliacao: AV, resultados: false }));
    await screen.findByRole("link", { name: "Abrir em nova aba" });
    expect(screen.queryByRole("link", { name: "Resultados" })).toBeNull();
  });

  it("sem endereço configurado avisa, sem atalhos", async () => {
    abrir(() => json({ url: "", avaliacao: "", resultados: true }));
    expect(await screen.findByText("Esta ferramenta ainda não está configurada.")).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Resultados" })).toBeNull();
  });

  it("erro do servidor aparece na tela", async () => {
    abrir(() => json({ error: "Falha ao ler o endereço" }, 500));
    expect((await screen.findByRole("alert")).textContent).toContain("Falha ao ler o endereço");
    expect(screen.queryByTitle("Avaliação Comercial")).toBeNull();
  });
});
