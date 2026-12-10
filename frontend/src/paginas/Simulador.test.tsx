import { cleanup, fireEvent, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const BASE = "https://treino.example";
const AV = `${BASE}/03_simulacoes_completas.html?painel=1`;
const TRILHA = `${BASE}/trilha/?painel=1&nome=Ana%20Silva`;

beforeEach(() => localStorage.clear());
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta = () => json({ url: BASE, avaliacao: AV, trilha: TRILHA, resultados: true })) {
  return abrirTela("simulador_comercial", (c) => (c.url === "/api/simulador/url" ? resposta() : undefined));
}

describe("Avaliação Comercial", () => {
  it("abre na Trilha comercial e busca o endereço uma vez", async () => {
    const ch = abrir();
    const quadro = (await screen.findByTitle("Trilha comercial")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(TRILHA);
    expect(screen.getByRole("tab", { name: "Trilha comercial" }).getAttribute("aria-selected")).toBe("true");
    expect(ch.filter((c) => c.url === "/api/simulador/url").map((c) => c.metodo)).toEqual(["GET"]);
  });

  it("Simulações completas mostra a Avaliação 03 e Abrir em nova aba segue a aba", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("tab", { name: "Simulações completas" }));
    expect(((await screen.findByTitle("Simulações completas")) as HTMLIFrameElement).getAttribute("src")).toBe(AV);
    expect(screen.getByRole("link", { name: "Abrir em nova aba" }).getAttribute("href")).toBe(AV);
    expect(localStorage.getItem("avaliacao_comercial_aba")).toBe("avaliacao");
  });

  it("Supervisão abre a central pelo painel (sem senha)", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("tab", { name: "Supervisão" }));
    const quadro = (await screen.findByTitle("Supervisão")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe("/simulador/resultados");
  });

  it("sem a permissão de resultados não há aba Supervisão, mesmo se estava guardada", async () => {
    localStorage.setItem("avaliacao_comercial_aba", "supervisao");
    abrir(() => json({ url: BASE, avaliacao: AV, trilha: TRILHA, resultados: false }));
    expect(await screen.findByTitle("Trilha comercial")).toBeTruthy();
    expect(screen.queryByRole("tab", { name: "Supervisão" })).toBeNull();
  });

  it("lembra a aba escolhida", async () => {
    localStorage.setItem("avaliacao_comercial_aba", "avaliacao");
    abrir();
    expect(((await screen.findByTitle("Simulações completas")) as HTMLIFrameElement).getAttribute("src")).toBe(AV);
  });

  it("sem endereço configurado avisa, sem abas", async () => {
    abrir(() => json({ url: "", avaliacao: "", trilha: "", resultados: true }));
    expect(await screen.findByText("Esta ferramenta ainda não está configurada.")).toBeTruthy();
    expect(screen.queryByRole("tab")).toBeNull();
  });

  it("erro do servidor aparece na tela", async () => {
    abrir(() => json({ error: "Falha ao ler o endereço" }, 500));
    expect((await screen.findByRole("alert")).textContent).toContain("Falha ao ler o endereço");
    expect(screen.queryByTitle("Trilha comercial")).toBeNull();
  });
});
