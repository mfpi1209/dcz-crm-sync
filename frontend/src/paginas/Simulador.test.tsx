import { cleanup, screen, waitFor } from "@testing-library/react";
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

describe("Avaliação Acadêmica", () => {
  const AC = `${BASE}/05_avaliacao_academica.html?painel=1`;
  const abrirAc = (resposta = () => json({ url: BASE, avaliacao: AC, resultados: true })) =>
    abrirTela("simulador_academico", (c) => (c.url === "/api/simulador/academico/url" ? resposta() : undefined));

  it("chama a URL acadêmica e mostra o iframe", async () => {
    const ch = abrirAc();
    const quadro = (await screen.findByTitle("Avaliação Acadêmica")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(`${AC}&tema=claro`);
    expect(ch.some((c) => c.url === "/api/simulador/academico/url")).toBe(true);
    expect(ch.some((c) => c.url === "/api/simulador/url")).toBe(false);
    expect(screen.getByText("Acadêmico · Avaliação Acadêmica")).toBeTruthy();
  });

  it("segue o tema do painel: escuro na abertura e aviso por postMessage ao trocar", async () => {
    document.documentElement.classList.add("dark");
    abrirAc();
    const quadro = (await screen.findByTitle("Avaliação Acadêmica")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(`${AC}&tema=escuro`);
    const enviar = vi.fn();
    Object.defineProperty(quadro, "contentWindow", { value: { postMessage: enviar }, configurable: true });
    document.documentElement.classList.remove("dark");
    await waitFor(() => expect(enviar).toHaveBeenCalledWith({ tipo: "tema", tema: "claro" }, new URL(BASE).origin));
    expect(quadro.getAttribute("src")).toBe(`${AC}&tema=escuro`);
  });

  it("Resultados abre a central do serviço acadêmico", async () => {
    abrirAc();
    const r = await screen.findByRole("link", { name: "Resultados" });
    expect(r.getAttribute("href")).toBe("/simulador/academico/resultados");
  });

  it("Resultados só aparece com a permissão", async () => {
    abrirAc(() => json({ url: BASE, avaliacao: AC, resultados: false }));
    await screen.findByRole("link", { name: "Abrir em nova aba" });
    expect(screen.queryByRole("link", { name: "Resultados" })).toBeNull();
  });
});
