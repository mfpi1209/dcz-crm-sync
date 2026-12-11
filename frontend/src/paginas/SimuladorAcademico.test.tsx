import { cleanup, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const BASE = "https://treino.example";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  document.documentElement.classList.remove("dark");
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
