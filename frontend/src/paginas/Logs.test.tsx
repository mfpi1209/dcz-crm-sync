import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const ARQUIVOS = {
  files: [
    { name: "sync.log", dir: "logs", path: "logs/sync.log", size: 2048, modified: "30/11/2026 10:00:00" },
    { name: "relatorio.csv", dir: "reports", path: "reports/relatorio.csv", size: 3145728, modified: "29/11/2026 08:30:00" },
  ],
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("logs", (c) => (c.url === "/api/logs" ? json(ARQUIVOS) : resposta(c)));
}

describe("Logs / Relatórios", () => {
  it("lista os arquivos com tamanho e data", async () => {
    const ch = abrir();
    expect(await screen.findByText("sync.log")).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/logs").length).toBe(1);
    expect(screen.getByText("logs · 2 KB · 30/11/2026 10:00:00")).toBeTruthy();
    expect(screen.getByText("reports · 3.0 MB · 29/11/2026 08:30:00")).toBeTruthy();
    expect(screen.getByText("Selecione um arquivo")).toBeTruthy();
    expect(screen.getByText("Clique em um arquivo para visualizar.")).toBeTruthy();
    expect(screen.getByText("Consulte os logs de sincronização abaixo.")).toBeTruthy();
    expect(screen.queryByRole("link", { name: /Baixar/ })).toBeNull();
  });

  it("sem arquivos", async () => {
    abrirTela("logs", (c) => (c.url === "/api/logs" ? json({ files: [] }) : undefined));
    expect(await screen.findByText("Nenhum arquivo encontrado.")).toBeTruthy();
  });

  it("erro do servidor ao listar aparece na tela", async () => {
    abrirTela("logs", (c) => (c.url === "/api/logs" ? json({ error: "disco cheio" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("disco cheio");
  });

  it("abrir um arquivo busca com 200 linhas e mostra o conteúdo", async () => {
    const ch = abrir((c) =>
      c.url === "/api/logs/view/logs/sync.log?tail=200"
        ? json({ name: "sync.log", total_lines: 500, showing: 2, lines: ["linha um", "linha dois"] })
        : undefined,
    );
    fireEvent.click(await screen.findByText("sync.log"));
    expect(await screen.findByText("sync.log (2/500 linhas)")).toBeTruthy();
    expect(screen.getByLabelText("Conteúdo do arquivo").textContent).toBe("linha um\nlinha dois");
    expect(ch.some((c) => c.url === "/api/logs/view/logs/sync.log?tail=200")).toBe(true);
    expect(screen.getByRole("link", { name: /Baixar/ }).getAttribute("href")).toBe("/api/logs/download/logs/sync.log");
  });

  it("trocar as linhas busca de novo o mesmo arquivo", async () => {
    const ch = abrir((c) =>
      c.url.startsWith("/api/logs/view/reports/relatorio.csv")
        ? json({ name: "relatorio.csv", total_lines: 9, showing: 9, lines: ["a"] })
        : undefined,
    );
    fireEvent.click(await screen.findByText("relatorio.csv"));
    await screen.findByText("relatorio.csv (9/9 linhas)");
    fireEvent.change(screen.getByLabelText("Linhas"), { target: { value: "0" } });
    await waitFor(() => expect(ch.some((c) => c.url === "/api/logs/view/reports/relatorio.csv?tail=0")).toBe(true));
  });

  it("erro do servidor ao abrir o arquivo aparece no painel", async () => {
    abrir((c) => (c.url.startsWith("/api/logs/view/") ? json({ error: "Arquivo não encontrado." }, 404) : undefined));
    fireEvent.click(await screen.findByText("sync.log"));
    expect(await screen.findByText("Erro: Arquivo não encontrado.")).toBeTruthy();
  });

  it("Atualizar relê a lista", async () => {
    const ch = abrir();
    await screen.findByText("sync.log");
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/logs").length).toBe(2));
  });

  it("não grava nada (tela só de leitura)", async () => {
    const ch = abrir();
    await screen.findByText("sync.log");
    expect(ch.filter((c) => c.metodo !== "GET")).toEqual([]);
  });
});
