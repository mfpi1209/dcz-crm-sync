import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const TELAS = [
  { pagina: "auditoria_comercial", titulo: "Feedback Comercial", aposentada: true, alterado_em: "2026-12-02T15:00:00+00:00", alterado_por: "ana@x" },
  { pagina: "macro_email", titulo: "Macro Email", aposentada: false, alterado_em: null, alterado_por: "" },
];

let confirmar: MockInstance<(mensagem?: string) => boolean>;
beforeEach(() => {
  confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("telas_aposentadas", (c) => {
    if (c.url === "/api/telas-aposentadas" && c.metodo === "GET") return json({ ok: true, telas: TELAS });
    return resposta(c);
  });
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Telas aposentadas", () => {
  it("lista título, situação e os links de abrir", async () => {
    abrir();
    expect(await screen.findByText("Feedback Comercial")).toBeTruthy();
    expect(screen.getByText("Aposentada")).toBeTruthy();
    expect(screen.getByText("No menu")).toBeTruthy();
    expect(screen.getByText("ana@x")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Abrir Feedback Comercial" }).getAttribute("href")).toBe("/#auditoria_comercial");
    expect(screen.getByRole("button", { name: "Voltar ao menu: Feedback Comercial" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Aposentar: Macro Email" })).toBeTruthy();
  });

  it("cancelar a confirmação não chama a API", async () => {
    confirmar.mockReturnValue(false);
    const ch = abrir();
    fireEvent.click(await screen.findByRole("button", { name: "Voltar ao menu: Feedback Comercial" }));
    expect(confirmar).toHaveBeenCalledWith("Voltar Feedback Comercial ao menu?");
    expect(escritas(ch)).toEqual([]);
  });

  it("voltar ao menu envia aposentada:false, avisa e relê só a lista", async () => {
    const ch = abrir((c) => (c.url === "/api/telas-aposentadas/auditoria_comercial" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Voltar ao menu: Feedback Comercial" }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    const [w] = escritas(ch);
    expect(w.metodo).toBe("POST");
    expect(w.url).toBe("/api/telas-aposentadas/auditoria_comercial");
    expect(JSON.parse(w.corpo ?? "{}")).toEqual({ aposentada: false });
    expect(await screen.findByText(/Tela de volta ao menu/)).toBeTruthy();
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/telas-aposentadas" && c.metodo === "GET").length).toBe(2));
  });

  it("aposentar envia aposentada:true depois da confirmação", async () => {
    const ch = abrir((c) => (c.url === "/api/telas-aposentadas/macro_email" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Aposentar: Macro Email" }));
    expect(confirmar).toHaveBeenCalledWith("Tirar Macro Email do menu?");
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    expect(JSON.parse(escritas(ch)[0].corpo ?? "{}")).toEqual({ aposentada: true });
    expect(await screen.findByText("Tela tirada do menu.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela e o botão volta a funcionar", async () => {
    abrir((c) => (c.url === "/api/telas-aposentadas/macro_email" ? json({ ok: false, error: "Não deu para gravar agora." }, 500) : undefined));
    const botao = await screen.findByRole("button", { name: "Aposentar: Macro Email" });
    fireEvent.click(botao);
    expect((await screen.findByRole("alert")).textContent).toContain("Não deu para gravar agora.");
    await waitFor(() => expect((botao as HTMLButtonElement).disabled).toBe(false));
  });

  it("erro ao carregar a lista aparece na tela", async () => {
    abrirTela("telas_aposentadas", (c) => (c.url === "/api/telas-aposentadas" ? json({ ok: false, error: "Falha X" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Falha X");
  });

  it("trava os botões enquanto envia", async () => {
    let liberar: (r: Response) => void = () => {};
    abrir();
    const anterior = globalThis.fetch;
    vi.spyOn(globalThis, "fetch").mockImplementation((entrada, init) => {
      if (String(entrada).startsWith("/api/telas-aposentadas/") && init?.method === "POST") {
        return new Promise<Response>((res) => {
          liberar = res;
        });
      }
      return anterior(entrada, init);
    });
    const botao = (await screen.findByRole("button", { name: "Aposentar: Macro Email" })) as HTMLButtonElement;
    fireEvent.click(botao);
    await waitFor(() => expect(botao.disabled).toBe(true));
    const outro = within(screen.getByRole("region", { name: "Telas" })).getByRole("button", { name: /Voltar ao menu/ });
    expect((outro as HTMLButtonElement).disabled).toBe(true);
    liberar(json({ ok: true }));
    await waitFor(() => expect(botao.disabled).toBe(false));
  });
});
