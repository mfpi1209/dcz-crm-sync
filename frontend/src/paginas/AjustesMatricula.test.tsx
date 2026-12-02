import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const LISTA = {
  ok: true,
  ajustes: [
    { id: 7, status: "pendente", tipo: "dados_incorretos", user_id: 3, agent_name: "ana", nome_aluno: "Beto Souza", rgm: "123456", kommo_lead_id: 999, curso: "Direito", polo: "Centro", data_matricula: "2026-11-10", descricao: "RGM errado no lead", resposta_admin: null, created_at: "2026-11-20 10:00:00", resolved_at: null },
    { id: 8, status: "aprovado", tipo: "evasao_indevida", user_id: 4, agent_name: null, nome_aluno: null, rgm: null, kommo_lead_id: null, descricao: "x", resposta_admin: "Ok, creditado", created_at: "2026-11-21", resolved_at: "2026-11-22" },
  ],
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela(
    "ajustes_matricula",
    (c) => {
      if (c.url === "/api/ajustes-matricula" && c.metodo === "GET") return json(LISTA);
      return resposta(c);
    },
    admin,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Ajustes de Matrícula", () => {
  it("carrega a lista e mostra dados e totais", async () => {
    const ch = abrir();
    expect(await screen.findByText("Beto Souza")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/ajustes-matricula")).map((c) => c.url)).toEqual(["/api/ajustes-matricula"]);
    expect(screen.getByText("ana")).toBeTruthy();
    expect(screen.getByText("Agente #4")).toBeTruthy();
    expect(screen.getByText("20/11/2026")).toBeTruthy();
    expect(screen.getByText("Resposta:")).toBeTruthy();
    expect(document.querySelector('[data-total="pendente"]')?.textContent).toBe("1");
    expect(document.querySelector('[data-total="aprovado"]')?.textContent).toBe("1");
    expect(document.querySelector('[data-total="rejeitado"]')?.textContent).toBe("0");
  });

  it("filtro por status refaz a carga com ?status=", async () => {
    const ch = abrir((c) => (c.url === "/api/ajustes-matricula?status=aprovado" ? json({ ajustes: [LISTA.ajustes[1]] }) : undefined));
    await screen.findByText("Beto Souza");
    fireEvent.change(screen.getByLabelText("Filtrar por status"), { target: { value: "aprovado" } });
    await waitFor(() => expect(ch.some((c) => c.url === "/api/ajustes-matricula?status=aprovado")).toBe(true));
    await waitFor(() => expect(screen.queryByText("Beto Souza")).toBeNull());
  });

  it("lista vazia", async () => {
    abrirTela("ajustes_matricula", (c) => (c.url === "/api/ajustes-matricula" ? json({ ajustes: [] }) : undefined));
    expect(await screen.findByText("Nenhuma solicitação encontrada.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela", async () => {
    abrirTela("ajustes_matricula", (c) => (c.url === "/api/ajustes-matricula" ? json({ error: "Sem permissão" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Sem permissão");
  });

  it("admin salva a revisão: PUT com status e resposta, toast e recarga", async () => {
    const ch = abrir((c) => (c.url === "/api/ajustes-matricula/7" && c.metodo === "PUT" ? json({ ok: true, conflito_aplicado: true }) : undefined));
    fireEvent.click(await screen.findByLabelText("Abrir solicitação 7"));
    const dlg = screen.getByRole("dialog");
    expect(within(dlg).getByText("Direito")).toBeTruthy();
    expect(within(dlg).getByText("10/11/2026")).toBeTruthy();
    fireEvent.change(within(dlg).getByRole("combobox"), { target: { value: "aprovado" } });
    fireEvent.change(within(dlg).getByPlaceholderText("Adicione uma resposta..."), { target: { value: "Creditado" } });
    fireEvent.click(within(dlg).getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0]).toEqual({
      url: "/api/ajustes-matricula/7",
      metodo: "PUT",
      corpo: JSON.stringify({ status: "aprovado", resposta_admin: "Creditado" }),
    });
    expect(await screen.findByText(/A venda foi creditada ao consultor/)).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/ajustes-matricula" && c.metodo === "GET").length).toBe(2));
  });

  it("aprovado com aviso do servidor mostra o aviso no toast", async () => {
    abrir((c) => (c.metodo === "PUT" ? json({ ok: true, conflito_aplicado: false, aviso: "sem kommo_user_id" }) : undefined));
    fireEvent.click(await screen.findByLabelText("Abrir solicitação 7"));
    fireEvent.change(within(screen.getByRole("dialog")).getByRole("combobox"), { target: { value: "aprovado" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect(await screen.findByText("Aprovado. sem kommo_user_id")).toBeTruthy();
  });

  it("erro do servidor ao salvar fica no diálogo e não fecha", async () => {
    abrir((c) => (c.metodo === "PUT" ? json({ ok: false, error: "Status inválido" }, 400) : undefined));
    fireEvent.click(await screen.findByLabelText("Abrir solicitação 7"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    const dlg = screen.getByRole("dialog");
    expect((await within(dlg).findByRole("alert")).textContent).toContain("Erro ao salvar: Status inválido");
  });

  it("quem não é admin vê o detalhe sem revisar e não grava", async () => {
    const ch = abrir(() => undefined, false);
    fireEvent.click(await screen.findByLabelText("Abrir solicitação 7"));
    const dlg = screen.getByRole("dialog");
    expect(within(dlg).getByText("RGM errado no lead")).toBeTruthy();
    expect(within(dlg).queryByRole("button", { name: "Salvar" })).toBeNull();
    expect(within(dlg).queryByRole("combobox")).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
  });
});
