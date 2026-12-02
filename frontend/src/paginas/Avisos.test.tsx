import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const NAO_LIDOS = {
  count: 2,
  avisos: [
    { id: 1, titulo: "<b>Manutenção</b>", corpo: "Sistema para às 22h", prioridade: "urgente", created_at: "2026-11-20T13:30:00Z", autor: "root" },
    { id: 2, titulo: "Novidade", corpo: "Tela nova", prioridade: "normal", created_at: "2026-11-21T13:30:00Z", autor: null },
  ],
};
const TODOS = [{ ...NAO_LIDOS.avisos[0], lido: true }, { ...NAO_LIDOS.avisos[1], lido: false }];
const ADMIN = [
  { id: 1, titulo: "Manutenção", corpo: "Sistema para às 22h", prioridade: "urgente", created_at: "2026-11-20T13:30:00Z", expires_at: "2026-12-01T02:59:59Z", active: true, target_role: "todos", target_user_ids: [5, 6] },
  { id: 3, titulo: "Velho", corpo: "x", prioridade: "normal", created_at: "2026-10-01T13:30:00Z", expires_at: null, active: false, target_role: "gestor", target_user_ids: [] },
];
const USUARIOS = [{ id: 5, username: "ana", role: "viewer" }, { id: 6, username: "beto", role: "admin" }, { id: 7, username: "caio", role: "viewer" }];

window.scrollTo = vi.fn() as unknown as typeof window.scrollTo;

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela(
    "avisos",
    (c) => {
      if (c.url === "/api/avisos/nao-lidos") return resposta(c) ?? json(NAO_LIDOS);
      if (c.url === "/api/avisos" && c.metodo === "GET") return json(TODOS);
      if (c.url === "/api/avisos/admin") return json(ADMIN);
      if (c.url === "/api/avisos/usuarios") return json(USUARIOS);
      return resposta(c);
    },
    admin,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const principal = () => within(screen.getByRole("main"));

describe("Avisos", () => {
  it("carrega os não lidos (uma chamada) e mostra texto do servidor sem interpretar HTML", async () => {
    const ch = abrir();
    expect(await screen.findByText("<b>Manutenção</b>")).toBeTruthy();
    expect(document.querySelector("main b")).toBeNull();
    expect(ch.filter((c) => c.url === "/api/avisos/nao-lidos")).toHaveLength(1);
    expect(ch.filter((c) => c.url.startsWith("/api/avisos") && c.url !== "/api/avisos/nao-lidos")).toHaveLength(0);
    expect(screen.getByText("Sistema para às 22h")).toBeTruthy();
    expect(screen.getByText(/root/)).toBeTruthy();
    expect(screen.getByText(/Sistema$/)).toBeTruthy();
    expect(document.querySelector("[data-contagem]")?.textContent).toBe("2");
  });

  it("aba Todos lê /api/avisos e mostra Lido", async () => {
    const ch = abrir();
    await screen.findByText("Novidade");
    fireEvent.click(screen.getByRole("button", { name: /^Todos/ }));
    await waitFor(() => expect(ch.some((c) => c.url === "/api/avisos")).toBe(true));
    expect(await screen.findByText("Lido")).toBeTruthy();
  });

  it("erro do servidor aparece na tela", async () => {
    abrirTela("avisos", (c) => (c.url === "/api/avisos/nao-lidos" ? json({ error: "Banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Banco fora");
  });

  it("marcar como lido: POST, recarrega a lista e atualiza a contagem do sino", async () => {
    let lido = false;
    const ch = abrir((c) => {
      if (c.url === "/api/avisos/2/lido") {
        lido = true;
        return json({ ok: true });
      }
      if (c.url === "/api/avisos/nao-lidos" && lido) return json({ count: 1, avisos: [NAO_LIDOS.avisos[0]] });
      return undefined;
    });
    const barra = within(await screen.findByRole("banner", { name: "Barra da tela" }));
    expect(await barra.findByRole("link", { name: "Avisos, 2 não lidos" })).toBeTruthy();
    await screen.findByText("Novidade");
    const cartao = document.querySelector('[data-aviso="2"]') as HTMLElement;
    fireEvent.click(within(cartao).getByRole("button", { name: "Marcar como lido" }));
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/avisos/2/lido", metodo: "POST", corpo: null }]));
    expect(await barra.findByRole("link", { name: "Avisos, 1 não lidos" })).toBeTruthy();
    await waitFor(() => expect(screen.queryByText("Novidade")).toBeNull());
  });

  it("marcar todos como lidos: POST e toast", async () => {
    const ch = abrir((c) => (c.url === "/api/avisos/marcar-todos-lidos" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Marcar todos como lidos" }));
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/avisos/marcar-todos-lidos", metodo: "POST", corpo: null }]));
    expect(await screen.findByText("Avisos marcados como lidos")).toBeTruthy();
  });

  it("admin cria aviso: valida, depois POST com destinatários", async () => {
    const ch = abrir((c) => (c.url === "/api/avisos" && c.metodo === "POST" ? json({ ok: true, id: 9 }, 201) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: /Gerenciar/ }));
    await screen.findByText("Avisos cadastrados");
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Preencha título e corpo");
    fireEvent.change(screen.getByPlaceholderText("Título do aviso"), { target: { value: "Olá" } });
    fireEvent.change(screen.getByPlaceholderText("Conteúdo do aviso..."), { target: { value: "Corpo" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Selecione pelo menos um destinatário");
    expect(escritas(ch)).toHaveLength(0);
    await waitFor(() => expect(within(screen.getByLabelText("Adicionar usuário")).getByText("caio (viewer)")).toBeTruthy());
    fireEvent.change(screen.getByLabelText("Adicionar usuário"), { target: { value: "7" } });
    fireEvent.change(screen.getByDisplayValue("Normal"), { target: { value: "urgente" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0].url).toBe("/api/avisos");
    expect(escritas(ch)[0].metodo).toBe("POST");
    expect(JSON.parse(escritas(ch)[0].corpo ?? "{}")).toEqual({
      titulo: "Olá", corpo: "Corpo", prioridade: "urgente", target_role: "todos", target_user_ids: [7], expires_at: null,
    });
    expect(await screen.findByText("Aviso enviado")).toBeTruthy();
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/avisos/admin").length).toBe(2));
  });

  it("admin edita: PUT com os dados do aviso; erro do servidor fica no formulário", async () => {
    const ch = abrir((c) => (c.url === "/api/avisos/1" && c.metodo === "PUT" ? json({ error: "Título e corpo são obrigatórios" }, 400) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: /Gerenciar/ }));
    expect((await screen.findAllByText("2 usuários"))[0].getAttribute("title")).toBe("ana, beto");
    expect(screen.getByText("gestor (legado)")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Editar aviso 1"));
    expect(screen.getByText("Editar Aviso")).toBeTruthy();
    expect((screen.getByPlaceholderText("Título do aviso") as HTMLInputElement).value).toBe("Manutenção");
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0].url).toBe("/api/avisos/1");
    expect(escritas(ch)[0].metodo).toBe("PUT");
    expect(JSON.parse(escritas(ch)[0].corpo ?? "{}")).toMatchObject({ titulo: "Manutenção", target_user_ids: [5, 6], expires_at: "2026-12-01" });
    expect((await screen.findByRole("alert")).textContent).toContain("Título e corpo são obrigatórios");
  });

  it("desativar pede confirmação e faz DELETE", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValueOnce(true);
    const ch = abrir((c) => (c.url === "/api/avisos/1" && c.metodo === "DELETE" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: /Gerenciar/ }));
    const botao = await screen.findByLabelText("Desativar aviso 1");
    expect(screen.queryByLabelText("Desativar aviso 3")).toBeNull();
    fireEvent.click(botao);
    expect(conf).toHaveBeenCalledWith("Desativar este aviso?");
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.click(botao);
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/avisos/1", metodo: "DELETE", corpo: null }]));
  });

  it("quem não é admin não vê Gerenciar e não chama as APIs de admin", async () => {
    const ch = abrir(() => undefined, false);
    await screen.findByText("Novidade");
    expect(screen.queryByRole("button", { name: /Gerenciar/ })).toBeNull();
    expect(ch.some((c) => c.url === "/api/avisos/admin" || c.url === "/api/avisos/usuarios")).toBe(false);
    expect(principal().queryByText("Avisos cadastrados")).toBeNull();
  });
});
