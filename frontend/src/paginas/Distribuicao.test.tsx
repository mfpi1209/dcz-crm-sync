import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { ME_API_URL } from "./Distribuicao";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const DADOS = {
  fila_atendimento: 1200,
  fila_acolhimento: 30,
  distribuicao: [
    { id: 1, responsavel: "Ana Souza", status: "Ativo", almoco: "12:00", final_expediente: "18:00", pausa: "5", volume: "10", fila: "7", ultima_execucao: "10:30", tipo_atendimento: "Atendimento" },
    { id: 2, responsavel: "Bia <b>x</b>", status: "Inativo", almoco: "", final_expediente: "", pausa: "", volume: "", fila: "0", ultima_execucao: "", tipo_atendimento: "Acolhimento" },
    { id: 3, responsavel: "Carlos Dias", status: "Ativo", almoco: "13:00", final_expediente: "19:00", pausa: "0", volume: "4", fila: "2", ultima_execucao: "09:00", tipo_atendimento: "Acolhimento" },
  ],
};

interface Opcoes {
  get?: () => Response;
  salvar?: () => Response;
  email?: () => Response;
  setEmail?: () => Response;
}
function api(o: Opcoes = {}) {
  return (c: Chamada) => {
    if (c.url === "/api/distribuicao" && c.metodo === "GET") return (o.get ?? (() => json(DADOS)))();
    if (c.url === "/api/distribuicao" && c.metodo === "POST") return (o.salvar ?? (() => json({ ok: true })))();
    if (c.url === ME_API_URL) {
      const acao = JSON.parse(c.corpo ?? "{}").action;
      if (acao === "get_dist_email") return (o.email ?? (() => json({ success: true, data: [{ dist_id: 3, distribuir_email: true }] })))();
      if (acao === "set_dist_email") return (o.setEmail ?? (() => json({ success: true, data: [] })))();
    }
    return undefined;
  };
}
const abrir = (o?: Opcoes) => abrirTela("distribuicao", api(o));
const nomes = () => screen.getAllByRole("row").slice(1).map((r) => within(r).queryAllByText(/Ana Souza|Bia|Carlos Dias/)[0]?.textContent);

describe("Distribuição", () => {
  it("carrega nas URLs exatas, uma vez cada, e mostra filas, cartões e linhas ordenadas por fila", async () => {
    const c = abrir();
    expect(await screen.findByText("Ana Souza", {}, { timeout: 5000 })).toBeTruthy();
    expect(screen.getByTestId("fila-captura").textContent).toBe("1.200");
    expect(screen.getByTestId("fila-acolhimento").textContent).toBe("30");
    expect(screen.getByText("Em Atendimento").parentElement?.textContent).toContain("9");
    expect(screen.getByText("Total Ativos").parentElement?.textContent).toContain("2");
    expect(c.filter((x) => x.url === "/api/distribuicao" && x.metodo === "GET").length).toBe(1);
    const email = c.filter((x) => x.url === ME_API_URL);
    expect(email.length).toBe(1);
    expect(JSON.parse(email[0].corpo!)).toEqual({ action: "get_dist_email", params: {} });
    expect(nomes()).toEqual(["Bia <b>x</b>", "Carlos Dias", "Ana Souza"]);
    expect((screen.getByLabelText("Distribuir por e-mail para Carlos Dias") as HTMLInputElement).checked).toBe(true);
    expect((screen.getByLabelText("Distribuir por e-mail para Ana Souza") as HTMLInputElement).checked).toBe(false);
    expect(screen.getByText("3 registros")).toBeTruthy();
  });

  it("erro do servidor fica na tela", async () => {
    abrir({ get: () => json({ error: "n8n respondeu 500" }, 502) });
    expect((await screen.findByRole("alert", {}, { timeout: 5000 })).textContent).toContain("n8n respondeu 500");
  });

  it("falha ao ler o e-mail segue com todos desmarcados", async () => {
    abrir({ email: () => json({ success: false, error: "x" }) });
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    expect((screen.getByLabelText("Distribuir por e-mail para Carlos Dias") as HTMLInputElement).checked).toBe(false);
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("filtra por tipo e ordena pelo cabeçalho (alterna crescente e decrescente)", async () => {
    abrir();
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.change(screen.getByLabelText("Filtrar por tipo"), { target: { value: "Acolhimento" } });
    expect(nomes()).toEqual(["Bia <b>x</b>", "Carlos Dias"]);
    expect(screen.getByText("2 registros")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Ordenar por Fila"));
    expect(nomes()).toEqual(["Carlos Dias", "Bia <b>x</b>"]);
    fireEvent.change(screen.getByLabelText("Filtrar por tipo"), { target: { value: "Todos" } });
    fireEvent.click(screen.getByLabelText("Ordenar por Tipo"));
    expect(nomes()).toEqual(["Bia <b>x</b>", "Carlos Dias", "Ana Souza"]);
    fireEvent.click(screen.getByLabelText("Ordenar por Tipo"));
    expect(nomes()[0]).toBe("Ana Souza");
  });

  it("salvar: POST do Flask e do n8n com os valores editados, toast e nova carga", async () => {
    const c = abrir();
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.change(screen.getByLabelText("Status de Ana Souza"), { target: { value: "Inativo" } });
    fireEvent.change(screen.getByLabelText("Volume de Ana Souza"), { target: { value: "20" } });
    fireEvent.change(screen.getByLabelText("Almoço de Bia <b>x</b>"), { target: { value: "11:30" } });
    fireEvent.click(screen.getByLabelText("Distribuir por e-mail para Ana Souza"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar Alterações" }));
    expect(await screen.findByText("Alterações salvas com sucesso!", {}, { timeout: 5000 })).toBeTruthy();
    const post = c.find((x) => x.url === "/api/distribuicao" && x.metodo === "POST")!;
    expect(JSON.parse(post.corpo!)).toEqual([
      { id: 2, status: "Inativo", almoco: "11:30", final_expediente: "", pausa: "", volume: "", tipo_atendimento: "Acolhimento" },
      { id: 3, status: "Ativo", almoco: "13:00", final_expediente: "19:00", pausa: "0", volume: "4", tipo_atendimento: "Acolhimento" },
      { id: 1, status: "Inativo", almoco: "12:00", final_expediente: "18:00", pausa: "5", volume: "20", tipo_atendimento: "Atendimento" },
    ]);
    const set = c.find((x) => x.url === ME_API_URL && JSON.parse(x.corpo!).action === "set_dist_email")!;
    expect(JSON.parse(set.corpo!).params.items).toEqual([
      { dist_id: 2, responsavel: "Bia <b>x</b>", distribuir_email: false },
      { dist_id: 3, responsavel: "Carlos Dias", distribuir_email: true },
      { dist_id: 1, responsavel: "Ana Souza", distribuir_email: true },
    ]);
    await waitFor(() => expect(c.filter((x) => x.url === "/api/distribuicao" && x.metodo === "GET").length).toBe(2));
  });

  it("com filtro de tipo, salva só as linhas visíveis (como a antiga)", async () => {
    const c = abrir();
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.change(screen.getByLabelText("Filtrar por tipo"), { target: { value: "Atendimento" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar Alterações" }));
    await screen.findByText("Alterações salvas com sucesso!", {}, { timeout: 5000 });
    const post = c.find((x) => x.url === "/api/distribuicao" && x.metodo === "POST")!;
    expect(JSON.parse(post.corpo!).map((l: { id: number }) => l.id)).toEqual([1]);
  });

  it("erro do servidor ao salvar aparece na tela e não mostra sucesso nem recarrega", async () => {
    const c = abrir({ salvar: () => json({ ok: false, error: "n8n respondeu 500" }, 502) });
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.click(screen.getByRole("button", { name: "Salvar Alterações" }));
    expect((await screen.findByRole("alert", {}, { timeout: 5000 })).textContent).toContain("Erro ao salvar: n8n respondeu 500");
    expect(screen.queryByText("Alterações salvas com sucesso!")).toBeNull();
    expect(c.filter((x) => x.url === "/api/distribuicao" && x.metodo === "GET").length).toBe(1);
  });

  it("falha do n8n de e-mail ao salvar também aparece na tela", async () => {
    abrir({ setEmail: () => json({ success: false, error: "sem acesso" }) });
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.click(screen.getByRole("button", { name: "Salvar Alterações" }));
    expect((await screen.findByRole("alert", {}, { timeout: 5000 })).textContent).toContain("Erro ao salvar: sem acesso");
  });

  it("salvar sem permissão (403) mostra o aviso do front", async () => {
    abrir({ salvar: () => json({ error: "negado" }, 403) });
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.click(screen.getByRole("button", { name: "Salvar Alterações" }));
    expect((await screen.findByRole("alert", {}, { timeout: 5000 })).textContent).toContain("Você não tem permissão para esta tela.");
  });

  it("Atualizar descarta o que foi editado e consulta de novo", async () => {
    const c = abrir();
    await screen.findByText("Ana Souza", {}, { timeout: 5000 });
    fireEvent.change(screen.getByLabelText("Volume de Ana Souza"), { target: { value: "99" } });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(c.filter((x) => x.url === "/api/distribuicao" && x.metodo === "GET").length).toBe(2));
    await waitFor(() => expect((screen.getByLabelText("Volume de Ana Souza") as HTMLInputElement).value).toBe("10"));
  });

  it("usuário sem a página não vê a tela e não chama nada", async () => {
    const c = abrirTela("distribuicao", api(), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 50));
    expect(c.filter((x) => x.url === "/api/distribuicao" || x.url === ME_API_URL)).toEqual([]);
  });
});
