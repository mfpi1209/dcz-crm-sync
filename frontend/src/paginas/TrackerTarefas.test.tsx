import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { chaveMes } from "./TrackerTarefas";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const LINHAS = [
  { id: 1, data_inicio: "05/10/2026", responsavel: "Luan", descricao: "Subir backup", mes: "Outubro", data_final: "06/10/2026", status: "Concluído" },
  { id: 2, data_inicio: "20/11/2026", responsavel: "Gustavo", descricao: "Trocar certificado", mes: "", data_final: "", status: "Pendente" },
  { id: 3, data_inicio: "25/11/2026", responsavel: "Luan", descricao: "Revisar firewall", mes: "Novembro", data_final: "", status: "Em andamento" },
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
  return abrirTela("tracker_tarefas", (c) => {
    if (c.url === "/api/tracker-tarefas" && c.metodo === "GET") return json({ ok: true, rows: LINHAS });
    return resposta(c);
  });
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const ordem = () => screen.getAllByTitle("Clique para editar").map((l) => within(l).getAllByRole("cell")[2].textContent);

describe("Tracker de Tarefas", () => {
  it("carrega, ordena pela data (mais nova primeiro) e conta por status", async () => {
    const ch = abrir();
    await screen.findByText("Revisar firewall");
    expect(ch.filter((c) => c.url === "/api/tracker-tarefas").map((c) => c.metodo)).toEqual(["GET"]);
    expect(ordem()).toEqual(["Revisar firewall", "Trocar certificado", "Subir backup"]);
    expect(within(screen.getByTestId("total-Pendente")).getByText("1")).toBeTruthy();
    expect(within(screen.getByTestId("total-Em andamento")).getByText("1")).toBeTruthy();
    expect(within(screen.getByTestId("total-Concluído")).getByText("1")).toBeTruthy();
  });

  it("mês vem da data quando a coluna está vazia", () => {
    expect(chaveMes(LINHAS[1])).toEqual({ key: "11", label: "Novembro" });
    expect(chaveMes(LINHAS[0])).toEqual({ key: "10", label: "Outubro" });
  });

  it("filtros de mês e responsável são locais (sem nova chamada) e refazem os totais", async () => {
    const ch = abrir();
    await screen.findByText("Revisar firewall");
    fireEvent.change(screen.getByLabelText("Responsável"), { target: { value: "Luan" } });
    expect(ordem()).toEqual(["Revisar firewall", "Subir backup"]);
    fireEvent.change(screen.getByLabelText("Mês"), { target: { value: "11" } });
    expect(ordem()).toEqual(["Revisar firewall"]);
    expect(within(screen.getByTestId("total-Pendente")).getByText("0")).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/tracker-tarefas").length).toBe(1);
  });

  it("erro do servidor aparece na tela", async () => {
    abrirTela("tracker_tarefas", (c) => (c.url === "/api/tracker-tarefas" ? json({ ok: false, error: "Supabase HTTP 502: x" }, 502) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Supabase HTTP 502: x");
  });

  it("nova tarefa sem descrição não grava", async () => {
    const ch = abrir();
    await screen.findByText("Revisar firewall");
    fireEvent.click(screen.getByRole("button", { name: "Nova tarefa" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Informe a descrição.");
    expect(escritas(ch)).toEqual([]);
  });

  it("nova tarefa: POST com o corpo, toast e recarga", async () => {
    const ch = abrir((c) => (c.url === "/api/tracker-tarefas" && c.metodo === "POST" ? json({ ok: true, row: { id: 9 } }) : undefined));
    await screen.findByText("Revisar firewall");
    fireEvent.click(screen.getByRole("button", { name: "Nova tarefa" }));
    fireEvent.change(screen.getByLabelText("Data início"), { target: { value: " 30/11/2026 " } });
    fireEvent.change(screen.getAllByLabelText("Responsável")[1], { target: { value: "William" } });
    fireEvent.change(screen.getByLabelText("Descrição"), { target: { value: " Migrar DNS " } });
    fireEvent.change(screen.getAllByLabelText("Mês")[1], { target: { value: "Novembro" } });
    fireEvent.change(screen.getByLabelText("Status"), { target: { value: "Em andamento" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    const e = escritas(ch)[0];
    expect([e.url, e.metodo]).toEqual(["/api/tracker-tarefas", "POST"]);
    expect(JSON.parse(e.corpo!)).toEqual({
      data_inicio: "30/11/2026",
      responsavel: "William",
      descricao: "Migrar DNS",
      mes: "Novembro",
      data_final: "",
      status: "Em andamento",
    });
    expect(await screen.findByText("Tarefa criada.")).toBeTruthy();
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/tracker-tarefas" && c.metodo === "GET").length).toBe(2));
  });

  it("editar: clique na linha, PATCH em /<id> com os campos", async () => {
    const ch = abrir((c) => (c.url === "/api/tracker-tarefas/2" && c.metodo === "PATCH" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByText("Trocar certificado"));
    expect((screen.getByLabelText("Descrição") as HTMLInputElement).value).toBe("Trocar certificado");
    fireEvent.change(screen.getByLabelText("Status"), { target: { value: "Concluído" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    expect(escritas(ch)[0].url).toBe("/api/tracker-tarefas/2");
    expect(escritas(ch)[0].metodo).toBe("PATCH");
    expect(JSON.parse(escritas(ch)[0].corpo!)).toMatchObject({ descricao: "Trocar certificado", responsavel: "Gustavo", data_inicio: "20/11/2026", status: "Concluído" });
    expect(await screen.findByText("Tarefa atualizada.")).toBeTruthy();
  });

  it("erro ao salvar aparece na tela e mantém a edição aberta", async () => {
    abrir((c) => (c.url === "/api/tracker-tarefas/2" ? json({ ok: false, error: "status inválido" }, 400) : undefined));
    fireEvent.click(await screen.findByText("Trocar certificado"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Erro ao salvar: status inválido");
    expect(screen.getByLabelText("Descrição")).toBeTruthy();
  });

  it("excluir pede confirmação e manda DELETE", async () => {
    const ch = abrir((c) => (c.url === "/api/tracker-tarefas/3" && c.metodo === "DELETE" ? json({ ok: true }) : undefined));
    await screen.findByText("Revisar firewall");
    fireEvent.click(screen.getByLabelText("Excluir tarefa 3"));
    expect(confirmar).toHaveBeenCalledWith("Excluir a tarefa #3?");
    await waitFor(() => expect(escritas(ch)).toEqual([{ url: "/api/tracker-tarefas/3", metodo: "DELETE", corpo: null }]));
    expect(await screen.findByText("Tarefa excluída.")).toBeTruthy();
  });

  it("excluir recusado não grava", async () => {
    const ch = abrir();
    await screen.findByText("Revisar firewall");
    confirmar.mockReturnValueOnce(false);
    fireEvent.click(screen.getByLabelText("Excluir tarefa 3"));
    expect(escritas(ch)).toEqual([]);
  });

  it("quem não é admin (403) vê o aviso e não pode criar", async () => {
    const ch = abrirTela("tracker_tarefas", (c) => (c.url === "/api/tracker-tarefas" ? json({ ok: false, error: "forbidden" }, 403) : undefined), false);
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
    expect((screen.getByRole("button", { name: "Nova tarefa" }) as HTMLButtonElement).disabled).toBe(true);
    expect(escritas(ch)).toEqual([]);
  });
});
