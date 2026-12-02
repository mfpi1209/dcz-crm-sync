import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { CLICKS_WEBHOOK_URL } from "./Clicks";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const LINHAS = [
  { dia: "2026-11-02T00:00:00Z", campanha: "Black", total_cliques: 10 },
  { dia: "2026-11-03", campanha: "Black", total_cliques: 5 },
  { date: "2026-11-03", campaign: "Natal <b>x</b>", total: "7" },
  { created_at: "2026-11-04", cliques: 3 },
];

function webhook(resposta: (c: Chamada) => Response) {
  return (c: Chamada) => (c.url === CLICKS_WEBHOOK_URL ? resposta(c) : undefined);
}

const hoje = () => {
  const h = new Date();
  return `${h.getFullYear()}-${String(h.getMonth() + 1).padStart(2, "0")}-${String(h.getDate()).padStart(2, "0")}`;
};
const br = (iso: string) => iso.split("-").reverse().join("/");

/** Abre o calendário, escolhe os dias no mês aberto (hoje) e aplica. */
async function escolherPeriodo(ini: number, fim: number, incluirHoje = false) {
  fireEvent.click(await screen.findByRole("button", { name: /Selecione o período/ }, { timeout: 5000 }));
  const dlg = screen.getByRole("dialog", { name: "Selecionar período" });
  if (!incluirHoje) fireEvent.click(within(dlg).getByLabelText("Incluir hoje"));
  const h = new Date();
  const dia = (d: number) => `${String(d).padStart(2, "0")}/${String(h.getMonth() + 1).padStart(2, "0")}/${h.getFullYear()}`;
  const grupo = (t: string) => within(within(dlg).getByRole("group", { name: t }));
  if (ini) fireEvent.click(grupo("Data de início").getByRole("button", { name: dia(ini) }));
  if (fim) fireEvent.click(grupo("Data de término").getByRole("button", { name: dia(fim) }));
  fireEvent.click(within(dlg).getByRole("button", { name: "Aplicar" }));
  return dia;
}

describe("Clicks (QR Codes)", () => {
  it("abre sem chamar nada", async () => {
    const c = abrirTela("clicks", () => undefined);
    expect(await screen.findByText(/envie os parâmetros para a webhook do n8n/, {}, { timeout: 5000 })).toBeTruthy();
    expect(screen.getByText("Aguardando")).toBeTruthy();
    expect(c.filter((x) => x.url !== "/api/me" && x.url !== "/api/me/fixadas" && x.url !== "/api/avisos/nao-lidos")).toEqual([]);
  });

  it("sem período: avisa e não chama o webhook", async () => {
    const c = abrirTela("clicks", webhook(() => json([])));
    fireEvent.click(await screen.findByRole("button", { name: "CONSULTAR" }, { timeout: 5000 }));
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione o período no calendário.");
    expect(c.filter((x) => x.url === CLICKS_WEBHOOK_URL)).toEqual([]);
  });

  it("início maior que o fim: avisa e não chama o webhook", async () => {
    const c = abrirTela("clicks", webhook(() => json([])));
    await escolherPeriodo(20, 10);
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    expect((await screen.findByRole("alert")).textContent).toBe("A data inicial não pode ser maior que a data final.");
    expect(c.filter((x) => x.url === CLICKS_WEBHOOK_URL)).toEqual([]);
  });

  it("consulta: POST no webhook com as datas, tabela, resumo e filtro por campanha", async () => {
    const c = abrirTela("clicks", webhook(() => json({ data: LINHAS })));
    const dia = await escolherPeriodo(5, 15);
    expect(screen.getByText(`${dia(5)} → ${dia(15)}`)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    const tabela = await screen.findByRole("table", { name: "Cliques por dia e campanha" });
    const h = new Date();
    const p = (d: number) => `${h.getFullYear()}-${String(h.getMonth() + 1).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
    const chamada = c.filter((x) => x.url === CLICKS_WEBHOOK_URL);
    expect(chamada.length).toBe(1);
    expect(chamada[0].metodo).toBe("POST");
    expect(JSON.parse(chamada[0].corpo as string)).toEqual({ start_date: p(5), end_date: p(15) });
    const linhas = within(tabela).getAllByRole("row").slice(1);
    expect(linhas.map((l) => l.textContent)).toEqual([
      "02/11/2026Black10",
      "03/11/2026Black5",
      "03/11/2026Natal <b>x</b>7",
      "04/11/2026Sem campanha3",
    ]);
    expect(tabela.querySelector("b")).toBeNull();
    const resumo = screen.getByRole("region", { name: "Resumo da consulta" });
    expect(within(resumo).getByText("Concluído")).toBeTruthy();
    expect(within(resumo).getByText("Total de registros").nextSibling?.textContent).toBe("4");
    expect(within(resumo).getByText("Total de cliques").nextSibling?.textContent).toBe("25");
    expect(within(resumo).getByText("Campanhas únicas").nextSibling?.textContent).toBe("3");
    expect(await screen.findByText("Consulta enviada com sucesso.")).toBeTruthy();
    // filtro por campanha: só no navegador, sem nova chamada
    fireEvent.change(screen.getByLabelText("Filtrar por campanha"), { target: { value: "Black" } });
    expect(within(tabela).getAllByRole("row").length).toBe(3);
    expect(within(resumo).getByText("Total de cliques").nextSibling?.textContent).toBe("15");
    expect(within(resumo).getByText("Campanhas únicas").nextSibling?.textContent).toBe("1");
    expect(c.filter((x) => x.url === CLICKS_WEBHOOK_URL).length).toBe(1);
  });

  it("aceita o formato de lista e 'result' e 'rows'", async () => {
    abrirTela("clicks", webhook(() => json({ result: [{ dia: "2026-11-02", campanha: "A", total_cliques: 1 }] })));
    await escolherPeriodo(1, 2);
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    expect(await screen.findByText("02/11/2026")).toBeTruthy();
  });

  it("resposta em texto: mostra o aviso de nenhum dado", async () => {
    abrirTela("clicks", webhook(() => new Response("Workflow was started", { status: 200, headers: { "Content-Type": "text/plain" } })));
    await escolherPeriodo(1, 2);
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    expect(await screen.findByText("Nenhum dado encontrado para o período selecionado.")).toBeTruthy();
    expect(screen.getByText("Concluído")).toBeTruthy();
  });

  it("erro do webhook aparece na tela e no resumo, sem tabela", async () => {
    abrirTela("clicks", webhook(() => json({ message: "Webhook fora" }, 500)));
    await escolherPeriodo(1, 2);
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    const alerta = await screen.findByRole("alert");
    expect(alerta.textContent).toBe('Erro ao enviar para a webhook: {"message":"Webhook fora"}');
    expect(screen.getByText("Erro", { selector: "span" })).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByText("Consulta enviada com sucesso.")).toBeNull();
  });

  it("falha de rede mostra a mensagem do navegador", async () => {
    abrirTela("clicks", (c) => {
      if (c.url === CLICKS_WEBHOOK_URL) throw new TypeError("Failed to fetch");
      return undefined;
    });
    await escolherPeriodo(1, 2);
    fireEvent.click(screen.getByRole("button", { name: "CONSULTAR" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao enviar para a webhook: Failed to fetch");
  });

  it("Incluir hoje preenche o que faltar com a data de hoje; cancelar não muda o período", async () => {
    abrirTela("clicks", webhook(() => json([])));
    fireEvent.click(await screen.findByRole("button", { name: /Selecione o período/ }, { timeout: 5000 }));
    let dlg = screen.getByRole("dialog");
    fireEvent.click(within(dlg).getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(screen.getByText("Selecione o período")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Selecione o período/ }));
    dlg = screen.getByRole("dialog");
    fireEvent.click(within(dlg).getByRole("button", { name: "Aplicar" }));
    expect(screen.getByText(`${br(hoje())} → ${br(hoje())}`)).toBeTruthy();
  });

  it("navega entre os meses do calendário", async () => {
    abrirTela("clicks", () => undefined);
    fireEvent.click(await screen.findByRole("button", { name: /Selecione o período/ }, { timeout: 5000 }));
    const dlg = screen.getByRole("dialog");
    const g = within(within(dlg).getByRole("group", { name: "Data de início" }));
    const antes = g.getByText(/DE \d{4}$/).textContent;
    fireEvent.click(g.getByRole("button", { name: "Data de início: próximo mês" }));
    expect(g.getByText(/DE \d{4}$/).textContent).not.toBe(antes);
    fireEvent.click(g.getByRole("button", { name: "Data de início: mês anterior" }));
    expect(g.getByText(/DE \d{4}$/).textContent).toBe(antes);
  });

  it("sem a página clicks no /api/me, a rota não abre e nada é chamado", async () => {
    const c = abrirTela("clicks", webhook(() => json([])), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByText(/envie os parâmetros para a webhook do n8n/)).toBeNull();
    expect(c.filter((x) => x.url === CLICKS_WEBHOOK_URL)).toEqual([]);
  });
});
