import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { URL_WEBHOOK } from "./LeadsPromotores";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const RESP = [
  { consultor: "Zeca", total_leads: 10, recadastro_sim: 4, recadastro_nao: 6 },
  { promotor: "Ana", total_leads: 1500, recadastro_sim: 500, recadastro_nao: 1000 },
  { total_leads: 2, recadastro_sim: 0, recadastro_nao: 2 },
];

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const webhook = (ch: Chamada[]) => ch.filter((c) => c.url === URL_WEBHOOK);
const abrir = (r: (c: Chamada) => Response | undefined, admin = true, paginas?: string[]) => abrirTela("leads_promotores", r, admin, paginas);
const total = (k: string) => document.querySelector(`[data-total="${k}"]`)?.textContent;
const hoje = () => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Sao_Paulo" }).format(new Date());

describe("Leads · Promotores", () => {
  it("consulta o webhook ao abrir (dia 1 do mês até hoje) e mostra dados e totais", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined));
    expect(await screen.findByRole("cell", { name: "Zeca" })).toBeTruthy();
    const w = webhook(ch);
    expect(w).toHaveLength(1);
    expect(w[0].metodo).toBe("POST");
    expect(JSON.parse(w[0].corpo ?? "{}")).toEqual({ start_date: `${hoje().slice(0, 7)}-01`, end_date: hoje() });
    expect(screen.getByRole("cell", { name: "Ana" })).toBeTruthy();
    expect(screen.getByRole("cell", { name: "Sem promotor" })).toBeTruthy();
    expect(total("total_leads")).toBe((1512).toLocaleString("pt-BR"));
    expect(total("recadastro_sim")).toBe("504");
    expect(total("recadastro_nao")).toBe((1008).toLocaleString("pt-BR"));
    expect(screen.getByText(/3 promotor\(es\)/)).toBeTruthy();
    expect(document.querySelector("[data-badge]")?.textContent).toBe("OK");
  });

  it("aceita resposta embrulhada em data e n8n json", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? json([{ json: RESP[0] }]) : undefined));
    expect(await screen.findByRole("cell", { name: "Zeca" })).toBeTruthy();
  });

  it("filtro de promotor é local: refaz os totais sem nova chamada", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined));
    await screen.findByRole("cell", { name: "Zeca" });
    fireEvent.change(screen.getByRole("combobox"), { target: { value: "Zeca" } });
    expect(total("total_leads")).toBe("10");
    expect(screen.queryByRole("cell", { name: "Ana" })).toBeNull();
    expect(webhook(ch)).toHaveLength(1);
  });

  it("buscar com novo período chama de novo com as datas", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined));
    await screen.findByRole("cell", { name: "Zeca" });
    const [ini, fim] = Array.from(document.querySelectorAll('input[type="date"]')) as HTMLInputElement[];
    fireEvent.change(ini, { target: { value: "2026-10-01" } });
    fireEvent.change(fim, { target: { value: "2026-10-31" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    await waitFor(() => expect(webhook(ch)).toHaveLength(2));
    expect(JSON.parse(webhook(ch)[1].corpo ?? "{}")).toEqual({ start_date: "2026-10-01", end_date: "2026-10-31" });
    expect(await screen.findByText(/Período: 01\/10\/2026 a 31\/10\/2026/)).toBeTruthy();
  });

  it("valida período sem chamar o webhook", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined));
    await screen.findByRole("cell", { name: "Zeca" });
    const [ini, fim] = Array.from(document.querySelectorAll('input[type="date"]')) as HTMLInputElement[];
    fireEvent.change(ini, { target: { value: "2026-11-20" } });
    fireEvent.change(fim, { target: { value: "2026-11-10" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("A data inicial não pode ser maior que a data final.");
    expect(document.querySelector("[data-badge]")?.textContent).toBe("Período inválido");
    fireEvent.change(ini, { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Selecione a data inicial e a data final.");
    expect(webhook(ch)).toHaveLength(1);
  });

  it("sem registros mostra Sem dados", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? json([]) : undefined));
    expect(await screen.findByText(/Nenhum registro encontrado/)).toBeTruthy();
    expect(document.querySelector("[data-badge]")?.textContent).toBe("Sem dados");
    expect(screen.getByText("Nenhum dado encontrado para o período selecionado.")).toBeTruthy();
  });

  it("erro do webhook aparece na tela", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? new Response("falhou feio", { status: 502 }) : undefined));
    const alerta = await screen.findByRole("alert");
    expect(alerta.textContent).toContain("Erro HTTP 502");
    expect(alerta.textContent).toContain("falhou feio");
    expect(document.querySelector("[data-badge]")?.textContent).toBe("Erro");
  });

  it("resposta em branco (o n8n sem resultado no período) não é erro: totais zerados", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? new Response("", { status: 200 }) : undefined));
    await waitFor(() => expect(document.querySelector("[data-badge]")?.textContent).not.toMatch(/Carregando|Buscando/));
    expect(screen.queryByRole("alert")).toBeNull();
    expect(document.querySelector("[data-badge]")?.textContent).not.toBe("Erro");
  });

  it("resposta que não é JSON vira erro na tela", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? new Response("<html>", { status: 200 }) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("não retornou JSON válido");
  });

  it("sem a página no /api/me não abre a tela nem chama o webhook", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined), false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 30));
    expect(within(document.body).queryByText("Resultado por promotor")).toBeNull();
    expect(webhook(ch)).toHaveLength(0);
  });
});
