import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { tempoMedio } from "./LeadsParados";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const L = (id: number, nome: string, uid: number | null, consultor: string, seg: number, contato: number | null) => ({
  id, name: nome, responsible_user_id: uid, contact_id: contato, consultor,
  updated_at: "30/11/2026 09:00", tempo_parado: `${Math.floor(seg / 3600)}h ${Math.floor((seg % 3600) / 60)}min`, segundos_parado: seg,
});
const LISTA = {
  leads: [L(101, "Ana Lead", 7, "Zeca", 7500, 900), L(102, "Beto Lead", 8, "Alice", 3700, null), L(103, "Caio Lead", 7, "Zeca", 3600, 903)],
  total: 3,
};
const URL1 = "/api/leads-parados?horas=1";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("leads_parados", (c) => (c.url === URL1 ? json(LISTA) : resposta(c)));
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Leads parados", () => {
  it("carrega com horas=1 e mostra leads, total, média e link do Kommo", async () => {
    const ch = abrir();
    expect(await screen.findByText("Ana Lead")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/leads-parados")).map((c) => c.url)).toEqual([URL1]);
    expect(document.querySelector("[data-total]")?.textContent).toBe("3 leads parados");
    expect(screen.getByText("2h 5min")).toBeTruthy();
    expect(screen.getByText("101").getAttribute("href")).toBe("https://admamoeduitcombr.kommo.com/leads/detail/101");
    expect(document.querySelector("[data-media]")?.textContent).toContain("1h 22min");
    expect(tempoMedio([L(1, "a", 1, "x", 1800, null)])).toBe("30min");
  });

  it("filtra por consultor sem nova chamada e muda as horas com a URL exata", async () => {
    const ch = abrir((c) => (c.url === "/api/leads-parados?horas=6" ? json({ leads: [] }) : undefined));
    await screen.findByText("Ana Lead");
    const opcoes = within(screen.getByLabelText("Consultor")).getAllByRole("option").map((o) => o.textContent);
    expect(opcoes).toEqual(["Todos", "Alice", "Zeca"]);
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "8" } });
    expect(screen.queryByText("Ana Lead")).toBeNull();
    expect(screen.getByText("Beto Lead")).toBeTruthy();
    expect(document.querySelector("[data-total]")?.textContent).toBe("1 lead parado");
    expect(ch.filter((c) => c.url.startsWith("/api/leads-parados"))).toHaveLength(1);
    fireEvent.change(screen.getByLabelText("Mín. parado"), { target: { value: "6" } });
    expect(await screen.findByText("Nenhum lead parado")).toBeTruthy();
    expect(ch.some((c) => c.url === "/api/leads-parados?horas=6")).toBe(true);
  });

  it("Atualizar refaz a carga", async () => {
    const ch = abrir();
    await screen.findByText("Ana Lead");
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(ch.filter((c) => c.url === URL1)).toHaveLength(2));
  });

  it("erro do servidor na lista aparece na tela", async () => {
    abrirTela("leads_parados", (c) => (c.url.startsWith("/api/leads-parados") ? json({ error: "KOMMO_TOKEN não configurado" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("KOMMO_TOKEN não configurado");
  });

  it("distribuir sem seleção avisa e não grava", async () => {
    const ch = abrir();
    await screen.findByText("Ana Lead");
    fireEvent.click(screen.getByRole("button", { name: "Distribuir" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Selecione pelo menos um lead");
    expect(escritas(ch)).toHaveLength(0);
  });

  it("distribui os marcados: POST com o corpo exato, toast e recarga", async () => {
    const ch = abrir((c) => (c.url === "/api/leads-parados/distribuir" ? json({ ok: true, total: 2 }) : undefined));
    await screen.findByText("Ana Lead");
    fireEvent.click(screen.getByLabelText("Marcar lead 101"));
    fireEvent.click(screen.getByLabelText("Marcar lead 102"));
    expect(document.querySelector("[data-selecionados]")?.textContent).toBe("2 selecionados");
    fireEvent.click(screen.getByRole("button", { name: "Distribuir" }));
    expect(await screen.findByText("Concluído! (2 leads)")).toBeTruthy();
    const w = escritas(ch);
    expect(w).toHaveLength(1);
    expect(w[0].metodo).toBe("POST");
    expect(w[0].url).toBe("/api/leads-parados/distribuir");
    expect(JSON.parse(w[0].corpo ?? "{}")).toEqual({
      leads: [
        { lead_id: 101, contact_id: 900, responsible_user_id: 7 },
        { lead_id: 102, contact_id: null, responsible_user_id: 8 },
      ],
    });
    await waitFor(() => expect(ch.filter((c) => c.url === URL1)).toHaveLength(2));
  });

  it("marcar todos seleciona tudo", async () => {
    abrir();
    await screen.findByText("Ana Lead");
    fireEvent.click(screen.getByLabelText("Marcar todos"));
    expect(document.querySelector("[data-selecionados]")?.textContent).toBe("3 selecionados");
  });

  it("erro ao distribuir aparece na tela e a seleção continua", async () => {
    const ch = abrir((c) => (c.url === "/api/leads-parados/distribuir" ? json({ error: "n8n fora" }, 502) : undefined));
    await screen.findByText("Ana Lead");
    fireEvent.click(screen.getByLabelText("Marcar lead 103"));
    fireEvent.click(screen.getByRole("button", { name: "Distribuir" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Erro: n8n fora");
    expect(screen.queryByText(/Concluído/)).toBeNull();
    expect((screen.getByLabelText("Marcar lead 103") as HTMLInputElement).checked).toBe(true);
    expect(ch.filter((c) => c.url === URL1)).toHaveLength(1);
  });

  it("sem a página no /api/me a tela não abre nem chama a API", async () => {
    const ch = abrirTela("leads_parados", () => json(LISTA), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(ch.some((c) => c.url.startsWith("/api/leads-parados"))).toBe(false);
  });
});
