import { act, cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const STATUS = {
  ok: true,
  data: {
    leads_count: 12345,
    contacts_count: 800,
    depara_count: 42,
    web: "https://comercialcruzeiro.bwipo.com/x",
    entities: [
      { entity_type: "deals", last_sync_at: "2026-11-30T12:00:00Z", records_synced: 1500, status: "completed" },
      { entity_type: "contacts", last_sync_at: null, records_synced: 0, status: "error" },
    ],
  },
};
const FUNIL = {
  ok: true,
  data: {
    new_today: 7,
    total: 100,
    stages: [{ name: "Novo", pipeline: "Principal", count: 60 }, { name: "Ganho", pipeline: "Principal", count: 40, is_won: true }],
    by_stage: [{ pipeline_name: "Principal", stage_name: "Novo <i>x</i>", total: 75 }, { pipeline_name: "Principal", stage_name: "Ganho", total: 25 }],
  },
};
const RECENTES = { ok: true, data: { leads_updated: 321 } };
const DEPARA = {
  ok: true,
  data: {
    matches: [{ kommo_lead_id: 55, kommo_name: "Ana K", bwipo_deal_id: "b-1", bwipo_name: "Ana B", match_type: "rgm", confidence: 1 }],
    kommo: [{ id: 99, name: "Beto <b>K</b>", rgm: "123" }],
    bwipo: [{ id: "bw-7", contact_name: "Beto B", number: 8, stage_name: "Novo", owner_name: "Caio" }],
  },
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "bwipo_sync",
    (c) => {
      const r = resposta(c);
      if (r) return r;
      if (c.url === "/api/bwipo/status") return json(STATUS);
      if (c.url === "/api/bwipo/funnel") return json(FUNIL);
      if (c.url.startsWith("/api/bwipo/recent-changes")) return json(RECENTES);
      if (c.url.startsWith("/api/bwipo/depara") && c.metodo === "GET") return json(DEPARA);
      return undefined;
    },
    admin,
    paginas,
  );
}
const bw = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/bwipo"));
const urls = (ch: Chamada[]) => bw(ch).map((c) => `${c.metodo} ${c.url}`);
const kpi = (r: string) => document.querySelector(`[data-kpi="${r}"]`)?.textContent;
const tarefaUrl = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/bwipo/task/"));

describe("Sync Bwipo", () => {
  it("carrega as 4 APIs ao abrir e mostra os dados", async () => {
    const ch = abrir();
    expect(await screen.findByText("Ganho", { selector: "td" })).toBeTruthy();
    expect(urls(ch).sort()).toEqual(
      ["GET /api/bwipo/depara", "GET /api/bwipo/funnel", "GET /api/bwipo/recent-changes?hours=24", "GET /api/bwipo/status"].sort(),
    );
    expect(document.querySelector("[data-host]")?.textContent).toBe("comercialcruzeiro.bwipo.com");
    expect(kpi("Negócios no CRM")).toBe((12345).toLocaleString("pt-BR"));
    expect(kpi("Atualizados")).toBe("321");
    expect(screen.getByText("Últimas 24h", { selector: "p" })).toBeTruthy();
    expect(kpi("Depara Kommo")).toBe("42");
    expect(document.querySelector('[data-funil="novos"]')?.textContent).toBe("7");
    expect(screen.getByText("Negócios", { selector: "td" })).toBeTruthy();
    expect(screen.getByText("Novo <i>x</i>")).toBeTruthy();
    expect(document.querySelector("main i")).toBeNull();
    expect(screen.getByText("75.0%")).toBeTruthy();
    expect(screen.getByText("completed")).toBeTruthy();
    expect(screen.getByText("Ana K")).toBeTruthy();
    expect(screen.getByText("Beto <b>K</b>")).toBeTruthy();
    expect(screen.getByText("Nenhuma sincronização executada nesta sessão.")).toBeTruthy();
  });

  it("trocar o período refaz só as mudanças recentes; Atualizar refaz as 4", async () => {
    const ch = abrir((c) => (c.url === "/api/bwipo/recent-changes?hours=48" ? json({ ok: true, data: { leads_updated: 9 } }) : undefined));
    await screen.findByText("Ana K");
    fireEvent.change(screen.getByLabelText("Período das mudanças"), { target: { value: "48" } });
    await waitFor(() => expect(kpi("Atualizados")).toBe("9"));
    expect(bw(ch)).toHaveLength(5);
    expect(screen.getByText("Últimas 48h", { selector: "p" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(bw(ch)).toHaveLength(9));
  });

  it("erro do servidor aparece na tela", async () => {
    abrir((c) => (c.url === "/api/bwipo/status" ? json({ ok: false, error: "BWIPO fora do ar" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("BWIPO fora do ar");
  });

  it("Sync Incremental: POST sem confirmação, lê a tarefa a cada 1,5 s e para ao concluir", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let n = 0;
    const ch = abrir((c) => {
      if (c.url === "/api/bwipo/sync") return json({ ok: true, task_id: "ab12" });
      if (c.url === "/api/bwipo/task/ab12") {
        n += 1;
        if (n < 3) return json({ ok: true, data: { status: "running", progress: n * 30, mode: "delta", message: "Baixando", log: [{ time: "10:00:01", msg: "contatos <b>1</b>" }] } });
        return json({ ok: true, data: { status: "completed", progress: 100, mode: "delta", message: "Fim", log: [] } });
      }
      return undefined;
    });
    const conf = vi.spyOn(window, "confirm");
    await screen.findByText("Ana K");
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    await waitFor(() => expect(tarefaUrl(ch)).toHaveLength(1));
    const post = ch.filter((c) => c.metodo === "POST");
    expect(post).toEqual([{ url: "/api/bwipo/sync", metodo: "POST", corpo: JSON.stringify({ mode: "delta" }) }]);
    expect(conf).not.toHaveBeenCalled();
    expect(await screen.findByText("[INCREMENTAL] Baixando")).toBeTruthy();
    expect(screen.getByText("30%")).toBeTruthy();
    expect(screen.getByText("contatos <b>1</b>", { exact: false })).toBeTruthy();
    expect((screen.getByRole("button", { name: "Sync Incremental" }) as HTMLButtonElement).disabled).toBe(true);
    expect((screen.getByRole("button", { name: "Full Sync" }) as HTMLButtonElement).disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(await screen.findByText("Sync Bwipo concluído")).toBeTruthy();
    expect(tarefaUrl(ch)).toHaveLength(3);
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/bwipo/status").length).toBe(2));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(tarefaUrl(ch)).toHaveLength(3);
    expect((screen.getByRole("button", { name: "Sync Incremental" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("tarefa com erro mostra a mensagem do servidor e para de ler", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const ch = abrir((c) => {
      if (c.url === "/api/bwipo/sync") return json({ ok: true, task_id: "zz" });
      if (c.url === "/api/bwipo/task/zz") return json({ ok: true, data: { status: "error", progress: 10, mode: "full", message: "Token inválido", log: [] } });
      return undefined;
    });
    await screen.findByText("Ana K");
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    expect((await screen.findByText("Token inválido", { selector: "[role=alert]" })).textContent).toBe("Token inválido");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(tarefaUrl(ch)).toHaveLength(1);
  });

  it("Full Sync pede confirmação: cancelar não grava, confirmar faz POST {mode:full}", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValueOnce(true);
    const ch = abrir((c) => (c.url === "/api/bwipo/sync" ? json({ ok: false, error: "Já existe um sync Bwipo em andamento." }, 409) : undefined));
    await screen.findByText("Ana K");
    fireEvent.click(screen.getByRole("button", { name: "Full Sync" }));
    expect(conf).toHaveBeenCalledWith("Full Sync baixa todos os negócios/contatos do Bwipo e marca o que sumiu. Continuar?");
    expect(ch.filter((c) => c.metodo === "POST")).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Full Sync" }));
    await waitFor(() => expect(ch.filter((c) => c.metodo === "POST")).toHaveLength(1));
    expect(ch.filter((c) => c.metodo === "POST")[0]).toEqual({ url: "/api/bwipo/sync", metodo: "POST", corpo: JSON.stringify({ mode: "full" }) });
    expect((await screen.findByRole("alert")).textContent).toContain("Já existe um sync Bwipo em andamento.");
    expect((screen.getByRole("button", { name: "Full Sync" }) as HTMLButtonElement).disabled).toBe(false);
    expect(tarefaUrl(ch)).toHaveLength(0);
  });

  it("Cancelar faz POST com o id da tarefa", async () => {
    const ch = abrir((c) => {
      if (c.url === "/api/bwipo/sync") return json({ ok: true, task_id: "k9" });
      if (c.url === "/api/bwipo/task/k9") return json({ ok: true, data: { status: "running", progress: 5, mode: "delta", message: "x", log: [] } });
      if (c.url === "/api/bwipo/sync/cancel") return json({ ok: true });
      return undefined;
    });
    await screen.findByText("Ana K");
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    await screen.findByText("[INCREMENTAL] x");
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    await waitFor(() => expect(ch.some((c) => c.url === "/api/bwipo/sync/cancel")).toBe(true));
    expect(ch.find((c) => c.url === "/api/bwipo/sync/cancel")).toEqual({ url: "/api/bwipo/sync/cancel", metodo: "POST", corpo: JSON.stringify({ task_id: "k9" }) });
  });

  it("busca no depara usa ?q= e vincular faz POST, toast e repete a busca", async () => {
    const ch = abrir((c) => (c.url === "/api/bwipo/depara" && c.metodo === "POST" ? json({ ok: true }) : undefined));
    await screen.findByText("Ana K");
    fireEvent.change(screen.getByPlaceholderText("Nome, RGM, telefone ou ID Kommo…"), { target: { value: "  Beto Ç " } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    await waitFor(() => expect(ch.some((c) => c.url === `/api/bwipo/depara?q=${encodeURIComponent("Beto Ç")}`)).toBe(true));
    fireEvent.click(await screen.findByRole("button", { name: "Vincular ao 1º Kommo da busca" }));
    await waitFor(() => expect(ch.filter((c) => c.metodo === "POST")).toHaveLength(1));
    expect(ch.filter((c) => c.metodo === "POST")[0]).toEqual({
      url: "/api/bwipo/depara",
      metodo: "POST",
      corpo: JSON.stringify({ kommo_lead_id: 99, bwipo_deal_id: "bw-7", kommo_name: "Beto <b>K</b>" }),
    });
    expect(await screen.findByText("Depara gravado: Kommo 99 → Bwipo bw-7")).toBeTruthy();
    await waitFor(() => expect(ch.filter((c) => c.url === `/api/bwipo/depara?q=${encodeURIComponent("Beto Ç")}`).length).toBe(2));
  });

  it("erro ao vincular aparece na tela", async () => {
    abrir((c) => (c.url === "/api/bwipo/depara" && c.metodo === "POST" ? json({ ok: false, error: "Já vinculado" }, 400) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Vincular ao 1º Kommo da busca" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Já vinculado");
  });

  it("sem a página no /api/me não abre a tela nem chama a API", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 30));
    expect(screen.queryByText("Funil de Vendas")).toBeNull();
    expect(bw(ch)).toHaveLength(0);
  });
});
