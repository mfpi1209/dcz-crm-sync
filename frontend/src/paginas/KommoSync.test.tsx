import { act, cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// chart.js não desenha no jsdom: um Chart falso guarda a configuração de cada gráfico.
const graficos = vi.hoisted(() => [] as { config: any; destruido: boolean }[]);
vi.mock("chart.js", () => {
  class Chart {
    static register() {}
    config: any;
    destruido = false;
    constructor(_ctx: unknown, config: any) {
      this.config = config;
      graficos.push(this);
    }
    destroy() {
      this.destruido = true;
    }
  }
  const nada = {};
  return { Chart, BarController: nada, BarElement: nada, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada, Legend: nada, Filler: nada };
});

const STATUS = {
  ok: true,
  data: {
    leads_count: 12345,
    contacts_count: 800,
    entities: [
      { entity_type: "leads", last_sync_at: "2026-11-30T12:00:00Z", records_synced: 1500, status: "success" },
      { entity_type: "custom_fields", last_sync_at: null, records_synced: 0, status: "error" },
    ],
  },
};
const ETAPAS = {
  ok: true,
  data: [
    { pipeline_name: "Principal", stage_name: "Novo <i>x</i>", total: 75 },
    { pipeline_name: "Principal", stage_name: "Ganho", total: 25 },
  ],
};
const RECENTES = { ok: true, data: { hours: 24, leads_updated: 321, won_leads: 5, updated_by_stage: [{ stage_name: "Aceite", total: 4 }, { stage_name: "Boleto", total: 9 }] } };
const FUNIL = {
  ok: true,
  data: {
    new_today: 7,
    total: 100,
    source: "db",
    synced_at: "30/11 10:00",
    stages: [
      { key: "sem_resposta", label: "Sem Resposta", count: 60, pct: 60, highlight: true, delta: 3 },
      { key: "aceite", label: "Aceite", count: 40, pct: 40, highlight: true },
    ],
  },
};

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "kommo_sync",
    (c) => {
      const r = resposta(c);
      if (r) return r;
      if (c.url.startsWith("/api/kommo/funnel-live")) return json(FUNIL);
      if (c.url === "/api/kommo/status") return json(STATUS);
      if (c.url === "/api/kommo/leads-by-stage") return json(ETAPAS);
      if (c.url.startsWith("/api/kommo/recent-changes")) return json(RECENTES);
      return undefined;
    },
    admin,
    paginas,
  );
}
const ko = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/kommo"));
const urls = (ch: Chamada[]) => ko(ch).map((c) => `${c.metodo} ${c.url}`);
const kpi = (r: string) => document.querySelector(`[data-kpi="${r}"]`)?.textContent;
const tarefaUrl = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/kommo/task/"));

describe("Sync Comercial (Kommo)", () => {
  it("carrega as 4 APIs ao abrir e mostra os dados", async () => {
    const ch = abrir();
    expect(await screen.findByText("Ganho", { selector: "td" })).toBeTruthy();
    expect(urls(ch).sort()).toEqual(
      ["GET /api/kommo/funnel-live", "GET /api/kommo/leads-by-stage", "GET /api/kommo/recent-changes?hours=24", "GET /api/kommo/status"].sort(),
    );
    expect(kpi("Leads no CRM")).toBe((12345).toLocaleString("pt-BR"));
    expect(kpi("Contatos")).toBe("800");
    expect(kpi("Atualizados")).toBe("321");
    expect(kpi("Ganhos")).toBe("5");
    expect(screen.getByText("Ganhos (últimas 24h)")).toBeTruthy();
    expect(document.querySelector('[data-funil="novos"]')?.textContent).toBe("7");
    expect(document.querySelector('[data-funil="total"]')?.textContent).toBe("100");
    expect(document.querySelector('[data-funil="origem"]')?.textContent).toBe("Espelho Bwipo (30/11 10:00)");
    expect(screen.getAllByText("Sem Resposta").length).toBeGreaterThan(0);
    expect(screen.getByText("Novo <i>x</i>")).toBeTruthy();
    expect(document.querySelector("main i")).toBeNull();
    expect(screen.getByText("75.0%")).toBeTruthy();
    expect(screen.getByText("Leads", { selector: "td" })).toBeTruthy();
    expect(screen.getByText(/● success/)).toBeTruthy();
    expect(screen.getByText(/✕ error/)).toBeTruthy();
    expect(screen.getByText("Custom Fields")).toBeTruthy();
    expect(screen.getByText("Nenhuma sincronização executada nesta sessão.")).toBeTruthy();
  });

  it("gráfico de atividade usa as etapas e cores do tema", async () => {
    abrir();
    await screen.findByText("Ganho", { selector: "td" });
    await waitFor(() => expect(graficos.length).toBeGreaterThan(0));
    const g = graficos[graficos.length - 1].config;
    expect(g.type).toBe("bar");
    expect(g.options.indexAxis).toBe("y");
    expect(g.data.labels).toEqual(["Aceite", "Boleto"]);
    expect(g.data.datasets[0].data).toEqual([4, 9]);
    expect(g.options.plugins.legend.display).toBe(false);
  });

  it("Atualizar Live força o funil (?force=1) e só ele", async () => {
    const ch = abrir();
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar Live" }));
    await waitFor(() => expect(ko(ch)).toHaveLength(5));
    expect(urls(ch)[4]).toBe("GET /api/kommo/funnel-live?force=1");
  });

  it("trocar o período refaz só as mudanças recentes; Atualizar refaz as 4", async () => {
    const ch = abrir((c) => (c.url === "/api/kommo/recent-changes?hours=48" ? json({ ok: true, data: { hours: 48, leads_updated: 9, won_leads: 1, updated_by_stage: [] } }) : undefined));
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.change(screen.getByLabelText("Período das mudanças"), { target: { value: "48" } });
    await waitFor(() => expect(kpi("Atualizados")).toBe("9"));
    expect(ko(ch)).toHaveLength(5);
    expect(screen.getByText("Nenhum lead atualizado no período.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(ko(ch)).toHaveLength(9));
  });

  it("erro do servidor aparece na tela (status e funil)", async () => {
    abrir((c) => {
      if (c.url === "/api/kommo/status") return json({ ok: false, error: "PG fora do ar" }, 500);
      if (c.url.startsWith("/api/kommo/funnel-live")) return json({ ok: false, error: "Token do Bwipo ausente" }, 500);
      return undefined;
    });
    expect(await screen.findByText(/PG fora do ar/)).toBeTruthy();
    expect(await screen.findByText(/Token do Bwipo ausente/)).toBeTruthy();
  });

  it("Sync Incremental: POST sem confirmação, lê a tarefa a cada 1,5 s e para ao concluir", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let n = 0;
    const ch = abrir((c) => {
      if (c.url === "/api/kommo/sync") return json({ ok: true, task_id: "ab12" });
      if (c.url === "/api/kommo/task/ab12") {
        n += 1;
        if (n < 3) return json({ ok: true, data: { status: "running", progress: n * 30, mode: "delta", message: "Baixando", log: [{ time: "10:00:01", msg: "leads <b>1</b>" }] } });
        return json({ ok: true, data: { status: "completed", progress: 100, mode: "delta", message: "Fim", log: [] } });
      }
      return undefined;
    });
    const conf = vi.spyOn(window, "confirm");
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    await waitFor(() => expect(tarefaUrl(ch)).toHaveLength(1));
    expect(ch.filter((c) => c.metodo === "POST")).toEqual([{ url: "/api/kommo/sync", metodo: "POST", corpo: JSON.stringify({ mode: "delta" }) }]);
    expect(conf).not.toHaveBeenCalled();
    expect(await screen.findByText("[INCREMENTAL] Baixando")).toBeTruthy();
    expect(screen.getByText("30%")).toBeTruthy();
    expect(screen.getByText("leads <b>1</b>", { exact: false })).toBeTruthy();
    expect((screen.getByRole("button", { name: "Sync Incremental" }) as HTMLButtonElement).disabled).toBe(true);
    expect((screen.getByRole("button", { name: "Full Sync" }) as HTMLButtonElement).disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(await screen.findByText("Sync Comercial concluído")).toBeTruthy();
    expect(tarefaUrl(ch)).toHaveLength(3);
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/kommo/status").length).toBe(2));
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/kommo/funnel-live").length).toBe(2));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(tarefaUrl(ch)).toHaveLength(3);
    expect((screen.getByRole("button", { name: "Sync Incremental" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("tarefa com erro mostra a mensagem do servidor e para de ler", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const ch = abrir((c) => {
      if (c.url === "/api/kommo/sync") return json({ ok: true, task_id: "zz" });
      if (c.url === "/api/kommo/task/zz") return json({ ok: true, data: { status: "error", progress: 10, mode: "full", message: "Token inválido", log: [] } });
      return undefined;
    });
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    expect((await screen.findByText("Token inválido", { selector: "[role=alert]" })).textContent).toBe("Token inválido");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(tarefaUrl(ch)).toHaveLength(1);
  });

  it("tarefa que sumiu (404) mostra o erro do servidor e libera os botões", async () => {
    const ch = abrir((c) => {
      if (c.url === "/api/kommo/sync") return json({ ok: true, task_id: "x1" });
      if (c.url === "/api/kommo/task/x1") return json({ ok: false, error: "Tarefa não encontrada" }, 404);
      return undefined;
    });
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Tarefa não encontrada");
    expect(tarefaUrl(ch)).toHaveLength(1);
    expect((screen.getByRole("button", { name: "Sync Incremental" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("Full Sync pede confirmação: cancelar não grava, confirmar faz POST {mode:full}", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValueOnce(true);
    const ch = abrir((c) => (c.url === "/api/kommo/sync" ? json({ ok: false, error: "Sincronização já em andamento." }, 409) : undefined));
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Full Sync" }));
    expect(conf).toHaveBeenCalledTimes(1);
    expect(String(conf.mock.calls[0][0])).toContain("Full Sync baixa TODOS os leads do Kommo");
    expect(ch.filter((c) => c.metodo === "POST")).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Full Sync" }));
    await waitFor(() => expect(ch.filter((c) => c.metodo === "POST")).toHaveLength(1));
    expect(ch.filter((c) => c.metodo === "POST")[0]).toEqual({ url: "/api/kommo/sync", metodo: "POST", corpo: JSON.stringify({ mode: "full" }) });
    expect((await screen.findByRole("alert")).textContent).toContain("Sincronização já em andamento.");
    expect((screen.getByRole("button", { name: "Full Sync" }) as HTMLButtonElement).disabled).toBe(false);
    expect(tarefaUrl(ch)).toHaveLength(0);
  });

  it("Cancelar faz POST com o id da tarefa, mostra o toast e para de ler", async () => {
    const ch = abrir((c) => {
      if (c.url === "/api/kommo/sync") return json({ ok: true, task_id: "k9" });
      if (c.url === "/api/kommo/task/k9") return json({ ok: true, data: { status: "running", progress: 5, mode: "delta", message: "x", log: [] } });
      if (c.url === "/api/kommo/sync/cancel") return json({ ok: true });
      return undefined;
    });
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    await screen.findByText("[INCREMENTAL] x");
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    await waitFor(() => expect(ch.some((c) => c.url === "/api/kommo/sync/cancel")).toBe(true));
    expect(ch.find((c) => c.url === "/api/kommo/sync/cancel")).toEqual({ url: "/api/kommo/sync/cancel", metodo: "POST", corpo: JSON.stringify({ task_id: "k9" }) });
    expect(await screen.findByText("Sync cancelado.")).toBeTruthy();
    expect(screen.getByText("Cancelado.")).toBeTruthy();
  });

  it("erro ao cancelar aparece na tela", async () => {
    abrir((c) => {
      if (c.url === "/api/kommo/sync") return json({ ok: true, task_id: "k9" });
      if (c.url === "/api/kommo/task/k9") return json({ ok: true, data: { status: "running", progress: 5, mode: "delta", message: "x", log: [] } });
      if (c.url === "/api/kommo/sync/cancel") return json({ ok: false, error: "Nenhum sync em andamento." }, 404);
      return undefined;
    });
    await screen.findByText("Ganho", { selector: "td" });
    fireEvent.click(screen.getByRole("button", { name: "Sync Incremental" }));
    await screen.findByText("[INCREMENTAL] x");
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Nenhum sync em andamento.");
  });

  it("sem a página no /api/me não abre a tela nem chama a API", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 30));
    expect(screen.queryByText("Funil de Vendas")).toBeNull();
    expect(ko(ch)).toHaveLength(0);
  });
});
