import { act, cleanup, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { tempoToken } from "./KommoDispatcher";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const STATS = {
  active_chats: 1200,
  synced_chats: 1100,
  pending_sync_chats: 7,
  total_messages: 50000,
  by_type: { voice: 33 },
  n8n: {
    pending: 4,
    total_enqueued: 900,
    sent_ok: 880,
    failed: 16,
    webhook_url: "https://n8n.exemplo/webhook/x",
    recent: [
      { ts: "2026-11-30T15:04:05", event: "incoming", lead: 777, type: "text", http: 200, result: "ok" },
      { ts: "2026-11-30T15:04:06", event: "outgoing", uid: "u9", type: "voice", http: 500, result: "failed" },
    ],
  },
  token: { is_expired: false, seconds_until_expiry: 7500, token_preview: "abc...xyz" },
  rate_limit: { requests_last_minute: 210, max_rpm: 420 },
  polling_tiers: { hot: 3, warm: 20, cold: 300, frozen: 4000 },
  recent_messages: [
    { sent_at: "2026-11-30T15:00:00", chat_label: "Maria Souza", sender_name: "Atendente", direction: "outgoing", message_type: "text", text: "Olá, tudo bem?" },
    { sent_at: "2026-11-30T15:01:00", chat_id: "c-2", sender_type: "contact", direction: "incoming", message_type: "voice", text: "<b>x</b>" },
  ],
  top_chats: [{ label: "João Lima", msg_count: 1500, last_at: "2026-11-30T14:59:00" }],
};

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

const stats = (ch: Chamada[]) => ch.filter((c) => c.url === "/api/kommo-dispatcher/stats");

describe("Kommo Dispatcher", () => {
  it("carrega as estatísticas e mostra tudo", async () => {
    const ch = abrirTela("kommo_dispatcher", (c) => (c.url === "/api/kommo-dispatcher/stats" ? json(STATS) : undefined));
    expect(await screen.findByText("Online")).toBeTruthy();
    expect(stats(ch).map((c) => c.metodo)).toEqual(["GET"]);
    expect(screen.getByText("1.200")).toBeTruthy();
    expect(screen.getByText("33")).toBeTruthy();
    const fila = screen.getByRole("region", { name: "Fila n8n" });
    expect(within(fila).getByText("https://n8n.exemplo/webhook/x")).toBeTruthy();
    expect(within(fila).getByText("880")).toBeTruthy();
    const tok = screen.getByRole("region", { name: "Token Amojo" });
    expect(within(tok).getByText("ATIVO")).toBeTruthy();
    expect(within(tok).getByText("2h 5m")).toBeTruthy();
    expect(screen.getByText("210 / 420 rpm")).toBeTruthy();
    const pol = screen.getByRole("region", { name: "Polling por camada" });
    expect(within(pol).getByText("4.000")).toBeTruthy();
    expect(screen.getByText("777")).toBeTruthy();
    expect(screen.getByText("u9")).toBeTruthy();
    expect(screen.getByText("Maria Souza")).toBeTruthy();
    expect(screen.getByText("c-2")).toBeTruthy();
    expect(screen.getByText("<b>x</b>")).toBeTruthy(); // texto escapado, não HTML
    expect(screen.getByText("João Lima")).toBeTruthy();
  });

  it("token expirado e listas vazias", async () => {
    abrirTela("kommo_dispatcher", (c) =>
      c.url === "/api/kommo-dispatcher/stats" ? json({ token: { is_expired: true }, n8n: {}, recent_messages: [], top_chats: [] }) : undefined,
    );
    expect(await screen.findByText("EXPIRADO")).toBeTruthy();
    expect(screen.getByText("Nenhum dispatch recente")).toBeTruthy();
    expect(screen.getByText("Nenhuma mensagem recente")).toBeTruthy();
    expect(screen.getByText("Nenhum chat ativo")).toBeTruthy();
  });

  it("erro do servidor aparece no selo", async () => {
    abrirTela("kommo_dispatcher", (c) => (c.url === "/api/kommo-dispatcher/stats" ? json({ error: "Kommo Dispatcher indisponível" }, 503) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Kommo Dispatcher indisponível");
  });

  it("atualiza sozinha a cada 10 s e para ao sair da tela", async () => {
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "setTimeout", "clearTimeout"], shouldAdvanceTime: true });
    const ch = abrirTela("kommo_dispatcher", (c) => (c.url === "/api/kommo-dispatcher/stats" ? json(STATS) : undefined));
    await screen.findByText("Online");
    expect(stats(ch).length).toBe(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10100);
    });
    await waitFor(() => expect(stats(ch).length).toBe(2));
    cleanup();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30000);
    });
    expect(stats(ch).length).toBe(2);
  });

  it("sem permissão (403) mostra o aviso e nenhum dado", async () => {
    abrirTela("kommo_dispatcher", (c) => (c.url === "/api/kommo-dispatcher/stats" ? json({ error: "Acesso negado" }, 403) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
    expect(screen.queryByText("Online")).toBeNull();
  });

  it("não grava nada (só GET)", async () => {
    const ch = abrirTela("kommo_dispatcher", (c) => (c.url === "/api/kommo-dispatcher/stats" ? json(STATS) : undefined));
    await screen.findByText("Online");
    expect(ch.filter((c) => c.metodo !== "GET")).toEqual([]);
  });

  it("tempoToken formata horas e minutos", () => {
    expect(tempoToken(0)).toBe("—");
    expect(tempoToken(300)).toBe("5m");
    expect(tempoToken(3700)).toBe("1h 1m");
  });
});
