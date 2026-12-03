import { cleanup, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ErroIA } from "../cliente";
import { Saude, type RespostaSaude } from "./Saude";
import { renderizar, rotas } from "./testeUtil";

vi.mock("../cliente", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../cliente")>()),
  ia: vi.fn(),
  baixar: vi.fn(),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

const SAUDE: RespostaSaude = {
  servico: { ligado: true, faltando: ["OPENAI_API_KEY"] },
  redis: { ok: true, ms: 2 },
  banco: { ok: true, ms: 5, pool: 3, pgvector: false },
  execucoes_24h: { latencia_media_ms: 2400, total: 120, erros: 3, taxa_erro: 2.5 },
  mcps: [{ id: 3, name: "Bwipo", active: true, last_status: "erro", last_error: "Tempo esgotado", last_latency_ms: 5000, last_check_at: null }],
  indexacao: { aguardando: 2, indexando: 1, erro: 0 },
  ocupacao: { "gen:global": 4, sess: 10, mcp: 0, painel: 1, "painel:pesada": 0, idx: 0, fila_geracao: 0, fila_indexacao: 2 },
  openai: { ok: false, erro: "Credencial da OpenAI recusada." },
  painel: { ok: true, status: 200 },
  anexos: { quantidade: 12, mb: 3.5, vencendo_7d: 2 },
};

describe("Saúde", () => {
  it("mostra os cartões de cada dependência", async () => {
    rotas({ "GET /api/admin/saude": SAUDE });
    renderizar(<Saude />);
    const servico = await screen.findByRole("group", { name: "Serviço" });
    expect(within(servico).getByText("OPENAI_API_KEY")).toBeTruthy();
    expect(within(servico).getByText("Falha")).toBeTruthy();
    const openai = screen.getByRole("group", { name: "OpenAI" });
    expect(within(openai).getByText("Credencial da OpenAI recusada.")).toBeTruthy();
    expect(within(screen.getByRole("group", { name: "Redis" })).getByText("2 ms")).toBeTruthy();
    expect(within(screen.getByRole("group", { name: "Banco" })).getByText(/pgvector: não/)).toBeTruthy();
    expect(within(screen.getByRole("group", { name: "Painel" })).getByText("HTTP 200")).toBeTruthy();
    const ex = screen.getByRole("group", { name: "Execuções (24 h)" });
    expect(within(ex).getByText(/120 resposta\(s\) · 3 erro\(s\) · taxa de erro 2,5%/)).toBeTruthy();
    expect(screen.getByText("Gerações em andamento")).toBeTruthy();
    expect(screen.getByText("Fila de indexação")).toBeTruthy();
    const mcps = screen.getByRole("table", { name: "Situação das integrações" });
    expect(within(mcps).getByText("Tempo esgotado")).toBeTruthy();
    const anexos = screen.getByRole("group", { name: "Anexos guardados" });
    expect(within(anexos).getByText("Anexos: 12 (3,5 MB)")).toBeTruthy();
    expect(within(anexos).getByText("2 vencem nos próximos 7 dias")).toBeTruthy();
  });

  it("sem dados de anexos (banco fora) mostra traço", async () => {
    rotas({ "GET /api/admin/saude": { ...SAUDE, anexos: undefined } });
    renderizar(<Saude />);
    const anexos = await screen.findByRole("group", { name: "Anexos guardados" });
    expect(within(anexos).getByText("—")).toBeTruthy();
  });

  it("mostra o erro quando o serviço recusa", async () => {
    rotas({
      "GET /api/admin/saude": () => {
        throw new ErroIA(403, "Só administradores.");
      },
    });
    renderizar(<Saude />);
    expect(await screen.findByText("Só administradores.")).toBeTruthy();
  });
});
