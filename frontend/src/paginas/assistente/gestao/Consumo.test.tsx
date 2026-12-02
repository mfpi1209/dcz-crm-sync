import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Auditoria } from "./Auditoria";
import { Consumo, type RespostaConsumo } from "./Consumo";
import { Indicadores } from "./Indicadores";
import { renderizar, rotas } from "./testeUtil";

vi.mock("../cliente", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../cliente")>()),
  ia: vi.fn(),
  baixar: vi.fn(),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.restoreAllMocks();
});

const CONSUMO: RespostaConsumo = {
  periodo: { de: "2026-11-01", ate: "2026-11-30" },
  total: { entrada: 100000, cache: 2000, saida: 5000, raciocinio: 800, custo: 1.5, sem_tarifa: 3, perguntas: 40, usuarios: 5 },
  por_usuario: [{ user_id: 7, entrada: 1000, saida: 50, custo: 0.25, perguntas: 4 }],
  por_equipe: [{ equipe: "(sem equipe)", tokens: 1050, custo: 0.25, perguntas: 4 }],
  por_modelo: [{ model: "gpt-x", kind: "resposta", entrada: 1000, saida: 50, custo: 0.25 }],
  por_dia: [{ dia: "2026-11-30", tokens: 1050, custo: 0.25 }],
};

const BASE = {
  "GET /api/admin/consumo": CONSUMO,
  "GET /api/admin/painel/usuarios": { itens: [{ id: 7, username: "hugo", role: "viewer", categoria: "", kommo_user_id: 1 }] },
  "GET /api/admin/limites": { limites: [{ scope: "usuario", scope_id: "7", monthly_budget_usd: 10, daily_budget_usd: null, monthly_requests: null, daily_requests: 50, monthly_tokens: null }] },
  "GET /api/admin/tarifas": { tarifas: [], aviso: "Cadastre só tarifas oficiais, com a data de vigência e a fonte." },
};

describe("Consumo", () => {
  it("mostra totais, aviso de tarifa faltando e tabelas", async () => {
    const chamadas = rotas(BASE);
    renderizar(<Consumo />);
    expect(await screen.findByText(/3 registro\(s\) de uso sem tarifa/)).toBeTruthy();
    expect(within(screen.getByRole("group", { name: "Perguntas" })).getByText("40")).toBeTruthy();
    expect(within(screen.getByRole("table", { name: "Consumo por usuário" })).getByText("hugo (#7)")).toBeTruthy();
    expect(screen.getByText("Cadastre só tarifas oficiais, com a data de vigência e a fonte.")).toBeTruthy();
    expect(chamadas.find((c) => c.caminho.startsWith("/api/admin/consumo"))?.caminho).toMatch(/^\/api\/admin\/consumo\?de=\d{4}-\d{2}-01&ate=\d{4}-\d{2}-\d{2}$/);
  });

  it("limite: campo vazio vira null; remover manda tudo null", async () => {
    const chamadas = rotas({ ...BASE, "PUT /api/admin/limites": { ok: true } });
    renderizar(<Consumo />);
    const form = await screen.findByRole("form", { name: "Definir limite" });
    fireEvent.change(within(form).getByLabelText("Escopo"), { target: { value: "equipe" } });
    fireEvent.change(within(form).getByLabelText("Nome da equipe"), { target: { value: "Time A" } });
    fireEvent.change(within(form).getByLabelText("Orçamento mensal (US$)"), { target: { value: "25.5" } });
    fireEvent.change(within(form).getByLabelText("Perguntas por dia"), { target: { value: "100" } });
    fireEvent.submit(form);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "PUT")).toBe(true));
    expect(chamadas.find((c) => c.metodo === "PUT")?.corpo).toEqual({
      scope: "equipe",
      scope_id: "Time A",
      monthly_budget_usd: 25.5,
      daily_budget_usd: null,
      monthly_requests: null,
      daily_requests: 100,
      monthly_tokens: null,
    });

    vi.spyOn(window, "confirm").mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Remover limite" }));
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PUT")).toHaveLength(2));
    expect(chamadas.filter((c) => c.metodo === "PUT")[1].corpo).toEqual({
      scope: "usuario",
      scope_id: "7",
      monthly_budget_usd: null,
      daily_budget_usd: null,
      monthly_requests: null,
      daily_requests: null,
      monthly_tokens: null,
    });
  });
});

describe("Indicadores", () => {
  it("mostra resumo, avaliações e ferramentas", async () => {
    rotas({
      "GET /api/admin/indicadores": {
        resumo: { ativos: 5, perguntas: 40, sem_fundamento: 4, erros: 2, respostas: 40, latencia_media: 2300 },
        por_usuario: [{ user_id: 7, perguntas: 4 }],
        ferramentas: [{ source: "painel", tool_name: "painel_metas", total: 10, falhas: 1, ms: 120.4 }],
        falhas_integracao: [{ name: "Bwipo", falhas: 3 }],
        avaliacoes: { positivas: 8, negativas: 2 },
        custo_por_usuario: [{ user_id: 7, custo: 0.25, tokens: 1050 }],
        assuntos: [{ palavra: "matrícula", n: 9 }],
      },
      "GET /api/admin/painel/usuarios": { itens: [] },
    });
    renderizar(<Indicadores />);
    expect(await screen.findByText("10% das respostas")).toBeTruthy();
    expect(within(screen.getByRole("group", { name: "Latência média" })).getByText(/2\.300 ms/)).toBeTruthy();
    expect(within(screen.getByRole("table", { name: "Ferramentas mais usadas" })).getByText("painel_metas")).toBeTruthy();
    expect(screen.getByText("matrícula")).toBeTruthy();
    expect(within(screen.getByRole("table", { name: "Falhas por integração" })).getByText("Bwipo")).toBeTruthy();
  });
});

describe("Auditoria", () => {
  it("filtra por ação e ator e mostra os detalhes recolhidos", async () => {
    const chamadas = rotas({
      "GET /api/admin/auditoria": {
        eventos: [
          {
            id: 1,
            at: "2026-11-30T12:00:00+00:00",
            actor_id: 1,
            actor_name: "admin",
            action: "config_alterada",
            target_type: "config",
            target_id: null,
            details: { model: { antes: "a", depois: "b" } },
            ip: "10.0.0.1",
          },
        ],
        pagina: 1,
      },
    });
    renderizar(<Auditoria />);
    expect(await screen.findByText("Configuração alterada", { selector: "td" })).toBeTruthy();
    expect(screen.getByText("ver detalhes")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Ação"), { target: { value: "ferramenta_bloqueada" } });
    fireEvent.change(screen.getByLabelText("Id de quem fez"), { target: { value: "3" } });
    fireEvent.click(screen.getByRole("button", { name: "Filtrar" }));
    await waitFor(() =>
      expect(chamadas.some((c) => c.caminho.includes("acao=ferramenta_bloqueada") && c.caminho.includes("ator=3") && c.caminho.includes("pagina=1"))).toBe(true),
    );
    // Menos de 100 eventos: não há próxima página.
    expect((screen.getByRole("button", { name: "Próxima página" }) as HTMLButtonElement).disabled).toBe(true);
  });
});
