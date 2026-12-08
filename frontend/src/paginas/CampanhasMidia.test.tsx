import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GRUPOS_DO_MENU } from "../menu";
import { type Chamada, abrirTela, json } from "../testeTela";
import { TITULOS } from "../titulos";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const HOJE = {
  ok: true,
  por_hora: { hoje: [0, 2, 5], "semana_-1": [0, 1, 4], "semana_-2": [1, 1, 3] },
  por_origem: { google: { hoje: [0, 1, 3], "semana_-1": [0, 0, 2], "semana_-2": [0, 0, 1] }, meta: { hoje: [0, 1, 2], "semana_-1": [0, 1, 2], "semana_-2": [1, 1, 2] } },
  por_curso: { Administração: { hoje: [0, 2, 5], "semana_-1": [0, 1, 4], "semana_-2": [1, 1, 3] } },
  recebidos_por_atendente: [{ atendente: "Ana", recebidos: 5, tocados: null }],
  fila: { disponivel: false, motivo: "primeiro contato não é entregue pelo Bwipo" },
  mediana_primeiro_contato: { disponivel: false, motivo: "primeiro contato não é entregue pelo Bwipo" },
};
const FUNIL = {
  ok: true,
  etapas: [
    { etapa: "criado", total: 25, taxa_desde_anterior: null, disponivel: true },
    { etapa: "primeiro_contato", total: 0, taxa_desde_anterior: null, disponivel: false },
    { etapa: "atendimento", total: 0, taxa_desde_anterior: null, disponivel: false },
    { etapa: "matricula", total: 3, taxa_desde_anterior: 0.12, disponivel: true },
  ],
  mediana_dias_entre_etapas: { criado_para_matricula: 6.5 },
  motivos_perda: [{ etapa: "Novo", origem: "google", motivo: "Sem interesse", total: 4 }],
  semanas: {
    maduras: [{ semana: "2026-11-23", leads: 20, matriculas: 2, taxa: 0.1 }],
    maturando: [{ semana: "2026-12-07", leads: 5, matriculas: 1, taxa: 0.2 }],
  },
};
const ACEITE = {
  ok: true,
  dia: "2026-12-08",
  itens: [
    { id: "google_vs_formularios", titulo: "Leads Google do dia x formulários do Google Ads", valor_painel: 105, valor_referencia: 100, diferenca_pct: 5, limite_pct: 10, ok: true, sql: "SELECT 1", fonte: "x", motivo: null },
    { id: "meta_vs_conversas", titulo: "Leads Meta do dia x conversas iniciadas no Meta", valor_painel: 40, valor_referencia: null, diferenca_pct: null, limite_pct: 15, ok: null, sql: "SELECT 2", fonte: "x", motivo: "fonte das conversas iniciadas no Meta ainda não confirmada" },
  ],
};
const MIDIA_ITEM = { chave: "camp-a", maduras: { leads: 10, matriculas: 1, taxa: 0.1 }, maturando: { leads: 0, matriculas: 0, taxa: null } };
const MIDIA = {
  ok: true,
  google: { por_campanha: [MIDIA_ITEM], por_curso: [], por_modalidade: [] },
  meta: { por_anuncio: [], por_conjunto: [], por_campanha: [], por_curso: [], por_modalidade: [] },
  whatsapp_site: { fonte: "leads_midia.ref", conversas_com_ref: 4, por_ref: [], por_curso: [], por_modalidade: [] },
};

function abrir(admin = true) {
  return abrirTela(
    "campanhas_midia",
    (c: Chamada) => {
      if (c.url.startsWith("/api/campanhas-midia/hoje")) return json(HOJE);
      if (c.url.startsWith("/api/campanhas-midia/funil")) return json(FUNIL);
      if (c.url.startsWith("/api/campanhas-midia/midia")) return json(MIDIA);
      if (c.url.startsWith("/api/campanhas-midia/aceite")) return json(ACEITE);
      return undefined;
    },
    admin,
  );
}

describe("Campanhas (Hoje, Funil, Mídia)", () => {
  it("o menu e o título se chamam Campanhas", () => {
    expect(TITULOS.campanhas_midia).toBe("Campanhas");
    expect(GRUPOS_DO_MENU.find((g) => g.nome === "meta")?.titulo).toBe("Campanhas");
  });

  it("a aba Hoje consulta /api/campanhas-midia/hoje e mostra o acumulado da hora", async () => {
    const chamadas = abrir();
    await screen.findByText("Hoje comparado");
    expect(chamadas.some((c) => c.url === "/api/campanhas-midia/hoje")).toBe(true);
    expect(screen.getByTestId("hoje-total").textContent).toBe("5");
    expect(screen.getByTestId("hoje-semana_-1").textContent).toBe("4");
  });

  it("bloco indisponível mostra Indisponível e o motivo, não um zero", async () => {
    abrir();
    const fila = await screen.findByTestId("bloco-fila");
    expect(within(fila).getByText(/Indisponível/)).toBeTruthy();
    expect(within(fila).getByText(/não é entregue pelo Bwipo/)).toBeTruthy();
    expect(within(fila).queryByText("0")).toBeNull();
  });

  it("o Funil separa as semanas ainda maturando", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("button", { name: "Funil" }));
    const maturando = await screen.findByTestId("semanas-maturando");
    expect(within(maturando).getByText("2026-12-07")).toBeTruthy();
    expect(screen.getByText("Ainda maturando")).toBeTruthy();
    expect(within(screen.getByTestId("semanas-maduras")).getByText("2026-11-23")).toBeTruthy();
  });

  it("o Funil mostra etapa sem dado como indisponível", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("button", { name: "Funil" }));
    const linha = await screen.findByTestId("etapa-primeiro_contato");
    expect(within(linha).getByText("Indisponível")).toBeTruthy();
  });

  it("a Mídia lista o Google por campanha", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("button", { name: "Mídia" }));
    expect(await screen.findByText("camp-a")).toBeTruthy();
    expect(screen.getByText(/leads_midia\.ref/)).toBeTruthy();
  });

  it("a Conferência é só do admin e mostra ok, sem veredito e a SQL", async () => {
    abrir(true);
    fireEvent.click(await screen.findByRole("button", { name: "Conferência" }));
    expect(await screen.findByText(/Leads Google do dia/)).toBeTruthy();
    expect(screen.getByText("Sem veredito")).toBeTruthy();
    expect(screen.getByText("SELECT 1")).toBeTruthy();
  });

  it("quem não é admin não vê a aba Conferência", async () => {
    abrir(false);
    await screen.findByText("Hoje comparado");
    expect(screen.queryByRole("button", { name: "Conferência" })).toBeNull();
  });

  it("erro 502 da API aparece como mensagem", async () => {
    abrirTela("campanhas_midia", (c) => (c.url.startsWith("/api/campanhas-midia/hoje") ? json({ ok: false, error: "Falha ao consultar leads_midia: x" }, 502) : undefined));
    await waitFor(() => expect(screen.getByText(/Falha ao consultar leads_midia/)).toBeTruthy());
  });
});
