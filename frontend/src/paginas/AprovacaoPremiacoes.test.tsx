import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { mesRotulo } from "./AprovacaoPremiacoes";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const BASE = "/api/premiacoes-internas/aprovacao";
const LOTE = { id: 7, mes_referencia: "2026-11", gestor_nome: "Ana Gestora", setor: "Comercial", valor_total: 1500, enviado_em: "2026-11-30T15:30:00", status: "aguardando_aprovacao", observacoes_gerais: "Meta batida <b>x</b>" };
const FILA = { ok: true, lotes: [LOTE, { ...LOTE, id: 8, gestor_nome: "Beto", status: "aprovado" }], kpis: { pendentes: 3, aprovadas_hoje: 1, reprovadas_hoje: 2, ajustes_hoje: 4, valor_pendente: 4200.5 } };
const DETALHE = {
  ok: true,
  lote: LOTE,
  colaboradores: [
    { nome: "Carlos", email: "c@x.com", cargo: "Consultor", setor: "Comercial", valor: 1000, justificativa: "Bateu a meta", observacoes: "Obs C", is_auto_premiacao: false },
    { nome: "Dani", cargo: "Líder", setor: "Comercial", valor: 500.5, is_auto_premiacao: true },
  ],
  eventos: [{ tipo: "enviado", autor_nome: "Ana Gestora", created_at: "2026-11-30T15:30:00", justificativa: "<i>pronto</i>" }],
};

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("aprovacao_premiacoes", (c) => {
    const e = extra(c);
    if (e) return e;
    if (c.url.startsWith(`${BASE}/pendentes`)) return json(FILA);
    if (c.url === `${BASE}/lotes/7`) return json(DETALHE);
    return undefined;
  });
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const abrirLote = async () => {
  fireEvent.click(await screen.findByLabelText("Abrir lote 7"));
  return screen.findByRole("dialog");
};

describe("Aprovação de Premiações", () => {
  it("mês de referência vira Mês/Ano", () => {
    expect(mesRotulo("2026-11")).toBe("Nov/2026");
    expect(mesRotulo(null)).toBe("");
  });

  it("abre: uma consulta da fila, KPIs e linhas", async () => {
    const ch = abrir();
    await screen.findByText("Ana Gestora");
    expect(ch.filter((c) => c.url.startsWith(`${BASE}/pendentes`)).map((c) => c.url)).toEqual([`${BASE}/pendentes?`]);
    expect(screen.getByTestId("kpi-Pendentes").textContent).toBe("3");
    expect(screen.getByTestId("kpi-Aprovadas hoje").textContent).toBe("1");
    expect(screen.getByTestId("kpi-Reprovadas hoje").textContent).toBe("2");
    expect(screen.getByTestId("kpi-Ajustes solicitados hoje").textContent).toBe("4");
    expect(screen.getByText(/R\$\s4\.200,50 em análise/)).toBeTruthy();
    expect(screen.getAllByText("Nov/2026", { selector: "td" }).length).toBe(2);
    expect(screen.getByText("Aguardando aprovação")).toBeTruthy();
    expect(screen.getByText("Aprovado")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("filtros viram parâmetros na ordem mes, setor, q, incluir_decididos (busca com atraso)", async () => {
    const ch = abrir();
    await screen.findByText("Ana Gestora");
    fireEvent.change(screen.getByLabelText("Mês"), { target: { value: "2026-11" } });
    fireEvent.change(screen.getByLabelText("Setor"), { target: { value: "TI" } });
    fireEvent.click(screen.getByLabelText("Incluir lotes já decididos"));
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "  ana " } });
    await waitFor(() => expect(ch.map((c) => c.url)).toContain(`${BASE}/pendentes?mes=2026-11&setor=TI&q=ana&incluir_decididos=1`));
    expect(ch.map((c) => c.url)).not.toContain(`${BASE}/pendentes?mes=2026-11&setor=TI&incluir_decididos=1&q=ana`);
  });

  it("erro da fila aparece na tela", async () => {
    abrir((c) => (c.url.startsWith(`${BASE}/pendentes`) ? json({ error: "banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });

  it("sem permissão (403): aviso do front", async () => {
    abrir((c) => (c.url.startsWith(`${BASE}/pendentes`) ? json({ error: "negado" }, 403) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
  });

  it("lista vazia mostra a mensagem", async () => {
    abrir((c) => (c.url.startsWith(`${BASE}/pendentes`) ? json({ lotes: [], kpis: {} }) : undefined));
    expect(await screen.findByText("Nenhum lote aguardando decisão no momento.")).toBeTruthy();
  });

  it("abre o lote: detalhe, colaboradores, total e histórico; textos do servidor como texto", async () => {
    const ch = abrir();
    const d = await abrirLote();
    expect(await within(d).findByText("Carlos")).toBeTruthy();
    expect(ch.filter((c) => c.url === `${BASE}/lotes/7`).length).toBe(1);
    expect(within(d).getByText("Auto-premiação")).toBeTruthy();
    expect(within(d).getByText("Bateu a meta")).toBeTruthy();
    expect(within(d).getByText("Meta batida <b>x</b>")).toBeTruthy();
    expect(within(d).getByTestId("total-lote").textContent).toMatch(/R\$\s1\.500,50/);
    fireEvent.click(within(d).getByRole("tab", { name: "Histórico" }));
    expect(within(d).getByText("Enviado para aprovação")).toBeTruthy();
    expect(within(d).getByText("<i>pronto</i>")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("aprovar: POST com {decisao, justificativa}, aviso, modal fecha e a fila é recarregada", async () => {
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7/decidir` ? json({ ok: true }) : undefined));
    const d = await abrirLote();
    await within(d).findByText("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Aprovar" }));
    fireEvent.change(within(d).getByLabelText("Justificativa"), { target: { value: " ok, liberado " } });
    fireEvent.click(within(d).getByRole("button", { name: "Confirmar aprovação" }));
    expect(await screen.findByText("Premiação aprovada.")).toBeTruthy();
    const w = escritas(ch);
    expect(w.length).toBe(1);
    expect([w[0].url, w[0].metodo, w[0].corpo]).toEqual([`${BASE}/lotes/7/decidir`, "POST", JSON.stringify({ decisao: "aprovado", justificativa: "ok, liberado" })]);
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(ch.filter((c) => c.url.startsWith(`${BASE}/pendentes`)).length).toBe(2));
  });

  it("reprovar sem justificativa: avisa e não grava", async () => {
    const ch = abrir();
    const d = await abrirLote();
    await within(d).findByText("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Reprovar" }));
    expect(within(d).getByText("Justificativa da reprovação *")).toBeTruthy();
    fireEvent.click(within(d).getByRole("button", { name: "Confirmar reprovação" }));
    expect((await within(d).findByRole("alert")).textContent).toBe("Justificativa é obrigatória.");
    expect(escritas(ch)).toEqual([]);
  });

  it("solicitar ajuste com justificativa: POST ajuste_solicitado", async () => {
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7/decidir` ? json({ ok: true }) : undefined));
    const d = await abrirLote();
    await within(d).findByText("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Solicitar ajuste" }));
    fireEvent.change(within(d).getByLabelText("Justificativa"), { target: { value: "corrigir valor" } });
    fireEvent.click(within(d).getByRole("button", { name: "Solicitar ajustes" }));
    expect(await screen.findByText("Ajuste solicitado ao gestor.")).toBeTruthy();
    expect(escritas(ch)[0].corpo).toBe(JSON.stringify({ decisao: "ajuste_solicitado", justificativa: "corrigir valor" }));
  });

  it("cancelar a decisão não grava nada", async () => {
    const ch = abrir();
    const d = await abrirLote();
    await within(d).findByText("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Aprovar" }));
    fireEvent.click(within(d).getByRole("button", { name: "Cancelar" }));
    expect(within(d).queryByLabelText("Justificativa")).toBeNull();
    expect(escritas(ch)).toEqual([]);
  });

  it("erro do servidor ao decidir fica na tela e o modal continua aberto", async () => {
    abrir((c) => (c.url === `${BASE}/lotes/7/decidir` ? json({ error: "Lote no status 'aprovado' nao pode ser decidido." }, 409) : undefined));
    const d = await abrirLote();
    await within(d).findByText("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Aprovar" }));
    fireEvent.click(within(d).getByRole("button", { name: "Confirmar aprovação" }));
    expect((await within(d).findByRole("alert")).textContent).toContain("nao pode ser decidido");
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("lote já decidido: mostra a decisão e não oferece ações", async () => {
    abrir((c) =>
      c.url === `${BASE}/lotes/7`
        ? json({ ...DETALHE, lote: { ...LOTE, status: "reprovado", aprovador_nome: "Chefe", aprovador_justificativa: "fora da política", decidido_em: "2026-11-30T18:00:00" } })
        : undefined,
    );
    const d = await abrirLote();
    expect(await within(d).findByText("fora da política")).toBeTruthy();
    expect(within(d).getByText("Decisão registrada")).toBeTruthy();
    expect(within(d).getByText(/Este lote já foi decidido em/)).toBeTruthy();
    expect(within(d).queryByRole("button", { name: "Aprovar" })).toBeNull();
  });

  it("erro ao abrir o lote aparece no modal", async () => {
    abrir((c) => (c.url === `${BASE}/lotes/7` ? json({ error: "Lote nao encontrado" }, 404) : undefined));
    const d = await abrirLote();
    expect((await within(d).findByRole("alert")).textContent).toContain("Lote nao encontrado");
  });

  it("sem a página no menu do usuário: tela não encontrada e nenhuma chamada da tela", async () => {
    const ch = abrirTela("aprovacao_premiacoes", () => json({}), true, ["dashboard"]);
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/upload") || c.url.startsWith("/api/premiacoes-internas"))).toEqual([]);
  });
});
