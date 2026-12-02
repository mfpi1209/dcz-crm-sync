import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { bucketsDePagamento, ordenarPorRef, refRotulo } from "./siaa-consulta/calculo";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  localStorage.clear();
  sessionStorage.clear();
});

const siaa = (c: Chamada) => c.url.startsWith("/api/siaa/");
const api = (r: (c: Chamada) => Response) => (c: Chamada) => (siaa(c) ? r(c) : undefined);

const INSIGHTS = {
  siaa_online: true,
  aluno: { tone: "ok", status_label: "Regular", fields: [{ label: "Nome", value: "Maria <b>X</b>" }, { label: "Curso", value: "Não identificado na consulta atual" }] },
  status_geral: { value: "Ativo", status_label: "OK", tone: "ok", detail: "Tudo certo" },
  risco: { value: "Baixo", status_label: "Baixo", tone: "ok" },
  documentacao: { value: "Completa", status_label: "OK", tone: "warning" },
  financeiro: { value: "Em dia", status_label: "OK", tone: "critical" },
  financeiro_detalhe: {
    vencidos: { count: 1, total: 150.5, tem: true, itens: [{ tipo_titulo: "2 - Mensalidade", numero_titulo: "26102/01", vencimento: "10/02/2026", atraso: "12", total: 150.5 }] },
    a_vencer: { count: 0, itens: [] },
    pagos: {
      count: 2,
      analise: { consistencia: "Alta", valor_tipico: 300, pct_em_dia: 90 },
      itens: [
        { tipo_titulo: "Mensalidade", numero_titulo: "26103/01", data_pagamento: "05/03/2026", valor_pago: 300, tipo_pagamento: "PIX", atraso: "0" },
        { tipo_titulo: "Mensalidade", numero_titulo: "26101/01", data_pagamento: "20/01/2026", valor_pago: 300, tipo_pagamento: "Boleto", atraso: "0" },
      ],
    },
  },
  proxima_acao: { value: "Ligar", status_label: "Hoje", tone: "warning", detail: "Contato <i>urgente</i>" },
  meta: { captura_id: 77, documentos_count: 3, titulos_count: 5, ultima_consulta: "01/12/2026 10:00" },
};
const OK = { ok: true, found: true, rgm: "12345", insights: INSIGHTS };

const campo = () => screen.getByLabelText("RGM do aluno") as HTMLInputElement;
const digitar = (v: string) => fireEvent.change(campo(), { target: { value: v } });
const buscar = () => fireEvent.click(screen.getByRole("button", { name: "Buscar" }));

async function abrir(r: (c: Chamada) => Response = () => json(OK), admin = true) {
  const c = abrirTela("siaa_consulta", api(r), admin);
  if (admin) await screen.findByLabelText("RGM do aluno", {}, { timeout: 5000 });
  return c;
}

describe("Consulta SIAA", () => {
  it("ao abrir não consulta nada e esconde o botão de consulta ao vivo", async () => {
    const c = await abrir();
    expect(c.filter(siaa)).toEqual([]);
    expect(screen.queryByRole("button", { name: "Consultar SIAA agora" })).toBeNull();
  });

  it("RGM inválido: avisa e não chama", async () => {
    const c = await abrir();
    digitar("12a");
    buscar();
    expect(screen.getByText("Informe um RGM válido (somente números, 5 a 15 dígitos).")).toBeTruthy();
    digitar("1234");
    buscar();
    expect(c.filter(siaa)).toEqual([]);
  });

  it("busca: GET na URL exata (sem refresh), mostra dados e trata texto como texto", async () => {
    const c = await abrir();
    digitar("  12345 ");
    buscar();
    expect(await screen.findAllByText("Maria <b>X</b>")).toBeTruthy();
    const ch = c.filter(siaa);
    expect(ch.length).toBe(1);
    expect(ch[0]).toMatchObject({ url: "/api/siaa/aluno/12345", metodo: "GET" });
    expect(screen.getByText("Contato <i>urgente</i>")).toBeTruthy();
    expect(screen.getByText("Ligar")).toBeTruthy();
    expect(screen.getAllByText("SIAA ONLINE").length).toBeGreaterThan(0);
    expect(screen.getByText(/Captura #77 · 3 documento\(s\) · 5 título\(s\) · Última consulta: 01\/12\/2026 10:00/)).toBeTruthy();
    expect(screen.getByText("Não identificado na consulta atual")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Consultar SIAA agora" })).toBeTruthy();
  });

  it("financeiro: vencidos abre sozinho, com referência e atraso; pagos com buckets", async () => {
    await abrir();
    digitar("12345");
    buscar();
    await screen.findByText("Detalhe Financeiro");
    expect(screen.getByRole("button", { name: /Vencidos/ }).getAttribute("aria-expanded")).toBe("true");
    expect(screen.getByText("12 dias")).toBeTruthy();
    expect(screen.getByText("02/2026")).toBeTruthy();
    expect(screen.getAllByText(/150,50/).length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: /A Vencer/ }).getAttribute("aria-expanded")).toBe("false");
    fireEvent.click(screen.getByRole("button", { name: /Pagos/ }));
    const linha = screen.getByText("Pagas até dia 10").parentElement!;
    expect(within(linha).getByText("1")).toBeTruthy();
    expect(within(screen.getByText("Pagas entre dia 11 e 25").parentElement!).getByText("1")).toBeTruthy();
    expect(screen.getByText("90%")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /A Vencer/ }));
    expect(screen.getByText("Nenhum título a vencer.")).toBeTruthy();
  });

  it("consulta ao vivo só no botão: URL com refresh=1, uma chamada por clique", async () => {
    const c = await abrir();
    digitar("12345");
    buscar();
    await screen.findByText("Detalhe Financeiro");
    fireEvent.click(screen.getByRole("button", { name: "Consultar SIAA agora" }));
    await waitFor(() => expect(c.filter(siaa).length).toBe(2));
    expect(c.filter(siaa)[1]).toMatchObject({ url: "/api/siaa/aluno/12345?refresh=1", metodo: "GET" });
  });

  it("sem captura: avisa e libera a consulta ao vivo", async () => {
    await abrir(() => json({ ok: true, found: false, rgm: "12345" }));
    digitar("12345");
    buscar();
    expect(await screen.findByText(/Nenhuma captura para este RGM ainda/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Consultar SIAA agora" })).toBeTruthy();
  });

  it("refresh falhou: mostra o aviso e a última captura; preservado mostra a mensagem do servidor", async () => {
    let r: Record<string, unknown> = { ...OK, refresh_status: "fail", refresh_message: "Não foi possível consultar o SIAA agora." };
    await abrir(() => json(r));
    digitar("12345");
    buscar();
    expect(await screen.findByText("Não foi possível consultar o SIAA agora.")).toBeTruthy();
    expect(screen.getAllByText("Maria <b>X</b>").length).toBe(2);
    r = { ...OK, refresh_status: "preservado", refresh_message: "SIAA em manutenção; mostrando a captura de ontem." };
    fireEvent.click(screen.getByRole("button", { name: "Consultar SIAA agora" }));
    expect(await screen.findByText("SIAA em manutenção; mostrando a captura de ontem.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela e não mostra dados", async () => {
    await abrir(() => json({ ok: false, error: "SUPABASE_URL e SUPABASE_KEY nao configurados" }, 500));
    digitar("12345");
    buscar();
    expect((await screen.findByRole("alert")).textContent).toBe("SUPABASE_URL e SUPABASE_KEY nao configurados");
    expect(screen.queryByText("Detalhe Financeiro")).toBeNull();
    expect(screen.queryByRole("button", { name: "Consultar SIAA agora" })).toBeNull();
  });

  it("não guarda nada no navegador nem em log", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => {});
    await abrir();
    digitar("12345");
    buscar();
    await screen.findByText("Detalhe Financeiro");
    expect(JSON.stringify({ ...localStorage })).not.toContain("Maria");
    expect(JSON.stringify({ ...sessionStorage })).not.toContain("Maria");
    expect(log).not.toHaveBeenCalled();
  });

  it("sem ser admin: mostra permissão negativa e não chama", async () => {
    const c = await abrir(() => json(OK), false);
    expect(await screen.findByText("Você não tem permissão para esta tela.")).toBeTruthy();
    expect(c.filter(siaa)).toEqual([]);
  });
});

describe("cálculos da Consulta SIAA", () => {
  it("referência do título", () => {
    expect(refRotulo("26202/01 - FAT")).toBe("08/2026");
    expect(refRotulo("26107/01")).toBe("—");
    expect(refRotulo(null)).toBe("—");
    expect(ordenarPorRef([{ numero_titulo: "x" }, { numero_titulo: "26105/01" }, { numero_titulo: "26101/01" }]).map((t) => t.numero_titulo)).toEqual(["26101/01", "26105/01", "x"]);
  });

  it("buckets de pagamento", () => {
    const mens = (n: string, d: string, atraso = "0") => ({ tipo_titulo: "Mensalidade", numero_titulo: n, data_pagamento: d, atraso });
    expect(
      bucketsDePagamento([
        mens("26103/01", "20/02/2026"), // antecipado
        mens("26103/01", "10/03/2026"),
        mens("26103/01", "11/03/2026"),
        mens("26103/01", "26/03/2026"),
        mens("26103/01", "08/04/2026"), // tolerância
        mens("26103/01", "08/04/2026", "5"),
        { tipo_titulo: "Taxa", numero_titulo: "26103/01", data_pagamento: "10/03/2026" },
      ]),
    ).toEqual({ ate10: 3, ate25: 1, apos25: 2, totalMens: 6 });
  });
});
