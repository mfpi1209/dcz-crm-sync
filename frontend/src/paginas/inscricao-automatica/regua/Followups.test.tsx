import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Followups } from "./Followups";
import { novoId, passosEmUso, problema, saiEm } from "./passos";
import type { PassoFollowup, Regua } from "./tipos";

const estado = { admin: true };
vi.mock("../ui/papel", () => ({ useAdmin: () => estado.admin }));
const chamadas: { rota: string; corpo?: unknown }[] = [];
vi.mock("../bruto", () => ({
  chamarBruto: async (rota: string, o?: { corpo: unknown }) => {
    if (rota === "orq/regua/modelos") return { ok: true, modelos: [{ nome: "fup_nota", status: "APPROVED", corpo: "Mande a nota" }, { nome: "com_variavel", status: "APPROVED", corpo: "Oi {{1}}" }, { nome: "em_analise", status: "PENDING", corpo: "x" }] };
    if (rota === "orq/acompanhamento") return { ok: true, acompanhamento: { lista: [{ id: "J000004", situacao: { tag: "ENEM · Aguardando nota", desde: "", proximo: { em: "2026-12-03T13:00:00Z", passo: 1, total: 2, quem: "aluno" } } }] } };
    chamadas.push({ rota, corpo: o?.corpo });
    return { ok: true, previa: { negocio: "76748", modelo: "fup_nota", canal: "c", texto: "Mande a nota", contato: { finalTelefone: "1234" } } };
  },
  erroDe: () => "erro",
}));
afterEach(() => {
  cleanup();
  chamadas.length = 0;
  estado.admin = true;
});

const passo = (id: string, o: Partial<PassoFollowup> = {}): PassoFollowup => ({ id, quem: "aluno", horas: 24, hora: "", ligado: false, modelo: "", previa: "", botaoProva: false, texto: "", ...o });
const regua = (fu: object = {}, rg: object = {}) =>
  ({
    fases: [],
    formas: [],
    editavel: { followups: { ativo: true, horario: { inicio: "08:00", fim: "20:00", dias: [1, 2, 3, 4, 5, 6] }, limiteAlunoDia: 1, situacoes: {}, ...fu }, regua: { envio: "sombra", bloqueio: { ativo: true, numero: "76748", finalTelefone: "1234" }, ...rg } },
    situacoesFollowup: [{ forma: "ENEM sem nota", grupo: "enem", situacoes: [{ id: "enem.aguardandoNota", rotulo: "Aguardando nota", tag: "ENEM · Aguardando nota", acao: "pedir a nota", cadenciaPadrao: [7], passosPadrao: [passo("aluno1"), passo("atend1", { quem: "atendente", horas: 168, ligado: true })] }] }],
  }) as unknown as Regua;
const montar = (r = regua()) => render(<QueryClientProvider client={new QueryClient()}><Followups regua={r} onAviso={() => undefined} /></QueryClientProvider>);
const tema = () => within(screen.getByRole("region", { name: "Aguardando nota" }));

describe("conta do horário", () => {
  const h = { inicio: "08:00", fim: "20:00", dias: [1, 2, 3, 4, 5, 6] };
  const T0 = Date.parse("2026-12-01T13:00:00Z"); // terça 10:00
  const iso = (t: number | null) => (t === null ? null : new Date(t).toISOString());
  it("segue o tempo, a hora marcada e o horário de envio", () => {
    expect(iso(saiEm(T0, passo("a"), h))).toBe("2026-12-02T13:00:00.000Z");
    expect(iso(saiEm(T0, passo("a", { hora: "09:00" }), h))).toBe("2026-12-03T12:00:00.000Z");
    expect(iso(saiEm(T0, passo("a", { horas: 12 }), h))).toBe("2026-12-02T11:00:00.000Z"); // 22h → 8h do dia seguinte
    expect(iso(saiEm(Date.parse("2026-12-05T23:30:00Z"), passo("a", { horas: 0 }), h))).toBe("2026-12-07T11:00:00.000Z"); // sábado 20:30 → segunda
    expect(saiEm(T0, passo("a"), { ...h, dias: [] })).toBeNull();
  });
  it("valida, cria id novo e entende o formato antigo", () => {
    expect(problema([passo("a", { ligado: true })])).toMatch(/modelo/);
    expect(problema([passo("a", { horas: NaN })])).toMatch(/tempo/);
    expect(novoId([passo("p1"), passo("p2")])).toBe("p3");
    expect(passosEmUso({ ativo: true, situacoes: { x: { atendente: [2] } } }, "x", []).map((p) => p.horas)).toEqual([48]);
  });
});

describe("aba Follow-ups", () => {
  it("acrescenta uma mensagem em outro tempo e salva só aquele tema", async () => {
    montar();
    fireEvent.click(tema().getByRole("button", { name: "+ Mensagem ao aluno" }));
    const tempos = tema().getAllByLabelText(/^Tempo · Mensagem ao aluno/);
    expect(tempos).toHaveLength(2);
    fireEvent.change(tempos[1], { target: { value: "3" } });
    fireEvent.click(tema().getByRole("button", { name: "Escolher modelo · Mensagem ao aluno 2" }));
    fireEvent.click(await tema().findByRole("button", { name: /com_variavel · não serve: tem campo para preencher/ }));
    expect((tema().getByRole("button", { name: "Usar este modelo" }) as HTMLButtonElement).disabled).toBe(true);
    expect(tema().getByRole("button", { name: /em_analise · não serve: em análise na Meta/ })).toBeTruthy();
    fireEvent.change(tema().getByLabelText(/^Buscar modelo/), { target: { value: "mande a" } });
    expect(tema().queryByRole("button", { name: /com_variavel/ })).toBeNull();
    fireEvent.click(tema().getByRole("button", { name: "fup_nota" }));
    expect(tema().getByRole("figure", { name: "Prévia da mensagem" }).textContent).toContain("Mande a nota");
    fireEvent.click(tema().getByRole("button", { name: "Usar este modelo" }));
    const chave = tema().getByRole("switch", { name: "Mensagem ao aluno 2" });
    expect(chave.getAttribute("aria-checked")).toBe("false");
    expect(chave.textContent).toContain("DESLIGADO");
    fireEvent.click(chave);
    expect(tema().getByRole("switch", { name: "Mensagem ao aluno 2" }).textContent).toBe("LIGADO");
    fireEvent.click(tema().getByRole("button", { name: "Salvar" }));
    expect(chamadas).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Salvar passos" }));
    await waitFor(() => expect(chamadas).toHaveLength(1));
    const corpo = chamadas[0].corpo as { followups: { situacoes: Record<string, { passos: PassoFollowup[] }> } };
    expect(Object.keys(corpo.followups.situacoes)).toEqual(["enem.aguardandoNota"]);
    expect(corpo.followups.situacoes["enem.aguardandoNota"].passos[2]).toMatchObject({ id: "p1", quem: "aluno", horas: 72, ligado: true, modelo: "fup_nota", previa: "Mande a nota" });
  });
  it("não deixa salvar mensagem ligada sem modelo", () => {
    montar();
    fireEvent.click(tema().getByRole("switch", { name: "Mensagem ao aluno 1" }));
    expect((tema().getByRole("button", { name: "Salvar" }) as HTMLButtonElement).disabled).toBe(true);
  });
  it("testa só o passo salvo e depois de confirmar", async () => {
    montar(regua({ situacoes: { "enem.aguardandoNota": { passos: [passo("p1", { modelo: "fup_nota" })] } } }));
    fireEvent.click(tema().getByRole("button", { name: "Testar Mensagem ao aluno 1" }));
    await screen.findByText(/final 1234/);
    expect(chamadas).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Enviar teste" }));
    await waitFor(() => expect(chamadas[1]?.corpo).toEqual({ followup: { situacao: "enem.aguardandoNota", passo: "p1" }, enviar: true }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    fireEvent.change(tema().getByLabelText(/^Tempo/), { target: { value: "2" } });
    expect((tema().getByRole("button", { name: /^Testar/ }) as HTMLButtonElement).disabled).toBe(true);
  });
  it("ligar diz para quem vale; agenda mostra o próximo", async () => {
    montar(regua({ ativo: true }));
    await screen.findByText(/Mensagem ao aluno 1\/2/);
    cleanup();
    montar(regua({ ativo: false }));
    fireEvent.click(screen.getByRole("button", { name: "Ligar" }));
    expect(screen.getByText(/Só o negócio 76748, por causa do bloqueio/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Ligar follow-ups" }));
    await waitFor(() => expect(chamadas[0]?.corpo).toEqual({ followups: { ativo: true } }));
  });
  it("0 horas aparece como Na hora, com o texto da nota e o motivo do tema; passa para dias sem virar zero", () => {
    montar(regua({ ativo: false, situacoes: { "enem.aguardandoNota": { passos: [passo("p1", { quem: "atendente", horas: 0, ligado: true })] } } }));
    const q = tema().getByLabelText(/^Quando/) as HTMLSelectElement;
    expect(q.selectedOptions[0].textContent).toBe("Na hora");
    expect(tema().queryByLabelText(/^Tempo/)).toBeNull();
    expect(tema().getByText(/Nota no card: ENEM · Aguardando nota \(agora\) · pedir a nota/)).toBeTruthy();
    expect(tema().getByText("Inscrito pelo ENEM sem informar a nota.")).toBeTruthy();
    expect(tema().getByText(/Parado: os follow-ups estão desligados/)).toBeTruthy();
    fireEvent.change(q, { target: { value: "dias" } });
    expect((tema().getByLabelText(/^Tempo/) as HTMLInputElement).value).toBe("1");
    fireEvent.change(tema().getByLabelText(/^Tempo/), { target: { value: "0" } });
    expect((tema().getByRole("button", { name: "Salvar" }) as HTMLButtonElement).disabled).toBe(true);
  });
  it("quem só opera não edita", () => {
    estado.admin = false;
    montar();
    expect(tema().queryAllByRole("button")).toHaveLength(0);
    expect(tema().queryAllByRole("switch")).toHaveLength(0);
    expect(tema().getByText("LIGADO")).toBeTruthy();
  });
});
