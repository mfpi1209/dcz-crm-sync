import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Followups } from "./Followups";
import { haQuanto, naoTesta, novoId, passosEmUso, problema, prontaNaoServe, saiEm, unidadeDe } from "./passos";
import type { PassoFollowup, Regua } from "./tipos";

const estado = { admin: true };
vi.mock("../ui/papel", () => ({ useAdmin: () => estado.admin }));
const chamadas: { rota: string; corpo?: unknown }[] = [];
vi.mock("../bruto", () => ({
  chamarBruto: async (rota: string, o?: { corpo: unknown }) => {
    if (rota === "orq/regua/modelos") return { ok: true, modelos: [{ nome: "fup_nota", status: "APPROVED", corpo: "Mande a nota" }, { nome: "com_variavel", status: "APPROVED", corpo: "Oi {{1}}" }, { nome: "em_analise", status: "PENDING", corpo: "x" }], prontas: [
      { id: "interno:t1", tipo: "interno", nome: "Boas-vindas", categoria: "Início", corpo: "Oi, {{contato.primeiroNome}}!", temArquivo: false },
      { id: "interno:t2", tipo: "interno", nome: "Folheto", categoria: "", corpo: "Veja", temArquivo: true },
      { id: "rapida:r1", tipo: "rapida", nome: "Pedir nota", categoria: "", corpo: "Mande a sua nota", temArquivo: false },
    ] };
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
    expect(problema([passo("a", { ligado: true })])).toMatch(/mensagem/);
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
    fireEvent.click(tema().getByRole("button", { name: "Escolher mensagem · Mensagem ao aluno 2" }));
    fireEvent.click(await tema().findByRole("button", { name: /com_variavel · não serve: tem campo para preencher/ }));
    expect((tema().getByRole("button", { name: "Usar esta mensagem" }) as HTMLButtonElement).disabled).toBe(true);
    expect(tema().getByRole("button", { name: /em_analise · não serve: em análise na Meta/ })).toBeTruthy();
    fireEvent.change(tema().getByLabelText(/^Buscar mensagem/), { target: { value: "mande a" } });
    expect(tema().queryByRole("button", { name: /com_variavel/ })).toBeNull();
    fireEvent.click(tema().getByRole("button", { name: "fup_nota" }));
    expect(tema().getByRole("figure", { name: "Prévia da mensagem" }).textContent).toContain("Mande a nota");
    fireEvent.click(tema().getByRole("button", { name: "Usar esta mensagem" }));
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
  it("usa uma mensagem pronta do CRM: separada por tipo e categoria, sem botão da prova", async () => {
    montar();
    fireEvent.click(tema().getByRole("button", { name: "Escolher mensagem · Mensagem ao aluno 1" }));
    fireEvent.click(await tema().findByRole("button", { name: "Mensagens prontas (2)" }));
    expect(tema().getByText(/Só saem até 24 h/)).toBeTruthy();
    expect(tema().getByText("Não servem (1)")).toBeTruthy();
    expect(tema().queryByRole("button", { name: "Pedir nota" })).toBeNull();
    fireEvent.click(within(tema().getByRole("region", { name: "Início" })).getByRole("button", { name: "Boas-vindas" }));
    fireEvent.click(tema().getByRole("button", { name: "Usar esta mensagem" }));
    expect(tema().queryByLabelText(/botão com o link/)).toBeNull();
    fireEvent.click(tema().getByRole("button", { name: "Salvar" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar passos" }));
    await waitFor(() => expect(chamadas).toHaveLength(1));
    const corpo = chamadas[0].corpo as { followups: { situacoes: Record<string, { passos: PassoFollowup[] }> } };
    expect(corpo.followups.situacoes["enem.aguardandoNota"].passos[0]).toMatchObject({ modelo: "", pronta: "interno:t1", previa: "Oi, {{contato.primeiroNome}}!", botaoProva: false });
  });
  it("avisa quando o texto mudou no CRM e copia o novo", async () => {
    montar(regua({ situacoes: { "enem.aguardandoNota": { passos: [passo("p1", { pronta: "rapida:r1", previa: "Texto velho" })] } } }));
    expect(tema().getByText("Texto velho")).toBeTruthy();
    fireEvent.click(await tema().findByRole("button", { name: /O texto mudou no CRM/ }));
    expect(tema().getByText("Mande a sua nota")).toBeTruthy();
    expect(prontaNaoServe({ corpo: "{{negocio.valor}}", temArquivo: false })).toMatch(/campo/);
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
  it("minutos: escolhe, digita sem trocar de unidade no meio e salva em horas", async () => {
    montar();
    fireEvent.change(tema().getByLabelText("Quando · Mensagem ao aluno 1"), { target: { value: "minutos" } });
    for (const v of ["", "6", "60", "600", "10"]) {
      fireEvent.change(tema().getByLabelText("Tempo · Mensagem ao aluno 1"), { target: { value: v } });
      expect((tema().getByLabelText("Quando · Mensagem ao aluno 1") as HTMLSelectElement).value).toBe("minutos");
      expect((tema().getByLabelText("Tempo · Mensagem ao aluno 1") as HTMLInputElement).value).toBe(v);
    }
    fireEvent.click(tema().getByRole("button", { name: "Salvar" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar passos" }));
    await waitFor(() => expect(chamadas).toHaveLength(1));
    const corpo = chamadas[0].corpo as { followups: { situacoes: Record<string, { passos: PassoFollowup[] }> } };
    expect(corpo.followups.situacoes["enem.aguardandoNota"].passos[0].horas * 60).toBeCloseTo(10);
  });
  it("minutos: unidade, texto e conta sem sobra; menos de 1 minuto não salva", () => {
    expect([10 / 60, 0.5, 1, 1.5, 48].map(unidadeDe)).toEqual(["minutos", "minutos", "horas", "minutos", "dias"]);
    expect([0, 1 / 60, 10 / 60, 3, 24].map(haQuanto)).toEqual(["agora", "há 1 minuto", "há 10 minutos", "há 3 horas", "há 1 dia"]);
    expect(saiEm(Date.parse("2026-12-01T13:00:00Z"), passo("a", { horas: 10 * (1 / 60) }))).toBe(Date.parse("2026-12-01T13:10:00Z"));
    expect(problema([passo("a", { horas: 0.001 })])).toMatch(/1 minuto/);
  });
  it("o botão Testar travado diz o motivo", () => {
    montar();
    expect(tema().getByText("Para testar, escolha a mensagem e salve.")).toBeTruthy();
    expect(naoTesta(passo("a", { modelo: "m" }), false, true)).toMatch(/salve antes/);
    expect(naoTesta(passo("a", { modelo: "m" }), true, false)).toMatch(/negócio de teste/);
    expect(naoTesta(passo("a", { modelo: "m" }), true, true)).toBe("");
  });
  it("cada forma tem a sua aba e salva só os próprios passos", async () => {
    const forma = (grupo: string, f: string, tag: string) => ({ forma: f, grupo, situacoes: [{ id: `${grupo}.aprovado`, rotulo: "Aprovado", tag, acao: "x", cadenciaPadrao: [], passosPadrao: [passo("p1", { modelo: "fup_nota" })] }] });
    const r = { ...regua(), situacoesFollowup: [forma("multipla", "Vestibular Múltipla Escolha", "Múltipla · Aprovado"), forma("redacao", "Vestibular Redação", "Redação · Aprovado"), forma("transferencia", "Transferência", "Transferência · Aprovado"), forma("segunda", "Segunda Graduação", "Segunda · Aprovado")] } as unknown as Regua;
    montar(r);
    const abas = within(screen.getByRole("group", { name: "Forma de ingresso" })).getAllByRole("button").map((b) => b.textContent);
    expect(abas).toEqual(["Múltipla Escolha", "Redação", "Transferência", "Segunda Graduação"]);
    fireEvent.click(screen.getByRole("button", { name: "Redação" }));
    expect(screen.getByText("Tag no card: Redação · Aprovado")).toBeTruthy();
    expect(screen.queryByText(/Múltipla · Aprovado/)).toBeNull();
    fireEvent.change(screen.getByLabelText(/^Tempo/), { target: { value: "3" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar passos" }));
    await waitFor(() => expect(chamadas).toHaveLength(1));
    expect(Object.keys((chamadas[0].corpo as { followups: { situacoes: object } }).followups.situacoes)).toEqual(["redacao.aprovado"]);
  });
  it("quem só opera não edita", () => {
    estado.admin = false;
    montar();
    expect(tema().queryAllByRole("button")).toHaveLength(0);
    expect(tema().queryAllByRole("switch")).toHaveLength(0);
    expect(tema().getByText("LIGADO")).toBeTruthy();
  });
});
