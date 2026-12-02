import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CartaoFollowups, lerDias, linhasPorGrupo } from "./CartaoFollowups";
import type { Regua } from "./tipos";

vi.mock("../ui/papel", () => ({ useAdmin: () => true }));
const chamadas: { rota: string; corpo: unknown }[] = [];
vi.mock("../bruto", () => ({
  chamarBruto: async (rota: string, o: { corpo: unknown }) => (chamadas.push({ rota, corpo: o.corpo }), { ok: true }),
  erroDe: () => "erro",
}));

afterEach(() => {
  cleanup();
  chamadas.length = 0;
});

const regua = {
  fases: [],
  formas: [],
  editavel: { followups: { ativo: false, horario: { inicio: "08:00", fim: "20:00", dias: [1, 2, 3, 4, 5, 6] }, tagAtendente: "Follow-up: atendente", situacoes: { "prova.aprovado": { atendente: [2] } } } },
  situacoesFollowup: [
    { forma: "Vestibular Múltipla Escolha", grupo: "prova", situacoes: [{ id: "prova.aprovado", rotulo: "Aprovado", tag: "Múltipla · Aprovado", acao: "fazer a matrícula", cadenciaPadrao: [1, 3] }] },
    { forma: "Vestibular Redação", grupo: "prova", situacoes: [{ id: "prova.aprovado", rotulo: "Aprovado", tag: "Redação · Aprovado", acao: "fazer a matrícula", cadenciaPadrao: [1, 3] }] },
    { forma: "ENEM sem nota", grupo: "enem", situacoes: [{ id: "enem.aguardandoNota", rotulo: "Aguardando nota", tag: "ENEM · Aguardando nota", acao: "pedir a nota", cadenciaPadrao: [7] }] },
  ],
} as unknown as Regua;

const montar = () =>
  render(
    <QueryClientProvider client={new QueryClient()}>
      <CartaoFollowups regua={regua} onAviso={() => undefined} />
    </QueryClientProvider>,
  );

describe("Situações e follow-ups", () => {
  it("lê os dias e agrupa as formas do mesmo grupo", () => {
    expect(lerDias("1, 3")).toEqual([1, 3]);
    expect(lerDias("")).toEqual([]);
    expect(lerDias("0.5 2")).toEqual([0.5, 2]);
    expect(lerDias("99")).toBeNull();
    const g = linhasPorGrupo(regua);
    expect(g[0].linhas[0].tags).toEqual(["Múltipla · Aprovado", "Redação · Aprovado"]);
  });
  it("mostra a cadência salva (ou a padrão), liga com confirmação e salva só o que mudou", async () => {
    montar();
    expect((screen.getByLabelText("Dias do aviso ao atendente · Aprovado") as HTMLInputElement).value).toBe("2");
    expect((screen.getByLabelText("Dias do aviso ao atendente · Aguardando nota") as HTMLInputElement).value).toBe("7");
    fireEvent.click(screen.getByRole("button", { name: "Ligar" }));
    const ligar = screen.getAllByRole("button", { name: "Ligar" });
    fireEvent.click(ligar[ligar.length - 1]);
    await waitFor(() => expect(chamadas[0]).toEqual({ rota: "orq/regua", corpo: { followups: { ativo: true } } }));
    fireEvent.change(screen.getByLabelText("Dias do aviso ao atendente · Aguardando nota"), { target: { value: "2, 4" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar os dias" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(chamadas[1]?.corpo).toEqual({ followups: { situacoes: { "enem.aguardandoNota": { atendente: [2, 4] } } } }));
  });
});
