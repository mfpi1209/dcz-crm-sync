import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Lacunas, type Lacuna } from "./Lacunas";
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

const L: Lacuna = {
  id: 9,
  user_id: 7,
  conversation_id: 42,
  question: "Qual o prazo de rematrícula?",
  reason: "busca_vazia",
  detail: "Nenhum trecho encontrado",
  status: "aberta",
  created_at: "2026-11-30T12:00:00+00:00",
  resolved_doc_id: null,
};

describe("Lacunas", () => {
  it("lista as abertas com o motivo e resolve ligando a um documento", async () => {
    const chamadas = rotas({
      "GET /api/supervisao/lacunas?status=aberta": { lacunas: [L] },
      "GET /api/supervisao/lacunas?status=resolvida": { lacunas: [{ ...L, status: "resolvida", resolved_doc_id: 12 }] },
      "PATCH /api/supervisao/lacunas/9": { ok: true },
    });
    renderizar(<Lacunas admin={false} />);
    expect(await screen.findByText("Qual o prazo de rematrícula?")).toBeTruthy();
    expect(screen.getByText("Busca sem resultado")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: /Resolver/ }));
    fireEvent.change(screen.getByLabelText("Id do documento que responde"), { target: { value: "12" } });
    fireEvent.click(screen.getByRole("button", { name: "Confirmar" }));
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "PATCH")).toBe(true));
    expect(chamadas.find((c) => c.metodo === "PATCH")).toEqual({
      metodo: "PATCH",
      caminho: "/api/supervisao/lacunas/9",
      corpo: { status: "resolvida", doc_id: 12 },
    });

    fireEvent.click(screen.getByRole("button", { name: "Resolvidas" }));
    expect(await screen.findByText(/documento #12/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Reabrir/ }));
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PATCH")).toHaveLength(2));
    expect(chamadas.filter((c) => c.metodo === "PATCH")[1].corpo).toEqual({ status: "aberta", doc_id: null });
  });

  it("ignorar manda status ignorada", async () => {
    const chamadas = rotas({
      "GET /api/supervisao/lacunas?status=aberta": { lacunas: [L] },
      "PATCH /api/supervisao/lacunas/9": { ok: true },
    });
    renderizar(<Lacunas admin={false} />);
    fireEvent.click(await screen.findByRole("button", { name: /Ignorar/ }));
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "PATCH")).toBe(true));
    expect(chamadas.find((c) => c.metodo === "PATCH")?.corpo).toEqual({ status: "ignorada", doc_id: null });
  });
});
