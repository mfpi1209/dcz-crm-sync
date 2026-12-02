import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { TesteBoletim } from "./TesteBoletim";

const s = { ok: true, teste: null as unknown, posts: 0 };
vi.mock("../bruto", () => ({
  chamarBruto: async (_r: string, o?: { method?: string }) => {
    if (o?.method === "POST") s.posts++;
    return { ok: s.ok, teste: s.teste };
  },
  erroDe: () => "erro",
}));
afterEach(() => {
  cleanup();
  Object.assign(s, { ok: true, teste: null, posts: 0 });
});
const montar = () => render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><TesteBoletim negocio="76748" /></QueryClientProvider>);

describe("Teste do boletim", () => {
  it("começa o teste pelo botão", async () => {
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Testar leitura do boletim" }));
    await waitFor(() => expect(s.posts).toBe(1));
  });
  it("mostra as notas lidas", async () => {
    s.teste = { rodando: false, resultado: { ok: true, ano: 2025, media: 676, notas: { redacao: 880 }, anexos: [{ quando: null, tipo: "image/jpeg", resultado: "boletim aceito" }] } };
    montar();
    await screen.findByText("Boletim lido: ENEM 2025, média 676");
    expect(screen.getByText("Redação 880")).toBeTruthy();
  });
  it("mostra o motivo quando não lê e trava o botão enquanto lê", async () => {
    s.teste = { rodando: false, resultado: { ok: false, motivo: "nenhuma foto", anexos: [] } };
    montar();
    await screen.findByText("Não deu: nenhuma foto");
    cleanup();
    s.teste = { rodando: true };
    montar();
    expect(((await screen.findByRole("button", { name: "Lendo…" })) as HTMLButtonElement).disabled).toBe(true);
  });
  it("some com serviço antigo", async () => {
    s.ok = false;
    montar();
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.queryByRole("button")).toBeNull();
  });
});
