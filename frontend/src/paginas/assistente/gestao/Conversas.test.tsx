import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Mensagem } from "../cliente";
import { Conversas, type ConversaSupervisao } from "./Conversas";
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

function msg(extra: Partial<Mensagem>): Mensagem {
  return {
    id: 1,
    papel: "user",
    status: "ok",
    erro: null,
    run_id: null,
    criada_em: "2026-11-30T12:00:00+00:00",
    conteudo: "",
    oculta: false,
    fontes: [],
    acoes: [],
    sem_fundamento: false,
    avaliacao: null,
    ...extra,
  };
}

const CONVERSA: ConversaSupervisao = {
  id: 42,
  user_id: 7,
  titulo: "Vendas de outubro",
  excluida: false,
  mensagens: [
    msg({
      id: 1,
      papel: "user",
      conteudo: "Quantas vendas o Hugo fez?",
      anexos: [{ id: "a1", tipo: "arquivo", nome: "vendas.xlsx", tamanho: 2048, expirado: false }],
    }),
    msg({ id: 2, papel: "assistant", conteudo: "", oculta: true }),
    msg({ id: 3, papel: "user", conteudo: "E a meta?" }),
    msg({
      id: 4,
      papel: "assistant",
      conteudo: "A meta é **80**.",
      sem_fundamento: true,
      fontes: [{ tipo: "conhecimento", titulo: "Metas 2026", versao: 3 }],
      ferramentas: [{ nome: "painel_metas", status: "ok", ms: 120 }],
      tokens_entrada: 1500,
      tokens_saida: 40,
      latencia_ms: 2300,
      modelo: "gpt-x",
    }),
  ],
};

const LISTA = {
  conversas: [{ id: 42, user_id: 7, titulo: "Vendas de outubro", mensagens: 4, atualizada_em: "2026-11-30T12:00:00+00:00", excluida: false }],
  escopo: "equipe",
};

describe("Conversas (supervisão)", () => {
  it("filtra, abre a conversa e mostra a mensagem oculta, fontes, ferramentas e tokens", async () => {
    const chamadas = rotas({
      "GET /api/supervisao/conversas": LISTA,
      "GET /api/supervisao/conversas/42": CONVERSA,
    });
    renderizar(<Conversas admin={false} />);
    expect(await screen.findByText("Escopo: sua equipe")).toBeTruthy();

    fireEvent.change(screen.getByLabelText("Id do usuário"), { target: { value: "7" } });
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "meta" } });
    fireEvent.click(screen.getByRole("button", { name: /Buscar/ }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho.includes("usuario=7") && c.caminho.includes("busca=meta"))).toBe(true));

    fireEvent.click(await screen.findByRole("button", { name: "Vendas de outubro" }));
    const aberta = await screen.findByRole("region", { name: "Conversa aberta" });
    expect(await within(aberta).findByText("Conteúdo oculto: permissão revogada")).toBeTruthy();
    expect(within(aberta).getByText("Quantas vendas o Hugo fez?")).toBeTruthy();
    expect(within(aberta).getByText("80")).toBeTruthy(); // markdown renderizado
    expect(within(aberta).getByText("Sem fundamento")).toBeTruthy();
    expect(within(aberta).getByText(/Metas 2026/)).toBeTruthy();
    expect(within(aberta).getByText(/painel_metas · ok · 120 ms/)).toBeTruthy();
    expect(within(aberta).getByText(/Modelo gpt-x/)).toBeTruthy();
    // Coordenador não exclui.
    expect(within(aberta).queryByRole("button", { name: /Excluir definitivamente/ })).toBeNull();
    // Vê o anexo (baixa), mas não apaga.
    expect(within(aberta).getByRole("button", { name: /Baixar vendas\.xlsx/ })).toBeTruthy();
    expect(within(aberta).queryByRole("button", { name: /Apagar anexo/ })).toBeNull();
    // Coordenador não consulta a lista de usuários do painel (rota só de admin).
    expect(chamadas.some((c) => c.caminho.startsWith("/api/admin/"))).toBe(false);
  });

  it("mostra o resultado gerado na resposta do assistente e baixa", async () => {
    const gerada: ConversaSupervisao = {
      ...CONVERSA,
      mensagens: [
        msg({ id: 1, papel: "user", conteudo: "filtra" }),
        msg({
          id: 2,
          papel: "assistant",
          conteudo: "Segue.",
          anexos: [{ id: "g1", tipo: "arquivo", nome: "resultado-20261203-101500.xlsx", tamanho: 4096, expirado: false, origem: "gerado" }],
        }),
      ],
    };
    rotas({ "GET /api/supervisao/conversas": LISTA, "GET /api/supervisao/conversas/42": gerada });
    const { baixar } = await import("../cliente");
    vi.mocked(baixar).mockResolvedValue(new Blob(["x"]));
    Object.assign(URL, { createObjectURL: vi.fn(() => "blob:1"), revokeObjectURL: vi.fn() });
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    renderizar(<Conversas admin={false} />);
    fireEvent.click(await screen.findByRole("button", { name: "Vendas de outubro" }));
    const aberta = await screen.findByRole("region", { name: "Conversa aberta" });
    fireEvent.click(await within(aberta).findByRole("button", { name: /Baixar resultado/ }));
    await waitFor(() => expect(baixar).toHaveBeenCalledWith("/api/anexos/g1"));
  });

  it("admin exclui definitivamente depois de confirmar", async () => {
    const chamadas = rotas({
      "GET /api/supervisao/conversas": { ...LISTA, escopo: "total" },
      "GET /api/supervisao/conversas/42": CONVERSA,
      "GET /api/admin/painel/usuarios": { itens: [{ id: 7, username: "hugo", role: "viewer", categoria: "", kommo_user_id: 1 }] },
      "DELETE /api/admin/conversas/42": { ok: true },
    });
    renderizar(<Conversas admin />);
    expect(await screen.findByText("hugo (#7)")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Vendas de outubro" }));
    const aberta = await screen.findByRole("region", { name: "Conversa aberta" });
    const excluir = await within(aberta).findByRole("button", { name: /Excluir definitivamente/ });

    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(excluir);
    expect(chamadas.some((c) => c.metodo === "DELETE")).toBe(false);
    confirm.mockReturnValue(true);
    fireEvent.click(excluir);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "DELETE" && c.caminho === "/api/admin/conversas/42")).toBe(true));
    await waitFor(() => expect(screen.queryByRole("region", { name: "Conversa aberta" })).toBeNull());
  });

  it("admin apaga um anexo depois de confirmar e ele aparece como expirado", async () => {
    const chamadas = rotas({
      "GET /api/supervisao/conversas": { ...LISTA, escopo: "total" },
      "GET /api/supervisao/conversas/42": CONVERSA,
      "GET /api/admin/painel/usuarios": { itens: [] },
      "DELETE /api/supervisao/anexos/a1": { ok: true },
    });
    renderizar(<Conversas admin />);
    fireEvent.click(await screen.findByRole("button", { name: "Vendas de outubro" }));
    const aberta = await screen.findByRole("region", { name: "Conversa aberta" });
    const apagar = await within(aberta).findByRole("button", { name: "Apagar anexo vendas.xlsx" });

    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(apagar);
    expect(chamadas.some((c) => c.metodo === "DELETE")).toBe(false);
    confirm.mockReturnValue(true);
    fireEvent.click(apagar);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "DELETE" && c.caminho === "/api/supervisao/anexos/a1")).toBe(true));
    expect(await within(aberta).findByText("expirado")).toBeTruthy();
    expect(within(aberta).queryByRole("button", { name: /Baixar vendas\.xlsx/ })).toBeNull();
    expect(within(aberta).queryByRole("button", { name: /Apagar anexo/ })).toBeNull();
    // não reabre a conversa (cada abertura vira registro na auditoria)
    expect(chamadas.filter((c) => c.caminho === "/api/supervisao/conversas/42")).toHaveLength(1);
  });
});
