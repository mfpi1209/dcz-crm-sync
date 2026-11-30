import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Permissoes, type RespostaPermissoes } from "./Permissoes";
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

const PERM: RespostaPermissoes = {
  recursos: {
    metas: { rotulo: "Metas", tipo: "pessoal" },
    precos: { rotulo: "Preços, cursos e modalidades", tipo: "catalogo" },
  },
  niveis: ["bloqueado", "proprio", "equipe", "total"],
  perfis: ["admin", "coordenador", "consultor"],
  padrao: {
    admin: { metas: "total", precos: "total" },
    coordenador: { metas: "equipe", precos: "total" },
    consultor: { metas: "proprio", precos: "total" },
  },
  teto: { admin: "total", coordenador: "equipe", consultor: "proprio" },
  matriz: [{ perfil: "consultor", recurso: "precos", nivel: "bloqueado" }],
  usuarios: [{ user_id: 5, recurso: "metas", nivel: "bloqueado" }],
  perfis_usuario: [{ user_id: 5, perfil: "coordenador" }],
  equipes_usuario: [{ user_id: 5, equipe: "Time A" }],
  ferramentas_usuario: [],
};

function base(extra: Record<string, unknown> = {}) {
  return rotas({
    "GET /api/admin/permissoes": PERM,
    "GET /api/admin/painel/usuarios": { itens: [{ id: 5, username: "ana", role: "viewer", categoria: "Supervisor", kommo_user_id: 9 }] },
    "GET /api/admin/painel/equipes": { itens: [{ nome: "Time A", membros: 4 }, { nome: "Time B", membros: 2 }] },
    "GET /api/admin/integracoes": { integracoes: [{ id: 3, name: "Bwipo" }] },
    "GET /api/admin/integracoes/3/ferramentas": {
      ferramentas: [{ id: 1, name: "listar_negocios", title: null, tool_key: "3:listar_negocios", enabled: true, bloqueio: null, removed_at: null }],
    },
    ...extra,
  });
}

describe("Permissões", () => {
  it("mostra a matriz com o valor padrão marcado e o personalizado sem marca", async () => {
    base();
    renderizar(<Permissoes />);
    const metasCoord = (await screen.findByLabelText("Metas — Coordenador")) as HTMLSelectElement;
    expect(metasCoord.value).toBe("equipe");
    const precosConsultor = screen.getByLabelText("Preços, cursos e modalidades — Consultor") as HTMLSelectElement;
    expect(precosConsultor.value).toBe("bloqueado");
    // 6 células, 1 personalizada: 5 com "padrão".
    const tabela = screen.getByRole("table", { name: "Matriz de permissões por perfil" });
    expect(within(tabela).getAllByText("padrão")).toHaveLength(5);
    expect(screen.getByText(/Teto em dado pessoal/)).toBeTruthy();
  });

  it("mudar uma célula manda PUT com perfil, recurso e nível", async () => {
    const chamadas = base({ "PUT /api/admin/permissoes/perfil": { ok: true } });
    renderizar(<Permissoes />);
    fireEvent.change(await screen.findByLabelText("Metas — Coordenador"), { target: { value: "proprio" } });
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "PUT")).toBe(true));
    expect(chamadas.find((c) => c.metodo === "PUT")).toEqual({
      metodo: "PUT",
      caminho: "/api/admin/permissoes/perfil",
      corpo: { perfil: "coordenador", recurso: "metas", nivel: "proprio" },
    });
  });

  it("personaliza um usuário: perfil, equipes, recurso e ferramenta", async () => {
    const chamadas = base({
      "PUT /api/admin/usuarios/5/perfil": { ok: true },
      "PUT /api/admin/usuarios/5/equipes": { ok: true },
      "PUT /api/admin/permissoes/usuario": { ok: true },
      "PUT /api/admin/usuarios/5/ferramentas": { ok: true },
    });
    renderizar(<Permissoes />);
    fireEvent.change(await screen.findByLabelText("Usuário"), { target: { value: "5" } });

    const perfil = (await screen.findByLabelText("Perfil no assistente")) as HTMLSelectElement;
    expect(perfil.value).toBe("coordenador");
    fireEvent.change(perfil, { target: { value: "" } });
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/api/admin/usuarios/5/perfil")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/api/admin/usuarios/5/perfil")?.corpo).toEqual({ perfil: null });

    const timeA = (await screen.findByLabelText("Time A")) as HTMLInputElement;
    expect(timeA.checked).toBe(true);
    fireEvent.click(screen.getByLabelText("Time B"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar equipes" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/api/admin/usuarios/5/equipes")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/api/admin/usuarios/5/equipes")?.corpo).toEqual({ equipes: ["Time A", "Time B"] });

    const metas = screen.getByLabelText("Metas para ana") as HTMLSelectElement;
    expect(metas.value).toBe("bloqueado");
    fireEvent.change(metas, { target: { value: "" } });
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/api/admin/permissoes/usuario")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/api/admin/permissoes/usuario")?.corpo).toEqual({ user_id: 5, recurso: "metas", nivel: null });

    fireEvent.change(await screen.findByLabelText("Acesso a listar_negocios para ana"), { target: { value: "negar" } });
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/api/admin/usuarios/5/ferramentas")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/api/admin/usuarios/5/ferramentas")?.corpo).toEqual({ tool_key: "3:listar_negocios", allowed: false });
  });
});
