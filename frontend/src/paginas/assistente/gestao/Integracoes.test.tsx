import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ErroIA } from "../cliente";
import { Integracoes, type Ferramenta, type Integracao } from "./Integracoes";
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

const INTEG: Integracao = {
  id: 3,
  name: "Bwipo",
  description: "CRM comercial",
  url: "https://mcp.exemplo.com/mcp",
  transport: "streamable_http",
  auth_type: "bearer",
  auth_header_name: null,
  active: true,
  allowed_profiles: ["admin", "coordenador"],
  max_calls_per_minute: 30,
  timeout_s: 30,
  deal_url_template: null,
  last_check_at: "2026-11-30T10:00:00+00:00",
  last_status: "erro",
  last_error: "Tempo esgotado",
  last_latency_ms: 5000,
  tem_credencial: true,
  ferramentas: { total: 2, ligadas: 0, revisar: 1 },
};

function ferramenta(extra: Partial<Ferramenta>): Ferramenta {
  return {
    id: 1,
    integration_id: 3,
    name: "listar_negocios",
    title: null,
    description: "Lista negócios",
    input_schema: { type: "object", properties: { owner_id: { type: "string" } } },
    classification: "leitura",
    classification_auto: "leitura",
    enabled: false,
    allowed_profiles: ["admin"],
    scope_policy: "sem_garantia",
    owner_arg: null,
    owner_result_path: null,
    items_path: null,
    deal_id_arg: null,
    state_tool: null,
    state_id_arg: null,
    no_comm_side_effects: false,
    max_calls_per_run: 5,
    needs_review: false,
    removed_at: null,
    bloqueio: null,
    tool_key: "3:listar_negocios",
    ...extra,
  };
}

const COMUNICACAO = ferramenta({
  id: 7,
  name: "enviar_whatsapp",
  description: "Envia mensagem",
  classification: "comunicacao_externa",
  classification_auto: "comunicacao_externa",
  bloqueio: "Comunicação direta com clientes é proibida no assistente.",
  tool_key: "3:enviar_whatsapp",
});

describe("Integrações MCP", () => {
  it("lista a integração com status, erro e credencial cadastrada", async () => {
    rotas({ "GET /api/admin/integracoes": { integracoes: [INTEG] } });
    renderizar(<Integracoes />);
    expect(await screen.findByRole("heading", { name: "Bwipo" })).toBeTruthy();
    expect(screen.getByText("Falha na conexão")).toBeTruthy();
    expect(screen.getByText("Último erro: Tempo esgotado")).toBeTruthy();
    expect(screen.getByText("1 para revisar")).toBeTruthy();
    expect(screen.getByText(/credencial cadastrada/)).toBeTruthy();
  });

  it("ferramenta de comunicação aparece bloqueada; ligar manda PATCH e mostra a recusa do servidor", async () => {
    const chamadas = rotas({
      "GET /api/admin/integracoes": { integracoes: [INTEG] },
      "GET /api/admin/integracoes/3/ferramentas": { ferramentas: [ferramenta({ needs_review: true }), COMUNICACAO] },
      "PATCH /api/admin/integracoes/ferramentas/7": () => {
        throw new ErroIA(400, "Comunicação direta com clientes é proibida no assistente.");
      },
    });
    renderizar(<Integracoes />);
    fireEvent.click(await screen.findByRole("button", { name: /Ferramentas/ }));
    expect(await screen.findByText("Comunicação com cliente — bloqueada sempre")).toBeTruthy();
    expect(screen.getByText("Schema mudou: revisar")).toBeTruthy();

    fireEvent.click(screen.getByLabelText("Ligar enviar_whatsapp"));
    expect(await screen.findByText("Comunicação direta com clientes é proibida no assistente.")).toBeTruthy();
    const patch = chamadas.find((c) => c.metodo === "PATCH");
    expect(patch).toEqual({ metodo: "PATCH", caminho: "/api/admin/integracoes/ferramentas/7", corpo: { enabled: true } });
  });

  it("marca como revisada e edita a ferramenta mandando só o que mudou", async () => {
    const chamadas = rotas({
      "GET /api/admin/integracoes": { integracoes: [INTEG] },
      "GET /api/admin/integracoes/3/ferramentas": { ferramentas: [ferramenta({ needs_review: true, classification: "escrita", classification_auto: "escrita" })] },
      "PATCH /api/admin/integracoes/ferramentas/1": () => ferramenta({}),
    });
    renderizar(<Integracoes />);
    fireEvent.click(await screen.findByRole("button", { name: /Ferramentas/ }));
    fireEvent.click(await screen.findByRole("button", { name: "Marcar como revisada" }));
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PATCH")).toHaveLength(1));
    expect(chamadas.find((c) => c.metodo === "PATCH")?.corpo).toEqual({ revisada: true });

    fireEvent.click(screen.getByRole("button", { name: "Detalhes de listar_negocios" }));
    expect(screen.getByText(/"owner_id"/)).toBeTruthy(); // schema em JSON
    fireEvent.change(screen.getByLabelText("Política de escopo"), { target: { value: "por_dono" } });
    fireEvent.change(screen.getByLabelText("Argumento do dono"), { target: { value: "owner_id" } });
    fireEvent.click(screen.getByLabelText(/Confirmo que esta escrita não dispara mensagem/));
    fireEvent.click(screen.getByRole("button", { name: "Salvar ferramenta" }));
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PATCH")).toHaveLength(2));
    expect(chamadas.filter((c) => c.metodo === "PATCH")[1].corpo).toEqual({
      scope_policy: "por_dono",
      owner_arg: "owner_id",
      no_comm_side_effects: true,
    });
  });

  it("cria integração sem pré-preencher credencial e exclui com confirmação", async () => {
    const chamadas = rotas({
      "GET /api/admin/integracoes": { integracoes: [INTEG] },
      "POST /api/admin/integracoes": () => ({ ...INTEG, id: 4, name: "Outro" }),
      "DELETE /api/admin/integracoes/3": { ok: true },
    });
    renderizar(<Integracoes />);
    fireEvent.click(await screen.findByRole("button", { name: /Editar/ }));
    const cred = screen.getByLabelText("Credencial") as HTMLInputElement;
    expect(cred.type).toBe("password");
    expect(cred.value).toBe("");

    fireEvent.click(screen.getByRole("button", { name: /Nova integração/ }));
    const form = screen.getByRole("form", { name: "Nova integração" });
    const campos = form.querySelectorAll("input");
    fireEvent.change(campos[0], { target: { value: "Outro" } });
    fireEvent.change(campos[1], { target: { value: "https://outro.exemplo.com/mcp" } });
    fireEvent.submit(form);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "POST")).toBe(true));
    const post = chamadas.find((c) => c.metodo === "POST")!.corpo as Record<string, unknown>;
    expect(post).toMatchObject({ name: "Outro", url: "https://outro.exemplo.com/mcp", transport: "streamable_http", auth_type: "bearer" });
    expect(post).not.toHaveProperty("credencial");

    vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: /Excluir/ }));
    expect(chamadas.some((c) => c.metodo === "DELETE")).toBe(false);
    vi.spyOn(window, "confirm").mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: /Excluir/ }));
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "DELETE" && c.caminho === "/api/admin/integracoes/3")).toBe(true));
  });

  it("testar conexão e atualizar catálogo mostram o resultado", async () => {
    rotas({
      "GET /api/admin/integracoes": { integracoes: [INTEG] },
      "POST /api/admin/integracoes/3/testar": { ok: false, erro: "401 do servidor", latencia_ms: 80 },
      "POST /api/admin/integracoes/3/catalogo": { novas: 2, alteradas: 1, removidas: 0 },
    });
    renderizar(<Integracoes />);
    fireEvent.click(await screen.findByRole("button", { name: /Testar conexão/ }));
    expect(await screen.findByText("Falhou (80 ms): 401 do servidor")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Atualizar catálogo/ }));
    expect(await screen.findByText(/2 nova\(s\), 1 alterada\(s\), 0 removida\(s\)/)).toBeTruthy();
  });
});
