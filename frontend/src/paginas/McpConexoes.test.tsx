import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { McpConexoes } from "./McpConexoes";
import { ErroMcp } from "./mcp/cliente";
import { renderizar, rotas } from "./mcp/testeUtil";

vi.mock("./mcp/cliente", async (orig) => ({ ...(await orig<typeof import("./mcp/cliente")>()), mcp: vi.fn() }));

const EU = {
  id: 10,
  nome: "Ana Souza",
  perfil: "consultor",
  role: "viewer",
  acesso: true,
  admin: false,
  pode_automacao: false,
  mcp_url: "https://mcp.exemplo/mcp",
  servico_ativo: true,
};

const INSTRUCOES = {
  mcp_url: "https://mcp.exemplo/mcp",
  plataformas: [
    { id: "chatgpt", nome: "ChatGPT", passos: ["Configurações → Aplicativos e conectores.", "Criar conector → URL: https://mcp.exemplo/mcp"] },
    { id: "claude", nome: "Claude (claude.ai, Desktop e celular)", passos: ["Configurações → Conectores → Adicionar conector personalizado."] },
  ],
};

const FUTURO = "2099-01-01T00:00:00+00:00";

const CONEXAO = {
  id: "c1",
  client_id: "cli-1",
  cliente: "ChatGPT da Ana",
  plataforma: "chatgpt",
  tipo: "oauth",
  escopos: ["painel.leitura"],
  criado_em: "2026-12-08T10:00:00+00:00",
  ultimo_uso_em: null,
  expira_em: FUTURO,
  revogada_em: null,
  motivo_revogacao: null,
};

const ACAO = {
  id: "11111111-2222-3333-4444-555555555555",
  tool: "venda_desfazer_decisao",
  risco: "destrutiva",
  status: "pendente",
  previa: { antes: { rgm: "50574191", agente: "Sabrina" }, depois: { ferramenta: "Desfazer", parametros: { rgm: "50574191" } } },
  resultado: null,
  erro: null,
  plataforma: "chatgpt",
  client_id: "cli-1",
  user_id: 10,
  confirmado_por: null,
  so_admin_confirma: false,
  exige_outro_admin: false,
  criado_em: "2026-12-08T10:00:00+00:00",
  expira_em: FUTURO,
  confirmado_em: null,
  finalizado_em: null,
  args: { rgm: "50574191" },
  precisa_codigo: true,
};

const PERMISSOES = {
  usuario: { id: 10, nome: "Ana", perfil: "consultor", equipes_que_gerencia: [] },
  recursos: { vendas: { rotulo: "Matrículas, vendas, conversão e evasão", leitura: "proprio", escrita: "bloqueado" } },
  ferramentas: [{ nome: "vendas_resumo", titulo: "Resumo de vendas", acao: "leitura", risco: "consulta", liberada: true, motivo: null }],
  conexao: null,
};

function base(extra: Record<string, unknown> = {}) {
  return rotas({
    "GET /eu": EU,
    "GET /instrucoes": INSTRUCOES,
    "GET /minhas/conexoes": { conexoes: [CONEXAO] },
    "GET /minhas/acoes": { acoes: [] },
    "GET /minhas/permissoes": PERMISSOES,
    ...extra,
  });
}

beforeEach(() => {
  window.history.replaceState(null, "", "/app/mcp_conexoes");
  Element.prototype.scrollIntoView = vi.fn();
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("Minhas conexões MCP", () => {
  it("mostra carregando e depois o endereço, as instruções, as conexões e as permissões", async () => {
    base();
    renderizar(<McpConexoes />);
    expect(screen.getByText("Abrindo suas conexões…")).toBeTruthy();
    expect(((await screen.findByLabelText("Endereço do MCP")) as HTMLInputElement).value).toBe("https://mcp.exemplo/mcp");
    expect(await screen.findByText("Criar conector → URL: https://mcp.exemplo/mcp")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Claude (claude.ai, Desktop e celular)" }));
    expect(screen.getByText("Configurações → Conectores → Adicionar conector personalizado.")).toBeTruthy();
    expect(await screen.findByText("ChatGPT da Ana")).toBeTruthy();
    expect(await screen.findByText("Matrículas, vendas, conversão e evasão")).toBeTruthy();
    expect(screen.getByText("Nenhuma ação pendente.")).toBeTruthy();
    expect(screen.queryByText(/não está liberado/)).toBeNull();
  });

  it("copia o endereço do MCP", async () => {
    const escrever = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText: escrever }, configurable: true });
    base();
    renderizar(<McpConexoes />);
    fireEvent.click(await screen.findByRole("button", { name: "Copiar endereço do mcp" }));
    await waitFor(() => expect(escrever).toHaveBeenCalledWith("https://mcp.exemplo/mcp"));
    expect(await screen.findByText("Copiado")).toBeTruthy();
  });

  it("sem acesso explica que o administrador precisa liberar", async () => {
    base({ "GET /eu": { ...EU, acesso: false } });
    renderizar(<McpConexoes />);
    expect(await screen.findByText("Seu usuário ainda não está liberado para o MCP.")).toBeTruthy();
    expect(screen.getByText(/Gerenciamento MCP → Usuários e acessos/)).toBeTruthy();
  });

  it("revoga uma conexão depois de confirmar", async () => {
    const chamadas = base({ "POST /minhas/conexoes/c1/revogar": { ok: true } });
    renderizar(<McpConexoes />);
    fireEvent.click(await screen.findByRole("button", { name: "Revogar ChatGPT da Ana" }));
    const dialogo = await screen.findByRole("dialog");
    expect(within(dialogo).getByText(/perde o acesso na hora/)).toBeTruthy();
    fireEvent.click(within(dialogo).getByRole("button", { name: "Revogar" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/minhas/conexoes/c1/revogar" && c.metodo === "POST")).toBe(true));
    expect(await screen.findByText("Conexão revogada.")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("confirma uma ação destrutiva digitando o código (botão desligado até os 6 caracteres)", async () => {
    const chamadas = base({
      "GET /minhas/acoes": { acoes: [ACAO] },
      [`POST /minhas/acoes/${ACAO.id}/confirmar`]: { ...ACAO, status: "executada", resultado: { rgm: "50574191", acao: "desfeita" } },
    });
    renderizar(<McpConexoes />);
    const cartao = await screen.findByRole("article", { name: "Ação venda_desfazer_decisao" });
    expect(within(cartao).getByText("Sabrina")).toBeTruthy();
    expect(within(cartao).getByText("Destrutiva")).toBeTruthy();
    fireEvent.click(within(cartao).getByRole("button", { name: "Confirmar…" }));
    const dialogo = await screen.findByRole("dialog");
    const botao = within(dialogo).getByRole("button", { name: "Confirmar e executar" }) as HTMLButtonElement;
    const campo = within(dialogo).getByLabelText("Código de confirmação (6 caracteres)") as HTMLInputElement;
    expect(campo.value).toBe("");
    expect(botao.disabled).toBe(true);
    fireEvent.change(campo, { target: { value: "ab12" } });
    expect(botao.disabled).toBe(true);
    fireEvent.change(campo, { target: { value: "ab12cd" } });
    expect(campo.value).toBe("AB12CD");
    expect(botao.disabled).toBe(false);
    fireEvent.click(botao);
    await waitFor(() => expect(chamadas.some((c) => c.caminho.endsWith("/confirmar"))).toBe(true));
    expect(chamadas.find((c) => c.caminho.endsWith("/confirmar"))?.corpo).toEqual({ codigo: "AB12CD" });
    expect(await screen.findByText("Ação confirmada e executada.")).toBeTruthy();
  });

  it("código errado: o erro do serviço aparece no diálogo, que continua aberto", async () => {
    base({
      "GET /minhas/acoes": { acoes: [ACAO] },
      [`POST /minhas/acoes/${ACAO.id}/confirmar`]: () => {
        throw new ErroMcp(400, "Código de confirmação incorreto.");
      },
    });
    renderizar(<McpConexoes />);
    fireEvent.click(await screen.findByRole("button", { name: "Confirmar…" }));
    const dialogo = await screen.findByRole("dialog");
    fireEvent.change(within(dialogo).getByLabelText("Código de confirmação (6 caracteres)"), { target: { value: "ZZZZZZ" } });
    fireEvent.click(within(dialogo).getByRole("button", { name: "Confirmar e executar" }));
    expect(await within(dialogo).findByText("Código de confirmação incorreto.")).toBeTruthy();
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("ação sensível (sem código) confirma com um clique e cancelar chama /cancelar", async () => {
    const sensivel = { ...ACAO, id: "aaaaaaaa-0000-0000-0000-000000000001", tool: "lead_atualizar_bwipo", risco: "sensivel", precisa_codigo: undefined };
    const chamadas = base({
      "GET /minhas/acoes": { acoes: [sensivel] },
      [`POST /minhas/acoes/${sensivel.id}/confirmar`]: { ...sensivel, status: "executada" },
      [`POST /minhas/acoes/${sensivel.id}/cancelar`]: { ...sensivel, status: "cancelada" },
    });
    renderizar(<McpConexoes />);
    fireEvent.click(await screen.findByRole("button", { name: "Confirmar…" }));
    let dialogo = await screen.findByRole("dialog");
    expect(within(dialogo).queryByRole("textbox")).toBeNull();
    fireEvent.click(within(dialogo).getByRole("button", { name: "Confirmar e executar" }));
    await waitFor(() => expect(chamadas.find((c) => c.caminho.endsWith("/confirmar"))?.corpo).toEqual({}));

    fireEvent.click(await screen.findByRole("button", { name: "Cancelar ação…" }));
    dialogo = await screen.findByRole("dialog");
    fireEvent.click(within(dialogo).getByRole("button", { name: "Cancelar ação" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho.endsWith("/cancelar") && c.metodo === "POST")).toBe(true));
  });

  it("abre direto a ação do link ?acao=<id>, mesmo já finalizada", async () => {
    window.history.replaceState(null, "", `/app/mcp_conexoes?acao=${ACAO.id}`);
    const feita = { ...ACAO, status: "executada" };
    base({ "GET /minhas/acoes": { acoes: [feita] } });
    renderizar(<McpConexoes />);
    const cartao = await screen.findByRole("article", { name: "Ação venda_desfazer_decisao" });
    expect(within(cartao).getByText("Aberta pelo link")).toBeTruthy();
    expect(within(cartao).getByText("Executada")).toBeTruthy();
    expect(Element.prototype.scrollIntoView).toHaveBeenCalled();
  });

  it("erro do serviço aparece com o texto e o botão de tentar de novo", async () => {
    rotas({
      "GET /eu": () => {
        throw new ErroMcp(503, "O painel não respondeu.");
      },
    });
    renderizar(<McpConexoes />);
    expect(await screen.findByText("O painel não respondeu.")).toBeTruthy();
    expect(screen.getByText("MCP indisponível")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Tentar de novo" })).toBeTruthy();
  });

  it("erro numa seção não derruba as outras", async () => {
    base({
      "GET /minhas/conexoes": () => {
        throw new ErroMcp(500, "Erro interno do servidor MCP.");
      },
    });
    renderizar(<McpConexoes />);
    expect(await screen.findByText("Erro interno do servidor MCP.")).toBeTruthy();
    expect(await screen.findByText("Matrículas, vendas, conversão e evasão")).toBeTruthy();
  });
});
