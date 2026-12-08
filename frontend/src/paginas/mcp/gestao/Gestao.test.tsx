import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { McpGestao } from "../../McpGestao";
import { ErroMcp } from "../cliente";
import { renderizar, rotas } from "../testeUtil";

vi.mock("../cliente", async (orig) => ({ ...(await orig<typeof import("../cliente")>()), mcp: vi.fn() }));

const EU = {
  id: 1,
  nome: "Admin",
  perfil: "admin",
  role: "admin",
  acesso: true,
  admin: true,
  pode_automacao: true,
  mcp_url: "https://mcp.exemplo/mcp",
  servico_ativo: true,
};

const PAINEL = {
  numeros: { liberados: 3, conexoes: 5, chamadas_24h: 120, negadas_24h: 2, erros_24h: 1, pendentes: 1, clientes: 2 },
  top_ferramentas: [{ ferramenta: "vendas_resumo", n: 80, ms: 350 }],
  por_plataforma: [{ plataforma: "chatgpt", n: 100 }],
  servico_ativo: true,
};

const USUARIOS = {
  usuarios: [
    {
      id: 5,
      username: "ana",
      role: "viewer",
      categoria: "Comercial",
      perfil_deduzido: "consultor",
      perfil: null,
      liberado: false,
      automacao: false,
      observacao: "",
      equipes: [],
      conexoes_ativas: 0,
    },
    {
      id: 6,
      username: "bia",
      role: "viewer",
      categoria: "Supervisor Comercial",
      perfil_deduzido: "gestao",
      perfil: null,
      liberado: true,
      automacao: false,
      observacao: "",
      equipes: ["Time A"],
      conexoes_ativas: 2,
    },
  ],
};

const PERMISSOES = {
  recursos: { vendas: { rotulo: "Matrículas e vendas", tipo: "pessoal" }, precos: { rotulo: "Cursos e preços", tipo: "catalogo" } },
  perfis: ["admin", "gestao", "consultor"],
  acoes: ["leitura", "escrita"],
  niveis: ["bloqueado", "proprio", "equipe", "total"],
  teto: { admin: "total", gestao: "equipe", consultor: "proprio" },
  matriz: Object.fromEntries(
    ["admin", "gestao", "consultor"].flatMap((p) =>
      ["vendas", "precos"].flatMap((r) =>
        ["leitura", "escrita"].map((a) => [
          `${p}|${r}|${a}`,
          {
            gravado:
              p === "consultor" && r === "vendas" && a === "leitura"
                ? "proprio"
                : p === "gestao" && r === "precos" && a === "leitura"
                  ? "bloqueado"
                  : null,
            padrao: p === "admin" ? "total" : a === "escrita" ? "bloqueado" : r === "precos" ? "total" : p === "gestao" ? "equipe" : "proprio",
          },
        ]),
      ),
    ),
  ),
};

const FUTURO = "2099-01-01T00:00:00+00:00";
const ACAO_PRIV = {
  id: "aaaaaaaa-1111-2222-3333-444444444444",
  tool: "mcp_admin_propor_permissao",
  risco: "privilegio",
  status: "pendente",
  previa: { antes: { acesso: false, user_id: 5 }, depois: { acesso: true, user_id: 5 }, justificativa: "Começou hoje" },
  resultado: null,
  erro: null,
  plataforma: "claude",
  client_id: "cli",
  user_id: 6,
  confirmado_por: null,
  so_admin_confirma: true,
  exige_outro_admin: false,
  criado_em: "2026-12-08T10:00:00+00:00",
  expira_em: FUTURO,
  confirmado_em: null,
  finalizado_em: null,
  args: { tipo: "acesso", user_id: 5, habilitar: true },
  precisa_codigo: true,
};

function base(extra: Record<string, unknown> = {}) {
  return rotas({
    "GET /eu": EU,
    "GET /painel": PAINEL,
    "GET /usuarios": USUARIOS,
    "GET /equipes": { equipes: [{ nome: "Time A", membros: 4 }, { nome: "Time B", membros: 2 }] },
    "GET /permissoes": PERMISSOES,
    ...extra,
  });
}

async function abrirAba(nome: string) {
  fireEvent.click(await screen.findByRole("button", { name: nome }));
}

/** Digita a frase no diálogo e confirma; confere que o botão só liga com CONFIRMAR exato. */
async function confirmarComFrase(botaoNome: string) {
  const campo = (await screen.findByLabelText("Digite CONFIRMAR para continuar")) as HTMLInputElement;
  const dialogo = campo.closest('[role="dialog"]') as HTMLElement;
  const botao = within(dialogo).getByRole("button", { name: botaoNome }) as HTMLButtonElement;
  expect(campo.value).toBe(""); // nunca vem preenchido
  expect(botao.disabled).toBe(true);
  fireEvent.change(campo, { target: { value: "confirmar" } });
  expect(botao.disabled).toBe(true);
  fireEvent.change(campo, { target: { value: "CONFIRMAR" } });
  expect(botao.disabled).toBe(false);
  fireEvent.click(botao);
  return dialogo;
}

beforeEach(() => {
  window.history.replaceState(null, "", "/app/mcp_gestao");
  Element.prototype.scrollIntoView = vi.fn();
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("Gerenciamento MCP", () => {
  it("abre no Dashboard com os números", async () => {
    base();
    renderizar(<McpGestao />);
    expect(screen.getByText("Abrindo o gerenciamento…")).toBeTruthy();
    const liberados = await screen.findByRole("group", { name: "Usuários liberados" });
    expect(within(liberados).getByText("3")).toBeTruthy();
    expect(screen.getByText("vendas_resumo")).toBeTruthy();
    expect(screen.getAllByRole("button").some((b) => b.textContent?.includes("Monitoramento e saúde"))).toBe(true);
  });

  it("quem não é admin vê o aviso e nenhuma aba", async () => {
    base({ "GET /eu": { ...EU, admin: false, role: "viewer" } });
    renderizar(<McpGestao />);
    expect(await screen.findByText("O Gerenciamento MCP é só para administradores do painel.")).toBeTruthy();
    expect(screen.queryByRole("navigation", { name: "Abas do gerenciamento MCP" })).toBeNull();
  });

  it("erro do serviço aparece com o texto dele", async () => {
    rotas({
      "GET /eu": () => {
        throw new ErroMcp(404, "O MCP externo está desligado.");
      },
    });
    renderizar(<McpGestao />);
    expect(await screen.findByText("O MCP externo está desligado.")).toBeTruthy();
  });

  it("erro numa aba aparece na aba", async () => {
    base({
      "GET /painel": () => {
        throw new ErroMcp(503, "Não consegui ler o banco do MCP.");
      },
    });
    renderizar(<McpGestao />);
    expect(await screen.findByText("Não consegui ler o banco do MCP.")).toBeTruthy();
  });
});

describe("Usuários e acessos", () => {
  it("liberar exige digitar CONFIRMAR (botão desligado até lá) e manda a frase digitada", async () => {
    const chamadas = base({ "PUT /usuarios/5/acesso": { ok: true } });
    renderizar(<McpGestao />);
    await abrirAba("Usuários e acessos");
    fireEvent.click(await screen.findByRole("button", { name: "Editar ana" }));
    const janela = await screen.findByRole("dialog", { name: "Acesso de ana" });
    fireEvent.click(within(janela).getByLabelText("Liberado para conectar clientes externos"));
    fireEvent.click(within(janela).getByRole("button", { name: "Salvar acesso" }));
    await confirmarComFrase("Salvar acesso");
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/usuarios/5/acesso")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/usuarios/5/acesso")?.corpo).toEqual({
      enabled: true,
      perfil: null,
      automacao: false,
      observacao: "",
      confirmacao: "CONFIRMAR",
    });
    expect(await screen.findByText("Acesso salvo.")).toBeTruthy();
  });

  it("bloquear (não amplia) vai direto, sem frase", async () => {
    const chamadas = base({ "PUT /usuarios/6/acesso": { ok: true } });
    renderizar(<McpGestao />);
    await abrirAba("Usuários e acessos");
    fireEvent.click(await screen.findByRole("button", { name: "Editar bia" }));
    const janela = await screen.findByRole("dialog", { name: "Acesso de bia" });
    fireEvent.click(within(janela).getByLabelText("Liberado para conectar clientes externos"));
    fireEvent.click(within(janela).getByRole("button", { name: "Salvar acesso" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/usuarios/6/acesso")).toBe(true));
    expect(chamadas.find((c) => c.caminho === "/usuarios/6/acesso")?.corpo).toMatchObject({ enabled: false, confirmacao: undefined });
    expect(screen.queryByLabelText("Digite CONFIRMAR para continuar")).toBeNull();
  });

  it("equipe nova pede a frase; revogar conexões pede só a confirmação simples", async () => {
    const chamadas = base({ "PUT /usuarios/6/equipes": { ok: true }, "POST /usuarios/6/revogar-tudo": { ok: true, revogadas: 2 } });
    renderizar(<McpGestao />);
    await abrirAba("Usuários e acessos");
    fireEvent.click(await screen.findByRole("button", { name: "Revogar conexões de bia" }));
    const dialogo = await screen.findByRole("dialog");
    expect(within(dialogo).queryByRole("textbox")).toBeNull();
    fireEvent.click(within(dialogo).getByRole("button", { name: "Revogar todas" }));
    expect(await screen.findByText("2 conexão(ões) revogada(s).")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Editar bia" }));
    const janela = await screen.findByRole("dialog", { name: "Acesso de bia" });
    fireEvent.click(await within(janela).findByLabelText("Time B"));
    fireEvent.click(within(janela).getByRole("button", { name: "Salvar equipes" }));
    await confirmarComFrase("Salvar equipes");
    await waitFor(() => expect(chamadas.find((c) => c.caminho === "/usuarios/6/equipes")?.corpo).toEqual({ equipes: ["Time A", "Time B"], confirmacao: "CONFIRMAR" }));
  });
});

describe("Permissões por perfil", () => {
  it("mostra gravado e padrão; reduzir vai direto e ampliar pede a frase", async () => {
    const chamadas = base({ "PUT /permissoes/perfil": { ok: true } });
    renderizar(<McpGestao />);
    await abrirAba("Permissões por perfil");
    const gravado = (await screen.findByLabelText("Matrículas e vendas — Consultor — Leitura")) as HTMLSelectElement;
    expect(gravado.value).toBe("proprio");
    const padrao = screen.getByLabelText("Matrículas e vendas — Gestão — Leitura") as HTMLSelectElement;
    expect(padrao.value).toBe("");
    expect(within(padrao).getByRole("option", { name: "Padrão (Equipe)" })).toBeTruthy();

    fireEvent.change(gravado, { target: { value: "bloqueado" } });
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PUT")).toHaveLength(1));
    expect(chamadas.find((c) => c.metodo === "PUT")?.corpo).toEqual({
      perfil: "consultor",
      recurso: "vendas",
      acao: "leitura",
      nivel: "bloqueado",
      confirmacao: undefined,
    });

    fireEvent.change(padrao, { target: { value: "total" } });
    await confirmarComFrase("Salvar");
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "PUT")).toHaveLength(2));
    expect(chamadas.filter((c) => c.metodo === "PUT")[1].corpo).toMatchObject({ perfil: "gestao", nivel: "total", confirmacao: "CONFIRMAR" });
  });

  it("voltar ao padrão, quando o padrão é maior que o gravado, também pede a frase", async () => {
    const chamadas = base({ "PUT /permissoes/perfil": { ok: true } });
    renderizar(<McpGestao />);
    await abrirAba("Permissões por perfil");
    const celula = (await screen.findByLabelText("Cursos e preços — Gestão — Leitura")) as HTMLSelectElement;
    expect(celula.value).toBe("bloqueado");
    fireEvent.change(celula, { target: { value: "" } });
    await confirmarComFrase("Salvar");
    await waitFor(() =>
      expect(chamadas.find((c) => c.metodo === "PUT")?.corpo).toEqual({ perfil: "gestao", recurso: "precos", acao: "leitura", nivel: null, confirmacao: "CONFIRMAR" }),
    );
  });

  it("se o serviço pedir a frase num envio direto, abre a confirmação reforçada", async () => {
    let n = 0;
    base({
      "PUT /permissoes/perfil": () => {
        n += 1;
        if (n === 1) throw new ErroMcp(400, "Confirmação reforçada: digite CONFIRMAR.");
        return { ok: true };
      },
    });
    renderizar(<McpGestao />);
    await abrirAba("Permissões por perfil");
    fireEvent.change(await screen.findByLabelText("Matrículas e vendas — Consultor — Leitura"), { target: { value: "bloqueado" } });
    await confirmarComFrase("Salvar");
    expect(await screen.findByText("Permissão salva.")).toBeTruthy();
    expect(n).toBe(2);
  });

  it("importar do Assistente IA: mostra a sugestão e aplica só com CONFIRMAR", async () => {
    const sugestao = {
      perfil: [{ perfil: "gestao", recurso: "vendas", acao: "leitura", nivel: "equipe" }],
      usuario: [],
      equipes: [{ user_id: 6, equipe: "Time A" }],
    };
    const chamadas = base({
      "POST /importar-assistente": (c: { corpo: { aplicar: boolean } }) => ({ sugestao, aplicado: c.corpo.aplicar }),
    });
    renderizar(<McpGestao />);
    await abrirAba("Permissões por perfil");
    fireEvent.click(await screen.findByRole("button", { name: "Ver sugestão" }));
    const tabela = await screen.findByRole("table", { name: "Sugestão por perfil" });
    expect(within(tabela).getByText("Matrículas e vendas")).toBeTruthy();
    expect(chamadas.find((c) => c.caminho === "/importar-assistente")?.corpo).toEqual({ aplicar: false });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar sugestão…" }));
    await confirmarComFrase("Aplicar sugestão");
    await waitFor(() => expect(chamadas.filter((c) => c.caminho === "/importar-assistente")).toHaveLength(2));
    expect(chamadas.filter((c) => c.caminho === "/importar-assistente")[1].corpo).toEqual({ aplicar: true, confirmacao: "CONFIRMAR" });
  });
});

describe("Permissões individuais", () => {
  it("negar ferramenta vai direto; voltar a seguir o perfil pede a frase", async () => {
    const chamadas = base({
      "GET /permissoes/usuario/5": {
        usuario: { id: 5, nome: "ana", perfil: "consultor", equipes_que_gerencia: [] },
        recursos: { vendas: { rotulo: "Matrículas e vendas", leitura: "proprio", escrita: "bloqueado" } },
        ferramentas: [{ nome: "vendas_resumo", titulo: "Resumo de vendas", acao: "leitura", risco: "consulta", liberada: true, motivo: null }],
        conexao: null,
        personalizado: { "vendas|leitura": "proprio" },
        ferramentas_personalizadas: {},
      },
      "PUT /ferramentas/usuario": { ok: true },
      "PUT /permissoes/usuario": { ok: true },
    });
    renderizar(<McpGestao />);
    await abrirAba("Permissões individuais");
    fireEvent.change(await screen.findByLabelText("Usuário"), { target: { value: "5" } });
    fireEvent.change(await screen.findByLabelText("Acesso a vendas_resumo para ana"), { target: { value: "negar" } });
    await waitFor(() =>
      expect(chamadas.find((c) => c.caminho === "/ferramentas/usuario")?.corpo).toEqual({ user_id: 5, tool: "vendas_resumo", allowed: false, confirmacao: undefined }),
    );
    fireEvent.change(screen.getByLabelText("Matrículas e vendas (leitura) para ana"), { target: { value: "" } });
    await confirmarComFrase("Salvar");
    await waitFor(() =>
      expect(chamadas.find((c) => c.caminho === "/permissoes/usuario")?.corpo).toEqual({
        user_id: 5,
        recurso: "vendas",
        acao: "leitura",
        nivel: null,
        confirmacao: "CONFIRMAR",
      }),
    );
  });
});

describe("Catálogo de ferramentas", () => {
  const ferr = (nome: string, acao: string, ligada: boolean) => ({
    nome,
    titulo: nome,
    descricao: "",
    recurso: "vendas",
    acao,
    risco: acao === "escrita" ? "sensivel" : "consulta",
    origem: "painel",
    fonte: "Dashboard Comercial Bwipo",
    nivel_minimo: "proprio",
    so_admin: false,
    precisa_contato: false,
    confirmacao: acao === "escrita",
    padrao_ligada: acao !== "escrita",
    ligada,
    exigir_confirmacao: false,
    parametros: {},
  });

  it("ligar escrita pede a frase; desligar leitura vai direto", async () => {
    const chamadas = base({
      "GET /ferramentas": { ferramentas: [ferr("vendas_resumo", "leitura", true), ferr("lead_atualizar_bwipo", "escrita", false)] },
      "PUT /ferramentas/vendas_resumo": { ok: true },
      "PUT /ferramentas/lead_atualizar_bwipo": { ok: true },
    });
    renderizar(<McpGestao />);
    await abrirAba("Catálogo de ferramentas");
    expect(await screen.findByText("Sensível")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Ligada: vendas_resumo"));
    await waitFor(() =>
      expect(chamadas.find((c) => c.caminho === "/ferramentas/vendas_resumo")?.corpo).toEqual({ enabled: false, exigir_confirmacao: false, confirmacao: undefined }),
    );
    fireEvent.click(screen.getByLabelText("Ligada: lead_atualizar_bwipo"));
    await confirmarComFrase("Ligar");
    await waitFor(() =>
      expect(chamadas.find((c) => c.caminho === "/ferramentas/lead_atualizar_bwipo")?.corpo).toEqual({
        enabled: true,
        exigir_confirmacao: false,
        confirmacao: "CONFIRMAR",
      }),
    );
  });
});

describe("Ações e confirmações", () => {
  it("abre direto pela ?acao=<id> e confirma um privilégio com o código", async () => {
    window.history.replaceState(null, "", `/app/mcp_gestao?acao=${ACAO_PRIV.id}`);
    const chamadas = base({
      "GET /acoes": { acoes: [ACAO_PRIV] },
      [`POST /acoes/${ACAO_PRIV.id}/confirmar`]: { ...ACAO_PRIV, status: "executada", resultado: { aplicado: true } },
    });
    renderizar(<McpGestao />);
    const cartao = await screen.findByRole("article", { name: "Ação mcp_admin_propor_permissao" });
    expect(within(cartao).getByText("Aberta pelo link")).toBeTruthy();
    expect(within(cartao).getByText("Privilégio")).toBeTruthy();
    expect(within(cartao).getByText("Começou hoje")).toBeTruthy();
    expect(await within(cartao).findByText("bia (#6)")).toBeTruthy();
    expect(chamadas.find((c) => c.caminho.startsWith("/acoes"))?.caminho).toBe("/acoes"); // link abre com "Todas"
    fireEvent.click(within(cartao).getByRole("button", { name: "Confirmar…" }));
    const dialogo = await screen.findByRole("dialog");
    const botao = within(dialogo).getByRole("button", { name: "Confirmar e executar" }) as HTMLButtonElement;
    expect(botao.disabled).toBe(true);
    fireEvent.change(within(dialogo).getByLabelText("Código de confirmação (6 caracteres)"), { target: { value: "f00baa" } });
    fireEvent.click(botao);
    await waitFor(() => expect(chamadas.find((c) => c.caminho.endsWith("/confirmar"))?.corpo).toEqual({ codigo: "F00BAA" }));
    expect(await screen.findByText("Ação confirmada e executada.")).toBeTruthy();
  });

  it("mudança para o próprio admin: pede outro admin; ação comum: quem confirma é o solicitante", async () => {
    base({
      "GET /acoes": {
        acoes: [
          { ...ACAO_PRIV, user_id: 1, exige_outro_admin: true },
          { ...ACAO_PRIV, id: "bbbbbbbb-0000-0000-0000-000000000000", tool: "lead_atualizar_bwipo", risco: "sensivel", so_admin_confirma: false },
        ],
      },
    });
    renderizar(<McpGestao />);
    await abrirAba("Ações e confirmações");
    const proprio = await screen.findByRole("article", { name: "Ação mcp_admin_propor_permissao" });
    expect(within(proprio).getByText("A mudança é para você: outro administrador precisa confirmar.")).toBeTruthy();
    expect(within(proprio).queryByRole("button", { name: "Confirmar…" })).toBeNull();
    const comum = screen.getByRole("article", { name: "Ação lead_atualizar_bwipo" });
    expect(within(comum).getByText("Quem confirma é o próprio solicitante, em Minhas conexões MCP.")).toBeTruthy();
    expect(within(comum).queryByRole("button", { name: "Confirmar…" })).toBeNull();
    expect(within(comum).queryByRole("button", { name: "Cancelar ação…" })).toBeNull();
  });
});

describe("Sessões e credenciais", () => {
  it("cria a credencial com CONFIRMAR e mostra o segredo UMA vez, com copiar", async () => {
    const escrever = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText: escrever }, configurable: true });
    const chamadas = base({
      "GET /sessoes": { sessoes: [] },
      "GET /credenciais": { credenciais: [], pode_criar: true },
      "GET /ferramentas": {
        ferramentas: [{ nome: "sync_status", titulo: "Sync", descricao: "", recurso: "automacoes", acao: "leitura", risco: "consulta", ligada: true }],
      },
      "POST /credenciais": { id: "cred-1", credencial: "mcpn8n_SEGREDO123456", expira_em: FUTURO, aviso: "Copie agora: a credencial não aparece de novo." },
    });
    renderizar(<McpGestao />);
    await abrirAba("Sessões e credenciais");
    expect(await screen.findByText("Nenhuma conexão ativa.")).toBeTruthy();
    const criar = (await screen.findByRole("button", { name: "Criar credencial…" })) as HTMLButtonElement;
    expect(criar.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Nome (para reconhecer depois)"), { target: { value: "n8n relatório" } });
    fireEvent.click(await screen.findByLabelText("sync_status"));
    fireEvent.change(screen.getByLabelText("IPs ou faixas permitidos (opcional, um por linha)"), { target: { value: "203.0.113.10\n198.51.100.0/24" } });
    expect(criar.disabled).toBe(false);
    fireEvent.click(criar);
    await confirmarComFrase("Criar credencial");
    await waitFor(() =>
      expect(chamadas.find((c) => c.caminho === "/credenciais" && c.metodo === "POST")?.corpo).toEqual({
        nome: "n8n relatório",
        ferramentas: ["sync_status"],
        ips: ["203.0.113.10", "198.51.100.0/24"],
        dias: 90,
        confirmacao: "CONFIRMAR",
      }),
    );
    const caixa = await screen.findByRole("alert", { name: "Credencial criada" });
    expect(within(caixa).getByText("Copie agora: a credencial não aparece de novo.")).toBeTruthy();
    expect((within(caixa).getByLabelText("Credencial") as HTMLInputElement).value).toBe("mcpn8n_SEGREDO123456");
    fireEvent.click(within(caixa).getByRole("button", { name: "Copiar credencial" }));
    await waitFor(() => expect(escrever).toHaveBeenCalledWith("mcpn8n_SEGREDO123456"));
    fireEvent.click(within(caixa).getByRole("button", { name: "Já copiei, esconder" }));
    expect(screen.queryByDisplayValue("mcpn8n_SEGREDO123456")).toBeNull();
    expect(document.body.textContent).not.toContain("mcpn8n_SEGREDO123456");
  });

  it("sem permissão de automação não mostra o formulário", async () => {
    base({ "GET /sessoes": { sessoes: [] }, "GET /credenciais": { credenciais: [], pode_criar: false }, "GET /ferramentas": { ferramentas: [] } });
    renderizar(<McpGestao />);
    await abrirAba("Sessões e credenciais");
    expect(await screen.findByText(/Só um ADMIN da equipe de TI/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Criar credencial…" })).toBeNull();
  });

  it("revoga uma sessão", async () => {
    const chamadas = base({
      "GET /sessoes": {
        sessoes: [
          {
            id: "s1",
            user_id: 6,
            client_id: "c",
            cliente: "Claude",
            plataforma: "claude",
            tipo: "oauth",
            escopos: ["painel.leitura"],
            criado_em: null,
            ultimo_uso_em: null,
            ultimo_ip: "10.0.0.1",
            expira_em: FUTURO,
            revogada_em: null,
            motivo_revogacao: null,
          },
        ],
      },
      "GET /credenciais": { credenciais: [], pode_criar: false },
      "GET /ferramentas": { ferramentas: [] },
      "POST /sessoes/s1/revogar": { ok: true },
    });
    renderizar(<McpGestao />);
    await abrirAba("Sessões e credenciais");
    fireEvent.click(await screen.findByRole("button", { name: "Revogar sessão s1" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Revogar" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/sessoes/s1/revogar" && c.metodo === "POST")).toBe(true));
    expect(chamadas.some((c) => c.caminho === "/sessoes?ativas=true")).toBe(true);
  });
});

describe("Privacidade, conhecimento, clientes, auditoria e saúde", () => {
  it("apagar regra de privacidade manda a frase digitada na query", async () => {
    const chamadas = base({
      "GET /privacidade": {
        regras: [{ id: 7, alvo: "plataforma:chatgpt", categoria: "telefone", modo: "completo", updated_at: null }],
        categorias: { telefone: "Telefone", documento: "CPF, RG e documentos" },
        padrao: { telefone: "mascarado", documento: "mascarado" },
        teto: { documento: "mascarado" },
        modos: ["completo", "mascarado", "bloqueado"],
        fixo: "Senhas, tokens, chaves e credenciais nunca saem, em nenhuma configuração.",
      },
      "GET /clientes": { clientes: [], regras: [], plataformas: { chatgpt: "ChatGPT" } },
      "DELETE /privacidade/7": { ok: true },
    });
    renderizar(<McpGestao />);
    await abrirAba("Privacidade e mascaramento");
    const doc = (await screen.findByLabelText("CPF, RG e documentos para todos")) as HTMLSelectElement;
    expect((within(doc).getByRole("option", { name: "Completo" }) as HTMLOptionElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Apagar regra de privacidade 7" }));
    await confirmarComFrase("Apagar regra");
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "DELETE" && c.caminho === "/privacidade/7?confirmacao=CONFIRMAR")).toBe(true));
  });

  it("base de conhecimento: restringe direto e testa a busca", async () => {
    const chamadas = base({
      "GET /conhecimento": { regras: [], disponivel: true },
      "POST /conhecimento": { ok: true },
      "POST /conhecimento/testar": {
        resultados: [{ doc_id: 3, titulo: "Política de bolsas", categoria: "Comercial", versao: 2, atualizado_em: "2026-12-01", trecho: "Bolsa de 30%…" }],
      },
    });
    renderizar(<McpGestao />);
    await abrirAba("Base de conhecimento");
    fireEvent.change(await screen.findByLabelText("Nome da categoria"), { target: { value: "RH" } });
    fireEvent.click(screen.getByRole("button", { name: "Tirar do MCP" }));
    await waitFor(() => expect(chamadas.find((c) => c.caminho === "/conhecimento" && c.metodo === "POST")?.corpo).toEqual({ tipo: "categoria", valor: "RH" }));
    fireEvent.change(screen.getByLabelText("Pergunta"), { target: { value: "bolsa" } });
    fireEvent.click(screen.getByRole("button", { name: "Testar" }));
    expect(await screen.findByText("Política de bolsas")).toBeTruthy();
  });

  it("bloquear cliente pede só confirmação; desbloquear pede a frase", async () => {
    const cli = (id: string, status: string) => ({
      client_id: id,
      tipo: "dcr",
      nome: id,
      redirect_uris: [],
      plataforma: "chatgpt",
      status,
      created_at: null,
      last_used_at: null,
    });
    const chamadas = base({
      "GET /clientes": { clientes: [cli("app-a", "ativo"), cli("app-b", "bloqueado")], regras: [], plataformas: { chatgpt: "ChatGPT", outro: "Outro cliente" } },
      "PATCH /clientes/app-a": { ok: true, conexoes_revogadas: 3 },
      "PATCH /clientes/app-b": { ok: true, conexoes_revogadas: 0 },
    });
    renderizar(<McpGestao />);
    await abrirAba("Conexões externas");
    fireEvent.click(await screen.findByRole("button", { name: "Bloquear app-a" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Bloquear" }));
    expect(await screen.findByText("Cliente bloqueado. 3 conexão(ões) revogada(s).")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Desbloquear app-b" }));
    await confirmarComFrase("Desbloquear");
    await waitFor(() => expect(chamadas.find((c) => c.caminho === "/clientes/app-b")?.corpo).toEqual({ status: "ativo", confirmacao: "CONFIRMAR" }));
  });

  it("auditoria filtra e pagina", async () => {
    const registro = (id: number) => ({ id, ts: "2026-12-08T10:00:00+00:00", evento: "ferramenta", user_id: 6, ator_id: null, status: "ok", ferramenta: "vendas_resumo" });
    const chamadas = base({ "GET /auditoria": (c: { caminho: string }) => ({ registros: Array.from({ length: c.caminho.includes("pagina=2") ? 3 : 100 }, (_, i) => registro(i)), pagina: 1 }) });
    renderizar(<McpGestao />);
    await abrirAba("Auditoria");
    await screen.findByRole("table", { name: "Registros de auditoria" });
    fireEvent.click(screen.getByRole("button", { name: "Próxima" }));
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/auditoria?pagina=2")).toBe(true));
    await waitFor(() => expect((screen.getByRole("button", { name: "Próxima" }) as HTMLButtonElement).disabled).toBe(true));
    fireEvent.change(screen.getByLabelText("Evento"), { target: { value: "login" } });
    await waitFor(() => expect(chamadas.some((c) => c.caminho === "/auditoria?evento=login&pagina=1")).toBe(true));
  });

  it("desligamento emergencial exige CONFIRMAR", async () => {
    const chamadas = base({
      "GET /saude": {
        configuracao_faltando: [],
        servico_flag: true,
        servico_ativo: true,
        banco: "ok",
        redis: "ok",
        emergencia: false,
        painel: "ok",
        conhecimento: "configurado",
        latencia_24h: { chamadas: 10, p50: 120, p95: 800 },
      },
      "POST /emergencia": { ok: true, servico_ativo: false },
    });
    renderizar(<McpGestao />);
    await abrirAba("Monitoramento e saúde");
    fireEvent.click(await screen.findByRole("button", { name: "Desligar o acesso externo…" }));
    await confirmarComFrase("Desligar agora");
    await waitFor(() => expect(chamadas.find((c) => c.caminho === "/emergencia")?.corpo).toEqual({ ativo: false, confirmacao: "CONFIRMAR" }));
    expect(await screen.findByText("Acesso externo desligado.")).toBeTruthy();
  });
});
