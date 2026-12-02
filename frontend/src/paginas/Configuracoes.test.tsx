import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { navegador } from "../api";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const CICLOS = [
  { id: 1, nivel: "Graduação", nome: "2026.1", dt_inicio: "2026-02-01", dt_fim: "2026-06-30" },
  { id: 2, nivel: "Graduação", nome: "2025.2", dt_inicio: "2025-08-01", dt_fim: "2025-12-20" },
  { id: 3, nivel: "Pós-Graduação", nome: "Pós 2026.1", dt_inicio: "2026-01-10", dt_fim: "2026-07-10" },
];
const TURMAS = [
  { id: 7, nivel: "Graduação", nome: "Fevereiro 2026", dt_inicio: "2026-02-02", dt_fim: "2026-03-01", ano: 2026 },
  { id: 8, nivel: "Pós-Graduação", nome: "Janeiro 2026", dt_inicio: "2026-01-05", dt_fim: "2026-02-01", ano: 2026 },
];
// Ordem das caixas na tela: Geral (dashboard, search, avisos), Comercial (dist_consultor,
// minha_performance, repasse), Sistema (logs) e o que não está em grupo nenhum ("Outras").
const TODAS = ["dashboard", "search", "avisos", "logs", "minha_performance", "repasse", "dist_consultor", "outra_nova"];
const NA_TELA = ["dashboard", "search", "avisos", "dist_consultor", "minha_performance", "repasse", "logs", "outra_nova"];
const USUARIOS = {
  users: [
    { id: 1, username: "ana", role: "admin", kommo_user_id: 11, email_cruzeiro: "ana@cruzeirodosul.edu.br", categoria: null, created_at: "01/10/2026 10:00", pages: [] },
    {
      id: 5, username: "bia", role: "viewer", kommo_user_id: null, email_cruzeiro: null, categoria: "Comercial", created_at: "02/10/2026 11:00",
      pages: ["dashboard", "search", "avisos", "logs", "legado"],
    },
    { id: 6, username: "caio", role: "editor", kommo_user_id: 33, email_cruzeiro: "caio@x.com", categoria: null, created_at: null, pages: [] },
  ],
  all_pages: TODAS,
};
const REGRAS = {
  rules: [
    {
      id: 10, name: "Sumiu 7 dias", description: "d", audience: "risco", trigger_type: "inatividade", trigger_days: 7, channel: "email",
      escalation_channel: "whatsapp", escalation_after_days: 3, message_template: "Oi {{nome}}", cooldown_days: 3, max_per_week: 2, priority: 1, enabled: true,
    },
    {
      id: 11, name: "Calouro", description: "", audience: "calouros", trigger_type: "primeiro_acesso", trigger_days: 1, channel: "whatsapp",
      escalation_channel: null, escalation_after_days: null, message_template: "Bem-vindo", cooldown_days: 2, max_per_week: 1, priority: 0, enabled: false,
    },
  ],
};

let confirmar: MockInstance<(mensagem?: string) => boolean>;
let irPara: MockInstance<(url: string) => void>;

beforeEach(() => {
  confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
  irPara = vi.spyOn(navegador, "irPara").mockImplementation(() => {});
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "config",
    (c) => {
      const mutou = resposta(c);
      if (mutou) return mutou;
      if (c.metodo === "GET") {
        if (c.url === "/api/ciclos") return json(CICLOS);
        if (c.url === "/api/turmas") return json(TURMAS);
        if (c.url === "/api/users") return json(USUARIOS);
        if (c.url === "/api/comm/rules") return json(REGRAS);
      }
      return undefined;
    },
    admin,
    paginas,
  );
}

const gets = (ch: Chamada[], url: string) => ch.filter((c) => c.url === url && c.metodo === "GET").length;
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const ultima = (ch: Chamada[]) => {
  const e = escritas(ch);
  return e[e.length - 1];
};

async function irParaUsuarios() {
  const ch = abrir((c) => (c.metodo !== "GET" ? json({ ok: true }) : undefined));
  fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
  await screen.findByText("bia");
  return ch;
}

describe("Configurações: Ciclos e Turmas", () => {
  it("ao abrir lê só ciclos e turmas, uma vez cada, e mostra a graduação por data", async () => {
    const ch = abrir();
    expect(await screen.findByDisplayValue("2025.2")).toBeTruthy();
    expect(gets(ch, "/api/ciclos")).toBe(1);
    expect(gets(ch, "/api/turmas")).toBe(1);
    expect(gets(ch, "/api/users")).toBe(0);
    expect(gets(ch, "/api/comm/rules")).toBe(0);
    const nomes = screen.getAllByLabelText("Nome do ciclo").map((e) => (e as HTMLInputElement).value);
    expect(nomes).toEqual(["2025.2", "2026.1"]);
    // A pós só aparece na outra aba do nível.
    expect(screen.queryByDisplayValue("Pós 2026.1")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Pós-Graduação" }));
    expect(screen.getByDisplayValue("Pós 2026.1")).toBeTruthy();
    expect(gets(ch, "/api/ciclos")).toBe(1);
  });

  it("clicar nas abas relê só a aba clicada", async () => {
    const ch = abrir();
    await screen.findByDisplayValue("2025.2");
    fireEvent.click(screen.getByRole("button", { name: "Turmas" }));
    await screen.findByDisplayValue("Fevereiro 2026");
    expect(gets(ch, "/api/turmas")).toBe(2);
    expect(gets(ch, "/api/ciclos")).toBe(1);
    fireEvent.click(screen.getByRole("button", { name: "Ciclos" }));
    await waitFor(() => expect(gets(ch, "/api/ciclos")).toBe(2));
    expect(gets(ch, "/api/turmas")).toBe(2);
  });

  it("Salvar manda o corpo da antiga (nível da aba, nome sem espaços) e relê", async () => {
    const ch = abrir((c) => (c.metodo === "PUT" ? json({ ok: true }) : undefined));
    const campo = (await screen.findAllByLabelText("Nome do ciclo"))[0];
    fireEvent.change(campo, { target: { value: "  2025.2 B  " } });
    const linha = within(campo.closest("tr") as HTMLElement);
    fireEvent.change(linha.getByLabelText("Fim"), { target: { value: "2025-12-31" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar 2025.2" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const e = ultima(ch);
    expect(e.url).toBe("/api/ciclos/2");
    expect(e.metodo).toBe("PUT");
    expect(JSON.parse(e.corpo!)).toEqual({ nivel: "Graduação", nome: "2025.2 B", dt_inicio: "2025-08-01", dt_fim: "2025-12-31" });
    expect(confirmar).not.toHaveBeenCalled();
    await waitFor(() => expect(gets(ch, "/api/ciclos")).toBe(2));
  });

  it("excluir pede confirmação; cancelar não chama a API", async () => {
    const ch = abrir((c) => (c.metodo === "DELETE" ? json({ ok: true }) : undefined));
    await screen.findByDisplayValue("2025.2");
    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Excluir 2025.2" }));
    expect(confirmar).toHaveBeenCalledWith("Excluir este ciclo?");
    expect(escritas(ch)).toHaveLength(0);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Excluir 2025.2" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).url).toBe("/api/ciclos/2");
    expect(ultima(ch).metodo).toBe("DELETE");
    await waitFor(() => expect(gets(ch, "/api/ciclos")).toBe(2));
  });

  it("Gerar ciclos padrão manda o ano e mostra o resultado no aviso", async () => {
    const ch = abrir((c) => (c.url === "/api/ciclos/seed" ? json({ ok: true, created: 4, ano: 2027 }) : undefined));
    await screen.findByDisplayValue("2025.2");
    fireEvent.change(screen.getByLabelText("Ano dos padrões"), { target: { value: "2027" } });
    fireEvent.click(screen.getByRole("button", { name: "Gerar ciclos padrão" }));
    expect(await screen.findByText("Ciclos gerados: 4 novos para 2027")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/ciclos/seed");
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ ano: 2027 });
    await waitFor(() => expect(gets(ch, "/api/ciclos")).toBe(2));
  });

  it("ano vazio no gerar cai em 2026", async () => {
    const ch = abrir((c) => (c.url === "/api/ciclos/seed" ? json({ created: 0, ano: 2026 }) : undefined));
    await screen.findByDisplayValue("2025.2");
    fireEvent.change(screen.getByLabelText("Ano dos padrões"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Gerar ciclos padrão" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ ano: 2026 });
  });

  it("adicionar ciclo: campo vazio não chama a API; completo manda o corpo e limpa os campos", async () => {
    const ch = abrir((c) => (c.metodo === "POST" ? json({ ok: true, id: 9 }) : undefined));
    await screen.findByDisplayValue("2025.2");
    fireEvent.click(screen.getAllByRole("button", { name: "Salvar" })[0]);
    expect(await screen.findByText("Preencha todos os campos")).toBeTruthy();
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.change(screen.getByPlaceholderText("Ex: 2026.1"), { target: { value: " 2026.2 " } });
    const datas = document.querySelectorAll('section[aria-label="Adicionar ciclo manual"] input[type="date"]');
    fireEvent.change(datas[0], { target: { value: "2026-08-01" } });
    fireEvent.change(datas[1], { target: { value: "2026-12-15" } });
    fireEvent.change(within(screen.getByRole("region", { name: "Adicionar ciclo manual" })).getByRole("combobox"), { target: { value: "Pós-Graduação" } });
    fireEvent.click(screen.getAllByRole("button", { name: "Salvar" })[0]);
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).url).toBe("/api/ciclos");
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ nivel: "Pós-Graduação", nome: "2026.2", dt_inicio: "2026-08-01", dt_fim: "2026-12-15" });
    await waitFor(() => expect((screen.getByPlaceholderText("Ex: 2026.1") as HTMLInputElement).value).toBe(""));
  });

  it("turma: salvar leva o ano do início; adicionar leva o ano do campo; gerar e excluir usam o texto de turma", async () => {
    const ch = abrir((c) => {
      if (c.url === "/api/turmas/seed") return json({ created: 2, ano: 2026 });
      return c.metodo !== "GET" ? json({ ok: true }) : undefined;
    });
    await screen.findByDisplayValue("2025.2");
    fireEvent.click(screen.getByRole("button", { name: "Turmas" }));
    await screen.findByDisplayValue("Fevereiro 2026");
    const linhaTurma = within(screen.getByDisplayValue("Fevereiro 2026").closest("tr") as HTMLElement);
    fireEvent.change(linhaTurma.getByLabelText("Início"), { target: { value: "2027-02-01" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar Fevereiro 2026" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).url).toBe("/api/turmas/7");
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ nivel: "Graduação", nome: "Fevereiro 2026", dt_inicio: "2027-02-01", dt_fim: "2026-03-01", ano: 2027 });

    fireEvent.click(screen.getByRole("button", { name: "Gerar turmas padrão" }));
    expect(await screen.findByText("Turmas geradas: 2 novas para 2026")).toBeTruthy();

    fireEvent.change(screen.getByPlaceholderText("Ex: Fevereiro 2026"), { target: { value: "Agosto 2026" } });
    const datas = document.querySelectorAll('section[aria-label="Adicionar turma manual"] input[type="date"]');
    fireEvent.change(datas[0], { target: { value: "2026-08-03" } });
    fireEvent.change(datas[1], { target: { value: "2026-09-01" } });
    fireEvent.change(screen.getByLabelText("Ano da nova turma"), { target: { value: "2026" } });
    fireEvent.click(screen.getAllByRole("button", { name: "Salvar" })[0]);
    await waitFor(() => expect(escritas(ch).filter((e) => e.metodo === "POST" && e.url === "/api/turmas")).toHaveLength(1));
    const novo = escritas(ch).find((e) => e.url === "/api/turmas" && e.metodo === "POST")!;
    expect(JSON.parse(novo.corpo!)).toEqual({ nivel: "Graduação", nome: "Agosto 2026", dt_inicio: "2026-08-03", dt_fim: "2026-09-01", ano: 2026 });

    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Excluir Fevereiro 2026" }));
    expect(confirmar).toHaveBeenCalledWith("Excluir esta turma?");
    expect(escritas(ch).some((e) => e.metodo === "DELETE")).toBe(false);
  });

  it("erro de leitura e de gravação aparecem na tela", async () => {
    const ch = abrir((c) => {
      if (c.url === "/api/turmas" && c.metodo === "GET") return json({ error: "banco fora" }, 500);
      if (c.metodo === "PUT") return json({ error: "nome repetido" }, 409);
      return undefined;
    });
    await screen.findByDisplayValue("2025.2");
    fireEvent.click(screen.getAllByRole("button", { name: "Salvar 2025.2" })[0]);
    expect(await screen.findByText("Erro ao salvar: nome repetido")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Turmas" }));
    expect(await screen.findByText(/Não foi possível carregar: banco fora/)).toBeTruthy();
    expect(ch.length).toBeGreaterThan(0);
  });
});

describe("Configurações: quem vê o quê", () => {
  it("não-admin com a página não vê a aba Usuários nem chama /api/users", async () => {
    const ch = abrir(() => undefined, false, ["dashboard", "config"]);
    await screen.findByDisplayValue("2025.2");
    expect(screen.queryByRole("button", { name: "Usuários" })).toBeNull();
    expect(screen.getByRole("button", { name: "Régua" })).toBeTruthy();
    expect(gets(ch, "/api/users")).toBe(0);
  });

  it("sem a página config a tela não abre e nada é lido", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    expect(screen.queryByRole("button", { name: "Turmas" })).toBeNull();
    expect(gets(ch, "/api/ciclos")).toBe(0);
    expect(gets(ch, "/api/turmas")).toBe(0);
    expect(gets(ch, "/api/users")).toBe(0);
  });
});

describe("Configurações: Usuários", () => {
  it("lê /api/users só ao clicar na aba e mostra nível, categoria e permissões", async () => {
    const ch = abrir();
    await screen.findByDisplayValue("2025.2");
    expect(gets(ch, "/api/users")).toBe(0);
    fireEvent.click(screen.getByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    expect(gets(ch, "/api/users")).toBe(1);
    expect(screen.getByText("3 usuários cadastrados")).toBeTruthy();
    expect(screen.getByText("Acesso total")).toBeTruthy();
    expect(screen.getByText("Admin")).toBeTruthy();
    expect(screen.getByText("Editor")).toBeTruthy();
    expect(screen.getByText("Viewer")).toBeTruthy();
    // bia: 5 páginas, 3 visíveis e "+2 permissões" com o resto no title.
    const mais = screen.getByText("+2 permissões");
    expect(mais.getAttribute("title")).toBe("Logs / Relatórios, legado");
    expect(screen.getByText("Sem permissões", { selector: "span" })).toBeTruthy();
    expect(screen.getAllByText("02/10/2026 11:00")).toHaveLength(1);
  });

  it("busca e filtro de categoria agem na lista sem chamar a API", async () => {
    const ch = await irParaUsuarios();
    const antes = ch.length;
    fireEvent.change(screen.getByLabelText("Buscar por nome ou e-mail"), { target: { value: "CAIO@" } });
    expect(screen.queryByText("bia")).toBeNull();
    expect(screen.getByText("caio")).toBeTruthy();
    expect(screen.getByText("Mostrando 1 de 3 usuários")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Buscar por nome ou e-mail"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Filtrar por categoria"), { target: { value: "__none__" } });
    expect(screen.queryByText("bia")).toBeNull();
    expect(screen.getByText("ana")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Filtrar por categoria"), { target: { value: "Comercial" } });
    expect(screen.getByText("bia")).toBeTruthy();
    expect(screen.queryByText("ana")).toBeNull();
    expect(ch.length).toBe(antes);
  });

  it("Novo usuário: corpo exato com as páginas na ordem da tela (todas marcadas de início)", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.change(dlg.getByLabelText("Usuário (login)"), { target: { value: "  dani " } });
    fireEvent.change(dlg.getByLabelText("Senha"), { target: { value: "  segredo " } });
    fireEvent.change(dlg.getByLabelText("Kommo user ID"), { target: { value: "9876" } });
    fireEvent.change(dlg.getByLabelText("E-mail Cruzeiro"), { target: { value: " dani@cruzeirodosul.edu.br " } });
    fireEvent.change(dlg.getByRole("combobox", { name: "Categoria" }), { target: { value: "Marketing" } });
    fireEvent.change(dlg.getByRole("combobox", { name: "Nível" }), { target: { value: "editor" } });
    fireEvent.click(dlg.getByRole("checkbox", { name: "Buscar" }));
    fireEvent.click(dlg.getByRole("button", { name: "Criar usuário" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const e = ultima(ch);
    expect(e.url).toBe("/api/users");
    expect(e.metodo).toBe("POST");
    const corpo = JSON.parse(e.corpo!);
    expect(Object.keys(corpo).sort()).toEqual(["categoria", "email_cruzeiro", "kommo_user_id", "pages", "password", "role", "username"]);
    expect(corpo).toEqual({
      username: "dani",
      password: "  segredo ",
      role: "editor",
      pages: NA_TELA.filter((p) => p !== "search"),
      kommo_user_id: 9876,
      email_cruzeiro: "dani@cruzeirodosul.edu.br",
      categoria: "Marketing",
    });
    expect(await screen.findByText("Usuário criado com sucesso")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(gets(ch, "/api/users")).toBe(2));
  });

  it("Novo usuário: só e-mail vira o login; sem Kommo, e-mail e categoria vão como null", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.change(dlg.getByLabelText("E-mail Cruzeiro"), { target: { value: "eva@cruzeirodosul.edu.br" } });
    fireEvent.change(dlg.getByLabelText("Senha"), { target: { value: "x" } });
    fireEvent.click(dlg.getByRole("button", { name: "Limpar seleção" }));
    fireEvent.click(dlg.getByRole("button", { name: "Criar usuário" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({
      username: "eva@cruzeirodosul.edu.br",
      password: "x",
      role: "viewer",
      pages: [],
      kommo_user_id: null,
      email_cruzeiro: "eva@cruzeirodosul.edu.br",
      categoria: null,
    });
  });

  it("Novo usuário: administrador esconde as caixas mas o corpo leva as marcadas", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.change(dlg.getByLabelText("Usuário (login)"), { target: { value: "fred" } });
    fireEvent.change(dlg.getByLabelText("Senha"), { target: { value: "s" } });
    fireEvent.change(dlg.getByRole("combobox", { name: "Nível" }), { target: { value: "admin" } });
    fireEvent.click(dlg.getByRole("button", { name: "Criar usuário" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const corpo = JSON.parse(ultima(ch).corpo!);
    expect(corpo.role).toBe("admin");
    expect(corpo.pages).toEqual(NA_TELA);
  });

  it("Novo usuário: sem usuário e senha mostra o erro e não chama a API; Cancelar e Esc não gravam", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    fireEvent.click(screen.getByRole("button", { name: "Criar usuário" }));
    expect(await screen.findByText("Usuário e senha são obrigatórios")).toBeTruthy();
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
  });

  it("Novo usuário: erro do servidor fica na janela (usuário já existe)", async () => {
    abrir((c) => (c.metodo === "POST" ? json({ error: "Usuário já existe" }, 409) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.change(dlg.getByLabelText("Usuário (login)"), { target: { value: "bia" } });
    fireEvent.change(dlg.getByLabelText("Senha"), { target: { value: "1" } });
    fireEvent.click(dlg.getByRole("button", { name: "Criar usuário" }));
    expect(await dlg.findByText("Erro: Usuário já existe")).toBeTruthy();
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("Preset: sem categoria avisa e não muda; com categoria troca as marcadas e avisa", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.click(dlg.getByRole("button", { name: "Preset" }));
    expect(await dlg.findByText("Selecione uma categoria antes de aplicar o preset.")).toBeTruthy();
    expect((dlg.getByRole("checkbox", { name: "Logs / Relatórios" }) as HTMLInputElement).checked).toBe(true);
    fireEvent.change(dlg.getByRole("combobox", { name: "Categoria" }), { target: { value: "Comercial" } });
    fireEvent.click(dlg.getByRole("button", { name: "Preset" }));
    expect(await screen.findByText('Preset "Comercial" aplicado (10 páginas marcadas).')).toBeTruthy();
    expect((dlg.getByRole("checkbox", { name: "Logs / Relatórios" }) as HTMLInputElement).checked).toBe(false);
    expect((dlg.getByRole("checkbox", { name: "Dashboard" }) as HTMLInputElement).checked).toBe(false);
    fireEvent.change(dlg.getByLabelText("Usuário (login)"), { target: { value: "gus" } });
    fireEvent.change(dlg.getByLabelText("Senha"), { target: { value: "1" } });
    fireEvent.click(dlg.getByRole("button", { name: "Criar usuário" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(JSON.parse(ultima(ch).corpo!).pages).toEqual(["search", "avisos", "dist_consultor", "minha_performance", "repasse"]);
  });

  it("Marcar tudo e a marcação por grupo", async () => {
    await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Novo usuário" }));
    const dlg = within(screen.getByRole("dialog", { name: "Novo usuário" }));
    fireEvent.click(dlg.getByRole("button", { name: "Limpar seleção" }));
    expect((dlg.getByRole("checkbox", { name: "Dashboard" }) as HTMLInputElement).checked).toBe(false);
    fireEvent.click(dlg.getByRole("button", { name: "Marcar ou desmarcar todos do grupo Geral" }));
    expect((dlg.getByRole("checkbox", { name: "Dashboard" }) as HTMLInputElement).checked).toBe(true);
    expect((dlg.getByRole("checkbox", { name: "Avisos" }) as HTMLInputElement).checked).toBe(true);
    expect((dlg.getByRole("checkbox", { name: "Logs / Relatórios" }) as HTMLInputElement).checked).toBe(false);
    fireEvent.click(dlg.getByRole("button", { name: "Marcar ou desmarcar todos do grupo Geral" }));
    expect((dlg.getByRole("checkbox", { name: "Dashboard" }) as HTMLInputElement).checked).toBe(false);
    fireEvent.click(dlg.getByRole("button", { name: "Marcar tudo" }));
    expect((dlg.getByRole("checkbox", { name: "outra_nova" }) as HTMLInputElement).checked).toBe(true);
  });

  it("Editar: corpo exato, sem senha quando vazia; páginas fora da tela não vão", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Editar bia" }));
    const dlg = within(screen.getByRole("dialog", { name: "Editar: bia" }));
    expect((dlg.getByLabelText("Login (usuário no acesso)") as HTMLInputElement).value).toBe("bia");
    expect((dlg.getByRole("combobox", { name: "Categoria" }) as HTMLSelectElement).value).toBe("Comercial");
    fireEvent.change(dlg.getByLabelText("Kommo user ID"), { target: { value: "55" } });
    fireEvent.click(dlg.getByRole("checkbox", { name: "Repasse" }));
    fireEvent.click(dlg.getByRole("button", { name: "Salvar alterações" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const e = ultima(ch);
    expect(e.url).toBe("/api/users/5");
    expect(e.metodo).toBe("PUT");
    const corpo = JSON.parse(e.corpo!);
    expect(corpo).toEqual({
      username: "bia",
      role: "viewer",
      pages: ["dashboard", "search", "avisos", "repasse", "logs"],
      kommo_user_id: 55,
      email_cruzeiro: null,
      categoria: "Comercial",
    });
    expect("password" in corpo).toBe(false);
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await waitFor(() => expect(gets(ch, "/api/users")).toBe(2));
  });

  it("Editar: nova senha entra no corpo; nível administrador manda todas as páginas da tela", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Editar bia" }));
    const dlg = within(screen.getByRole("dialog", { name: "Editar: bia" }));
    fireEvent.change(dlg.getByLabelText("Nova senha"), { target: { value: "nova123" } });
    fireEvent.change(dlg.getByRole("combobox", { name: "Nível" }), { target: { value: "admin" } });
    expect(dlg.queryByText("Permissões por página")).toBeNull();
    fireEvent.click(dlg.getByRole("button", { name: "Salvar alterações" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const corpo = JSON.parse(ultima(ch).corpo!);
    expect(corpo.password).toBe("nova123");
    expect(corpo.role).toBe("admin");
    expect(corpo.pages).toEqual(NA_TELA);
  });

  it("Editar um administrador já abre com todas as páginas e esconde as caixas", async () => {
    const ch = await irParaUsuarios();
    fireEvent.click(screen.getByRole("button", { name: "Editar ana" }));
    const dlg = within(screen.getByRole("dialog", { name: "Editar: ana" }));
    expect(dlg.queryByRole("checkbox")).toBeNull();
    fireEvent.click(dlg.getByRole("button", { name: "Salvar alterações" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const corpo = JSON.parse(ultima(ch).corpo!);
    expect(corpo.pages).toEqual(NA_TELA);
    expect(corpo.kommo_user_id).toBe(11);
    expect(corpo.email_cruzeiro).toBe("ana@cruzeirodosul.edu.br");
    expect(corpo.categoria).toBeNull();
  });

  it("Editar: Cancelar não grava; erro do servidor fica na janela", async () => {
    const ch = abrir((c) => (c.metodo === "PUT" ? json({ error: "Sem permissão" }, 403) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Editar bia" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Editar bia" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar alterações" }));
    expect(await screen.findByText(/Erro: .*permissão/i)).toBeTruthy();
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("Excluir pede confirmação com o nome; cancelar não chama a API", async () => {
    const ch = await irParaUsuarios();
    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Excluir bia" }));
    expect(confirmar).toHaveBeenCalledWith('Excluir o usuário "bia"?');
    expect(escritas(ch)).toHaveLength(0);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Excluir bia" }));
    expect(await screen.findByText("Usuário excluído")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/users/5");
    expect(ultima(ch).metodo).toBe("DELETE");
    expect(ultima(ch).corpo).toBeNull();
    await waitFor(() => expect(gets(ch, "/api/users")).toBe(2));
  });

  it("Excluir: erro do servidor (registros vinculados) aparece na tela e não relê", async () => {
    const ch = abrir((c) => (c.metodo === "DELETE" ? json({ error: "Não foi possível excluir: há registros vinculados a este usuário." }, 409) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Excluir bia" }));
    expect(await screen.findByText(/há registros vinculados/)).toBeTruthy();
    expect(gets(ch, "/api/users")).toBe(1);
  });

  it("Excluir: resposta que não é do servidor mostra o texto da antiga", async () => {
    abrir((c) => (c.metodo === "DELETE" ? new Response("<html>erro</html>", { status: 502 }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Excluir bia" }));
    expect(await screen.findByText("Não foi possível excluir o usuário. Recarregue a página e tente de novo.")).toBeTruthy();
  });

  it("Entrar como: confirma com o texto da antiga, POST sem corpo e vai para o endereço devolvido", async () => {
    const ch = abrir((c) => (c.url === "/api/users/5/entrar-como" ? json({ ok: true, redirect: "/" }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Entrar como bia" }));
    expect(confirmar).toHaveBeenCalledWith(
      'Entrar como "bia"? Você verá o painel como esta pessoa até clicar em "Voltar para o admin".',
    );
    expect(escritas(ch)).toHaveLength(0);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Entrar como bia" }));
    await waitFor(() => expect(irPara).toHaveBeenCalledWith("/"));
    expect(ultima(ch).url).toBe("/api/users/5/entrar-como");
    expect(ultima(ch).metodo).toBe("POST");
    expect(ultima(ch).corpo).toBeNull();
  });

  it("Entrar como: recusa do servidor aparece na tela e não troca de página", async () => {
    abrir((c) => (c.url === "/api/users/5/entrar-como" ? json({ error: "Você já está neste usuário" }, 400) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Entrar como bia" }));
    expect(await screen.findByText(/Você já está neste usuário/)).toBeTruthy();
    expect(irPara).not.toHaveBeenCalled();
  });

  it("Importar do Kommo: POST sem confirmação, mostra o resumo e relê a lista", async () => {
    const ch = abrir((c) => (c.url === "/api/users/import-kommo" ? json({ ok: true, summary: "12 criados, 3 atualizados" }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Importar do Kommo" }));
    expect((await screen.findAllByText("12 criados, 3 atualizados")).length).toBeGreaterThan(0);
    expect(confirmar).not.toHaveBeenCalled();
    expect(ultima(ch).url).toBe("/api/users/import-kommo");
    expect(ultima(ch).metodo).toBe("POST");
    expect(ultima(ch).corpo).toBeNull();
    await waitFor(() => expect(gets(ch, "/api/users")).toBe(2));
  });

  it("Importar do Kommo: erro do servidor aparece na tela", async () => {
    abrir((c) => (c.url === "/api/users/import-kommo" ? json({ ok: false, error: "Token do Kommo inválido" }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    await screen.findByText("bia");
    fireEvent.click(screen.getByRole("button", { name: "Importar do Kommo" }));
    expect((await screen.findAllByText("Token do Kommo inválido")).length).toBeGreaterThan(0);
  });

  it("erro ao ler a lista aparece na tela", async () => {
    abrir((c) => (c.url === "/api/users" ? json({ error: "Sem permissão" }, 403) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Usuários" }));
    expect(await screen.findByText(/Não foi possível carregar/)).toBeTruthy();
  });
});

describe("Configurações: Régua", () => {
  async function irParaRegua() {
    const ch = abrir((c) => (c.metodo !== "GET" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Régua" }));
    await screen.findByText("Sumiu 7 dias");
    return ch;
  }

  it("lê /api/comm/rules só ao clicar na aba e mostra rótulos, gatilho, canal e situação", async () => {
    const ch = abrir();
    await screen.findByDisplayValue("2025.2");
    expect(gets(ch, "/api/comm/rules")).toBe(0);
    fireEvent.click(screen.getByRole("button", { name: "Régua" }));
    await screen.findByText("Sumiu 7 dias");
    expect(gets(ch, "/api/comm/rules")).toBe(1);
    expect(screen.getByText("Em Risco")).toBeTruthy();
    expect(screen.getByText("Inatividade (7d)")).toBeTruthy();
    expect(screen.getByText("1º Acesso (1d)")).toBeTruthy();
    expect(screen.getByText(/email → whatsapp/)).toBeTruthy();
    expect(screen.getByText("Ativa")).toBeTruthy();
    expect(screen.getByText("Inativa")).toBeTruthy();
    expect(screen.getByText("3d")).toBeTruthy();
    expect(screen.getByText("{{dias_sem_acesso}}")).toBeTruthy();
  });

  it("Nova regra: validações e corpo com os padrões da antiga", async () => {
    const ch = await irParaRegua();
    fireEvent.click(screen.getByRole("button", { name: "Nova regra" }));
    const dlg = within(screen.getByRole("dialog", { name: "Nova regra" }));
    fireEvent.click(dlg.getByRole("button", { name: "Salvar" }));
    expect(await dlg.findByText("Nome é obrigatório")).toBeTruthy();
    fireEvent.change(dlg.getByLabelText("Nome"), { target: { value: " Regra X " } });
    fireEvent.click(dlg.getByRole("button", { name: "Salvar" }));
    expect(await dlg.findByText("Template é obrigatório")).toBeTruthy();
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.change(dlg.getByLabelText("Template da mensagem"), { target: { value: " Olá {{nome}} " } });
    fireEvent.change(dlg.getByLabelText("Dias do gatilho"), { target: { value: "" } });
    fireEvent.click(dlg.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const e = ultima(ch);
    expect(e.url).toBe("/api/comm/rules");
    expect(e.metodo).toBe("POST");
    expect(JSON.parse(e.corpo!)).toEqual({
      name: "Regra X",
      description: "",
      audience: "todos",
      trigger_type: "inatividade",
      trigger_days: 7,
      channel: "email",
      escalation_channel: null,
      escalation_after_days: null,
      message_template: "Olá {{nome}}",
      cooldown_days: 3,
      max_per_week: 2,
      priority: 0,
      enabled: true,
    });
    expect(await screen.findByText("Regra criada.")).toBeTruthy();
    await waitFor(() => expect(gets(ch, "/api/comm/rules")).toBe(2));
  });

  it("Editar: abre com os dados da regra e manda PUT com o corpo completo", async () => {
    const ch = await irParaRegua();
    fireEvent.click(screen.getByRole("button", { name: "Editar regra Sumiu 7 dias" }));
    const dlg = within(screen.getByRole("dialog", { name: "Editar regra" }));
    expect((dlg.getByLabelText("Nome") as HTMLInputElement).value).toBe("Sumiu 7 dias");
    expect((dlg.getByLabelText("Canal de escalação") as HTMLSelectElement).value).toBe("whatsapp");
    expect((dlg.getByLabelText("Escalar após (dias)") as HTMLInputElement).value).toBe("3");
    fireEvent.change(dlg.getByLabelText("Audiência"), { target: { value: "veteranos" } });
    fireEvent.change(dlg.getByLabelText("Canal de escalação"), { target: { value: "" } });
    fireEvent.change(dlg.getByLabelText("Escalar após (dias)"), { target: { value: "" } });
    fireEvent.click(dlg.getByLabelText("Regra ativa"));
    fireEvent.click(dlg.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    const e = ultima(ch);
    expect(e.url).toBe("/api/comm/rules/10");
    expect(e.metodo).toBe("PUT");
    expect(JSON.parse(e.corpo!)).toEqual({
      name: "Sumiu 7 dias",
      description: "d",
      audience: "veteranos",
      trigger_type: "inatividade",
      trigger_days: 7,
      channel: "email",
      escalation_channel: null,
      escalation_after_days: null,
      message_template: "Oi {{nome}}",
      cooldown_days: 3,
      max_per_week: 2,
      priority: 1,
      enabled: false,
    });
  });

  it("Cancelar e Esc na janela da regra não gravam", async () => {
    const ch = await irParaRegua();
    fireEvent.click(screen.getByRole("button", { name: "Nova regra" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Editar regra Calouro" }));
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
  });

  it("ligar e desligar mandam a regra inteira com enabled trocado, sem confirmação", async () => {
    const ch = await irParaRegua();
    const { id: _a, ...r10 } = REGRAS.rules[0];
    const { id: _b, ...r11 } = REGRAS.rules[1];
    fireEvent.click(screen.getByRole("button", { name: "Desativar regra Sumiu 7 dias" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).url).toBe("/api/comm/rules/10");
    expect(ultima(ch).metodo).toBe("PUT");
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ ...r10, enabled: false });
    expect(await screen.findByText("Regra desativada.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Ativar regra Calouro" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(2));
    expect(ultima(ch).url).toBe("/api/comm/rules/11");
    expect(JSON.parse(ultima(ch).corpo!)).toEqual({ ...r11, enabled: true });
    expect(confirmar).not.toHaveBeenCalled();
    await waitFor(() => expect(gets(ch, "/api/comm/rules")).toBe(3));
  });

  it("Excluir pede confirmação; cancelar não chama a API", async () => {
    const ch = await irParaRegua();
    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Excluir regra Sumiu 7 dias" }));
    expect(confirmar).toHaveBeenCalledWith("Excluir esta regra permanentemente?");
    expect(escritas(ch)).toHaveLength(0);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Excluir regra Sumiu 7 dias" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).url).toBe("/api/comm/rules/10");
    expect(ultima(ch).metodo).toBe("DELETE");
    expect(ultima(ch).corpo).toBeNull();
    expect(await screen.findByText("Regra excluída.")).toBeTruthy();
  });

  it("erro do servidor ao ligar ou salvar aparece na tela", async () => {
    abrir((c) => (c.metodo === "PUT" ? json({ error: "banco fora" }, 500) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Régua" }));
    await screen.findByText("Sumiu 7 dias");
    fireEvent.click(screen.getByRole("button", { name: "Desativar regra Sumiu 7 dias" }));
    expect(await screen.findByText("Erro: banco fora")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Editar regra Calouro" }));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(screen.getAllByText("Erro: banco fora")).toHaveLength(2));
  });

  it("lista vazia e erro de leitura", async () => {
    abrir((c) => (c.url === "/api/comm/rules" ? json({ rules: [] }) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Régua" }));
    expect(await screen.findByText("Nenhuma regra configurada")).toBeTruthy();
    cleanup();
    vi.restoreAllMocks();
    confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir((c) => (c.url === "/api/comm/rules" ? json({ error: "tabela sumiu" }, 500) : undefined));
    fireEvent.click(await screen.findByRole("button", { name: "Régua" }));
    expect(await screen.findByText("Erro: tabela sumiu")).toBeTruthy();
  });
});
