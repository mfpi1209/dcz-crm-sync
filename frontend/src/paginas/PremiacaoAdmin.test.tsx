import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const CAMPANHAS = [
  {
    id: 1, nome: "Março 2026", dt_inicio: "2026-03-01", dt_fim: "2026-03-31", ativa: true,
    tiers: { base: 5, intermediaria: 10, meta: 15, supermeta: 20 },
    receb_regras: [{ tier: "qualquer", modo: "percentual", valor: 3 }],
    metas_padrao: { meta_intermediaria: 10, meta: 20, supermeta: 30 },
  },
  { id: 2, nome: "Abril 2026", dt_inicio: "2026-04-01", dt_fim: "2026-04-30", ativa: false, tiers: {}, receb_regras: [], metas_padrao: {} },
];
// Fora de ordem de propósito: o corpo das metas por agente vai na ordem crescente dos ids.
const AGENTES = [
  { kommo_uid: 300, name: "Carla" },
  { kommo_uid: 100, name: "Ana" },
  { kommo_uid: 200, name: "Bia" },
];
const VINCULOS = [{ id: 9, campanha_a_id: 1, campanha_b_id: 2, nome_a: "Março 2026", nome_b: "Abril 2026" }];
const EQUIPES_PIX = [
  { id: 11, nome: "Alta Performance", membros: [100], faixas: [] },
  { id: 12, nome: "Outro time", membros: [], faixas: [{ min_matriculas: 5, valor: 40, apenas_sabado: false }] },
];

let confirmar: MockInstance<(mensagem?: string) => boolean>;
beforeEach(() => {
  confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela(
    "premiacao_admin",
    (c) => {
      const x = extra(c);
      if (x) return x;
      if (c.metodo !== "GET") return json({ ok: true, saved: 2, agentes_count: 3 });
      if (c.url === "/api/premiacao/campanhas") return json({ ok: true, campanhas: CAMPANHAS });
      if (c.url === "/api/minha-performance/agentes") return json({ ok: true, agentes: AGENTES, suporte_uids: [] });
      if (c.url === "/api/premiacao/campanha-links") return json({ ok: true, links: VINCULOS });
      if (c.url === "/api/premiacao/campanhas/1/metas") {
        return json({ ok: true, metas: [{ kommo_user_id: 100, meta: 20, meta_intermediaria: 10, supermeta: 0 }] });
      }
      if (c.url === "/api/premiacao/campanhas/1/metas-grupo") {
        return json({
          ok: true,
          grupos: [
            { grupo_id: 11, grupo_nome: "Alta Performance", meta_intermediaria: 8, meta: null, supermeta: null, valor_base: 1.5, valor_intermediaria: null, valor_meta: null, valor_supermeta: null },
          ],
        });
      }
      if (c.url === "/api/premiacao/campanhas/1/meta-suporte") return json({ ok: true, meta: 120, agentes_count: 4 });
      if (c.url === "/api/premiacao/campanhas/1/pix-suporte") {
        return json({ ok: true, faixas: [{ min_matriculas: 6, valor: 50, apenas_sabado: false }], agentes_count: 4 });
      }
      if (c.url === "/api/premiacao/campanhas/1/grupos") {
        return json({ ok: true, grupos: [{ id: 11, nome: "Alta Performance", membros: [100, 999] }] });
      }
      if (c.url === "/api/premiacao/campanhas/1/pix-equipe") return json({ ok: true, equipes: EQUIPES_PIX });
      return undefined;
    },
    admin,
  );
}

const gets = (ch: Chamada[], url: string) => ch.filter((c) => c.url === url && c.metodo === "GET").length;
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const ultima = (ch: Chamada[]) => { const e = escritas(ch); return e[e.length - 1]; };
const corpo = (c: Chamada) => JSON.parse(c.corpo!);
const cartao = (nome: string) => within(screen.getByRole("region", { name: nome }));

async function carregada() {
  await screen.findByText("Março 2026", { selector: "span" });
}

function digitar(rotulo: string | RegExp, valor: string, dentro: { getByLabelText: typeof screen.getByLabelText } = screen) {
  fireEvent.change(dentro.getByLabelText(rotulo), { target: { value: valor } });
}

describe("Premiação: abertura", () => {
  it("ao abrir lê campanhas, agentes e (depois) os vínculos, uma vez cada, e nada mais", async () => {
    const ch = abrir();
    await carregada();
    await screen.findByText("⟷");
    expect(gets(ch, "/api/premiacao/campanhas")).toBe(1);
    expect(gets(ch, "/api/minha-performance/agentes")).toBe(1);
    expect(gets(ch, "/api/premiacao/campanha-links")).toBe(1);
    const lidas = ch.filter((c) => c.url.startsWith("/api/") && !["/api/me", "/api/me/fixadas", "/api/avisos/nao-lidos"].includes(c.url));
    expect(lidas.length).toBe(3);
    expect(escritas(ch)).toEqual([]);
    const c = cartao("Campanhas de premiação");
    expect(c.getByText("Ativa")).toBeTruthy();
    expect(c.getByText("Inativa")).toBeTruthy();
    expect(c.getByText("01/03/2026 — 31/03/2026")).toBeTruthy();
    expect(c.getByText(/Base: R\$\s5,00 · Inter: R\$\s10,00 · Meta: R\$\s15,00 · Super: R\$\s20,00/)).toBeTruthy();
    expect(cartao("Unificar campanhas").getByText("Março 2026")).toBeTruthy();
  });

  it("sem campanhas: 'Nenhuma campanha criada'; sem vínculos: 'Nenhum vínculo ativo.'", async () => {
    abrir((c) => {
      if (c.url === "/api/premiacao/campanhas") return json({ ok: true, campanhas: [] });
      if (c.url === "/api/premiacao/campanha-links") return json({ ok: true, links: [] });
    });
    expect(await screen.findByText("Nenhuma campanha criada")).toBeTruthy();
    expect(await screen.findByText("Nenhum vínculo ativo.")).toBeTruthy();
  });

  it("erro ao ler as campanhas aparece na tela e os vínculos não são lidos", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas" ? json({ error: "Sem permissão" }, 403) : undefined));
    expect(await screen.findByText(/Não foi possível carregar as campanhas: Você não tem permissão para esta tela\./)).toBeTruthy();
    expect(gets(ch, "/api/premiacao/campanha-links")).toBe(0);
  });

  it("para quem não é admin a tela abre igual e os blocos só de admin mostram o erro do servidor", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanha-links" ? json({ error: "Sem permissão" }, 403) : undefined), false);
    await carregada();
    expect(await screen.findByText(/Não foi possível carregar os vínculos/)).toBeTruthy();
    expect(gets(ch, "/api/premiacao/campanhas")).toBe(1);
  });
});

describe("Premiação: campanhas", () => {
  it("criar valida nome e datas e não chama a API", async () => {
    const ch = abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Criar campanha" }));
    expect(await screen.findByText("Preencha nome e datas")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
    digitar("Nome da campanha", "   ");
    digitar("Início da campanha", "2026-05-01");
    fireEvent.click(screen.getByRole("button", { name: "Criar campanha" }));
    expect(escritas(ch)).toEqual([]);
  });

  it("criar manda o corpo exato, relê só as campanhas, limpa o formulário e avisa", async () => {
    const ch = abrir();
    await carregada();
    const nova = cartao("Campanhas de premiação");
    digitar("Nome da campanha", "  Maio 2026  ", nova);
    digitar("Início da campanha", "2026-05-01", nova);
    digitar("Fim da campanha", "2026-05-31", nova);
    digitar("Intermediária (meta em matrículas)", "12", nova);
    digitar("Meta (meta em matrículas)", "0", nova);
    digitar("Base (abaixo) (R$ por matrícula)", "1.5", nova);
    digitar("Meta (R$ por matrícula)", "0", nova);
    digitar("Supermeta (R$ por matrícula)", "9", nova);
    fireEvent.change(nova.getByLabelText("Modo do recebimento"), { target: { value: "fixo" } });
    digitar("Valor do recebimento", "7", nova);
    fireEvent.click(nova.getByRole("button", { name: "Criar campanha" }));
    expect(await screen.findByText("Campanha criada!")).toBeTruthy();
    const e = ultima(ch);
    expect(e.metodo).toBe("POST");
    expect(e.url).toBe("/api/premiacao/campanhas");
    expect(corpo(e)).toEqual({
      nome: "Maio 2026",
      dt_inicio: "2026-05-01",
      dt_fim: "2026-05-31",
      tiers: { base: 1.5, supermeta: 9 },
      receb_regras: [{ tier: "qualquer", modo: "fixo", valor: 7 }],
      metas_padrao: { meta_intermediaria: 12, meta: 0 },
    });
    expect(Object.keys(corpo(e))).toEqual(["nome", "dt_inicio", "dt_fim", "tiers", "receb_regras", "metas_padrao"]);
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas")).toBe(2));
    expect(gets(ch, "/api/premiacao/campanha-links")).toBe(1);
    expect((nova.getByLabelText("Nome da campanha") as HTMLInputElement).value).toBe("");
    expect((nova.getByLabelText("Valor do recebimento") as HTMLInputElement).value).toBe("");
  });

  it("erro do servidor ao criar fica na tela e não limpa o formulário", async () => {
    abrir((c) => (c.metodo === "POST" && c.url === "/api/premiacao/campanhas" ? json({ error: "Nome e datas são obrigatórios" }, 400) : undefined));
    await carregada();
    const nova = cartao("Campanhas de premiação");
    digitar("Nome da campanha", "X", nova);
    digitar("Início da campanha", "2026-05-01", nova);
    digitar("Fim da campanha", "2026-05-31", nova);
    fireEvent.click(nova.getByRole("button", { name: "Criar campanha" }));
    expect(await screen.findByText("Nome e datas são obrigatórios")).toBeTruthy();
    expect((nova.getByLabelText("Nome da campanha") as HTMLInputElement).value).toBe("X");
  });

  it("editar abre com os valores da lista, lê as equipes e salva campanha e equipes com os corpos da antiga", async () => {
    const ch = abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Editar Março 2026" }));
    const j = within(await screen.findByRole("dialog", { name: "Editar campanha" }));
    expect(await j.findByDisplayValue("1.5")).toBeTruthy(); // valor_base da equipe
    expect(gets(ch, "/api/premiacao/campanhas/1/metas-grupo")).toBe(1);
    expect((j.getByLabelText("Nome da campanha") as HTMLInputElement).value).toBe("Março 2026");
    expect((j.getByLabelText("Meta (meta em matrículas)") as HTMLInputElement).value).toBe("20");
    expect((j.getByLabelText("Valor do recebimento") as HTMLInputElement).value).toBe("3");
    digitar("Nome da campanha", "  Março novo ", j);
    digitar("Base (abaixo) (R$ por matrícula)", "", j);
    digitar("Alta Performance: meta Meta", "25", j);
    fireEvent.click(j.getByRole("button", { name: "Salvar alterações" }));
    expect(await screen.findByText("Campanha atualizada!")).toBeTruthy();
    const e = escritas(ch);
    expect(e.map((x) => `${x.metodo} ${x.url}`)).toEqual([
      "PUT /api/premiacao/campanhas/1",
      "POST /api/premiacao/campanhas/1/metas-grupo",
    ]);
    expect(corpo(e[0])).toEqual({
      nome: "Março novo",
      dt_inicio: "2026-03-01",
      dt_fim: "2026-03-31",
      tiers: { intermediaria: 10, meta: 15, supermeta: 20 },
      receb_regras: [{ tier: "qualquer", modo: "percentual", valor: 3 }],
      metas_padrao: { meta_intermediaria: 10, meta: 20, supermeta: 30 },
    });
    expect(corpo(e[1])).toEqual({
      grupos: [
        { grupo_id: 11, meta_intermediaria: 8, meta: 25, supermeta: null, valor_base: 1.5, valor_intermediaria: null, valor_meta: null, valor_supermeta: null },
      ],
    });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas")).toBe(2));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("se salvar as equipes falha, a campanha já está salva: avisa o erro e fecha a janela", async () => {
    abrir((c) => (c.metodo === "POST" && c.url.endsWith("/metas-grupo") ? json({ ok: false, error: "falhou aqui" }, 500) : undefined));
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Editar Março 2026" }));
    const j = within(await screen.findByRole("dialog"));
    await j.findByDisplayValue("1.5");
    fireEvent.click(j.getByRole("button", { name: "Salvar alterações" }));
    expect(await screen.findByText("Campanha salva, mas erro ao salvar metas por equipe: falhou aqui")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("sem equipes a edição mostra o aviso e salva só a campanha; erro ao ler equipes aparece na janela", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/2/metas-grupo" ? json({ ok: true, grupos: [] }) : undefined));
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Editar Abril 2026" }));
    const j = within(await screen.findByRole("dialog"));
    expect(await j.findByText(/Crie equipes em 'Grupos de agentes' abaixo/)).toBeTruthy();
    fireEvent.click(j.getByRole("button", { name: "Salvar alterações" }));
    await screen.findByText("Campanha atualizada!");
    expect(escritas(ch).map((x) => x.url)).toEqual(["/api/premiacao/campanhas/2"]);
  });

  it("erro ao ler as equipes fica visível na janela", async () => {
    abrir((c) => (c.url === "/api/premiacao/campanhas/1/metas-grupo" ? json({ ok: false, error: "banco fora" }, 500) : undefined));
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Editar Março 2026" }));
    expect(await within(await screen.findByRole("dialog")).findByText("Erro ao carregar equipes: banco fora.")).toBeTruthy();
  });

  it("fechar a janela (X, Esc) nunca grava", async () => {
    const ch = abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Editar Março 2026" }));
    const j = within(await screen.findByRole("dialog"));
    await j.findByDisplayValue("1.5");
    fireEvent.click(j.getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Editar Março 2026" }));
    await screen.findByRole("dialog");
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toEqual([]);
  });

  it("ativar e desativar mandam só { ativa } invertido, sem confirmar, e relêem as campanhas", async () => {
    const ch = abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Desativar Março 2026" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).metodo).toBe("PUT");
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1");
    expect(corpo(ultima(ch))).toEqual({ ativa: false });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas")).toBe(2));
    fireEvent.click(screen.getByRole("button", { name: "Ativar Abril 2026" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(2));
    expect(corpo(ultima(ch))).toEqual({ ativa: true });
    expect(confirmar).not.toHaveBeenCalled();
  });

  it("excluir pede confirmação; cancelar não chama a API", async () => {
    const ch = abrir();
    await carregada();
    confirmar.mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Excluir Março 2026" }));
    expect(confirmar).toHaveBeenCalledWith("Excluir campanha e todos os dados associados?");
    expect(escritas(ch)).toEqual([]);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Excluir Março 2026" }));
    expect(await screen.findByText("Campanha excluída")).toBeTruthy();
    expect(ultima(ch).metodo).toBe("DELETE");
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1");
    expect(ultima(ch).corpo).toBeNull();
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas")).toBe(2));
  });

  it("erro ao ativar aparece na tela (a antiga ignorava) e não relê", async () => {
    const ch = abrir((c) => (c.metodo === "PUT" ? json({ ok: false, error: "banco fora" }, 500) : undefined));
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Desativar Março 2026" }));
    expect(await screen.findByText("banco fora")).toBeTruthy();
    expect(gets(ch, "/api/premiacao/campanhas")).toBe(1);
  });

  it("não envia duas vezes enquanto a primeira gravação não termina", async () => {
    let solta: (r: Response) => void = () => {};
    const ch = abrir((c) =>
      c.metodo === "DELETE" ? (new Promise<Response>((r) => (solta = r)) as unknown as Response) : undefined,
    );
    await carregada();
    const botao = screen.getByRole("button", { name: "Excluir Março 2026" });
    fireEvent.click(botao);
    await waitFor(() => expect((botao as HTMLButtonElement).disabled).toBe(true));
    fireEvent.click(botao);
    expect(escritas(ch)).toHaveLength(1);
    solta(json({ ok: true }));
    await screen.findByText("Campanha excluída");
  });
});

describe("Premiação: metas por agente", () => {
  it("escolher a campanha lê só as metas dela; o corpo vai em ordem crescente de id, sem zeradas", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Metas por agente");
    expect(b.getByText("Selecione uma campanha")).toBeTruthy();
    fireEvent.change(b.getByLabelText("Campanha das metas por agente"), { target: { value: "1" } });
    expect(await b.findByDisplayValue("20")).toBeTruthy(); // meta da Ana (100)
    expect(gets(ch, "/api/premiacao/campanhas/1/metas")).toBe(1);
    expect(gets(ch, "/api/minha-performance/agentes")).toBe(1);
    // supermeta 0 do servidor vira campo vazio
    expect((b.getByLabelText("Ana: supermeta") as HTMLInputElement).value).toBe("");
    digitar("Carla: meta", "5", b);
    digitar("Bia: supermeta", "9.5", b);
    fireEvent.click(b.getByRole("button", { name: "Salvar metas" }));
    expect(await screen.findByText("2 metas salvas!")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1/metas");
    expect(corpo(ultima(ch))).toEqual({
      metas: [
        { kommo_user_id: 100, meta: 20, meta_intermediaria: 10, supermeta: 0 },
        { kommo_user_id: 200, meta: 0, meta_intermediaria: 0, supermeta: 9.5 },
        { kommo_user_id: 300, meta: 5, meta_intermediaria: 0, supermeta: 0 },
      ],
    });
    expect(Object.keys(corpo(ultima(ch)).metas[0])).toEqual(["kommo_user_id", "meta", "meta_intermediaria", "supermeta"]);
  });

  it("sem nenhuma meta preenchida avisa e não grava", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/2/metas" ? json({ ok: true, metas: [] }) : undefined));
    await carregada();
    const b = cartao("Metas por agente");
    fireEvent.change(b.getByLabelText("Campanha das metas por agente"), { target: { value: "2" } });
    await b.findByLabelText("Ana: meta");
    fireEvent.click(b.getByRole("button", { name: "Salvar metas" }));
    expect(await b.findByText("Nenhuma meta preenchida")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("erro ao ler as metas mostra 'Erro ao carregar'", async () => {
    abrir((c) => (c.url === "/api/premiacao/campanhas/1/metas" ? json({ error: "x" }, 500) : undefined));
    await carregada();
    const b = cartao("Metas por agente");
    fireEvent.change(b.getByLabelText("Campanha das metas por agente"), { target: { value: "1" } });
    expect(await b.findByText("Erro ao carregar")).toBeTruthy();
  });

  it("se os agentes não vieram, escolher a campanha pede os agentes de novo", async () => {
    let n = 0;
    const ch = abrir((c) => {
      if (c.url === "/api/minha-performance/agentes") return json({ ok: true, agentes: n++ === 0 ? [] : AGENTES });
    });
    await carregada();
    const b = cartao("Metas por agente");
    fireEvent.change(b.getByLabelText("Campanha das metas por agente"), { target: { value: "1" } });
    expect(await b.findByLabelText("Ana: meta")).toBeTruthy();
    expect(gets(ch, "/api/minha-performance/agentes")).toBe(2);
  });
});

describe("Premiação: meta e PIX do Suporte", () => {
  it("escolher lê a meta e depois o PIX; mostra o total de agentes e as faixas", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    expect(await b.findByText("4 agente(s) Suporte Comercial no app")).toBeTruthy();
    expect((b.getByLabelText("Meta do time (matrículas)") as HTMLInputElement).value).toBe("120");
    expect(await b.findByDisplayValue("50")).toBeTruthy();
    const ordem = ch.filter((c) => c.url.includes("suporte")).map((c) => c.url);
    expect(ordem).toEqual(["/api/premiacao/campanhas/1/meta-suporte", "/api/premiacao/campanhas/1/pix-suporte"]);
  });

  it("salvar a meta do time valida e manda { meta }", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    await b.findByDisplayValue("120");
    digitar("Meta do time (matrículas)", "0", b);
    fireEvent.click(b.getByRole("button", { name: "Salvar meta do time" }));
    expect(await b.findByText("Informe a meta do time")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
    digitar("Meta do time (matrículas)", "150", b);
    fireEvent.click(b.getByRole("button", { name: "Salvar meta do time" }));
    expect(await screen.findByText("Meta do time salva (3 agentes no suporte)")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1/meta-suporte");
    expect(corpo(ultima(ch))).toEqual({ meta: 150 });
  });

  it("salvar o PIX do Suporte manda as faixas preenchidas (úteis, depois sábado), avisa e relê só o PIX", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    await b.findByDisplayValue("50");
    fireEvent.click(b.getByRole("button", { name: "Suporte, Dias úteis (seg–sex): adicionar faixa" }));
    digitar("Suporte, Dias úteis (seg–sex): matrículas, linha 2", "9", b);
    digitar("Suporte, Dias úteis (seg–sex): PIX, linha 2", "70.5", b);
    digitar("Suporte, Sábado: matrículas, linha 1", "3", b);
    digitar("Suporte, Sábado: PIX, linha 1", "30", b);
    fireEvent.click(b.getByRole("button", { name: "Salvar PIX do Suporte" }));
    expect(await screen.findByText("PIX do Suporte salvo!")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1/pix-suporte");
    expect(corpo(ultima(ch))).toEqual({
      faixas: [
        { min_matriculas: 6, valor: 50, apenas_sabado: false },
        { min_matriculas: 9, valor: 70.5, apenas_sabado: false },
        { min_matriculas: 3, valor: 30, apenas_sabado: true },
      ],
    });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas/1/pix-suporte")).toBe(2));
    expect(gets(ch, "/api/premiacao/campanhas/1/meta-suporte")).toBe(1);
  });

  it("sem faixa preenchida avisa; remover não apaga a última linha", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/1/pix-suporte" ? json({ ok: true, faixas: [] }) : undefined));
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    await b.findByLabelText("Suporte, Sábado: PIX, linha 1");
    fireEvent.click(b.getByRole("button", { name: "Suporte, Sábado: remover linha 1" }));
    expect(b.getByLabelText("Suporte, Sábado: PIX, linha 1")).toBeTruthy();
    fireEvent.click(b.getByRole("button", { name: "Salvar PIX do Suporte" }));
    expect(await b.findByText("Preencha ao menos uma faixa")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("erro ao ler a meta fica na tela e o PIX não é lido; 404 sem corpo mostra a dica", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/1/meta-suporte" ? new Response("<html>", { status: 404 }) : undefined));
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    expect(await b.findByText("Rota não encontrada — faça deploy/restart do servidor")).toBeTruthy();
    expect(gets(ch, "/api/premiacao/campanhas/1/pix-suporte")).toBe(0);
  });

  it("falha ao ler só o PIX avisa que a meta está ok", async () => {
    abrir((c) => (c.url === "/api/premiacao/campanhas/1/pix-suporte" ? json({ ok: false, error: "sem tabela" }, 500) : undefined));
    await carregada();
    const b = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(b.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    expect(await b.findByText("Meta OK, mas falha ao carregar PIX do suporte: sem tabela")).toBeTruthy();
  });
});

describe("Premiação: grupos de agentes", () => {
  it("lê os grupos da campanha, mostra membros (#id se desconhecido) e os agentes sem grupo", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Grupos de agentes");
    fireEvent.change(b.getByLabelText("Campanha dos grupos"), { target: { value: "1" } });
    expect(await b.findByText("Alta Performance")).toBeTruthy();
    expect(b.getByText("Ana")).toBeTruthy();
    expect(b.getByText("#999")).toBeTruthy();
    expect(b.getByText("Carla, Bia")).toBeTruthy();
    expect(gets(ch, "/api/premiacao/campanhas/1/grupos")).toBe(1);
  });

  it("Novo grupo sem campanha avisa; com campanha valida o nome e cria com { nome, membros }", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Grupos de agentes");
    fireEvent.click(b.getByRole("button", { name: "Novo grupo" }));
    expect(await b.findByText("Selecione uma campanha primeiro")).toBeTruthy();
    fireEvent.change(b.getByLabelText("Campanha dos grupos"), { target: { value: "1" } });
    await b.findByText("Alta Performance");
    fireEvent.click(b.getByRole("button", { name: "Novo grupo" }));
    const j = within(await screen.findByRole("dialog", { name: "Novo grupo" }));
    fireEvent.click(j.getByRole("button", { name: "Salvar grupo" }));
    expect(await j.findByText("Nome do grupo é obrigatório")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
    digitar("Nome do grupo", "  Time Sênior ", j);
    fireEvent.click(j.getByLabelText("Carla"));
    fireEvent.click(j.getByLabelText("Ana"));
    fireEvent.click(j.getByRole("button", { name: "Salvar grupo" }));
    expect(await screen.findByText("Grupo criado!")).toBeTruthy();
    expect(ultima(ch).metodo).toBe("POST");
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1/grupos");
    // membros na ordem da lista de agentes (Carla, Ana, Bia), como as caixas na antiga
    expect(corpo(ultima(ch))).toEqual({ nome: "Time Sênior", membros: [300, 100] });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas/1/grupos")).toBe(2));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("editar manda PUT /grupos/<id> com os membros marcados; erro do servidor fica na janela", async () => {
    let falha = true;
    const ch = abrir((c) => {
      if (c.metodo === "PUT" && c.url === "/api/premiacao/grupos/11" && falha) {
        falha = false;
        return json({ ok: false, error: "nome repetido" }, 500);
      }
    });
    await carregada();
    const b = cartao("Grupos de agentes");
    fireEvent.change(b.getByLabelText("Campanha dos grupos"), { target: { value: "1" } });
    await b.findByText("Alta Performance");
    fireEvent.click(b.getByRole("button", { name: "Editar o grupo Alta Performance" }));
    const j = within(await screen.findByRole("dialog", { name: "Editar grupo" }));
    expect((j.getByLabelText("Ana") as HTMLInputElement).checked).toBe(true);
    fireEvent.click(j.getByLabelText("Bia"));
    fireEvent.click(j.getByRole("button", { name: "Salvar grupo" }));
    expect(await j.findByText("nome repetido")).toBeTruthy();
    fireEvent.click(j.getByRole("button", { name: "Salvar grupo" }));
    expect(await screen.findByText("Grupo atualizado!")).toBeTruthy();
    expect(corpo(ultima(ch))).toEqual({ nome: "Alta Performance", membros: [100, 200] });
  });

  it("excluir pede confirmação (cancelar não chama) e relê só os grupos", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Grupos de agentes");
    fireEvent.change(b.getByLabelText("Campanha dos grupos"), { target: { value: "1" } });
    await b.findByText("Alta Performance");
    confirmar.mockReturnValue(false);
    fireEvent.click(b.getByRole("button", { name: "Excluir o grupo Alta Performance" }));
    expect(confirmar).toHaveBeenCalledWith("Excluir grupo e suas metas diárias?");
    expect(escritas(ch)).toEqual([]);
    confirmar.mockReturnValue(true);
    fireEvent.click(b.getByRole("button", { name: "Excluir o grupo Alta Performance" }));
    expect(await screen.findByText("Grupo excluído")).toBeTruthy();
    expect(ultima(ch).metodo).toBe("DELETE");
    expect(ultima(ch).url).toBe("/api/premiacao/grupos/11");
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas/1/grupos")).toBe(2));
    expect(gets(ch, "/api/premiacao/campanhas/1/pix-equipe")).toBe(0);
  });

  it("salvar um grupo da mesma campanha do PIX por equipe relê aquela grade", async () => {
    const ch = abrir();
    await carregada();
    const g = cartao("Grupos de agentes");
    const p = cartao("PIX diário por equipe");
    fireEvent.change(p.getByLabelText("Campanha do PIX por equipe"), { target: { value: "1" } });
    await p.findByText("Outro time");
    fireEvent.change(g.getByLabelText("Campanha dos grupos"), { target: { value: "1" } });
    await g.findByText("Alta Performance");
    fireEvent.click(g.getByRole("button", { name: "Editar o grupo Alta Performance" }));
    const j = within(await screen.findByRole("dialog"));
    fireEvent.click(j.getByRole("button", { name: "Salvar grupo" }));
    await screen.findByText("Grupo atualizado!");
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas/1/pix-equipe")).toBe(2));
  });
});

describe("Premiação: PIX diário por equipe", () => {
  it("equipes com preset (Alta) e do servidor; salvar manda só as faixas das equipes, mesmo com o Suporte preenchido", async () => {
    const ch = abrir();
    await carregada();
    // O Suporte também tem faixas na tela; elas não podem entrar no PIX por equipe.
    const s = cartao("Meta unificada do Suporte Comercial");
    fireEvent.change(s.getByLabelText("Campanha do Suporte"), { target: { value: "1" } });
    await s.findByDisplayValue("50");
    const p = cartao("PIX diário por equipe");
    fireEvent.change(p.getByLabelText("Campanha do PIX por equipe"), { target: { value: "1" } });
    await p.findByText("Outro time");
    expect(gets(ch, "/api/premiacao/campanhas/1/pix-equipe")).toBe(1);
    // Alta Performance sem faixas do servidor: preset (10→120, 12→150, 15→200 e sábado 6→80)
    expect((p.getByLabelText("Alta Performance, Dias úteis (seg–sex): matrículas, linha 3") as HTMLInputElement).value).toBe("15");
    expect((p.getByLabelText("Alta Performance, Sábado: PIX, linha 1") as HTMLInputElement).value).toBe("80");
    // Outro time: faixa do servidor nos dias úteis; sábado com uma linha vazia
    expect((p.getByLabelText("Outro time, Dias úteis (seg–sex): PIX, linha 1") as HTMLInputElement).value).toBe("40");
    expect((p.getByLabelText("Outro time, Sábado: matrículas, linha 1") as HTMLInputElement).value).toBe("");
    // tira 2 linhas da Alta e preenche o sábado do outro time
    fireEvent.click(p.getByRole("button", { name: "Alta Performance, Dias úteis (seg–sex): remover linha 3" }));
    fireEvent.click(p.getByRole("button", { name: "Alta Performance, Dias úteis (seg–sex): remover linha 2" }));
    digitar("Outro time, Sábado: matrículas, linha 1", "2", p);
    digitar("Outro time, Sábado: PIX, linha 1", "15", p);
    fireEvent.click(p.getByRole("button", { name: "Salvar PIX diário" }));
    expect(await screen.findByText("PIX por equipe salvo!")).toBeTruthy();
    expect(ultima(ch).url).toBe("/api/premiacao/campanhas/1/pix-equipe");
    expect(corpo(ultima(ch))).toEqual({
      faixas: [
        { grupo_id: 11, min_matriculas: 10, valor: 120, apenas_sabado: false },
        { grupo_id: 11, min_matriculas: 6, valor: 80, apenas_sabado: true },
        { grupo_id: 12, min_matriculas: 5, valor: 40, apenas_sabado: false },
        { grupo_id: 12, min_matriculas: 2, valor: 15, apenas_sabado: true },
      ],
    });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanhas/1/pix-equipe")).toBe(2));
  });

  it("sem campanha o botão avisa; campanha sem equipes mostra o texto de orientação", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/2/pix-equipe" ? json({ ok: true, equipes: [] }) : undefined));
    await carregada();
    const p = cartao("PIX diário por equipe");
    fireEvent.click(p.getByRole("button", { name: "Salvar PIX diário" }));
    expect((await p.findByRole("alert")).textContent).toBe("Selecione uma campanha");
    fireEvent.change(p.getByLabelText("Campanha do PIX por equipe"), { target: { value: "2" } });
    expect(await p.findByText(/Crie as equipes \(ex\.: Alta Performance, Impulso\)/)).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("tudo vazio avisa 'Preencha ao menos uma faixa'; erro de leitura aparece na tela", async () => {
    const ch = abrir((c) => (c.url === "/api/premiacao/campanhas/2/pix-equipe" ? json({ ok: true, equipes: [{ id: 5, nome: "Sem preset", membros: [], faixas: [] }] }) : undefined));
    await carregada();
    const p = cartao("PIX diário por equipe");
    fireEvent.change(p.getByLabelText("Campanha do PIX por equipe"), { target: { value: "2" } });
    await p.findByText("Nenhum agente — atribua na seção Grupos");
    fireEvent.click(p.getByRole("button", { name: "Salvar PIX diário" }));
    expect(await p.findByText("Preencha ao menos uma faixa")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("erro ao ler a grade aparece na tela", async () => {
    abrir((c) => (c.url === "/api/premiacao/campanhas/1/pix-equipe" ? json({ ok: false, error: "tabela ausente" }, 500) : undefined));
    await carregada();
    const p = cartao("PIX diário por equipe");
    fireEvent.change(p.getByLabelText("Campanha do PIX por equipe"), { target: { value: "1" } });
    expect(await p.findByText("tabela ausente")).toBeTruthy();
  });
});

describe("Premiação: unificar campanhas", () => {
  it("valida duas campanhas diferentes e manda os ids em número", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Unificar campanhas");
    await b.findByText("⟷");
    fireEvent.click(b.getByRole("button", { name: "Vincular" }));
    expect(await b.findByText("Selecione duas campanhas diferentes.")).toBeTruthy();
    fireEvent.change(b.getByLabelText("Campanha A"), { target: { value: "1" } });
    fireEvent.change(b.getByLabelText("Campanha B"), { target: { value: "1" } });
    fireEvent.click(b.getByRole("button", { name: "Vincular" }));
    expect(escritas(ch)).toEqual([]);
    fireEvent.change(b.getByLabelText("Campanha B"), { target: { value: "2" } });
    fireEvent.click(b.getByRole("button", { name: "Vincular" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).metodo).toBe("POST");
    expect(ultima(ch).url).toBe("/api/premiacao/campanha-links");
    expect(corpo(ultima(ch))).toEqual({ campanha_a_id: 1, campanha_b_id: 2 });
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanha-links")).toBe(2));
    expect(gets(ch, "/api/premiacao/campanhas")).toBe(1);
  });

  it("erro do servidor ao vincular aparece na tela", async () => {
    abrir((c) => (c.metodo === "POST" ? json({ error: "Selecione duas campanhas diferentes" }, 400) : undefined));
    await carregada();
    const b = cartao("Unificar campanhas");
    fireEvent.change(b.getByLabelText("Campanha A"), { target: { value: "1" } });
    fireEvent.change(b.getByLabelText("Campanha B"), { target: { value: "2" } });
    fireEvent.click(b.getByRole("button", { name: "Vincular" }));
    expect(await b.findByText("Selecione duas campanhas diferentes")).toBeTruthy();
  });

  it("desvincular pede confirmação; cancelar não chama a API", async () => {
    const ch = abrir();
    await carregada();
    const b = cartao("Unificar campanhas");
    await b.findByText("⟷");
    confirmar.mockReturnValue(false);
    fireEvent.click(b.getByRole("button", { name: "Desvincular Março 2026 e Abril 2026" }));
    expect(confirmar).toHaveBeenCalledWith("Desvincular estas campanhas?");
    expect(escritas(ch)).toEqual([]);
    confirmar.mockReturnValue(true);
    fireEvent.click(b.getByRole("button", { name: "Desvincular Março 2026 e Abril 2026" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(ultima(ch).metodo).toBe("DELETE");
    expect(ultima(ch).url).toBe("/api/premiacao/campanha-links/9");
    await waitFor(() => expect(gets(ch, "/api/premiacao/campanha-links")).toBe(2));
  });
});

describe("Premiação: upload de recebimentos", () => {
  const csv = () => new File(["RGM;Valor Pago\n1;2"], "rec.csv", { type: "text/csv" });

  it("escolher o arquivo não envia; Enviar CSV manda file e mes_ref e mostra o resultado", async () => {
    const ch = abrir((c) => (c.url === "/api/recebimentos/upload" ? json({ ok: true, rows: 42 }) : undefined));
    await carregada();
    const b = cartao("Upload de recebimentos");
    const botao = b.getByRole("button", { name: "Enviar CSV" }) as HTMLButtonElement;
    expect(botao.disabled).toBe(true);
    fireEvent.change(b.getByPlaceholderText("Ex: Março 2026"), { target: { value: "Março 2026" } });
    fireEvent.change(b.getByLabelText("Arquivo CSV de recebimentos"), { target: { files: [csv()] } });
    expect(escritas(ch)).toEqual([]);
    fireEvent.click(botao);
    expect(await b.findByText("Upload concluído: 42 linhas importadas")).toBeTruthy();
    const e = ultima(ch);
    expect(e.metodo).toBe("POST");
    expect(e.url).toBe("/api/recebimentos/upload");
    expect(e.formulario?.get("mes_ref")).toBe("Março 2026");
    expect((e.formulario?.get("file") as File).name).toBe("rec.csv");
    expect(e.corpo).toBeNull();
    expect((b.getByRole("button", { name: "Enviar CSV" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("recusa do servidor mostra o motivo; falha de rede mostra 'Erro de conexão'", async () => {
    let rede = false;
    abrir((c) => {
      if (c.url !== "/api/recebimentos/upload") return undefined;
      if (rede) throw new TypeError("Failed to fetch");
      return json({ ok: false, error: "Colunas obrigatórias não encontradas no cabeçalho do CSV: Turma." }, 400);
    });
    await carregada();
    const b = cartao("Upload de recebimentos");
    fireEvent.change(b.getByLabelText("Arquivo CSV de recebimentos"), { target: { files: [csv()] } });
    fireEvent.click(b.getByRole("button", { name: "Enviar CSV" }));
    expect(await b.findByText("Colunas obrigatórias não encontradas no cabeçalho do CSV: Turma.")).toBeTruthy();
    rede = true;
    fireEvent.change(b.getByLabelText("Arquivo CSV de recebimentos"), { target: { files: [csv()] } });
    fireEvent.click(b.getByRole("button", { name: "Enviar CSV" }));
    expect(await b.findByText("Erro de conexão")).toBeTruthy();
  });
});
