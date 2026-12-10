import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../App";
import { SEM_PERMISSAO } from "../api";
import type { Me } from "../me";
import { relogio } from "./precos-bwipo/relogio";
import type { Duplicatas, JobPos, Painel, PreviewGrad, PreviewPos } from "./precos-bwipo/tipos";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// ── Respostas falsas ────────────────────────────────────────────────────────

const BE = "BALCAO ESTRATEGICO";
const AP = "APROVADOS";
const P30 = "PROMO 30";

const PAINEL: Painel = {
  ok: true,
  canal: BE,
  subiu: 1,
  caiu: 1,
  igual: 1234,
  linhas: [
    { curso: "Administração", grau: "Bacharelado", label: "x", base: 300, desconto: 30, final: 210, anterior: 200, delta: 5, menor_6m: 200, quando: null },
    { curso: "Pedagogia", grau: "Licenciatura", label: "x", base: 300, desconto: 40, final: 180, anterior: 184.6, delta: -2.5, menor_6m: 180, quando: null },
    { curso: "Zootecnia", grau: "Bacharelado", label: "x", base: 400, desconto: 25, final: 300, anterior: 300, delta: 0, menor_6m: 300, quando: null },
    { curso: "Direito", grau: "Bacharelado", label: "x", base: 600, desconto: 10, final: 500, anterior: null, delta: null, menor_6m: 500, quando: null },
  ],
  canais: [
    { canal: P30, label: "Promo 30" },
    { canal: AP, label: "Aprovados" },
    { canal: BE, label: "Balcão estratégico" },
  ],
  snapshots: [],
};

const PREVIEW: PreviewGrad = {
  ok: true,
  cursos: 3,
  atualizar: 1,
  criar: 1,
  pular: 1,
  canais: [
    { canal: BE, label: "Balcão Estratégico" },
    { canal: AP, label: "Mar Aberto" },
    { canal: P30, label: "Promo 30" },
  ],
  conflitos: [],
  ignorados: [{ curso: "Logística (4.0)" }],
  linhas: [
    {
      chave: "administracao|bacharelado", curso: "Administração", grau: "Bacharelado", sub: "Digital", base: 300, desconto: 30, final: 200,
      acao: "atualizar", aviso: null, nome_planilha: "Administração", produto: "Administração",
      cotas: [
        { canal: BE, label: "Balcão Estratégico", desconto: 30, final: 200 },
        { canal: AP, label: "Mar Aberto", desconto: 20, final: 250 },
        { canal: P30, label: "Promo 30", desconto: 30, final: 210 },
      ],
    },
    {
      chave: "pedagogia|licenciatura", curso: "Pedagogia", grau: "Licenciatura", sub: "Semipresencial", base: 300, desconto: 30, final: 180,
      acao: "criar", aviso: "Pedagogia EAD", nome_planilha: "PEDAGOGIA", produto: null,
      cotas: [
        { canal: BE, label: "Balcão Estratégico", desconto: 30, final: 180 },
        { canal: AP, label: "Mar Aberto", desconto: 20, final: 220 },
      ],
    },
    {
      chave: "cst em logistica|tecnologo", curso: "Cst Em Logística", grau: "Tecnólogo", sub: "Digital", base: 200, desconto: 25, final: 150,
      acao: "pular", aviso: null, nome_planilha: "Cst Em Logística", produto: null,
      cotas: [{ canal: BE, label: "Balcão Estratégico", desconto: 25, final: 150 }],
    },
  ],
};

const PREVIEW_POS: PreviewPos = {
  ok: true,
  cursos: 3,
  atualizar: 2,
  sem_produto: 1,
  inativos: 2,
  sem_sku: ["MBA X"],
  conflitos: [],
  canais: [
    { canal: "POS 40", label: "Pós 40%" },
    { canal: "POS 50", label: "Pós 50%" },
  ],
  amostra: { produto: "MBA Gestão", level: "POSTGRADUATE", cotas: ["POS 40"] },
  linhas: [
    { sku: "SKU1", curso: "MBA Gestão", duracao: "12 meses", base: 100, desconto: 40, final: 60, acao: "atualizar", produto: "MBA Gestão" },
    { sku: "SKU2", curso: "MBA RH", duracao: "18 meses", base: 100, desconto: 40, final: 60, acao: "atualizar", produto: "MBA RH" },
    { sku: "SKU3", curso: "MBA Novo", duracao: "12 meses", base: 100, desconto: 40, final: 60, acao: "sem_produto", produto: null },
  ],
};

const CAMPOS_WIX = [
  { key: "valor", label: "Valor" },
  { key: "mix", label: "Mix" },
];

const DUPLICATAS: Duplicatas = {
  ok: true,
  apagar: [
    { id: 11, nome: "Cst Em Direito", sku: "CstEmDireitoEAD", preco: 199.9, grau: "Bacharelado", mantem_id: 1, mantem_nome: "Direito" },
    { id: 12, nome: "Pedagogia (4.0)", sku: "Pedagogia(4.0)EAD", preco: 150, grau: "Licenciatura", mantem_id: 2, mantem_nome: "Pedagogia" },
  ],
  outros: [{ id: 13, nome: "Cst Em Gestão", sku: "ABC", preco: 1, grau: "Tecnólogo", mantem_id: 3, mantem_nome: "Gestão" }],
  sem_base: [{ id: 14, nome: "Cst Em Nada", sku: "", preco: 1, grau: "Tecnólogo", mantem_id: null, mantem_nome: null }],
};

function me(opcoes: { admin?: boolean; temPagina?: boolean } = {}): Me {
  const admin = opcoes.admin ?? true;
  const paginas = opcoes.temPagina === false ? ["dashboard"] : ["dashboard", "precos_bwipo"];
  return {
    user_id: 1,
    username: admin ? "adm" : "ana",
    role: admin ? "admin" : "viewer",
    categoria: null,
    display_name: admin ? "Adm" : "Ana",
    nav: {
      is_admin: admin,
      is_comercial: false,
      is_suporte_comercial: false,
      pagina_inicial: "dashboard",
      paginas,
      secoes: { comercial: opcoes.temPagina !== false },
      grupos: { comercial: opcoes.temPagina === false ? [] : ["precos_bwipo"] },
    },
  };
}

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

type Corpo = Record<string, string> | string | null;

interface Chamada {
  url: string;
  metodo: string;
  corpo: Corpo;
  headers: Record<string, string>;
}

let chamadas: Chamada[];
let esperas: number[];

type Rota = (url: string, corpo: Corpo) => Response | Promise<Response>;

interface Opcoes {
  admin?: boolean;
  temPagina?: boolean;
  painel?: Rota;
  preview?: Rota;
  aplicar?: Rota;
  site?: Rota;
  grad?: Rota;
  salesbot?: Rota;
  posPreview?: Rota;
  posAplicar?: Rota;
  posStatus?: Rota;
  campos?: Rota;
  posSite?: Rota;
  duplicatas?: Rota;
  apagar?: Rota;
}

function corpoDe(body: unknown): Corpo {
  if (body == null) return null;
  if (body instanceof FormData) {
    const o: Record<string, string> = {};
    body.forEach((v, k) => {
      o[k] = typeof v === "string" ? v : `arquivo:${(v as File).name}`;
    });
    return o;
  }
  return String(body);
}

const ok = (corpo: unknown) => () => json(corpo);

function abrir(opcoes: Opcoes = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    const metodo = (init?.method || "GET").toUpperCase();
    const corpo = corpoDe(init?.body);
    chamadas.push({ url, metodo, corpo, headers: (init?.headers as Record<string, string>) || {} });
    if (url === "/api/me") return json(me({ admin: opcoes.admin, temPagina: opcoes.temPagina }));
    if (url === "/api/me/fixadas") return json({ fixadas: [], mais_usadas: [] });
    if (url === "/api/avisos/nao-lidos") return json({ count: 0 });
    const r = (rota: Rota | undefined, padrao: Rota) => (rota ?? padrao)(url, corpo);
    if (url.startsWith("/api/bwipo-precos/painel")) return r(opcoes.painel, ok(PAINEL));
    if (url === "/api/bwipo-precos/preview") return r(opcoes.preview, ok(PREVIEW));
    if (url === "/api/bwipo-precos/aplicar") return r(opcoes.aplicar, ok({ ok: true, snapshot_id: 42, resumo: {}, resultados: [] }));
    if (url === "/api/bwipo-precos/pos/preview") return r(opcoes.posPreview, ok(PREVIEW_POS));
    if (url === "/api/bwipo-precos/pos/aplicar") return r(opcoes.posAplicar, ok({ ok: true, job_id: "job 1", total: 2 }));
    if (url.startsWith("/api/bwipo-precos/pos/aplicar/")) return r(opcoes.posStatus, ok({}));
    if (url === "/api/bwipo-precos/duplicatas") return r(opcoes.duplicatas, ok(DUPLICATAS));
    if (url === "/api/bwipo-precos/duplicatas/apagar") return r(opcoes.apagar, ok({ ok: true, apagados: 0, erros: 0, resultados: [] }));
    if (url === "/api/atualizar_grad_canal") return r(opcoes.grad, ok({ atualizados: 0 }));
    if (url === "/api/atualizar_salesbot_canal") return r(opcoes.salesbot, ok({ atualizados: 0 }));
    if (/^\/api\/listar_campos_wix\d?_pos$/.test(url)) return r(opcoes.campos, ok(CAMPOS_WIX));
    if (/^\/api\/atualizar_wix\d?_pos_canais$/.test(url)) return r(opcoes.posSite, ok({ atualizados: 0 }));
    if (url === "/api/listar_campos_site_eduit_pos") return json([{ key: "valor", label: "valor" }]);
    if (url === "/api/atualizar_site_eduit_pos_canais") return r(opcoes.posSite, ok({ atualizados: 0 }));
    if (/^\/api\/atualizar_(wix\d?|site_eduit)_canal$/.test(url)) return r(opcoes.site, ok({ atualizados: 0 }));
    return json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={["/precos_bwipo"]} future={FUTURO_ROUTER}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

// ── Ajudantes ───────────────────────────────────────────────────────────────

const ARQ = new File(["x"], "precos grad.xlsx");
const ARQ_POS = new File(["y"], "precos pos.xlsx");

/** Textos do elemento separados por espaço, com espaços normais (o Intl usa espaço não separável). */
function txt(el: Element | null): string {
  if (!el) return "";
  const partes: string[] = [];
  const andar = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
  while (andar.nextNode()) partes.push(andar.currentNode.textContent ?? "");
  return partes.join(" ").replace(/\s+/g, " ").trim();
}

function secao(nome: string) {
  return within(screen.getByRole("region", { name: nome }));
}

function cartao(nome: string) {
  return within(screen.getByRole("group", { name: nome }));
}

function de(metodo: string, url: string) {
  return chamadas.filter((c) => c.metodo === metodo && c.url === url);
}

function escritas() {
  return chamadas.filter((c) => c.metodo !== "GET");
}

function getsPainel() {
  return chamadas.filter((c) => c.metodo === "GET" && c.url.startsWith("/api/bwipo-precos/painel")).map((c) => c.url);
}

function linhasLog() {
  return within(screen.getByRole("list", { name: "Log" }))
    .queryAllByRole("listitem")
    .map((li) => `${li.getAttribute("data-tipo")}|${txt(li.querySelector("[data-alvo]"))}|${txt(li.querySelector("[data-texto]"))}`);
}

function ultimaLog() {
  const l = linhasLog();
  return l[l.length - 1];
}

function situacao() {
  return txt(screen.getByRole("status", { name: "Situação da Graduação" }));
}

async function carregado() {
  // A tela é lazy: a primeira abertura do arquivo pode passar de 1 s com a suíte em paralelo.
  await waitFor(() => expect(cartao("Igual ao anterior").getByText("1.234")).toBeTruthy(), { timeout: 5000 });
}

async function comPlanilha(opcoes: Opcoes = {}) {
  abrir(opcoes);
  await carregado();
  fireEvent.change(screen.getByLabelText("Planilha de Graduação"), { target: { files: [ARQ] } });
  await screen.findByRole("button", { name: /Cursos da planilha/ });
  await waitFor(() => expect(screen.getByRole("button", { name: "Aplicar no CRM" })).toHaveProperty("disabled", false));
}

async function comPlanilhaPos(opcoes: Opcoes = {}) {
  abrir(opcoes);
  await carregado();
  fireEvent.change(screen.getByLabelText("Planilha de Pós-Graduação"), { target: { files: [ARQ_POS] } });
  await waitFor(() => expect(secao("Pós-Graduação").getByLabelText("Valor")).toBeTruthy());
}

function confirmar(resposta = true) {
  return vi.spyOn(window, "confirm").mockReturnValue(resposta);
}

function linhasHistorico() {
  const corpo = screen.getByRole("table", { name: "Histórico de preços" }).querySelector("tbody")!;
  return [...corpo.querySelectorAll("tr")].map((tr) => [...tr.querySelectorAll("td")].map((td) => txt(td)));
}

beforeEach(() => {
  esperas = [];
  vi.spyOn(relogio, "esperar").mockImplementation(async (ms: number) => {
    esperas.push(ms);
  });
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

// ── Painel e histórico ──────────────────────────────────────────────────────

describe("Preços dos cursos: painel e histórico", () => {
  it("abre com uma só leitura do painel (sem canal), os 3 indicadores e nenhuma escrita", async () => {
    abrir();
    await carregado();
    expect(getsPainel()).toEqual(["/api/bwipo-precos/painel"]);
    expect(txt(screen.getByRole("group", { name: "Mais barato" }))).toContain("1");
    expect(cartao("Mais caro").getByText("1")).toBeTruthy();
    expect(escritas()).toEqual([]);
    // A tela não repete o título (a barra de cima já mostra).
    expect(screen.getAllByRole("heading", { name: "Preços dos cursos" })).toHaveLength(1);
    // Nenhuma rota de site, IA, Pós ou duplicatas sem clique.
    expect(chamadas.filter((c) => c.url.startsWith("/api/") && !/^\/api\/(me|avisos|bwipo-precos\/painel)/.test(c.url))).toEqual([]);
  });

  it("cotas do histórico: Balcão Estratégico, Mar Aberto e as demais por nome; começa no Estratégico", async () => {
    abrir();
    await carregado();
    const sel = screen.getByLabelText("Cota do histórico") as HTMLSelectElement;
    expect([...sel.options].map((o) => [o.value, o.text])).toEqual([
      [BE, "Balcão Estratégico"],
      [AP, "Mar Aberto"],
      [P30, "Promo 30"],
    ]);
    expect(sel.value).toBe(BE);
  });

  it("tabela: ordem padrão pelo final (maior primeiro), variação com sinal e menor em 6 meses", async () => {
    abrir();
    await carregado();
    expect(linhasHistorico()).toEqual([
      ["Direito", "Bacharelado", "R$ 500,00", "—", "é o menor"],
      ["Zootecnia", "Bacharelado", "R$ 300,00", "0%", "é o menor"],
      ["Administração", "Bacharelado", "R$ 210,00", "+5%", "R$ 200,00"],
      ["Pedagogia", "Licenciatura", "R$ 180,00", "-2,5%", "é o menor"],
    ]);
  });

  it("trocar a cota busca o painel daquela cota, uma vez", async () => {
    abrir();
    await carregado();
    fireEvent.change(screen.getByLabelText("Cota do histórico"), { target: { value: P30 } });
    await waitFor(() => expect(getsPainel()).toEqual(["/api/bwipo-precos/painel", "/api/bwipo-precos/painel?canal=PROMO%2030"]));
  });

  it("trocar a cota não mostra os números da anterior enquanto a nova carrega", async () => {
    let soltar!: (r: Response) => void;
    abrir({ painel: (url) => (url.includes("canal=") ? new Promise<Response>((ok) => (soltar = ok)) : json(PAINEL)) });
    await carregado();
    fireEvent.change(screen.getByLabelText("Cota do histórico"), { target: { value: P30 } });
    await waitFor(() => expect(screen.getByText("Carregando…")).toBeTruthy());
    expect(linhasHistorico()).toEqual([]);
    expect(cartao("Igual ao anterior").getByText("—")).toBeTruthy();
    expect((screen.getByLabelText("Cota do histórico") as HTMLSelectElement).value).toBe(P30);
    soltar(json({ ...PAINEL, canal: P30, igual: 7, linhas: [PAINEL.linhas[0]] }));
    await waitFor(() => expect(cartao("Igual ao anterior").getByText("7")).toBeTruthy());
    expect(linhasHistorico().map((l) => l[0])).toEqual(["Administração"]);
  });

  it("depois de gravar com outra cota escolhida, relê o painel daquela cota", async () => {
    abrir({ aplicar: ok({ ok: true, snapshot_id: 1, resumo: {}, resultados: [] }) });
    await carregado();
    fireEvent.change(screen.getByLabelText("Cota do histórico"), { target: { value: P30 } });
    await waitFor(() => expect(getsPainel()).toHaveLength(2));
    fireEvent.change(screen.getByLabelText("Planilha de Graduação"), { target: { files: [ARQ] } });
    await waitFor(() => expect(screen.getByRole("button", { name: "Só gravar histórico" })).toHaveProperty("disabled", false));
    confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Só gravar histórico" }));
    await waitFor(() => expect(getsPainel()).toHaveLength(3));
    expect(getsPainel()[2]).toBe("/api/bwipo-precos/painel?canal=PROMO%2030");
  });

  it("filtro, busca e ordenação ficam no navegador", async () => {
    abrir();
    await carregado();
    const filtro = screen.getByLabelText("Filtro do histórico");
    const nomes = () => linhasHistorico().map((l) => l[0]);
    fireEvent.change(filtro, { target: { value: "subiu" } });
    expect(nomes()).toEqual(["Administração"]);
    fireEvent.change(filtro, { target: { value: "caiu" } });
    expect(nomes()).toEqual(["Pedagogia"]);
    fireEvent.change(filtro, { target: { value: "igual" } });
    expect(nomes()).toEqual(["Zootecnia"]);
    fireEvent.change(filtro, { target: { value: "acima" } });
    expect(nomes()).toEqual(["Administração"]);
    fireEvent.change(filtro, { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Buscar no histórico"), { target: { value: "licen" } });
    expect(nomes()).toEqual(["Pedagogia"]);
    fireEvent.change(screen.getByLabelText("Buscar no histórico"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: /^Curso/ }));
    expect(nomes()).toEqual(["Zootecnia", "Pedagogia", "Direito", "Administração"]);
    fireEvent.click(screen.getByRole("button", { name: /^Curso/ }));
    expect(nomes()).toEqual(["Administração", "Direito", "Pedagogia", "Zootecnia"]);
    // Variação: nulos sempre no fim.
    fireEvent.click(screen.getByRole("button", { name: /^Vs anterior/ }));
    expect(nomes()).toEqual(["Administração", "Zootecnia", "Pedagogia", "Direito"]);
    expect(getsPainel()).toHaveLength(1);
  });

  it("sem snapshot: avisa", async () => {
    abrir({ painel: ok({ ...PAINEL, linhas: [], subiu: 0, caiu: 0, igual: 0 }) });
    expect(await screen.findByText("Ainda não há snapshot.")).toBeTruthy();
  });

  it("erro do painel aparece no histórico", async () => {
    abrir({ painel: () => json({ ok: false, error: "Banco fora do ar" }, 500) });
    expect(await screen.findByText(/Banco fora do ar/)).toBeTruthy();
    expect(getsPainel()).toHaveLength(1);
  });

  it("403 mostra o aviso de permissão", async () => {
    abrir({ painel: () => json({ ok: false, error: "Sem permissão para preços do Bwipo." }, 403) });
    expect(await screen.findByText(new RegExp(SEM_PERMISSAO))).toBeTruthy();
  });

  it("usuário comum com a página vê a mesma tela (não há modo admin) e chama as mesmas rotas", async () => {
    abrir({ admin: false });
    await carregado();
    expect(screen.getByLabelText("Planilha de Graduação")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Procurar duplicatas" })).toBeTruthy();
    expect(getsPainel()).toEqual(["/api/bwipo-precos/painel"]);
  });

  it("sem a página: não abre e não chama o painel", async () => {
    abrir({ temPagina: false });
    await screen.findByText("Tela não encontrada");
    expect(getsPainel()).toEqual([]);
  });
});

// ── Graduação: planilha ─────────────────────────────────────────────────────

describe("Preços dos cursos: planilha de Graduação", () => {
  it("antes da planilha, as ações ficam desligadas", async () => {
    abrir();
    await carregado();
    for (const nome of ["Aplicar no CRM", "Só gravar histórico", "Atualizar a IA"])
      expect(screen.getByRole("button", { name: nome })).toHaveProperty("disabled", true);
    expect(secao("Graduação").getByRole("button", { name: "Atualizar este site" })).toHaveProperty("disabled", true);
  });

  it("lê a planilha (POST /preview com o arquivo), sugere Estratégico e Mar Aberto e registra no log", async () => {
    await comPlanilha();
    expect(de("POST", "/api/bwipo-precos/preview").map((c) => c.corpo)).toEqual([{ file: "arquivo:precos grad.xlsx" }]);
    expect(screen.getByText("precos grad.xlsx")).toBeTruthy();
    const cotas = within(screen.getByRole("group", { name: "Cotas de todos os cursos" }));
    expect(cotas.getByRole("button", { name: "Remover Balcão Estratégico" })).toBeTruthy();
    expect(cotas.getByRole("button", { name: "Remover Mar Aberto" })).toBeTruthy();
    expect(cotas.queryByRole("button", { name: "Remover Promo 30" })).toBeNull();
    expect((screen.getByLabelText("Canal do site") as HTMLSelectElement).value).toBe(AP);
    expect((screen.getByLabelText("Canal da IA") as HTMLSelectElement).value).toBe(AP);
    expect([...(screen.getByLabelText("Canal da IA") as HTMLSelectElement).options].map((o) => o.text)).toEqual([
      "Canal da IA",
      "Preço SIAA (sem desconto)",
      "Balcão Estratégico",
      "Mar Aberto",
      "Promo 30",
    ]);
    expect(linhasLog()).toEqual([
      "info|Planilha|1 linha ignorada (Cst Em / 4.0 do mesmo curso): Logística (4.0)",
      "erro|Planilha|1 curso com nome Cst Em / 4.0 sem produto no CRM: não serão criados.",
    ]);
    expect(situacao()).toBe("");
    expect(txt(screen.getByRole("button", { name: /Cursos da planilha/ }))).toContain("3 cursos");
    expect(screen.getByRole("button", { name: /Cursos da planilha/ }).getAttribute("aria-expanded")).toBe("false");
  });

  it("enquanto lê, mostra o aviso e as ações ficam desligadas", async () => {
    let soltar!: (r: Response) => void;
    abrir({ preview: () => new Promise<Response>((ok) => (soltar = ok)) });
    await carregado();
    fireEvent.change(screen.getByLabelText("Planilha de Graduação"), { target: { files: [ARQ] } });
    await waitFor(() => expect(situacao()).toBe("Lendo planilha e cruzando com o CRM…"));
    expect(screen.getByRole("button", { name: "Aplicar no CRM" })).toHaveProperty("disabled", true);
    soltar(json(PREVIEW));
    await waitFor(() => expect(screen.getByRole("button", { name: "Aplicar no CRM" })).toHaveProperty("disabled", false));
  });

  it("erro ao ler a planilha aparece na situação e nada fica liberado", async () => {
    abrir({ preview: () => json({ ok: false, error: "Falta a coluna CANAL." }, 400) });
    await carregado();
    fireEvent.change(screen.getByLabelText("Planilha de Graduação"), { target: { files: [ARQ] } });
    await waitFor(() => expect(situacao()).toBe("Falta a coluna CANAL."));
    expect(screen.getByRole("button", { name: "Aplicar no CRM" })).toHaveProperty("disabled", true);
  });

  it("cotas: tirar, pôr de volta pelo + e menu só com as que faltam", async () => {
    await comPlanilha();
    const cotas = () => within(screen.getByRole("group", { name: "Cotas de todos os cursos" }));
    fireEvent.click(cotas().getByRole("button", { name: "Remover Mar Aberto" }));
    expect(cotas().queryByRole("button", { name: "Remover Mar Aberto" })).toBeNull();
    fireEvent.click(cotas().getByRole("button", { name: "Adicionar cota para todos" }));
    const menu = within(screen.getByRole("menu"));
    expect(menu.getAllByRole("menuitem").map((b) => b.textContent)).toEqual(["Mar Aberto", "Promo 30"]);
    fireEvent.click(menu.getByRole("menuitem", { name: "Promo 30" }));
    expect(screen.queryByRole("menu")).toBeNull();
    expect(cotas().getByRole("button", { name: "Remover Promo 30" })).toBeTruthy();
    fireEvent.click(cotas().getByRole("button", { name: "Remover Balcão Estratégico" }));
    fireEvent.click(cotas().getByRole("button", { name: "Remover Promo 30" }));
    expect(cotas().getByText("Nenhuma cota escolhida. Use o + para adicionar.")).toBeTruthy();
    // Todas escolhidas: o menu avisa.
    for (const n of ["Balcão Estratégico", "Mar Aberto", "Promo 30"]) {
      fireEvent.click(cotas().getByRole("button", { name: "Adicionar cota para todos" }));
      fireEvent.click(within(screen.getByRole("menu")).getByRole("menuitem", { name: n }));
    }
    fireEvent.click(cotas().getByRole("button", { name: "Adicionar cota para todos" }));
    expect(within(screen.getByRole("menu")).getByText("Nenhuma outra cota na planilha.")).toBeTruthy();
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("menu")).toBeNull();
  });

  it("cursos: lista com cotas, selos, avisos e cota só de um curso", async () => {
    await comPlanilha();
    fireEvent.click(screen.getByRole("button", { name: /Cursos da planilha/ }));
    const adm = within(screen.getByRole("listitem", { name: "Administração" }));
    expect(adm.getByText("Atualizar")).toBeTruthy();
    expect(adm.getByText("Bacharelado · Digital")).toBeTruthy();
    expect(txt(adm.getAllByRole("group")[0])).toBe("Balcão Estratégico R$ 200,00 30%");
    expect(txt(adm.getAllByRole("group")[1])).toBe("Mar Aberto R$ 250,00 20%");
    const ped = within(screen.getByRole("listitem", { name: "Pedagogia" }));
    expect(ped.getByText("Criar")).toBeTruthy();
    expect(ped.getByText("Parecido com Pedagogia EAD")).toBeTruthy();
    expect(ped.getByText("Na planilha: PEDAGOGIA")).toBeTruthy();
    const log = within(screen.getByRole("listitem", { name: "Cst Em Logística" }));
    expect(log.getByText("Pular")).toBeTruthy();
    // Cota que o curso não tem aparece com o código do canal e sem valor (como a antiga).
    expect(txt(log.getAllByRole("group")[1])).toBe("APROVADOS —");
    // Cota só deste curso.
    fireEvent.click(adm.getByRole("button", { name: "Adicionar bolsa só neste curso" }));
    expect(within(screen.getByRole("menu")).getAllByRole("menuitem").map((b) => b.textContent)).toEqual(["Promo 30"]);
    fireEvent.click(within(screen.getByRole("menu")).getByRole("menuitem", { name: "Promo 30" }));
    expect(txt(adm.getAllByRole("group")[2])).toBe("Promo 30 R$ 210,00 30%");
    expect(ped.queryByText("Promo 30")).toBeNull();
    fireEvent.click(adm.getByRole("button", { name: "Tirar Promo 30 deste curso" }));
    expect(adm.queryByText("Promo 30")).toBeNull();
  });

  it("busca de cursos abre a lista e conta", async () => {
    await comPlanilha();
    fireEvent.change(screen.getByLabelText("Buscar curso"), { target: { value: "peda" } });
    expect(screen.getByRole("button", { name: /Cursos da planilha/ }).getAttribute("aria-expanded")).toBe("true");
    expect(txt(screen.getByRole("button", { name: /Cursos da planilha/ }))).toContain("1 de 3");
    expect(screen.getAllByRole("listitem", { name: /./ }).filter((li) => li.closest("[aria-label='Cursos']"))).toHaveLength(1);
    fireEvent.change(screen.getByLabelText("Buscar curso"), { target: { value: "zzz" } });
    expect(screen.getByText("Nenhum curso com esse nome.")).toBeTruthy();
  });

  it("resumo da planilha: mesmos números e frases da antiga, com o histórico do Estratégico", async () => {
    await comPlanilha();
    const r = secao("Resumo da planilha");
    expect(txt(r.getByRole("group", { name: "Cursos" }))).toBe("Cursos 3 1 para atualizar · 1 para criar · 1 pulados");
    expect(txt(r.getByRole("group", { name: "Mais barato" }))).toBe("Mais barato R$ 150,00 Cst Em Logística · 25%");
    expect(txt(r.getByRole("group", { name: "Mais caro" }))).toBe("Mais caro R$ 200,00 Administração · 30%");
    expect(txt(r.getByRole("group", { name: "Estratégico vs Mar Aberto" }))).toBe(
      "Estratégico vs Mar Aberto R$ 45,00 em média 19,1% abaixo · média R$ 176,67",
    );
    expect(r.getByText("O desconto de 30% cobre 2 cursos. Fora dele: Cst Em Logística (25%).")).toBeTruthy();
    expect(r.getByText("Ainda não existe no CRM: Pedagogia.")).toBeTruthy();
    expect(
      r.getByText(
        "Contra o último preço gravado do Balcão Estratégico: 1 ficam mais baratos, 0 mais caros e 1 iguais. Maior queda: Administração (-4,8%).",
      ),
    ).toBeTruthy();
    // Com outra cota no histórico, a frase do Estratégico some.
    fireEvent.change(screen.getByLabelText("Cota do histórico"), { target: { value: P30 } });
    await waitFor(() => expect(secao("Resumo da planilha").queryByText(/Contra o último preço/)).toBeNull());
  });
});

// ── Graduação: aplicar ──────────────────────────────────────────────────────

describe("Preços dos cursos: aplicar no CRM e histórico", () => {
  const RESPOSTA = {
    ok: true,
    snapshot_id: 42,
    resumo: { ok: 2, erro: 1, pulado: 1 },
    resultados: [
      { curso: "Administração", grau: "Bacharelado", ok: true, acao: "atualizado" },
      { curso: "Pedagogia", grau: "Licenciatura", ok: true },
      { curso: "Direito", grau: "", ok: false, acao: "erro", erro: "HTTP 500" },
    ],
  };

  it("cancelar a confirmação não grava nada", async () => {
    await comPlanilha();
    const c = confirmar(false);
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    expect(c).toHaveBeenCalledWith("Aplicar 3 cursos no CRM? Sobem: Balcão Estratégico, Mar Aberto. Grade e imagem ficam.");
    expect(escritas().filter((c) => c.url !== "/api/bwipo-precos/preview")).toEqual([]);
  });

  it("aplica com o mesmo corpo da antiga (cotas e cota por curso), registra e relê o painel", async () => {
    await comPlanilha({ aplicar: ok(RESPOSTA) });
    fireEvent.click(screen.getByRole("button", { name: /Cursos da planilha/ }));
    const adm = within(screen.getByRole("listitem", { name: "Administração" }));
    fireEvent.click(adm.getByRole("button", { name: "Adicionar bolsa só neste curso" }));
    fireEvent.click(within(screen.getByRole("menu")).getByRole("menuitem", { name: "Promo 30" }));
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    expect(c).toHaveBeenCalledWith(
      "Aplicar 3 cursos no CRM? Sobem: Balcão Estratégico, Mar Aberto (e cotas marcadas por curso). Grade e imagem ficam.",
    );
    await waitFor(() => expect(situacao()).toBe("Aplicado. 2 ok, 1 erro, 1 pulados."));
    expect(de("POST", "/api/bwipo-precos/aplicar").map((x) => x.corpo)).toEqual([
      {
        file: "arquivo:precos grad.xlsx",
        somente_historico: "0",
        canais: JSON.stringify([BE, AP]),
        por_curso: JSON.stringify({ "administracao|bacharelado": [P30] }),
      },
    ]);
    expect(linhasLog().slice(2)).toEqual([
      "info|CRM|Começou. 3 cursos. Cotas: Balcão Estratégico, Mar Aberto (e cotas marcadas por curso).",
      "ok|CRM|Administração · Bacharelado — atualizado",
      "ok|CRM|Pedagogia · Licenciatura — ok",
      "erro|CRM|Direito — HTTP 500",
      "erro|CRM|Fechou. 2 ok, 1 erro, 1 pulados.",
    ]);
    await waitFor(() =>
      expect(getsPainel()).toEqual(["/api/bwipo-precos/painel", "/api/bwipo-precos/painel?canal=BALCAO%20ESTRATEGICO"]),
    );
  });

  it("só gravar histórico: outra confirmação e somente_historico=1", async () => {
    await comPlanilha({ aplicar: ok({ ok: true, snapshot_id: 42, resumo: {}, resultados: [] }) });
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Só gravar histórico" }));
    expect(c).toHaveBeenCalledWith("Gravar o histórico de 3 cursos, sem mexer no CRM?");
    await waitFor(() => expect(situacao()).toBe("Histórico 42 gravado."));
    expect(de("POST", "/api/bwipo-precos/aplicar")[0].corpo).toMatchObject({ somente_historico: "1" });
    expect(linhasLog().slice(2)).toEqual(["info|Histórico|Gravando 3 cursos, sem mexer no CRM.", "ok|Histórico|Gravado. Snapshot 42."]);
  });

  it("sem cota escolhida: avisa e não pergunta nem grava", async () => {
    await comPlanilha();
    const cotas = within(screen.getByRole("group", { name: "Cotas de todos os cursos" }));
    fireEvent.click(cotas.getByRole("button", { name: "Remover Balcão Estratégico" }));
    fireEvent.click(cotas.getByRole("button", { name: "Remover Mar Aberto" }));
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    expect(c).not.toHaveBeenCalled();
    expect(situacao()).toBe("Escolha ao menos uma cota para subir.");
    expect(ultimaLog()).toBe("erro|CRM|Nenhuma cota escolhida.");
    expect(de("POST", "/api/bwipo-precos/aplicar")).toEqual([]);
  });

  it("erro do servidor: situação e log, sem reler o painel; botões desligados durante a execução", async () => {
    let soltar!: (r: Response) => void;
    await comPlanilha({ aplicar: () => new Promise<Response>((ok) => (soltar = ok)) });
    confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    await waitFor(() => expect(situacao()).toBe("Atualizando o CRM… pode levar alguns minutos."));
    for (const nome of ["Aplicar no CRM", "Só gravar histórico", "Atualizar a IA"])
      expect(screen.getByRole("button", { name: nome })).toHaveProperty("disabled", true);
    expect(screen.getByLabelText("Canal do site")).toHaveProperty("disabled", true);
    soltar(json({ ok: false, error: "Bwipo fora do ar" }, 502));
    await waitFor(() => expect(situacao()).toBe("Bwipo fora do ar"));
    expect(ultimaLog()).toBe("erro|CRM|Bwipo fora do ar");
    await waitFor(() => expect(screen.getByRole("button", { name: "Aplicar no CRM" })).toHaveProperty("disabled", false));
    expect(getsPainel()).toHaveLength(1);
  });
});

// ── Sites e IA ──────────────────────────────────────────────────────────────

describe("Preços dos cursos: sites e IA", () => {
  it("atualiza o site escolhido com o canal do site (confirmação, corpo e log iguais)", async () => {
    await comPlanilha({
      site: ok({
        atualizados: 1,
        iguais: 2,
        erros: 1,
        linhas: [
          { chave: "adm-bach", de: 199, para: 200, ok: true, dur_de: "4 anos", dur_para: "5 anos" },
          { chave: "ped-lic", de: null, para: 180, ok: false, erro: "timeout" },
        ],
        duracao_ambigua: ["direito"],
        sem_chave: ["zoo"],
        sem_preco: ["a", "b"],
        ultimo_erro: "timeout final",
      }),
    });
    const c = confirmar();
    fireEvent.click(secao("Graduação").getByRole("button", { name: "Atualizar este site" }));
    expect(c).toHaveBeenCalledWith("Atualizar Site Cruzeiro com o valor com desconto do canal Mar Aberto?");
    await waitFor(() => expect(situacao()).toBe("Site Cruzeiro: 1 atualizados, 2 iguais, 1 erro, 2 fora da planilha"));
    expect(de("POST", "/api/atualizar_wix_canal").map((x) => x.corpo)).toEqual([{ file: "arquivo:precos grad.xlsx", canal: AP }]);
    expect(linhasLog().slice(2)).toEqual([
      "info|Site Cruzeiro|Começou. O valor é o valor com desconto do canal Mar Aberto.",
      "ok|Site Cruzeiro|adm-bach: 199 → 200 · duração 4 anos → 5 anos",
      "erro|Site Cruzeiro|ped-lic: — → 180. timeout",
      "info|Site Cruzeiro|Duração não alterada (mais de uma na planilha): direito",
      "erro|Site Cruzeiro|Sem chave no site: zoo",
      "erro|Site Cruzeiro|Fechou. 1 atualizados, 2 iguais, 1 erro.",
      "erro|Site Cruzeiro|timeout final",
    ]);
  });

  it("eduit.com.br com o Preço SIAA vai para a rota do eduit", async () => {
    await comPlanilha({ site: ok({ atualizados: 3 }) });
    fireEvent.change(screen.getByLabelText("Site"), { target: { value: "eduit" } });
    fireEvent.change(screen.getByLabelText("Canal do site"), { target: { value: "__SIAA__" } });
    const c = confirmar();
    fireEvent.click(secao("Graduação").getByRole("button", { name: "Atualizar este site" }));
    expect(c).toHaveBeenCalledWith("Atualizar eduit.com.br com o PREÇO SIAA, sem desconto e sem cota?");
    await waitFor(() => expect(situacao()).toBe("eduit.com.br: 3 atualizados"));
    expect(de("POST", "/api/atualizar_site_eduit_canal").map((x) => x.corpo)).toEqual([{ file: "arquivo:precos grad.xlsx", canal: "__SIAA__" }]);
  });

  it("sem canal do site: avisa, sem confirmação nem gravação", async () => {
    await comPlanilha();
    fireEvent.change(screen.getByLabelText("Canal do site"), { target: { value: "" } });
    const c = confirmar();
    fireEvent.click(secao("Graduação").getByRole("button", { name: "Atualizar este site" }));
    expect(c).not.toHaveBeenCalled();
    expect(situacao()).toBe("Escolha o canal do site ao lado do botão.");
    expect(ultimaLog()).toBe("erro|Site Cruzeiro|Nenhum canal escolhido para o site.");
    expect(chamadas.filter((x) => x.url.includes("atualizar_wix"))).toEqual([]);
  });

  it("erro do site aparece na situação e no log", async () => {
    await comPlanilha({ site: () => json({ error: "Wix recusou" }, 500) });
    confirmar();
    fireEvent.click(secao("Graduação").getByRole("button", { name: "Atualizar este site" }));
    await waitFor(() => expect(situacao()).toBe("Site Cruzeiro: Wix recusou"));
    expect(ultimaLog()).toBe("erro|Site Cruzeiro|Wix recusou");
  });

  it("Atualizar a IA: confirmação, IA e depois Salesbot com o mesmo canal", async () => {
    await comPlanilha({
      grad: ok({ atualizados: 2, iguais: 1, linhas: [{ chave: "adm", de: 1, para: 2, ok: true }] }),
      salesbot: ok({ atualizados: 1, erros: 1, ultimo_erro: "sem curso" }),
    });
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar a IA" }));
    expect(c).toHaveBeenCalledWith(
      "Atualizar a base da IA com o valor com desconto do canal Mar Aberto? O curso que já existe troca o preço em documents_precos e em cursos_salesbot, no Postgres e no Supabase.",
    );
    await waitFor(() => expect(situacao()).toBe("Salesbot: 1 atualizados, 1 erro"));
    const corpo = { file: "arquivo:precos grad.xlsx", canal: AP };
    expect(de("POST", "/api/atualizar_grad_canal").map((x) => x.corpo)).toEqual([corpo]);
    expect(de("POST", "/api/atualizar_salesbot_canal").map((x) => x.corpo)).toEqual([corpo]);
    const ordem = chamadas.map((x) => x.url).filter((u) => /grad_canal|salesbot_canal/.test(u));
    expect(ordem).toEqual(["/api/atualizar_grad_canal", "/api/atualizar_salesbot_canal"]);
    expect(linhasLog().slice(2)).toEqual([
      "info|IA|Começou. O valor é o valor com desconto do canal Mar Aberto.",
      "ok|IA|adm: 1 → 2",
      "ok|IA|Fechou. 2 atualizados, 1 iguais.",
      "info|Salesbot|Começou. Preço eduit 1 do curso que já existe.",
      "erro|Salesbot|Fechou. 1 atualizados, 1 erro.",
      "erro|Salesbot|sem curso",
    ]);
  });

  it("IA com erro: registra e segue para o Salesbot, como a antiga", async () => {
    await comPlanilha({ grad: () => json({ error: "Postgres caiu" }, 500), salesbot: ok({ atualizados: 4 }) });
    confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar a IA" }));
    await waitFor(() => expect(situacao()).toBe("Salesbot: 4 atualizados"));
    expect(linhasLog()).toContain("erro|IA|Postgres caiu");
    expect(de("POST", "/api/atualizar_salesbot_canal")).toHaveLength(1);
  });

  it("IA com 200 e corpo que não é JSON: segue como {} e roda o Salesbot, como a antiga", async () => {
    await comPlanilha({
      grad: () => new Response("<html>ok</html>", { status: 200, headers: { "Content-Type": "text/html" } }),
      salesbot: ok({ atualizados: 2 }),
    });
    confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar a IA" }));
    await waitFor(() => expect(situacao()).toBe("Salesbot: 2 atualizados"));
    expect(linhasLog()).toContain("ok|IA|Fechou. 0 atualizados.");
    expect(de("POST", "/api/atualizar_salesbot_canal")).toHaveLength(1);
  });

  it("IA sem canal: avisa e não grava", async () => {
    await comPlanilha();
    fireEvent.change(screen.getByLabelText("Canal da IA"), { target: { value: "" } });
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar a IA" }));
    expect(c).not.toHaveBeenCalled();
    expect(situacao()).toBe("Escolha o canal da IA ao lado do botão.");
    expect(de("POST", "/api/atualizar_grad_canal")).toEqual([]);
  });
});

// ── Pós ─────────────────────────────────────────────────────────────────────

describe("Preços dos cursos: Pós-Graduação", () => {
  it("lê a planilha de Pós, marca as cotas, registra e lê os campos do site", async () => {
    await comPlanilhaPos();
    const pos = secao("Pós-Graduação");
    expect(de("POST", "/api/bwipo-precos/pos/preview").map((c) => c.corpo)).toEqual([{ file: "arquivo:precos pos.xlsx" }]);
    expect(pos.getByText("3 cursos × duração. No CRM: 2 com produto, 1 sem produto (não são criados).")).toBeTruthy();
    expect(pos.getByLabelText("Pós 40%")).toHaveProperty("checked", true);
    expect(pos.getByLabelText("Pós 50%")).toHaveProperty("checked", true);
    expect((pos.getByLabelText("Canal do site da Pós") as HTMLSelectElement).value).toBe("");
    expect(pos.getByLabelText("Valor")).toHaveProperty("checked", true);
    expect(pos.getByLabelText("Mix")).toHaveProperty("checked", false);
    expect(chamadas.filter((c) => c.url.startsWith("/api/listar_campos")).map((c) => c.url)).toEqual(["/api/listar_campos_wix_pos"]);
    expect(linhasLog()).toEqual([
      "info|Pós|Planilha lida: 3 cursos × duração, 2 com produto no CRM, 1 sem produto.",
      "info|Pós|2 com STATUS_CRM Inativo: ficam de fora.",
      "erro|Pós|Sem SKU_CRM (ficam de fora): MBA X",
      "erro|Pós|Sem produto no CRM: SKU3",
      "info|Pós|Produto de Pós no CRM (ex.: MBA Gestão): nível POSTGRADUATE, cotas POS 40.",
    ]);
  });

  it("outra planilha de Pós volta os campos do site ao padrão (Mix desmarcado), mesmo com o cache", async () => {
    await comPlanilhaPos();
    const pos = secao("Pós-Graduação");
    fireEvent.click(pos.getByLabelText("Valor"));
    fireEvent.click(pos.getByLabelText("Mix"));
    expect(pos.getByLabelText("Valor")).toHaveProperty("checked", false);
    fireEvent.change(screen.getByLabelText("Planilha de Pós-Graduação"), { target: { files: [new File(["z"], "outra.xlsx")] } });
    await waitFor(() => expect(de("POST", "/api/bwipo-precos/pos/preview")).toHaveLength(2));
    await waitFor(() => expect(secao("Pós-Graduação").getByLabelText("Valor")).toHaveProperty("checked", true));
    expect(secao("Pós-Graduação").getByLabelText("Mix")).toHaveProperty("checked", false);
  });

  it("sair da tela com a subida da Pós enviada não cancela o POST (sem signal)", async () => {
    await comPlanilhaPos();
    confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() => expect(de("POST", "/api/bwipo-precos/pos/aplicar")).toHaveLength(1));
    const init = vi.mocked(globalThis.fetch).mock.calls.find((c) => String(c[0]) === "/api/bwipo-precos/pos/aplicar")![1]!;
    expect(init.signal).toBeUndefined();
  });

  it("erro na planilha de Pós aparece na nota e no log", async () => {
    abrir({ posPreview: () => json({ ok: false, error: "Sem SKU_CRM" }, 400) });
    await carregado();
    fireEvent.change(screen.getByLabelText("Planilha de Pós-Graduação"), { target: { files: [ARQ_POS] } });
    expect(await secao("Pós-Graduação").findByText("Sem SKU_CRM")).toBeTruthy();
    expect(linhasLog()).toEqual(["erro|Pós|Sem SKU_CRM"]);
    expect(secao("Pós-Graduação").queryByRole("button", { name: "Aplicar Pós no CRM" })).toBeNull();
  });

  it("aplicar no CRM: confirmação, corpo, acompanhamento a cada 2 s com desde e fechamento", async () => {
    const respostas: JobPos[] = [
      { ok: true, status: "rodando", total: 2, feitos: 1, resultados: [{ curso: "MBA Gestão", duracao: "12 meses", ok: true }], resumo: null, erro: null },
      {
        ok: true, status: "fim", total: 2, feitos: 2,
        resultados: [{ curso: "MBA RH", duracao: "18 meses", ok: false, acao: "erro", erro: "HTTP 500" }],
        resumo: { ok: 1, erro: 1, sem_produto: 1 }, erro: null,
      },
    ];
    await comPlanilhaPos({ posStatus: () => json(respostas.shift()) });
    const pos = secao("Pós-Graduação");
    fireEvent.click(pos.getByLabelText("Pós 50%"));
    const c = confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Aplicar Pós no CRM" }));
    expect(c).toHaveBeenCalledWith("Atualizar 2 produtos de Pós no CRM? Cotas: Pós 40%. Produto que não existe não é criado.");
    await waitFor(() => expect(ultimaLog()).toBe("erro|Pós · CRM|Fechou. 1 ok, 1 erro, 1 sem produto."));
    expect(de("POST", "/api/bwipo-precos/pos/aplicar").map((x) => x.corpo)).toEqual([
      { file: "arquivo:precos pos.xlsx", canais: JSON.stringify(["POS 40"]) },
    ]);
    expect(chamadas.filter((x) => x.url.startsWith("/api/bwipo-precos/pos/aplicar/")).map((x) => x.url)).toEqual([
      "/api/bwipo-precos/pos/aplicar/job%201?desde=0",
      "/api/bwipo-precos/pos/aplicar/job%201?desde=1",
    ]);
    expect(esperas).toEqual([2000, 2000]);
    expect(linhasLog().slice(5)).toEqual([
      "info|Pós · CRM|Começou. 2 produtos. Cotas: Pós 40%.",
      "ok|Pós · CRM|MBA Gestão · 12 meses — atualizado",
      "erro|Pós · CRM|MBA RH · 18 meses — HTTP 500",
      "erro|Pós · CRM|Fechou. 1 ok, 1 erro, 1 sem produto.",
    ]);
    expect(pos.getByRole("button", { name: "Aplicar Pós no CRM" })).toHaveProperty("disabled", false);
  });

  it("testar em 1 produto manda o SKU do primeiro com produto", async () => {
    await comPlanilhaPos({
      posStatus: ok({ ok: true, status: "fim", total: 1, feitos: 1, resultados: [], resumo: { ok: 1 }, erro: null }),
    });
    const c = confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Testar em 1 produto" }));
    expect(c).toHaveBeenCalledWith(
      'Atualizar só "MBA Gestão · 12 meses" (SKU SKU1) no CRM? Cotas: Pós 40%, Pós 50%. Depois confira o produto no Bwipo.',
    );
    await waitFor(() => expect(ultimaLog()).toBe("ok|Pós · CRM|Fechou. 1 ok, 0 erro, 0 sem produto."));
    expect(de("POST", "/api/bwipo-precos/pos/aplicar")[0].corpo).toEqual({
      file: "arquivo:precos pos.xlsx",
      canais: JSON.stringify(["POS 40", "POS 50"]),
      so_sku: "SKU1",
    });
    expect(linhasLog()).toContain("info|Pós · CRM|Teste em 1 produto: MBA Gestão · 12 meses.");
  });

  it("sem cota da Pós: avisa e não grava", async () => {
    await comPlanilhaPos();
    const pos = secao("Pós-Graduação");
    fireEvent.click(pos.getByLabelText("Pós 40%"));
    fireEvent.click(pos.getByLabelText("Pós 50%"));
    const c = confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Aplicar Pós no CRM" }));
    expect(c).not.toHaveBeenCalled();
    expect(ultimaLog()).toBe("erro|Pós · CRM|Nenhuma cota escolhida.");
    expect(de("POST", "/api/bwipo-precos/pos/aplicar")).toEqual([]);
  });

  it("409 (já há subida) e perda do acompanhamento aparecem no log", async () => {
    await comPlanilhaPos({ posAplicar: () => json({ ok: false, error: "Já há uma subida de Pós rodando. Espere terminar." }, 409) });
    confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() => expect(ultimaLog()).toBe("erro|Pós · CRM|Já há uma subida de Pós rodando. Espere terminar."));
    cleanup();
    vi.restoreAllMocks();
    vi.spyOn(relogio, "esperar").mockImplementation(async () => {});
    await comPlanilhaPos({ posStatus: () => json({ ok: false }, 404) });
    confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() =>
      expect(ultimaLog()).toBe("erro|Pós · CRM|Perdi o acompanhamento (HTTP 404). A subida pode seguir no servidor."),
    );
  });

  it("sair da tela para o acompanhamento", async () => {
    let soltar!: () => void;
    vi.mocked(relogio.esperar).mockImplementation(() => new Promise<void>((ok) => (soltar = ok)));
    await comPlanilhaPos({ posStatus: ok({ ok: true, status: "rodando", total: 2, feitos: 0, resultados: [], resumo: null, erro: null }) });
    confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() => expect(relogio.esperar).toHaveBeenCalled());
    cleanup();
    soltar();
    await new Promise((r) => setTimeout(r, 20));
    expect(chamadas.filter((x) => x.url.startsWith("/api/bwipo-precos/pos/aplicar/"))).toEqual([]);
  });

  it("site da Pós: troca de site relê os campos e atualiza com o mapeamento campo × canal", async () => {
    await comPlanilhaPos({ posSite: ok({ atualizados: 5, erros: 1, ultimo_erro: "item X" }) });
    const pos = secao("Pós-Graduação");
    fireEvent.change(pos.getByLabelText("Site da Pós"), { target: { value: "wix2" } });
    await waitFor(() =>
      expect(chamadas.filter((c) => c.url.startsWith("/api/listar_campos")).map((c) => c.url)).toEqual([
        "/api/listar_campos_wix_pos",
        "/api/listar_campos_wix2_pos",
      ]),
    );
    await waitFor(() => expect(pos.getByLabelText("Valor")).toBeTruthy());
    // Sem canal: avisa.
    const c = confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Atualizar este site" }));
    expect(c).not.toHaveBeenCalled();
    expect(ultimaLog()).toBe("erro|Eduit-ead · Pós|Escolha o canal do site ao lado do botão.");
    fireEvent.change(pos.getByLabelText("Canal do site da Pós"), { target: { value: "POS 50" } });
    fireEvent.click(pos.getByLabelText("Mix"));
    fireEvent.click(pos.getByRole("button", { name: "Atualizar este site" }));
    expect(c).toHaveBeenCalledWith("Atualizar a Pós de Eduit-ead (campos valor, mix) com o valor com desconto do canal Pós 50%?");
    await waitFor(() => expect(ultimaLog()).toBe("erro|Eduit-ead · Pós|item X"));
    expect(de("POST", "/api/atualizar_wix2_pos_canais").map((x) => x.corpo)).toEqual([
      {
        file: "arquivo:precos pos.xlsx",
        mapping: JSON.stringify([
          { campo: "valor", canal: "POS 50" },
          { campo: "mix", canal: "POS 50" },
        ]),
      },
    ]);
    expect(linhasLog().slice(-3)).toEqual([
      "info|Eduit-ead · Pós|Começou. Campos valor, mix; o valor é o valor com desconto do canal Pós 50%.",
      "erro|Eduit-ead · Pós|Fechou. 5 atualizados, 1 erro.",
      "erro|Eduit-ead · Pós|item X",
    ]);
  });
});

describe("Preços dos cursos: cota Valor SIAA", () => {
  it("na Pós vem desmarcada e não duplica o Preço SIAA no canal do site", async () => {
    await comPlanilhaPos({
      posPreview: ok({ ...PREVIEW_POS, canais: [...PREVIEW_POS.canais, { canal: "__SIAA__", label: "Valor SIAA" }] }),
    });
    const pos = secao("Pós-Graduação");
    expect(pos.getByRole("checkbox", { name: "Valor SIAA" })).toHaveProperty("checked", false);
    expect(pos.getByRole("checkbox", { name: "Pós 40%" })).toHaveProperty("checked", true);
    const opcoes = [...(pos.getByLabelText("Canal do site da Pós") as HTMLSelectElement).options].map((o) => o.value);
    expect(opcoes.filter((v) => v === "__SIAA__")).toHaveLength(1);
    fireEvent.click(pos.getByRole("checkbox", { name: "Valor SIAA" }));
    confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() => expect(de("POST", "/api/bwipo-precos/pos/aplicar")).toHaveLength(1));
    expect(de("POST", "/api/bwipo-precos/pos/aplicar")[0].corpo).toMatchObject({
      canais: JSON.stringify(["POS 40", "POS 50", "__SIAA__"]),
    });
  });
});

describe("Preços dos cursos: Pós no eduit.com.br", () => {
  it("o eduit.com.br entra nos sites da Pós, com o campo valor, e o log mostra o que mudou", async () => {
    await comPlanilhaPos({
      posSite: ok({
        atualizados: 1, iguais: 2, erros: 0,
        linhas: [{ chave: "Design de Interiores - 12 Meses", de: 170, para: 180, ok: true }],
        sem_preco: ["Curso Fora - 12 Meses"],
        nao_encontrados: ["Ciências Jurídicas (6 Meses)"],
      }),
    });
    const pos = secao("Pós-Graduação");
    fireEvent.change(pos.getByLabelText("Site da Pós"), { target: { value: "eduit" } });
    await waitFor(() => expect(pos.getByLabelText("valor")).toBeTruthy());
    fireEvent.change(pos.getByLabelText("Canal do site da Pós"), { target: { value: "POS 50" } });
    const c = confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Atualizar este site" }));
    expect(c).toHaveBeenCalledWith("Atualizar a Pós de eduit.com.br (campos valor) com o valor com desconto do canal Pós 50%?");
    await waitFor(() => expect(ultimaLog()).toBe("ok|eduit.com.br · Pós|Fechou. 1 atualizados, 2 já iguais à planilha."));
    expect(de("POST", "/api/atualizar_site_eduit_pos_canais").map((x) => x.corpo)).toEqual([
      { file: "arquivo:precos pos.xlsx", mapping: JSON.stringify([{ campo: "valor", canal: "POS 50" }]) },
    ]);
    expect(linhasLog().slice(-4)).toEqual([
      "ok|eduit.com.br · Pós|Design de Interiores - 12 Meses: 170 → 180",
      "info|eduit.com.br · Pós|Fora da planilha (não mudou): Curso Fora - 12 Meses",
      "info|eduit.com.br · Pós|Sem preço na planilha (não mudou): Ciências Jurídicas (6 Meses)",
      "ok|eduit.com.br · Pós|Fechou. 1 atualizados, 2 já iguais à planilha.",
    ]);
  });

  it("as durações ajustadas como na planilha aparecem no log (08/12)", async () => {
    await comPlanilhaPos({
      posSite: ok({
        atualizados: 2, iguais: 0, erros: 0,
        linhas: [{ chave: "TCC - 9 Meses", de: 168, para: 210, ok: true }, { chave: "TCC - 6 Meses", de: null, para: 232, ok: true }],
        ajustes: ["TCC - 12 Meses → TCC - 9 Meses", "Criada: TCC - 6 Meses", "TCC abre em 9 Meses (R$ 210)"],
      }),
    });
    const pos = secao("Pós-Graduação");
    fireEvent.change(pos.getByLabelText("Site da Pós"), { target: { value: "eduit" } });
    await waitFor(() => expect(pos.getByLabelText("valor")).toBeTruthy());
    fireEvent.change(pos.getByLabelText("Canal do site da Pós"), { target: { value: "POS 50" } });
    confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Atualizar este site" }));
    await waitFor(() => expect(ultimaLog()).toBe("ok|eduit.com.br · Pós|Fechou. 2 atualizados."));
    expect(linhasLog().slice(-4)).toEqual([
      "ok|eduit.com.br · Pós|TCC - 9 Meses: 168 → 210",
      "ok|eduit.com.br · Pós|TCC - 6 Meses: — → 232",
      "ok|eduit.com.br · Pós|Durações como na planilha: TCC - 12 Meses → TCC - 9 Meses; Criada: TCC - 6 Meses; TCC abre em 9 Meses (R$ 210)",
      "ok|eduit.com.br · Pós|Fechou. 2 atualizados.",
    ]);
  });
});

// ── Duplicatas ──────────────────────────────────────────────────────────────

describe("Preços dos cursos: duplicatas", () => {
  it("procura só no clique, lista marcadas e conta no botão", async () => {
    abrir();
    await carregado();
    expect(de("GET", "/api/bwipo-precos/duplicatas")).toEqual([]);
    fireEvent.click(screen.getByRole("button", { name: "Procurar duplicatas" }));
    const d = secao("Duplicatas no CRM");
    expect(await d.findByRole("button", { name: "Apagar 2 duplicatas" })).toBeTruthy();
    expect(de("GET", "/api/bwipo-precos/duplicatas")).toHaveLength(1);
    expect(d.getByRole("checkbox", { name: /Cst Em Direito/ })).toHaveProperty("checked", true);
    expect(d.getByText("Fica: Direito")).toBeTruthy();
    expect(d.getByText("Têm o original, mas não foram criados pelo painel (1), não serão apagados:")).toBeTruthy();
    expect(d.getByText("Cst Em Gestão (Tecnólogo · ABC)")).toBeTruthy();
    expect(d.getByText("Sem o curso original no CRM (1), não serão apagados:")).toBeTruthy();
    fireEvent.click(d.getByRole("checkbox", { name: /Pedagogia \(4\.0\)/ }));
    expect(d.getByRole("button", { name: "Apagar 1 duplicata" })).toBeTruthy();
    fireEvent.click(d.getByRole("checkbox", { name: /Cst Em Direito/ }));
    expect(d.getByRole("button", { name: "Apagar 0 duplicatas" })).toHaveProperty("disabled", true);
    expect(linhasLog()).toEqual(["info|Duplicatas|2 para apagar, 1 que não foram criadas pelo painel, 1 sem original."]);
  });

  it("apagar: confirmação, ids como texto em JSON, log e nova procura", async () => {
    abrir({
      apagar: ok({
        ok: true, apagados: 1, erros: 1,
        resultados: [
          { id: "11", nome: "Cst Em Direito", mantem_nome: "Direito", ok: true },
          { id: "12", nome: "", ok: false, erro: "Não é duplicata com original no CRM; não apaguei." },
        ],
      }),
    });
    await carregado();
    fireEvent.click(screen.getByRole("button", { name: "Procurar duplicatas" }));
    const d = secao("Duplicatas no CRM");
    const c = confirmar();
    fireEvent.click(await d.findByRole("button", { name: "Apagar 2 duplicatas" }));
    expect(c).toHaveBeenCalledWith("Apagar 2 produtos duplicados no CRM? Não tem como desfazer. O curso de nome limpo fica.");
    await waitFor(() => expect(de("GET", "/api/bwipo-precos/duplicatas")).toHaveLength(2));
    const post = de("POST", "/api/bwipo-precos/duplicatas/apagar");
    expect(post.map((x) => x.corpo)).toEqual([JSON.stringify({ ids: ["11", "12"] })]);
    expect(post[0].headers["Content-Type"]).toBe("application/json");
    await waitFor(() => expect(linhasLog()).toHaveLength(6));
    expect(linhasLog().slice(1, 5)).toEqual([
      "info|Duplicatas|Apagando 2…",
      "ok|Duplicatas|Cst Em Direito — apagado (fica Direito)",
      "erro|Duplicatas|12 — Não é duplicata com original no CRM; não apaguei.",
      "erro|Duplicatas|Fechou. 1 apagados, 1 erro.",
    ]);
  });

  it("cancelar não apaga", async () => {
    abrir();
    await carregado();
    fireEvent.click(screen.getByRole("button", { name: "Procurar duplicatas" }));
    confirmar(false);
    fireEvent.click(await secao("Duplicatas no CRM").findByRole("button", { name: "Apagar 2 duplicatas" }));
    expect(de("POST", "/api/bwipo-precos/duplicatas/apagar")).toEqual([]);
  });

  it("sem duplicata com original: avisa e não mostra Apagar; erro aparece em vermelho e no log", async () => {
    abrir({ duplicatas: ok({ ok: true, apagar: [], outros: [], sem_base: [] }) });
    await carregado();
    fireEvent.click(screen.getByRole("button", { name: "Procurar duplicatas" }));
    const d = secao("Duplicatas no CRM");
    expect(await d.findByText("Nenhuma duplicata com o curso original no CRM.")).toBeTruthy();
    expect(d.queryByRole("button", { name: /^Apagar/ })).toBeNull();
    cleanup();
    vi.restoreAllMocks();
    abrir({ duplicatas: () => json({ ok: false, error: "CRM sem resposta" }, 502) });
    await carregado();
    fireEvent.click(screen.getByRole("button", { name: "Procurar duplicatas" }));
    expect(await secao("Duplicatas no CRM").findByText("CRM sem resposta")).toBeTruthy();
    expect(linhasLog()).toEqual(["erro|Duplicatas|CRM sem resposta"]);
  });
});

describe("Preços dos cursos: subir só o Preço SIAA, sem cota (01/12)", () => {
  const MSG_GRAD =
    "Atualizar só o PREÇO SIAA de 3 cursos no CRM, sem cota? As cotas que já estão no produto ficam como estão. Curso que não existe no CRM não é criado.";

  it("Graduação: o quadro não aparece antes da planilha e começa desmarcado", async () => {
    abrir();
    await carregado();
    expect(screen.queryByLabelText("Sem cota (só o Preço SIAA)")).toBeNull();
    fireEvent.change(screen.getByLabelText("Planilha de Graduação"), { target: { files: [ARQ] } });
    await screen.findByRole("button", { name: /Cursos da planilha/ });
    expect(screen.getByLabelText("Sem cota (só o Preço SIAA)")).toHaveProperty("checked", false);
  });

  it("Graduação sem cota: confirmação própria, canais e por_curso vazios, sem_cota=1 e log", async () => {
    await comPlanilha({ aplicar: ok({ ok: true, snapshot_id: 42, resumo: { ok: 2, pulado: 1, sem_cota: true }, resultados: [] }) });
    // uma cota por curso marcada antes: com sem cota ela não vai
    fireEvent.click(screen.getByRole("button", { name: /Cursos da planilha/ }));
    const adm = within(screen.getByRole("listitem", { name: "Administração" }));
    fireEvent.click(adm.getByRole("button", { name: "Adicionar bolsa só neste curso" }));
    fireEvent.click(within(screen.getByRole("menu")).getByRole("menuitem", { name: "Promo 30" }));
    fireEvent.click(screen.getByLabelText("Sem cota (só o Preço SIAA)"));
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    expect(c).toHaveBeenCalledWith(MSG_GRAD);
    await waitFor(() => expect(situacao()).toBe("Aplicado. 2 ok, 0 erro, 1 pulados."));
    expect(de("POST", "/api/bwipo-precos/aplicar").map((x) => x.corpo)).toEqual([
      { file: "arquivo:precos grad.xlsx", somente_historico: "0", canais: "[]", por_curso: "{}", sem_cota: "1" },
    ]);
    expect(linhasLog()).toContain("info|CRM|Começou. 3 cursos. Cotas: nenhuma cota (só o PREÇO SIAA; as cotas do CRM ficam como estão).");
  });

  it("Graduação sem cota: cancelar não grava; sem cota nenhuma escolhida não bloqueia", async () => {
    await comPlanilha();
    const cotas = within(screen.getByRole("group", { name: "Cotas de todos os cursos" }));
    fireEvent.click(cotas.getByRole("button", { name: "Remover Balcão Estratégico" }));
    fireEvent.click(cotas.getByRole("button", { name: "Remover Mar Aberto" }));
    fireEvent.click(screen.getByLabelText("Sem cota (só o Preço SIAA)"));
    const c = confirmar(false);
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    expect(c).toHaveBeenCalledWith(MSG_GRAD);
    expect(de("POST", "/api/bwipo-precos/aplicar")).toEqual([]);
    expect(situacao()).not.toBe("Escolha ao menos uma cota para subir.");
  });

  it("Graduação: 'Só gravar histórico' ignora o Sem cota (sem sem_cota e com os canais de sempre)", async () => {
    await comPlanilha({ aplicar: ok({ ok: true, snapshot_id: 42, resumo: {}, resultados: [] }) });
    fireEvent.click(screen.getByLabelText("Sem cota (só o Preço SIAA)"));
    const c = confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Só gravar histórico" }));
    expect(c).toHaveBeenCalledWith("Gravar o histórico de 3 cursos, sem mexer no CRM?");
    await waitFor(() => expect(situacao()).toBe("Histórico 42 gravado."));
    expect(de("POST", "/api/bwipo-precos/aplicar")[0].corpo).toEqual({
      file: "arquivo:precos grad.xlsx",
      somente_historico: "1",
      canais: JSON.stringify([BE, AP]),
      por_curso: "{}",
    });
  });

  it("Graduação sem o Sem cota: o corpo continua sem a chave sem_cota", async () => {
    await comPlanilha();
    confirmar();
    fireEvent.click(screen.getByRole("button", { name: "Aplicar no CRM" }));
    await waitFor(() => expect(de("POST", "/api/bwipo-precos/aplicar")).toHaveLength(1));
    expect(Object.keys(de("POST", "/api/bwipo-precos/aplicar")[0].corpo as object)).not.toContain("sem_cota");
  });

  it("Pós sem cota: desliga as cotas, confirmação com o texto novo, canais [] e sem_cota=1", async () => {
    await comPlanilhaPos({
      posStatus: ok({ ok: true, status: "fim", total: 2, feitos: 2, resultados: [], resumo: { ok: 2 }, erro: null }),
    });
    const pos = secao("Pós-Graduação");
    fireEvent.click(pos.getByLabelText("Sem cota (só o Preço SIAA)"));
    expect(pos.getByLabelText("Pós 40%")).toHaveProperty("disabled", true);
    expect(pos.getByLabelText("Pós 50%")).toHaveProperty("disabled", true);
    const c = confirmar();
    fireEvent.click(pos.getByRole("button", { name: "Aplicar Pós no CRM" }));
    expect(c).toHaveBeenCalledWith(
      "Atualizar 2 produtos de Pós no CRM? Cotas: nenhuma (só o PREÇO SIAA; as cotas do CRM ficam como estão). Produto que não existe não é criado.",
    );
    await waitFor(() => expect(ultimaLog()).toBe("ok|Pós · CRM|Fechou. 2 ok, 0 erro, 0 sem produto."));
    expect(de("POST", "/api/bwipo-precos/pos/aplicar").map((x) => x.corpo)).toEqual([
      { file: "arquivo:precos pos.xlsx", canais: "[]", sem_cota: "1" },
    ]);
  });

  it("Pós sem cota: testar em 1 produto leva sem_cota e so_sku; cancelar não grava; desmarcar volta às cotas", async () => {
    await comPlanilhaPos({
      posStatus: ok({ ok: true, status: "fim", total: 1, feitos: 1, resultados: [], resumo: { ok: 1 }, erro: null }),
    });
    const pos = secao("Pós-Graduação");
    fireEvent.click(pos.getByLabelText("Sem cota (só o Preço SIAA)"));
    const c = confirmar(false);
    fireEvent.click(pos.getByRole("button", { name: "Testar em 1 produto" }));
    expect(c).toHaveBeenCalledWith(
      'Atualizar só "MBA Gestão · 12 meses" (SKU SKU1) no CRM? Cotas: nenhuma (só o PREÇO SIAA; as cotas do CRM ficam como estão). Depois confira o produto no Bwipo.',
    );
    expect(de("POST", "/api/bwipo-precos/pos/aplicar")).toEqual([]);
    c.mockReturnValue(true);
    fireEvent.click(pos.getByRole("button", { name: "Testar em 1 produto" }));
    await waitFor(() => expect(de("POST", "/api/bwipo-precos/pos/aplicar")).toHaveLength(1));
    expect(de("POST", "/api/bwipo-precos/pos/aplicar")[0].corpo).toEqual({
      file: "arquivo:precos pos.xlsx", canais: "[]", sem_cota: "1", so_sku: "SKU1",
    });
    await waitFor(() => expect(pos.getByRole("button", { name: "Testar em 1 produto" })).toHaveProperty("disabled", false));
    fireEvent.click(pos.getByLabelText("Sem cota (só o Preço SIAA)"));
    expect(pos.getByLabelText("Pós 40%")).toHaveProperty("disabled", false);
    expect(pos.getByLabelText("Pós 40%")).toHaveProperty("checked", true);
  });

  it("Pós: a leitura avisa os nomes que vão ser corrigidos (CURSOS) e o resultado mostra de → para", async () => {
    const posPreview = ok({
      ...PREVIEW_POS,
      renomear: 2,
      renomear_exemplos: [{ de: "Mba Gestao", para: "MBA Gestão" }, { de: "Tea Basico", para: "TEA Básico" }],
    });
    await comPlanilhaPos({
      posPreview,
      posStatus: ok({
        ok: true, status: "fim", total: 1, feitos: 1,
        resultados: [{ curso: "MBA Gestão", duracao: "12 meses", ok: true, nome: "MBA Gestão", nome_antes: "Mba Gestao" }],
        resumo: { ok: 1 }, erro: null,
      }),
    });
    expect(linhasLog()).toContain(
      'info|Pós|2 produtos vão ter o nome corrigido pela coluna CURSOS (acento e maiúsculas). Ex.: "Mba Gestao" → "MBA Gestão"; "Tea Basico" → "TEA Básico"',
    );
    // sem renomear (padrão do fixture): nenhuma linha dessas
    confirmar();
    fireEvent.click(secao("Pós-Graduação").getByRole("button", { name: "Aplicar Pós no CRM" }));
    await waitFor(() => expect(ultimaLog()).toBe("ok|Pós · CRM|Fechou. 1 ok, 0 erro, 0 sem produto."));
    expect(linhasLog()).toContain('ok|Pós · CRM|MBA Gestão · 12 meses — atualizado; nome: "Mba Gestao" → "MBA Gestão"');
  });
});
