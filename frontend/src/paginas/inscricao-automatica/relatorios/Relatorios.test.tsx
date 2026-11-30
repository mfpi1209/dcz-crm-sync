import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../../App";
import type { Me } from "../../../me";

vi.mock("../../../rastreio", () => ({ registrarAcesso: vi.fn() }));
// Atualização rápida para o teste do acompanhamento da conferência.
vi.mock("./intervalos", () => ({ INTERVALO_RELATORIO_MS: 60_000, INTERVALO_CONFERINDO_MS: 40 }));

// chart.js não desenha no jsdom: um Chart falso guarda a configuração de cada gráfico.
const graficos = vi.hoisted(() => [] as { config: any; destruido: boolean }[]);
vi.mock("chart.js", () => {
  class Chart {
    static register() {}
    config: any;
    destruido = false;
    constructor(_ctx: unknown, config: any) {
      this.config = config;
      graficos.push(this);
    }
    destroy() {
      this.destruido = true;
    }
  }
  const nada = {};
  return { Chart, BarController: nada, BarElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada };
});

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

function me(paginas: string[]): Me {
  return {
    user_id: 1,
    username: "ana@eduit.com.br",
    role: "comercial",
    categoria: null,
    display_name: "Ana Souza",
    nav: {
      is_admin: false,
      is_comercial: true,
      is_suporte_comercial: false,
      pagina_inicial: "inscricao_automatica",
      paginas,
      secoes: { comercial: true },
      grupos: { comercial: paginas },
    },
  };
}

const PAINEL = {
  ok: true,
  periodo: { de: "2026-11-01", ate: "2026-11-10" },
  tempoMedioS: 95,
  total: 12,
  sucesso: 9,
  falha: 3,
  real: 10,
  ensaio: 2,
  erros: [{ nome: "Vínculo SIAA", n: 3 }, { nome: "Outro", n: 1 }],
  porForma: [{ nome: "Vestibular", n: 8 }],
  porDepartamento: [{ nome: "Comercial", n: 12 }],
  ultimos: [
    { em: "2026-11-10T12:00:00Z", origem: "crm", modo: "real", motor: "api", nome: "Maria Lima", cpf: "111", forma: "Vestibular", curso: "Administração", polo: "Centro", ok: true, status: "OK", siaa: "999", s: 80 },
  ],
};

const AFILIADOS = { ok: true, chave: "SUPABASE", valor: 20, totalIndicados: 50, periodo: { afiliados: 4, inscricoes: 12 } };

const LINHAS = [
  { criadoEm: "2026-11-10T12:00:00Z", primeiroNome: "Maria", cpf: "111", curso: "Administração", polo: "Centro", status: "sucesso", motor: "api", inscricaoMotor: "55", conferencia: "confirmado" },
  { criadoEm: "2026-11-10T13:00:00Z", primeiroNome: "João", cpf: "222", curso: "Direito", polo: "Centro", status: "sucesso", motor: "browser", inscricaoMotor: "56", conferencia: "ausente" },
  { criadoEm: "2026-11-10T14:00:00Z", primeiroNome: "Rita", cpf: "333", curso: "Direito", polo: "Norte", status: "sucesso", motor: "api", inscricaoMotor: "57", conferencia: "divergente", inscricaoSiaa: "58" },
];

interface Opcoes {
  caminho: string;
  paginas?: string[];
  afiliados?: object;
  /** Respostas sucessivas de GET orq/conferencia/siaa (a última se repete). */
  conferencias?: object[];
}

let chamadas: { url: string; metodo: string; corpo?: string }[];
const Local = () => <output data-testid="local">{useLocation().pathname + useLocation().search}</output>;

function abrir(o: Opcoes) {
  chamadas = [];
  graficos.length = 0;
  const conferencias = [...(o.conferencias ?? [{ ok: true, emAndamento: false, ultima: null }])];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    const metodo = init?.method ?? "GET";
    if (url === "/api/me") return json(me(o.paginas ?? ["inscricao_automatica"]));
    if (url.startsWith("/api/inscricao-auto/")) {
      chamadas.push({ url, metodo, corpo: init?.body as string | undefined });
      if (url.endsWith("orq/automacao")) return json({ ok: true, automacao: { ligada: true } });
      if (url.endsWith("orq/health")) return json({ ok: true, modo: "real", simulacao: false });
      if (url.includes("/painel?")) return json(PAINEL);
      if (url.includes("/afiliados?")) return json(o.afiliados ?? AFILIADOS);
      if (url.includes("orq/relatorio/inscricoes?"))
        return json({
          ok: true,
          sessaoSiaa: { definida: true, valida: true, por: "ana", em: new Date().toISOString() },
          totais: { conferencia: { confirmado: 1, ausente: 1, divergente: 1 }, status: { sucesso: 3 } },
          linhas: LINHAS,
        });
      if (url.endsWith("orq/conferencia/siaa") && metodo === "POST") return json({ ok: true, desde: new Date().toISOString() }, 202);
      if (url.endsWith("orq/conferencia/siaa")) return json(conferencias.length > 1 ? conferencias.shift() : conferencias[0]);
    }
    return json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={[o.caminho]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const urlsPainel = () => chamadas.filter((c) => c.url.includes("/painel?")).map((c) => c.url);
const RAIZ = "/inscricao_automatica/relatorios";
const ADMIN = ["inscricao_automatica", "inscricao_automatica_admin"];

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Relatórios: sub-rotas", () => {
  it("o índice vai para inscricoes e o seletor reflete a URL", async () => {
    abrir({ caminho: RAIZ });
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe(`${RAIZ}/inscricoes`));
    const sel = await screen.findByRole("navigation", { name: "Relatórios" });
    expect(within(sel).getByRole("link", { name: /Inscrições/ }).getAttribute("aria-current")).toBe("page");
    expect(within(sel).getByRole("link", { name: /Conferência SIAA/ }).getAttribute("aria-current")).toBeNull();
  });

  it("abre direto em conferencia-siaa e troca pelo seletor", async () => {
    abrir({ caminho: `${RAIZ}/conferencia-siaa` });
    const sel = await screen.findByRole("navigation", { name: "Relatórios" });
    expect(within(sel).getByRole("link", { name: /Conferência SIAA/ }).getAttribute("aria-current")).toBe("page");
    fireEvent.click(within(sel).getByRole("link", { name: /Inscrições/ }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe(`${RAIZ}/inscricoes`));
    expect(await screen.findByText("Tempo médio")).toBeTruthy();
  });

  it("sub-rota desconhecida volta para inscricoes", async () => {
    abrir({ caminho: `${RAIZ}/qualquer` });
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe(`${RAIZ}/inscricoes`));
  });
});

describe("Relatórios: Inscrições", () => {
  it("lê período, busca e só erros da URL e os manda na consulta", async () => {
    abrir({ caminho: `${RAIZ}/inscricoes?de=2026-11-01&ate=2026-11-10&busca=ana&erros=1` });
    await screen.findByText("Tempo médio");
    expect(urlsPainel()).toContain("/api/inscricao-auto/painel?de=2026-11-01&ate=2026-11-10&busca=ana&erros=1");
    expect((screen.getByLabelText("Data inicial") as HTMLInputElement).value).toBe("2026-11-01");
    expect((screen.getByLabelText("CPF, e-mail ou nome") as HTMLInputElement).value).toBe("ana");
    expect(screen.getByRole("button", { name: /Só erros/ }).getAttribute("aria-pressed")).toBe("true");
  });

  it("Aplicar grava na URL e consulta de novo; Só erros alterna", async () => {
    abrir({ caminho: `${RAIZ}/inscricoes?de=2026-11-01&ate=2026-11-10` });
    await screen.findByText("Tempo médio");
    fireEvent.change(screen.getByLabelText("CPF, e-mail ou nome"), { target: { value: "111.222" } });
    fireEvent.click(screen.getByRole("button", { name: /Aplicar/ }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toContain("busca=111.222"));
    await waitFor(() => expect(urlsPainel()).toContain("/api/inscricao-auto/painel?de=2026-11-01&ate=2026-11-10&busca=111.222"));
    fireEvent.click(screen.getByRole("button", { name: /Só erros/ }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toContain("erros=1"));
    await waitFor(() => expect(urlsPainel().some((u) => u.endsWith("busca=111.222&erros=1"))).toBe(true));
  });

  it("mostra KPIs, gráficos com tabela alternativa e os últimos registros", async () => {
    abrir({ caminho: `${RAIZ}/inscricoes?de=2026-11-01&ate=2026-11-10` });
    expect(await screen.findByText("00:01:35")).toBeTruthy();
    expect(screen.getByRole("group", { name: "Registros" }).textContent).toContain("9 ok · 3 erro · 10 real · 2 ensaio");
    await waitFor(() => expect(graficos).toHaveLength(3));
    expect(graficos[0].config.type).toBe("bar");
    expect(graficos[0].config.options.indexAxis).toBe("y");
    expect(graficos[0].config.data.labels).toEqual(["Vínculo SIAA", "Outro"]);
    expect(screen.getByRole("img", { name: "Erros: Vínculo SIAA 3, Outro 1" })).toBeTruthy();
    expect(screen.getAllByText("Ver como tabela")).toHaveLength(3);
    const tabela = screen.getByRole("table", { name: "Forma de ingresso" });
    expect(within(tabela).getByText("Vestibular")).toBeTruthy();
    expect(screen.getByText("Maria Lima")).toBeTruthy();
    expect(screen.getByText("SIAA 999")).toBeTruthy();
  });

  it("com a integração de afiliados mostra o card e não o aviso", async () => {
    abrir({ caminho: `${RAIZ}/inscricoes?de=2026-11-01&ate=2026-11-10` });
    const card = await screen.findByRole("group", { name: "Afiliados" });
    expect(card.textContent).toContain("de 12 inscrições · indicação em 20% · total 50");
    expect(screen.queryByText(/integração não configurada/)).toBeNull();
  });

  it("sem a chave de afiliados esconde o card e mostra só o aviso discreto", async () => {
    abrir({ caminho: `${RAIZ}/inscricoes?de=2026-11-01&ate=2026-11-10`, afiliados: { ok: true, chave: null, valor: null } });
    await screen.findByText("Tempo médio");
    expect(screen.queryByRole("group", { name: "Afiliados" })).toBeNull();
    expect(await screen.findByText("Afiliados: integração não configurada (Configuração → Afiliados)")).toBeTruthy();
  });
});

describe("Relatórios: Conferência SIAA", () => {
  const CAMINHO = `${RAIZ}/conferencia-siaa?de=2026-11-01&ate=2026-11-10`;

  it("mostra a situação, o resultado por polo e as linhas; filtros vão para a URL e a consulta", async () => {
    abrir({
      caminho: CAMINHO,
      conferencias: [{ ok: true, emAndamento: false, ultima: { ok: true, em: new Date().toISOString(), por: "ana", jobs: 3, contagem: { confirmado: 1, divergente: 1, ausente: 1 } } }],
    });
    expect(await screen.findByText(/3 inscrições, 1 confirmadas, 1 com número diferente, 1 fora do SIAA/)).toBeTruthy();
    const polos = await screen.findByRole("table", { name: "Resultado por polo" });
    const centro = within(polos).getByRole("row", { name: /Centro/ });
    expect(within(centro).getAllByRole("cell").map((c) => c.textContent)).toEqual(["2", "1", "0", "1", "0"]);

    fireEvent.change(screen.getByLabelText("No SIAA"), { target: { value: "ausente" } });
    await waitFor(() => expect(screen.getByTestId("local").textContent).toContain("conferencia=ausente"));
    await waitFor(() =>
      expect(chamadas.some((c) => c.url.endsWith("orq/relatorio/inscricoes?de=2026-11-01&ate=2026-11-10&conferencia=ausente"))).toBe(true),
    );
  });

  it("quem opera não vê o botão de conferir nem a colagem de sessão", async () => {
    abrir({ caminho: CAMINHO });
    await screen.findByText("Nenhuma conferência feita ainda.");
    expect(screen.queryByRole("button", { name: /Conferir agora/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /sessão/ })).toBeNull();
  });

  it("admin confirma antes de conferir; cancelar não chama o SIAA", async () => {
    abrir({ caminho: CAMINHO, paginas: ADMIN });
    const botao = await screen.findByRole("button", { name: "Conferir agora" });
    await waitFor(() => expect((botao as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(botao);
    const dialogo = screen.getByRole("dialog", { name: "Conferir as inscrições no SIAA agora?" });
    expect(chamadas.some((c) => c.metodo === "POST")).toBe(false);
    fireEvent.click(within(dialogo).getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(chamadas.some((c) => c.metodo === "POST")).toBe(false);

    fireEvent.click(screen.getByRole("button", { name: "Conferir agora" }));
    fireEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Sim, conferir" }));
    await waitFor(() => expect(chamadas.filter((c) => c.metodo === "POST" && c.url.endsWith("orq/conferencia/siaa"))).toHaveLength(1));
    expect(await screen.findByText(/Conferindo polo a polo no SIAA…/)).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("Esc fecha a janela de confirmação", async () => {
    abrir({ caminho: CAMINHO, paginas: ADMIN });
    const botao = await screen.findByRole("button", { name: "Conferir agora" });
    await waitFor(() => expect((botao as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(botao);
    fireEvent.keyDown(screen.getByRole("dialog"), { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("acompanha enquanto roda e recarrega o relatório quando termina", async () => {
    abrir({
      caminho: CAMINHO,
      paginas: ADMIN,
      conferencias: [
        { ok: true, emAndamento: true, desde: new Date().toISOString() },
        { ok: true, emAndamento: false, ultima: { ok: true, em: new Date().toISOString(), jobs: 3, contagem: { confirmado: 3 } } },
      ],
    });
    expect(await screen.findByText(/Conferindo polo a polo no SIAA…/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Conferindo no SIAA…" })).toBeTruthy();
    expect(await screen.findByText(/3 inscrições, 3 confirmadas/)).toBeTruthy();
    const relatorios = () => chamadas.filter((c) => c.url.includes("orq/relatorio/inscricoes?")).length;
    await waitFor(() => expect(relatorios()).toBeGreaterThanOrEqual(2));
  });
});
