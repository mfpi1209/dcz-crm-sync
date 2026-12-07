import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { hojeIso, somarDias } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";
import { consolidar, filtrar, metricas, montar, rotuloOrigem, rotuloStatus, tipoCampanha } from "./campanhas-meta/calculo";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

// chart.js não desenha no jsdom: um Chart falso guarda a configuração de cada pizza.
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
  return { Chart, ArcElement: nada, PieController: nada, Tooltip: nada, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada };
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  graficos.length = 0;
});

const HOJE = hojeIso();
const P = `from=${HOJE}&to=${HOJE}`;
const META = {
  status: "OK",
  pendentes: 4,
  campaigns: [
    { utm_campaign: "video_cursos_<b>x</b>", utm_source: "facebook", utm_medium: "cpc", novos: 5, ganhos: 3, perdidos: 2 },
    { utm_campaign: "video_cursos_<b>x</b>", utm_source: "facebook", utm_medium: "cpc", novos: 5, ganhos: 1, perdidos: 0 },
    { utm_campaign: "carrossel_pos", utm_source: "instagram", utm_medium: "cpc", novos: 10, ganhos: 0, perdidos: 0 },
  ],
};
const GOOGLE = {
  status: "OK",
  campaigns: [{ utm_campaign: "google_busca", utm_source: "google", utm_medium: "cpc", novos: 8, ganhos: 1, perdidos: 1, matriculas: 2 }],
  insights: {
    kpis: { matriculas: 5 },
    top_campanhas: [{ nome: "google_busca", matriculas: 2, conv_pct: 20, leads: 10 }],
    top_cursos: [{ nome: "<i>Direito</i>", n: 3 }],
    top_polos: [],
  },
};
const SEM = { status: "VAZIO", campaigns: [] };

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "meta-campaigns",
    (c) => {
      const e = extra(c);
      if (e) return e;
      if (c.url === `/api/meta/campaigns?${P}`) return json(META);
      if (c.url === `/api/google/campaigns?${P}`) return json(GOOGLE);
      if (c.url === `/api/sem-campanha/leads?${P}`) return json(SEM);
      return undefined;
    },
    admin,
    paginas,
  );
}
const chamadasApi = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/meta/") || c.url.startsWith("/api/google/") || c.url.startsWith("/api/sem-campanha/"));
const card = (nome: string) => screen.getByTestId(`card-${nome}`);

describe("Campanhas Meta: regras", () => {
  it("consolida por campanha e calcula a conversão (Google usa matrículas)", () => {
    const l = consolidar([
      { utm_campaign: "a", novos: 2, ganhos: 1, perdidos: 1 },
      { utm_campaign: "a", novos: 2, ganhos: 1, perdidos: 1 },
      { utm_campaign: "g", novos: 8, ganhos: 1, perdidos: 1, matriculas: 2 },
      { novos: 1 },
    ]);
    expect(l.map((c) => [c.utm_campaign ?? null, c.total_funil, c.conv_pct])).toEqual([["a", 8, 25], ["g", 10, 20], [null, 1, 0]]);
    expect(l[1].has_matriculas).toBe(true);
  });
  it("rótulos de origem, tipo e status", () => {
    expect(rotuloOrigem(null)).toBe("Meta Ads");
    expect(rotuloOrigem("sem_campanha")).toBe("Sem Campanha");
    expect(rotuloOrigem("Google")).toBe("Google Ads");
    expect(rotuloOrigem("instagram")).toBe("Meta Ads");
    expect(rotuloOrigem("tiktok")).toBe("tiktok");
    expect(tipoCampanha("")).toBe("OTHER");
    expect(tipoCampanha("Meu Video")).toBe("VIDEO");
    expect(tipoCampanha("carrossel")).toBe("CAROUSEL");
    expect(tipoCampanha("qualquer")).toBe("IMAGE");
    expect(rotuloStatus("Meta", "OK", { pendentes: 3 })).toBe("Meta: OK (coletando origem de 3 contatos)");
    expect(rotuloStatus("Google", "TIMEOUT")).toBe("Google: sem resposta");
  });
  it("busca olha nome, fonte e mídia", () => {
    const l = consolidar([{ utm_campaign: "abc", utm_source: "google", utm_medium: "cpc" }, { utm_campaign: "xyz", utm_source: "fb", utm_medium: "story" }]);
    expect(filtrar(l, "", "", "STORY").map((c) => c.utm_campaign)).toEqual(["xyz"]);
    expect(filtrar(l, "", "", "goo").map((c) => c.utm_campaign)).toEqual(["abc"]);
    expect(filtrar(l, "", "abc", "").length).toBe(1);
  });
  it("vendas Google: sem insights vira nulo; com insights soma só as campanhas visíveis", () => {
    const l = consolidar([{ utm_campaign: "g", novos: 8, ganhos: 1, perdidos: 1, matriculas: 2 }]);
    expect(metricas(l, null).vendas).toBeNull();
    expect(metricas(l, { kpis: { matriculas: 5 } }).vendas).toEqual({ matriculas: 2, conv: "(20.0%)", sub: "matrículas vindas de anúncio Google · 3 sem campanha identificada" });
  });
  it("todas as rotas com erro: status vermelho; uma só: amarelo", () => {
    const ruim = { dados: null, erro: "x" };
    const bom = { dados: { campaigns: [], status: "OK" }, erro: null };
    expect(montar("ambos", { meta: ruim, google: ruim, sem: ruim }).tom).toBe("erro");
    expect(montar("ambos", { meta: ruim, google: bom, sem: bom }).tom).toBe("aviso");
    expect(montar("ambos", { meta: bom, google: { dados: { status: "VAZIO" }, erro: null }, sem: bom }).tom).toBe("fraco");
  });
});

describe("Campanhas Meta: tela", () => {
  it("abre: as três rotas, com as datas de hoje, uma vez cada, e só leitura", async () => {
    const ch = abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    expect(chamadasApi(ch).map((c) => [c.metodo, c.url])).toEqual([
      ["GET", `/api/meta/campaigns?${P}`],
      ["GET", `/api/google/campaigns?${P}`],
      ["GET", `/api/sem-campanha/leads?${P}`],
    ]);
    // Meta: 10 + 6 + 10 = 26 pessoas (novos+ganhos+perdidos), Google: 10.
    expect(card("Total Leads").textContent).toBe("36");
    expect(card("Leads Ganhos").textContent).toBe("5 (13.9%)");
    expect(card("Leads Perdidos").textContent).toBe("3 (8.3%)");
    expect(card("Vendas Google").textContent).toBe("2 (20.0%)");
    expect(screen.getByText("matrículas vindas de anúncio Google · 3 sem campanha identificada")).toBeTruthy();
    expect(screen.getByTestId("status").textContent).toBe("Meta: OK (coletando origem de 4 contatos) · Google: OK · Sem campanha: sem dados");
    expect(ch.filter((c) => c.metodo !== "GET")).toEqual([]);
  });

  it("tabela: consolida, mostra os textos do servidor como texto e a taxa", async () => {
    abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    expect(screen.getAllByText("video_cursos_<b>x</b>").length).toBeGreaterThan(0);
    const linha = screen.getAllByRole("row").find((r) => r.textContent?.includes("video_cursos"))!;
    expect(within(linha).getByText("Meta Ads • cpc")).toBeTruthy();
    expect(within(linha).getByText("VIDEO")).toBeTruthy();
    expect(within(linha).getByText("Ganhos / total")).toBeTruthy();
    expect(within(linha).getByText("25.0%")).toBeTruthy(); // 4 ganhos de 16
    const g = screen.getAllByRole("row").find((r) => r.textContent?.includes("google_busca") && r.textContent.includes("Lead → venda"))!;
    expect(within(g).getByText("20.0%")).toBeTruthy();
  });

  it("insights do Google: barras com texto do servidor como texto", async () => {
    abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    expect(screen.getByText("<i>Direito</i>")).toBeTruthy();
    expect(screen.getByText(/2 · 20,0% de 10 leads/)).toBeTruthy();
    expect(screen.getByText(/3 · 60%/)).toBeTruthy();
    expect(screen.getByText("Sem dados no período.")).toBeTruthy();
  });

  it("origem Meta: só a rota da Meta; Google: só a do Google", async () => {
    const ch = abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    ch.length = 0;
    fireEvent.change(screen.getByLabelText("Origem"), { target: { value: "meta" } });
    await waitFor(() => expect(screen.getByTestId("status").textContent).toBe("Meta: OK (coletando origem de 4 contatos)"));
    expect(chamadasApi(ch).map((c) => c.url)).toEqual([`/api/meta/campaigns?${P}`]);
    expect(card("Vendas Google").textContent).toContain("—");
    expect(screen.getByText("aparece na origem Todos ou Google")).toBeTruthy();
    ch.length = 0;
    fireEvent.change(screen.getByLabelText("Origem"), { target: { value: "google" } });
    await waitFor(() => expect(screen.getByTestId("status").textContent).toBe("Google: OK"));
    expect(chamadasApi(ch).map((c) => c.url)).toEqual([`/api/google/campaigns?${P}`]);
    ch.length = 0;
    fireEvent.change(screen.getByLabelText("Origem"), { target: { value: "sem-campanha" } });
    await waitFor(() => expect(screen.getByTestId("status").textContent).toBe("Sem campanha: sem dados"));
    expect(chamadasApi(ch).map((c) => c.url)).toEqual([`/api/sem-campanha/leads?${P}`]);
  });

  it("atalhos e datas refazem a consulta; Atualizar refaz a mesma", async () => {
    const ch = abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    ch.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "7 dias" }));
    await waitFor(() => expect(chamadasApi(ch).length).toBe(3));
    expect(chamadasApi(ch)[0].url).toBe(`/api/meta/campaigns?from=${somarDias(HOJE, -6)}&to=${HOJE}`);
    // "De" antes de "Mês": no dia 7 de cada mês, "7 dias" e "Mês" dão o mesmo período e a
    // tela (com razão) não consulta de novo. 01/11/2026 já passou, então nunca coincide com eles.
    ch.length = 0;
    fireEvent.change(screen.getByLabelText("De"), { target: { value: "2026-11-01" } });
    await waitFor(() => expect(chamadasApi(ch).length).toBe(3));
    expect(chamadasApi(ch)[0].url).toBe(`/api/meta/campaigns?from=2026-11-01&to=${HOJE}`);
    ch.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Mês" }));
    await waitFor(() => expect(chamadasApi(ch).length).toBe(3));
    expect(chamadasApi(ch)[0].url).toBe(`/api/meta/campaigns?from=${HOJE.slice(0, 8)}01&to=${HOJE}`);
    ch.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(chamadasApi(ch).length).toBe(3));
    expect(chamadasApi(ch)[0].url).toBe(`/api/meta/campaigns?from=${HOJE.slice(0, 8)}01&to=${HOJE}`);
  });

  it("filtros de formato, campanha e busca atuam na tela sem chamar a API", async () => {
    const ch = abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    ch.length = 0;
    fireEvent.change(screen.getByLabelText("Formato"), { target: { value: "CAROUSEL" } });
    expect(screen.getByTestId("contagem").textContent).toBe("1");
    expect(card("Total Leads").textContent).toBe("10");
    fireEvent.change(screen.getByLabelText("Formato"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Buscar campanhas"), { target: { value: "GOOGLE" } });
    expect(screen.getByTestId("contagem").textContent).toBe("1");
    expect(card("Vendas Google").textContent).toBe("2 (20.0%)");
    fireEvent.change(screen.getByLabelText("Buscar campanhas"), { target: { value: "nada" } });
    expect(await screen.findByText("Nenhuma campanha encontrada")).toBeTruthy();
    expect(chamadasApi(ch)).toEqual([]);
  });

  it("gráficos de origem: só ao abrir o bloco; Total sem Sem Campanha, Ganhos e Perdidos com", async () => {
    abrir();
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("3"));
    expect(graficos.length).toBe(0);
    const resumo = screen.getByText("Comparar origens");
    const bloco = resumo.closest("details") as HTMLDetailsElement;
    bloco.open = true;
    fireEvent(bloco, new Event("toggle"));
    await waitFor(() => expect(graficos.length).toBe(3));
    expect(graficos.map((g) => g.config.data.labels)).toEqual([["Meta Ads", "Google Ads"], ["Meta Ads", "Google Ads", "Sem Campanha"], ["Meta Ads", "Google Ads", "Sem Campanha"]]);
    expect(graficos[0].config.data.datasets[0].data).toEqual([26, 10]);
    expect(graficos[1].config.data.datasets[0].data).toEqual([4, 1, 0]);
    expect(graficos[0].config.options.plugins.tooltip.callbacks.label({ parsed: 26 })).toBe(" 26 leads (72.2%)");
    expect(screen.getByText("26 (72.2%)")).toBeTruthy();
  });

  it("com uma origem só com dados, não há gráfico de origens", async () => {
    abrir((c) => (c.url.startsWith("/api/google/") ? json({ status: "VAZIO", campaigns: [], insights: null }) : undefined));
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("2"));
    expect(screen.queryByText("Comparar origens")).toBeNull();
    expect(screen.queryByText("Vendas Google por campanha, curso e polo")).toBeNull();
  });

  it("erro do servidor numa origem: aparece na tela e o status avisa; as outras seguem", async () => {
    abrir((c) => (c.url.startsWith("/api/google/") ? json({ error: "google fora" }, 500) : undefined));
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("2"));
    expect((await screen.findByRole("alert")).textContent).toBe("Google: google fora");
    expect(screen.getByTestId("status").textContent).toContain("Google: erro");
    expect(screen.getByTestId("status").style.color).toBe("var(--aviso)");
  });

  it("origem única com erro: ERRO em vermelho e a mensagem do servidor", async () => {
    abrir((c) => (c.url.startsWith("/api/meta/") ? json({ error: "n8n caiu" }, 500) : undefined));
    await waitFor(() => expect(screen.getByTestId("contagem").textContent).toBe("1"));
    fireEvent.change(screen.getByLabelText("Origem"), { target: { value: "meta" } });
    await waitFor(() => expect(screen.getByTestId("status").textContent).toBe("ERRO"));
    expect(screen.getByRole("alert").textContent).toBe("Meta: n8n caiu");
    expect(screen.getByTestId("status").style.color).toBe("var(--negativo)");
    expect(screen.getByTestId("contagem").textContent).toBe("0");
  });

  it("sem permissão (403): mensagem do front em cada origem", async () => {
    abrir((c) => (/^\/api\/(meta|google|sem-campanha)\//.test(c.url) ? json({ error: "negado" }, 403) : undefined));
    await waitFor(() => expect(screen.getAllByRole("alert").map((a) => a.textContent)).toEqual(["Meta: Você não tem permissão para esta tela.", "Google: Você não tem permissão para esta tela.", "Sem campanha: Você não tem permissão para esta tela."]));
    expect(screen.getAllByRole("alert")[0].textContent).toBe("Meta: Você não tem permissão para esta tela.");
    expect(screen.getByTestId("status").style.color).toBe("var(--negativo)");
  });

  it("sem a página no /api/me, a rota não abre a tela", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await screen.findAllByText(/./);
    await new Promise((r) => setTimeout(r, 50));
    expect(chamadasApi(ch)).toEqual([]);
    expect(screen.queryByLabelText("Origem")).toBeNull();
  });
});
