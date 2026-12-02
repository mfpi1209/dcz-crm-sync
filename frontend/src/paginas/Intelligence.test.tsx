import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { montarAlertas } from "./intelligence/calculo";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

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
  return { Chart, ArcElement: nada, DoughnutController: nada, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada, Legend: nada, Filler: nada };
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  graficos.length = 0;
});

const U_INFO = "/api/upload/info";
const U_COMP = "/api/snapshots/compare?tipo=matriculados&periodo=6m";
const U_CROSS = (b: string, nivel = "") => `/api/snapshots/crossref?tipo_a=matriculados&tipo_b=${b}${nivel ? `&nivel=${encodeURIComponent(nivel)}` : ""}`;
const U_SCORES = "/api/engagement/scores?per_page=1";
const U_LOG = "/api/comm/log?limit=30&channel=";
const U_FILA = "/api/comm/queue?limit=100";

const INFO = { snapshots: { matriculados: { row_count: 12000, uploaded_at: "30/11/2026 10:00" }, inadimplentes: { row_count: 900, uploaded_at: "29/11/2026 09:00" }, concluintes: null } };
const COMP = {
  snap_a: { row_count: 12000, uploaded_at: "30/11/2026 10:00" },
  snap_b: { row_count: 10000, uploaded_at: "30/05/2026 10:00" },
  delta_total: 2000,
  novos: 3000,
  removidos: 1000,
  mantidos: 9000,
  stats_a: { total_alunos: 12000, pct_inadimplencia: 7.5, texto: "x" },
  stats_b: { total_alunos: 10000, pct_inadimplencia: 8 },
};
const CROSS: Record<string, unknown> = {
  [U_CROSS("inadimplentes")]: { total_a: 1000, total_b: 150, em_ambos: 100, apenas_a: 900, apenas_b: 50 },
  [U_CROSS("acesso_ava")]: { total_a: 1000, total_b: 800, em_ambos: 800, apenas_a: 200, apenas_b: 0 },
  [U_CROSS("sem_rematricula")]: { total_a: 1000, total_b: 30, em_ambos: 5, apenas_a: 995, apenas_b: 25 },
  [U_CROSS("concluintes")]: { total_a: 0, total_b: 0, em_ambos: 0 },
  [U_CROSS("inadimplentes", "Graduação")]: { total_a: 800, total_b: 120, em_ambos: 160, apenas_a: 640, apenas_b: 0 },
  [U_CROSS("inadimplentes", "Pós-Graduação")]: { total_a: 200, total_b: 30, em_ambos: 10, apenas_a: 190, apenas_b: 0 },
};
const SCORES = { summary: { engajado: 600, atencao: 200, em_risco: 100, critico: 100 }, has_ava_snapshot: true, sem_ava_count: 1234 };
const LOG = { log: [{ sent_at: "30/11/2026 08:00", rgm: "123", rule_name: "Regra <b>1</b>", channel: "whatsapp", status: "enviado", message_preview: "Olá <i>aluno</i> " + "x".repeat(100) }] };
const FILA = { queue: [{ status: "enviado" }, { status: "enviado" }, { status: "pendente" }, { status: "falha" }, { status: "falha" }, { status: "falha" }] };

function padrao(c: Chamada): Response | undefined {
  if (c.url === U_INFO) return json(INFO);
  if (c.url.startsWith("/api/snapshots/compare")) return json(COMP);
  if (c.url in CROSS) return json(CROSS[c.url]);
  if (c.url.startsWith("/api/engagement/scores")) return json(SCORES);
  if (c.url.startsWith("/api/comm/log")) return json(LOG);
  if (c.url === U_FILA) return json(FILA);
  return undefined;
}
const APIS = (c: Chamada) => c.url.startsWith("/api/") && c.url !== "/api/me" && c.url !== "/api/me/fixadas" && c.url !== "/api/avisos/nao-lidos";
const urls = (c: Chamada[]) => c.filter(APIS).map((x) => x.url);

async function abrir(extra: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  const c = abrirTela("intelligence", (x) => extra(x) ?? padrao(x), admin, paginas);
  await screen.findByRole("region", { name: "Visão Geral dos Snapshots" }, { timeout: 5000 });
  return c;
}
const secao = (n: string) => screen.getByRole("region", { name: n });

describe("Inteligência", () => {
  it("ao abrir: uma chamada por URL (6 cruzamentos, escores uma vez), todas GET", async () => {
    const c = await abrir();
    await waitFor(() => expect(urls(c).length).toBe(11));
    expect(urls(c).sort()).toEqual([U_INFO, U_COMP, ...Object.keys(CROSS), U_SCORES, U_LOG, U_FILA].sort());
    expect(c.filter(APIS).every((x) => x.metodo === "GET")).toBe(true);
  });

  it("mostra visão geral, comparação, cruzamentos, engajamento e comunicações", async () => {
    await abrir();
    const geral = secao("Visão Geral dos Snapshots");
    expect(await within(geral).findByText("12.000")).toBeTruthy();
    expect(within(geral).getByText("900")).toBeTruthy();
    expect(within(geral).getAllByText("Nenhum snapshot").length).toBe(3);

    const comp = secao("Comparação Temporal");
    expect(await within(comp).findByText("Snapshot Atual")).toBeTruthy();
    expect(within(comp).getByText(/\+2\.000/)).toBeTruthy();
    expect(within(comp).getByText("(20.0%)")).toBeTruthy();
    expect(within(comp).getByText("+3000 novos")).toBeTruthy();
    expect(within(comp).getByText("-1000 saíram")).toBeTruthy();
    expect(within(comp).getByText("9000 mantidos")).toBeTruthy();

    const cruz = secao("Cruzamentos entre Bases");
    expect(await within(cruz).findByText("(10.0%)")).toBeTruthy();
    expect(within(cruz).getByText("(80.0%)")).toBeTruthy();
    expect(within(cruz).getByText("Sem dados")).toBeTruthy();

    const eng = secao("Engajamento AVA (Blackboard)");
    expect(await within(eng).findByText("1.234")).toBeTruthy();
    expect(within(eng).getByText("(60.0%)")).toBeTruthy();
    expect(within(eng).getByText("1.000")).toBeTruthy();

    const com = secao("Monitor de Comunicações");
    expect(await within(com).findByLabelText("Total Enviados")).toBeTruthy();
    expect(within(com).getByLabelText("Total Enviados").textContent).toBe("2");
    expect(within(com).getByLabelText("Pendentes").textContent).toBe("1");
    expect(within(com).getByLabelText("Falhas").textContent).toBe("3");
    expect(within(com).getByText("Regra <b>1</b>")).toBeTruthy();
    expect(within(com.querySelector("tbody") as HTMLElement).getByText("WhatsApp")).toBeTruthy();
    expect(within(com).getByText(/^Olá <i>aluno<\/i> x+$/).textContent!.length).toBe(80);
  });

  it("alertas: níveis, textos e links de exportação", async () => {
    await abrir();
    const al = secao("Alertas e Insights");
    expect(await within(al).findByText("Graduação: 160 inadimplentes (20.0%)")).toBeTruthy();
    expect(within(al).getByText("Pós-Graduação: 10 inadimplentes (5.0%)")).toBeTruthy();
    expect(within(al).getByText("50 inadimplentes não encontrados como matriculados")).toBeTruthy();
    expect(within(al).getByText("200 matriculados sem registro no AVA (20.0%)")).toBeTruthy();
    expect(within(al).getByText("5 alunos matriculados constam como sem rematrícula")).toBeTruthy();
    const csv = within(al).getByRole("link", { name: "Exportar CSV: Graduação: 160 inadimplentes (20.0%)" });
    expect(csv.getAttribute("href")).toBe("/api/snapshots/crossref/export?tipo_a=matriculados&tipo_b=inadimplentes&subset=em_ambos&nivel=Gradua%C3%A7%C3%A3o");
    expect(csv.getAttribute("target")).toBe("_blank");
    expect(within(al).getByRole("link", { name: /Pós-Graduação: 10/ }).getAttribute("href")).toContain("nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o");
  });

  it("gráfico de risco: valores, rótulos e legenda com cor do tema", async () => {
    await abrir();
    await waitFor(() => expect(graficos.length).toBeGreaterThan(0));
    const g = graficos[graficos.length - 1].config;
    expect(g.type).toBe("doughnut");
    expect(g.data.labels).toEqual(["Engajado", "Atenção", "Em Risco", "Crítico"]);
    expect(g.data.datasets[0].data).toEqual([600, 200, 100, 100]);
    expect(g.options.plugins.legend.labels.color).toBeTruthy();
    expect(g.options.plugins.tooltip.callbacks.label({ label: "Crítico", parsed: 100 })).toBe(" Crítico: 100 (10.0%)");
    expect(screen.getByRole("img", { name: /Distribuição de risco/ })).toBeTruthy();
  });

  it("trocar tipo e período chama só a comparação; Detalhes mostra as métricas", async () => {
    const c = await abrir();
    await waitFor(() => expect(urls(c).length).toBe(11));
    fireEvent.change(screen.getByLabelText("Tipo de Base"), { target: { value: "inadimplentes" } });
    fireEvent.change(screen.getByLabelText("Comparar com"), { target: { value: "1y" } });
    await waitFor(() => expect(urls(c)).toContain("/api/snapshots/compare?tipo=inadimplentes&periodo=1y"));
    expect(urls(c).length).toBe(13);
    fireEvent.click(screen.getByRole("button", { name: "Detalhes" }));
    const det = secao("Comparação Temporal").querySelector("[data-teste=detalhes]") as HTMLElement;
    expect(within(det).getByText("total alunos")).toBeTruthy();
    expect(within(det).getByText("+2.000")).toBeTruthy();
    expect(within(det).queryByText("texto")).toBeNull();
  });

  it("Atualizar refaz todas as consultas, uma vez cada", async () => {
    const c = await abrir();
    await waitFor(() => expect(urls(c).length).toBe(11));
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(urls(c).length).toBe(22));
    expect(urls(c).filter((u) => u === U_SCORES).length).toBe(2);
  });

  it("nível do engajamento muda a consulta e o link de exportação", async () => {
    const c = await abrir();
    fireEvent.change(screen.getByLabelText("Nível"), { target: { value: "Pós-Graduação" } });
    await waitFor(() => expect(urls(c)).toContain("/api/engagement/scores?per_page=1&nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o"));
    expect(screen.getByRole("link", { name: "Exportar CSV" }).getAttribute("href")).toBe("/api/engagement/export-sem-ava?nivel=P%C3%B3s-Gradua%C3%A7%C3%A3o");
  });

  it("filtro de canal chama o log com o canal (a fila não)", async () => {
    const c = await abrir();
    await waitFor(() => expect(urls(c).length).toBe(11));
    fireEvent.change(screen.getByLabelText("Canal"), { target: { value: "email" } });
    await waitFor(() => expect(urls(c)).toContain("/api/comm/log?limit=30&channel=email"));
    expect(urls(c).filter((u) => u === U_FILA).length).toBe(1);
  });

  it("erros do servidor aparecem na tela, cada um na sua seção", async () => {
    await abrir((c) => {
      if (c.url === U_INFO) return json({ error: "banco fora" }, 500);
      if (c.url.startsWith("/api/snapshots/compare")) return json({ error: "Nenhum snapshot para tipo 'matriculados'" }, 404);
      if (c.url === U_CROSS("acesso_ava")) return json({ error: "cruzamento falhou" }, 500);
      if (c.url.startsWith("/api/engagement/scores")) return json({ error: "sem escores" }, 500);
      if (c.url.startsWith("/api/comm/log")) return json({ error: "log fora" }, 500);
      return undefined;
    });
    expect((await within(secao("Visão Geral dos Snapshots")).findByRole("alert")).textContent).toBe("Erro ao carregar visão geral: banco fora");
    expect((await within(secao("Comparação Temporal")).findByRole("alert")).textContent).toBe("Nenhum snapshot para tipo 'matriculados'");
    expect((await within(secao("Cruzamentos entre Bases")).findByRole("alert")).textContent).toBe("cruzamento falhou");
    expect((await within(secao("Engajamento AVA (Blackboard)")).findByRole("alert")).textContent).toBe("sem escores");
    expect((await within(secao("Monitor de Comunicações")).findByRole("alert")).textContent).toBe("log fora");
  });

  it("sem permissão (403): aviso do front nas seções", async () => {
    await abrir((c) => (c.url === U_INFO ? json({ error: "negado" }, 403) : undefined));
    expect((await within(secao("Visão Geral dos Snapshots")).findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
  });

  it("usuário sem a página não vê a tela e não chama nada", async () => {
    const c = abrirTela("intelligence", padrao, false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 50));
    expect(urls(c)).toEqual([]);
  });

  it("aviso quando não há snapshot AVA e dá para fechar", async () => {
    await abrir((c) => (c.url.startsWith("/api/engagement/scores") ? json({ ...SCORES, has_ava_snapshot: false }) : undefined));
    const eng = secao("Engajamento AVA (Blackboard)");
    expect(await within(eng).findByText(/Nenhum snapshot de Acesso AVA encontrado\. Faça upload/)).toBeTruthy();
    fireEvent.click(within(eng).getByRole("button", { name: "Fechar alerta" }));
    expect(within(eng).queryByText(/Nenhum snapshot de Acesso AVA/)).toBeNull();
  });

  it("aviso quando todos estão críticos", async () => {
    await abrir((c) => (c.url.startsWith("/api/engagement/scores") ? json({ summary: { critico: 10 }, has_ava_snapshot: true }) : undefined));
    expect(await screen.findByText(/Todos os alunos estão como Crítico/)).toBeTruthy();
  });

  it("Recalcular: POST sem corpo, botão desabilitado enquanto roda, sucesso no toast e escores refeitos", async () => {
    let solta: (r: Response) => void = () => {};
    const c = await abrir((x) => (x.url === "/api/engagement/recalculate" ? undefined : undefined));
    await waitFor(() => expect(urls(c).length).toBe(11));
    vi.mocked(globalThis.fetch).mockImplementationOnce(() => new Promise<Response>((r) => { solta = r; }));
    fireEvent.click(screen.getByRole("button", { name: "Recalcular" }));
    const b = await screen.findByRole("button", { name: "Recalculando..." });
    expect((b as HTMLButtonElement).disabled).toBe(true);
    solta(json({ processed: 1000, has_ava_snapshot: true, with_ava: 900, without_ava: 100 }));
    expect((await screen.findAllByText("1.000 alunos processados. 900 com dados AVA.")).length).toBeGreaterThan(0);
    await waitFor(() => expect(urls(c).filter((u) => u === U_SCORES).length).toBe(2));
  });

  it("Recalcular: método POST na URL certa e alertas por situação", async () => {
    let resp: Record<string, unknown> = { processed: 10, has_ava_snapshot: false };
    const c = await abrir((x) => (x.url === "/api/engagement/recalculate" ? json(resp) : undefined));
    const clicar = () => fireEvent.click(screen.getByRole("button", { name: "Recalcular" }));
    clicar();
    expect(await screen.findByText(/10 alunos processados\. Nenhum snapshot de Acesso AVA encontrado — todos os scores ficam baixos/)).toBeTruthy();
    const ch = c.filter((x) => x.url === "/api/engagement/recalculate");
    expect(ch[0]).toMatchObject({ metodo: "POST", corpo: null });
    resp = { processed: 10, has_ava_snapshot: true, with_ava: 0, without_ava: 10, ava_rows_total: 5, mat_rows_total: 10 };
    clicar();
    expect(await screen.findByText(/Nenhum aluno teve match com dados AVA \(5 registros AVA, 10 matriculados\)/)).toBeTruthy();
    resp = { processed: 10, has_ava_snapshot: true, with_ava: 3, without_ava: 7 };
    clicar();
    expect(await screen.findByText("10 alunos processados. 3 com dados AVA, 7 sem match.")).toBeTruthy();
    resp = { error: "falha no cálculo" };
    clicar();
    expect((await screen.findByRole("alert")).textContent).toContain("Erro: falha no cálculo");
  });

  it("Recalcular: erro HTTP aparece na tela", async () => {
    await abrir((x) => (x.url === "/api/engagement/recalculate" ? json({ error: "timeout do banco" }, 500) : undefined));
    fireEvent.click(screen.getByRole("button", { name: "Recalcular" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Erro: timeout do banco");
  });

  it("Avaliar Régua: POST, mensagem do servidor no toast e recarrega só o log depois de 3 s", async () => {
    const c = await abrir((x) => (x.url === "/api/comm/evaluate" ? json({ ok: true, message: "Avaliação iniciada em background" }) : undefined));
    await waitFor(() => expect(urls(c).length).toBe(11));
    fireEvent.click(screen.getByRole("button", { name: "Avaliar Régua" }));
    expect((await screen.findAllByText("Avaliação iniciada em background")).length).toBeGreaterThan(0);
    const ev = c.filter((x) => x.url === "/api/comm/evaluate");
    expect(ev.length).toBe(1);
    expect(ev[0]).toMatchObject({ metodo: "POST", corpo: null });
    expect(urls(c).filter((u) => u === U_LOG).length).toBe(1);
    await waitFor(() => expect(urls(c).filter((u) => u === U_LOG).length).toBe(2), { timeout: 5000 });
    expect(urls(c).filter((u) => u === U_FILA).length).toBe(1);
  });

  it("Avaliar Régua: erro do servidor na tela", async () => {
    await abrir((x) => (x.url === "/api/comm/evaluate" ? json({ error: "régua desligada" }, 500) : undefined));
    fireEvent.click(screen.getByRole("button", { name: "Avaliar Régua" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Erro: régua desligada");
  });
});

describe("alertas da Inteligência", () => {
  it("sem dados: nenhum alerta", () => {
    expect(montarAlertas({}).map((a) => a.titulo)).toEqual(["Nenhum alerta no momento"]);
  });

  it("só o total de inadimplentes, sem graduação nem pós: alerta geral", () => {
    const a = montarAlertas({ inad: { total_a: 100, em_ambos: 25 } });
    expect(a[0]).toMatchObject({ nivel: "high", titulo: "25 alunos inadimplentes (25.0%)", exportar: "tipo_a=matriculados&tipo_b=inadimplentes&subset=em_ambos" });
  });

  it("limiares de gravidade", () => {
    expect(montarAlertas({ grad: { total_a: 100, em_ambos: 10 } })[0].nivel).toBe("low");
    expect(montarAlertas({ grad: { total_a: 100, em_ambos: 11 } })[0].nivel).toBe("medium");
    expect(montarAlertas({ ava: { total_a: 100, apenas_a: 16 } })[0].nivel).toBe("medium");
    expect(montarAlertas({ ava: { total_a: 100, apenas_a: 31 } })[0].nivel).toBe("high");
  });
});
