import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { hojeIso, somarDias } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";
import { consultoresValidos, fmtTempo } from "./feedback/calculo";
import { FEEDBACK_WEBHOOK } from "./Feedback";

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
  return { Chart, LineController: nada, LineElement: nada, PointElement: nada, CategoryScale: nada, LinearScale: nada, Tooltip: nada, Legend: nada, Filler: nada };
});

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const HOJE = hojeIso();
const INI = somarDias(HOJE, -16);
const URL_TODOS = `${FEEDBACK_WEBHOOK}?start=${INI}&end=${HOJE}&topN=5`;
const URL_ANA = `${URL_TODOS}&consultor=${encodeURIComponent("Ana Lima")}`;

const SERIE = [
  { date: "2026-11-02", atendimentos: 10, nota_media: 8 },
  { date: "2026-11-01", atendimentos: 4, nota_media: null },
];
const TODOS = {
  global: { total_atendimentos: 1234, notas_informadas: 56, nota_media: 7.55, tempo_medio_resposta_min: 2.5, tempo_medio_atendimento_min: 10.25, serie_dia_global: SERIE },
  consultores: [
    { consultor: "bia souza", metricas: { total_atendimentos: 50, notas_informadas: 5, nota_media: 9, tempo_medio_resposta_min: 1, tempo_medio_atendimento_min: 5 } },
    { consultor: "Ana Lima", total_atendimentos: 100, notas_informadas: 10, nota_media: 6, tempo_medio_resposta_min: 4, tempo_medio_atendimento_min: 8 },
    { consultor: "Não informado", total_atendimentos: 999 },
    { consultor: "Atendentes automáticos", total_atendimentos: 500 },
  ],
};
const DETALHE_ANA = {
  ...TODOS,
  consultor_detalhe: { consultor: "Ana Lima", feedback_geral: "Linha 1\nLinha **forte**", feedback_positivo: "<img src=x onerror=alert(1)>", feedback_negativo: "Não informado", serie_dia: SERIE },
};

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("feedback", (c) => {
    const e = extra(c);
    if (e) return e;
    if (c.url === URL_TODOS) return json(TODOS);
    if (c.url === URL_ANA) return json(DETALHE_ANA);
    return undefined;
  });
}
const webhook = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith(FEEDBACK_WEBHOOK));

describe("Feedback acadêmico", () => {
  it("regras de cálculo: junta nomes, tira robôs e ordena por atendimentos", () => {
    const l = consultoresValidos([
      { consultor: "danúbia", total_atendimentos: 10, nota_media: 8, notas_informadas: 2 },
      { consultor: "Danubia", total_atendimentos: 30, nota_media: 6, notas_informadas: 2 },
      { consultor: "NaN" },
      { consultor: "Só consta apenas isto" },
    ]);
    expect(l.length).toBe(1);
    expect(l[0].consultor).toBe("Danubia");
    expect(l[0].total_atendimentos).toBe(40);
    expect(l[0].nota_media).toBe(7);
    expect(l[0].nomes_originais).toEqual(["danúbia", "Danubia"]);
    expect(fmtTempo(2.5)).toBe("2:30");
    expect(fmtTempo(null)).toBe("--:--");
  });

  it("resposta em branco (o n8n sem resultado no período) não é erro", async () => {
    const ch = abrir((c) => (c.url === URL_TODOS ? new Response("", { status: 200 }) : undefined));
    await waitFor(() => expect(webhook(ch).length).toBe(1));
    await waitFor(() => expect(screen.queryByText(/Carregando/)).toBeNull());
    expect(screen.queryByText(/Unexpected end of JSON/)).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("abre: uma consulta no webhook (últimos 16 dias), KPIs, ranking e gráfico", async () => {
    const ch = abrir();
    await screen.findByText("Ana Lima", { selector: "span" });
    expect(webhook(ch).map((c) => [c.url, c.metodo])).toEqual([[URL_TODOS, "GET"]]);
    expect(screen.getByTestId("kpi-Total atendimentos").textContent).toBe("1.234");
    expect(screen.getByTestId("kpi-Nota atendimento").textContent).toBe("7.5");
    expect(screen.getByText("56 notas informadas")).toBeTruthy();
    expect(screen.getByTestId("kpi-T. resposta").textContent).toBe("2:30");
    expect(screen.getByTestId("kpi-T. atendimento").textContent).toBe("10:15");
    expect(screen.getByTestId("kpi-Nota produtividade").textContent).not.toBe("--");
    // Ordem por atendimentos: Ana (100) antes de Bia (50); "Não informado" e robôs ficam fora.
    const nomes = screen.getAllByLabelText(/^Ver detalhes de /).map((b) => b.getAttribute("aria-label"));
    expect(nomes).toEqual(["Ver detalhes de Ana Lima", "Ver detalhes de Bia Souza"]);
    expect(screen.queryByText("Não informado")).toBeNull();
    // Lista do filtro com a contagem.
    expect(screen.getByRole("option", { name: "Ana Lima (100)" })).toBeTruthy();
    // Gráfico global: duas séries, ordenado por data, nota no eixo da direita de 0 a 10, legenda visível.
    const cfg = graficos[0].config;
    expect(cfg.data.datasets.map((d: any) => d.label)).toEqual(["Atendimentos", "Nota Atendimento"]);
    expect(cfg.data.datasets[0].data).toEqual([4, 10]);
    expect(cfg.options.scales.y1.max).toBe(10);
    expect(cfg.options.plugins.legend.position).toBe("top");
  });

  it("período maior que 16 dias ou sem datas: avisa e não consulta", async () => {
    const ch = abrir();
    await screen.findByText("Ana Lima", { selector: "span" });
    fireEvent.change(screen.getByLabelText("Data início"), { target: { value: somarDias(HOJE, -30) } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Período máximo: 16 dias. Você selecionou 30 dias.");
    fireEvent.change(screen.getByLabelText("Data início"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    await waitFor(() => expect(screen.getByRole("alert").textContent).toBe("Selecione as datas"));
    expect(webhook(ch).length).toBe(1);
  });

  it("Buscar com os mesmos filtros consulta de novo; com outra data usa a nova", async () => {
    const ch = abrir((c) => (c.url.startsWith(FEEDBACK_WEBHOOK) ? json(TODOS) : undefined));
    await screen.findByText("Ana Lima", { selector: "span" });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    await waitFor(() => expect(webhook(ch).length).toBe(2));
    const novo = somarDias(HOJE, -3);
    fireEvent.change(screen.getByLabelText("Data início"), { target: { value: novo } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    await waitFor(() => expect(webhook(ch).map((c) => c.url)).toContain(`${FEEDBACK_WEBHOOK}?start=${novo}&end=${HOJE}&topN=5`));
  });

  it("ver detalhe: consulta com consultor, texto sem HTML, gráfico do consultor; voltar refaz sem consultor", async () => {
    const ch = abrir();
    fireEvent.click(await screen.findByLabelText("Ver detalhes de Ana Lima"));
    expect(await screen.findByText("Feedbacks e métricas detalhadas")).toBeTruthy();
    expect(webhook(ch).map((c) => c.url)).toEqual([URL_TODOS, URL_ANA]);
    expect(screen.getByRole("heading", { name: "Ana Lima" })).toBeTruthy();
    expect(screen.getByText("forte").tagName).toBe("STRONG");
    expect(screen.getByText(/Linha 1/)).toBeTruthy();
    expect(screen.getByText("<img src=x onerror=alert(1)>")).toBeTruthy();
    expect(document.querySelector("img[src='x']")).toBeNull();
    expect(screen.getByText("Nenhum feedback disponível")).toBeTruthy();
    expect(screen.queryByText("Ranking de consultores")).toBeNull();
    expect(graficos[graficos.length - 1].config.data.datasets[0].data).toEqual([4, 10]);
    fireEvent.click(screen.getByRole("button", { name: "Voltar para Todos" }));
    await screen.findByText("Ranking de consultores");
    expect(webhook(ch).slice(-1)[0].url).toBe(URL_TODOS);
  });

  it("ver exemplos: consulta com consultor, tipo e datas; mostra exemplos e conversa sob demanda", async () => {
    const urlEx = `${FEEDBACK_WEBHOOK}?consultor=${encodeURIComponent("Ana Lima")}&tipo=positivo&start=${INI}&end=${HOJE}`;
    const ch = abrir((c) =>
      c.url === urlEx
        ? json({ total: 1, exemplos: [{ titulo: "Boa <b>escuta</b>", nota_atendimento: 9, explicacao: "Ouviu o aluno", trechos: ["Entendi sua dúvida"], acoes_recomendadas: ["Manter"], conversa: "Aluno: oi\nAna: olá" }] })
        : undefined,
    );
    fireEvent.click(await screen.findByLabelText("Ver detalhes de Ana Lima"));
    await screen.findByText("Pontos positivos");
    fireEvent.click(screen.getAllByRole("button", { name: "Ver exemplos" })[0]);
    const d = await screen.findByRole("dialog");
    expect(await within(d).findByText("Boa <b>escuta</b>")).toBeTruthy();
    expect(within(d).getByText("1 exemplo encontrado")).toBeTruthy();
    expect(within(d).getByText("⭐ 9.0")).toBeTruthy();
    expect(within(d).getByText('"Entendi sua dúvida"')).toBeTruthy();
    expect(within(d).getByText("💡 Manter")).toBeTruthy();
    expect(within(d).queryByText(/Aluno: oi/)).toBeNull();
    fireEvent.click(within(d).getByRole("button", { name: /Ver conversa completa/ }));
    expect(within(d).getByText(/Aluno: oi/)).toBeTruthy();
    expect(webhook(ch).filter((c) => c.url === urlEx).length).toBe(1);
    fireEvent.click(within(d).getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("exemplos: erro do webhook na tela do modal; sem exemplos mostra aviso", async () => {
    const urlNeg = `${FEEDBACK_WEBHOOK}?consultor=${encodeURIComponent("Ana Lima")}&tipo=negativo&start=${INI}&end=${HOJE}`;
    abrir((c) => (c.url === urlNeg ? json({}, 502) : undefined));
    fireEvent.click(await screen.findByLabelText("Ver detalhes de Ana Lima"));
    await screen.findByText("Pontos positivos");
    fireEvent.click(screen.getAllByRole("button", { name: "Ver exemplos" })[1]);
    const d = await screen.findByRole("dialog");
    expect((await within(d).findByRole("alert")).textContent).toBe("Erro: HTTP 502");
  });

  it("erro do webhook (HTTP 500) aparece na tela", async () => {
    abrir((c) => (c.url.startsWith(FEEDBACK_WEBHOOK) ? json({ x: 1 }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toBe("Erro: HTTP 500");
  });

  it("sem permissão para a página: tela não encontrada e nenhuma chamada ao webhook", async () => {
    const ch = abrirTela("feedback", () => json(TODOS), true, ["dashboard"]);
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
    expect(webhook(ch)).toEqual([]);
  });
});
