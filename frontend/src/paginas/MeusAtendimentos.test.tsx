import { act, cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { hojeIso, somarDias } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";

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

const HOJE = hojeIso();
const INI = somarDias(HOJE, -6);
const ANT_FIM = somarDias(INI, -1);
const ANT_INI = somarDias(ANT_FIM, -6);
const url = (ini: string, fim: string, consultor?: string) => `/api/meus-atendimentos?start=${ini}&end=${fim}&topN=5${consultor ? `&consultor=${encodeURIComponent(consultor).replace(/%20/g, "+")}` : ""}`;

const ME_CONSULTOR = { ok: true, is_admin: false, kommo_user_id: 5, consultor_nome: "Ana Lima", categoria: "Acadêmico" };
const ME_ADMIN = { ok: true, is_admin: true, kommo_user_id: null, consultor_nome: null, categoria: null };

// 3 dias de dados: ontem 10, hoje 20 (nota 8); 30 no total; resposta em 3 min.
const ATUAL = {
  ok: true,
  global: { total_atendimentos: 30, notas_informadas: 12, nota_media: 8.5, tempo_medio_resposta_min: 3.5 },
  serie_dia_global: [
    { date: somarDias(HOJE, -1), atendimentos: 10, nota_media: 7 },
    { date: HOJE, atendimentos: 20, nota_media: 8 },
  ],
  consultores: [{ consultor: "Zeca" }, { consultor: "Ana Lima" }, { consultor: "felipe" }],
  consultor_detalhe: null,
};
const ANTERIOR = { ok: true, global: { total_atendimentos: 20 } };

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(me: unknown, resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "meus_atendimentos",
    (c) => {
      const r = resposta(c);
      if (r) return r;
      if (c.url === "/api/meus-atendimentos/me") return json(me);
      if (c.url === url(INI, HOJE) || c.url.startsWith(url(INI, HOJE) + "&")) return json(ATUAL);
      if (c.url.startsWith(url(ANT_INI, ANT_FIM))) return json(ANTERIOR);
      return undefined;
    },
    admin,
    paginas,
  );
}
const ma = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/meus-atendimentos")).map((c) => c.url);
const kpi = (r: string) => document.querySelector(`[data-kpi="${r}"]`)?.textContent;

describe("Meus Atendimentos", () => {
  it("consultor: /me e os dois períodos (atual e anterior), sem filtro de consultor", async () => {
    const ch = abrir(ME_CONSULTOR, undefined, false, ["dashboard", "meus_atendimentos"]);
    await waitFor(() => expect(kpi("total")).toBe("30"));
    expect(ma(ch).sort()).toEqual(["/api/meus-atendimentos/me", url(INI, HOJE), url(ANT_INI, ANT_FIM)].sort());
    expect(document.querySelector("[data-ola]")?.textContent).toBe("Bem-vindo, Ana Lima. Aqui está o seu desempenho recente.");
    expect(screen.queryByLabelText("Consultor")).toBeNull();
    expect(kpi("dia")).toBe("20");
    expect(kpi("dia-sub")).toContain("Hoje, ");
    expect(kpi("dia-sub")).toContain("média 15/dia");
    expect(screen.getByText("+100.0%")).toBeTruthy();
    expect(kpi("resposta")).toBe("3m 30s");
    expect(screen.getByText("Dentro da meta")).toBeTruthy();
    expect(kpi("nota")).toBe("8.50");
    expect(kpi("nota-sub")).toBe("12 avaliações");
    expect(kpi("total-delta")).toBe("+50.0% vs período anterior");
    expect(document.querySelector("[data-feedback]")).toBeNull();
  });

  it("nota de produtividade: pesos 0,4 volume, 0,3 tempo, 0,3 nota", async () => {
    abrir(ME_CONSULTOR);
    // volume: a série tem 2 pontos, 30/2 = 15 por dia = 10; tempo 3,5 min = 10; nota 8,5 → 0,4*10 + 0,3*10 + 0,3*8,5 = 9,55
    await waitFor(() => expect(kpi("produtividade")).toBe("96%"));
    expect(screen.getByText("Nota: 9.6 / 10")).toBeTruthy();
    expect(screen.getByText("ALTA")).toBeTruthy();
  });

  it("gráfico usa a série expandida até o fim do período e cores do tema", async () => {
    abrir(ME_CONSULTOR);
    await waitFor(() => expect(graficos.length).toBeGreaterThan(0));
    const g = graficos[graficos.length - 1].config;
    expect(g.data.labels).toHaveLength(7);
    expect(g.data.datasets[0].data).toEqual([0, 0, 0, 0, 0, 10, 20]);
    expect(g.data.datasets[1].data).toEqual([null, null, null, null, null, 7, 8]);
    expect(g.options.scales.y1.max).toBe(10);
    expect(g.options.plugins.legend.display).toBe(false);
  });

  it("admin: seletor com todos os consultores (nomes unificados), sem /me de consultor no filtro", async () => {
    const ch = abrir(ME_ADMIN);
    const sel = (await screen.findByLabelText("Consultor")) as HTMLSelectElement;
    await waitFor(() => expect(sel.options.length).toBe(4));
    expect(Array.from(sel.options).map((o) => o.textContent)).toEqual(["Todos os consultores", "Ana Lima", "Felipe Guimarães", "Zeca"]);
    expect(document.querySelector("[data-ola]")?.textContent).toBe("Visão geral — você pode filtrar pelo consultor desejado.");
    await waitFor(() => expect(document.querySelector("[data-info]")?.textContent).toBe("Visão global do período."));
    expect(ma(ch)).toContain(url(INI, HOJE));
  });

  it("admin: escolher consultor espera 180 ms e refaz as duas consultas com ?consultor=", async () => {
    const ch = abrir(ME_ADMIN);
    const sel = (await screen.findByLabelText("Consultor")) as HTMLSelectElement;
    await waitFor(() => expect(sel.options.length).toBe(4));
    const antes = ma(ch).length;
    fireEvent.change(sel, { target: { value: "Ana Lima" } });
    expect(ma(ch)).toHaveLength(antes);
    await waitFor(() => expect(ma(ch)).toContain(url(INI, HOJE, "Ana Lima")));
    expect(ma(ch)).toContain(url(ANT_INI, ANT_FIM, "Ana Lima"));
    expect(ma(ch)).toHaveLength(antes + 2);
    await waitFor(() => expect(document.querySelector("[data-info]")?.textContent).toBe("Filtrando por Ana Lima."));
    expect(sel.options.length).toBe(4);
  });

  it("atalho de 15 dias e Aplicar refazem as consultas com as datas dos campos", async () => {
    const ch = abrir(ME_CONSULTOR);
    await waitFor(() => expect(kpi("total")).toBe("30"));
    const ini15 = somarDias(HOJE, -14);
    fireEvent.click(screen.getByRole("button", { name: "Últ. 15 dias" }));
    await waitFor(() => expect(ma(ch)).toContain(url(ini15, HOJE)));
    expect(ma(ch)).toContain(url(somarDias(ini15, -15), somarDias(ini15, -1)));
    expect(screen.getByRole("button", { name: "Últ. 15 dias" }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.change(screen.getByLabelText("Data inicial"), { target: { value: HOJE } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(ma(ch)).toContain(url(HOJE, HOJE)));
    expect(ma(ch)).toContain(url(somarDias(HOJE, -1), somarDias(HOJE, -1)));
  });

  it("sem datas mostra o aviso e não consulta", async () => {
    const ch = abrir(ME_CONSULTOR);
    await waitFor(() => expect(kpi("total")).toBe("30"));
    const antes = ma(ch).length;
    fireEvent.change(screen.getByLabelText("Data final"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione as datas.");
    expect(ma(ch)).toHaveLength(antes);
  });

  it("erro do servidor aparece na tela (a dica do n8n tem prioridade)", async () => {
    abrir(ME_CONSULTOR, (c) =>
      c.url === url(INI, HOJE) ? json({ ok: false, error: "timeout", hint: "O webhook do n8n demorou para responder. Tente um período menor." }, 502) : undefined,
    );
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao carregar dados: O webhook do n8n demorou para responder. Tente um período menor.");
  });

  it("erro só no período anterior é ignorado", async () => {
    abrir(ME_CONSULTOR, (c) => (c.url === url(ANT_INI, ANT_FIM) ? json({ error: "x" }, 500) : undefined));
    await waitFor(() => expect(kpi("total")).toBe("30"));
    expect(kpi("total-delta")).toBe("Sem dado anterior");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("falha do /me cai em consultor comum e ainda carrega", async () => {
    abrir({}, (c) => (c.url === "/api/meus-atendimentos/me" ? json({ error: "x" }, 500) : undefined));
    await waitFor(() => expect(kpi("total")).toBe("30"));
    expect(screen.queryByLabelText("Consultor")).toBeNull();
    expect(document.querySelector("[data-ola]")?.textContent).toBe("Bem-vindo, Consultor. Aqui está o seu desempenho recente.");
  });

  it("mostra o feedback do n8n como texto (sem HTML) e some quando não há", async () => {
    abrir(ME_CONSULTOR, (c) =>
      c.url === url(INI, HOJE)
        ? json({ ...ATUAL, consultor_detalhe: { consultor: "Ana Lima", metricas: { total_atendimentos: 30, feedback_geral: "Bom <b>trabalho</b>", feedback_positivo: "Rápida", feedback_negativo: null } } })
        : undefined,
    );
    expect(await screen.findByText("Bom <b>trabalho</b>")).toBeTruthy();
    expect(document.querySelector("main b")).toBeNull();
    expect(screen.getByText("Rápida")).toBeTruthy();
    expect(screen.getByText("Oportunidades")).toBeTruthy();
  });

  it("sem a página no /api/me não abre a tela nem chama a API", async () => {
    const ch = abrir(ME_CONSULTOR, undefined, false, ["dashboard"]);
    await waitFor(() => expect(ch.some((c) => c.url === "/api/me")).toBe(true));
    await act(async () => {
      await new Promise((r) => setTimeout(r, 30));
    });
    expect(screen.queryByText("Atendimento vs Nota")).toBeNull();
    expect(ma(ch)).toHaveLength(0);
  });
});
