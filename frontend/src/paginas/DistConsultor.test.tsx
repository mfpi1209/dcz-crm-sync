import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { hojeIso, somarDias } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";
import { DIST_WEBHOOK_URL } from "./DistConsultor";
import { consultorKey, flattenAll, mapRows } from "./dist-consultor/calculo";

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
  return {
    Chart,
    ArcElement: nada,
    BarController: nada,
    BarElement: nada,
    CategoryScale: nada,
    LinearScale: nada,
    LineController: nada,
    LineElement: nada,
    PieController: nada,
    PointElement: nada,
    Tooltip: nada,
    Legend: nada,
  };
});

const HOJE = hojeIso();
const INI = somarDias(HOJE, -6);
// Lead criado hoje (DD/MM/AAAA): dentro do período dos testes.
const CRIADO = HOJE.split("-").reverse().join("/");

const ME_ADMIN = { ok: true, is_admin: true, kommo_user_id: null, consultor_nome: null };
const ME_ANA = { ok: true, is_admin: false, kommo_user_id: 7, consultor_nome: "Ana" };

// Ana: 10 + 5 leads (Google e Meta); Bia: 20 leads; a última linha é o resumo (sem dia) e não conta.
const WEBHOOK = [
  { consultor: "Ana", origem: "Google", dia: "2026-11-02", total_leads: 10, total_vendas: 2 },
  { consultor: "Ana", origem: "Meta", dia: "2026-11-03", total_leads: 5, total_vendas: 0 },
  { consultor: "Bia", origem: "Google", dia: "2026-11-02", total_leads: 20, total_vendas: 1 },
  { consultor: "Ana", origem: "Google", dia: "", total_leads: 15, total_vendas: 2 },
];
const FECHADAS = { ok: true, data: [{ consultor: "Ana", do_periodo: 2, fora_periodo: 1, total: 3 }, { consultor: "Bia", do_periodo: 1, fora_periodo: 0, total: 1 }] };
const MAT_ORIGEM = {
  ok: true,
  data: [
    { origem: "Google", do_periodo: 3, fora_periodo: 1, total: 4 },
    { origem: "Sem origem preenchida", do_periodo: 0, fora_periodo: 0, total: 0 },
  ],
  total: 4,
};
const MAT_ANA = { ok: true, data: [{ origem: "Google", do_periodo: 2, fora_periodo: 1, total: 3 }] };
const TOTAL_KOMMO = {
  ok: true,
  total: 50,
  total_distribuidos: 35,
  total_kommo: 40,
  so_kommo: [{ id: 99, name: "Lead solto", pipeline_id: 5, created_at: "2026-11-03T10:30:00" }],
};

const ehWebhook = (c: Chamada) => c.url.startsWith(DIST_WEBHOOK_URL);
const ehDist = (c: Chamada) => c.url.startsWith("/api/dist-consultor/");
const rota = (c: Chamada, nome: string) => c.url.startsWith(`/api/dist-consultor/${nome}`);

interface Opcoes {
  me?: unknown;
  meStatus?: number;
  webhook?: (c: Chamada) => Response;
  sync?: (c: Chamada) => Response;
  detalhe?: unknown;
  semOrigem?: unknown;
  matAna?: unknown;
}

function tela(o: Opcoes = {}, admin = true) {
  return abrirTela(
    "dist_consultor",
    (c) => {
      if (c.url === "/api/dist-consultor/me") return json(o.me ?? ME_ADMIN, o.meStatus ?? 200);
      if (ehWebhook(c)) return (o.webhook ?? (() => json(WEBHOOK)))(c);
      if (rota(c, "fechadas-periodo")) return json(FECHADAS);
      if (rota(c, "total-kommo")) return json(TOTAL_KOMMO);
      if (rota(c, "matriculas-por-origem")) return c.url.includes("consultor=") ? json(o.matAna ?? MAT_ANA) : json(MAT_ORIGEM);
      if (rota(c, "detalhe-consultor")) return json(o.detalhe ?? { ok: true, consultor: "Ana", do_periodo: [], fora_periodo: [] });
      if (rota(c, "sem-origem")) return json(o.semOrigem ?? { ok: true, data: [] });
      if (c.url === "/api/comercial-rgm/kommo-sync-lead") return (o.sync ?? (() => json({ ok: true, lead_id: 123, rgm: "48825573", pipeline: "Principal", status: "Ganho" })))(c);
      return undefined;
    },
    admin,
  );
}

const valor = (id: string) => document.querySelector(`[data-teste="${id}"]`)?.textContent;
const esperarCarga = async () => {
  await screen.findByRole("button", { name: "Atualizar" }, { timeout: 5000 });
  await waitFor(() => expect(valor("ultima")).toMatch(/Última atualização/));
};

beforeEach(() => {
  graficos.length = 0;
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("contas", () => {
  it("lê o formato do n8n (lista de listas, itens em json, objeto com listas) e string inválida", () => {
    expect(flattenAll([[{ a: 1 }, { json: { b: 2 } }], { json: { c: 3 } }])).toEqual([{ a: 1 }, { b: 2 }, { c: 3 }]);
    expect(flattenAll({ x: [{ json: { a: 1 } }], y: "texto" })).toEqual([{ a: 1 }]);
    expect(flattenAll("não é json")).toEqual([]);
    expect(flattenAll(JSON.stringify([{ a: 1 }]))).toEqual([{ a: 1 }]);
  });
  it("ignora o resumo (sem dia), linhas sem origem ou sem leads e trava no consultor da sessão", () => {
    const itens = [
      { consultor: "Ana", origem: "G", dia: "2026-11-02", total_leads: 3 },
      { consultor: "Ana", origem: "G", dia: "", total_leads: 9 },
      { consultor: "Ana", origem: "", dia: "2026-11-02", total_leads: 9 },
      { consultor: "Ana", origem: "G", dia: "2026-11-02", total_leads: 0 },
      { consultor: "", origem: "G", dia: "2026-11-02", total: 4 },
      { consultor: "Kamilly", origem: "G", dia: "2026-11-02", total_leads: 1 },
    ];
    expect(mapRows(itens, null).map((r) => [r.consultor, r.leads, r.semConsultor])).toEqual([["Ana", 3, false], ["Sem consultor", 4, true], ["Kamilly", 1, false]]);
    expect(mapRows(itens, "Kamily").map((r) => r.consultor)).toEqual(["Kamilly"]);
    expect(consultorKey(" Kamilly ")).toBe("kamily");
  });
});

describe("Distribuição por consultor: admin", () => {
  it("ao abrir consulta uma vez cada rota, com o período, e mostra os números do Kommo e das matrículas", async () => {
    const c = tela();
    await esperarCarga();
    const web = c.filter(ehWebhook);
    expect(web.length).toBe(1);
    expect(web[0].metodo).toBe("POST");
    expect(JSON.parse(web[0].corpo!)).toEqual({ start_date: INI, end_date: HOJE });
    const qs = `?start_date=${INI}&end_date=${HOJE}`;
    for (const nome of ["fechadas-periodo", "matriculas-por-origem", "total-kommo"]) {
      expect(c.filter((x) => x.url === `/api/dist-consultor/${nome}${qs}`).length).toBe(1);
    }
    expect(c.filter((x) => x.url === "/api/dist-consultor/me").length).toBe(1);
    // nada de consultor/detalhe/sem-origem sem clique, e nenhuma escrita
    expect(c.filter((x) => rota(x, "detalhe-consultor") || rota(x, "sem-origem") || x.metodo !== "GET" && !ehWebhook(x)).length).toBe(0);
    // sem filtro: leads vêm do Kommo (50), média = 50 / 7 dias, matrículas da soma por origem
    expect(valor("m-leads")).toBe("50");
    expect(valor("m-media")).toBe("7,1");
    expect(valor("m-consultores")).toBe("2");
    expect(valor("m-origens")).toBe("2");
    expect(valor("m-matriculas")).toBe("4");
    expect(valor("m-quebra")).toBe("3 no período1 lead antigo");
    expect(valor("m-taxa")).toBe("8.57%"); // 3 vendas / 35 leads do n8n
    expect(screen.getByRole("button", { name: "Atualizar lead" })).toBeTruthy();
    expect(screen.queryByText(/não encontrou linhas/)).toBeNull();
  });

  it("os três gráficos usam as cores do tema e a legenda tem cor própria", async () => {
    tela();
    await esperarCarga();
    await waitFor(() => expect(graficos.filter((g) => !g.destruido).length).toBe(3));
    const vivos = graficos.filter((g) => !g.destruido).map((g) => g.config);
    const barra = vivos.find((g) => g.type === "bar" && !g.options.scales.x.stacked)!;
    expect(barra.data.labels).toEqual(["Bia", "Ana"]); // 20 e 15 leads: ordem decrescente
    expect(barra.data.datasets[0].data).toEqual([20, 15]);
    const pizza = vivos.find((g) => g.type === "pie")!;
    expect(pizza.data.datasets[0].data).toEqual([30, 5]);
    expect(pizza.options.plugins.legend.labels.color).toBeTruthy();
    const pilha = vivos.find((g) => g.type === "bar" && g.options.scales.x.stacked)!;
    expect(pilha.data.labels).toEqual(["02/11/2026", "03/11/2026"]);
    expect(pilha.options.plugins.legend.labels.color).toBeTruthy();
  });

  it("filtro de consultor busca as matrículas por origem dele uma vez e filtra os números", async () => {
    const c = tela();
    await esperarCarga();
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "Ana" } });
    await waitFor(() => expect(valor("m-leads")).toBe("15"));
    await waitFor(() => expect(c.filter((x) => rota(x, "matriculas-por-origem") && x.url.includes("consultor=Ana")).length).toBe(1));
    const pedido = c.find((x) => rota(x, "matriculas-por-origem") && x.url.includes("consultor=Ana"))!;
    expect(pedido.url).toMatch(new RegExp(`start_date=${INI}&end_date=${HOJE}&consultor=Ana&_ts=\\d+`));
    // só consultor: vale o fechadas-periodo dele
    expect(valor("m-matriculas")).toBe("3");
    expect(valor("m-quebra")).toBe("2 no período1 lead antigo");
    expect(valor("m-media")).toBe("7,5"); // sem Kommo: 15 leads em 2 dias
    expect(screen.queryByRole("button", { name: /Total de leads/ })).toBeNull();
    // depois de resolver, não pede de novo
    await screen.findByText("Sem dados", {}, { timeout: 100 }).catch(() => undefined);
    await new Promise((r) => setTimeout(r, 50));
    expect(c.filter((x) => rota(x, "matriculas-por-origem") && x.url.includes("consultor=")).length).toBe(1);
    // a tabela de origens usa os dados do consultor
    const linha = (await screen.findByText("Google", { selector: "td span" })).closest("tr")!;
    expect(within(linha).getAllByRole("cell")[2].textContent).toBe("2");
  });

  it("consultor sem matrícula não faz laço de pedidos e mostra os leads da tabela", async () => {
    const c = tela({ matAna: { ok: true, data: [] } });
    await esperarCarga();
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "Bia" } });
    await waitFor(() => expect(valor("m-leads")).toBe("20"));
    await screen.findByText("Google", { selector: "td span" });
    await new Promise((r) => setTimeout(r, 80));
    expect(c.filter((x) => rota(x, "matriculas-por-origem") && x.url.includes("consultor=Bia")).length).toBe(1);
  });

  it("erro das matrículas do consultor aparece na tabela, sem repetir o pedido", async () => {
    const c = abrirTela("dist_consultor", (x) => {
      if (x.url === "/api/dist-consultor/me") return json(ME_ADMIN);
      if (ehWebhook(x)) return json(WEBHOOK);
      if (rota(x, "matriculas-por-origem") && x.url.includes("consultor=")) return json({}, 500);
      if (rota(x, "matriculas-por-origem") || rota(x, "fechadas-periodo")) return json({ ok: false });
      return json({ ok: false });
    });
    await esperarCarga();
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "Ana" } });
    expect((await screen.findByText(/Erro ao carregar matrículas por origem: HTTP 500/)).getAttribute("role")).toBe("alert");
    await new Promise((r) => setTimeout(r, 60));
    expect(c.filter((x) => x.url.includes("consultor=Ana")).length).toBe(1);
  });

  it("filtro de origem não chama o servidor e mostra só a origem; consultor + origem usa as vendas do n8n", async () => {
    const c = tela();
    await esperarCarga();
    const antes = c.length;
    fireEvent.change(screen.getByLabelText("Origem"), { target: { value: "Google" } });
    await waitFor(() => expect(valor("m-leads")).toBe("30"));
    expect(c.length).toBe(antes);
    expect(valor("m-matriculas")).toBe("4");
    expect(screen.getByText(/Filtrado por origem/).textContent).toContain("Google");
    // cartões: soma das vendas do n8n por consultor (Ana 2, Bia 1), tudo "desta semana"
    expect(Array.from(document.querySelectorAll('[data-teste="cartao-total"]')).map((e) => e.textContent)).toEqual(["2", "1"]);
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "Ana" } });
    await waitFor(() => expect(valor("m-leads")).toBe("10"));
    expect(valor("m-matriculas")).toBe("2");
    expect(valor("m-quebra")).toBeUndefined();
  });

  it("atalhos de período só trocam as datas; Atualizar consulta de novo com elas", async () => {
    const c = tela();
    await esperarCarga();
    const antes = c.length;
    fireEvent.click(screen.getByRole("button", { name: "Ontem" }));
    const ontem = somarDias(HOJE, -1);
    expect((screen.getByLabelText("De") as HTMLInputElement).value).toBe(ontem);
    expect((screen.getByLabelText("Até") as HTMLInputElement).value).toBe(ontem);
    expect(screen.getByRole("button", { name: "Ontem" }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.change(screen.getByLabelText("De"), { target: { value: somarDias(HOJE, -3) } });
    expect(screen.getByRole("button", { name: "Ontem" }).getAttribute("aria-pressed")).toBe("false");
    expect(c.length).toBe(antes);
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(c.filter(ehWebhook).length).toBe(2));
    expect(JSON.parse(c.filter(ehWebhook)[1].corpo!)).toEqual({ start_date: somarDias(HOJE, -3), end_date: ontem });
    await waitFor(() => expect(c.filter((x) => rota(x, "total-kommo")).length).toBe(2));
    expect(c.filter((x) => rota(x, "total-kommo"))[1].url).toBe(`/api/dist-consultor/total-kommo?start_date=${somarDias(HOJE, -3)}&end_date=${ontem}`);
  });

  it("webhook: se o POST falha tenta o GET; se os dois falham mostra o erro e não chama o Python", async () => {
    const c = tela({ webhook: () => json({}, 502) });
    expect((await screen.findByText(/Falha ao consultar webhook: 502/, {}, { timeout: 5000 })).getAttribute("role")).toBe("alert");
    const web = c.filter(ehWebhook);
    expect(web.map((x) => x.metodo)).toEqual(["POST", "GET"]);
    expect(web[1].url).toBe(`${DIST_WEBHOOK_URL}?start_date=${INI}&end_date=${HOJE}`);
    expect(c.filter((x) => ehDist(x) && !rota(x, "me")).length).toBe(0);
    expect(valor("m-leads")).toBe("0");
  });

  it("webhook que responde sem linhas mostra o aviso e a prévia do retorno bruto", async () => {
    tela({ webhook: () => json({ nada: "aqui" }) });
    expect(await screen.findByText(/não encontrou linhas no formato esperado/, {}, { timeout: 5000 })).toBeTruthy();
    expect(document.querySelector('[data-teste="bruto"]')?.textContent).toBe('{"nada":"aqui"}');
  });

  it("clicar no cartão de leads abre Kommo × n8n sem nenhuma chamada nova", async () => {
    const c = tela();
    await esperarCarga();
    const antes = c.length;
    fireEvent.click(screen.getByRole("button", { name: /Total de leads/ }));
    const janela = await screen.findByRole("dialog", { name: "Total de leads — Kommo vs. n8n" });
    expect(within(janela).getByText("Lead solto").getAttribute("href")).toBe("https://eduitbr.kommo.com/leads/detail/99");
    expect(within(janela).getByText("Distribuídos (n8n)")).toBeTruthy();
    expect(c.length).toBe(antes);
  });

  it("clicar no cartão do consultor busca o detalhe com o período e mostra as duas listas", async () => {
    const c = tela({
      detalhe: {
        ok: true,
        consultor: "Ana",
        do_periodo: [{ rgm: "111", nome: "Aluno A", lead_id: 5, lead_criado: "01/11/2026", data_recebimento: "02/11/2026", data_matricula: "05/11/2026", dias_ate_matricula: 3, ultima_dist: null }],
        fora_periodo: [],
      },
    });
    await esperarCarga();
    expect(c.filter((x) => rota(x, "detalhe-consultor")).length).toBe(0);
    fireEvent.click(screen.getByRole("button", { name: "Detalhe de Ana" }));
    const janela = await screen.findByRole("dialog", { name: "Ana" });
    await within(janela).findByText("Aluno A");
    const pedido = c.filter((x) => rota(x, "detalhe-consultor"));
    expect(pedido.length).toBe(1);
    expect(pedido[0].url).toBe(`/api/dist-consultor/detalhe-consultor?consultor=Ana&start_date=${INI}&end_date=${HOJE}`);
    expect(within(janela).getByText(/Desta semana — 1 de 1/)).toBeTruthy();
    expect(within(janela).getByText(/Lead antigo — 0 de 1/)).toBeTruthy();
    expect(within(janela).getByText("3 dias")).toBeTruthy();
    expect(within(janela).getByText("transferido")).toBeTruthy();
    expect(within(janela).getByText("Nunca dist.")).toBeTruthy();
    expect(within(janela).getByText("5 ↗").getAttribute("href")).toBe("https://admamoeduitcombr.kommo.com/leads/detail/5");
  });

  it("erro do detalhe aparece na janela", async () => {
    abrirTela("dist_consultor", (x) => {
      if (x.url === "/api/dist-consultor/me") return json(ME_ADMIN);
      if (ehWebhook(x)) return json(WEBHOOK);
      if (rota(x, "detalhe-consultor")) return json({ ok: false, error: "Banco fora do ar" });
      if (rota(x, "fechadas-periodo")) return json(FECHADAS);
      return json({ ok: false });
    });
    await esperarCarga();
    fireEvent.click(screen.getByRole("button", { name: "Detalhe de Ana" }));
    expect(await screen.findByText("Erro: Banco fora do ar")).toBeTruthy();
  });

  it("Ver lista com consultor no filtro manda o consultor e só mostra o responsável dele", async () => {
    const dados = [
      { rgm: "1", nome: "Da Ana", motivo: "Origem vazia", lead_id: 8, lead_criado: CRIADO, responsavel: "Ana" },
      { rgm: "4", nome: "Da Bia", motivo: "Origem vazia", lead_id: 10, lead_criado: CRIADO, responsavel: "Bia" },
    ];
    const c = abrirTela("dist_consultor", (x) => {
      if (x.url === "/api/dist-consultor/me") return json(ME_ADMIN);
      if (ehWebhook(x)) return json(WEBHOOK);
      if (rota(x, "matriculas-por-origem")) return json({ ok: true, data: [{ origem: "Sem origem preenchida", do_periodo: 1, fora_periodo: 0, total: 1 }] });
      if (rota(x, "sem-origem")) return json({ ok: true, data: dados });
      return json({ ok: false });
    });
    await esperarCarga();
    fireEvent.change(screen.getByLabelText("Consultor"), { target: { value: "Ana" } });
    fireEvent.click(await screen.findByRole("button", { name: "Ver lista: Sem origem preenchida" }));
    const janela = await screen.findByRole("dialog");
    await within(janela).findByText("Da Ana");
    expect(within(janela).queryByText("Da Bia")).toBeNull();
    expect(c.find((x) => rota(x, "sem-origem"))!.url).toBe(`/api/dist-consultor/sem-origem?start_date=${INI}&end_date=${HOJE}&consultor=Ana`);
  });

  it("Ver lista: com a linha 'Sem origem preenchida' abre a lista da semana; 'Sem lead no Kommo' abre a outra", async () => {
    const dados = [
      { rgm: "1", nome: "Sem origem A", motivo: "Origem vazia", lead_id: 8, lead_criado: CRIADO, responsavel: "Ana", origem_kommo: "—", periodo: "do_periodo" },
      { rgm: "2", nome: "Fora do período", motivo: "Origem vazia", lead_id: 9, lead_criado: CRIADO, responsavel: "Ana", periodo: "fora_periodo" },
      { rgm: "3", nome: "Sem lead", motivo: "Sem lead no Kommo", responsavel: "Ana" },
    ];
    const matComSem = {
      ok: true,
      data: [
        { origem: "Sem origem preenchida", do_periodo: 1, fora_periodo: 1, total: 2 },
        { origem: "Sem lead no Kommo", do_periodo: 0, fora_periodo: 1, total: 1 },
      ],
    };
    const c = abrirTela("dist_consultor", (x) => {
      if (x.url === "/api/dist-consultor/me") return json(ME_ADMIN);
      if (ehWebhook(x)) return json(WEBHOOK);
      if (rota(x, "matriculas-por-origem")) return json(matComSem);
      if (rota(x, "sem-origem")) return json({ ok: true, data: dados });
      return json({ ok: false });
    });
    await esperarCarga();
    expect(c.filter((x) => rota(x, "sem-origem")).length).toBe(0);
    fireEvent.click(screen.getByRole("button", { name: "Ver lista: Sem origem preenchida" }));
    const j1 = await screen.findByRole("dialog", { name: /Sem origem preenchida — lead no Kommo/ });
    await within(j1).findByText("Sem origem A");
    expect(within(j1).queryByText("Fora do período")).toBeNull();
    expect(within(j1).queryByText("Sem lead")).toBeNull();
    expect(c.find((x) => rota(x, "sem-origem"))!.url).toBe(`/api/dist-consultor/sem-origem?start_date=${INI}&end_date=${HOJE}`);
    fireEvent.click(within(j1).getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Ver lista: Sem lead no Kommo" }));
    const j2 = await screen.findByRole("dialog", { name: "Sem lead no Kommo" });
    await within(j2).findByText("Sem lead");
    expect(c.filter((x) => rota(x, "sem-origem")).length).toBe(2);
  });

  it("erro da lista sem origem aparece na janela", async () => {
    abrirTela("dist_consultor", (x) => {
      if (x.url === "/api/dist-consultor/me") return json(ME_ADMIN);
      if (ehWebhook(x)) return json(WEBHOOK);
      if (rota(x, "matriculas-por-origem")) return json({ ok: true, data: [{ origem: "Sem lead no Kommo", do_periodo: 0, fora_periodo: 1, total: 1 }] });
      if (rota(x, "sem-origem")) return json({}, 500);
      return json({ ok: false });
    });
    await esperarCarga();
    fireEvent.click(await screen.findByRole("button", { name: "Ver lista: Sem lead no Kommo" }));
    expect(await screen.findByText("Erro: HTTP 500")).toBeTruthy();
  });
});

describe("Distribuição por consultor: quem não é admin", () => {
  it("trava o filtro no próprio nome, filtra o n8n e não mostra 'Atualizar lead'", async () => {
    const c = tela({ me: ME_ANA }, false);
    await esperarCarga();
    const select = screen.getByLabelText("Consultor") as HTMLSelectElement;
    expect(select.disabled).toBe(true);
    expect(select.value).toBe("Ana");
    expect(select.title).toBe("Você só pode visualizar seus próprios dados.");
    expect(within(select).getAllByRole("option").length).toBe(1);
    expect(screen.queryByRole("button", { name: "Atualizar lead" })).toBeNull();
    // n8n filtrado pelo nome (15 leads) e os 3 pedidos gerais não levam consultor (o servidor força)
    await waitFor(() => expect(valor("m-leads")).toBe("15"));
    for (const nome of ["fechadas-periodo", "total-kommo"]) {
      expect(c.find((x) => rota(x, nome))!.url).not.toContain("consultor=");
    }
    expect(c.find((x) => rota(x, "matriculas-por-origem"))!.url).not.toContain("consultor=");
    // depois, como o filtro já tem o nome, pede as matrículas por origem dele (uma vez)
    await waitFor(() => expect(c.filter((x) => rota(x, "matriculas-por-origem") && x.url.includes("consultor=Ana")).length).toBe(1));
    expect(valor("m-matriculas")).toBe("3");
    expect(valor("m-consultores")).toBe("1");
  });

  it("se o /me falhar, vale 'não admin sem nome': sem filtro no n8n e sem 'Atualizar lead'", async () => {
    tela({ meStatus: 500 }, false);
    await esperarCarga();
    expect((screen.getByLabelText("Consultor") as HTMLSelectElement).disabled).toBe(false);
    expect(screen.queryByRole("button", { name: "Atualizar lead" })).toBeNull();
    await waitFor(() => expect(valor("m-consultores")).toBe("2"));
  });
});

describe("Distribuição por consultor: Atualizar lead (escrita, só admin)", () => {
  async function abrirPainel(o: Opcoes = {}) {
    const c = tela(o);
    await esperarCarga();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar lead" }));
    await screen.findByRole("region", { name: "Atualizar lead na base Kommo" });
    return c;
  }
  const escritas = (c: Chamada[]) => c.filter((x) => x.url === "/api/comercial-rgm/kommo-sync-lead");

  it("só grava ao clicar; sem ID nem RGM de 8 dígitos mostra o erro e não chama", async () => {
    const c = await abrirPainel();
    expect(escritas(c).length).toBe(0);
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    expect((await screen.findByText("Informe o ID do lead ou um RGM com 8 dígitos.")).getAttribute("role")).toBe("alert");
    fireEvent.change(screen.getByLabelText("RGM"), { target: { value: "1234" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    expect(screen.getByText("Informe o ID do lead ou um RGM com 8 dígitos.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("ID do lead"), { target: { value: "abc" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    expect(screen.getByText("ID do lead inválido.")).toBeTruthy();
    expect(escritas(c).length).toBe(0);
  });

  it("ID: corpo {lead_id}, sem confirmação, aviso de sucesso e recarrega o dashboard (uma vez)", async () => {
    const c = await abrirPainel();
    const antesWeb = c.filter(ehWebhook).length;
    fireEvent.change(screen.getByLabelText("ID do lead"), { target: { value: " 21097655 " } });
    fireEvent.change(screen.getByLabelText("RGM"), { target: { value: "48825573" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    await waitFor(() => expect(escritas(c).length).toBe(1));
    expect(escritas(c)[0].metodo).toBe("POST");
    expect(JSON.parse(escritas(c)[0].corpo!)).toEqual({ lead_id: 21097655 });
    const toast = await screen.findByText("OK — Lead #123 · RGM: 48825573 · Principal · Ganho. Recarregando dashboard...");
    expect(toast).toBeTruthy();
    await waitFor(() => expect(c.filter(ehWebhook).length).toBe(antesWeb + 1));
    expect(escritas(c).length).toBe(1);
  });

  it("RGM com máscara vira só dígitos no corpo", async () => {
    const c = await abrirPainel();
    fireEvent.change(screen.getByLabelText("RGM"), { target: { value: "4882-5573" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    await waitFor(() => expect(escritas(c).length).toBe(1));
    expect(JSON.parse(escritas(c)[0].corpo!)).toEqual({ rgm: "48825573" });
  });

  it("sem envio duplo: o botão fica desligado enquanto a gravação não responde", async () => {
    let liberar: (r: Response) => void = () => {};
    const c = await abrirPainel({ sync: () => new Promise<Response>((r) => (liberar = r)) as unknown as Response });
    // O mock de fetch espera uma Response; uma Promise também serve porque o fetch devolve a Promise.
    fireEvent.change(screen.getByLabelText("ID do lead"), { target: { value: "5" } });
    const botao = screen.getByRole("button", { name: "Buscar e atualizar" });
    fireEvent.click(botao);
    await screen.findByText("Buscando lead no Kommo e atualizando a base...");
    const ocupado = screen.getByRole("button", { name: "Atualizando..." }) as HTMLButtonElement;
    expect(ocupado.disabled).toBe(true);
    fireEvent.click(ocupado);
    fireEvent.click(ocupado);
    expect(escritas(c).length).toBe(1);
    liberar(json({ ok: true, lead_id: 5, rgm: "1", status: "Ativo (1)" }));
    await screen.findByText(/OK — Lead #5/);
  });

  it("vários leads com o mesmo RGM (409): lista as opções e cada uma grava com {lead_id}", async () => {
    let n = 0;
    const c = await abrirPainel({
      sync: () => (n++ === 0 ? json({ ok: false, error: "Vários leads com esse RGM. Informe o ID do lead correto.", lead_ids: [11, 22] }, 409) : json({ ok: true, lead_id: 22, rgm: "48825573" })),
    });
    fireEvent.change(screen.getByLabelText("RGM"), { target: { value: "48825573" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    expect((await screen.findByText("Vários leads com esse RGM. Informe o ID do lead correto.")).getAttribute("role")).toBe("alert");
    expect(screen.getByRole("button", { name: "Lead #11" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Lead #22" }));
    await waitFor(() => expect(escritas(c).length).toBe(2));
    expect(JSON.parse(escritas(c)[1].corpo!)).toEqual({ lead_id: 22 });
    expect((screen.getByLabelText("ID do lead") as HTMLInputElement).value).toBe("22");
    expect((screen.getByLabelText("RGM") as HTMLInputElement).value).toBe("");
    await screen.findByText(/OK — Lead #22/);
  });

  it("erro do servidor aparece na tela e não recarrega o dashboard", async () => {
    const c = await abrirPainel({ sync: () => json({ ok: false, error: "KOMMO_TOKEN não configurado no servidor." }, 500) });
    const antesWeb = c.filter(ehWebhook).length;
    fireEvent.change(screen.getByLabelText("ID do lead"), { target: { value: "7" } });
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    expect((await screen.findByText("KOMMO_TOKEN não configurado no servidor.")).getAttribute("role")).toBe("alert");
    expect(c.filter(ehWebhook).length).toBe(antesWeb);
    expect((screen.getByRole("button", { name: "Buscar e atualizar" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("Fechar esconde o painel e limpa as mensagens", async () => {
    await abrirPainel();
    fireEvent.click(screen.getByRole("button", { name: "Buscar e atualizar" }));
    await screen.findByText("Informe o ID do lead ou um RGM com 8 dígitos.");
    fireEvent.click(screen.getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("region", { name: "Atualizar lead na base Kommo" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar lead" }));
    await screen.findByRole("region", { name: "Atualizar lead na base Kommo" });
    expect(screen.queryByText("Informe o ID do lead ou um RGM com 8 dígitos.")).toBeNull();
  });
});
