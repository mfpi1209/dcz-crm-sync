import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../../App";
import type { Me } from "../../../me";

vi.mock("../../../rastreio", () => ({ registrarAcesso: vi.fn() }));

const json = (c: unknown, status = 200) => new Response(JSON.stringify(c), { status, headers: { "Content-Type": "application/json" } });

function me(admin: boolean): Me {
  const paginas = admin ? ["inscricao_automatica", "inscricao_automatica_admin"] : ["inscricao_automatica"];
  return {
    user_id: 1, username: "ana@eduit.com.br", role: "comercial", categoria: null, display_name: "Ana",
    nav: { is_admin: admin, is_comercial: true, is_suporte_comercial: false, pagina_inicial: "inscricao_automatica", paginas, secoes: { comercial: true }, grupos: { comercial: paginas } },
  };
}

const CONFIG = {
  motores: { ordem: ["api", "browser"], habilitados: ["api", "browser"], fallback: true, estrategia: "ordem" },
  timer: { passoMsApi: 19000, ritmoBrowser: 1, slowMoBrowserMs: 0 },
  fila: { concorrencia: 1, maxFila: 500 },
  turnOff: { ativo: true, falhasSeguidas: 3, taxaMax: 0.5, janela: 20, minAmostras: 5, contarRevisao: true, desativarRegraCrm: true, alertarGestores: true },
  crm1: {
    baseUrl: "https://crm.exemplo.com.br",
    automacaoIds: ["a1"],
    retorno: {
      ativo: true,
      etapas: { inscrito: "f1", pendencia: "", manual: "", revisao: "" },
      etapaGatilho: "",
      tag: "",
      campos: { numeroInscricao: "nro", situacao: "", polo: "", cursoNaoEncontrado: "" },
      tags: { inscrito: "Inscrição Feita", pendencia: "", manual: "", revisao: "" },
    },
  },
  prova: { tentativas: 2, intervaloMs: 2000, fallbackCrm1: true, tagFalha: "", etapaFalha: "" },
  shortio: { vidaDias: 30, excluiDias: 60, urlExpirada: "" },
  alertas: { template: "aviso", idioma: "pt_BR", roles: ["ADMIN"], userIds: [] },
  siaa: { processoSeletivo: "626", conferirACadaMin: 0, diasConferencia: 7, campusPorPolo: { "11": "18" } },
  agente: { verificarACadaMin: 0, corrigirSozinho: false, orcamentoUsd: 5 },
};

const REGUA = {
  ok: true,
  regua: {
    fasesCrm1: [
      { id: "f1", nome: "Inscrito (funil A)", funil: "Funil A" },
      { id: "f2", nome: "Pendência (funil A)", funil: "Funil A" },
    ],
    automacoesCrm1: [
      { id: "a1", nome: "Inscrever automático", ativa: true },
      { id: "a2", nome: "Lembrete", ativa: false },
    ],
  },
};

interface Op {
  admin?: boolean;
  caminho?: string;
  semRegua?: boolean;
  semChaveSupabase?: boolean;
  config?: typeof CONFIG;
}
let chamadas: { metodo: string; url: string; corpo?: Record<string, unknown> }[];
let logs: string[];

function Local() {
  const l = useLocation();
  return <output data-testid="local">{l.pathname + l.search}</output>;
}

function abrir(o: Op = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    if (url === "/api/me") return json(me(!!o.admin));
    const rota = url.replace("/api/inscricao-auto/", "");
    const metodo = init?.method ?? "GET";
    const corpo = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : undefined;
    chamadas.push({ metodo, url: rota, corpo });
    if (rota === "orq/automacao") return json({ ok: true, automacao: { ligada: true } });
    if (rota === "orq/health") return json({ ok: true, modo: "real", simulacao: false });
    if (rota === "orq/config" && metodo === "PUT") {
      const novo = { ...(o.config ?? CONFIG), ...corpo };
      return json({ ok: true, config: novo, mudancas: Object.keys(corpo ?? {}).map((k) => ({ campo: k })) });
    }
    if (rota === "orq/config") return json({ ok: true, config: o.config ?? CONFIG, segredos: { crm1Token: true, webhookSegredo: false, alertaGestores: false } });
    if (rota === "orq/regua") return o.semRegua ? json({ error: "CRM Bwipo fora" }, 424) : json(REGUA);
    if (rota.startsWith("orq/config/historico")) return json({ ok: true, historico: [{ em: "2026-11-30T10:00:00Z", por: "ana", mudancas: [{ campo: "fila.concorrencia", de: 1, para: 2 }] }] });
    if (rota === "campanha") return json({ ok: true, cupom: "EAD2027", obrigatorio: true, origem: "painel" });
    if (rota === "atendente") return json({ ok: true, atendentes: [{ email: "ana50@polo.br", senha: "••••••", principal: true }] });
    if (rota === "polos") return json({ ok: true, polos: [{ poleId: "11", nome: "Polo SP", apelidos: ["SP"], latitude: "-23.5", longitude: "-46.6", aceitaInscricao: true }], catalogo: [], google: "" });
    if (rota.startsWith("afiliados/chave")) return json({ ok: true, chave: "sb_…1234" });
    if (rota.startsWith("afiliados"))
      return o.semChaveSupabase
        ? json({ ok: true })
        : json({ ok: true, chave: "sb_…1234", valor: 10, configurado: true, totalIndicados: 42, periodo: { afiliados: 3, inscricoes: 30 } });
    return json({}, 404);
  });
  for (const n of ["log", "error", "warn", "info"] as const) vi.spyOn(console, n).mockImplementation((...a) => void logs.push(a.join(" ")));
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={[o.caminho ?? "/inscricao_automatica/configuracao"]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  logs = [];
});
logs = [];

const menu = () => screen.findByRole("navigation", { name: "Seções da automação" });
const puts = () => chamadas.filter((c) => c.metodo === "PUT" && c.url === "orq/config");
const local = () => screen.getByTestId("local").textContent;

describe("Configuração: seções na URL", () => {
  it("o índice vai para automacao/motores e o menu lista as 5 seções", async () => {
    abrir({ admin: true });
    await waitFor(() => expect(local()).toBe("/inscricao_automatica/configuracao/automacao/motores"));
    const nav = await menu();
    for (const n of ["Motores e ritmo", "Integração CRM Bwipo", "Link da prova e short.io", "Boletim do ENEM", "Alertas e SIAA"]) expect(within(nav).getByRole("link", { name: n })).toBeTruthy();
    expect(within(nav).getAllByRole("link")).toHaveLength(5);
    expect(within(nav).getByRole("link", { name: "Motores e ritmo" }).getAttribute("aria-current")).toBe("page");
    expect(await screen.findByText("Ordem de execução")).toBeTruthy();
    const sub = screen.getByRole("navigation", { name: "Seções da configuração" });
    expect(within(sub).getAllByRole("link").map((l) => l.textContent)).toEqual(["Automação", "Cadastros", "Afiliados"]);
  });

  it.each([
    ["integracao", "Integração CRM Bwipo", "Retorno ao CRM Bwipo"],
    ["link-prova", "Link da prova e short.io", "Link curto (short.io)"],
    ["boletim-enem", "Boletim do ENEM", "Boletim do ENEM (leitura por IA)"],
    ["alertas", "Alertas e SIAA", "Conferência no SIAA"],
  ])("deep link %s marca a seção e mostra o conteúdo", async (rota, nome, titulo) => {
    abrir({ admin: true, caminho: `/inscricao_automatica/configuracao/automacao/${rota}` });
    expect((await within(await menu()).findByRole("link", { name: nome })).getAttribute("aria-current")).toBe("page");
    expect(await screen.findByText(titulo)).toBeTruthy();
  });

  it("clicar numa seção muda a URL; seção desconhecida volta à primeira; Cadastros e Afiliados têm rota própria", async () => {
    abrir({ admin: true });
    fireEvent.click(await within(await menu()).findByRole("link", { name: "Alertas e SIAA" }));
    expect(local()).toBe("/inscricao_automatica/configuracao/automacao/alertas");
    fireEvent.click(screen.getByRole("link", { name: "Cadastros" }));
    expect(local()).toBe("/inscricao_automatica/configuracao/cadastros");
    expect(await screen.findByText("Campanha vigente")).toBeTruthy();
    fireEvent.click(screen.getByRole("link", { name: "Afiliados" }));
    expect(local()).toBe("/inscricao_automatica/configuracao/afiliados");
    expect(await screen.findByText(/Total de indicados/)).toBeTruthy();
  });

  it("seção desconhecida volta para motores", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/automacao/xyz" });
    await waitFor(() => expect(local()).toBe("/inscricao_automatica/configuracao/automacao/motores"));
  });

  it("no celular o seletor de seção navega", async () => {
    abrir({ admin: true });
    fireEvent.change(await screen.findByLabelText("Seção"), { target: { value: "integracao" } });
    expect(local()).toBe("/inscricao_automatica/configuracao/automacao/integracao");
  });
});

describe("Configuração: alterações não salvas", () => {
  it("a barra aparece ao mudar um campo, Descartar volta e Salvar envia só as seções alteradas", async () => {
    abrir({ admin: true });
    const campo = await screen.findByLabelText("Inscrições ao mesmo tempo");
    expect(screen.queryByRole("region", { name: "Alterações não salvas" })).toBeNull();
    fireEvent.change(campo, { target: { value: "3" } });
    const barra = await screen.findByRole("region", { name: "Alterações não salvas" });
    expect(within(barra).getByText("1 alteração não salva")).toBeTruthy();

    fireEvent.click(within(barra).getByRole("button", { name: "Descartar" }));
    expect(screen.queryByRole("region", { name: "Alterações não salvas" })).toBeNull();
    expect((screen.getByLabelText("Inscrições ao mesmo tempo") as HTMLInputElement).value).toBe("1");

    fireEvent.change(screen.getByLabelText("Inscrições ao mesmo tempo"), { target: { value: "3" } });
    // a barra continua ao trocar de seção, e a edição de outra seção entra na conta
    fireEvent.click(within(await menu()).getByRole("link", { name: "Alertas e SIAA" }));
    fireEvent.change(await screen.findByLabelText("Gasto máximo por correção"), { target: { value: "8" } });
    const barra2 = await screen.findByRole("region", { name: "Alterações não salvas" });
    expect(within(barra2).getByText("2 alterações não salvas")).toBeTruthy();

    fireEvent.click(within(barra2).getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(puts()).toHaveLength(1));
    expect(Object.keys(puts()[0].corpo ?? {}).sort()).toEqual(["agente", "fila"]);
    expect(await screen.findByText(/Salvo: fila, agente/)).toBeTruthy();
    await waitFor(() => expect(screen.queryByRole("region", { name: "Alterações não salvas" })).toBeNull());
  });

  it("recarregar a página com alteração pendente pede confirmação ao navegador", async () => {
    abrir({ admin: true });
    expect(new Event("beforeunload", { cancelable: true }).defaultPrevented).toBe(false);
    fireEvent.change(await screen.findByLabelText("Inscrições ao mesmo tempo"), { target: { value: "2" } });
    await screen.findByRole("region", { name: "Alterações não salvas" });
    const ev = new Event("beforeunload", { cancelable: true });
    window.dispatchEvent(ev);
    expect(ev.defaultPrevented).toBe(true);
  });

  it("sair da aba com alteração pendente pergunta antes", async () => {
    abrir({ admin: true });
    fireEvent.change(await screen.findByLabelText("Inscrições ao mesmo tempo"), { target: { value: "2" } });
    await screen.findByRole("region", { name: "Alterações não salvas" });
    fireEvent.click(screen.getByRole("link", { name: "Fila" }));
    const dialogo = await screen.findByRole("dialog", { name: "Sair sem salvar?" });
    expect(local()).toContain("/configuracao/");
    fireEvent.click(within(dialogo).getByRole("button", { name: "Voltar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("link", { name: "Fila" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Descartar e sair" }));
    await waitFor(() => expect(local()).toBe("/inscricao_automatica/fila"));
  });

  it("o histórico de alterações fica visível na seção", async () => {
    abrir({ admin: true });
    expect(await screen.findByText(/alterou fila.concorrencia \(1 para 2\)/)).toBeTruthy();
  });
});

const vazioPorDesfecho = () => ({ inscrito: "", pendencia: "", manual: "", revisao: "", naoIniciou: "" });
const COM_POR_FORMA = {
  ...CONFIG,
  crm1: {
    ...CONFIG.crm1,
    retorno: {
      ...CONFIG.crm1.retorno,
      porForma: Object.fromEntries(["multipla", "redacao", "enem", "enemSemNota", "pos", "segunda", "transferencia"].map((f) => [f, { etapas: vazioPorDesfecho(), tags: vazioPorDesfecho() }])),
    },
  },
} as typeof CONFIG;

describe("Configuração: fase e tags por forma de ingresso", () => {
  const INTEGRACAO = "/inscricao_automatica/configuracao/automacao/integracao";

  it("sem a versão nova do serviço (sem porForma), o bloco não aparece", async () => {
    abrir({ admin: true, caminho: INTEGRACAO });
    await screen.findByLabelText('Etapa para "Pendência"');
    expect(screen.queryByText("Fase e tags por forma de ingresso")).toBeNull();
  });

  it("Segunda Graduação: fase de erro e tag próprias gravam em porForma.segunda; vazio mostra o padrão", async () => {
    abrir({ admin: true, caminho: INTEGRACAO, config: COM_POR_FORMA });
    expect(await screen.findByText("Fase e tags por forma de ingresso")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Segunda Graduação" }));
    const fase = screen.getByLabelText('"Pendência"') as HTMLSelectElement;
    expect(within(fase).getByRole("option", { name: "— padrão: não move —" })).toBeTruthy();
    expect(within(screen.getByLabelText('"Inscrito"') as HTMLSelectElement).getByRole("option", { name: "— padrão: Inscrito (funil A) —" })).toBeTruthy();
    fireEvent.change(fase, { target: { value: "f2" } });
    const tag = screen.getByLabelText('Tag em "Pendência"') as HTMLInputElement;
    expect(tag.placeholder).toBe("vazio = padrão (nenhuma)");
    expect((screen.getByLabelText('Tag em "Inscrito"') as HTMLInputElement).placeholder).toBe("vazio = padrão (Inscrição Feita)");
    fireEvent.change(tag, { target: { value: "2ª Grad - Erro" } });
    expect(screen.getByRole("button", { name: /Segunda Graduação · 2/ })).toBeTruthy();
    fireEvent.click(await screen.findByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(puts()).toHaveLength(1));
    const ret = (puts()[0].corpo?.crm1 as { retorno: { porForma: Record<string, { etapas: Record<string, string>; tags: Record<string, string> }> } }).retorno;
    expect(ret.porForma.segunda.etapas.pendencia).toBe("f2");
    expect(ret.porForma.segunda.tags.pendencia).toBe("2ª Grad - Erro");
    expect(ret.porForma.enem.etapas.pendencia).toBe("");
  });
});

describe("Configuração: seletores por nome", () => {
  it("etapas e automações aparecem pelo nome e gravam o id", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/automacao/integracao" });
    const sel = (await screen.findByLabelText('Etapa para "Pendência"')) as HTMLSelectElement;
    expect(sel.tagName).toBe("SELECT");
    expect(within(sel).getByRole("option", { name: "Pendência (funil A)" })).toBeTruthy();
    fireEvent.change(sel, { target: { value: "f2" } });
    const auto = screen.getByRole("checkbox", { name: /Lembrete/ });
    fireEvent.click(auto);
    fireEvent.click(await screen.findByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(puts()).toHaveLength(1));
    const crm1 = puts()[0].corpo?.crm1 as { automacaoIds: string[]; retorno: { etapas: Record<string, string> } };
    expect(crm1.retorno.etapas.pendencia).toBe("f2");
    expect(crm1.automacaoIds).toEqual(["a1", "a2"]);
  });

  it("sem a lista do CRM Bwipo, volta ao campo de id", async () => {
    abrir({ admin: true, semRegua: true, caminho: "/inscricao_automatica/configuracao/automacao/integracao" });
    const campo = (await screen.findByLabelText('Etapa para "Pendência"')) as HTMLInputElement;
    expect(campo.tagName).toBe("INPUT");
    expect(campo.placeholder).toMatch(/id da etapa/);
    expect(screen.getAllByText(/Lista do CRM Bwipo indisponível agora/).length).toBeGreaterThan(0);
    const ids = (await screen.findByLabelText("Automações da inscrição")) as HTMLInputElement;
    expect(ids.value).toBe("a1");
    fireEvent.change(ids, { target: { value: "a1, a9" } });
    fireEvent.click(await screen.findByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(puts()).toHaveLength(1));
    expect((puts()[0].corpo?.crm1 as { automacaoIds: string[] }).automacaoIds).toEqual(["a1", "a9"]);
  });

  it("nunca mostra crm1 como rótulo", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/automacao/integracao" });
    await screen.findByText("Retorno ao CRM Bwipo");
    expect(document.body.textContent).not.toMatch(/crm1/i);
  });
});

describe("Configuração: boletim do ENEM", () => {
  const CAM = "/inscricao_automatica/configuracao/automacao/boletim-enem";

  it("mostra os padrões, o texto e o aviso do modelo", async () => {
    abrir({ admin: true, caminho: CAM });
    expect(await screen.findByText(/a IA lê o boletim que o candidato mandou no WhatsApp/)).toBeTruthy();
    expect((screen.getByLabelText("Ler o boletim do ENEM automaticamente") as HTMLInputElement).checked).toBe(false);
    expect((screen.getByLabelText(/Procurar anexos dos últimos/) as HTMLInputElement).value).toBe("7");
    expect((screen.getByLabelText(/Ler até/) as HTMLInputElement).value).toBe("5");
    expect((screen.getByLabelText(/Anos do ENEM aceitos/) as HTMLInputElement).value).toBe("10");
    expect((screen.getByLabelText("Linguagens") as HTMLInputElement).value).toBe("Nota ENEM - Linguagens");
    expect((screen.getByLabelText("Modelo da IA") as HTMLInputElement).value).toBe("claude-opus-5-5");
    expect(screen.getByText(/o padrão é o Claude Opus 5.5; troque só se decidir por custo/i)).toBeTruthy();
  });

  it("salva só a seção enem", async () => {
    abrir({ admin: true, caminho: CAM });
    fireEvent.click(await screen.findByLabelText("Ler o boletim do ENEM automaticamente"));
    fireEvent.change(screen.getByLabelText(/Procurar anexos dos últimos/), { target: { value: "14" } });
    fireEvent.click(await screen.findByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(puts()).toHaveLength(1));
    expect(Object.keys(puts()[0].corpo ?? {})).toEqual(["enem"]);
    expect(puts()[0].corpo?.enem).toEqual({
      boletim: {
        ativo: true, dias: 14, maxAnexos: 5, modelo: "claude-opus-5-5", anosAceitos: 10,
        campos: { ano: "Ano do ENEM", linguagens: "Nota ENEM - Linguagens", humanas: "Nota ENEM - Ciências Humanas", natureza: "Nota ENEM - Ciências da Natureza", matematica: "Nota ENEM - Matemática", redacao: "Nota ENEM - Redação", media: "" },
      },
    });
  });

  it.each([
    [/Procurar anexos dos últimos/, "31", /de 1 a 30 dias/],
    [/Ler até/, "0", /de 1 a 10 anexos/],
    [/Anos do ENEM aceitos/, "", /Anos do ENEM aceitos/],
    ["Modelo da IA", "  ", /informe o modelo/],
    ["Linguagens", "x".repeat(81), /no máximo 80 caracteres/],
  ])("valor fora da faixa (%s = %s) não é enviado", async (campo, valor, msg) => {
    abrir({ admin: true, caminho: CAM });
    fireEvent.change(await screen.findByLabelText(campo), { target: { value: valor } });
    fireEvent.click(await screen.findByRole("button", { name: "Salvar" }));
    expect((await screen.findAllByText(msg)).length).toBeGreaterThan(0);
    expect(puts()).toHaveLength(0);
  });

  it("quem opera só consulta", async () => {
    abrir({ admin: false, caminho: CAM });
    expect((await screen.findByLabelText("Modelo da IA") as HTMLInputElement).matches(":disabled")).toBe(true);
    expect((screen.getByLabelText("Ler o boletim do ENEM automaticamente") as HTMLInputElement).matches(":disabled")).toBe(true);
    expect(screen.queryByRole("region", { name: "Alterações não salvas" })).toBeNull();
  });
});

describe("Configuração: chave do Supabase", () => {
  const SEGREDO = "sb_secret_ABCDEF123456";

  it("nunca aparece no DOM, na URL nem no console depois de salvar", async () => {
    abrir({ admin: true, semChaveSupabase: true, caminho: "/inscricao_automatica/configuracao/afiliados" });
    const campo = (await screen.findByLabelText("Chave do Supabase")) as HTMLInputElement;
    expect(campo.type).toBe("password");
    expect(screen.queryByRole("button", { name: /mostrar/i })).toBeNull();
    fireEvent.change(campo, { target: { value: SEGREDO } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar chave" }));
    const dialogo = await screen.findByRole("dialog");
    fireEvent.click(within(dialogo).getByRole("button", { name: "Salvar chave" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "afiliados/chave" && c.metodo === "PUT")).toBe(true));
    expect(chamadas.find((c) => c.url === "afiliados/chave")?.corpo).toEqual({ chave: SEGREDO });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(document.body.innerHTML).not.toContain(SEGREDO);
    expect(screen.queryByDisplayValue(SEGREDO)).toBeNull();
    expect(chamadas.every((c) => !c.url.includes(SEGREDO))).toBe(true);
    expect(local()).not.toContain(SEGREDO);
    expect(logs.join("\n")).not.toContain(SEGREDO);
  });

  it("senha de atendente também é apagada depois do envio", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/cadastros" });
    const senha = (await screen.findByLabelText("Senha")) as HTMLInputElement;
    expect(senha.type).toBe("password");
    fireEvent.change(await screen.findByLabelText("E-mail do atendente"), { target: { value: "novo@polo.br" } });
    fireEvent.change(senha, { target: { value: "Segredo!123" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar atendente" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "atendente" && c.metodo === "PUT")).toBe(true));
    await waitFor(() => expect((screen.getByLabelText("Senha") as HTMLInputElement).value).toBe(""));
    expect(document.body.innerHTML).not.toContain("Segredo!123");
    expect(logs.join("\n")).not.toContain("Segredo!123");
  });
});

describe("Configuração: quem opera só consulta", () => {
  it("campos desabilitados e sem barra de salvar", async () => {
    abrir({ admin: false, caminho: "/inscricao_automatica/configuracao/automacao/motores" });
    const campo = (await screen.findByLabelText("Inscrições ao mesmo tempo")) as HTMLInputElement;
    expect(campo.matches(":disabled")).toBe(true);
    expect(screen.getByText(/Você só consulta/)).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Alterações não salvas" })).toBeNull();
    expect(puts()).toHaveLength(0);
  });

  it("Cadastros e Afiliados ficam em leitura", async () => {
    abrir({ admin: false, caminho: "/inscricao_automatica/configuracao/cadastros" });
    expect(await screen.findByText("ana50@polo.br")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Salvar campanha" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Salvar atendente" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Salvar polos" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Remover/ })).toBeNull();
    expect((screen.getByLabelText("Cupom da campanha") as HTMLInputElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("link", { name: "Afiliados" }));
    expect(await screen.findByText(/Total de indicados/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Salvar percentual" })).toBeNull();
    expect((screen.getByRole("slider") as HTMLInputElement).disabled).toBe(true);
  });
});

describe("Configuração: Cadastros e Afiliados (admin)", () => {
  it("salvar o percentual pede confirmação e envia o valor", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/afiliados" });
    fireEvent.change(await screen.findByLabelText("%"), { target: { value: "25" } });
    expect(screen.getByText(/25% · ≈ 1 a cada 4 inscrição\(ões\) · não salvo/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Salvar percentual" }));
    expect(chamadas.some((c) => c.metodo === "PUT" && c.url === "afiliados")).toBe(false);
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(chamadas.find((c) => c.metodo === "PUT" && c.url === "afiliados")?.corpo).toEqual({ valor: 25 }));
  });

  it("remover atendente pede confirmação", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/configuracao/cadastros" });
    fireEvent.click(await screen.findByRole("button", { name: "Remover ana50@polo.br" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Remover" }));
    await waitFor(() => expect(chamadas.find((c) => c.metodo === "DELETE" && c.url === "atendente")?.corpo).toEqual({ indice: 0 }));
  });
});
