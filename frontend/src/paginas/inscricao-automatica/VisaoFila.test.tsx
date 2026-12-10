import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../App";
import type { Me } from "../../me";
import { acoesDoJob } from "./ui/TabelaJobs";
import { intervaloDaVisao } from "./visao/VisaoGeral";
import { combina, passaNosFiltros } from "./fila/Fila";
import type { Job } from "./tipos";

vi.mock("../../rastreio", () => ({ registrarAcesso: vi.fn() }));

const json = (c: unknown, status = 200) =>
  new Response(JSON.stringify(c), { status, headers: { "Content-Type": "application/json" } });

const ME = (paginas: string[]): Me => ({
  user_id: 1, username: "a@b.c", role: "comercial", categoria: null, display_name: "Ana",
  nav: { is_admin: false, is_comercial: true, is_suporte_comercial: false, pagina_inicial: "inscricao_automatica", paginas, secoes: { comercial: true }, grupos: { comercial: paginas } },
});

const JOBS: Job[] = [
  { id: "J1", status: "sucesso", origem: "crm1", dealId: 11, criadoEm: "2026-11-30T12:00:00Z", ms: 100000, engine: "api",
    resumo: { primeiroNome: "Maria", cpf: "***.456.789-**", curso: "Administração", polo: "Centro", forma: "Vestibular Múltipla Escolha" },
    resultado: { orderId: "1649999-01", inscricaoSIAA: "55512", linkAluno: "https://prova.example/x", linkTipo: "prova" } },
  { id: "J2", status: "falhou", origem: "crm1", dealId: 22, temPayload: true, code: "TELA_MUDOU",
    resumo: { primeiroNome: "João", cpf: "***.111.222-**", curso: "Direito", polo: "Sul", forma: "ENEM" } },
  { id: "J3", status: "revisao", origem: "painel", temPayload: true, resumo: { primeiroNome: "Rita", cpf: "***.333.444-**" } },
  { id: "J4", status: "na_fila", origem: "crm1", dealId: 44, resumo: { primeiroNome: "Caio" } },
  { id: "J5", status: "recusado", origem: "crm1", dealId: 55, code: "JA_INSCRITO_FORMA",
    bloqueio: { orderId: "1650001-01", inscricaoSIAA: null, forma: "ENEM", ciclo: "2027/1" },
    resumo: { primeiroNome: "Lúcia", cpf: "***.555.666-**", forma: "ENEM" } },
  { id: "J6", status: "recusado", origem: "crm1", code: "JA_INSCRITO_FORMA",
    bloqueio: { orderId: "1650002-01", inscricaoSIAA: "7788", forma: "ENEM", ciclo: "2027/1" },
    resumo: { primeiroNome: "Davi", cpf: "***.777.888-**" } },
  { id: "J7", status: "recusado", origem: "crm1", code: "CPF_INVALIDO", resumo: { primeiroNome: "Bia" } },
  { id: "J8", status: "sucesso", origem: "crm1", dealId: 88, temPayload: true,
    boletim: { mimeType: "image/png", ano: 2025, media: 741.24, notas: { linguagens: 700, humanas: 720, natureza: 750, matematica: 790, redacao: 746 } },
    resumo: { primeiroNome: "Nina", cpf: "***.999.000-**", forma: "ENEM" } },
  { id: "J9", status: "recusado", origem: "crm1", code: "BOLETIM_ENEM_ILEGIVEL", boletimTentativa: { anexosLidos: 2, motivo: "foto cortada" }, resumo: { primeiroNome: "Otto" } },
  { id: "J10", status: "recusado", origem: "crm1", code: "BOLETIM_ENEM_AUSENTE", resumo: { primeiroNome: "Pia" } },
  { id: "J11", status: "recusado", origem: "crm1", code: "BOLETIM_ENEM_OUTRA_PESSOA", boletimTentativa: { anexosLidos: 1, motivo: "nome" }, resumo: { primeiroNome: "Quin" } },
  { id: "J12", status: "falhou", origem: "crm1", code: "BOLETIM_ENEM_IA_INDISPONIVEL", resumo: { primeiroNome: "Rui" } },
];

interface Op { arquivados?: Job[]; boletimPdf?: boolean; boletimErro?: boolean; paginas?: string[]; ligada?: boolean; caminho?: string; jobs?: Job[] }
let chamadas: { url: string; method: string; body?: string }[];

function abrir(o: Op = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    const method = init?.method ?? "GET";
    if (url === "/api/me") return json(ME(o.paginas ?? ["inscricao_automatica"]));
    if (!url.startsWith("/api/inscricao-auto/")) return json({}, 404);
    const rota = url.replace("/api/inscricao-auto/", "");
    chamadas.push({ url: rota, method, body: init?.body as string | undefined });
    if (rota === "orq/automacao") return json({ ok: true, automacao: { ligada: o.ligada ?? true, desde: "2026-11-30T10:00:00Z", falhasSeguidas: 1, politica: { falhasSeguidas: 3 }, janela: { taxa: 0.25, amostras: 4 } } });
    if (rota === "orq/health") return json({ ok: true, modo: "real", simulacao: false, engines: ["api", "browser"],
      fila: { naFila: 2, rodando: 1, porStatus: { sucesso: 7, falhou: 2, revisao: 1, manual: 3 }, mediaMs: 100000, concorrencia: 2 },
      motores: { api: { available: true, runs: 10, score: 0.9, consecutiveFails: 0 }, browser: { available: false, runs: 2, score: 0.5, consecutiveFails: 3 } } });
    if (rota === "orq/config") return json({ ok: true, config: { motores: { ordem: ["api", "browser"], habilitados: ["api", "browser"], fallback: true } } });
    if (rota.startsWith("orq/fila?") && rota.includes("arquivados=1")) return json({ ok: true, jobs: o.arquivados ?? [] });
    if (rota.startsWith("orq/fila?")) {
      const m = /[?&]status=([^&]+)/.exec(rota);
      const st = m ? decodeURIComponent(m[1]).split(",") : null;
      const base = o.jobs ?? JOBS;
      return json({ ok: true, jobs: st ? base.filter((j) => st.includes(j.status)) : base });
    }
    if (rota === "orq/fila/J8/boletim") return o.boletimPdf ? json({ ok: true, mimeType: "application/pdf", base64: "JVBERi0=" }) : o.boletimErro ? json({ error: "Boletim não encontrado" }, 404) : json({ ok: true, mimeType: "image/png", base64: "iVBORw0KGgo=" });
    if (rota === "orq/acompanhamento") return json({ ok: true, acompanhamento: { lista: [{ id: "J1", resultado: "aprovado" }] } });
    if (rota === "orq/crm1/retorno") return json({ ok: true, retorno: { ativo: true, crm1Configurado: true, contagem: { falhou: 2, pulado: 0 },
      itens: [{ jobId: "J1", dealId: 11, desfecho: "inscrito", estado: "falhou", tentativas: 2, motivo: "timeout" }] } });
    if (method === "POST") return json({ ok: true, reenfileirados: 2, automacao: { ligada: false } });
    return json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const Local = () => <output data-testid="local">{useLocation().pathname + useLocation().search}</output>;
  return render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={[o.caminho ?? "/inscricao_automatica/visao-geral"]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const posts = () => chamadas.filter((c) => c.method === "POST");
const ADMIN = ["inscricao_automatica", "inscricao_automatica_admin"];

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("regras puras", () => {
  it("intervalo: 5 s ligada ou executando, 30 s parado", () => {
    expect(intervaloDaVisao(true, false)).toBe(5000);
    expect(intervaloDaVisao(false, true)).toBe(5000);
    expect(intervaloDaVisao(false, false)).toBe(30000);
  });
  it("ações por status e papel", () => {
    expect(acoesDoJob(JOBS[1], false)).toEqual(["reprocessar", "tratar", "arquivar"]);
    expect(acoesDoJob(JOBS[1], true)).toEqual(["reprocessar", "devolver", "tratar", "arquivar"]);
    expect(acoesDoJob(JOBS[3], true)).toEqual(["cancelar"]);
    expect(acoesDoJob(JOBS[2], true)).toEqual(["reprocessar", "tratar", "arquivar"]); // origem painel, sem devolver
  });
  it("busca por nome sem acento, CPF mascarado, dígitos e SIAA", () => {
    expect(combina(JOBS[1], "joao")).toBe(true);
    expect(combina(JOBS[0], "456.789")).toBe(true);
    expect(combina(JOBS[0], "456789")).toBe(true);
    expect(combina(JOBS[0], "55512")).toBe(true);
    expect(combina(JOBS[0], "zzz")).toBe(false);
  });
});

describe("Visão geral", () => {
  it("mostra disjuntor, KPIs, motores e últimas inscrições", async () => {
    abrir();
    expect(await screen.findByText("Ligada")).toBeTruthy();
    expect(screen.getByText(/1 de 3 falhas seguidas; 25% de falha nas últimas 4/)).toBeTruthy();
    const g = (n: string) => within(screen.getByRole("group", { name: n })).getByText(/^\d+$/).textContent;
    await waitFor(() => expect(g("Aguardando")).toBe("2"));
    expect(g("Executando")).toBe("1");
    expect(g("Inscritos")).toBe("7");
    expect(g("Falharam ou em revisão")).toBe("3");
    expect(g("Processo manual")).toBe("3");
    expect(await screen.findByRole("article", { name: "Motor HTTP" })).toBeTruthy();
    expect(within(screen.getByRole("article", { name: "Motor Playwright" })).getByText("Fora de rotação")).toBeTruthy();
    expect(await screen.findByText("Maria")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Ver a fila completa" }).getAttribute("href")).toBe("/inscricao_automatica/fila");
    expect(chamadas.some((c) => c.url === "orq/fila?limite=100")).toBe(true);
  });

  it("filtros nas últimas inscrições: situação, polo e busca, na URL e no link da fila completa", async () => {
    abrir();
    expect(await screen.findByText("Maria")).toBeTruthy();
    const ultimas = screen.getByRole("region", { name: "Últimas inscrições" });
    fireEvent.change(within(ultimas).getByRole("combobox", { name: "Polo" }), { target: { value: "Sul" } });
    await waitFor(() => expect(within(ultimas).queryByText("Maria")).toBeNull());
    expect(within(ultimas).getByText("João")).toBeTruthy();
    expect(screen.getByTestId("local").textContent).toContain("polo=Sul");
    expect(within(ultimas).getByRole("link", { name: "Ver a fila completa" }).getAttribute("href")).toBe("/inscricao_automatica/fila?polo=Sul");
    fireEvent.click(within(ultimas).getByRole("button", { name: "Limpar filtros" }));
    expect(await within(ultimas).findByText("Maria")).toBeTruthy();

    fireEvent.change(within(ultimas).getByRole("combobox", { name: "Situação" }), { target: { value: "sucesso" } });
    await waitFor(() => expect(within(ultimas).queryByText("João")).toBeNull());
    expect(within(ultimas).getByText("Maria")).toBeTruthy();
    expect(chamadas.filter((c) => c.url.startsWith("orq/fila?")).every((c) => c.url === "orq/fila?limite=100")).toBe(true);
    fireEvent.change(within(ultimas).getByLabelText("Buscar por nome, CPF ou nº SIAA"), { target: { value: "nina" } });
    await waitFor(() => expect(within(ultimas).queryByText("Maria")).toBeNull());
    expect(within(ultimas).getByText("Nina")).toBeTruthy();
    fireEvent.click(within(ultimas).getByRole("button", { name: "Limpar filtros" }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/visao-geral"));
  });

  it("operar não vê o botão de ligar/desligar nem recolocar motor", async () => {
    abrir();
    await screen.findByText("Ligada");
    expect(screen.queryByRole("button", { name: "Desligar automação" })).toBeNull();
    expect(screen.getByText("Ligar e desligar é de quem administra.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Recolocar em rotação" })).toBeNull();
  });

  it("desligar pede confirmação: sem confirmar não chama a API; confirmando envia o motivo", async () => {
    abrir({ paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Desligar automação" }));
    const dlg = await screen.findByRole("dialog", { name: "Desligar a inscrição automática?" });
    expect(within(dlg).getByText(/a regra no CRM Bwipo é desativada/)).toBeTruthy();
    fireEvent.click(within(dlg).getByRole("button", { name: "Voltar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(posts()).toHaveLength(0);

    fireEvent.click(screen.getByRole("button", { name: "Desligar automação" }));
    const d2 = await screen.findByRole("dialog");
    fireEvent.keyDown(d2, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(posts()).toHaveLength(0);

    fireEvent.click(screen.getByRole("button", { name: "Desligar automação" }));
    const d3 = await screen.findByRole("dialog");
    fireEvent.change(within(d3).getByLabelText(/Motivo/), { target: { value: "manutenção" } });
    fireEvent.click(within(d3).getByRole("button", { name: "Desligar" }));
    await waitFor(() => expect(posts()).toHaveLength(1));
    expect(posts()[0].url).toBe("orq/automacao/desligar");
    expect(JSON.parse(posts()[0].body!)).toEqual({ motivo: "manutenção" });
    expect(await screen.findByText("Automação desligada: os leads seguem pelo processo manual.")).toBeTruthy();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  it("desligada: mostra motivo e oferece religar", async () => {
    abrir({ paginas: ADMIN, ligada: false });
    expect(await screen.findByText("Desligada")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Religar automação" }));
    const dlg = await screen.findByRole("dialog", { name: "Religar a inscrição automática?" });
    expect(within(dlg).queryByLabelText(/Motivo/)).toBeNull();
    fireEvent.click(within(dlg).getByRole("button", { name: "Religar" }));
    await waitFor(() => expect(posts()[0]?.url).toBe("orq/automacao/ligar"));
  });
});

describe("Fila", () => {
  it("filtros e busca ficam na URL e o filtro vai ao servidor", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    expect(await screen.findByText("Maria")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Falhas e revisão" }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/fila?status=falhou%2Crevisao"));
    await waitFor(() => expect(screen.queryByText("Maria")).toBeNull());
    expect(screen.getByText("João")).toBeTruthy();
    expect(chamadas.some((c) => c.url === "orq/fila?limite=300&status=falhou%2Crevisao")).toBe(true);
    expect(screen.getByRole("button", { name: "Falhas e revisão" }).getAttribute("aria-pressed")).toBe("true");

    fireEvent.change(screen.getByLabelText("Buscar por nome, CPF ou nº SIAA"), { target: { value: "rita" } });
    await waitFor(() => expect(screen.getByTestId("local").textContent).toContain("q=rita"));
    expect(screen.getByTestId("local").textContent).toContain("status=falhou");
    expect(screen.queryByText("João")).toBeNull();
    expect(screen.getByText("Rita")).toBeTruthy();
  });

  it("abre já filtrado pela URL", async () => {
    abrir({ caminho: "/inscricao_automatica/fila?status=sucesso&q=555" });
    expect(await screen.findByText("Maria")).toBeTruthy();
    expect(screen.getByLabelText("Buscar por nome, CPF ou nº SIAA")).toHaveProperty("value", "555");
    expect(screen.getByRole("button", { name: "Inscritos" }).getAttribute("aria-pressed")).toBe("true");
  });

  it("mostra resultado da prova, nº SIAA e link da prova", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    expect(await screen.findByText("Aprovado")).toBeTruthy();
    expect(screen.getByText("55512")).toBeTruthy();
    const link = screen.getByRole("link", { name: "Link da prova" });
    expect(link.getAttribute("href")).toBe("https://prova.example/x");
    expect(link.getAttribute("rel")).toContain("noopener");
  });

  it("operar não vê Devolver; admin vê e as ações têm title e aria-label", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    await screen.findByText("João");
    expect(screen.getByRole("button", { name: "Inscrever J2 de novo" }).getAttribute("title")).toBe("Inscrever J2 de novo");
    expect(screen.getByRole("button", { name: "Cancelar J4" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: /Devolver J\d ao CRM Bwipo/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /Reenviar/ })).toBeNull();
    cleanup();
    abrir({ caminho: "/inscricao_automatica/fila", paginas: ADMIN });
    await screen.findByText("João");
    expect(screen.getByRole("button", { name: "Devolver J2 ao CRM Bwipo" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Devolver J1 ao CRM Bwipo" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Devolver J3 ao CRM Bwipo" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Devolver J4 ao CRM Bwipo" })).toBeNull();
    expect(await screen.findByRole("button", { name: "Reenviar 2 não entregue(s)" })).toBeTruthy();
  });

  it("devolver pede confirmação e só então chama a API", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Devolver J2 ao CRM Bwipo" }));
    const dlg = await screen.findByRole("dialog", { name: "Devolver J2 ao CRM Bwipo?" });
    fireEvent.click(within(dlg).getByRole("button", { name: "Voltar" }));
    expect(posts()).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Devolver J2 ao CRM Bwipo" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Devolver ao CRM Bwipo" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/crm1/retorno/devolver/J2"]));
    expect(await screen.findByText("J2 enviado para devolução ao CRM Bwipo.")).toBeTruthy();
  });

  it("inscrever de novo em revisão avisa do risco e usa force=true", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    fireEvent.click(await screen.findByRole("button", { name: "Inscrever J3 de novo" }));
    const dlg = await screen.findByRole("dialog");
    expect(within(dlg).getByText(/pode duplicar a inscrição/)).toBeTruthy();
    fireEvent.click(within(dlg).getByRole("button", { name: "Já conferi, inscrever de novo" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J3/reprocessar?force=true"]));
  });

  it("cancelar confirma e chama cancelar; erro do servidor fica no modal", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    fireEvent.click(await screen.findByRole("button", { name: "Cancelar J4" }));
    const dlg = await screen.findByRole("dialog", { name: "Cancelar J4?" });
    fireEvent.click(within(dlg).getByRole("button", { name: "Cancelar inscrição" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J4/cancelar"]));
    expect(await screen.findByText("J4 cancelada.")).toBeTruthy();
  });

  it("Reenviar pede ao servidor e avisa quantos voltaram", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Reenviar 2 não entregue(s)" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/crm1/retorno/reenviar"]));
    expect(await screen.findByText("2 negócio(s) voltaram para o envio.")).toBeTruthy();
    expect(screen.getByText("2 negócio(s) não chegaram ao CRM Bwipo. Até reenviar, devolva-os ao humano por fora.")).toBeTruthy();
  });
});

describe("Bloqueio por pedido da loja", () => {
  it("mostra o pedido que bloqueou, com o SIAA quando houver, só em JA_INSCRITO_FORMA", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    await screen.findByText("Lúcia");
    expect(screen.getByText("Bloqueado pelo pedido 1650001-01 da loja")).toBeTruthy();
    expect(screen.getByText("Bloqueado pelo pedido 1650002-01 da loja · SIAA 7788")).toBeTruthy();
    expect(screen.getAllByText(/Bloqueado pelo pedido/)).toHaveLength(2); // J7 (outro código) não mostra
    expect(screen.queryByRole("button", { name: /ignorando o pedido da loja/ })).toBeNull(); // operar não vê
  });

  it("regra da ação: só admin, só recusado com JA_INSCRITO_FORMA e pedido identificado", () => {
    expect(acoesDoJob(JOBS[4], true)).toContain("ignorarBloqueio");
    expect(acoesDoJob(JOBS[4], false)).not.toContain("ignorarBloqueio");
    expect(acoesDoJob(JOBS[6], true)).not.toContain("ignorarBloqueio");
    expect(acoesDoJob({ ...JOBS[4], bloqueio: null }, true)).not.toContain("ignorarBloqueio");
    expect(acoesDoJob({ ...JOBS[4], status: "falhou" }, true)).not.toContain("ignorarBloqueio");
  });

  it("admin confirma com motivo e o POST vai para a rota certa", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Reprocessar J5 ignorando o pedido da loja" }));
    const dlg = await screen.findByRole("dialog", { name: "Reprocessar ignorando o pedido da loja?" });
    expect(within(dlg).getByText("Use só se você conferiu no SIAA que não existe inscrição de ENEM em 2027/1 para este candidato. O pedido 1650001-01 da loja será ignorado nesta tentativa; as outras travas continuam valendo.")).toBeTruthy();
    fireEvent.change(within(dlg).getByLabelText("Motivo (opcional)"), { target: { value: " conferi no SIAA " } });
    fireEvent.click(within(dlg).getByRole("button", { name: "Reprocessar ignorando o pedido" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J5/reprocessar-ignorando-bloqueio"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ motivo: "conferi no SIAA" });
    expect(await screen.findByText("J5 voltou para a fila.")).toBeTruthy();
  });

  it("voltar não chama a API", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Reprocessar J6 ignorando o pedido da loja" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Voltar" }));
    expect(posts()).toHaveLength(0);
  });
});

describe("boletim do ENEM na fila", () => {
  const abrirFila = (o: Op = {}) => abrir({ caminho: "/inscricao_automatica/fila", ...o });

  it("mostra a linha com média e ano, e os textos dos códigos novos", async () => {
    abrirFila();
    expect(await screen.findByText("Notas do ENEM lidas do boletim · média 741,2 (ano 2025)")).toBeTruthy();
    expect(screen.getByText("Boletim do ENEM ilegível ou incompleto · 2 anexos lidos")).toBeTruthy();
    expect(screen.getByText("Sem boletim do ENEM no WhatsApp")).toBeTruthy();
    expect(screen.getByText("Boletim do ENEM de outra pessoa · 1 anexo lido")).toBeTruthy();
    expect(screen.getByText("IA indisponível para ler o boletim")).toBeTruthy();
    expect(screen.queryByText("BOLETIM_ENEM_AUSENTE")).toBeNull();
  });

  it("só quem tem boletim lido ganha o botão; ele busca e mostra a imagem", async () => {
    abrirFila({ paginas: ["inscricao_automatica"] });
    const botao = await screen.findByRole("button", { name: "Ver boletim de J8" });
    expect(screen.getAllByRole("button", { name: /Ver boletim/ })).toHaveLength(1);
    expect(chamadas.some((c) => c.url.endsWith("/boletim"))).toBe(false);
    fireEvent.click(botao);
    const dlg = await screen.findByRole("dialog", { name: "Boletim do ENEM de J8" });
    const img = (await within(dlg).findByRole("img")) as HTMLImageElement;
    expect(img.src).toBe("data:image/png;base64,iVBORw0KGgo=");
    expect(within(dlg).getByRole("link", { name: "Baixar o arquivo" }).getAttribute("download")).toBe("boletim-enem-J8.png");
    expect(chamadas.filter((c) => c.url === "orq/fila/J8/boletim")).toHaveLength(1);
    fireEvent.keyDown(dlg, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("PDF aparece num objeto com link para baixar", async () => {
    abrirFila({ boletimPdf: true, paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Ver boletim de J8" }));
    const dlg = await screen.findByRole("dialog");
    await waitFor(() => expect(dlg.querySelector("object")?.getAttribute("data")).toBe("data:application/pdf;base64,JVBERi0="));
    expect(within(dlg).getByRole("link", { name: "Baixar o arquivo" }).getAttribute("download")).toBe("boletim-enem-J8.pdf");
  });

  it("erro ao buscar aparece na janela", async () => {
    abrirFila({ boletimErro: true });
    fireEvent.click(await screen.findByRole("button", { name: "Ver boletim de J8" }));
    expect(await within(await screen.findByRole("dialog")).findByRole("alert")).toBeTruthy();
  });
});

describe("link do negócio no CRM Bwipo", () => {
  it("a Fila abre o card do negócio no CRM Bwipo em nova aba", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    const link = (await screen.findByRole("link", { name: "Abrir o negócio de J1 no CRM Bwipo" })) as HTMLAnchorElement;
    expect(link.getAttribute("href")).toBe("https://comercialcruzeiro.bwipo.com/pipeline?deal=11");
    expect(link.getAttribute("target")).toBe("_blank");
    expect(link.getAttribute("rel")).toContain("noopener");
    // job do painel (sem negócio) não ganha link
    expect(screen.queryByRole("link", { name: "Abrir o negócio de J3 no CRM Bwipo" })).toBeNull();
  });

  it("Devolvidos ao CRM Bwipo também linka o negócio", async () => {
    abrir({ caminho: "/inscricao_automatica/fila" });
    const sec = await screen.findByRole("region", { name: /Devolvidos ao CRM Bwipo/ }).catch(() => null);
    const alvo = sec ? within(sec) : screen;
    const link = (await alvo.findAllByTitle("Abrir o negócio no CRM Bwipo")).find((a) => a.textContent?.includes("11"));
    expect(link?.getAttribute("href")).toBe("https://comercialcruzeiro.bwipo.com/pipeline?deal=11");
  });
});

describe("Ações na Visão geral", () => {
  const ultimas = (jobs: Job[]) => ({ jobs });

  it("admin vê reprocessar, devolver e o cadeado; os POSTs vão para as rotas certas", async () => {
    abrir({ paginas: ADMIN });
    expect(await screen.findByRole("button", { name: "Inscrever J2 de novo" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Devolver J2 ao CRM Bwipo" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Devolver J3 ao CRM Bwipo" })).toBeNull(); // origem painel

    fireEvent.click(screen.getByRole("button", { name: "Inscrever J2 de novo" }));
    const d1 = await screen.findByRole("dialog");
    fireEvent.click(within(d1).getByRole("button", { name: "Inscrever de novo" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J2/reprocessar"]));
    expect(await screen.findByText("J2 voltou para a fila.")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Reprocessar J5 ignorando o pedido da loja" }));
    const d2 = await screen.findByRole("dialog", { name: "Reprocessar ignorando o pedido da loja?" });
    fireEvent.click(within(d2).getByRole("button", { name: "Reprocessar ignorando o pedido" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toContain("orq/fila/J5/reprocessar-ignorando-bloqueio"));
  });

  it("devolver na Visão geral confirma e chama a rota do retorno", async () => {
    abrir({ paginas: ADMIN });
    fireEvent.click(await screen.findByRole("button", { name: "Devolver J2 ao CRM Bwipo" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Devolver ao CRM Bwipo" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/crm1/retorno/devolver/J2"]));
  });

  it("operador vê só reprocessar e cancelar, sem devolver nem cadeado", async () => {
    abrir();
    expect(await screen.findByRole("button", { name: "Inscrever J2 de novo" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Cancelar J4" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: /Devolver/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /ignorando o pedido da loja/ })).toBeNull();
  });

  it("mostra \"tentativa N\" com o histórico no title só quando passa de 1", async () => {
    const jobs: Job[] = [
      { id: "J000003", status: "falhou", origem: "crm1", dealId: 3, tentativa: 2, temPayload: true, resumo: { primeiroNome: "Zeca" },
        historico: [{ status: "recusado", code: "JA_INSCRITO_FORMA", concluidoEm: "2026-11-30T12:00:00Z" }] },
      { id: "J000004", status: "sucesso", origem: "crm1", dealId: 4, tentativa: 1, resumo: { primeiroNome: "Ana" } },
      { id: "J000005", status: "sucesso", origem: "crm1", dealId: 5, resumo: { primeiroNome: "Bruna" } },
    ];
    abrir({ jobs, paginas: ADMIN });
    const rotulo = await screen.findByText(/· tentativa 2/);
    expect(rotulo.textContent).toBe(" · tentativa 2");
    expect(rotulo.getAttribute("title")).toMatch(/^Tentativa 1: Recusado \(regra\) \(JA_INSCRITO_FORMA\), /);
    expect(screen.getAllByText(/tentativa \d/)).toHaveLength(1);
    expect(ultimas(jobs).jobs).toHaveLength(3);
  });
});

const NV = { orderId: "1649999-01", inscricaoSIAA: null, por: "Ana", em: "2026-11-30T13:00:00Z", motivo: "conferi" };
const JOB_NV: Job = { ...JOBS[0], naoVinculou: NV };

describe.each([
  ["Fila", "/inscricao_automatica/fila"],
  ["Visão geral", "/inscricao_automatica/visao-geral"],
])("Não vinculou ao SIAA e reescrever (%s)", (_n, caminho) => {
  it("admin vê o dropdown só nas linhas elegíveis; operador não vê", async () => {
    abrir({ caminho, paginas: ADMIN });
    await screen.findByText("Lúcia");
    expect(screen.getByLabelText("Vínculo SIAA de J1")).toBeTruthy(); // sucesso com pedido
    expect(screen.getByLabelText("Vínculo SIAA de J5")).toBeTruthy(); // bloqueio da loja
    expect(screen.queryByLabelText("Vínculo SIAA de J2")).toBeNull(); // falhou
    expect(screen.queryByLabelText("Vínculo SIAA de J8")).toBeNull(); // sucesso sem pedido
    expect(screen.queryByLabelText("Vínculo SIAA de J7")).toBeNull();
    cleanup();
    abrir({ caminho });
    await screen.findByText("Lúcia");
    expect(screen.queryByLabelText(/Vínculo SIAA/)).toBeNull();
  });

  it("escolher Não vinculou confirma e posta nao-vinculou com o motivo", async () => {
    abrir({ caminho, paginas: ADMIN });
    fireEvent.change(await screen.findByLabelText("Vínculo SIAA de J1"), { target: { value: "nao" } });
    const dlg = await screen.findByRole("dialog", { name: "Marcar como não vinculado ao SIAA?" });
    expect(within(dlg).getByText("Use só se você conferiu no SIAA que a inscrição do pedido 1649999-01 não existe. Isso libera reescrever a inscrição na loja, no mesmo job.")).toBeTruthy();
    fireEvent.change(within(dlg).getByLabelText("Motivo (opcional)"), { target: { value: " conferi " } });
    fireEvent.click(within(dlg).getByRole("button", { name: "Marcar como não vinculado" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J1/nao-vinculou"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ motivo: "conferi" });
  });

  it("linha marcada mostra o selo e Reescrever na loja; confirmar posta reescrever", async () => {
    abrir({ caminho, paginas: ADMIN, jobs: [JOB_NV] });
    const selo = await screen.findByText("Não vinculou ao SIAA", { selector: "span" });
    expect(selo.getAttribute("title")).toContain("por Ana");
    fireEvent.click(screen.getByRole("button", { name: "Reescrever J1 na loja" }));
    const dlg = await screen.findByRole("dialog", { name: "Reescrever a inscrição na loja?" });
    expect(within(dlg).getByText("O mesmo job roda de novo, ignorando só o pedido 1649999-01 que não vinculou. A tentativa atual fica no histórico.")).toBeTruthy();
    fireEvent.click(within(dlg).getByRole("button", { name: "Reescrever na loja" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J1/reescrever"]));
    expect(await screen.findByText("J1 voltou para a fila para reescrever na loja.")).toBeTruthy();
  });

  it("Desfazer marcação posta desfazer: true", async () => {
    abrir({ caminho, paginas: ADMIN, jobs: [JOB_NV] });
    fireEvent.change(await screen.findByLabelText("Vínculo SIAA de J1"), { target: { value: "desfazer" } });
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Desfazer marcação" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J1/nao-vinculou"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ desfazer: true });
  });

  it("recusado por bloqueio marcado troca o cadeado por Reescrever na loja", async () => {
    abrir({ caminho, paginas: ADMIN, jobs: [{ ...JOBS[4], naoVinculou: { ...NV, orderId: "1650001-01" } }] });
    await screen.findByText("Lúcia");
    expect(screen.getByRole("button", { name: "Reescrever J5 na loja" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: /ignorando o pedido da loja/ })).toBeNull();
  });

  it("operador não vê Reescrever na loja", async () => {
    abrir({ caminho, jobs: [JOB_NV] });
    await screen.findByText("Maria");
    expect(screen.queryByRole("button", { name: /Reescrever/ })).toBeNull();
  });

  it("erro SEM_PAYLOAD aparece em texto legível", async () => {
    abrir({ caminho, paginas: ADMIN, jobs: [JOB_NV] });
    const base = globalThis.fetch as unknown as { getMockImplementation: () => typeof fetch };
    const orig = base.getMockImplementation();
    vi.spyOn(globalThis, "fetch").mockImplementation(async (e, i) =>
      String(e).endsWith("/reescrever") ? json({ ok: false, code: "SEM_PAYLOAD", erro: "x" }, 409) : orig(e, i));
    fireEvent.click(await screen.findByRole("button", { name: "Reescrever J1 na loja" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Reescrever na loja" }));
    expect(await screen.findByText("Não há dados guardados desta inscrição para reescrever na loja.")).toBeTruthy();
  });
});

describe.each([
  ["Fila", "/inscricao_automatica/fila"],
  ["Visão geral", "/inscricao_automatica/visao-geral"],
])("Arquivar (%s)", (_n, caminho) => {
  it("operador arquiva jobs terminados (não na fila/executando) e a rota é chamada", async () => {
    abrir({ caminho });
    expect(await screen.findByRole("button", { name: "Arquivar J2" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Arquivar J4" })).toBeNull(); // na_fila
    fireEvent.click(screen.getByRole("button", { name: "Arquivar J2" }));
    const dlg = await screen.findByRole("dialog", { name: "Arquivar J2?" });
    expect(within(dlg).getByText("Ele sai da lista; dá para ver e desarquivar em Arquivados.")).toBeTruthy();
    fireEvent.click(within(dlg).getByRole("button", { name: "Arquivar" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J2/arquivar"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({});
  });

  it("não oferece arquivar para executando", async () => {
    abrir({ caminho, jobs: [{ id: "J20", status: "executando", resumo: { primeiroNome: "Zé" } }] });
    await screen.findByText("Zé");
    expect(screen.queryByRole("button", { name: /Arquivar/ })).toBeNull();
  });
});

describe("Fila: Arquivados", () => {
  it("o filtro busca arquivados=1 e a ação vira Desarquivar", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", arquivados: [{ ...JOBS[1], arquivado: { por: "Ana", em: "2026-11-30T13:00:00Z" } }] });
    fireEvent.click(await screen.findByRole("button", { name: "Arquivados" }));
    const desarq = await screen.findByRole("button", { name: "Desarquivar J2" });
    expect(chamadas.some((c) => c.url.includes("arquivados=1"))).toBe(true);
    expect(screen.queryByRole("button", { name: "Arquivar J2" })).toBeNull();
    fireEvent.click(desarq);
    fireEvent.click(within(await screen.findByRole("dialog", { name: "Desarquivar J2?" })).getByRole("button", { name: "Desarquivar" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J2/arquivar"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ desfazer: true });
  });
});

describe("Fila: filtros", () => {
  const SEM = { tratativa: "", resultado: "", forma: "", polo: "", periodo: "", motor: "" };
  const agora = new Date("2026-12-09T15:00:00");
  it("regras puras: tratativa (pendente = terminada sem marca), forma, motor e período", () => {
    const resolvido: Job = { ...JOBS[1], tratativa: { estado: "resolvido", por: "Ana" } };
    expect(passaNosFiltros(resolvido, { ...SEM, tratativa: "resolvido" }, agora)).toBe(true);
    expect(passaNosFiltros(resolvido, { ...SEM, tratativa: "pendente" }, agora)).toBe(false);
    expect(passaNosFiltros(JOBS[1], { ...SEM, tratativa: "pendente" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[3], { ...SEM, tratativa: "pendente" }, agora)).toBe(false); // na fila: ainda não se trata
    expect(passaNosFiltros(JOBS[0], { ...SEM, forma: "Múltipla Escolha" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[1], { ...SEM, forma: "Múltipla Escolha" }, agora)).toBe(false);
    expect(passaNosFiltros(JOBS[0], { ...SEM, motor: "api" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[0], { ...SEM, motor: "browser" }, agora)).toBe(false);
    const hoje: Job = { ...JOBS[1], criadoEm: "2026-12-09T08:00:00" };
    expect(passaNosFiltros(hoje, { ...SEM, periodo: "hoje" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[0], { ...SEM, periodo: "hoje" }, agora)).toBe(false); // 30/11
    expect(passaNosFiltros(JOBS[0], { ...SEM, periodo: "30d" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[1], { ...SEM, periodo: "7d" }, agora)).toBe(false); // sem data
  });

  it("polo: o usado no pedido vale; sem ele, o pedido pelo crm1", () => {
    expect(passaNosFiltros(JOBS[0], { ...SEM, polo: "Centro" }, agora)).toBe(true);
    expect(passaNosFiltros(JOBS[1], { ...SEM, polo: "Centro" }, agora)).toBe(false);
    const trocado: Job = { ...JOBS[0], resultado: { ...JOBS[0].resultado, polo: "Norte" } };
    expect(passaNosFiltros(trocado, { ...SEM, polo: "Norte" }, agora)).toBe(true);
    expect(passaNosFiltros(trocado, { ...SEM, polo: "Centro" }, agora)).toBe(false);
  });

  it("resultado: aprovado, aguardando prova, matriculado e inscrição sem resultado", () => {
    const acomp = { ok: true, porJob: {
      J1: { id: "J1", resultado: "aprovado" },
      A: { id: "A", status: 0 },
      M: { id: "M", matriculado: true },
      N: { id: "N", naoAbriu: true },
    } } as unknown as Parameters<typeof passaNosFiltros>[3];
    const ins = (id: string): Job => ({ ...JOBS[0], id });
    expect(passaNosFiltros(JOBS[0], { ...SEM, resultado: "aprovado" }, agora, acomp)).toBe(true);
    expect(passaNosFiltros(JOBS[0], { ...SEM, resultado: "reprovado" }, agora, acomp)).toBe(false);
    expect(passaNosFiltros(ins("A"), { ...SEM, resultado: "aguardando_prova" }, agora, acomp)).toBe(true); // prova liberada
    expect(passaNosFiltros(ins("M"), { ...SEM, resultado: "matriculado" }, agora, acomp)).toBe(true);
    expect(passaNosFiltros(ins("N"), { ...SEM, resultado: "nao_abriu" }, agora, acomp)).toBe(true);
    expect(passaNosFiltros(JOBS[1], { ...SEM, resultado: "aprovado" }, agora, acomp)).toBe(false); // falhou: sem resultado
  });

  it("os seletores filtram a tabela, vão para a URL e Limpar filtros volta tudo", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", jobs: [JOBS[0], JOBS[1], { ...JOBS[7], tratativa: { estado: "resolvido", por: "Ana", em: "2026-12-09T13:00:00Z" } }] });
    await screen.findByText("Maria");
    expect(screen.getByText("3 inscrições")).toBeTruthy();
    fireEvent.change(screen.getByRole("combobox", { name: "Forma de ingresso" }), { target: { value: "ENEM" } });
    await waitFor(() => expect(screen.queryByText("Maria")).toBeNull());
    expect(screen.getByText("João")).toBeTruthy();
    expect(screen.getByTestId("local").textContent).toContain("forma=ENEM");
    fireEvent.change(screen.getByRole("combobox", { name: "Tratativa" }), { target: { value: "resolvido" } });
    await waitFor(() => expect(screen.queryByText("João")).toBeNull());
    expect(screen.getByText("Nina")).toBeTruthy();
    expect(screen.getByText("1 inscrição")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Limpar filtros" }));
    expect(await screen.findByText("Maria")).toBeTruthy();
    // resultado: só a Maria (J1) está aprovada no acompanhamento
    fireEvent.change(screen.getByRole("combobox", { name: "Resultado" }), { target: { value: "aprovado" } });
    await waitFor(() => expect(screen.queryByText("João")).toBeNull());
    expect(screen.getByText("Maria")).toBeTruthy();
    expect(screen.getByTestId("local").textContent).toContain("resultado=aprovado");
    fireEvent.click(screen.getByRole("button", { name: "Limpar filtros" }));
    expect(screen.queryByRole("button", { name: "Limpar filtros" })).toBeNull();
  });
});

describe("Fila: tratativa", () => {
  it("operador marca Resolvido com nota; o selo aparece na linha", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", jobs: [JOBS[1], { ...JOBS[0], tratativa: { estado: "revisado", por: "Ana", em: "2026-12-09T13:00:00Z", nota: "ok" } }] });
    expect(await screen.findByText("Revisado")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Marcar tratativa de J4" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Marcar tratativa de J2" }));
    const dlg = await screen.findByRole("dialog", { name: "Tratativa de J2" });
    expect((within(dlg).getByRole("radio", { name: /Resolvido/ }) as HTMLInputElement).checked).toBe(true);
    fireEvent.click(within(dlg).getByRole("radio", { name: /Em análise/ }));
    fireEvent.change(within(dlg).getByRole("textbox", { name: "Nota (opcional)" }), { target: { value: "olhando no SIAA" } });
    fireEvent.click(within(dlg).getByRole("button", { name: "Salvar tratativa" }));
    await waitFor(() => expect(posts().map((p) => p.url)).toEqual(["orq/fila/J2/tratativa"]));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ estado: "em_analise", nota: "olhando no SIAA" });
    expect(await screen.findByText("J2 marcada como Em análise.")).toBeTruthy();
  });

  it("abre já no estado atual e Pendente tira a marcação", async () => {
    abrir({ caminho: "/inscricao_automatica/fila", jobs: [{ ...JOBS[1], tratativa: { estado: "revisado", por: "Ana" } }] });
    fireEvent.click(await screen.findByRole("button", { name: "Marcar tratativa de J2" }));
    const dlg = await screen.findByRole("dialog", { name: "Tratativa de J2" });
    expect((within(dlg).getByRole("radio", { name: /Revisado/ }) as HTMLInputElement).checked).toBe(true);
    fireEvent.click(within(dlg).getByRole("radio", { name: /Pendente/ }));
    fireEvent.click(within(dlg).getByRole("button", { name: "Salvar tratativa" }));
    await waitFor(() => expect(posts().length).toBe(1));
    expect(JSON.parse(posts()[0].body ?? "{}")).toEqual({ estado: "" });
  });
});
