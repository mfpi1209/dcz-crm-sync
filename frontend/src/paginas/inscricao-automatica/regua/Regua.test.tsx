import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../../App";
import type { Me } from "../../../me";
import type { AutomacaoUnica } from "./tipos";

vi.mock("../../../rastreio", () => ({ registrarAcesso: vi.fn() }));

const json = (c: unknown, status = 200) => new Response(JSON.stringify(c), { status, headers: { "Content-Type": "application/json" } });

function me(admin: boolean): Me {
  const paginas = admin ? ["inscricao_automatica", "inscricao_automatica_admin"] : ["inscricao_automatica"];
  return {
    user_id: 1, username: "ana@eduit.com.br", role: "comercial", categoria: null, display_name: "Ana",
    nav: { is_admin: admin, is_comercial: true, is_suporte_comercial: false, pagina_inicial: "inscricao_automatica", paginas, secoes: { comercial: true }, grupos: { comercial: paginas } },
  };
}

interface Op {
  admin?: boolean;
  caminho?: string;
  estadoProva?: "ligada" | "desligada" | "sem leitura";
  modeloStatus?: string;
  crmLido?: boolean;
  /** `undefined` = serviço sem o campo; `null` = ainda não juntada. */
  unica?: AutomacaoUnica | null;
  podeUnificar?: boolean;
}

function regua(o: Op = {}) {
  const estado = o.estadoProva ?? "ligada";
  return {
    ok: true,
    regua: {
      geradoEm: "2026-11-30T10:00:00Z",
      crm1: o.crmLido === false ? { ok: false, motivo: "sem token" } : { ok: true },
      formas: [
        { chave: "enem", nome: "Vestibular ENEM", mensagem: "enem" },
        { chave: "prova", nome: "Vestibular Prova", linkTipo: "prova", mensagem: "prova" },
      ],
      fases: [
        {
          nome: "Entrada",
          eventos: [
            { id: "entrada.gatilho", titulo: "Card na fase gatilho", quando: "Formulário preenchido", gatilho: "fase", servico: { fase: { id: "f1", nome: "Gatilho" } } },
            { id: "resultado.inscrito", titulo: "Inscrito", quando: "Inscrição ok", gatilho: "ok", servico: { tags: ["inscrito"] } },
            { id: "link.prova", titulo: "Link da prova", quando: "Logo após inscrever", gatilho: "tag", mensagem: { chave: "prova", estado, modelo: "regua_prova_v1", previa: "Olá {{1}}, sua prova", botaoTexto: "Fazer a prova", automacao: { id: "a1", nome: "Prova liberada" } } },
            { id: "prova.naoAbriu", titulo: "Não abriu", quando: "Depois do lembrete", gatilho: "tempo", mensagem: { chave: "naoAbriu", estado: "desligada", previa: "Ainda dá tempo" } },
            { id: "prova.aprovado", titulo: "Aprovado", quando: "Resultado", gatilho: "loja", mensagem: { chave: "aprovado", estado: "sem leitura", previa: "Parabéns" } },
            { id: "inscricao.fila", titulo: "Entrou na fila", quando: "x", gatilho: "x", servico: { tags: ["fila"] } },
          ],
        },
      ],
      editavel: {
        crm1: { retorno: { etapaGatilho: "f1", tags: { inscrito: "inscrito" }, tagsLink: { prova: "prova-liberada" } } },
        acompanhamento: { naoAbriuHoras: 2, intervaloMin: 15 },
        regua: { mensagens: { prova: { modelo: "regua_prova_v1", previa: "Olá {{1}}, sua prova", variaveis: ["{{contact.name | first}}"], automacaoId: "a1", botaoTexto: "Fazer a prova" } } },
      },
      resumo: { ligada: 1, desligada: 1, falta: 0, "sem leitura": 1 },
      fasesCrm1: [{ id: "f1", nome: "Gatilho", funil: "Funil" }, { id: "f2", nome: "Inscritos", funil: "Funil" }],
      automacoesCrm1: [{ id: "a1", nome: "Prova liberada", ativa: estado === "ligada" }],
      ...(o.unica !== undefined ? { unica: o.unica } : {}),
      ...(o.podeUnificar !== undefined ? { podeUnificar: o.podeUnificar } : {}),
    },
  };
}

function Local() {
  const l = useLocation();
  return <output data-testid="local">{l.pathname + l.search}</output>;
}

let chamadas: { metodo: string; url: string; corpo?: Record<string, unknown> }[];

function abrir(o: Op = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    if (url === "/api/me") return json(me(!!o.admin));
    const rota = url.replace("/api/inscricao-auto/", "");
    const metodo = init?.method ?? "GET";
    chamadas.push({ metodo, url: rota, corpo: init?.body ? JSON.parse(String(init.body)) : undefined });
    if (rota === "orq/automacao") return json({ ok: true, automacao: { ligada: true } });
    if (rota === "orq/health") return json({ ok: true, modo: "real", simulacao: false });
    if (rota === "orq/regua" && metodo === "GET") return json(regua(o));
    if (rota === "orq/regua" && metodo === "PUT") return json(regua(o));
    if (rota === "orq/regua/modelos" && metodo === "GET")
      return json({ ok: true, modelos: [{ nome: "regua_prova_v1", status: o.modeloStatus ?? "APPROVED", corpo: "Olá {{1}}", cabecalho: "" }] });
    if (rota === "orq/regua/unificar" || rota === "orq/regua/unica/estado") return json({ ok: true, regua: regua(o).regua });
    if (rota.startsWith("orq/regua/estado/") || rota.startsWith("orq/regua/sincronizar/")) return json({ ok: true, acao: "atualizada", regua: regua(o).regua });
    return json({}, 404);
  });
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={[o.caminho ?? "/inscricao_automatica/regua"]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const modos = () => screen.findByRole("navigation", { name: "Modos da régua" });

describe("Régua: modos na URL", () => {
  it("o índice é Regras e mensagens e o seletor reflete a URL", async () => {
    abrir();
    const nav = await modos();
    expect(within(nav).getAllByRole("link").map((l) => l.textContent)).toEqual(["Regras e mensagens", "Follow-ups", "Simulador de jornada"]);
    expect(within(nav).getByRole("link", { name: "Regras e mensagens" }).getAttribute("aria-current")).toBe("page");
    expect(await screen.findByText("Link da prova")).toBeTruthy();
    fireEvent.click(within(nav).getByRole("link", { name: "Simulador de jornada" }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/regua/simulador"));
    expect(within(nav).getByRole("link", { name: "Simulador de jornada" }).getAttribute("aria-current")).toBe("page");
    expect(await screen.findByRole("region", { name: "WhatsApp do aluno" })).toBeTruthy();
  });

  it("deep link do simulador abre o simulador", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/simulador" });
    expect((await within(await modos()).findByRole("link", { name: "Simulador de jornada" })).getAttribute("aria-current")).toBe("page");
  });
});

describe("Régua: regras e mensagens", () => {
  it("o filtro rápido reduz a tabela e o resumo conta as mensagens", async () => {
    abrir();
    await screen.findByText("Link da prova");
    expect(screen.getByTestId("resumo").textContent).toBe("Mensagens: 1 ligada(s) · 1 desligada(s) · 0 faltando · 1 sem leitura");
    expect(screen.queryByText("Entrou na fila")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Desligadas" }));
    expect(screen.queryByText("Link da prova")).toBeNull();
    expect(screen.getByText("Não abriu")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Sem leitura" }));
    expect(screen.getByText("Aprovado")).toBeTruthy();
    expect(screen.queryByText("Não abriu")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Com mensagem" }));
    expect(screen.queryByText("Card na fase gatilho")).toBeNull();
    expect(screen.getByText("Link da prova")).toBeTruthy();
  });

  it("Editar abre a gaveta com os campos; Salvar pede confirmação e chama PUT orq/regua", async () => {
    abrir({ admin: true });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const gaveta = await screen.findByRole("dialog", { name: "Editar · Link da prova" });
    for (const rotulo of ["Tag que dispara a mensagem", "Automação no CRM Bwipo", "Modelo da Meta", "Cabeçalho", "Texto (prévia)", "Variáveis no envio", "Texto do botão", "Variável do botão", "Atraso", "Canal do WhatsApp (id no CRM Bwipo)"])
      expect(within(gaveta).getByLabelText(rotulo)).toBeTruthy();
    expect(within(gaveta).getByLabelText("Automação no CRM Bwipo").tagName).toBe("SELECT");
    // a lista continua visível atrás
    expect(screen.getByRole("table")).toBeTruthy();
    fireEvent.change(within(gaveta).getByLabelText("Tag que dispara a mensagem"), { target: { value: "prova-nova" } });
    fireEvent.click(within(gaveta).getByRole("button", { name: "Salvar" }));
    expect(chamadas.some((c) => c.metodo === "PUT")).toBe(false);
    const conf = await screen.findByRole("dialog", { name: "Salvar a régua?" });
    expect(conf.textContent).toContain("Tag que dispara a mensagem");
    fireEvent.click(within(conf).getByRole("button", { name: "Salvar" }));
    await waitFor(() => expect(chamadas.find((c) => c.metodo === "PUT")?.corpo).toEqual({ crm1: { retorno: { tagsLink: { prova: "prova-nova" } } } }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Editar · Link da prova" })).toBeNull());
  });

  it("sem mudanças não pede confirmação", async () => {
    abrir({ admin: true });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Inscrito" }));
    const gaveta = await screen.findByRole("dialog", { name: "Editar · Inscrito" });
    fireEvent.click(within(gaveta).getByRole("button", { name: "Salvar" }));
    expect(await within(gaveta).findByText("Nada mudou.")).toBeTruthy();
    expect(screen.queryByRole("dialog", { name: "Salvar a régua?" })).toBeNull();
  });

  it("Ligar fica bloqueado sem modelo aprovado", async () => {
    abrir({ admin: true, estadoProva: "desligada", modeloStatus: "PENDING" });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const bloco = await screen.findByRole("region", { name: "No CRM Bwipo e na Meta" });
    expect(await within(bloco).findByText("Em análise na Meta")).toBeTruthy();
    expect((within(bloco).getByRole("button", { name: "Ligar…" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("Ligar com modelo aprovado pede confirmação e chama estado", async () => {
    abrir({ admin: true, estadoProva: "desligada", modeloStatus: "APPROVED" });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const bloco = await screen.findByRole("region", { name: "No CRM Bwipo e na Meta" });
    await within(bloco).findByText("Aprovado na Meta");
    const ligar = within(bloco).getByRole("button", { name: "Ligar…" }) as HTMLButtonElement;
    expect(ligar.disabled).toBe(false);
    fireEvent.click(ligar);
    const conf = await screen.findByRole("dialog", { name: /Ligar/ });
    expect(chamadas.some((c) => c.url.startsWith("orq/regua/estado/"))).toBe(false);
    fireEvent.click(within(conf).getByRole("button", { name: "Ligar" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "orq/regua/estado/prova")?.corpo).toEqual({ ativa: true }));
  });

  it("Atualizar a automação fica bloqueado sem leitura do CRM Bwipo", async () => {
    abrir({ admin: true, estadoProva: "sem leitura", crmLido: false });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const bloco = await screen.findByRole("region", { name: "No CRM Bwipo e na Meta" });
    expect((within(bloco).getByRole("button", { name: "Atualizar automação no CRM Bwipo" }) as HTMLButtonElement).disabled).toBe(true);
    expect(within(bloco).getByText(/Atualizar fica bloqueado até ler/)).toBeTruthy();
    expect(within(bloco).queryByRole("button", { name: "Ligar…" })).toBeNull();
  });

  it("Atualizar com a automação desligada pede confirmação e chama sincronizar", async () => {
    abrir({ admin: true, estadoProva: "desligada" });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const bloco = await screen.findByRole("region", { name: "No CRM Bwipo e na Meta" });
    fireEvent.click(within(bloco).getByRole("button", { name: "Atualizar automação no CRM Bwipo" }));
    const conf = await screen.findByRole("dialog", { name: "Atualizar a automação no CRM Bwipo?" });
    fireEvent.click(within(conf).getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "orq/regua/sincronizar/prova" && c.metodo === "POST")).toBe(true));
  });

  it("Simular este cenário leva ao simulador com os parâmetros do evento", async () => {
    abrir({ admin: true });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    fireEvent.click(await screen.findByRole("link", { name: "Simular este cenário" }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/regua/simulador?forma=prova"));
    expect(await screen.findByRole("region", { name: "WhatsApp do aluno" })).toBeTruthy();
  });

  it("quem opera vê e simula, sem os botões de admin", async () => {
    abrir({ admin: false });
    await screen.findByText("Link da prova");
    expect(screen.queryByRole("button", { name: /^Editar/ })).toBeNull();
    expect(screen.getAllByRole("link", { name: /^Simular:/ }).length).toBeGreaterThan(0);
    expect(screen.queryByRole("dialog")).toBeNull();
  });
});

const ROTA = (chave: string, ligada: boolean) => ({ chave, tagName: chave, ligada, templateName: "m", languageCode: "pt_BR", ultimoEnvio: null });
const UNICA: AutomacaoUnica = { automacaoId: "u1", nome: "Régua de comunicação", ativa: true, rotas: [ROTA("prova", true), ROTA("aprovado", true), ROTA("reprovado", false), ROTA("enem", false), ROTA("documentos", false)], ligadas: 2 };

describe("Régua: automação única no CRM Bwipo", () => {
  it("legado (unica nulo e sem como juntar) não mostra o cartão", async () => {
    abrir({ admin: true, unica: null, podeUnificar: false });
    await screen.findByText("Link da prova");
    expect(screen.queryByRole("region", { name: "Automação da régua no CRM Bwipo" })).toBeNull();
  });

  it("não juntada: admin vê o botão, Juntar pede confirmação e chama orq/regua/unificar", async () => {
    abrir({ admin: true, unica: null, podeUnificar: true });
    const cartao = await screen.findByRole("region", { name: "Automação da régua no CRM Bwipo" });
    expect(cartao.textContent).toContain("Hoje cada mensagem é uma automação separada");
    fireEvent.click(within(cartao).getByRole("button", { name: "Juntar numa automação só" }));
    const conf = await screen.findByRole("dialog", { name: "Juntar a régua numa automação só?" });
    expect(conf.textContent).toContain("começam desligadas");
    expect(chamadas.some((c) => c.url === "orq/regua/unificar")).toBe(false);
    fireEvent.click(within(conf).getByRole("button", { name: "Juntar numa automação só" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "orq/regua/unificar")?.metodo).toBe("POST"));
    expect(await screen.findByText(/Régua juntada numa automação só/)).toBeTruthy();
  });

  it("não juntada: quem opera vê o estado, sem botão", async () => {
    abrir({ admin: false, unica: null, podeUnificar: true });
    const cartao = await screen.findByRole("region", { name: "Automação da régua no CRM Bwipo" });
    expect(within(cartao).queryByRole("button")).toBeNull();
  });

  it("juntada: mostra nome, estado e contagem; o interruptor geral desliga com confirmação", async () => {
    abrir({ admin: true, unica: UNICA, podeUnificar: false });
    const cartao = await screen.findByRole("region", { name: "Automação da régua no CRM Bwipo" });
    expect(cartao.textContent).toContain("Régua de comunicação");
    expect(within(cartao).getByText("Ligada")).toBeTruthy();
    expect(within(cartao).getByTestId("unica-contagem").textContent).toBe("2 de 5 mensagens ligadas");
    expect(within(cartao).queryByRole("button", { name: "Juntar numa automação só" })).toBeNull();
    fireEvent.click(within(cartao).getByRole("button", { name: "Desligar a régua" }));
    const conf = await screen.findByRole("dialog", { name: "Desligar a régua?" });
    expect(chamadas.some((c) => c.url === "orq/regua/unica/estado")).toBe(false);
    fireEvent.click(within(conf).getByRole("button", { name: "Desligar a régua" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "orq/regua/unica/estado")?.corpo).toEqual({ ativa: false }));
  });

  it("juntada e desligada: o botão liga a régua com {ativa:true}", async () => {
    abrir({ admin: true, unica: { ...UNICA, ativa: false, ligadas: 0 } });
    const cartao = await screen.findByRole("region", { name: "Automação da régua no CRM Bwipo" });
    expect(within(cartao).getByText("Desligada")).toBeTruthy();
    fireEvent.click(within(cartao).getByRole("button", { name: "Ligar a régua" }));
    const conf = await screen.findByRole("dialog", { name: "Ligar a régua?" });
    fireEvent.click(within(conf).getByRole("button", { name: "Ligar a régua" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "orq/regua/unica/estado")?.corpo).toEqual({ ativa: true }));
  });

  it("juntada: quem opera vê o estado e nenhum botão", async () => {
    abrir({ admin: false, unica: UNICA });
    const cartao = await screen.findByRole("region", { name: "Automação da régua no CRM Bwipo" });
    expect(within(cartao).getByText("Ligada")).toBeTruthy();
    expect(within(cartao).queryByRole("button")).toBeNull();
  });

  it("juntada: o seletor de automação some da gaveta e a chave vira da mensagem", async () => {
    abrir({ admin: true, unica: UNICA, estadoProva: "desligada" });
    fireEvent.click(await screen.findByRole("button", { name: "Editar: Link da prova" }));
    const gaveta = await screen.findByRole("dialog", { name: "Editar · Link da prova" });
    expect(within(gaveta).queryByLabelText("Automação no CRM Bwipo")).toBeNull();
    const bloco = await screen.findByRole("region", { name: "No CRM Bwipo e na Meta" });
    await within(bloco).findByText("Aprovado na Meta");
    fireEvent.click(within(bloco).getByRole("button", { name: "Ligar esta mensagem…" }));
    const conf = await screen.findByRole("dialog", { name: /Ligar a mensagem/ });
    fireEvent.click(within(conf).getByRole("button", { name: "Ligar" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "orq/regua/estado/prova")?.corpo).toEqual({ ativa: true }));
  });
});

describe("Régua: simulador", () => {
  it("conta as mensagens e mostra o balão Não confirmado quando o CRM Bwipo não foi lido", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/simulador?forma=prova&abre=60&resultado=aprovado", crmLido: false });
    const v = await screen.findByTestId("veredito");
    expect(within(v).getByTestId("veredito-recebe").textContent).toBe("Recebe 1 mensagem");
    expect(v.textContent).toContain("+ 1 sem confirmar");
    const cel = screen.getByRole("region", { name: "WhatsApp do aluno" });
    expect(within(cel).getAllByTestId("balao")).toHaveLength(2);
    expect(within(cel).getByText(/Não confirmado: o painel não leu o CRM Bwipo/)).toBeTruthy();
    expect(screen.getByTestId("celular-fixo").className).toContain("sticky");
  });

  it("os filtros ficam na URL e mudam o cenário", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/simulador?forma=prova&abre=60" });
    await screen.findByTestId("veredito");
    fireEvent.click(screen.getByRole("button", { name: "Nunca abre" }));
    expect(screen.getByTestId("local").textContent).toContain("abre=nunca");
    // nunca abre: o lembrete (desligado) aparece como mensagem que não chega
    expect((await screen.findAllByText(/Lembrete da prova: automação desligada/)).length).toBeGreaterThan(0);
  });

  it("Próximo momento revela por tempo e Ver tudo mostra a jornada inteira", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/simulador?forma=prova&abre=60" });
    await screen.findByTestId("veredito");
    const cel = () => screen.getByRole("region", { name: "WhatsApp do aluno" });
    fireEvent.click(screen.getByRole("button", { name: "Próximo momento" }));
    expect(within(cel()).queryAllByTestId("balao")).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Ver tudo" }));
    expect(within(cel()).getAllByTestId("balao").length).toBeGreaterThan(0);
  });

  it("Comparar mostra dois cenários lado a lado e guarda na URL", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/simulador?forma=prova&abre=60" });
    await screen.findByTestId("veredito");
    fireEvent.click(screen.getByRole("button", { name: "Comparar dois cenários" }));
    expect(screen.getByTestId("local").textContent).toContain("comparar=1");
    expect(screen.getAllByTestId("veredito")).toHaveLength(2);
    expect(screen.getByText(/Cenário B · Prova · nunca abre/)).toBeTruthy();
  });
});

describe("cartão da régua: gatilho e condições", () => {
  it("formato condição mostra a tag do gatilho e a ordem das condições", async () => {
    abrir({ unica: { ...UNICA, formato: "condicao", gatilho: { tagName: "Régua: enviar mensagem" } } });
    const g = await screen.findByTestId("unica-gatilho");
    expect(g.textContent).toContain('Gatilho: tag "Régua: enviar mensagem"');
    expect(g.textContent).toContain("Senão, nada.");
  });

  it("formato antigo oferece converter (admin) e posta orq/regua/unificar", async () => {
    abrir({ admin: true, unica: { ...UNICA, formato: "tagRoutes", gatilho: null } });
    fireEvent.click(await screen.findByRole("button", { name: "Converter para gatilho + condição" }));
    const dialogo = await screen.findByRole("dialog");
    fireEvent.click(within(dialogo).getByRole("button", { name: "Converter" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "orq/regua/unificar" && c.metodo === "POST")).toBe(true));
  });
});
