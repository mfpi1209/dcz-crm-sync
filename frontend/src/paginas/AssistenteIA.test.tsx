import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Acao, Evento } from "./assistente/cliente";

const mocks = vi.hoisted(() => ({
  ia: vi.fn(),
  acompanhar: vi.fn(),
}));

vi.mock("./assistente/cliente", async (orig) => {
  const real = await orig<typeof import("./assistente/cliente")>();
  return { ...real, ia: mocks.ia, acompanhar: mocks.acompanhar };
});
vi.mock("./assistente/gestao/Gestao", () => ({ Gestao: () => <p>Área de gestão</p> }));

import { AssistenteIA } from "./AssistenteIA";
import { grupoDaData } from "./assistente/Chat";
import { CartaoAcao } from "./assistente/Mensagem";
import { Markdown } from "./assistente/Markdown";
import { ErroIA, lerBloco } from "./assistente/cliente";

const EU = {
  usuario: { id: 10, nome: "Ana Souza", perfil: "consultor", equipes: [] },
  assistente: { nome: "Assistente IA", ligado: true, modelo_definido: true },
  pode: { configurar: false, supervisionar: false, gerir_conhecimento: false },
  sugestoes: ["Como está minha performance nesta campanha?"],
};

function montar() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <AssistenteIA />
    </QueryClientProvider>,
  );
}

type Rota = (corpo?: unknown) => unknown;
function rotas(mapa: Record<string, Rota | unknown>) {
  mocks.ia.mockImplementation(async (caminho: string, init?: { method?: string; corpo?: unknown }) => {
    const chave = `${init?.method || "GET"} ${caminho.split("?")[0]}`;
    if (!(chave in mapa)) throw new Error(`rota inesperada: ${chave}`);
    const r = mapa[chave];
    return typeof r === "function" ? (r as Rota)(init?.corpo) : r;
  });
}

beforeEach(() => {
  mocks.ia.mockReset();
  mocks.acompanhar.mockReset();
  Element.prototype.scrollIntoView = vi.fn();
});
afterEach(cleanup);

describe("Assistente IA", () => {
  it("mostra boas-vindas, sugestões e esconde a gestão de quem não pode", async () => {
    rotas({ "GET /api/eu": EU, "GET /api/conversas": { conversas: [] } });
    montar();
    expect(await screen.findByText(/Olá, Ana!/)).toBeTruthy();
    expect(screen.getByText("Como está minha performance nesta campanha?")).toBeTruthy();
    expect(screen.queryByRole("tab", { name: "Gestão" })).toBeNull();
    expect(screen.getByText("Nenhuma conversa ainda.")).toBeTruthy();
  });

  it("mostra a gestão para quem configura", async () => {
    rotas({ "GET /api/eu": { ...EU, pode: { ...EU.pode, configurar: true } }, "GET /api/conversas": { conversas: [] } });
    montar();
    fireEvent.click(await screen.findByRole("tab", { name: "Gestão" }));
    expect(await screen.findByText("Área de gestão")).toBeTruthy();
  });

  it("erro do serviço aparece com tentar de novo", async () => {
    mocks.ia.mockRejectedValue(new ErroIA(404, "O Assistente IA está desligado."));
    montar();
    expect(await screen.findByText("O Assistente IA está desligado.")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Tentar de novo" })).toBeTruthy();
  });

  it("envia a pergunta, cria a conversa e mostra a resposta em streaming", async () => {
    let soltar: () => void = () => {};
    rotas({
      "GET /api/eu": EU,
      "GET /api/conversas": { conversas: [] },
      "POST /api/conversas": { id: 7, titulo: "Nova conversa", criada_em: "", atualizada_em: "" },
      "POST /api/conversas/7/mensagens": (corpo: unknown) => {
        expect(corpo).toEqual({ texto: "Quanto vendi?" });
        return { run_id: "r1", mensagem_usuario_id: 1, mensagem_id: 2, titulo: "Quanto vendi?" };
      },
      "GET /api/conversas/7": { id: 7, titulo: "Quanto vendi?", mensagens: [] },
      "POST /api/execucoes/r1/cancelar": { ok: true },
    });
    mocks.acompanhar.mockImplementation(async (_run: string, aoEvento: (e: Evento) => void) => {
      aoEvento({ tipo: "status", dados: { t: "Consultando indicadores" } });
      aoEvento({ tipo: "delta", dados: { t: "Você vendeu " } });
      aoEvento({ tipo: "delta", dados: { t: "**10** matrículas." } });
      await new Promise<void>((ok) => (soltar = ok));
    });
    montar();
    const caixa = await screen.findByLabelText("Sua pergunta");
    fireEvent.change(caixa, { target: { value: "Quanto vendi?" } });
    fireEvent.keyDown(caixa, { key: "Enter" });
    expect(await screen.findByText("Consultando indicadores")).toBeTruthy();
    expect(screen.getByText("10").tagName).toBe("STRONG");
    expect(screen.getByText("Quanto vendi?")).toBeTruthy();
    // parar a geração
    fireEvent.click(screen.getByRole("button", { name: "Parar a resposta" }));
    await waitFor(() => expect(mocks.ia).toHaveBeenCalledWith("/api/execucoes/r1/cancelar", { method: "POST" }));
    await act(async () => soltar());
  });

  it("escuta que acaba antes da resposta volta a escutar em vez de travar em Pensando", async () => {
    // Produção (01/12/2026): o stream caiu no meio e a tela ficou em "Pensando" até o F5.
    let leituras = 0;
    const msg = (status: string, conteudo: string) => ({
      id: 7, titulo: "Oi", mensagens: [
        { id: 1, papel: "user", status: "ok", erro: null, run_id: null, criada_em: "", conteudo: "Oi", oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null },
        { id: 2, papel: "assistant", status, erro: null, run_id: "r1", criada_em: "", conteudo, oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null },
      ],
    });
    rotas({
      "GET /api/eu": EU,
      "GET /api/conversas": { conversas: [] },
      "POST /api/conversas": { id: 7, titulo: "Nova conversa", criada_em: "", atualizada_em: "" },
      "POST /api/conversas/7/mensagens": { run_id: "r1", mensagem_usuario_id: 1, mensagem_id: 2, titulo: "Oi" },
      "GET /api/conversas/7": () => (++leituras === 1 ? msg("gerando", "") : msg("ok", "Olá! Tudo certo.")),
    });
    mocks.acompanhar
      .mockImplementationOnce(async (_r: string, aoEvento: (e: Evento) => void) => {
        aoEvento({ tipo: "delta", dados: { t: "Olá" } });
        aoEvento({ tipo: "erro", dados: { erro: "Conexão com a fila de eventos perdida." } });
      })
      .mockImplementationOnce(async (_r: string, aoEvento: (e: Evento) => void) => {
        aoEvento({ tipo: "delta", dados: { t: "Olá! Tudo certo." } });
        aoEvento({ tipo: "fim", dados: {} });
      });
    montar();
    const caixa = await screen.findByLabelText("Sua pergunta");
    fireEvent.change(caixa, { target: { value: "Oi" } });
    fireEvent.keyDown(caixa, { key: "Enter" });
    expect(await screen.findByText("Olá! Tudo certo.")).toBeTruthy();
    expect(mocks.acompanhar).toHaveBeenCalledTimes(2);
    expect(screen.queryByText("Pensando")).toBeNull();
    expect(screen.queryByText(/fila de eventos/)).toBeNull();
  });

  it("limite atingido aparece como erro e a pergunta fica na caixa", async () => {
    rotas({
      "GET /api/eu": EU,
      "GET /api/conversas": { conversas: [{ id: 3, titulo: "Antiga", criada_em: "", atualizada_em: new Date().toISOString() }] },
      "GET /api/conversas/3": { id: 3, titulo: "Antiga", mensagens: [] },
      "POST /api/conversas/3/mensagens": () => {
        throw new ErroIA(402, "Orçamento individual do mês atingido.", "limite");
      },
    });
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Antiga" }));
    const caixa = await screen.findByLabelText("Sua pergunta");
    fireEvent.change(caixa, { target: { value: "oi" } });
    fireEvent.click(screen.getByRole("button", { name: "Enviar" }));
    expect(await screen.findByText("Orçamento individual do mês atingido.")).toBeTruthy();
    expect((caixa as HTMLTextAreaElement).value).toBe("oi");
  });

  it("resposta com erro oferece tentar de novo e resposta revogada fica oculta", async () => {
    const base = { run_id: null, criada_em: "", fontes: [], acoes: [], sem_fundamento: false, avaliacao: null };
    rotas({
      "GET /api/eu": EU,
      "GET /api/conversas": { conversas: [{ id: 3, titulo: "Antiga", criada_em: "", atualizada_em: new Date().toISOString() }] },
      "GET /api/conversas/3": {
        id: 3, titulo: "Antiga", mensagens: [
          { ...base, id: 1, papel: "user", status: "ok", erro: null, conteudo: "p1", oculta: false },
          { ...base, id: 2, papel: "assistant", status: "ok", erro: null, conteudo: "", oculta: true },
          { ...base, id: 3, papel: "user", status: "ok", erro: null, conteudo: "p2", oculta: false },
          { ...base, id: 4, papel: "assistant", status: "erro", erro: "A OpenAI não respondeu.", conteudo: "", oculta: false },
        ],
      },
      "POST /api/mensagens/4/tentar-de-novo": { run_id: "r9", mensagem_usuario_id: 3, mensagem_id: 5, titulo: "" },
    });
    mocks.acompanhar.mockResolvedValue(undefined);
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Antiga" }));
    expect(await screen.findByText(/Conteúdo oculto/)).toBeTruthy();
    expect(screen.getByText("A OpenAI não respondeu.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Tentar de novo/ }));
    await waitFor(() => expect(mocks.acompanhar).toHaveBeenCalledWith("r9", expect.any(Function), expect.anything()));
  });
});

describe("Cartão de ação", () => {
  const acao: Acao = {
    id: "a1", status: "pendente", ferramenta: "atualizar_negocio", negocio: "123",
    deal_url: "https://comercialcruzeiro.bwipo.com/deals/123", antes: { etapa: "Aceite" }, depois: { etapa: "Ganho" },
    resumo: "", consequencias: "O negócio 123 será alterado.", expira_em: new Date(Date.now() + 600000).toISOString(),
    resultado: null, erro: null,
  };

  it("mostra antes/depois, link e só altera depois do clique", async () => {
    mocks.ia.mockResolvedValue({ acao: { ...acao, status: "executada" } });
    render(<CartaoAcao acao={acao} />);
    expect(screen.getByText("Aceite")).toBeTruthy();
    expect(screen.getByText("Ganho")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Abrir o negócio no CRM" }).getAttribute("href")).toBe(acao.deal_url);
    expect(mocks.ia).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Confirmar alteração" }));
    expect(await screen.findByText("Alteração feita no CRM")).toBeTruthy();
    expect(mocks.ia).toHaveBeenCalledWith("/api/acoes/a1/confirmar", { method: "POST" });
  });

  it("negócio mudou: mostra os valores novos e pede nova confirmação", async () => {
    mocks.ia.mockRejectedValue(new ErroIA(409, "O negócio mudou desde a proposta.", undefined,
      { acao: { ...acao, antes: { etapa: "Perdido" } } }));
    render(<CartaoAcao acao={acao} />);
    fireEvent.click(screen.getByRole("button", { name: "Confirmar alteração" }));
    expect(await screen.findByText("O negócio mudou desde a proposta.")).toBeTruthy();
    expect(screen.getByText("Perdido")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Confirmar alteração" })).toBeTruthy();
  });
});

describe("Markdown seguro", () => {
  it("não cria link javascript nem HTML cru", () => {
    const { container } = render(
      <Markdown texto={'[clique](javascript:alert(1)) <img src=x onerror="alert(1)"> [ok](https://eduit.com.br)'} />,
    );
    const links = Array.from(container.querySelectorAll("a"));
    expect(links.map((a) => a.getAttribute("href"))).toEqual(["https://eduit.com.br"]);
    expect(links[0].getAttribute("rel")).toContain("noopener");
    expect(container.querySelector("img")).toBeNull();
    expect(container.textContent).toContain("<img");
  });

  it("tabela, lista e bloco de mensagem com copiar", () => {
    render(<Markdown texto={"| Curso | Preço |\n|---|---|\n| ADM | R$ 99 |\n\n- um\n- dois\n\n```\nOlá, tudo bem?\n```"} />);
    expect(screen.getByRole("table")).toBeTruthy();
    expect(screen.getByText("R$ 99")).toBeTruthy();
    expect(screen.getAllByRole("listitem")).toHaveLength(2);
    expect(screen.getByRole("button", { name: /Copiar mensagem/ })).toBeTruthy();
  });
});

describe("utilitários", () => {
  it("lê bloco SSE", () => {
    expect(lerBloco('id: 1-0\nevent: delta\ndata: {"t":"oi"}')).toEqual({ id: "1-0", tipo: "delta", dados: { t: "oi" } });
    expect(lerBloco(": batimento")).toBeNull();
  });

  it("agrupa conversas por data", () => {
    const agora = new Date(2026, 10, 30, 12);
    expect(grupoDaData(new Date(2026, 10, 30, 8).toISOString(), agora)).toBe("Hoje");
    expect(grupoDaData(new Date(2026, 10, 29, 8).toISOString(), agora)).toBe("Ontem");
    expect(grupoDaData(new Date(2026, 10, 25).toISOString(), agora)).toBe("Últimos 7 dias");
    expect(grupoDaData(new Date(2026, 8, 1).toISOString(), agora)).toBe("Mais antigas");
  });
});
