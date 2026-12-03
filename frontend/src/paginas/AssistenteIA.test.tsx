import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Acao, Evento } from "./assistente/cliente";

const mocks = vi.hoisted(() => ({
  ia: vi.fn(),
  acompanhar: vi.fn(),
  enviarAnexo: vi.fn(),
  baixar: vi.fn(),
  estadoAnexo: vi.fn(),
}));

vi.mock("./assistente/cliente", async (orig) => {
  const real = await orig<typeof import("./assistente/cliente")>();
  return { ...real, ia: mocks.ia, acompanhar: mocks.acompanhar, enviarAnexo: mocks.enviarAnexo, baixar: mocks.baixar, estadoAnexo: mocks.estadoAnexo };
});
vi.mock("./assistente/gestao/Gestao", () => ({ Gestao: () => <p>Área de gestão</p> }));

import { AssistenteIA } from "./AssistenteIA";
import { grupoDaData } from "./assistente/Chat";
import { CartaoAcao } from "./assistente/Mensagem";
import { AnexosMensagem } from "./assistente/Anexos";
import { Markdown } from "./assistente/Markdown";
import { ErroIA, lerBloco, nomeDoPrint, validarAnexo } from "./assistente/cliente";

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

const REGRAS = {
  ligado: true,
  imagem_mb: 16,
  arquivo_mb: 15,
  max_imagens: 4,
  max_arquivos: 3,
  max_total: 5,
  tipos_imagem: [".png", ".jpg", ".jpeg", ".webp"],
  tipos_arquivo: [".xlsx", ".csv", ".pdf", ".docx", ".pptx", ".txt", ".md", ".json"],
};
const EU_ANEXOS = { ...EU, assistente: { ...EU.assistente, anexos: REGRAS } };

let urls = 0;
beforeEach(() => {
  mocks.ia.mockReset();
  mocks.acompanhar.mockReset();
  mocks.enviarAnexo.mockReset();
  mocks.baixar.mockReset();
  mocks.estadoAnexo.mockReset();
  Element.prototype.scrollIntoView = vi.fn();
  urls = 0;
  Object.assign(URL, { createObjectURL: vi.fn(() => `blob:${++urls}`), revokeObjectURL: vi.fn() });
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

describe("Anexos no chat", () => {
  const conversaNova = {
    "GET /api/conversas": { conversas: [] },
    "POST /api/conversas": { id: 7, titulo: "Nova conversa", criada_em: "", atualizada_em: "" },
    "GET /api/conversas/7": { id: 7, titulo: "Print", mensagens: [] },
  };
  const colar = (alvo: HTMLElement, arquivo: File, texto = "") =>
    fireEvent.paste(alvo, {
      clipboardData: { items: [{ kind: "file", type: arquivo.type, getAsFile: () => arquivo }], files: [arquivo], getData: () => texto },
    });
  const botaoEnviar = () => screen.getByRole("button", { name: "Enviar" }) as HTMLButtonElement;

  it("colar print vira anexo e envia junto", async () => {
    let enviado: unknown = null;
    rotas({
      ...conversaNova,
      "GET /api/eu": EU_ANEXOS,
      "POST /api/conversas/7/mensagens": (corpo: unknown) => {
        enviado = corpo;
        return { run_id: "r1", mensagem_usuario_id: 1, mensagem_id: 2, titulo: "Print" };
      },
    });
    mocks.enviarAnexo.mockImplementation(async (f: File) => ({ id: "a1", tipo: "imagem", nome: f.name, tamanho: f.size, expirado: false }));
    mocks.acompanhar.mockResolvedValue(undefined);
    mocks.baixar.mockResolvedValue(new Blob(["x"]));
    montar();
    const caixa = await screen.findByLabelText("Sua pergunta");
    colar(caixa, new File(["png"], "image.png", { type: "image/png" }));
    await waitFor(() => expect(mocks.enviarAnexo).toHaveBeenCalledTimes(1));
    const nome = (mocks.enviarAnexo.mock.calls[0][0] as File).name;
    expect(nome).toMatch(/^print-\d{8}-\d{6}\.png$/);
    // miniatura local, sem rede
    expect(screen.getByRole("img", { name: nome }).getAttribute("src")).toBe("blob:1");
    expect(mocks.baixar).not.toHaveBeenCalled();
    await waitFor(() => expect(botaoEnviar().disabled).toBe(false));
    fireEvent.keyDown(caixa, { key: "Enter" });
    await waitFor(() => expect(enviado).toEqual({ texto: "", anexos: ["a1"] }));
    // o chip sai da barra e a URL local é liberada
    await waitFor(() => expect(screen.queryByRole("button", { name: `Remover anexo ${nome}` })).toBeNull());
    expect(URL.revokeObjectURL).toHaveBeenCalledWith("blob:1");
    // anexo que foi com a mensagem não é apagado no serviço
    expect(mocks.ia).not.toHaveBeenCalledWith("/api/anexos/a1", { method: "DELETE" });
  });

  it("remover chip já enviado apaga o anexo solto; o que termina de subir depois de removido também", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS, "DELETE /api/anexos/a1": { ok: true }, "DELETE /api/anexos/a2": { ok: true } });
    let soltar: (v: unknown) => void = () => {};
    mocks.enviarAnexo
      .mockImplementationOnce(async (f: File) => ({ id: "a1", tipo: "arquivo", nome: f.name, tamanho: f.size, expirado: false }))
      .mockImplementationOnce(() => new Promise((ok) => (soltar = ok)));
    montar();
    await screen.findByLabelText("Sua pergunta");
    const entrada = screen.getByLabelText("Arquivos para anexar") as HTMLInputElement;
    fireEvent.change(entrada, { target: { files: [new File(["a;b"], "vendas.csv", { type: "text/csv" })] } });
    await waitFor(() => expect(botaoEnviar().disabled).toBe(false)); // subiu: chip pronto
    fireEvent.click(screen.getByRole("button", { name: "Remover anexo vendas.csv" }));
    await waitFor(() => expect(mocks.ia).toHaveBeenCalledWith("/api/anexos/a1", { method: "DELETE" }));
    // removido enquanto sobe: se o serviço ainda gravar, o resultado atrasado também é apagado
    fireEvent.change(entrada, { target: { files: [new File(["x"], "notas.txt", { type: "text/plain" })] } });
    expect(await screen.findByText("Enviando…")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Remover anexo notas.txt" }));
    expect(mocks.ia).not.toHaveBeenCalledWith("/api/anexos/a2", { method: "DELETE" });
    await act(async () => soltar({ id: "a2", tipo: "arquivo", nome: "notas.txt", tamanho: 1, expirado: false }));
    await waitFor(() => expect(mocks.ia).toHaveBeenCalledWith("/api/anexos/a2", { method: "DELETE" }));
  });

  it("colar texto (ex.: células do Excel, que trazem imagem junto) não vira anexo", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    montar();
    colar(await screen.findByLabelText("Sua pergunta"), new File(["png"], "image.png", { type: "image/png" }), "A1\tB1");
    expect(mocks.enviarAnexo).not.toHaveBeenCalled();
  });

  it("arquivo grande ou de tipo errado mostra erro e não sobe", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    montar();
    await screen.findByRole("button", { name: "Anexar arquivo ou imagem" });
    const entrada = screen.getByLabelText("Arquivos para anexar") as HTMLInputElement;
    expect(entrada.getAttribute("accept")).toBe([...REGRAS.tipos_imagem, ...REGRAS.tipos_arquivo].join(","));
    fireEvent.change(entrada, { target: { files: [new File(["MZ"], "programa.exe", { type: "application/octet-stream" })] } });
    expect(await screen.findByText(/Tipo de arquivo não aceito/)).toBeTruthy();
    const grande = new File(["x"], "foto.png", { type: "image/png" });
    Object.defineProperty(grande, "size", { value: 17 * 1024 * 1024 });
    fireEvent.drop(screen.getByRole("region", { name: "Conversa" }), { dataTransfer: { files: [grande], types: ["Files"] } });
    expect(await screen.findByText(/até 16 MB/)).toBeTruthy();
    expect(mocks.enviarAnexo).not.toHaveBeenCalled();
    // anexo recusado não habilita o envio e pode ser removido
    expect(botaoEnviar().disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Remover anexo programa.exe" }));
    expect(screen.queryByText(/Tipo de arquivo não aceito/)).toBeNull();
  });

  it("enquanto sobe, o envio fica travado; erro do upload aparece no chip", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    let soltar: (v: unknown) => void = () => {};
    mocks.enviarAnexo
      .mockImplementationOnce(() => new Promise((ok) => (soltar = ok)))
      .mockImplementationOnce(async () => {
        throw new ErroIA(400, "Imagem grande demais (pixels).");
      });
    montar();
    const caixa = await screen.findByLabelText("Sua pergunta");
    fireEvent.change(caixa, { target: { value: "veja" } });
    const entrada = screen.getByLabelText("Arquivos para anexar") as HTMLInputElement;
    fireEvent.change(entrada, { target: { files: [new File(["a;b"], "vendas.csv", { type: "text/csv" })] } });
    expect(await screen.findByText("Enviando…")).toBeTruthy();
    expect(botaoEnviar().disabled).toBe(true);
    await act(async () => soltar({ id: "a1", tipo: "arquivo", nome: "vendas.csv", tamanho: 3, expirado: false, linhas: 1 }));
    await waitFor(() => expect(botaoEnviar().disabled).toBe(false));
    fireEvent.change(entrada, { target: { files: [new File(["png"], "enorme.png", { type: "image/png" })] } });
    expect(await screen.findByText("Imagem grande demais (pixels).")).toBeTruthy();
    expect(botaoEnviar().disabled).toBe(false);
  });

  it("recusa da mensagem mantém texto e anexos", async () => {
    rotas({
      "GET /api/eu": EU_ANEXOS,
      "GET /api/conversas": { conversas: [{ id: 3, titulo: "Antiga", criada_em: "", atualizada_em: new Date().toISOString() }] },
      "GET /api/conversas/3": { id: 3, titulo: "Antiga", mensagens: [] },
      "POST /api/conversas/3/mensagens": () => {
        throw new ErroIA(409, "Você já tem uma resposta em andamento.");
      },
    });
    mocks.enviarAnexo.mockResolvedValue({ id: "a1", tipo: "arquivo", nome: "vendas.csv", tamanho: 3, expirado: false });
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Antiga" }));
    const caixa = await screen.findByLabelText("Sua pergunta");
    fireEvent.change(caixa, { target: { value: "veja a planilha" } });
    fireEvent.change(screen.getByLabelText("Arquivos para anexar"), {
      target: { files: [new File(["a;b"], "vendas.csv", { type: "text/csv" })] },
    });
    await waitFor(() => expect(botaoEnviar().disabled).toBe(false));
    fireEvent.click(botaoEnviar());
    expect(await screen.findByText("Você já tem uma resposta em andamento.")).toBeTruthy();
    expect((caixa as HTMLTextAreaElement).value).toBe("veja a planilha");
    expect(screen.getByRole("button", { name: "Remover anexo vendas.csv" })).toBeTruthy();
    expect(mocks.ia).toHaveBeenCalledWith("/api/conversas/3/mensagens", {
      method: "POST",
      corpo: { texto: "veja a planilha", anexos: ["a1"] },
    });
  });

  it("sem anexos ligados não mostra o clipe", async () => {
    rotas({
      "GET /api/eu": { ...EU, assistente: { ...EU.assistente, anexos: { ...REGRAS, ligado: false } } },
      "GET /api/conversas": { conversas: [] },
    });
    montar();
    const caixa = await screen.findByLabelText("Sua pergunta");
    expect(screen.queryByRole("button", { name: "Anexar arquivo ou imagem" })).toBeNull();
    expect(screen.queryByLabelText("Arquivos para anexar")).toBeNull();
    // colar imagem também não anexa
    colar(caixa, new File(["png"], "image.png", { type: "image/png" }));
    expect(mocks.enviarAnexo).not.toHaveBeenCalled();
  });

  it("mensagem do usuário mostra miniatura e arquivo; expirado sem link", async () => {
    const base = { erro: null, run_id: null, criada_em: "", oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null };
    rotas({
      "GET /api/eu": EU_ANEXOS,
      "GET /api/conversas": { conversas: [{ id: 3, titulo: "Antiga", criada_em: "", atualizada_em: new Date().toISOString() }] },
      "GET /api/conversas/3": {
        id: 3, titulo: "Antiga", mensagens: [
          {
            ...base, id: 1, papel: "user", status: "ok", conteudo: "olha isso", anexos: [
              { id: "i1", tipo: "imagem", nome: "print.png", tamanho: 2048, expirado: false },
              { id: "f1", tipo: "arquivo", nome: "vendas.xlsx", tamanho: 20480, expirado: false },
              { id: "f2", tipo: "arquivo", nome: "velho.pdf", tamanho: 1000, expirado: true },
            ],
          },
          { ...base, id: 2, papel: "assistant", status: "ok", conteudo: "Vi." },
        ],
      },
    });
    mocks.baixar.mockResolvedValue(new Blob(["x"]));
    const clicar = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    const { unmount } = montar();
    fireEvent.click(await screen.findByRole("button", { name: "Antiga" }));
    const img = await screen.findByRole("img", { name: "print.png" });
    await waitFor(() => expect(img.getAttribute("src")).toMatch(/^blob:/));
    expect(mocks.baixar).toHaveBeenCalledWith("/api/anexos/i1/miniatura");
    fireEvent.click(screen.getByRole("button", { name: /Baixar vendas\.xlsx/ }));
    await waitFor(() => expect(mocks.baixar).toHaveBeenCalledWith("/api/anexos/f1"));
    await waitFor(() => expect(clicar).toHaveBeenCalled());
    expect(screen.getByText(/velho\.pdf/)).toBeTruthy();
    expect(screen.getByText("expirado")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /velho\.pdf/ })).toBeNull();
    expect(mocks.baixar).not.toHaveBeenCalledWith("/api/anexos/f2");
    const src = img.getAttribute("src");
    unmount();
    expect(URL.revokeObjectURL).toHaveBeenCalledWith(src);
    clicar.mockRestore();
  });

  it("chip de planilha grande mostra preparando e depois pronta", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo
      .mockResolvedValueOnce({ analise: "preparando", linhas: null, erro: null })
      .mockResolvedValueOnce({ analise: "pronta", linhas: 32847, erro: null });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      montar();
      const caixa = await screen.findByLabelText("Sua pergunta");
      colar(caixa, new File(["x"], "base.xlsx"));
      expect(await screen.findByText("Preparando a planilha…")).toBeTruthy();
      // preparando não trava o envio
      expect(botaoEnviar().disabled).toBe(false);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2000);
      });
      expect(screen.getByText("Preparando a planilha…")).toBeTruthy();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2000);
      });
      expect(screen.getByText("Pronta para análise (32.847 linhas)")).toBeTruthy();
      expect(mocks.estadoAnexo).toHaveBeenCalledWith("p1");
      // pronta: não consulta mais
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("erro no preparo aparece no chip e a consulta para", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo.mockResolvedValue({ analise: "erro", linhas: null, erro: "Planilha acima de 200.000 linhas." });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2000);
      });
      expect(screen.getByText("Planilha acima de 200.000 linhas.")).toBeTruthy();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("depois de 2 min de preparo o chip avisa que está demorando e a consulta para", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo.mockResolvedValue({ analise: "preparando", linhas: null, erro: null });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(119000);
      });
      expect(screen.getByText("Preparando a planilha…")).toBeTruthy();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(30000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(60);
      expect(screen.getByText("A preparação está demorando; você pode enviar a pergunta e o assistente aguarda.")).toBeTruthy();
      expect(botaoEnviar().disabled).toBe(false);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(20000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(60);
    } finally {
      vi.useRealTimers();
    }
  });

  it("falhas seguidas ou 404 na consulta do preparo: aviso neutro e a consulta para", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo.mockRejectedValue(new Error("rede"));
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const { unmount } = montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(8000);
      });
      expect(screen.getByText("Preparando a planilha…")).toBeTruthy(); // 4 falhas: ainda tenta
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(5);
      expect(screen.getByText("A preparação está demorando; você pode enviar a pergunta e o assistente aguarda.")).toBeTruthy();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(20000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(5);
      unmount();
    } finally {
      vi.useRealTimers();
    }
    // 404/410: para na hora
    mocks.estadoAnexo.mockReset();
    mocks.estadoAnexo.mockRejectedValue(new ErroIA(404, "Anexo não encontrado."));
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(1);
      expect(screen.getByText("A preparação está demorando; você pode enviar a pergunta e o assistente aguarda.")).toBeTruthy();
    } finally {
      vi.useRealTimers();
    }
  });

  it("sair da tela para a consulta do preparo", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo.mockResolvedValue({ analise: "preparando", linhas: null, erro: null });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const { unmount } = montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      await act(async () => {
        await vi.advanceTimersByTimeAsync(4000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(2);
      unmount();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(20000);
      });
      expect(mocks.estadoAnexo).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("remover o chip em preparo para a consulta", async () => {
    rotas({ ...conversaNova, "GET /api/eu": EU_ANEXOS, "DELETE /api/anexos/p1": { ok: true } });
    mocks.enviarAnexo.mockResolvedValue({ id: "p1", tipo: "arquivo", nome: "base.xlsx", tamanho: 9000, expirado: false, analise: "pendente" });
    mocks.estadoAnexo.mockResolvedValue({ analise: "preparando", linhas: null, erro: null });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      montar();
      colar(await screen.findByLabelText("Sua pergunta"), new File(["x"], "base.xlsx"));
      await screen.findByText("Preparando a planilha…");
      fireEvent.click(screen.getByRole("button", { name: "Remover anexo base.xlsx" }));
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10000);
      });
      expect(mocks.estadoAnexo).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("resposta do assistente com resultado para baixar", async () => {
    const base = { erro: null, run_id: null, criada_em: "", oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null };
    rotas({
      "GET /api/eu": EU_ANEXOS,
      "GET /api/conversas": { conversas: [{ id: 3, titulo: "Antiga", criada_em: "", atualizada_em: new Date().toISOString() }] },
      "GET /api/conversas/3": {
        id: 3, titulo: "Antiga", mensagens: [
          { ...base, id: 1, papel: "user", status: "ok", conteudo: "filtra" },
          {
            ...base, id: 2, papel: "assistant", status: "ok", conteudo: "Segue o resultado.", anexos: [
              { id: "g1", tipo: "arquivo", nome: "resultado-20261203-101500.xlsx", tamanho: 4096, expirado: false, origem: "gerado" },
            ],
          },
        ],
      },
    });
    mocks.baixar.mockResolvedValue(new Blob(["x"]));
    const clicar = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Antiga" }));
    fireEvent.click(await screen.findByRole("button", { name: /Resultado \(XLSX\)|Baixar resultado/ }));
    await waitFor(() => expect(mocks.baixar).toHaveBeenCalledWith("/api/anexos/g1"));
    await waitFor(() => expect(clicar).toHaveBeenCalled());
    expect(screen.getByText(/Resultado \(XLSX\)/)).toBeTruthy();
    clicar.mockRestore();
  });
});

describe("Imagem ampliada", () => {
  const IMG = { id: "i1", tipo: "imagem" as const, nome: "print.png", tamanho: 2048, expirado: false };
  /** baixar: miniatura na hora; original fica pendente até soltar(). */
  function originalPendente() {
    const soltas: ((b: Blob) => void)[] = [];
    mocks.baixar.mockImplementation((caminho: string) =>
      caminho.endsWith("/miniatura") ? Promise.resolve(new Blob(["m"])) : new Promise<Blob>((ok) => soltas.push(ok)),
    );
    return soltas;
  }
  const criadas = () => vi.mocked(URL.createObjectURL).mock.results.map((r) => r.value as string);
  const revogadas = () => vi.mocked(URL.revokeObjectURL).mock.calls.map((c) => c[0]);

  async function miniaturaCarregada() {
    const img = await screen.findByRole("img", { name: "print.png" });
    await waitFor(() => expect(img.getAttribute("src")).toMatch(/^blob:/));
    return img.getAttribute("src")!;
  }

  it("ampliar mostra a miniatura já carregada, sem baixar o original", async () => {
    originalPendente();
    render(<AnexosMensagem anexos={[IMG]} />);
    const mini = await miniaturaCarregada();
    fireEvent.click(screen.getByRole("button", { name: "Abrir imagem print.png" }));
    const dialogo = await screen.findByRole("dialog", { name: "Imagem print.png" });
    expect(dialogo.querySelector("img")!.getAttribute("src")).toBe(mini);
    expect(mocks.baixar.mock.calls.map((c) => c[0])).toEqual(["/api/anexos/i1/miniatura"]);
    fireEvent.click(screen.getByRole("button", { name: "Fechar imagem" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(revogadas()).not.toContain(mini); // a miniatura continua na conversa
    expect(screen.getByRole("img", { name: "print.png" }).getAttribute("src")).toBe(mini);
  });

  it("Baixar traz o original uma vez só, mesmo com cliques repetidos", async () => {
    const soltas = originalPendente();
    const clicar = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    render(<AnexosMensagem anexos={[IMG]} />);
    await miniaturaCarregada();
    fireEvent.click(screen.getByRole("button", { name: "Abrir imagem print.png" }));
    const baixarBotao = await screen.findByRole("button", { name: "Baixar print.png" });
    fireEvent.click(baixarBotao);
    fireEvent.click(baixarBotao);
    fireEvent.click(baixarBotao);
    await waitFor(() => expect(soltas).toHaveLength(1));
    expect(mocks.baixar.mock.calls.filter((c) => c[0] === "/api/anexos/i1")).toHaveLength(1);
    await act(async () => soltas[0](new Blob(["o"])));
    await waitFor(() => expect(clicar).toHaveBeenCalledTimes(1));
    const original = criadas()[criadas().length - 1];
    await waitFor(() => expect(revogadas()).toContain(original), { timeout: 2500 });
    clicar.mockRestore();
  });

  it("sair da tela antes do download do original terminar não deixa URL sem liberar", async () => {
    const soltas = originalPendente();
    const { unmount } = render(<AnexosMensagem anexos={[IMG]} />);
    await miniaturaCarregada();
    fireEvent.click(screen.getByRole("button", { name: "Abrir imagem print.png" }));
    fireEvent.click(await screen.findByRole("button", { name: "Baixar print.png" }));
    await waitFor(() => expect(soltas).toHaveLength(1));
    unmount();
    await act(async () => soltas[0](new Blob(["o"])));
    expect(criadas()).toHaveLength(1); // só a miniatura: o original nem virou URL
    for (const url of criadas()) expect(revogadas()).toContain(url);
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

  it("nome do print e conferência do anexo", () => {
    expect(nomeDoPrint(new Date(2026, 11, 2, 9, 5, 7))).toBe("print-20261202-090507.png");
    const f = (nome: string, mb = 0.001) => {
      const a = new File(["x"], nome);
      Object.defineProperty(a, "size", { value: Math.round(mb * 1024 * 1024) });
      return a;
    };
    const zero = { imagens: 0, arquivos: 0 };
    expect(validarAnexo(f("a.PNG"), REGRAS, zero)).toBeNull();
    expect(validarAnexo(f("a.xlsx"), REGRAS, zero)).toBeNull();
    expect(validarAnexo(f("a.exe"), REGRAS, zero)).toMatch(/Tipo de arquivo não aceito/);
    expect(validarAnexo(f("semextensao"), REGRAS, zero)).toMatch(/Tipo de arquivo não aceito/);
    expect(validarAnexo(f("a.png", 17), REGRAS, zero)).toMatch(/até 16 MB/);
    expect(validarAnexo(f("a.pdf", 15.5), REGRAS, zero)).toMatch(/até 15 MB/);
    expect(validarAnexo(f("a.png"), REGRAS, { imagens: 4, arquivos: 0 })).toBe("Até 4 imagens por mensagem.");
    expect(validarAnexo(f("a.csv"), REGRAS, { imagens: 0, arquivos: 3 })).toBe("Até 3 arquivos por mensagem.");
    expect(validarAnexo(f("a.csv"), REGRAS, { imagens: 3, arquivos: 2 })).toBe("Até 5 anexos por mensagem.");
  });

  it("agrupa conversas por data", () => {
    const agora = new Date(2026, 10, 30, 12);
    expect(grupoDaData(new Date(2026, 10, 30, 8).toISOString(), agora)).toBe("Hoje");
    expect(grupoDaData(new Date(2026, 10, 29, 8).toISOString(), agora)).toBe("Ontem");
    expect(grupoDaData(new Date(2026, 10, 25).toISOString(), agora)).toBe("Últimos 7 dias");
    expect(grupoDaData(new Date(2026, 8, 1).toISOString(), agora)).toBe("Mais antigas");
  });
});
