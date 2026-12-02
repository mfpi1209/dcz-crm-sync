import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { aparar, alternarOpcao, campoVisivel, SPECS } from "./solicitacoes-ti/briefing";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const CONFIG = {
  ok: true,
  default_solicitante: "Ana Souza",
  categorias_por_departamento: { TI: ["Erros/Bugs", "Processos Novos", "Ideias Novas"], Marketing: ["Imagem", "Vídeo", "UX / UI", "E-book", "Brinde"] },
  bandeiras: ["Cruzeiro do Sul", "DNA WORK", "Sumaré"],
  briefing_opcoes: {
    Imagem: { formatos: [["feed", "Feed (1:1 / 4:5)"], ["stories", "Stories (9:16)"]] },
    Vídeo: {
      materiais_disponiveis: [["videos", "Vídeos / Clipes gravados"], ["outros", "Outros arquivos"]],
      formato_video: [["vertical", "Vertical (9:16)"], ["outro", "Outro"]],
    },
  },
};
const RECENTES = {
  ok: true,
  total: 12,
  items: [
    { id: 11, protocolo: "CH-00011", departamento: "TI", titulo: "Notebook não liga", solicitante: "Ana Souza", setor: "Comercial", urgencia: "Alta", status: "Em Produção", created_at: "2026-11-20T13:00:00Z" },
    { id: 12, protocolo: "CH-00012", departamento: "Marketing", titulo: "Banner vestibular", solicitante: "Ana Souza", urgencia: "Média", status: "Novo Ticket", created_at: "2026-11-21T13:00:00Z" },
  ],
};
const URL_CONFIG = "/api/solicitacoes_ti/config";
const URL_MEUS = "/api/solicitacoes_ti/meus?limit=8";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela(
    "solicitacoes_ti",
    (c) => {
      if (c.url === URL_CONFIG) return json(CONFIG);
      if (c.url === URL_MEUS) return json(RECENTES);
      return resposta(c);
    },
    admin,
    ["dashboard", "solicitacoes_ti"],
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const doChamado = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/solicitacoes_ti"));
const campo = (rotulo: RegExp) => screen.getByLabelText(rotulo) as HTMLInputElement;
const mudar = (rotulo: RegExp, valor: string) => fireEvent.change(campo(rotulo), { target: { value: valor } });

/** Formulário de TI preenchido (o nome já vem do config). */
async function preencherTi() {
  await waitFor(() => expect(campo(/^Nome completo/).value).toBe("Ana Souza"));
  mudar(/^Setor solicitante/, "Comercial");
  mudar(/^Tipo de requisição/, "Erros/Bugs");
  mudar(/^Título resumido/, "  VPN fora do ar ");
  mudar(/^Descrição detalhada/, " Não conecta desde ontem ");
  mudar(/^Observações extras/, " Ramal 415 ");
}
const enviarTi = () => fireEvent.click(screen.getByRole("button", { name: "Enviar chamado de TI" }));

async function marketing() {
  await screen.findByText("Notebook não liga");
  fireEvent.click(screen.getByRole("button", { name: /^Marketing Briefing/ }));
  await screen.findByRole("button", { name: "Enviar solicitação" });
}

describe("Abrir chamado: carga", () => {
  it("lê o config e os 8 recentes (uma vez cada), preenche o nome e mostra a lista", async () => {
    const ch = abrir();
    expect(await screen.findByText("Notebook não liga")).toBeTruthy();
    expect(doChamado(ch).map((c) => c.url).sort()).toEqual([URL_CONFIG, URL_MEUS].sort());
    await waitFor(() => expect(campo(/^Nome completo/).value).toBe("Ana Souza"));
    expect(screen.getByTestId("total-recentes").textContent).toBe("12");
    expect(screen.getByText("CH-00012")).toBeTruthy();
    expect(screen.getByText("Comercial", { exact: false, selector: "span.truncate" })).toBeTruthy();
    expect(screen.getAllByRole("link", { name: /Meus chamados/ })[0].getAttribute("href")).toBe("/app/meus_chamados_ti");
    expect(escritas(ch)).toHaveLength(0);
  });

  it("sem chamados: mensagem de lista vazia; erro nas leituras aparece na tela", async () => {
    abrirTela(
      "solicitacoes_ti",
      (c) => {
        if (c.url === URL_CONFIG) return json({ ok: false, message: "Falha no config" }, 500);
        if (c.url === URL_MEUS) return json({ ok: true, items: [], total: 0 });
        return undefined;
      },
      true,
      ["dashboard", "solicitacoes_ti"],
    );
    expect(await screen.findByText("Você ainda não abriu nenhum chamado.")).toBeTruthy();
    expect((await screen.findAllByRole("alert"))[0].textContent).toContain("Falha no config");
  });

  it("quem não tem a página não vê a tela nem chama a API", async () => {
    const ch = abrirTela("solicitacoes_ti", () => json(CONFIG), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(doChamado(ch)).toHaveLength(0);
  });
});

describe("Abrir chamado: validações (sem chamar a API)", () => {
  it("campos só com espaço: mostra o aviso e não envia", async () => {
    const ch = abrir();
    await preencherTi();
    mudar(/^Título resumido/, "   ");
    enviarTi();
    expect((await screen.findByRole("alert")).textContent).toContain("Preencha todos os campos obrigatórios (marcados com *).");
    expect(escritas(ch)).toHaveLength(0);
  });

  it("Marketing sem bandeira ou sem público-alvo: aviso próprio e não envia", async () => {
    const ch = abrir();
    await marketing();
    mudar(/^Setor solicitante/, "Marketing");
    mudar(/^Formato da peça/, "Imagem");
    mudar(/^Título resumido/, "Banner");
    mudar(/^Informações obrigatórias/, "Detalhes");
    fireEvent.click(screen.getByRole("button", { name: "Enviar solicitação" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Preencha bandeira / empresa e público-alvo.");
    mudar(/^Bandeira/, "DNA WORK");
    mudar(/^Público-alvo/, "   ");
    fireEvent.click(screen.getByRole("button", { name: "Enviar solicitação" }));
    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("Preencha bandeira / empresa e público-alvo."));
    expect(escritas(ch)).toHaveLength(0);
  });

  it("com campos vazios o formulário nem dispara o envio", async () => {
    const ch = abrir();
    await screen.findByText("Notebook não liga");
    enviarTi();
    expect(escritas(ch)).toHaveLength(0);
  });
});

describe("Abrir chamado: envio", () => {
  it("TI: corpo exato, botão travado enquanto envia, protocolo, aviso e recentes relidos", async () => {
    let liberar: (r: Response) => void = () => {};
    const ch = abrir();
    // submit pendente até liberarmos
    const base = vi.mocked(globalThis.fetch).getMockImplementation()!;
    vi.mocked(globalThis.fetch).mockImplementation(async (entrada, init) => {
      if (String(entrada) === "/api/solicitacoes_ti/submit") {
        await base(entrada, init);
        return new Promise<Response>((res) => {
          liberar = res;
        });
      }
      return base(entrada, init);
    });
    await preencherTi();
    mudar(/^Setor solicitante/, "Comercial");
    fireEvent.click(screen.getByRole("button", { name: "Crítica" }));
    enviarTi();
    const botao = await screen.findByRole("button", { name: "Enviar chamado de TI" });
    await waitFor(() => expect((botao as HTMLButtonElement).disabled).toBe(true));
    expect(screen.getByText("Gravando chamado…")).toBeTruthy();
    fireEvent.click(botao);
    expect(escritas(ch)).toHaveLength(1);
    expect(escritas(ch)[0].metodo).toBe("POST");
    expect(escritas(ch)[0].url).toBe("/api/solicitacoes_ti/submit");
    expect(JSON.parse(escritas(ch)[0].corpo!)).toEqual({
      departamento: "TI",
      solicitante: "Ana Souza",
      setor: "Comercial",
      categoria: "Erros/Bugs",
      urgencia: "Crítica",
      titulo: "VPN fora do ar",
      descricao: "Não conecta desde ontem",
      observacoes: "Ramal 415",
    });
    liberar(json({ ok: true, status: "success", message: "Chamado registrado.", ticket: { protocolo: "CH-00042" } }));
    expect(await screen.findByText("Protocolo: CH-00042")).toBeTruthy();
    expect(screen.getByText("Chamado CH-00042 enviado!")).toBeTruthy();
    expect(ch.filter((c) => c.url === URL_MEUS)).toHaveLength(2);
    expect(ch.filter((c) => c.url === URL_CONFIG)).toHaveLength(1);
    expect(screen.queryByRole("button", { name: "Enviar chamado de TI" })).toBeNull();
  });

  it("Abrir novo chamado limpa os textos e mantém nome, setor, categoria e prioridade", async () => {
    abrir((c) => (c.url === "/api/solicitacoes_ti/submit" ? json({ ok: true, ticket: { protocolo: "CH-00042" } }) : undefined));
    await preencherTi();
    fireEvent.click(screen.getByRole("button", { name: "Alta" }));
    enviarTi();
    fireEvent.click(await screen.findByRole("button", { name: "Abrir novo chamado" }));
    await waitFor(() => expect(campo(/^Título resumido/).value).toBe(""));
    expect(campo(/^Descrição detalhada/).value).toBe("");
    expect(campo(/^Observações extras/).value).toBe("");
    expect(campo(/^Nome completo/).value).toBe("Ana Souza");
    expect(campo(/^Setor solicitante/).value).toBe("Comercial");
    expect(campo(/^Tipo de requisição/).value).toBe("Erros/Bugs");
    expect(screen.getByRole("button", { name: "Alta" }).getAttribute("aria-pressed")).toBe("true");
  });

  it("Marketing: briefing com especificações, telefone e corpo exato", async () => {
    const ch = abrir((c) => (c.url === "/api/solicitacoes_ti/submit" ? json({ ok: true, ticket: { protocolo: "CH-00043" } }) : undefined));
    await marketing();
    mudar(/^Setor solicitante/, "Marketing");
    mudar(/^Bandeira/, "Sumaré");
    mudar(/^Público-alvo/, " Vestibulandos ");
    mudar(/^Formato da peça/, "Vídeo");
    mudar(/^Título resumido/, "Reels");
    mudar(/^Informações obrigatórias/, "Detalhes do vídeo");
    // campos condicionais do vídeo só aparecem depois das respostas
    expect(screen.queryByText("Materiais disponíveis para a edição")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Sim, temos material" }));
    fireEvent.click(await screen.findByRole("button", { name: "Outros arquivos" }));
    mudar(/^Quais outros materiais/, " Trilha licenciada ");
    fireEvent.click(screen.getAllByRole("button", { name: "Não" })[0]); // sem roteiro
    mudar(/^Conceito \/ ideia do vídeo/, "Mensagem principal");
    fireEvent.click(screen.getByRole("button", { name: "Vertical (9:16)" }));
    fireEvent.click(screen.getByRole("button", { name: "Sim, deve conter" }));
    fireEvent.change(screen.getByLabelText("Telefone de contato"), { target: { value: " 0800 123 " } });
    fireEvent.click(screen.getByRole("button", { name: "Enviar solicitação" }));
    expect(await screen.findByText("Protocolo: CH-00043")).toBeTruthy();
    expect(escritas(ch)).toHaveLength(1);
    expect(JSON.parse(escritas(ch)[0].corpo!)).toEqual({
      departamento: "Marketing",
      solicitante: "Ana Souza",
      setor: "Marketing",
      categoria: "Vídeo",
      urgencia: "Média",
      titulo: "Reels",
      descricao: "Detalhes do vídeo",
      observacoes: "",
      briefing: {
        tem_material_bruto: true,
        materiais_disponiveis: ["outros"],
        material_outro: "Trilha licenciada",
        tem_roteiro: false,
        ideia_roteiro: "Mensagem principal",
        formato_video: "vertical",
        bandeira: "Sumaré",
        publico_alvo: "Vestibulandos",
        tem_telefone: true,
        telefone_contato: "0800 123",
      },
    });
  });

  it("Marketing sem telefone manda tem_telefone falso; trocar o departamento zera categoria e briefing", async () => {
    const ch = abrir((c) => (c.url === "/api/solicitacoes_ti/submit" ? json({ ok: true, ticket: { protocolo: "CH-00044" } }) : undefined));
    await marketing();
    mudar(/^Formato da peça/, "Imagem");
    fireEvent.click(await screen.findByRole("button", { name: "Feed (1:1 / 4:5)" }));
    expect(screen.getByRole("button", { name: "Feed (1:1 / 4:5)" }).getAttribute("aria-pressed")).toBe("true");
    // clicar de novo desmarca; trocar o formato zera o briefing
    fireEvent.click(screen.getByRole("button", { name: "Feed (1:1 / 4:5)" }));
    expect(screen.getByRole("button", { name: "Feed (1:1 / 4:5)" }).getAttribute("aria-pressed")).toBe("false");
    fireEvent.click(screen.getByRole("button", { name: "Stories (9:16)" }));
    mudar(/^Formato da peça/, "Imagem");
    expect(screen.queryByRole("button", { name: "Stories (9:16)" })?.getAttribute("aria-pressed")).toBe("false");
    mudar(/^Formato da peça/, "Brinde");
    expect(screen.getByTestId("especificacoes").textContent).toContain("Brinde");
    mudar(/^Setor solicitante/, "Comercial");
    mudar(/^Bandeira/, "DNA WORK");
    mudar(/^Público-alvo/, "Alunos");
    mudar(/^Título resumido/, "Brindes");
    mudar(/^Informações obrigatórias/, "Camisetas");
    fireEvent.click(screen.getByRole("button", { name: "Enviar solicitação" }));
    await screen.findByText("Protocolo: CH-00044");
    expect(JSON.parse(escritas(ch)[0].corpo!).briefing).toEqual({ bandeira: "DNA WORK", publico_alvo: "Alunos", tem_telefone: false });
  });

  it("clicar em TI ou Marketing zera a categoria escolhida", async () => {
    abrir();
    await preencherTi();
    expect(campo(/^Tipo de requisição/).value).toBe("Erros/Bugs");
    fireEvent.click(screen.getByRole("button", { name: /^TI Erros/ }));
    expect(campo(/^Tipo de requisição/).value).toBe("");
    // os outros campos ficam
    expect(campo(/^Título resumido/).value).toBe("  VPN fora do ar ");
  });
});

describe("Abrir chamado: erros e quem não pode abrir", () => {
  it("403 do servidor: mostra a mensagem dele na tela, sem protocolo", async () => {
    const msg = "Abertura de chamado liberada apenas para Supervisor Comercial, Supervisor Acadêmico, Marketing e administradores.";
    abrir((c) => (c.url === "/api/solicitacoes_ti/submit" ? json({ ok: false, status: "error", message: msg }, 403) : undefined), false);
    await preencherTi();
    enviarTi();
    const alerta = await screen.findByRole("alert");
    expect(within(alerta).getByText(/Supervisor Comercial/).textContent).toContain(msg);
    expect(screen.queryByText(/Protocolo:/)).toBeNull();
    expect((screen.getByRole("button", { name: "Enviar chamado de TI" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("400 com mensagem, resposta sem corpo e falha de rede", async () => {
    let n = 0;
    abrir((c) => {
      if (c.url !== "/api/solicitacoes_ti/submit") return undefined;
      n += 1;
      if (n === 1) return json({ ok: false, status: "error", message: "Setor inválido." }, 400);
      return new Response("falhou", { status: 502 });
    });
    await preencherTi();
    enviarTi();
    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("Setor inválido."));
    enviarTi();
    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("Erro HTTP 502."));
    cleanup();
    vi.restoreAllMocks();
    abrir();
    const base = vi.mocked(globalThis.fetch).getMockImplementation()!;
    vi.mocked(globalThis.fetch).mockImplementation(async (entrada, init) => {
      if (String(entrada) === "/api/solicitacoes_ti/submit") throw new TypeError("rede");
      return base(entrada, init);
    });
    await preencherTi();
    enviarTi();
    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("Falha de rede ao enviar. Tente novamente."));
  });
});

describe("briefing (regras puras)", () => {
  it("mostra campos condicionais, alterna opções e apara os textos", () => {
    const video = SPECS["Vídeo"];
    const porChave = (k: string) => video.find((d) => d.key === k)!;
    expect(campoVisivel(porChave("link_roteiro"), {})).toBe(false);
    expect(campoVisivel(porChave("link_roteiro"), { tem_roteiro: true })).toBe(true);
    expect(campoVisivel(porChave("material_outro"), { tem_material_bruto: true, materiais_disponiveis: ["outros"] })).toBe(true);
    expect(campoVisivel(porChave("material_outro"), { tem_material_bruto: true, materiais_disponiveis: ["videos"] })).toBe(false);
    let b = alternarOpcao({}, porChave("materiais_disponiveis"), "videos");
    b = alternarOpcao(b, porChave("materiais_disponiveis"), "outros");
    expect(b.materiais_disponiveis).toEqual(["videos", "outros"]);
    b = alternarOpcao(b, porChave("materiais_disponiveis"), "videos");
    b = alternarOpcao(b, porChave("materiais_disponiveis"), "outros");
    expect("materiais_disponiveis" in b).toBe(false);
    expect(alternarOpcao({ tem_roteiro: true }, porChave("tem_roteiro"), true)).toEqual({});
    expect(aparar({ a: "  x ", b: "   ", c: false, d: ["y"] })).toEqual({ a: "x", c: false, d: ["y"] });
  });
});
