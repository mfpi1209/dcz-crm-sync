import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../App";
import { SEM_PERMISSAO } from "../api";
import type { Me } from "../me";
import { POLL_MS } from "./ConexaoSiaa";
import { duracao, intervaloTexto, rnParcialTexto, rnSituacao } from "./conexao-siaa/formato";
import type { Execucao, Incidentes, Pagina, StatusConexao, StatusRenovacao, ItemHistorico } from "./conexao-siaa/tipos";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const API = "/api/conexao-siaa";

function me(admin = true): Me {
  return {
    user_id: 1,
    username: "adm",
    role: admin ? "admin" : "viewer",
    categoria: null,
    display_name: "Adm",
    nav: {
      is_admin: admin,
      is_comercial: false,
      is_suporte_comercial: false,
      pagina_inicial: "dashboard",
      // O modo comum nunca tem a página (SO_ADMIN); aqui ela vem de propósito para provar que a tela não chama nada.
      paginas: ["dashboard", "conexao_siaa"],
      secoes: { ti: true },
      grupos: { ti: ["conexao_siaa"] },
    },
  };
}

const RESULTADO_OK = {
  em: "2026-11-28T11:55:00Z", classe: "disponivel", motivo: null, etapa: null, modo: "jsf",
  status_http: 200, duracao_ms: 120, origem: "agendada",
};

function status(over: Partial<StatusConexao> = {}): StatusConexao {
  return {
    ok: true,
    gerado_em: "2026-11-28T12:00:00Z",
    worker: {
      visto_em: new Date().toISOString(), iniciado_em: "2026-11-28T08:00:00Z", modo: "jsf", intervalo_s: 300,
      intervalo_modo: "fixo", intervalo_min_s: null, intervalo_max_s: null, intervalo_sorteado_s: null, proxima_execucao: null,
    },
    agenda: {
      ativa: true, dias: [0, 1, 2, 3, 4], inicio: "07:00", fim: "22:00", fuso: "America/Sao_Paulo", intervalo_s: null,
      versao: 3, atualizada_em: null, intervalo_modo: "fixo", intervalo_min_min: null, intervalo_max_min: null,
      aberta_agora: true, proxima_mudanca: "2026-11-29T01:00:00Z", ilegivel: false,
    },
    pausa_manual: { ativa: false, desde: null, motivo: null, versao: 2, ilegivel: false },
    disponibilidade: { estado: "ok", motivo: null },
    modulos: {
      academico: {
        estado: "valida", ultima_confirmacao: "2026-11-28T11:55:00Z", ultima_verificacao: "2026-11-28T11:55:00Z",
        proxima_execucao: null, modo_usado: "jsf", precisa_renovacao: false, ultimo_resultado: RESULTADO_OK,
      },
      financeiro: {
        estado: "expirada", ultima_confirmacao: null, ultima_verificacao: "2026-11-28T11:50:00Z",
        proxima_execucao: null, modo_usado: "get", precisa_renovacao: true,
        ultimo_resultado: { ...RESULTADO_OK, classe: "sessao_expirada", motivo: "login_page", status_http: 302 },
      },
      inscricoes: {
        estado: "nao_configurada", ultima_confirmacao: null, ultima_verificacao: null, proxima_execucao: null,
        modo_usado: null, precisa_renovacao: false, ultimo_resultado: null,
      },
    },
    fora_da_agenda: ["publicacao_sonda_sincrona"],
    ...over,
  };
}

function execucao(over: Partial<Execucao> = {}): Execucao {
  return {
    id: "ex1", tipo: "automatica", estado: "concluida",
    gatilho: { modulos: ["academico", "financeiro"], motivo: "sessao_expirada" },
    criada_em: "2026-11-28T10:00:00Z", inicio: "2026-11-28T10:00:00Z", duracao_ms: 95000,
    ultimo_progresso: { etapa: "finalizando", em: "2026-11-28T10:01:35Z" }, janela_fechou_durante: false, login: "ok",
    modulos: {
      academico: { coleta: "ok", http: 200, publicacao: "ok", sessao_validada: true, situacao: "ok" },
      financeiro: { coleta: "falhou", http: 500, publicacao: "nao_publicada", sessao_validada: false, situacao: "falhou" },
    },
    erro: "coleta_falhou", modulos_solicitados: ["academico", "financeiro"], resultado: "parcial",
    ...over,
  };
}

function renov(over: Partial<StatusRenovacao> = {}): StatusRenovacao {
  return {
    ok: true,
    gerado_em: "2026-11-28T12:00:00Z",
    estado: "monitorando",
    motivo_estado: "sem_evidencia",
    config: { ativa: true, suspensa: false, versao: 4 },
    executor: { visto_em: new Date().toISOString(), ocupado: false },
    episodio: {
      id: "ep-1", desde: "2026-11-28T09:00:00Z", modulos: ["financeiro"], motivo: "sessao_expirada",
      tentativas_automaticas: 1, bloqueado: true, bloqueio_motivo: "falha_login", liberado_em: null,
      modulos_estado: {
        financeiro: {
          tentativas_automaticas: 1, bloqueado: true, bloqueio_motivo: "falha_login", resolvido: false,
          resolvido_em: null, liberado_em: null,
        },
      },
    },
    execucao_atual: null,
    ultima_execucao: execucao(),
    ultima_renovacao_ok: "2026-11-27T10:00:00Z",
    proxima_acao: "revisar_e_liberar",
    alvos: { renovar_agora: ["financeiro"], liberar: ["financeiro"], automatica: [] },
    ...over,
  };
}

const HIST: Pagina<ItemHistorico> = {
  ok: true,
  itens: [
    { ...RESULTADO_OK, modulo: "academico" },
    { ...RESULTADO_OK, modulo: "financeiro", classe: "sessao_expirada", motivo: "login_page", status_http: 302, em: "2026-11-28T11:50:00Z" },
  ],
  proximo_antes: "2026-11-28T11:50:00Z",
};

const EXECS: Pagina<Execucao> = { ok: true, itens: [execucao()], proximo_antes: null };

const INC: Incidentes = {
  ok: true,
  geracao_ativa: true,
  erro_api: null,
  destinatarios_configurados: ["adm"],
  avaliado_em: "2026-11-28T11:59:00Z",
  abertos: [{ tipo: "sessao", titulo: "Sessão do Financeiro expirada", modulo: "financeiro", motivo: "login_page", aberto_em: "2026-11-28T11:00:00Z" }],
  destinatarios_ausentes: [],
  destinatarios_encontrados: 1,
  avisos: [
    {
      tipo: "sessao", estado: "aberto", titulo: "Sessão do Financeiro expirada", modulo: "financeiro", motivo: "login_page",
      aberto_em: "2026-11-28T11:00:00Z", recuperado_em: null, tem_aviso: true, lidos: 2, destinatarios: 3, fora_da_api: false,
    },
  ],
  ultima_sincronizacao: "2026-11-28T11:59:00Z",
  erro_sincronizacao: null,
};

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

interface Chamada {
  url: string;
  method: string;
  body: unknown;
}

type Rota = (c: Chamada) => Response | Promise<Response>;

let chamadas: Chamada[];

function abrir(opcoes: { admin?: boolean; rotas?: Record<string, Rota> } = {}) {
  chamadas = [];
  const rotas: Record<string, Rota> = {
    "GET /status": () => json(status()),
    "GET /incidentes": () => json(INC),
    "GET /historico": () => json(HIST),
    "GET /renovacao/status": () => json(renov()),
    "GET /renovacao/execucoes": () => json(EXECS),
    ...opcoes.rotas,
  };
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    const method = (init?.method || "GET").toUpperCase();
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    const c = { url, method, body };
    chamadas.push(c);
    if (url === "/api/me") return json(me(opcoes.admin ?? true));
    if (url === "/api/me/fixadas") return json({ fixadas: [], mais_usadas: [] });
    if (url === "/api/avisos/nao-lidos") return json({ count: 0 });
    if (url.startsWith(API)) {
      const caminho = url.slice(API.length).split("?")[0];
      const rota = rotas[`${method} ${caminho}`];
      if (rota) return rota(c);
    }
    return json({ ok: false, error: "rota falsa ausente" }, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={["/conexao_siaa"]} future={FUTURO_ROUTER}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

function daApi() {
  return chamadas.filter((c) => c.url.startsWith(API));
}
function urls(prefixo: string, method = "GET") {
  return chamadas.filter((c) => c.method === method && c.url.startsWith(API + prefixo)).map((c) => c.url);
}
function escritas() {
  return daApi().filter((c) => c.method !== "GET");
}

async function carregada() {
  await screen.findByText("Válida");
  await screen.findAllByText("Monitorando", { selector: "[data-selo]" });
}

function cartao(nome: string) {
  return within(screen.getByRole("region", { name: nome }));
}

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("Conexão SIAA: carga e status", () => {
  it("abre lendo só as 5 rotas de leitura, com os parâmetros da antiga", async () => {
    abrir();
    await carregada();
    await waitFor(() => expect(urls("/renovacao/execucoes")).toHaveLength(1));
    expect(daApi().map((c) => `${c.method} ${c.url}`).sort()).toEqual(
      [
        `GET ${API}/status`,
        `GET ${API}/incidentes`,
        `GET ${API}/historico?limite=25`,
        `GET ${API}/renovacao/status`,
        `GET ${API}/renovacao/execucoes?limite=10`,
      ].sort(),
    );
    expect(escritas()).toEqual([]);
  });

  it("cartões dos módulos: estado, modo, último resultado e avisos", async () => {
    abrir();
    await carregada();
    const acad = cartao("Acadêmico");
    expect(acad.getByText("Válida")).toBeTruthy();
    expect(acad.getByText("Ping JSF")).toBeTruthy();
    expect(acad.getByText("Disponível")).toBeTruthy();
    const fin = cartao("Financeiro");
    expect(fin.getByText("Expirada")).toBeTruthy();
    expect(fin.getByText(/Precisa renovar a sessão: o último resultado foi sessão expirada/)).toBeTruthy();
    expect(fin.getByText("login_page")).toBeTruthy();
    const insc = cartao("Inscrições");
    expect(insc.getByText("Não configurada")).toBeTruthy();
    expect(insc.getByText(/Sessão ainda não cadastrada; nada é verificado/)).toBeTruthy();
    // inscrições nunca mostra o aviso de renovação (é manual)
    expect(insc.queryByText(/Precisa renovar a sessão/)).toBeNull();
  });

  it("inscrições com atualização manual pede cURL novo", async () => {
    const st = status();
    st.modulos.inscricoes = { ...st.modulos.inscricoes!, estado: "atualizacao_manual", precisa_renovacao: true };
    abrir({ rotas: { "GET /status": () => json(st) } });
    await carregada();
    const insc = cartao("Inscrições");
    expect(insc.getByText("Atualização manual necessária")).toBeTruthy();
    expect(insc.getByText(/Cole um cURL novo em Atualizar sessão SIAA/)).toBeTruthy();
    expect(insc.queryByText(/Precisa renovar a sessão/)).toBeNull();
  });

  it("worker, agenda, pausa e chamadas fora da agenda", async () => {
    abrir();
    await carregada();
    expect(cartao("Worker").getByText("Ativo")).toBeTruthy();
    expect(cartao("Worker").getByText("Fixo: 300 s")).toBeTruthy();
    expect(cartao("Worker").getByText("300 s")).toBeTruthy();
    const ag = cartao("Agenda");
    expect(ag.getByText("Aberta agora")).toBeTruthy();
    expect(ag.getByText("Seg, Ter, Qua, Qui, Sex")).toBeTruthy();
    expect(ag.getByText("07:00 às 22:00")).toBeTruthy();
    expect(cartao("Pausa manual").getByText("Desativada")).toBeTruthy();
    expect(screen.getByText("Sonda síncrona da publicação (confirma a sessão antes de publicar).")).toBeTruthy();
    expect(screen.queryByText(/Botão Testar da página de semeadura/)).toBeNull();
  });

  it("não repete o título da tela (a barra de cima já mostra)", async () => {
    abrir();
    await carregada();
    expect(screen.getAllByRole("heading", { name: "Conexão SIAA" })).toHaveLength(1);
  });

  it("erro do status mostra a mensagem do servidor", async () => {
    abrir({ rotas: { "GET /status": () => json({ ok: false, error: "Não foi possível falar com a session-api." }, 502) } });
    expect(await screen.findByText("Não foi possível falar com a session-api.")).toBeTruthy();
    expect(screen.getByText("Sem leitura")).toBeTruthy();
  });

  it("403 mostra o aviso de permissão", async () => {
    abrir({ rotas: { "GET /status": () => json({ ok: false, error: "forbidden" }, 403) } });
    expect(await screen.findByText(SEM_PERMISSAO)).toBeTruthy();
  });

  it("usuário comum não chama nenhuma rota da Conexão SIAA", async () => {
    abrir({ admin: false });
    expect(await screen.findByText(SEM_PERMISSAO)).toBeTruthy();
    expect(daApi()).toEqual([]);
  });

  it("Atualizar relê as 5 rotas uma vez cada", async () => {
    abrir();
    await carregada();
    await waitFor(() => expect(urls("/renovacao/execucoes")).toHaveLength(1));
    fireEvent.click(screen.getByRole("button", { name: /Atualizar/ }));
    await waitFor(() => expect(urls("/renovacao/execucoes")).toHaveLength(2));
    await waitFor(() => expect(daApi()).toHaveLength(10));
    expect(urls("/status")).toHaveLength(2);
    expect(urls("/incidentes")).toHaveLength(2);
    expect(urls("/historico")).toEqual([`${API}/historico?limite=25`, `${API}/historico?limite=25`]);
    expect(urls("/renovacao/status")).toHaveLength(2);
  });
});

describe("Conexão SIAA: polling", () => {
  it(`relê a cada ${30} s, pausa o histórico paginado e para ao sair`, async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    expect(POLL_MS).toBe(30000);
    const tela = abrir();
    await carregada();
    await waitFor(() => expect(daApi()).toHaveLength(5));
    await act(async () => {
      vi.advanceTimersByTime(29000);
    });
    expect(daApi()).toHaveLength(5);
    await act(async () => {
      vi.advanceTimersByTime(1500);
    });
    await waitFor(() => expect(daApi()).toHaveLength(10));
    expect(escritas()).toEqual([]);

    // "Carregar mais" no histórico: o polling deixa o histórico quieto
    fireEvent.click(cartao("Histórico recente").getByRole("button", { name: "Carregar mais" }));
    await waitFor(() => expect(urls("/historico")).toContain(`${API}/historico?limite=25&antes=2026-11-28T11%3A50%3A00Z`));
    const antes = urls("/historico").length;
    await act(async () => {
      vi.advanceTimersByTime(POLL_MS + 100);
    });
    await waitFor(() => expect(urls("/status")).toHaveLength(3));
    expect(urls("/historico")).toHaveLength(antes);

    tela.unmount();
    const total = daApi().length;
    await act(async () => {
      vi.advanceTimersByTime(POLL_MS * 3);
    });
    expect(daApi()).toHaveLength(total);
  });
});

describe("Conexão SIAA: pausa manual", () => {
  it("ativar pede confirmação e manda o corpo da antiga", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValueOnce(true);
    abrir({ rotas: { "POST /pausa-manual": () => json({ ok: true, pausa_manual: {} }) } });
    await carregada();
    const pausa = cartao("Pausa manual");
    fireEvent.change(pausa.getByLabelText("Motivo (opcional)"), { target: { value: "  manutenção do SIAA " } });
    fireEvent.click(pausa.getByRole("button", { name: "Ativar pausa manual" }));
    expect(confirmar).toHaveBeenLastCalledWith(
      "Ativar a pausa manual? As verificações periódicas do SIAA serão suspensas até você desativar.",
    );
    expect(escritas()).toEqual([]);
    fireEvent.click(pausa.getByRole("button", { name: "Ativar pausa manual" }));
    await waitFor(() => expect(escritas()).toHaveLength(1));
    expect(escritas()[0]).toEqual({
      url: `${API}/pausa-manual`, method: "POST", body: { ativa: true, motivo: "manutenção do SIAA", versao: 2 },
    });
    await waitFor(() => expect(urls("/status")).toHaveLength(2));
  });

  it("desativar: confirmação própria; 409 avisa e relê", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const st = status({ pausa_manual: { ativa: true, desde: "2026-11-28T10:00:00Z", motivo: "manutenção", versao: 7, ilegivel: false } });
    abrir({
      rotas: {
        "GET /status": () => json(st),
        "POST /pausa-manual": () => json({ ok: false, error: "versao", message: "x" }, 409),
      },
    });
    await carregada();
    const pausa = cartao("Pausa manual");
    expect(pausa.getByText("Ativa")).toBeTruthy();
    expect(pausa.getByText("manutenção")).toBeTruthy();
    fireEvent.click(pausa.getByRole("button", { name: "Desativar pausa" }));
    expect(window.confirm).toHaveBeenCalledWith(
      "Desativar a pausa manual? O keepalive faz uma verificação imediata e retoma o ritmo normal.",
    );
    expect(await screen.findByText("Outra pessoa alterou a pausa manual. Os dados foram recarregados; confira e tente de novo.")).toBeTruthy();
    expect(escritas()[0].body).toEqual({ ativa: false, motivo: "", versao: 7 });
    await waitFor(() => expect(urls("/status")).toHaveLength(2));
  });
});

describe("Conexão SIAA: agenda", () => {
  it("preenche o editor e salva com o corpo da antiga", async () => {
    abrir({ rotas: { "PUT /agenda": (c) => json({ ok: true, agenda: { ...status().agenda, ...(c.body as object), versao: 4 } }) } });
    await carregada();
    const ed = cartao("Agenda do keepalive");
    expect((ed.getByLabelText("Agenda ativa") as HTMLInputElement).checked).toBe(true);
    expect((ed.getByLabelText("Início") as HTMLInputElement).value).toBe("07:00");
    expect((ed.getByLabelText("Sáb") as HTMLInputElement).checked).toBe(false);
    expect(ed.getByText("Versão 3")).toBeTruthy();
    fireEvent.click(ed.getByLabelText("Sáb"));
    fireEvent.change(ed.getByLabelText("Fim"), { target: { value: "23:30" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    await waitFor(() => expect(escritas()).toHaveLength(1));
    expect(escritas()[0]).toEqual({
      url: `${API}/agenda`,
      method: "PUT",
      body: {
        ativa: true, dias: [0, 1, 2, 3, 4, 5], inicio: "07:00", fim: "23:30", intervalo_s: null,
        intervalo_modo: "fixo", intervalo_min_min: null, intervalo_max_min: null, versao: 3,
      },
    });
    expect(await ed.findByText("Agenda salva. Vale a partir da próxima checagem do keepalive (até ~10 s).")).toBeTruthy();
    await waitFor(() => expect(urls("/status")).toHaveLength(2));
  });

  it("valida antes de gravar (sem PUT)", async () => {
    abrir();
    await carregada();
    const ed = cartao("Agenda do keepalive");
    for (const d of ["Seg", "Ter", "Qua", "Qui", "Sex"]) fireEvent.click(ed.getByLabelText(d));
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    expect(await ed.findByText("Marque ao menos um dia da semana.")).toBeTruthy();
    fireEvent.click(ed.getByLabelText("Seg"));
    fireEvent.change(ed.getByLabelText("Fim"), { target: { value: "07:00" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    expect(await ed.findByText("Início e fim não podem ser iguais.")).toBeTruthy();
    expect(escritas()).toEqual([]);
  });

  it("intervalo aleatório: proposta 5–8 e intervalo_s guardado", async () => {
    abrir({ rotas: { "PUT /agenda": () => json({ ok: true, agenda: status().agenda }) } });
    await carregada();
    const ed = cartao("Agenda do keepalive");
    fireEvent.change(ed.getByLabelText("Intervalo"), { target: { value: "aleatorio" } });
    expect((ed.getByLabelText("Mínimo (minutos, 1–30)") as HTMLInputElement).value).toBe("5");
    expect((ed.getByLabelText("Segundos (60–1800)") as HTMLInputElement).disabled).toBe(true);
    fireEvent.change(ed.getByLabelText("Máximo (minutos, 1–30)"), { target: { value: "4" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    expect(await ed.findByText("Intervalo aleatório: o mínimo não pode passar do máximo.")).toBeTruthy();
    fireEvent.change(ed.getByLabelText("Máximo (minutos, 1–30)"), { target: { value: "9" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    await waitFor(() => expect(escritas()).toHaveLength(1));
    expect(escritas()[0].body).toEqual({
      ativa: true, dias: [0, 1, 2, 3, 4], inicio: "07:00", fim: "22:00", intervalo_s: null,
      intervalo_modo: "aleatorio", intervalo_min_min: 5, intervalo_max_min: 9, versao: 3,
    });
  });

  it("fixo personalizado e 409", async () => {
    abrir({ rotas: { "PUT /agenda": () => json({ ok: false, error: "versao", message: "x" }, 409) } });
    await carregada();
    const ed = cartao("Agenda do keepalive");
    fireEvent.change(ed.getByLabelText("Valor fixo"), { target: { value: "custom" } });
    fireEvent.change(ed.getByLabelText("Segundos (60–1800)"), { target: { value: "30" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    expect(await ed.findByText("Intervalo: de 60 a 1800 segundos, ou padrão do serviço.")).toBeTruthy();
    fireEvent.change(ed.getByLabelText("Segundos (60–1800)"), { target: { value: "600" } });
    fireEvent.click(ed.getByRole("button", { name: /Salvar agenda/ }));
    expect(await ed.findByText("Outra pessoa alterou a agenda. Recarregamos a versão mais recente; confira e salve de novo.")).toBeTruthy();
    expect((escritas()[0].body as { intervalo_s: number }).intervalo_s).toBe(600);
    await waitFor(() => expect(urls("/status")).toHaveLength(2));
  });

  it("outra pessoa mudou a versão: avisa e recarrega a agenda", async () => {
    let versao = 3;
    abrir({ rotas: { "GET /status": () => json(status({ agenda: { ...status().agenda, versao, inicio: versao === 3 ? "07:00" : "08:00" } })) } });
    await carregada();
    versao = 5;
    fireEvent.click(screen.getByRole("button", { name: /Atualizar/ }));
    const ed = cartao("Agenda do keepalive");
    expect(await ed.findByText(/Outra pessoa alterou a agenda \(versão 5\)/)).toBeTruthy();
    expect((ed.getByLabelText("Início") as HTMLInputElement).value).toBe("07:00");
    fireEvent.click(ed.getByRole("button", { name: "Recarregar a agenda" }));
    expect((ed.getByLabelText("Início") as HTMLInputElement).value).toBe("08:00");
    expect(ed.getByText("Versão 5")).toBeTruthy();
  });
});

describe("Conexão SIAA: renovação automática", () => {
  it("mostra estado, episódio bloqueado, última execução e alvos", async () => {
    abrir();
    await carregada();
    const rn = cartao("Renovação automática");
    expect(rn.getByText("Sessões válidas: nada a renovar")).toBeTruthy();
    expect(rn.getByText("Revisar e liberar nova tentativa.")).toBeTruthy();
    expect(rn.getByText("Nenhum módulo elegível")).toBeTruthy();
    expect(rn.getByText(/Renovação automática bloqueada neste episódio para Financeiro/)).toBeTruthy();
    expect(rn.getByText("Bloqueado")).toBeTruthy();
    expect(rn.getByText("Última execução")).toBeTruthy();
    expect(rn.getAllByText("Renovado: Acadêmico · não renovado: Financeiro").length).toBeGreaterThan(0);
    expect(rn.getByText('"Renovar agora" atinge: Financeiro. "Liberar nova tentativa" atinge: Financeiro.')).toBeTruthy();
  });

  it("Renovar agora: confirmação com módulos, pedido_id e mensagem do 201", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValue(true);
    abrir({ rotas: { "POST /renovacao/solicitar": () => json({ ok: true, execucao: {} }, 201) } });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(confirmar).toHaveBeenCalledWith(
      "Renovar agora? O sistema fará login no SIAA, ENVIANDO as credenciais, e as sessões servidas pela API serão SUBSTITUÍDAS pelas novas. " +
        "Módulos atingidos: Financeiro. Isso pode rodar fora da agenda e não conta como tentativa automática. Confirma?",
    );
    expect(escritas()).toEqual([]);
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(await rn.findByText("Renovação solicitada. O executor assume em instantes.")).toBeTruthy();
    const e = escritas()[0];
    expect(e.url).toBe(`${API}/renovacao/solicitar`);
    expect(e.method).toBe("POST");
    const corpo = e.body as { pedido_id: string };
    expect(corpo.pedido_id).toMatch(/^[0-9a-f]{32}$/);
    expect(corpo).toEqual({ pedido_id: corpo.pedido_id, confirmacao: "substituir_sessoes", modulos: ["financeiro"] });
    await waitFor(() => expect(urls("/renovacao/status")).toHaveLength(2));
    await waitFor(() => expect(urls("/renovacao/execucoes")).toHaveLength(2));
  });

  it("200 = pedido já registrado; sem alvos = os dois módulos e sem `modulos` no corpo", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({
      rotas: {
        "GET /renovacao/status": () => json(renov({ alvos: null, episodio: null })),
        "POST /renovacao/solicitar": () => json({ ok: true, execucao: {} }, 200),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    expect(rn.queryByRole("button", { name: /Liberar nova tentativa/ })).toBeNull();
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(String(confirmar.mock.calls[0][0])).toContain("Módulos atingidos: os dois módulos (Acadêmico e Financeiro).");
    expect(await rn.findByText("Este pedido já tinha sido registrado; mostrando a execução existente.")).toBeTruthy();
    expect(Object.keys(escritas()[0].body as object).sort()).toEqual(["confirmacao", "pedido_id"]);
  });

  it("409 traduz o código e relê; sem resposta definitiva reaproveita o pedido_id", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    let n = 0;
    abrir({
      rotas: {
        "POST /renovacao/solicitar": () => {
          n += 1;
          if (n === 1) return json({ ok: false, error: "A session-api demorou demais para responder." }, 504);
          return json({ ok: false, error: "execucao_ativa", message: "Já existe uma renovação em andamento." }, 409);
        },
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(await rn.findByText("Sem resposta definitiva. Se tentar de novo em até 2 minutos, o mesmo pedido é reenviado sem duplicar a renovação.")).toBeTruthy();
    await waitFor(() => expect(rn.getByRole("button", { name: "Renovar agora" })).toHaveProperty("disabled", false));
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(await rn.findByText("Já existe uma renovação em andamento.")).toBeTruthy();
    const ids = escritas().map((c) => (c.body as { pedido_id: string }).pedido_id);
    expect(ids).toHaveLength(2);
    expect(ids[1]).toBe(ids[0]);
    await waitFor(() => expect(urls("/renovacao/status")).toHaveLength(2));
  });

  it("execução ativa desliga o Renovar agora", async () => {
    abrir({
      rotas: {
        "GET /renovacao/status": () =>
          json(renov({ estado: "em_execucao", execucao_atual: execucao({ estado: "em_execucao", resultado: null, duracao_ms: null, erro: null }) })),
      },
    });
    await screen.findByText("Válida");
    const rn = cartao("Renovação automática");
    expect(await rn.findByText("Execução em andamento")).toBeTruthy();
    expect(rn.getByRole("button", { name: "Renovar agora" })).toHaveProperty("disabled", true);
    expect(rn.getByText(/"Renovar agora" fica indisponível enquanto houver execução ativa/)).toBeTruthy();
  });

  it("desativar e suspender: confirmação, corpo e mensagem", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({
      rotas: {
        "PUT /renovacao/config": () => json({ ok: true, config: {} }),
        "POST /renovacao/suspensao": () => json({ ok: true, config: {} }),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Desativar renovação automática" }));
    expect(confirmar).toHaveBeenLastCalledWith(
      "Desativar a renovação automática? Nenhuma nova renovação automática será iniciada. Uma execução em andamento não é interrompida.",
    );
    expect(await rn.findByText("Renovação automática desativada.")).toBeTruthy();
    expect(escritas()[0]).toEqual({ url: `${API}/renovacao/config`, method: "PUT", body: { ativa: false, versao: 4 } });
    await waitFor(() => expect(rn.getByRole("button", { name: "Suspender novas renovações" })).toHaveProperty("disabled", false));
    fireEvent.click(rn.getByRole("button", { name: "Suspender novas renovações" }));
    expect(confirmar).toHaveBeenLastCalledWith(
      "Suspender novas renovações? Isso não interrompe uma execução em andamento; apenas impede que novas comecem.",
    );
    expect(await rn.findByText("Novas renovações suspensas.")).toBeTruthy();
    expect(escritas()[1]).toEqual({ url: `${API}/renovacao/suspensao`, method: "POST", body: { suspensa: true, versao: 4 } });
  });

  it("liberar nova tentativa: confirmação, corpo e módulos liberados", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({ rotas: { "POST /renovacao/liberar": () => json({ ok: true, modulos_liberados: ["financeiro"] }) } });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Liberar nova tentativa (Financeiro)" }));
    expect(confirmar).toHaveBeenLastCalledWith(
      "Liberar nova tentativa para: Financeiro? Cada um desses módulos ganha exatamente uma tentativa automática; módulos resolvidos não mudam. " +
        "Nada é iniciado agora: a próxima renovação automática só roda se todas as regras (agenda, sessão expirada) valerem.",
    );
    expect(await rn.findByText("Nova tentativa liberada: Financeiro.")).toBeTruthy();
    expect(escritas()[0]).toEqual({
      url: `${API}/renovacao/liberar`, method: "POST", body: { episodio_id: "ep-1", versao: 4, modulos: ["financeiro"] },
    });
  });

  it("erro de leitura da renovação aparece no cartão", async () => {
    abrir({ rotas: { "GET /renovacao/status": () => json({ ok: false, error: "A session-api ainda não oferece este recurso (versão desatualizada)." }, 502) } });
    await screen.findByText("Válida");
    expect(await cartao("Renovação automática").findByText("A session-api ainda não oferece este recurso (versão desatualizada).")).toBeTruthy();
  });

  it("histórico de renovações: linha, limite e vazio", async () => {
    abrir();
    await carregada();
    const rn = cartao("Renovação automática");
    const tabela = within(rn.getByRole("table", { name: "Histórico de renovações" }));
    expect(tabela.getByText("Automática")).toBeTruthy();
    expect(tabela.getByText("A coleta da sessão falhou.")).toBeTruthy();
    expect(rn.getByText("1 execuções exibidas (fim do histórico)")).toBeTruthy();
    fireEvent.change(rn.getByLabelText("Quantidade de renovações por vez"), { target: { value: "50" } });
    await waitFor(() => expect(urls("/renovacao/execucoes")).toContain(`${API}/renovacao/execucoes?limite=50`));
  });
});

describe("Conexão SIAA: renovação com funções, visão por módulo e Inscrições (02/12)", () => {
  const VISAO = {
    financeiro: {
      estado: "aguardando_tentativa", motivo: "orcamento_esgotado", ultima_falha: "credencial_rejeitada",
      proxima_tentativa: "2026-11-28T13:00:00Z", proxima_verificacao: { em: "2026-11-28T12:30:00Z", motivo: "indisponibilidade" },
      tentativas: { compartilhado: true, usadas: 1, limite: 3, restantes: 2 }, repeticao_ativa: true, acao_manual: false,
    },
    inscricoes: {
      estado: "resolvido", motivo: null, ultima_falha: null, proxima_tentativa: null, proxima_verificacao: null,
      tentativas: { compartilhado: false, usadas: 0, limite: 1, restantes: 1 }, repeticao_ativa: false, acao_manual: false,
    },
  } as const;

  function comEpisodio(over: Record<string, unknown>) {
    const base = renov();
    return renov({ episodio: { ...base.episodio!, ...over } as StatusRenovacao["episodio"] });
  }

  it("funções habilitadas: Ativada, Desativada e Não informado (API antiga)", async () => {
    abrir({
      rotas: {
        "GET /renovacao/status": () =>
          json(renov({ funcoes: { repeticao_automatica: true, espacamento_pings: false, renovacao_inscricoes: null } })),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    expect(rn.getByText("Repetição automática").nextElementSibling?.textContent).toBe("Ativada (só age quando uma renovação automática falha)");
    expect(rn.getByText("Espaçamento de pings em falhas").nextElementSibling?.textContent).toBe("Desativada");
    expect(rn.getByText("Renovação automática de Inscrições").nextElementSibling?.textContent).toBe("Não informado");
  });

  it("sem o campo funcoes (API antiga): as três linhas dizem Não informado, nunca Desativada", async () => {
    abrir();
    await carregada();
    const rn = cartao("Renovação automática");
    for (const rotulo of ["Repetição automática", "Espaçamento de pings em falhas", "Renovação automática de Inscrições"]) {
      expect(rn.getByText(rotulo).nextElementSibling?.textContent).toBe("Não informado");
    }
  });

  it("visão por módulo no episódio, com falha, próxima tentativa, verificação e tentativas", async () => {
    abrir({
      rotas: {
        "GET /renovacao/status": () =>
          json(
            comEpisodio({
              modulos: ["financeiro", "inscricoes"],
              modulos_visao: VISAO,
              repeticao: {
                politica_ativa: true, limite: 3, execucoes: 1, saldo: 2, proxima_tentativa_em: "2026-11-28T13:00:00Z",
                aguardando_repeticao: ["financeiro"], confirmando_recuperacao: [], intervencao_necessaria: false,
                ultima_falha: "credencial_rejeitada", liberacoes: 0,
              },
            }),
          ),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    const t = within(await rn.findByRole("table", { name: "Situação dos módulos no episódio" }));
    expect(t.getByText("Aguardando nova tentativa automática")).toBeTruthy();
    expect(t.getByText(/tentativas automáticas esgotadas/)).toBeTruthy();
    expect(t.getByText("A senha foi recusada.")).toBeTruthy();
    expect(t.getByText(/Tentativa \(login\): /)).toBeTruthy();
    expect(t.getByText(/Verificação \(ping\): .*\(SIAA indisponível\)/)).toBeTruthy();
    expect(t.getByText("1 de 3 usadas · 2 restante(s) (orçamento do episódio)")).toBeTruthy();
    expect(t.getByText("Resolvido")).toBeTruthy();
    expect(t.getByText("Tentativa automática disponível")).toBeTruthy();
    // a tabela antiga (modulos_estado) não aparece junto
    expect(rn.queryByText("Situação no episódio")).toBeNull();
    expect(rn.getByText("Tentativas automáticas no episódio").nextElementSibling?.textContent).toMatch(/^1 de 3 usadas · 2 restante\(s\) · próxima tentativa /);
  });

  it("repetição desativada e sem tentativa agendada; ping no ritmo normal", async () => {
    abrir({
      rotas: {
        "GET /renovacao/status": () =>
          json(
            comEpisodio({
              modulos_visao: { financeiro: { ...VISAO.financeiro, proxima_tentativa: null, proxima_verificacao: null, estado: "acao_manual", motivo: null } },
              repeticao: {
                politica_ativa: false, limite: null, execucoes: null, saldo: null, proxima_tentativa_em: null,
                aguardando_repeticao: [], confirmando_recuperacao: [], intervencao_necessaria: true, ultima_falha: null, liberacoes: 0,
              },
            }),
          ),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    expect(rn.getByText("Tentativas automáticas no episódio").nextElementSibling?.textContent).toBe(
      "Uma tentativa automática por módulo (repetição desativada)",
    );
    expect(rn.getByText("Ação manual necessária")).toBeTruthy();
    expect(rn.getByText("Verificação no ritmo normal")).toBeTruthy();
  });

  it("episódio sem modulos_visao continua com a tabela antiga e sem a linha da repetição", async () => {
    abrir();
    await carregada();
    const rn = cartao("Renovação automática");
    expect(rn.getByText("Situação no episódio")).toBeTruthy();
    expect(rn.queryByText("Tentativas automáticas no episódio")).toBeNull();
  });

  it("Inscrições na renovação: coluna no histórico, linha no resultado por módulo e coleta rotulada", async () => {
    const ins = { coleta: "ok", http: 200, publicacao: "ok", sessao_validada: true, situacao: "ok" };
    const ex = execucao({
      resultado: "completo", erro: "tela_desconhecida", gatilho: { modulos: ["inscricoes"], motivo: "sessao_expirada" },
      modulos_solicitados: ["academico", "financeiro", "inscricoes"], ultimo_progresso: { etapa: "coleta_inscricoes", em: "2026-11-28T10:01:00Z" },
      modulos: { ...execucao().modulos!, inscricoes: ins },
    });
    abrir({
      rotas: {
        "GET /renovacao/status": () => json(renov({ ultima_execucao: ex })),
        "GET /renovacao/execucoes": () => json({ ok: true, itens: [ex, execucao({ id: "ex0" })], proximo_antes: null }),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    const hist = within(rn.getByRole("table", { name: "Histórico de renovações" }));
    expect(hist.getByRole("columnheader", { name: "Inscrições" })).toBeTruthy();
    // a execução antiga (sem inscricoes) mostra traço; a nova mostra a coleta
    const linhas = hist.getAllByRole("row");
    expect(linhas).toHaveLength(3);
    expect(within(linhas[1]).getAllByRole("cell")).toHaveLength(10);
    expect(within(linhas[1]).getAllByText("Sessão validada: Sim")).toHaveLength(2); // Acadêmico e Inscrições
    expect(within(linhas[2]).getAllByRole("cell")[8].textContent).toBe("—");
    expect(within(linhas[1]).getByText("O login parou numa tela não reconhecida.")).toBeTruthy();
    const mods = within(rn.getByRole("table", { name: "Resultado por módulo" }));
    expect(mods.getByText("Inscrições")).toBeTruthy();
    expect(rn.getByText("Coleta de Inscrições")).toBeTruthy();
    expect(rn.getByText("Módulos solicitados").nextElementSibling?.textContent).toBe("Acadêmico e Financeiro e Inscrições");
  });

  it("execução sem Inscrições mostra só Acadêmico e Financeiro no resultado por módulo", async () => {
    abrir();
    await carregada();
    const mods = within(cartao("Renovação automática").getByRole("table", { name: "Resultado por módulo" }));
    expect(mods.queryByText("Inscrições")).toBeNull();
    expect(mods.getByText("Financeiro")).toBeTruthy();
  });

  it("Renovar agora com Inscrições no alvo: texto, corpo e cancelar não grava", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValue(true);
    abrir({
      rotas: {
        "GET /renovacao/status": () => json(renov({ alvos: { renovar_agora: ["financeiro", "inscricoes"], liberar: [], automatica: [] } })),
        "POST /renovacao/solicitar": () => json({ ok: true }, 201),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(confirmar).toHaveBeenLastCalledWith(expect.stringContaining("Módulos atingidos: Financeiro e Inscrições. "));
    expect(escritas()).toEqual([]);
    fireEvent.click(rn.getByRole("button", { name: "Renovar agora" }));
    expect(await rn.findByText("Renovação solicitada. O executor assume em instantes.")).toBeTruthy();
    expect(escritas()).toHaveLength(1);
    expect((escritas()[0].body as { modulos: string[] }).modulos).toEqual(["financeiro", "inscricoes"]);
  });

  it("Liberar nova tentativa só para Inscrições envia modulos: [inscricoes]", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({
      rotas: {
        "GET /renovacao/status": () => json(renov({ alvos: { renovar_agora: [], liberar: ["inscricoes"], automatica: [] } })),
        "POST /renovacao/liberar": () => json({ ok: true, modulos_liberados: ["inscricoes"] }),
      },
    });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Liberar nova tentativa (Inscrições)" }));
    expect(await rn.findByText("Nova tentativa liberada: Inscrições.")).toBeTruthy();
    expect(escritas()[0].body).toEqual({ episodio_id: "ep-1", versao: 4, modulos: ["inscricoes"] });
  });

  it("motivo novo do estado da renovação", async () => {
    abrir({
      rotas: {
        "GET /renovacao/status": () =>
          json(renov({ motivo_estado: "aguardando_repeticao" })),
      },
    });
    await carregada();
    expect(cartao("Renovação automática").getByText("Aguardando a próxima tentativa automática")).toBeTruthy();
  });
});

describe("Conexão SIAA: histórico, incidentes e diagnóstico", () => {
  it("histórico: linhas, filtro de módulo e limite com a URL exata", async () => {
    abrir({ rotas: { "GET /historico": (c) => json(c.url.includes("modulo=inscricoes") ? { ok: true, itens: [], proximo_antes: null } : HIST) } });
    await carregada();
    const h = cartao("Histórico recente");
    expect(h.getAllByText("Sessão expirada").length).toBeGreaterThan(0);
    expect(h.getByText("2 eventos exibidos")).toBeTruthy();
    fireEvent.change(h.getByLabelText("Módulo"), { target: { value: "academico" } });
    await waitFor(() => expect(urls("/historico")).toContain(`${API}/historico?modulo=academico&limite=25`));
    fireEvent.change(h.getByLabelText("Quantidade de eventos por vez"), { target: { value: "200" } });
    await waitFor(() => expect(urls("/historico")).toContain(`${API}/historico?modulo=academico&limite=200`));
    fireEvent.change(h.getByLabelText("Módulo"), { target: { value: "inscricoes" } });
    expect(await h.findByText("Nenhum evento registrado.")).toBeTruthy();
  });

  it("histórico com erro mostra a mensagem", async () => {
    abrir({ rotas: { "GET /historico": () => json({ ok: false, error: "antes: data ISO 8601 em UTC (…Z)." }, 400) } });
    await screen.findByText("Válida");
    expect(await cartao("Histórico recente").findByText("antes: data ISO 8601 em UTC (…Z).")).toBeTruthy();
  });

  it("incidentes: abertos, avisos e erros", async () => {
    abrir({
      rotas: {
        "GET /incidentes": () => json({ ...INC, destinatarios_ausentes: ["fulano"], erro_api: "Alertas fora do ar." }),
      },
    });
    await carregada();
    const inc = cartao("Incidentes e avisos");
    expect(await inc.findByText("1 aberto")).toBeTruthy();
    expect(inc.getByText("2 de 3 leram")).toBeTruthy();
    expect(inc.getByText(/Geração de avisos ligada · destinatários: adm/)).toBeTruthy();
    expect(
      inc.getByText("Alertas fora do ar. Destinatário não encontrado no cadastro: fulano. Nenhum aviso vai para outros usuários."),
    ).toBeTruthy();
  });

  it("incidentes sem registro e sem leitura", async () => {
    abrir({ rotas: { "GET /incidentes": () => json({ ...INC, abertos: null, avisos: null }) } });
    await carregada();
    const inc = cartao("Incidentes e avisos");
    expect(await inc.findByText("Sem leitura")).toBeTruthy();
    expect(inc.getByText("Registro de avisos indisponível.")).toBeTruthy();
  });

  it("diagnóstico: só por clique, período na URL, baixa o arquivo", async () => {
    const criar = vi.fn(() => "blob:x");
    const revogar = vi.fn();
    Object.assign(URL, { createObjectURL: criar, revokeObjectURL: revogar });
    const clicar = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    abrir({
      rotas: {
        "GET /diagnostico": () =>
          new Response("{}", {
            status: 200,
            headers: { "Content-Type": "application/json", "Content-Disposition": 'attachment; filename="conexao-siaa-diagnostico-X.json"' },
          }),
      },
    });
    await carregada();
    expect(urls("/diagnostico")).toEqual([]);
    const dg = cartao("Diagnóstico");
    fireEvent.change(dg.getByLabelText("Período do diagnóstico"), { target: { value: "3d" } });
    fireEvent.click(dg.getByRole("button", { name: /Exportar diagnóstico/ }));
    await waitFor(() => expect(clicar).toHaveBeenCalled());
    expect(urls("/diagnostico")).toEqual([`${API}/diagnostico?periodo=3d`]);
    expect(criar).toHaveBeenCalled();
    expect((clicar.mock.instances[0] as unknown as HTMLAnchorElement).download).toBe("conexao-siaa-diagnostico-X.json");
  });

  it("diagnóstico com erro mostra a mensagem do servidor", async () => {
    abrir({ rotas: { "GET /diagnostico": () => json({ ok: false, error: "A session-api demorou demais para responder." }, 504) } });
    await carregada();
    const dg = cartao("Diagnóstico");
    fireEvent.click(dg.getByRole("button", { name: /Exportar diagnóstico/ }));
    expect(await dg.findByText("A session-api demorou demais para responder.")).toBeTruthy();
    expect(urls("/diagnostico")).toEqual([`${API}/diagnostico?periodo=24h`]);
  });
});

describe("Conexão SIAA: regras de formato (iguais às da antiga)", () => {
  it("duração", () => {
    expect(duracao(42)).toBe("42 s");
    expect(duracao(125)).toBe("2 min");
    expect(duracao(3725)).toBe("1 h 2 min");
    expect(duracao(90000)).toBe("1 d");
  });

  it("intervalo do worker e da agenda", () => {
    expect(intervaloTexto({ intervalo_modo: "aleatorio", intervalo_min_s: 300, intervalo_max_s: 480 }, null)).toBe("Aleatório: 5 a 8 min");
    expect(intervaloTexto(null, { intervalo_modo: "fixo", intervalo_s: 600 })).toBe("Fixo: 600 s");
    expect(intervaloTexto(null, { intervalo_modo: null, intervalo_s: null })).toBe("Fixo: padrão do serviço");
  });

  it("situação por módulo sem inventar falha (backend antigo)", () => {
    const antiga = execucao({ modulos_solicitados: null, resultado: null, estado: "falhou", modulos: { academico: { coleta: "ok", http: 200, publicacao: "ok", sessao_validada: true }, financeiro: { coleta: "falhou", http: 500, publicacao: null, sessao_validada: null } } });
    expect(rnSituacao(antiga, "academico")).toBe("ok");
    expect(rnSituacao(antiga, "financeiro")).toBeNull();
    expect(rnSituacao(execucao({ modulos_solicitados: ["academico"] }), "financeiro")).toBe("nao_solicitado");
    expect(rnSituacao(execucao({ estado: "em_execucao", modulos: {} }), "financeiro")).toBe("pendente");
    expect(rnParcialTexto(execucao())).toBe("Renovado: Acadêmico · não renovado: Financeiro");
  });
});

describe("Conexão SIAA: respostas fora do formato e clique duplo", () => {
  it("leitura com corpo que não é JSON mostra a mensagem da antiga", async () => {
    abrir({ rotas: { "GET /status": () => new Response("<html>oops</html>", { status: 200 }) } });
    expect(await screen.findByText("Resposta inesperada do painel.")).toBeTruthy();
  });

  it("erro sem JSON numa escrita mostra a mensagem da antiga", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({ rotas: { "POST /pausa-manual": () => new Response("<html>Bad Gateway</html>", { status: 502 }) } });
    await carregada();
    fireEvent.click(cartao("Pausa manual").getByRole("button", { name: "Ativar pausa manual" }));
    expect(await cartao("Pausa manual").findByText("Resposta inesperada do painel.")).toBeTruthy();
  });

  it("escrita com 200 e corpo que não é JSON mostra a mensagem da antiga", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    abrir({ rotas: { "PUT /renovacao/config": () => new Response("ok", { status: 200 }) } });
    await carregada();
    const rn = cartao("Renovação automática");
    fireEvent.click(rn.getByRole("button", { name: "Desativar renovação automática" }));
    expect(await rn.findByText("Resposta inesperada do painel.")).toBeTruthy();
  });

  it("diagnóstico com erro sem JSON mostra a mensagem da antiga", async () => {
    abrir({ rotas: { "GET /diagnostico": () => new Response("<html>", { status: 504 }) } });
    await carregada();
    const dg = cartao("Diagnóstico");
    fireEvent.click(dg.getByRole("button", { name: /Exportar diagnóstico/ }));
    expect(await dg.findByText("Resposta inesperada do painel.")).toBeTruthy();
  });

  it("clique duplo no Renovar agora durante o envio não gera segunda chamada", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(true);
    let soltar: (r: Response) => void = () => {};
    abrir({ rotas: { "POST /renovacao/solicitar": () => new Promise<Response>((ok) => (soltar = ok)) } });
    await carregada();
    const rn = cartao("Renovação automática");
    const botao = rn.getByRole("button", { name: "Renovar agora" });
    fireEvent.click(botao);
    fireEvent.click(botao);
    await waitFor(() => expect(escritas()).toHaveLength(1));
    fireEvent.click(rn.getByRole("button", { name: "Enviando…" }));
    expect(confirmar).toHaveBeenCalledTimes(1);
    expect(escritas()).toHaveLength(1);
    await act(async () => {
      soltar(json({ ok: true, execucao: {} }, 201));
    });
    expect(await rn.findByText("Renovação solicitada. O executor assume em instantes.")).toBeTruthy();
    expect(escritas()).toHaveLength(1);
  });
});
