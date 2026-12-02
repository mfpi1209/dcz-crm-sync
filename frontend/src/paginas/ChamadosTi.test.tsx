import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamado, diasAtePrazo, podeAlterar, prazoBadge } from "./chamados-ti/base";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const URL_ABERTOS = "/api/solicitacoes_ti/chamados?status=abertos&limit=150";
const T1: Chamado = {
  id: 11, protocolo: "TI-0011", departamento: "TI", titulo: "Notebook não liga", solicitante: "Ana", setor: "Comercial",
  categoria: "Erros/Bugs", urgencia: "Alta", status: "Novo Ticket", created_at: "2026-11-20T13:00:00Z",
  responsavel_user_id: null, responsavel_nome: "", checklist: [],
};
const T2: Chamado = {
  id: 12, protocolo: "MKT-0012", departamento: "Marketing", titulo: "Banner vestibular", solicitante: "Bia", setor: "Marketing",
  categoria: "Imagem", urgencia: "Média", status: "A Fazer", created_at: "2026-11-21T13:00:00Z",
  responsavel_user_id: 2, responsavel_nome: "Carlos Dias", prazo_desejado: "2099-01-10",
  checklist: [{ id: "a", texto: "Primeira arte", feito: true }, { id: "b", texto: "Revisão", feito: false }],
};
const LISTA = {
  ok: true,
  items: [T1, T2],
  kpis: { "Novo Ticket": 1, "A Fazer": 1, Concluído: 5 },
  fila_departamentos: ["TI", "Marketing"],
  abertos_por_departamento: { TI: 3, Marketing: 4 },
  is_admin: true,
  user_id: 1,
  departamentos_exclusivos: ["Marketing"],
};
const DETALHE = {
  ok: true,
  ticket: { ...T1, descricao: "Linha 1\nLinha 2", observacoes: "obs antiga", link_demanda: "https://x.test/a", checklist: [{ id: "c1", texto: "Testar", feito: false }] },
  eventos: [{ id: 1, status_novo: "Novo Ticket", autor_nome: "Ana", nota: "aberto", created_at: "2026-11-20T13:00:00Z" }],
  can_manage: true,
  is_admin: true,
  can_assumir: true,
  can_liberar: false,
  sou_responsavel: false,
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  localStorage.clear();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, lista: unknown = LISTA, admin = true) {
  return abrirTela(
    "chamados_ti",
    (c) => {
      if (c.url === URL_ABERTOS) return json(lista);
      return resposta(c);
    },
    admin,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const chamadosGet = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/solicitacoes_ti/chamados?")).map((c) => c.url);

describe("Fila de chamados", () => {
  it("carrega os abertos com a rota e os parâmetros da antiga, uma vez", async () => {
    const ch = abrir();
    expect(await screen.findByText("Notebook não liga")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/solicitacoes_ti"))).toHaveLength(1);
    expect(chamadosGet(ch)).toEqual([URL_ABERTOS]);
    expect(document.querySelector('[data-kpi="Concluído"]')?.textContent).toBe("5");
    expect(document.querySelector('[data-kpi="Pausado"]')?.textContent).toBe("0");
    // sem busca, sem polling: nenhuma chamada nova depois da carga
    expect(screen.getByText("Livre")).toBeTruthy();
    expect(screen.getByText("Carlos Dias")).toBeTruthy();
  });

  it("filtros refazem a carga com a URL exata (status todos, prioridade, setor, tipo, fila, busca)", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/solicitacoes_ti/chamados?") ? json({ ...LISTA, items: [] }) : undefined));
    await screen.findByText("Notebook não liga");
    fireEvent.click(screen.getByRole("button", { name: "Todos" }));
    await waitFor(() => expect(chamadosGet(ch)).toContain("/api/solicitacoes_ti/chamados?status=todos&limit=150"));
    fireEvent.change(screen.getByLabelText("Prioridade"), { target: { value: "Alta" } });
    fireEvent.change(screen.getByLabelText("Setor"), { target: { value: "Comercial" } });
    fireEvent.click(screen.getByRole("button", { name: /^TI \(3\)$/ }));
    fireEvent.change(screen.getByLabelText("Tipo ou formato"), { target: { value: "Erros/Bugs" } });
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "  nobreak " } });
    await waitFor(() =>
      expect(chamadosGet(ch)).toContain(
        "/api/solicitacoes_ti/chamados?status=todos&urgencia=Alta&setor=Comercial&categoria=Erros%2FBugs&departamento=TI&q=nobreak&limit=150",
      ),
    );
    expect(await screen.findByText("Nenhum chamado neste filtro.")).toBeTruthy();
  });

  it("TI e Marketing: duas filas mostram as abas com a contagem; fila única esconde as abas e só oferece os tipos dela", async () => {
    abrir();
    await screen.findByText("Notebook não liga");
    expect(screen.getByRole("button", { name: "Todas as filas (7)" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Marketing (4)" })).toBeTruthy();
    cleanup();
    vi.restoreAllMocks();

    abrir(() => undefined, { ...LISTA, items: [T2], fila_departamentos: ["Marketing"], abertos_por_departamento: { Marketing: 4 }, is_admin: false });
    await screen.findByText("Banner vestibular");
    expect(screen.queryByRole("group", { name: "Fila" })).toBeNull();
    expect(screen.getByText("Fila de Marketing · altere o status conforme o andamento")).toBeTruthy();
    expect(screen.getByText("Quadro — Marketing")).toBeTruthy();
    const tipos = within(screen.getByLabelText("Tipo ou formato")).getAllByRole("option").map((o) => o.textContent);
    expect(tipos).toEqual(["Tipo / formato", "Imagem", "Vídeo", "UX / UI", "E-book", "Brinde"]);
  });

  it("mostra o erro do servidor na tela (sem permissão)", async () => {
    abrirTela("chamados_ti", (c) => (c.url.startsWith("/api/solicitacoes_ti/chamados?") ? json({ ok: false, message: "Sem permissão para a fila de chamados." }, 403) : undefined));
    expect((await screen.findByRole("alert")).textContent).toBe("Sem permissão para a fila de chamados.");
  });

  it("filtros de responsável e de prazo são do navegador: não chamam a API", async () => {
    const ch = abrir();
    await screen.findByText("Notebook não liga");
    fireEvent.click(screen.getByRole("button", { name: "Filtros" }));
    fireEvent.change(screen.getByLabelText("Responsável"), { target: { value: "Carlos Dias" } });
    expect(screen.queryByText("Notebook não liga")).toBeNull();
    expect(screen.getByText("Banner vestibular")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Responsável"), { target: { value: "__livre" } });
    expect(screen.getByText("Notebook não liga")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Prazo"), { target: { value: "atrasados" } });
    expect(await screen.findByText("Nenhum chamado neste filtro.")).toBeTruthy();
    expect(chamadosGet(ch)).toEqual([URL_ABERTOS]);
  });
});

describe("Kanban", () => {
  async function kanban(resposta?: (c: Chamada) => Response | undefined, lista?: unknown) {
    const ch = abrir(resposta, lista);
    await screen.findAllByText(/^(TI|MKT)-\d+$/);
    fireEvent.click(screen.getByRole("button", { name: "Kanban" }));
    return ch;
  }

  it("mostra as quatro fases abertas, o badge de prazo e lembra a visão", async () => {
    await kanban();
    for (const f of ["Novo Ticket", "A Fazer", "Em Produção", "Pausado"]) expect(screen.getByRole("region", { name: `Coluna ${f}` })).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Coluna Concluído" })).toBeNull();
    const cartao = document.querySelector('[data-chamado="12"]') as HTMLElement;
    expect(within(cartao).getByText("Revisão")).toBeTruthy();
    expect(within(cartao).getByText("50%")).toBeTruthy();
    expect(within(cartao).getByText("Carlos")).toBeTruthy();
    expect(localStorage.getItem("cti_view_v1")).toBe("kanban");
  });

  it("mudar a fase pelo seletor envia o mesmo corpo do arrastar e relê só a lista", async () => {
    const ch = await kanban((c) => (c.metodo === "PATCH" ? json({ ok: true, message: "Status atualizado." }) : undefined));
    const antes = chamadosGet(ch).length;
    fireEvent.change(screen.getByLabelText("Mudar fase de TI-0011"), { target: { value: "A Fazer" } });
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0]).toMatchObject({ url: "/api/solicitacoes_ti/chamados/11/status", metodo: "PATCH", corpo: '{"status":"A Fazer","nota":""}' });
    expect(await screen.findByText("Status atualizado.")).toBeTruthy();
    await waitFor(() => expect(chamadosGet(ch).length).toBe(antes + 1));
  });

  it("arrastar o cartão para outra coluna envia o PATCH; soltar na mesma coluna não envia", async () => {
    const ch = await kanban((c) => (c.metodo === "PATCH" ? json({ ok: true }) : undefined));
    const cartao = document.querySelector('[data-chamado="11"]') as HTMLElement;
    fireEvent.dragStart(cartao);
    fireEvent.drop(screen.getByRole("region", { name: "Coluna Novo Ticket" }));
    expect(escritas(ch)).toHaveLength(0);
    fireEvent.dragOver(screen.getByRole("region", { name: "Coluna Pausado" }));
    fireEvent.drop(screen.getByRole("region", { name: "Coluna Pausado" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0].corpo).toBe('{"status":"Pausado","nota":""}');
    expect(await screen.findByText("Status atualizado.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela e o cartão fica onde estava", async () => {
    const ch = await kanban((c) => (c.metodo === "PATCH" ? json({ ok: false, message: "Chamado é de Carlos — só o responsável altera o status." }, 403) : undefined));
    fireEvent.change(screen.getByLabelText("Mudar fase de TI-0011"), { target: { value: "Pausado" } });
    expect((await screen.findByRole("alert")).textContent).toBe("Chamado é de Carlos — só o responsável altera o status.");
    expect(escritas(ch)).toHaveLength(1);
    expect(within(screen.getByRole("region", { name: "Coluna Novo Ticket" })).getByText("Notebook não liga")).toBeTruthy();
  });

  it("regra de quem muda o status: na fila exclusiva só o responsável (admin sempre); chamado livre é de quem pegar", async () => {
    const t = (id: number, resp: number | null) => ({ ...T2, id, protocolo: `MKT-${id}`, titulo: `Chamado ${id}`, responsavel_user_id: resp, status: "A Fazer" });
    await kanban(undefined, {
      ...LISTA,
      items: [t(21, 1), t(22, 2), t(23, null), { ...T1, id: 24, protocolo: "TI-0024", titulo: "De TI", responsavel_user_id: 2 }],
      is_admin: false,
      user_id: 1,
    });
    expect(screen.getByLabelText("Mudar fase de MKT-21")).toBeTruthy(); // é meu
    expect(screen.queryByLabelText("Mudar fase de MKT-22")).toBeNull(); // é de outro
    expect(screen.getByLabelText("Mudar fase de MKT-23")).toBeTruthy(); // livre
    expect(screen.getByLabelText("Mudar fase de TI-0024")).toBeTruthy(); // fila não exclusiva
    expect(document.querySelector('[data-chamado="22"]')?.getAttribute("draggable")).toBe("false");
    expect(document.querySelector('[data-chamado="21"]')?.getAttribute("draggable")).toBe("true");
  });

  it("com um status só, avisa que não dá para arrastar entre colunas", async () => {
    await kanban((c) => (c.url.startsWith("/api/solicitacoes_ti/chamados?") ? json(LISTA) : undefined));
    fireEvent.click(screen.getByRole("button", { name: "Pausado" }));
    expect(await screen.findByText(/uma coluna só/)).toBeTruthy();
  });
});

describe("Janela do chamado", () => {
  function comDetalhe(extra: (c: Chamada) => Response | undefined = () => undefined, detalhe: unknown = DETALHE) {
    return abrir((c) => {
      if (c.url === "/api/solicitacoes_ti/chamados/11" && c.metodo === "GET") return json(detalhe);
      return extra(c);
    });
  }
  async function abrirJanela() {
    await screen.findByText("Notebook não liga");
    fireEvent.click(screen.getAllByRole("button", { name: "Abrir chamado TI-0011" })[0]);
    const j = await screen.findByRole("dialog", { name: "Chamado" });
    await within(j).findByText("Histórico");
    return j;
  }

  it("abre com os dados do servidor e o texto da descrição como texto puro", async () => {
    const ch = comDetalhe();
    const j = await abrirJanela();
    expect(within(j).getByText(/Linha 1/).textContent).toBe("Linha 1\nLinha 2");
    expect((within(j).getByLabelText("Link da demanda") as HTMLInputElement).value).toBe("https://x.test/a");
    expect(within(j).getByText("Responsável", { exact: false })).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/solicitacoes_ti/chamados/11")).toHaveLength(1);
    expect(escritas(ch)).toHaveLength(0);
  });

  it("salvar envia o quadro e depois o status, com os corpos da antiga, e relê o chamado e a lista", async () => {
    const ch = comDetalhe((c) => (c.metodo === "PATCH" ? json({ ok: true }) : undefined));
    const j = await abrirJanela();
    fireEvent.change(within(j).getByLabelText("Link da demanda"), { target: { value: " https://novo.test " } });
    fireEvent.change(within(j).getByLabelText("Observação"), { target: { value: " alinhado " } });
    fireEvent.click(within(j).getByLabelText("Testar"));
    fireEvent.change(within(j).getByLabelText("Nova etapa"), { target: { value: " Entregar " } });
    fireEvent.click(within(j).getByRole("button", { name: "Adicionar" }));
    fireEvent.change(within(j).getByLabelText("Status"), { target: { value: "Em Produção" } });
    const listas = chamadosGet(ch).length;
    fireEvent.click(within(j).getByRole("button", { name: "Salvar alterações" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(2));
    const [quadro, status] = escritas(ch);
    expect(quadro.url).toBe("/api/solicitacoes_ti/chamados/11/quadro");
    expect(quadro.metodo).toBe("PATCH");
    const corpo = JSON.parse(quadro.corpo as string);
    expect(Object.keys(corpo)).toEqual(["link_demanda", "observacoes", "checklist"]);
    expect(corpo.link_demanda).toBe("https://novo.test");
    expect(corpo.observacoes).toBe("alinhado");
    expect(corpo.checklist[0]).toEqual({ id: "c1", texto: "Testar", feito: true });
    expect(corpo.checklist[1]).toMatchObject({ texto: "Entregar", feito: false });
    expect(status.url).toBe("/api/solicitacoes_ti/chamados/11/status");
    expect(status.corpo).toBe('{"status":"Em Produção","nota":""}');
    expect(await screen.findByText("Alterações salvas.")).toBeTruthy();
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/solicitacoes_ti/chamados/11")).toHaveLength(2));
    await waitFor(() => expect(chamadosGet(ch).length).toBe(listas + 1));
  });

  it("sem mudar o status, só o quadro é enviado", async () => {
    const ch = comDetalhe((c) => (c.metodo === "PATCH" ? json({ ok: true }) : undefined));
    const j = await abrirJanela();
    fireEvent.click(within(j).getByRole("button", { name: "Salvar alterações" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0].url).toBe("/api/solicitacoes_ti/chamados/11/quadro");
  });

  it("erro ao salvar o quadro aparece na janela e o status não é enviado", async () => {
    const ch = comDetalhe((c) => (c.metodo === "PATCH" ? json({ ok: false, message: "Só quem opera este chamado altera o quadro." }, 403) : undefined));
    const j = await abrirJanela();
    fireEvent.change(within(j).getByLabelText("Status"), { target: { value: "Pausado" } });
    fireEvent.click(within(j).getByRole("button", { name: "Salvar alterações" }));
    expect((await within(j).findByRole("alert")).textContent).toBe("Só quem opera este chamado altera o quadro.");
    expect(escritas(ch)).toHaveLength(1);
  });

  it("quadro salvo mas status recusado: mostra o motivo e relê o chamado", async () => {
    const ch = comDetalhe((c) => {
      if (c.url.endsWith("/quadro")) return json({ ok: true });
      if (c.url.endsWith("/status")) return json({ ok: false, message: "Chamado é de Carlos — só o responsável altera o status." }, 403);
      return undefined;
    });
    const j = await abrirJanela();
    fireEvent.change(within(j).getByLabelText("Status"), { target: { value: "Pausado" } });
    fireEvent.click(within(j).getByRole("button", { name: "Salvar alterações" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Chamado é de Carlos — só o responsável altera o status.");
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/solicitacoes_ti/chamados/11")).toHaveLength(2));
    expect(screen.queryByText("Alterações salvas.")).toBeNull();
  });

  it("sem can_manage: campos desligados e sem Status nem Salvar", async () => {
    comDetalhe(undefined, { ...DETALHE, can_manage: false, can_assumir: false });
    const j = await abrirJanela();
    expect(within(j).queryByLabelText("Status")).toBeNull();
    expect(within(j).queryByRole("button", { name: "Salvar alterações" })).toBeNull();
    expect((within(j).getByLabelText("Link da demanda") as HTMLInputElement).disabled).toBe(true);
    expect(within(j).queryByRole("button", { name: "Puxar chamado" })).toBeNull();
  });

  it("Marketing mostra 'Informações obrigatórias' e o briefing", async () => {
    abrir((c) => (c.url === "/api/solicitacoes_ti/chamados/12" ? json({ ...DETALHE, ticket: { ...T2, descricao: "info", briefing: { assunto_tema: "Vestibular" } } }) : undefined));
    await screen.findByText("Banner vestibular");
    fireEvent.click(screen.getAllByRole("button", { name: "Abrir chamado MKT-0012" })[0]);
    const j = await screen.findByRole("dialog", { name: "Chamado" });
    await within(j).findByText("Histórico");
    expect(within(j).getByText("Informações obrigatórias")).toBeTruthy();
    expect(within(j).getByText("Vestibular")).toBeTruthy();
  });

  it("Puxar chamado envia o POST sem corpo, sem confirmar, e relê", async () => {
    const ch = comDetalhe((c) => (c.url.endsWith("/assumir") ? json({ ok: true, message: "Chamado atribuído a você." }) : undefined));
    const j = await abrirJanela();
    fireEvent.click(within(j).getByRole("button", { name: "Puxar chamado" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0]).toMatchObject({ url: "/api/solicitacoes_ti/chamados/11/assumir", metodo: "POST", corpo: null });
    expect(await screen.findByText("Chamado atribuído a você.")).toBeTruthy();
  });

  it("Puxar chamado recusado (outra pessoa puxou): fecha a janela, mostra o motivo e relê a fila", async () => {
    const ch = comDetalhe((c) => (c.url.endsWith("/assumir") ? json({ ok: false, message: "Chamado já foi puxado por Carlos." }, 409) : undefined));
    const j = await abrirJanela();
    const listas = chamadosGet(ch).length;
    fireEvent.click(within(j).getByRole("button", { name: "Puxar chamado" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Chamado já foi puxado por Carlos.");
    expect(screen.queryByRole("dialog", { name: "Chamado" })).toBeNull();
    await waitFor(() => expect(chamadosGet(ch).length).toBe(listas + 1));
  });

  it("Devolver à fila (eu) e Liberar (admin) mudam o rótulo", async () => {
    comDetalhe(undefined, { ...DETALHE, ticket: { ...DETALHE.ticket, responsavel_nome: "Adm" }, can_assumir: false, can_liberar: true, sou_responsavel: true });
    const j = await abrirJanela();
    expect(within(j).getByRole("button", { name: "Devolver à fila" })).toBeTruthy();
    expect(within(j).getByText("(você)", { exact: false })).toBeTruthy();
  });

  it("Excluir só aparece para admin; cancelar a confirmação não chama a API", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = comDetalhe((c) => (c.metodo === "DELETE" ? json({ ok: true, message: "Chamado excluído." }) : undefined));
    const j = await abrirJanela();
    fireEvent.click(within(j).getByRole("button", { name: "Excluir" }));
    expect(conf).toHaveBeenCalledWith("Excluir este chamado? Essa ação não volta.");
    expect(escritas(ch)).toHaveLength(0);
    conf.mockReturnValue(true);
    fireEvent.click(within(j).getByRole("button", { name: "Excluir" }));
    await waitFor(() => expect(escritas(ch)).toHaveLength(1));
    expect(escritas(ch)[0]).toMatchObject({ url: "/api/solicitacoes_ti/chamados/11", metodo: "DELETE", corpo: null });
    expect(await screen.findByText("Chamado excluído.")).toBeTruthy();
    expect(screen.queryByRole("dialog", { name: "Chamado" })).toBeNull();
  });

  it("sem admin, não há Excluir", async () => {
    comDetalhe(undefined, { ...DETALHE, is_admin: false });
    const j = await abrirJanela();
    expect(within(j).queryByRole("button", { name: "Excluir" })).toBeNull();
  });

  it("erro ao abrir aparece na janela; Cancelar não grava", async () => {
    const ch = comDetalhe(undefined, { ok: false });
    await screen.findByText("Notebook não liga");
    fireEvent.click(screen.getAllByRole("button", { name: "Abrir chamado TI-0011" })[0]);
    const j = await screen.findByRole("dialog", { name: "Chamado" });
    expect((await within(j).findByRole("alert")).textContent).toBe("Não foi possível abrir o chamado.");
    fireEvent.click(within(j).getByRole("button", { name: "Fechar" }));
    expect(escritas(ch)).toHaveLength(0);
  });

  it("Cancelar com edições não grava nada", async () => {
    const ch = comDetalhe();
    const j = await abrirJanela();
    fireEvent.change(within(j).getByLabelText("Observação"), { target: { value: "mudei" } });
    fireEvent.click(within(j).getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog", { name: "Chamado" })).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
  });
});

describe("regras puras", () => {
  const meta = { is_admin: false, user_id: 1, departamentos_exclusivos: ["Marketing"] };
  it("podeAlterar espelha o servidor", () => {
    expect(podeAlterar({ ...T2, responsavel_user_id: 2 }, meta)).toBe(false);
    expect(podeAlterar({ ...T2, responsavel_user_id: 1 }, meta)).toBe(true);
    expect(podeAlterar({ ...T2, responsavel_user_id: null }, meta)).toBe(true);
    expect(podeAlterar({ ...T2, responsavel_user_id: 2 }, { ...meta, is_admin: true })).toBe(true);
    expect(podeAlterar({ ...T1, responsavel_user_id: 2 }, meta)).toBe(true);
  });
  it("badge de prazo: atrasado, hoje, faltam dias, prazo e concluído", () => {
    const hoje = new Date(2026, 11, 2, 15, 0);
    const b = (prazo: string, status = "A Fazer") => prazoBadge({ prazo_desejado: prazo, status }, hoje);
    expect(b("2026-11-30")).toEqual({ tom: "bad", texto: "Atrasado há 2 dias" });
    expect(b("2026-12-01")).toEqual({ tom: "bad", texto: "Atrasado há 1 dia" });
    expect(b("2026-12-02")).toEqual({ tom: "warn", texto: "Entrega hoje" });
    expect(b("2026-12-03")).toEqual({ tom: "warn", texto: "Falta 1 dia" });
    expect(b("2026-12-05")).toEqual({ tom: "warn", texto: "Faltam 3 dias" });
    expect(b("2026-12-20")).toEqual({ tom: "neutral", texto: "Prazo 20/12" });
    expect(b("2026-11-01", "Concluído")).toEqual({ tom: "ok", texto: "Concluído" });
    expect(prazoBadge({ prazo_desejado: null, status: "A Fazer" }, hoje)).toBeNull();
    expect(diasAtePrazo({ prazo_desejado: "2026-12-09" }, hoje)).toBe(7);
  });
});
