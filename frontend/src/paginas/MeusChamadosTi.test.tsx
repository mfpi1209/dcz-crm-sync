import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { formatarData } from "./MeusChamadosTi";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const ITENS = [
  { id: 11, protocolo: "TI-0011", departamento: "TI", titulo: "Notebook não liga", status: "Em Produção", urgencia: "Alta", created_at: "2026-11-20T13:00:00Z" },
  { id: 12, protocolo: "MKT-0012", departamento: "Marketing", titulo: "Banner vestibular", status: "Novo Ticket", urgencia: "Média", created_at: "2026-11-21T13:00:00Z" },
];
const LISTA = { ok: true, items: ITENS, kpis: { "Novo Ticket": 1, "Em Produção": 2, Concluído: 5 } };
const URL_ABERTOS = "/api/solicitacoes_ti/meus?status=abertos&limit=80";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("meus_chamados_ti", (c) => {
    if (c.url === URL_ABERTOS) return json(LISTA);
    return resposta(c);
  });
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");

describe("Meus chamados", () => {
  it("carrega os abertos e mostra chamados e KPIs", async () => {
    const ch = abrir();
    expect(await screen.findByText("Notebook não liga")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/solicitacoes_ti")).map((c) => c.url)).toEqual([URL_ABERTOS]);
    expect(screen.getByText("MKT-0012")).toBeTruthy();
    expect(screen.getAllByText("Marketing").length).toBeGreaterThan(0);
    expect(screen.getByText(formatarData("2026-11-20T13:00:00Z"))).toBeTruthy();
    expect(document.querySelector('[data-kpi="Em Produção"]')?.textContent).toBe("2");
    expect(document.querySelector('[data-kpi="Pausado"]')?.textContent).toBe("0");
    expect(document.querySelector('[data-kpi="Concluído"]')?.textContent).toBe("5");
    expect(screen.getByText("Abrir novo chamado").getAttribute("href")).toBe("/app/solicitacoes_ti");
  });

  it("abas, departamento e busca refazem a carga com a URL exata", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/solicitacoes_ti/meus?") ? json({ items: [], kpis: {} }) : undefined));
    await screen.findByText("Notebook não liga");
    fireEvent.click(screen.getByRole("button", { name: "Todos" }));
    await waitFor(() => expect(ch.some((c) => c.url === "/api/solicitacoes_ti/meus?limit=80")).toBe(true));
    fireEvent.click(screen.getByRole("button", { name: "Concluídos" }));
    await waitFor(() => expect(ch.some((c) => c.url === "/api/solicitacoes_ti/meus?status=Conclu%C3%ADdo&limit=80")).toBe(true));
    fireEvent.change(screen.getByLabelText("Departamento"), { target: { value: "Marketing" } });
    await waitFor(() => expect(ch.some((c) => c.url === "/api/solicitacoes_ti/meus?status=Conclu%C3%ADdo&departamento=Marketing&limit=80")).toBe(true));
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "  banner " } });
    await waitFor(() =>
      expect(ch.some((c) => c.url === "/api/solicitacoes_ti/meus?status=Conclu%C3%ADdo&q=banner&departamento=Marketing&limit=80")).toBe(true),
    );
    expect(await screen.findByText("Nenhum chamado neste filtro.")).toBeTruthy();
  });

  it("erro do servidor na lista aparece na tela", async () => {
    abrirTela("meus_chamados_ti", (c) => (c.url.startsWith("/api/solicitacoes_ti/meus") ? json({ error: "banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });

  it("abre o detalhe de chamado de TI com o andamento", async () => {
    const ch = abrir((c) =>
      c.url === "/api/solicitacoes_ti/meus/11"
        ? json({
            ok: true,
            ticket: { ...ITENS[0], setor: "Financeiro", categoria: "Hardware", responsavel_nome: "", descricao: "Tela preta", observacoes: "Urgente", prazo_desejado: "2026-12-01" },
            eventos: [{ id: 1, status_novo: "Em Produção", autor_nome: "Téc", nota: "Peça pedida", created_at: "2026-11-21T13:00:00Z" }],
          })
        : undefined,
    );
    fireEvent.click(await screen.findByLabelText("Abrir chamado TI-0011"));
    const dlg = await screen.findByRole("dialog");
    expect(await within(dlg).findByText("Financeiro")).toBeTruthy();
    expect(ch.filter((c) => c.url === "/api/solicitacoes_ti/meus/11").map((c) => c.metodo)).toEqual(["GET"]);
    expect(within(dlg).getByText("Aguardando alguém assumir")).toBeTruthy();
    expect(within(dlg).getByText("Categoria")).toBeTruthy();
    expect(within(dlg).getByText("Descrição")).toBeTruthy();
    expect(within(dlg).getByText("Tela preta")).toBeTruthy();
    expect(within(dlg).getByText("Urgente")).toBeTruthy();
    expect(within(dlg).getByText("2026-12-01")).toBeTruthy();
    expect(within(dlg).getByText("Peça pedida")).toBeTruthy();
    expect(within(dlg).queryByText(/Briefing/)).toBeNull();
    fireEvent.click(within(dlg).getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toHaveLength(0);
  });

  it("chamado de Marketing mostra os rótulos e o briefing; Escape fecha", async () => {
    abrir((c) =>
      c.url === "/api/solicitacoes_ti/meus/12"
        ? json({
            ticket: { ...ITENS[1], setor: "Comercial", categoria: "Post", responsavel_nome: "Zé", descricao: "Texto", briefing: { publico_alvo: "Jovens", formatos: ["feed", "stories"], tem_telefone: false, vazio: "" } },
            eventos: [],
          })
        : undefined,
    );
    fireEvent.click(await screen.findByLabelText("Abrir chamado MKT-0012"));
    const dlg = await screen.findByRole("dialog");
    expect(await within(dlg).findByText("Formato da peça")).toBeTruthy();
    expect(within(dlg).getByText("Informações obrigatórias")).toBeTruthy();
    expect(within(dlg).getByText("Briefing · Post")).toBeTruthy();
    expect(within(dlg).getByText("Feed (1:1 / 4:5), Stories (9:16)")).toBeTruthy();
    expect(within(dlg).getByText("Não")).toBeTruthy();
    expect(within(dlg).getByText("Sem histórico ainda.")).toBeTruthy();
    fireEvent.keyDown(document, { key: "Escape" });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  it("erro do servidor ao abrir o chamado (sem permissão) aparece no diálogo", async () => {
    abrir((c) => (c.url === "/api/solicitacoes_ti/meus/11" ? json({ ok: false, message: "Sem permissão." }, 403) : undefined));
    fireEvent.click(await screen.findByLabelText("Abrir chamado TI-0011"));
    const dlg = await screen.findByRole("dialog");
    expect((await within(dlg).findByRole("alert")).textContent).toContain("Você não tem permissão");
  });

  it("chamado não encontrado mostra a mensagem do servidor", async () => {
    abrir((c) => (c.url === "/api/solicitacoes_ti/meus/11" ? json({ ok: false, message: "Chamado não encontrado." }, 404) : undefined));
    fireEvent.click(await screen.findByLabelText("Abrir chamado TI-0011"));
    expect((await within(await screen.findByRole("dialog")).findByRole("alert")).textContent).toContain("Chamado não encontrado.");
  });

  it("não grava nada e a rota só abre para quem tem a página", async () => {
    const ch = abrir();
    await screen.findByText("Notebook não liga");
    expect(escritas(ch)).toHaveLength(0);
    cleanup();
    vi.restoreAllMocks();
    const ch2 = abrirTela("meus_chamados_ti", () => json(LISTA), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(screen.queryByText("Notebook não liga")).toBeNull();
    expect(ch2.some((c) => c.url.startsWith("/api/solicitacoes_ti"))).toBe(false);
  });
});
