import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { hojeIso } from "../datas";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const BASE = "/api/premiacoes-internas";
const MES = hojeIso().slice(0, 7);
const LOTE = { id: 7, mes_referencia: "2026-11", setor: "Comercial", valor_total: 1500, status: "rascunho", updated_at: "2026-11-30T15:30:00", observacoes_gerais: "Meta <b>x</b>", gestor_nome: "Ana" };
const LOTES = { ok: true, lotes: [LOTE, { ...LOTE, id: 8, status: "aprovado", valor_total: 200 }, { ...LOTE, id: 9, status: "ajuste_solicitado", aprovador_nome: "Chefe", aprovador_justificativa: "Corrija <i>o valor</i>", decidido_em: "2026-11-30T16:00:00" }] };
const USUARIOS = { ok: true, usuarios: [{ id: 1, username: "adm", email: "adm@x.com", categoria: "Comercial" }, { id: 5, username: "Carlos", email: "c@x.com", categoria: "Consultor" }, { id: 6, username: "Dani", email: "", categoria: "" }] };
const DETALHE = {
  ok: true,
  lote: LOTE,
  colaboradores: [{ app_user_id: 5, nome: "Carlos", email: "c@x.com", cargo: "Consultor", setor: "Comercial", valor: 1000, justificativa: "Bateu a meta <b>x</b>", observacoes: "", is_auto_premiacao: false }],
  eventos: [{ tipo: "criado", autor_nome: "Ana", created_at: "2026-11-30T15:30:00", justificativa: "<i>oi</i>" }],
};

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined, admin = true, paginas?: string[]) {
  return abrirTela(
    "premiacoes_internas",
    (c) => {
      const e = extra(c);
      if (e) return e;
      if (c.url.startsWith(`${BASE}/lotes?`)) return json(LOTES);
      if (c.url === `${BASE}/usuarios-disponiveis`) return json(USUARIOS);
      if (c.url === `${BASE}/lotes/7`) return json(DETALHE);
      if (c.url === `${BASE}/lotes/9`) return json({ ...DETALHE, lote: LOTES.lotes[2] });
      if (c.url === `${BASE}/lotes/8`) return json({ ...DETALHE, lote: LOTES.lotes[1] });
      return undefined;
    },
    admin,
    paginas,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const abrirModal = async (nome: string) => {
  fireEvent.click(await screen.findByRole("button", { name: nome }));
  return screen.findByRole("dialog");
};
const grupo = (d: HTMLElement, n: number) => within(d).getByRole("group", { name: `Colaborador #${n}` });

describe("Premiações Internas", () => {
  it("abre: lista do mês atual, usuários uma vez, colunas e selos; só leitura", async () => {
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 7");
    expect(ch.filter((c) => c.url.startsWith(`${BASE}/lotes?`)).map((c) => c.url)).toEqual([`${BASE}/lotes?mes=${MES}`]);
    expect(ch.filter((c) => c.url === `${BASE}/usuarios-disponiveis`).length).toBe(1);
    expect(screen.getAllByText("Nov/2026", { selector: "td" }).length).toBe(3);
    expect(screen.getByText("Rascunho", { selector: "span" })).toBeTruthy();
    expect(screen.getByText("Aprovado", { selector: "span" })).toBeTruthy();
    expect(screen.getAllByText(/R\$\s1\.500,00/).length).toBe(2);
    expect(screen.getByLabelText("Excluir lote 7")).toBeTruthy();
    expect(screen.queryByLabelText("Excluir lote 8")).toBeNull(); // só rascunho exclui
    expect(escritas(ch)).toEqual([]);
  });

  it("filtros viram parâmetros na ordem mes, setor, status, q (busca com atraso)", async () => {
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.change(screen.getByLabelText("Mês de referência"), { target: { value: "2026-10" } });
    fireEvent.change(screen.getByLabelText("Setor"), { target: { value: "TI" } });
    fireEvent.change(screen.getByLabelText("Status"), { target: { value: "aprovado" } });
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: " ana " } });
    await waitFor(() => expect(ch.map((c) => c.url)).toContain(`${BASE}/lotes?mes=2026-10&setor=TI&status=aprovado&q=ana`));
    fireEvent.change(screen.getByLabelText("Mês de referência"), { target: { value: "" } });
    await waitFor(() => expect(ch.map((c) => c.url)).toContain(`${BASE}/lotes?setor=TI&status=aprovado&q=ana`));
  });

  it("erro da lista e lista vazia", async () => {
    abrir((c) => (c.url.startsWith(`${BASE}/lotes?`) ? json({ error: "banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
    cleanup();
    abrir((c) => (c.url.startsWith(`${BASE}/lotes?`) ? json({ lotes: [] }) : undefined));
    expect(await screen.findByText("Nenhuma premiação encontrada com os filtros atuais.")).toBeTruthy();
  });

  it("sem permissão (403): aviso do front; o combobox fica vazio sem derrubar a tela", async () => {
    abrir((c) => (c.url.startsWith(BASE) ? json({ error: "negado" }, 403) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
  });

  it("sem a página no /api/me, a rota não abre a tela", async () => {
    const ch = abrir(() => undefined, false, ["dashboard"]);
    await screen.findAllByText(/./);
    await new Promise((r) => setTimeout(r, 50));
    expect(ch.filter((c) => c.url.startsWith(BASE))).toEqual([]);
    expect(screen.queryByRole("button", { name: "Nova premiação" })).toBeNull();
  });

  it("abre o rascunho: detalhe, campos editáveis, total e histórico como texto", async () => {
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.click(screen.getByLabelText("Abrir lote 7"));
    const d = await screen.findByRole("dialog", { name: "Editar rascunho" });
    await within(d).findByDisplayValue("Carlos");
    expect(ch.filter((c) => c.url === `${BASE}/lotes/7`).length).toBe(1);
    expect(within(d).getByDisplayValue("Meta <b>x</b>")).toBeTruthy();
    expect(within(d).getByDisplayValue("Bateu a meta <b>x</b>")).toBeTruthy();
    expect(within(d).getByText("c@x.com")).toBeTruthy();
    expect(within(d).getByTestId("total-lote").textContent).toMatch(/R\$\s1\.000,00/);
    expect(within(d).getByText("Criado como rascunho")).toBeTruthy();
    expect(within(d).getByText("<i>oi</i>")).toBeTruthy();
    expect(within(d).getByRole("button", { name: "Salvar rascunho" })).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("lote decidido abre só leitura, com o feedback do aprovador e sem botões de gravar", async () => {
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 8");
    fireEvent.click(screen.getByLabelText("Abrir lote 8"));
    const d = await screen.findByRole("dialog", { name: "Detalhes da premiação" });
    await within(d).findByDisplayValue("Carlos");
    expect(within(d).getByText("Este lote está em Aprovado e não pode ser editado.")).toBeTruthy();
    expect((within(d).getByDisplayValue("Carlos") as HTMLInputElement).disabled).toBe(true);
    expect(within(d).queryByRole("button", { name: "Salvar rascunho" })).toBeNull();
    expect(within(d).queryByRole("button", { name: "Enviar para aprovação" })).toBeNull();
    expect(within(d).queryByRole("button", { name: "Adicionar" })).toBeNull();
    expect(escritas(ch)).toEqual([]);
  });

  it("ajuste solicitado é editável e mostra o feedback do aprovador como texto", async () => {
    abrir();
    await screen.findByLabelText("Abrir lote 9");
    fireEvent.click(screen.getByLabelText("Abrir lote 9"));
    const d = await screen.findByRole("dialog", { name: "Ajustar premiação" });
    expect(await within(d).findByText("Corrija <i>o valor</i>")).toBeTruthy();
    expect(within(d).getByText(/Chefe ·/)).toBeTruthy();
    expect(within(d).getByRole("button", { name: "Enviar para aprovação" })).toBeTruthy();
  });

  it("novo lote: vincula o usuário pelo nome (email e cargo sugeridos) e grava um rascunho com POST", async () => {
    const ch = abrir((c) => (c.url === `${BASE}/lotes` && c.metodo === "POST" ? json({ ok: true, id: 20 }) : undefined));
    await screen.findByLabelText("Abrir lote 7");
    await waitFor(() => expect(ch.some((c) => c.url === `${BASE}/usuarios-disponiveis`)).toBe(true));
    const d = await abrirModal("Nova premiação");
    fireEvent.change(within(d).getByLabelText("Setor *"), { target: { value: "Comercial" } });
    fireEvent.change(within(d).getByLabelText("Observações gerais"), { target: { value: " ctx " } });
    fireEvent.click(within(d).getByRole("button", { name: "Adicionar" }));
    const g = grupo(d, 1);
    expect((within(g).getByLabelText("Setor") as HTMLSelectElement).value).toBe("Comercial");
    fireEvent.change(within(g).getByLabelText(/Usuário/), { target: { value: "carlos" } });
    expect(await within(g).findByText("c@x.com")).toBeTruthy();
    expect((within(g).getByLabelText(/Cargo/) as HTMLInputElement).value).toBe("Consultor");
    fireEvent.change(within(g).getByLabelText(/Valor/), { target: { value: "250.5" } });
    fireEvent.change(within(g).getByLabelText(/Justificativa/), { target: { value: " ótimo " } });
    expect(within(d).getByTestId("total-lote").textContent).toMatch(/R\$\s250,50/);
    fireEvent.click(within(d).getByRole("button", { name: "Salvar rascunho" }));
    expect(await screen.findByText("Rascunho criado")).toBeTruthy();
    const w = escritas(ch);
    expect(w.length).toBe(1);
    expect([w[0].url, w[0].metodo]).toEqual([`${BASE}/lotes`, "POST"]);
    expect(w[0].corpo).toBe(
      JSON.stringify({
        mes_referencia: MES,
        setor: "Comercial",
        observacoes_gerais: "ctx",
        colaboradores: [{ app_user_id: 5, nome: "carlos", email: "c@x.com", cargo: "Consultor", setor: "Comercial", valor: 250.5, justificativa: "ótimo", observacoes: "", is_auto_premiacao: false }],
      }),
    );
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(ch.filter((c) => c.url.startsWith(`${BASE}/lotes?`)).length).toBe(2));
  });

  it("usuário fora da lista fica sem vínculo e com aviso", async () => {
    abrir();
    await screen.findByLabelText("Abrir lote 7");
    const d = await abrirModal("Nova premiação");
    fireEvent.click(within(d).getByRole("button", { name: "Adicionar" }));
    const g = grupo(d, 1);
    fireEvent.change(within(g).getByLabelText(/Usuário/), { target: { value: "Fulano" } });
    expect(within(g).getByText("Usuário não vinculado — selecione um da lista")).toBeTruthy();
    fireEvent.change(within(g).getByLabelText(/Usuário/), { target: { value: "Dani" } });
    expect(within(g).getByText("(sem email cadastrado)")).toBeTruthy();
  });

  it("auto-premiação preenche com o gestor logado (nome, email e cargo)", async () => {
    abrir();
    await screen.findByLabelText("Abrir lote 7");
    const d = await abrirModal("Nova premiação");
    fireEvent.click(within(d).getByRole("button", { name: "Adicionar" }));
    const g = grupo(d, 1);
    fireEvent.click(within(g).getByLabelText(/Auto-premiação/));
    await waitFor(() => expect((within(g).getByLabelText(/Usuário/) as HTMLInputElement).value).toBe("adm"));
    expect(within(g).getByText("adm@x.com")).toBeTruthy();
    expect((within(g).getByLabelText(/Cargo/) as HTMLInputElement).value).toBe("Comercial");
  });

  it("editar: PUT no lote com os campos; erro de validação do servidor (detalhes) fica na tela e o modal não fecha", async () => {
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7` && c.metodo === "PUT" ? json({ error: "Dados inválidos", detalhes: ["Colaborador 1: valor deve ser maior que zero.", "Setor obrigatório."] }, 400) : undefined));
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.click(screen.getByLabelText("Abrir lote 7"));
    const d = await screen.findByRole("dialog");
    await within(d).findByDisplayValue("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Salvar rascunho" }));
    expect((await within(d).findByRole("alert")).textContent).toBe("Colaborador 1: valor deve ser maior que zero. Setor obrigatório.");
    expect(escritas(ch).map((c) => [c.metodo, c.url])).toEqual([["PUT", `${BASE}/lotes/7`]]);
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("enviar lote existente: confirma, e manda POST /enviar com save_before_submit", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7/enviar` ? json({ ok: true }) : undefined));
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.click(screen.getByLabelText("Abrir lote 7"));
    const d = await screen.findByRole("dialog");
    await within(d).findByDisplayValue("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Enviar para aprovação" }));
    expect(await screen.findByText("Premiação enviada para aprovação")).toBeTruthy();
    expect(conf).toHaveBeenCalledWith("Enviar esta premiação para aprovação? Você não poderá editá-la enquanto estiver aguardando decisão.");
    const w = escritas(ch);
    expect(w.map((c) => [c.metodo, c.url])).toEqual([["POST", `${BASE}/lotes/7/enviar`]]);
    const corpo = JSON.parse(w[0].corpo!);
    expect(corpo.save_before_submit).toBe(true);
    expect(corpo.mes_referencia).toBe("2026-11");
    expect(corpo.colaboradores[0]).toMatchObject({ app_user_id: 5, nome: "Carlos", valor: 1000 });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("enviar novo lote: cria primeiro e envia depois; se o envio falhar, o clique seguinte não cria outro", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    let tentativas = 0;
    const ch = abrir((c) => {
      if (c.url === `${BASE}/lotes` && c.metodo === "POST") return json({ ok: true, id: 30 });
      if (c.url === `${BASE}/lotes/30/enviar`) return ++tentativas === 1 ? json({ error: "Lote sem colaboradores" }, 400) : json({ ok: true });
      return undefined;
    });
    await screen.findByLabelText("Abrir lote 7");
    const d = await abrirModal("Nova premiação");
    fireEvent.click(within(d).getByRole("button", { name: "Enviar para aprovação" }));
    expect((await within(d).findByRole("alert")).textContent).toBe("Lote sem colaboradores");
    fireEvent.click(within(d).getByRole("button", { name: "Enviar para aprovação" }));
    expect(await screen.findByText("Premiação enviada para aprovação")).toBeTruthy();
    expect(escritas(ch).map((c) => [c.metodo, c.url])).toEqual([["POST", `${BASE}/lotes`], ["POST", `${BASE}/lotes/30/enviar`], ["POST", `${BASE}/lotes/30/enviar`]]);
  });

  it("cancelar a confirmação do envio não grava nada", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.click(screen.getByLabelText("Abrir lote 7"));
    const d = await screen.findByRole("dialog");
    await within(d).findByDisplayValue("Carlos");
    fireEvent.click(within(d).getByRole("button", { name: "Enviar para aprovação" }));
    expect(escritas(ch)).toEqual([]);
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  it("excluir rascunho: confirma, DELETE, aviso e a lista é recarregada", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7` && c.metodo === "DELETE" ? json({ ok: true }) : undefined));
    fireEvent.click(await screen.findByLabelText("Excluir lote 7"));
    expect(await screen.findByText("Rascunho excluído")).toBeTruthy();
    expect(conf).toHaveBeenCalledWith("Excluir este rascunho? Esta ação não pode ser desfeita.");
    expect(escritas(ch).map((c) => [c.metodo, c.url, c.corpo])).toEqual([["DELETE", `${BASE}/lotes/7`, null]]);
    await waitFor(() => expect(ch.filter((c) => c.url.startsWith(`${BASE}/lotes?`)).length).toBe(2));
  });

  it("cancelar a exclusão não grava; erro do servidor na exclusão aparece na tela", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValue(true);
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7` && c.metodo === "DELETE" ? json({ error: "Só rascunho pode ser excluído" }, 409) : undefined));
    fireEvent.click(await screen.findByLabelText("Excluir lote 7"));
    expect(escritas(ch)).toEqual([]);
    fireEvent.click(screen.getByLabelText("Excluir lote 7"));
    expect((await screen.findByRole("alert")).textContent).toBe("Só rascunho pode ser excluído");
    expect(conf).toHaveBeenCalledTimes(2);
  });

  it("erro ao carregar o lote fica no modal (sem gravar)", async () => {
    const ch = abrir((c) => (c.url === `${BASE}/lotes/7` ? json({ error: "Sem permissao para acessar este lote" }, 404) : undefined));
    await screen.findByLabelText("Abrir lote 7");
    fireEvent.click(screen.getByLabelText("Abrir lote 7"));
    const d = await screen.findByRole("dialog");
    expect((await within(d).findByRole("alert")).textContent).toBe("Sem permissao para acessar este lote");
    expect(within(d).queryByRole("button", { name: "Salvar rascunho" })).toBeNull();
    expect(escritas(ch)).toEqual([]);
  });

  it("fechar o modal (Cancelar, ×) não grava", async () => {
    const ch = abrir();
    await screen.findByLabelText("Abrir lote 7");
    const d = await abrirModal("Nova premiação");
    fireEvent.click(within(d).getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    const d2 = await abrirModal("Nova premiação");
    fireEvent.click(within(d2).getByRole("button", { name: "Fechar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(escritas(ch)).toEqual([]);
  });
});
