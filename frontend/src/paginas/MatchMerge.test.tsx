import { act, cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { navegador } from "../api";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const INFO = {
  candidatos: [{ name: "cand_polo1.xlsx", size: 20480, nivel: "grad" }],
  matriculados: [],
};
const CORTE = { ok: true, hoje: "2026-12-02", dia_semana: "quarta", data_corte: "2026-12-01", regra: "D-1", override_ativo: false };
const ACOES = [
  { acao: "NOVO", nome: "Ana <b>X</b>", cpf: "111", curso_siaa: "Adm", polo: "Centro", situacao_siaa: "Matriculado", situacao_bwipo: "Aprovado", data_inscr: "01/12/2026", lead_fase: "Aceite", match_tipo: "CPF", lead_id: 555 },
  { acao: "UNIFICAR", nome: "Bia", cpf: "222", dup_lead_ids: [10, 20] },
  { acao: "UNIFICAR", nome: "Caio", cpf: "333", dup_lead_ids: [30, 40] },
];
const PREVIA = {
  stats: { inscritos: 1234, matriculados: 56, match: { com_match: 40, lead_fechado: 7, sem_match: 9 } },
  acoes_total: 3,
  acoes_por_tipo: { NOVO: 1, ATUALIZAR: 2, MATRICULADO: 3, MOVER_PERDIDO: 4, RESTAURAR: 5, UNIFICAR: 2 },
  acoes: ACOES,
  page: 1,
  pages: 3,
};

/** Código da tela (sem o teste): nada de Kommo nele. */
const FONTES = import.meta.glob(["./MatchMerge.tsx", "./match-merge/base.ts", "./match-merge/Previa.tsx"], {
  query: "?raw",
  import: "default",
  eager: true,
}) as Record<string, string>;

interface Estado {
  status: { running: boolean; has_result: boolean };
  previa: Record<string, unknown>;
  corte: Record<string, unknown>;
}
let estado: Estado;

beforeEach(() => {
  estado = { status: { running: false, has_result: false }, previa: PREVIA, corte: CORTE };
  try {
    localStorage.clear();
  } catch {
    /* sem armazenamento */
  }
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("match_merge", (c) => {
    const r = resposta(c);
    if (r) return r;
    if (c.url === "/api/match-merge/upload-info") return json(INFO);
    if (c.url === "/api/match-merge/status") return json(estado.status);
    if (c.url === "/api/match-merge/data-corte") return json(estado.corte);
    if (c.url.startsWith("/api/match-merge/logs")) return json({ lines: [], total: 0 });
    if (c.url.startsWith("/api/match-merge/preview?")) return json(estado.previa);
    return undefined;
  });
}
const mm = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/match-merge"));
const gravacoes = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const sel = (nome: string) => screen.getByLabelText(nome) as HTMLSelectElement;
const botao = (nome: string) => screen.getByRole("button", { name: nome }) as HTMLButtonElement;
const arquivo = (nome: string) => new File(["x"], nome);
const escolher = (rotulo: string, ...fs: File[]) => fireEvent.change(screen.getByLabelText(rotulo), { target: { files: fs } });

/** Abre a tela já com um resultado pronto no servidor (a prévia aparece). */
async function abrirComResultado(resposta?: (c: Chamada) => Response | undefined) {
  estado.status = { running: false, has_result: true };
  const ch = abrir(resposta);
  await screen.findByText("Prévia de ações", { exact: false, selector: "h3" });
  return ch;
}

describe("Match & Merge — leitura", () => {
  it("ao abrir faz só upload-info, status e data-corte; mostra o corte e os arquivos", async () => {
    const ch = abrir();
    expect(await screen.findByText("cand_polo1.xlsx")).toBeTruthy();
    expect(await screen.findByText("Hoje: 02/12/2026 (quarta) · Corte: 01/12/2026 — D-1")).toBeTruthy();
    expect(screen.getByText("Nenhum arquivo")).toBeTruthy();
    expect(screen.getByText("20KB")).toBeTruthy();
    expect(mm(ch).map((c) => `${c.metodo} ${c.url}`).sort()).toEqual(
      ["GET /api/match-merge/data-corte", "GET /api/match-merge/status", "GET /api/match-merge/upload-info"].sort(),
    );
    // Destino único: não há seletor de destino.
    expect(screen.queryByLabelText("Destino")).toBeNull();
    expect(screen.getByText("Bwipo (comercialcruzeiro)")).toBeTruthy();
  });

  it("com resultado pronto lê a prévia (page=1, per_page=100) e mostra números, tabela e links", async () => {
    const ch = await abrirComResultado();
    expect(mm(ch).map((c) => c.url)).toContain("/api/match-merge/preview?page=1&per_page=100&filtro=");
    const rotulo = (t: string) => screen.getByText(t, { selector: "p.rotulo" }).parentElement!.textContent;
    expect(rotulo("Inscritos")).toBe("Inscritos1.234");
    expect(rotulo("Matriculados")).toBe("Matriculados56");
    expect(rotulo("Match Bwipo")).toBe("Match Bwipo40");
    expect(rotulo("Sem match")).toBe("Sem match9");
    expect(rotulo("Ações")).toBe("Ações3");
    expect(rotulo("Novos (criar)")).toBe("Novos (criar)1");
    expect(rotulo("Atualizar")).toBe("Atualizar2");
    expect(rotulo("Mover perdido")).toBe("Mover perdido4");
    expect(rotulo("Restaurar")).toBe("Restaurar5");
    expect(rotulo("Já existe (fechado)")).toBe("Já existe (fechado)7");
    expect(screen.getByText("Página 1/3 (3 ações)")).toBeTruthy();
    // Nome com HTML é texto.
    expect(screen.getByText("Ana <b>X</b>")).toBeTruthy();
    expect(document.querySelector("table b")).toBeNull();
    const link = screen.getByRole("link", { name: "555" }) as HTMLAnchorElement;
    expect(link.href).toBe("https://comercialcruzeiro.bwipo.com/pipeline?deal=555");
    expect(link.target).toBe("_blank");
    expect(link.rel).toContain("noopener");
    expect(screen.getByText("Sit. Bwipo")).toBeTruthy();
    expect(screen.getByText("Aprovado", { selector: "td" })).toBeTruthy();
    // Nenhuma palavra "Kommo" na tela.
    expect(document.body.textContent).not.toMatch(/kommo/i);
    expect(document.body.innerHTML).not.toMatch(/kommo/i);
  });

  it("UNIFICAR: só aviso de duplicidade com os ids; sem Auto/Manual e sem ação de unificar", async () => {
    const ch = await abrirComResultado();
    const hrefs = ["10", "20", "30", "40"].map((id) => (screen.getByRole("link", { name: id }) as HTMLAnchorElement).href);
    expect(hrefs[0]).toBe("https://comercialcruzeiro.bwipo.com/pipeline?deal=10");
    expect(screen.queryByText("Manual")).toBeNull();
    expect(screen.queryByText(/^Auto:/)).toBeNull();
    expect(screen.queryByRole("button", { name: /unificar/i })).toBeNull();
    expect(ch.some((c) => c.url.includes("unif") || c.url.includes("kommo"))).toBe(false);
  });

  it("falha ao ler a prévia aparece na tela", async () => {
    estado.status = { running: false, has_result: true };
    abrir((c) => (c.url.startsWith("/api/match-merge/preview?") ? json({ error: "Nenhum resultado. Execute o pipeline primeiro." }, 400) : undefined));
    expect((await screen.findAllByText("Nenhum resultado. Execute o pipeline primeiro.", { selector: "[role=alert]" })).length).toBe(1);
  });

  it("destino único: confirmação com Bwipo, sem seletor e sem guardar destino no navegador", async () => {
    const lido = vi.spyOn(Storage.prototype, "getItem");
    const gravado = vi.spyOn(Storage.prototype, "setItem");
    const ch = await abrirComResultado();
    expect(screen.getByText("3. Executar atualizações no Bwipo")).toBeTruthy();
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(botao("Executar"));
    expect(conf).toHaveBeenCalledWith("Executar atualizações no Bwipo?");
    expect(gravacoes(ch)).toEqual([]);
    expect(lido.mock.calls.some(([k]) => k === "mm_crm_dest_v1")).toBe(false);
    expect(gravado.mock.calls.some(([k]) => k === "mm_crm_dest_v1")).toBe(false);
  });

  it("um destino antigo guardado no navegador não muda nada (sempre Bwipo)", async () => {
    localStorage.setItem("mm_crm_dest_v1", "kommo");
    const ch = abrir((c) => (c.url === "/api/match-merge/process" ? json({ ok: true }) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.click(botao("Processar"));
    await waitFor(() => expect(gravacoes(ch)).toHaveLength(1));
    expect(gravacoes(ch)[0].corpo).toBe(JSON.stringify({ nivel: "grad" }));
    expect(screen.queryByLabelText("Destino")).toBeNull();
  });

  it("o código da tela não cita Kommo (texto, links, chaves)", () => {
    const nomes = Object.keys(FONTES);
    expect(nomes).toHaveLength(3);
    for (const n of nomes) expect(FONTES[n].toLowerCase().includes("kommo")).toBe(false);
  });
});

describe("Match & Merge — upload", () => {
  it("POST /api/match-merge/upload: multipart files (um por arquivo), tipo e nivel, nessa ordem; relê a lista", async () => {
    const ch = abrir((c) => (c.url === "/api/match-merge/upload" ? json({ ok: true, saved: 2 }) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.change(sel("Nível"), { target: { value: "pos" } });
    escolher("Arquivos Candidatos inscritos por polo", arquivo("a.xlsx"), arquivo("b.xlsm"));
    expect(await screen.findAllByText("2 arquivo(s) enviado(s)")).toBeTruthy();
    const w = gravacoes(ch);
    expect(w).toHaveLength(1);
    expect([w[0].url, w[0].metodo, w[0].corpo]).toEqual(["/api/match-merge/upload", "POST", null]);
    const f = w[0].formulario!;
    expect(Array.from(f.keys())).toEqual(["files", "files", "tipo", "nivel"]);
    expect((f.getAll("files") as File[]).map((x) => x.name)).toEqual(["a.xlsx", "b.xlsm"]);
    expect(f.get("tipo")).toBe("candidatos");
    expect(f.get("nivel")).toBe("pos");
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/match-merge/upload-info")).toHaveLength(2));
  });

  it("matriculados e nível padrão grad", async () => {
    const ch = abrir((c) => (c.url === "/api/match-merge/upload" ? json({ ok: true, saved: 1 }) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    escolher("Arquivos Matriculados por polo", arquivo("m.xlsx"));
    await screen.findAllByText("1 arquivo(s) enviado(s)");
    const f = gravacoes(ch)[0].formulario!;
    expect([f.get("tipo"), f.get("nivel")]).toEqual(["matriculados", "grad"]);
  });

  it("soltar arquivos na área envia sem filtrar a extensão (o servidor filtra)", async () => {
    const ch = abrir((c) => (c.url === "/api/match-merge/upload" ? json({ ok: true, saved: 0 }) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.drop(screen.getByRole("button", { name: "Escolher arquivos: Matriculados por polo" }), { dataTransfer: { files: [arquivo("lixo.txt")] } });
    await screen.findAllByText("0 arquivo(s) enviado(s)");
    expect((gravacoes(ch)[0].formulario!.getAll("files") as File[]).map((x) => x.name)).toEqual(["lixo.txt"]);
  });

  it("sem arquivos escolhidos não envia nada", async () => {
    const ch = abrir();
    await screen.findByText("cand_polo1.xlsx");
    escolher("Arquivos Matriculados por polo");
    expect(gravacoes(ch)).toEqual([]);
  });

  it("erro do servidor aparece na barra e a lista é relida; falha de rede mostra 'Erro no upload'", async () => {
    const ch = abrir((c) => (c.url === "/api/match-merge/upload" ? json({ error: "Nenhum arquivo enviado" }, 400) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    escolher("Arquivos Candidatos inscritos por polo", arquivo("a.xlsx"));
    expect((await screen.findByText("Nenhum arquivo enviado", { selector: "[role=alert]" })).textContent).toBe("Nenhum arquivo enviado");
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/match-merge/upload-info")).toHaveLength(2));
  });

  it("não envia duas vezes enquanto o primeiro envio não termina", async () => {
    let soltar: (r: Response) => void = () => {};
    const ch = abrir((c) => {
      if (c.url !== "/api/match-merge/upload") return undefined;
      return new Promise<Response>((ok) => (soltar = ok)) as unknown as Response;
    });
    await screen.findByText("cand_polo1.xlsx");
    escolher("Arquivos Candidatos inscritos por polo", arquivo("a.xlsx"));
    await waitFor(() => expect(gravacoes(ch)).toHaveLength(1));
    escolher("Arquivos Candidatos inscritos por polo", arquivo("b.xlsx"));
    await act(async () => {});
    expect(gravacoes(ch)).toHaveLength(1);
    await act(async () => soltar(json({ ok: true, saved: 1 })));
    await screen.findAllByText("1 arquivo(s) enviado(s)");
  });

  it("a barra de envio some 3 s depois da resposta", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    abrir((c) => (c.url === "/api/match-merge/upload" ? json({ ok: true, saved: 1 }) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    escolher("Arquivos Candidatos inscritos por polo", arquivo("a.xlsx"));
    await waitFor(() => expect(screen.getByTestId("barra-candidatos")).toBeTruthy());
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3100);
    });
    expect(screen.queryByTestId("barra-candidatos")).toBeNull();
  });
});

describe("Match & Merge — limpar", () => {
  it("cancelar a confirmação não chama a API; confirmar faz POST sem corpo e limpa a tela", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false).mockReturnValueOnce(true);
    const ch = await abrirComResultado((c) => (c.url === "/api/match-merge/clear-uploads" ? json({ ok: true }) : undefined));
    fireEvent.click(botao("Limpar"));
    expect(conf).toHaveBeenLastCalledWith("Limpar todos os uploads e resultados?");
    expect(gravacoes(ch)).toEqual([]);
    expect(screen.getByText("Prévia de ações", { exact: false, selector: "h3" })).toBeTruthy();
    fireEvent.click(botao("Limpar"));
    await waitFor(() => expect(screen.queryByText("Prévia de ações", { exact: false, selector: "h3" })).toBeNull());
    expect(gravacoes(ch)).toEqual([{ url: "/api/match-merge/clear-uploads", metodo: "POST", corpo: null }]);
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/match-merge/upload-info")).toHaveLength(2));
  });

  it("erro ao limpar aparece na tela e mantém o resultado", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    await abrirComResultado((c) => (c.url === "/api/match-merge/clear-uploads" ? json({ error: "Acesso negado" }, 500) : undefined));
    fireEvent.click(botao("Limpar"));
    expect(await screen.findByText("Acesso negado", { selector: "[role=alert]" })).toBeTruthy();
    expect(screen.getByText("Prévia de ações", { exact: false, selector: "h3" })).toBeTruthy();
  });
});

describe("Match & Merge — processar", () => {
  it("POST process {nivel} sem confirmação; lê logs e status a cada 1,5 s e para ao concluir; depois lê a prévia", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let n = 0;
    let rodando = true;
    let iniciado = false;
    const conf = vi.spyOn(window, "confirm");
    const ch = abrir((c) => {
      if (c.url === "/api/match-merge/process") {
        iniciado = true;
        return json({ ok: true });
      }
      if (c.url.startsWith("/api/match-merge/logs")) {
        n += 1;
        return json(n === 1 ? { lines: ["10:00:01 lendo <b>x</b>", "10:00:02 cruzando"], total: 2 } : { lines: [], total: 2 });
      }
      if (c.url === "/api/match-merge/status") return json({ running: iniciado && rodando, has_result: iniciado && !rodando });
      return undefined;
    });
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.change(sel("Nível"), { target: { value: "pos" } });
    fireEvent.click(botao("Processar"));
    expect(botao("Processar").disabled).toBe(true);
    await screen.findByText("Pipeline em execução...");
    expect(conf).not.toHaveBeenCalled();
    const post = gravacoes(ch);
    expect(post).toHaveLength(1);
    expect([post[0].url, post[0].metodo, post[0].corpo]).toEqual(["/api/match-merge/process", "POST", JSON.stringify({ nivel: "pos" })]);
    const lidos = () => ch.filter((c) => c.url.startsWith("/api/match-merge/logs")).map((c) => c.url);
    expect(lidos()).toEqual([]);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(lidos()).toEqual(["/api/match-merge/logs?since=0"]);
    expect(screen.getByTestId("log").textContent).toBe("10:00:01 lendo <b>x</b>\n10:00:02 cruzando\n");
    expect(botao("Processar").disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(lidos()).toEqual(["/api/match-merge/logs?since=0", "/api/match-merge/logs?since=2"]);
    expect(ch.filter((c) => c.url === "/api/match-merge/status")).toHaveLength(3); // abertura + 2 leituras
    rodando = false;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect(await screen.findByText("Concluído!")).toBeTruthy();
    expect(botao("Processar").disabled).toBe(false);
    await screen.findByText("Prévia de ações", { exact: false, selector: "h3" });
    const antes = ch.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(ch.length).toBe(antes);
    expect(gravacoes(ch)).toHaveLength(1);
  });

  it("pipeline que termina sem resultado mostra 'Erro no pipeline.'", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    abrir((c) => {
      if (c.url === "/api/match-merge/process") return json({ ok: true });
      if (c.url === "/api/match-merge/status") return json({ running: false, has_result: false });
      return undefined;
    });
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.click(botao("Processar"));
    await screen.findByText("Pipeline em execução...");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    expect((await screen.findByText("Erro no pipeline.")).getAttribute("role")).toBe("alert");
    expect(botao("Processar").disabled).toBe(false);
  });

  it("resposta de erro (ex.: 400 sem arquivos) aparece na tela, libera o botão e não começa a ler", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const ch = abrir((c) => (c.url === "/api/match-merge/process" ? json({ error: "Nenhum arquivo uploaded. Faça upload primeiro." }, 400) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.click(botao("Processar"));
    expect(await screen.findByText("Nenhum arquivo uploaded. Faça upload primeiro.", { selector: "[role=alert]" })).toBeTruthy();
    expect(botao("Processar").disabled).toBe(false);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(ch.filter((c) => c.url.startsWith("/api/match-merge/logs"))).toEqual([]);
  });

  it("não envia duas vezes (botão travado enquanto o POST não responde)", async () => {
    let soltar: (r: Response) => void = () => {};
    const ch = abrir((c) => (c.url === "/api/match-merge/process" ? (new Promise<Response>((ok) => (soltar = ok)) as unknown as Response) : undefined));
    await screen.findByText("cand_polo1.xlsx");
    fireEvent.click(botao("Processar"));
    fireEvent.click(botao("Processar"));
    await act(async () => {});
    expect(gravacoes(ch)).toHaveLength(1);
    expect(screen.getByText("Iniciando...")).toBeTruthy();
    await act(async () => soltar(json({ ok: true })));
  });

  it("se o pipeline já roda ao abrir: botão travado e leitura do andamento; sair da tela para de ler", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    estado.status = { running: true, has_result: false };
    const ch = abrir();
    await screen.findByText("Pipeline em execução...");
    expect(botao("Processar").disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1500);
    });
    const logs = () => ch.filter((c) => c.url.startsWith("/api/match-merge/logs")).length;
    expect(logs()).toBe(1);
    cleanup();
    const total = ch.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(ch.length).toBe(total);
  });

});

describe("Match & Merge — prévia, página e exportação", () => {
  it("Próximo e Anterior mudam só a página; Anterior na página 1 não chama; filtro mantém a página", async () => {
    const ch = await abrirComResultado();
    const previas = () => ch.filter((c) => c.url.startsWith("/api/match-merge/preview?")).map((c) => c.url);
    fireEvent.click(botao("Anterior"));
    await act(async () => {});
    expect(previas()).toHaveLength(1);
    fireEvent.click(botao("Próximo"));
    await waitFor(() => expect(previas()).toHaveLength(2));
    expect(previas()[1]).toBe("/api/match-merge/preview?page=2&per_page=100&filtro=");
    fireEvent.change(sel("Filtrar prévia"), { target: { value: "NOVO" } });
    await waitFor(() => expect(previas()).toHaveLength(3));
    expect(previas()[2]).toBe("/api/match-merge/preview?page=2&per_page=100&filtro=NOVO");
    fireEvent.click(botao("Anterior"));
    await waitFor(() => expect(previas()).toHaveLength(4));
    expect(previas()[3]).toBe("/api/match-merge/preview?page=1&per_page=100&filtro=NOVO");
    expect(gravacoes(ch)).toEqual([]);
  });

  it("Exportar CSV navega para o endereço com o filtro da prévia e não chama a API", async () => {
    const ir = vi.spyOn(navegador, "irPara").mockImplementation(() => {});
    const ch = await abrirComResultado();
    fireEvent.change(sel("Filtrar prévia"), { target: { value: "ATUALIZAR" } });
    await waitFor(() => expect(ch.filter((c) => c.url.startsWith("/api/match-merge/preview?")).length).toBe(2));
    const antes = ch.length;
    fireEvent.click(botao("Exportar CSV"));
    expect(ir).toHaveBeenCalledWith("/api/match-merge/preview/export?filtro=ATUALIZAR");
    expect(ch.length).toBe(antes);
  });

  it("prévia sem ações mostra 'Nenhuma ação'", async () => {
    estado.previa = { ...PREVIA, acoes: [], acoes_total: 0 };
    await abrirComResultado();
    expect(screen.getByText("Nenhuma ação")).toBeTruthy();
  });
});

describe("Match & Merge — executar (grava no Bwipo)", () => {
  it("pré-requisito: sem prévia carregada não há botão Executar nem Exportar", async () => {
    const ch = abrir();
    await screen.findByText("cand_polo1.xlsx");
    expect(screen.queryByRole("button", { name: "Executar" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Exportar CSV" })).toBeNull();
    expect(gravacoes(ch)).toEqual([]);
  });

  it("cancelar a confirmação não chama a API", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = await abrirComResultado();
    fireEvent.change(sel("Ações a executar"), { target: { value: "NOVO" } });
    fireEvent.change(screen.getByLabelText("Limite"), { target: { value: "5" } });
    fireEvent.click(botao("Executar"));
    expect(conf).toHaveBeenCalledWith("Executar atualizações no Bwipo (NOVO) — limite 5?");
    expect(gravacoes(ch)).toEqual([]);
    expect(botao("Executar").disabled).toBe(false);
    expect(screen.queryByText("Iniciando...")).toBeNull();
  });

  it("confirmar: POST execute {filtro, limit}; lê exec-status já e a cada 1 s; para ao terminar; resultado na tela", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.spyOn(window, "confirm").mockReturnValue(true);
    let n = 0;
    const ch = await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 5 });
      if (c.url.startsWith("/api/match-merge/exec-status")) {
        n += 1;
        if (n === 1) return json({ running: true, result: null, lines: ["10:01:00 Executando no Bwipo"], total: 1 });
        if (n === 2) return json({ running: true, result: null, lines: ["10:01:05 [1/5] Ana <i>ok</i>"], total: 2 });
        return json({ running: false, result: { ok: 4, erro: 1, skip: 0 }, lines: [], total: 2 });
      }
      return undefined;
    });
    fireEvent.change(sel("Ações a executar"), { target: { value: "NOVO" } });
    fireEvent.change(screen.getByLabelText("Limite"), { target: { value: "5" } });
    fireEvent.click(botao("Executar"));
    expect(botao("Executar").disabled).toBe(true);
    await waitFor(() => expect(gravacoes(ch)).toHaveLength(1));
    expect([gravacoes(ch)[0].url, gravacoes(ch)[0].metodo, gravacoes(ch)[0].corpo]).toEqual([
      "/api/match-merge/execute",
      "POST",
      JSON.stringify({ filtro: "NOVO", limit: 5 }),
    ]);
    const lidos = () => ch.filter((c) => c.url.startsWith("/api/match-merge/exec-status")).map((c) => c.url);
    await waitFor(() => expect(lidos()).toEqual(["/api/match-merge/exec-status?since=0"]));
    expect(await screen.findByText("Executando no Bwipo", { selector: "[role=status]" })).toBeTruthy();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    expect(lidos()).toEqual(["/api/match-merge/exec-status?since=0", "/api/match-merge/exec-status?since=1"]);
    expect(screen.getByTestId("log").textContent).toBe("10:01:00 Executando no Bwipo\n10:01:05 [1/5] Ana <i>ok</i>\n");
    expect(document.querySelector("pre i")).toBeNull();
    expect(botao("Executar").disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    expect((await screen.findAllByText("Concluído: 4 OK, 1 erros, 0 ignorados")).length).toBeGreaterThan(0);
    expect(botao("Executar").disabled).toBe(false);
    expect(lidos()).toHaveLength(3);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(lidos()).toHaveLength(3);
    expect(gravacoes(ch)).toHaveLength(1);
  });

  it("sem limite vai limit null e filtro vazio", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 1 });
      if (c.url.startsWith("/api/match-merge/exec-status")) return json({ running: false, result: { ok: 1 }, lines: [], total: 0 });
      return undefined;
    });
    fireEvent.click(botao("Executar"));
    expect(conf).toHaveBeenLastCalledWith("Executar atualizações no Bwipo?");
    await waitFor(() => expect(gravacoes(ch)).toHaveLength(1));
    expect(gravacoes(ch)[0].corpo).toBe('{"filtro":"","limit":null}');
  });

  it.each(["0", "-3"])("limite %s é recusado na tela: sem confirmação e sem chamar o servidor", async (valor) => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado();
    fireEvent.change(screen.getByLabelText("Limite"), { target: { value: valor } });
    fireEvent.click(botao("Executar"));
    expect((await screen.findByText("Limite precisa ser maior que zero", { selector: "[role=alert]" })).textContent).toBe("Limite precisa ser maior que zero");
    expect(conf).not.toHaveBeenCalled();
    expect(gravacoes(ch)).toEqual([]);
    expect(botao("Executar").disabled).toBe(false);
  });

  it("depois de corrigir o limite a execução segue normalmente", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 2 });
      if (c.url.startsWith("/api/match-merge/exec-status")) return json({ running: false, result: { ok: 2 }, lines: [], total: 0 });
      return undefined;
    });
    fireEvent.change(screen.getByLabelText("Limite"), { target: { value: "0" } });
    fireEvent.click(botao("Executar"));
    await screen.findByText("Limite precisa ser maior que zero", { selector: "[role=alert]" });
    fireEvent.change(screen.getByLabelText("Limite"), { target: { value: "2" } });
    fireEvent.click(botao("Executar"));
    expect(conf).toHaveBeenLastCalledWith("Executar atualizações no Bwipo — limite 2?");
    await waitFor(() => expect(gravacoes(ch)).toHaveLength(1));
    expect(gravacoes(ch)[0].corpo).toBe('{"filtro":"","limit":2}');
  });

  it("erro do servidor (ex.: 409) aparece e libera o botão, sem ler o andamento", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado((c) => (c.url === "/api/match-merge/execute" ? json({ error: "Execução já em andamento." }, 409) : undefined));
    fireEvent.click(botao("Executar"));
    expect(await screen.findByText("Execução já em andamento.", { selector: "[role=alert]" })).toBeTruthy();
    expect(botao("Executar").disabled).toBe(false);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(ch.filter((c) => c.url.startsWith("/api/match-merge/exec-status"))).toEqual([]);
  });

  it("erro da execução (result.error) aparece como erro", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 2 });
      if (c.url.startsWith("/api/match-merge/exec-status")) return json({ running: false, result: { error: "Token vencido" }, lines: [], total: 0 });
      return undefined;
    });
    fireEvent.click(botao("Executar"));
    expect((await screen.findByText("Erro: Token vencido")).getAttribute("role")).toBe("alert");
    expect(botao("Executar").disabled).toBe(false);
  });

  it("não envia duas vezes e sair da tela só para a leitura (a execução continua no servidor)", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 9 });
      if (c.url.startsWith("/api/match-merge/exec-status")) return json({ running: true, result: null, lines: [], total: 0 });
      return undefined;
    });
    fireEvent.click(botao("Executar"));
    fireEvent.click(botao("Executar"));
    await waitFor(() => expect(ch.filter((c) => c.url.startsWith("/api/match-merge/exec-status")).length).toBe(1));
    expect(gravacoes(ch)).toHaveLength(1);
    expect(screen.getByText("Executando 9 ações — o log abaixo atualiza a cada pessoa")).toBeTruthy();
    cleanup();
    const total = ch.length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(6000);
    });
    expect(ch.length).toBe(total);
  });

  it("nenhuma escrita leva signal e nenhum pedido vai para rotas de unificar/merge nem de outro CRM", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = await abrirComResultado((c) => {
      if (c.url === "/api/match-merge/execute") return json({ ok: true, total: 1 });
      if (c.url === "/api/match-merge/clear-uploads") return json({ ok: true });
      if (c.url === "/api/match-merge/process") return json({ ok: true });
      if (c.url.startsWith("/api/match-merge/exec-status")) return json({ running: false, result: { ok: 1 }, lines: [], total: 0 });
      return undefined;
    });
    fireEvent.click(botao("Executar"));
    await waitFor(() => expect(botao("Executar").disabled).toBe(false));
    fireEvent.click(botao("Limpar"));
    await waitFor(() => expect(gravacoes(ch).length).toBe(2));
    fireEvent.click(botao("Processar"));
    await waitFor(() => expect(gravacoes(ch).length).toBe(3));
    const escritas = vi.mocked(globalThis.fetch).mock.calls.filter(([, init]) => (init?.method ?? "GET").toUpperCase() !== "GET");
    expect(escritas).toHaveLength(3);
    for (const [, init] of escritas) expect(init?.signal).toBeUndefined();
    expect(ch.some((c) => /unif|kommo|\/merge/i.test(c.url))).toBe(false);
  });
});
