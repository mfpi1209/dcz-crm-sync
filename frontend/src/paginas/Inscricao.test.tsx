import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const ULTIMA = (n: number) => new Date(Date.now() - n * 24 * 60 * 60 * 1000).toISOString().split("T")[0];
const HOJE = ULTIMA(0);
const SETE = ULTIMA(7);

const LINHA_OK = {
  id: 1, created_at: "2026-11-30T15:00:00Z", ok: true, lead_url: "https://k.example/leads/detail/11", cpf: "111.111.111-11",
  curso: "Direito", polo: "Centro", polo_km: 12, forma_ingresso: "Vestibular", department: "EAD", lead_id: 11, duration_ms: 1234.6,
  email: "a@x.com", telefone: "", order_id: "P1", inscricao_siaa: "S1", error_code: "", error_message: "",
};
const LINHA_ERRO = {
  id: 2, created_at: "2026-11-30T16:00:00Z", data_fim: "2026-11-30T16:00:00Z", ok: false, lead_url: "", cpf: "222.222.222-22",
  error_code: "SIAA_FORA", error_message: "SIAA fora do ar", curso: "Letras",
};
const HOME = {
  view: "home",
  filters: { from: `${SETE}T00:00:00.000Z`, to: `${HOJE}T23:59:59.999Z`, q: null },
  metrics: { avg_execution_seconds: 12.34, avg_execution_hhmmss: "00:00:12", total: 40, total_ok: 30, total_erro: 10, total_afiliados: 4, total_com_inicio_fim: 30 },
  tipo_inscricao: [{ tipo_inscricao: "Vestibular", total: 25 }, { tipo_inscricao: "ENEM", total: 15 }],
  department: [{ department: "EAD", total: 40 }],
  errors_breakdown: [{ error_code: "SIAA_FORA", total: 6 }, { error_code: "Sem código", total: 4 }],
  recent: [LINHA_OK, LINHA_ERRO],
};
const AFIL = { ok: true, valor: 15, total_indicados: 77 };

interface Opcoes {
  dados?: (c: Chamada) => Response;
  afiliados?: (c: Chamada) => Response;
}

function abrir(op: Opcoes = {}) {
  return abrirTela("inscricao", (c) => {
    if (c.url.startsWith("/api/inscricao/afiliados")) return (op.afiliados ?? (() => json(AFIL)))(c);
    if (c.url.startsWith("/api/inscricao?")) return (op.dados ?? (() => json(HOME)))(c);
    return undefined;
  });
}

const dados = (c: Chamada[]) => c.filter((x) => x.url.startsWith("/api/inscricao?"));
const afil = (c: Chamada[]) => c.filter((x) => x.url.startsWith("/api/inscricao/afiliados"));
const params = (x: Chamada) => new URL(x.url, "http://x").searchParams;
const br = (iso: string) => new Date(iso).toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" });

async function carregada() {
  await screen.findByText("00:00:12", {}, { timeout: 5000 });
}

describe("Inscricao (inscricao)", () => {
  it("abre com 7 dias até hoje: uma leitura dos dados e uma dos afiliados, e mostra os números", async () => {
    const c = abrir();
    await carregada();
    expect(dados(c).length).toBe(1);
    expect(afil(c).length).toBe(1);
    const p = params(dados(c)[0]);
    expect([...p.keys()]).toEqual(["view", "from", "to"]);
    expect(p.get("view")).toBe("home");
    expect(p.get("from")).toBe(SETE);
    expect(p.get("to")).toBe(HOJE);
    expect(screen.getByText("12.3 segundos")).toBeTruthy();
    expect(screen.getByText("30 ok · 10 erro")).toBeTruthy();
    expect(screen.getByText("de 40 inscrições no período · clique para filtrar")).toBeTruthy();
    expect(screen.getByText("Vestibular")).toBeTruthy();
    expect(screen.getByText("Inscrição concluída")).toBeTruthy();
    expect(screen.getAllByText("SIAA fora do ar").length).toBe(1);
    expect(screen.getByText(`Período: ${br(HOME.filters.from)} a ${br(HOME.filters.to)}`)).toBeTruthy();
    const link = screen.getByText("111.111.111-11", { exact: false }).closest("a");
    expect(link?.getAttribute("href")).toBe("https://k.example/leads/detail/11");
    expect(link?.getAttribute("target")).toBe("_blank");
  });

  it("afiliados: mostra valor e total de indicados lidos do servidor", async () => {
    abrir();
    expect((await screen.findByText("77", {}, { timeout: 5000 })).tagName).toBe("STRONG");
    await waitFor(() => expect((screen.getByRole("spinbutton") as HTMLInputElement).value).toBe("15"));
    expect((screen.getByRole("slider") as HTMLInputElement).value).toBe("15");
  });

  it("Aplicar relê com as datas dos campos; mesma consulta repetida relê de novo", async () => {
    const c = abrir();
    await carregada();
    fireEvent.change(screen.getByLabelText("Data inicial"), { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Data final"), { target: { value: "2026-11-15" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(dados(c).length).toBe(2));
    expect(params(dados(c)[1]).get("from")).toBe("2026-11-01");
    expect(params(dados(c)[1]).get("to")).toBe("2026-11-15");
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(dados(c).length).toBe(3));
    expect(afil(c).length).toBe(1);
  });

  it("busca com 8 dígitos ou mais vai para a visão de busca com q; menos de 8 avisa e não chama", async () => {
    const c = abrir({
      dados: (x) =>
        params(x).get("view") === "search"
          ? json({ view: "search", filters: { from: null, to: null, q: "12345678" }, q: "123.456.78", total_returned: 1, rows: [LINHA_OK] })
          : json(HOME),
    });
    await carregada();
    const campo = screen.getByLabelText("CPF ou telefone");
    fireEvent.change(campo, { target: { value: "123" } });
    fireEvent.click(screen.getByRole("button", { name: "Aplicar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("pelo menos 8 dígitos");
    expect(dados(c).length).toBe(1);
    fireEvent.change(campo, { target: { value: "123.456.78" } });
    fireEvent.keyDown(campo, { key: "Enter" });
    await screen.findByText("Busca: 123.456.78");
    const p = params(dados(c)[1]);
    expect(p.get("view")).toBe("search");
    expect(p.get("q")).toBe("123.456.78");
    expect(p.has("limit")).toBe(false);
    expect(screen.getByText("Encontradas:").textContent).toContain("1");
    expect(screen.getByText("Direito", { exact: false })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Erros" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Voltar (Home)" }));
    await waitFor(() => expect(dados(c).length).toBe(3));
    expect(params(dados(c)[2]).get("view")).toBe("home");
    expect((campo as HTMLInputElement).value).toBe("");
  });

  it("Erros: pede erros com limit e offset; paginação anda de 200 e o filtro por código limpa no ×", async () => {
    const cheio = Array.from({ length: 200 }, (_, i) => ({ ...LINHA_ERRO, id: 100 + i }));
    const c = abrir({
      dados: (x) => {
        const p = params(x);
        if (p.get("view") !== "errors") return json(HOME);
        return json({
          view: "errors", filters: HOME.filters, error_code: p.get("error_code"), pagination: { limit: 200, offset: Number(p.get("offset")) },
          total_returned: p.get("offset") === "0" ? 200 : 3, total_erros: 203, rows: p.get("offset") === "0" ? cheio : [LINHA_ERRO],
        });
      },
    });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Erros" }));
    await screen.findByText("Página 1");
    let p = params(dados(c)[1]);
    expect([p.get("view"), p.get("limit"), p.get("offset"), p.has("error_code")]).toEqual(["errors", "200", "0", false]);
    expect(screen.getByText("Erros:").textContent).toContain("203");
    expect((screen.getByRole("button", { name: "Anterior" }) as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Próximo" }));
    await screen.findByText("Página 2");
    p = params(dados(c)[2]);
    expect(p.get("offset")).toBe("200");
    expect((screen.getByRole("button", { name: "Próximo" }) as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Anterior" }));
    await screen.findByText("Página 1");
    expect(params(dados(c)[3]).get("offset")).toBe("0");
  });

  it("clicar num código de erro da home filtra; × limpa o filtro", async () => {
    const c = abrir({
      dados: (x) => {
        const p = params(x);
        return p.get("view") === "errors"
          ? json({ view: "errors", filters: HOME.filters, error_code: p.get("error_code") || null, pagination: { limit: 200, offset: 0 }, total_returned: 1, total_erros: 6, rows: [LINHA_ERRO] })
          : json(HOME);
      },
    });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: /^SIAA_FORA/ }));
    await screen.findByText("Erros: SIAA_FORA");
    expect(params(dados(c)[1]).get("error_code")).toBe("SIAA_FORA");
    expect(screen.getByText("Mensagem de erro")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Limpar filtro" }));
    await waitFor(() => expect(dados(c).length).toBe(3));
    expect(params(dados(c)[2]).has("error_code")).toBe(false);
  });

  it("clicar no cartão de afiliados abre a visão de afiliados com limit e offset", async () => {
    const c = abrir({
      dados: (x) =>
        params(x).get("view") === "afiliados"
          ? json({ view: "afiliados", filters: HOME.filters, pagination: { limit: 200, offset: 0 }, total_returned: 0, total_afiliados: 0, rows: [] })
          : json(HOME),
    });
    await carregada();
    fireEvent.click(screen.getByTitle("Ver apenas inscrições de afiliados"));
    await screen.findByText("Nenhum afiliado");
    const p = params(dados(c)[1]);
    expect([p.get("view"), p.get("limit"), p.get("offset")]).toEqual(["afiliados", "200", "0"]);
    expect(screen.getByText("Não há inscrições de afiliados neste período.")).toBeTruthy();
  });

  it("erro na leitura dos dados aparece na tela, com o texto do servidor, e o aviso fecha", async () => {
    abrir({ dados: () => json({ error: "Supabase HTTP 500" }, 500) });
    const aviso = await screen.findByRole("alert", {}, { timeout: 5000 });
    expect(aviso.textContent).toContain("Erro de rede: Supabase HTTP 500. Verifique sua conexão e tente novamente.");
    expect(screen.getByText("Falha ao carregar")).toBeTruthy();
    fireEvent.click(within(aviso).getByRole("button", { name: "Fechar aviso de erro" }));
    await waitFor(() => expect(screen.queryByText(/Erro de rede/)).toBeNull());
  });

  it("falha ao ler afiliados: mostra 'Erro ao carregar'", async () => {
    abrir({ afiliados: () => json({ ok: false, error: "x" }, 502) });
    expect((await screen.findByText("Erro ao carregar", {}, { timeout: 5000 })).getAttribute("role")).toBe("alert");
  });

  it("salvar afiliados: valor inválido não chama; válido faz PATCH {valor} só no clique e avisa", async () => {
    const c = abrir({ afiliados: (x) => (x.metodo === "PATCH" ? json({ ok: true, valor: 20 }) : json(AFIL)) });
    await carregada();
    await waitFor(() => expect((screen.getByRole("spinbutton") as HTMLInputElement).value).toBe("15"));
    const num = screen.getByRole("spinbutton");
    fireEvent.change(num, { target: { value: "150" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByText("Informe um valor entre 0 e 100")).getAttribute("role")).toBe("alert");
    expect(afil(c).filter((x) => x.metodo === "PATCH")).toEqual([]);
    fireEvent.change(num, { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect(afil(c).filter((x) => x.metodo === "PATCH")).toEqual([]);
    // O controle deslizante e o número andam juntos.
    fireEvent.change(screen.getByRole("slider"), { target: { value: "20" } });
    expect((num as HTMLInputElement).value).toBe("20");
    expect(afil(c).filter((x) => x.metodo === "PATCH")).toEqual([]);
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByText("Salvo ✓")).closest(".toast")).toBeTruthy();
    const patch = afil(c).filter((x) => x.metodo === "PATCH");
    expect(patch.length).toBe(1);
    expect(patch[0].url).toBe("/api/inscricao/afiliados");
    expect(JSON.parse(patch[0].corpo as string)).toEqual({ valor: 20 });
    // Salvar não relê nada.
    expect(afil(c).filter((x) => x.metodo === "GET").length).toBe(1);
    expect(dados(c).length).toBe(1);
  });

  it("salvar afiliados: erro do servidor aparece na tela e não vai para o aviso de sucesso", async () => {
    abrir({ afiliados: (x) => (x.metodo === "PATCH" ? json({ ok: false, error: "valor deve estar entre 0 e 100" }, 400) : json(AFIL)) });
    await carregada();
    await waitFor(() => expect((screen.getByRole("spinbutton") as HTMLInputElement).value).toBe("15"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar" }));
    expect((await screen.findByText("Erro: valor deve estar entre 0 e 100")).getAttribute("role")).toBe("alert");
    expect(screen.queryByText("Salvo ✓")).toBeNull();
  });

  it("sem inscrições no período mostra a mensagem da antiga", async () => {
    abrir({ dados: () => json({ ...HOME, recent: [], errors_breakdown: [], metrics: { ...HOME.metrics, avg_execution_seconds: null, avg_execution_hhmmss: null } }) });
    expect(await screen.findByText("Nenhum registro no período.", {}, { timeout: 5000 })).toBeTruthy();
    expect(screen.getAllByText("Nenhum item.").length).toBeGreaterThan(0);
  });
});
