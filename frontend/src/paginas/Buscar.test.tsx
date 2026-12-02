import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const SNAPS = { snapshots: [{ id: 7, tipo: "matriculados", filename: "mat.xlsx", row_count: 1500, uploaded_at: "28/11/2026 10:00" }] };
const CRM = {
  results: [
    {
      lead_id: 55, lead_nome: "Maria Souza", lead_cpf: "111", negocio_codigo: "N-9", negocio_status: "won",
      etapa_nome: "Matrícula", etapa_cor: "#00ff00", pipeline_nome: "Vendas", negocio_valor: 1500, atendente: "Ana",
      campos_negocio: { Curso: "Direito" }, campos_lead: {},
    },
  ],
};
const xl = (tipo: string) => ({
  results: [{ nome: "Maria XL", rgm: "999", cpf: "111", curso: "Direito EAD", situacao: "Em curso" }],
  snapshot: { id: 1, tipo, filename: "f", row_count: 10, uploaded_at: "x" },
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("search", (c) => {
    if (c.url === "/api/xl-snapshots") return json(SNAPS);
    return resposta(c);
  });
}
const buscas = (ch: Chamada[]) => ch.filter((c) => c.url.startsWith("/api/search")).map((c) => c.url);
function preencher() {
  fireEvent.change(screen.getByPlaceholderText("000.000.000-00"), { target: { value: " 111 " } });
  fireEvent.change(screen.getByPlaceholderText("11999998888"), { target: { value: "1199" } });
}

describe("Buscar", () => {
  it("carrega snapshots ao abrir e não busca antes de enviar", async () => {
    const ch = abrir();
    expect(await screen.findByText(/\[Matr\] mat\.xlsx — 28\/11\/2026 10:00 \(1\.500 linhas\)/)).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/xl-snapshots")).map((c) => c.url)).toEqual(["/api/xl-snapshots"]);
    expect(buscas(ch)).toEqual([]);
  });

  it("busca no CRM e nos três tipos de planilha com as URLs exatas", async () => {
    const ch = abrir((c) => {
      if (c.url.startsWith("/api/search?")) return json(CRM);
      const t = new URL(c.url, "http://x").searchParams.get("tipo") ?? "";
      if (c.url.startsWith("/api/search-xl?")) return json(xl(t));
      return undefined;
    });
    await screen.findByText(/mat\.xlsx/);
    preencher();
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect(await screen.findByText("Maria Souza")).toBeTruthy();
    expect(buscas(ch)).toEqual([
      "/api/search?cpf=111&rgm=&telefone=1199",
      "/api/search-xl?cpf=111&rgm=&telefone=1199&tipo=matriculados",
      "/api/search-xl?cpf=111&rgm=&telefone=1199&tipo=inadimplentes",
      "/api/search-xl?cpf=111&rgm=&telefone=1199&tipo=concluintes",
    ]);
    expect(screen.getByText("Ganho")).toBeTruthy();
    expect(screen.getByText("Matrícula")).toBeTruthy();
    expect(screen.getByText("R$ 1.500")).toBeTruthy();
    expect(screen.getByText("Campos do Negócio (1)")).toBeTruthy();
    expect(screen.getAllByRole("heading", { name: "Maria XL" })).toHaveLength(3);
    expect(screen.getByText("Dados do CRM").textContent).toContain("(1 resultado)");
    expect(screen.getByText("Dados da Planilha").textContent).toContain("(3 resultados)");
    expect(screen.getByText(/Matr: 10 linhas \| Inad: 10 linhas \| Conc: 10 linhas/)).toBeTruthy();
  });

  it("tipo e snapshot escolhidos fazem uma só busca de planilha", async () => {
    const ch = abrir((c) => (c.url.startsWith("/api/search-xl?") ? json(xl("matriculados")) : c.url.startsWith("/api/search?") ? json({ results: [] }) : undefined));
    await screen.findByText(/mat\.xlsx/);
    fireEvent.change(screen.getByLabelText("Tipo:"), { target: { value: "matriculados" } });
    await waitFor(() => expect(ch.some((c) => c.url === "/api/xl-snapshots?tipo=matriculados")).toBe(true));
    fireEvent.change(screen.getByLabelText("Snapshot:"), { target: { value: "7" } });
    preencher();
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findAllByText("Maria XL")).length).toBeGreaterThan(0);
    expect(buscas(ch)).toEqual([
      "/api/search?cpf=111&rgm=&telefone=1199",
      "/api/search-xl?cpf=111&rgm=&telefone=1199&snapshot_id=7&tipo=matriculados",
    ]);
  });

  it("sem resultado mostra o aviso", async () => {
    abrir((c) => (c.url.startsWith("/api/search") ? json({ results: [], snapshot: null }) : undefined));
    await screen.findByText(/mat\.xlsx/);
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect(await screen.findByText("Nenhum resultado encontrado no CRM nem na planilha.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela", async () => {
    abrir((c) => (c.url.startsWith("/api/search?") ? json({ results: [], error: "banco fora" }, 500) : c.url.startsWith("/api/search-xl") ? json({ results: [] }) : undefined));
    await screen.findByText(/mat\.xlsx/);
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });

  it("aviso do servidor com 200 (sem critério) aparece na tela", async () => {
    abrir((c) => (c.url.startsWith("/api/search?") ? json({ results: [], error: "Informe pelo menos um critério de busca." }) : c.url.startsWith("/api/search-xl") ? json({ results: [], snapshot: null }) : undefined));
    await screen.findByText(/mat\.xlsx/);
    fireEvent.click(screen.getByRole("button", { name: "Buscar" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Informe pelo menos um critério");
  });

  it("sem a página no /api/me a tela não abre nem chama a API", async () => {
    const ch = abrirTela("search", () => json(SNAPS), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(ch.some((c) => c.url.startsWith("/api/search") || c.url.startsWith("/api/xl-snapshots"))).toBe(false);
  });
});
