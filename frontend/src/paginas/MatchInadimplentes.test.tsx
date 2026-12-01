import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const LINHAS = Array.from({ length: 30 }, (_, i) => ({
  rgm: `5000${String(i).padStart(4, "0")}`, nome: i === 0 ? "Ana <b>Lima</b>" : `Aluno ${i}`, curso: i % 2 ? "Direito" : "Pedagogia", polo: "Centro",
  telefone: "11999990000", email: `a${i}@x.com`, valor: 1234.5, atraso: "45 dias", portador: "Bia", lead_id: 900 + i,
}));
const RESP = { ok: true, stats: { inadimplentes: 1500, matriculados: 20000, leads: 8000, matches: 30 }, rows: LINHAS };

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela("match_inadimplentes", resposta, admin);
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
function enviar(rotulo: string, nome: string) {
  fireEvent.change(screen.getByLabelText(rotulo), { target: { files: [new File(["x"], nome)] } });
}
function enviarTodos() {
  enviar("Inadimplentes (SIAA)", "inad.xlsx");
  enviar("Matriculados por polo", "matr.xlsx");
  enviar("Leads DataCrazy", "leads.csv");
}

describe("Match Inadimplentes", () => {
  it("ao abrir não chama nenhuma API de dados", async () => {
    const ch = abrir();
    await screen.findByText("Processar");
    expect(ch.filter((c) => c.url.startsWith("/api/match-inadimplentes"))).toEqual([]);
    expect((screen.getByText("Exportar XLSX") as HTMLButtonElement).disabled).toBe(true);
  });

  it("sem os três arquivos avisa quais faltam e não envia", async () => {
    const ch = abrir();
    await screen.findByText("Processar");
    enviar("Inadimplentes (SIAA)", "inad.xlsx");
    fireEvent.click(screen.getByText("Processar"));
    expect(await screen.findByText("Envie os arquivos: Matriculados, Leads DataCrazy")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("Processar envia os arquivos e o filtro, mostra totais, busca e páginas", async () => {
    const ch = abrir((c) => (c.url === "/api/match-inadimplentes" ? json(RESP) : undefined));
    await screen.findByText("Processar");
    enviarTodos();
    expect(document.querySelector("[data-arquivo=leads]")?.textContent).toBe("leads.csv");
    fireEvent.click(screen.getByLabelText("Graduação"));
    fireEvent.click(screen.getByText("Processar"));
    expect(await screen.findByText("Página 1 de 2")).toBeTruthy();
    const e = escritas(ch);
    expect(e.map((c) => `${c.metodo} ${c.url}`)).toEqual(["POST /api/match-inadimplentes"]);
    const f = e[0].formulario!;
    expect([(f.get("inadimplentes") as File).name, (f.get("matriculados") as File).name, (f.get("leads") as File).name, f.get("filtro"), f.get("export")]).toEqual(["inad.xlsx", "matr.xlsx", "leads.csv", "grad", null]);
    expect(document.querySelector("[data-valor=Inadimplentes]")?.textContent).toBe("1.500");
    expect(document.querySelector("[data-contagem]")?.textContent).toBe("30 matches");
    const nome = screen.getByText("Ana <b>Lima</b>");
    expect(nome.querySelector("b")).toBeNull();
    expect(screen.getAllByText(/R\$\s?1\.234,50/).length).toBe(25);
    fireEvent.click(screen.getByText("Próxima"));
    expect(await screen.findByText("Página 2 de 2")).toBeTruthy();
    expect((screen.getByText("Próxima") as HTMLButtonElement).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "aluno 7" } });
    expect(await screen.findByText("Página 1 de 1")).toBeTruthy();
    expect(document.querySelector("[data-contagem]")?.textContent).toBe("1 match");
    fireEvent.change(screen.getByLabelText("Buscar"), { target: { value: "zzz" } });
    expect(await screen.findByText("Nenhum registro encontrado.")).toBeTruthy();
    expect(escritas(ch).length).toBe(1);
  });

  it("erro do servidor aparece na tela e esconde o resultado", async () => {
    abrir((c) => (c.url === "/api/match-inadimplentes" ? json({ ok: false, error: "inadimplentes: coluna RGM não encontrada" }, 400) : undefined));
    await screen.findByText("Processar");
    enviarTodos();
    fireEvent.click(screen.getByText("Processar"));
    expect(await screen.findByText("Erro ao processar: inadimplentes: coluna RGM não encontrada")).toBeTruthy();
    expect(screen.queryByLabelText("Resultado")).toBeNull();
  });

  it("Exportar envia export=xlsx e baixa o arquivo com o nome do servidor", async () => {
    const criar = vi.fn(() => "blob:x");
    const revogar = vi.fn();
    Object.assign(URL, { createObjectURL: criar, revokeObjectURL: revogar });
    const clique = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    const ch = abrir((c) => {
      if (c.url !== "/api/match-inadimplentes") return undefined;
      if (c.formulario?.get("export")) return new Response("xlsx", { status: 200, headers: { "content-disposition": 'attachment; filename="match_2026.xlsx"' } });
      return json(RESP);
    });
    await screen.findByText("Processar");
    enviarTodos();
    fireEvent.click(screen.getByText("Processar"));
    await screen.findByText("Página 1 de 2");
    fireEvent.click(screen.getByText("Exportar XLSX"));
    await waitFor(() => expect(clique).toHaveBeenCalled());
    expect(escritas(ch).map((c) => c.formulario?.get("export") ?? null)).toEqual([null, "xlsx"]);
    expect(criar).toHaveBeenCalled();
    expect(revogar).toHaveBeenCalledWith("blob:x");
  });

  it("erro ao exportar aparece na tela", async () => {
    abrir((c) => {
      if (c.url !== "/api/match-inadimplentes") return undefined;
      return c.formulario?.get("export") ? json({ ok: false, error: "falha ao gerar" }, 500) : json(RESP);
    });
    await screen.findByText("Processar");
    enviarTodos();
    fireEvent.click(screen.getByText("Processar"));
    await screen.findByText("Página 1 de 2");
    fireEvent.click(screen.getByText("Exportar XLSX"));
    expect(await screen.findByText("Erro ao exportar: falha ao gerar")).toBeTruthy();
  });

  it("quem não é admin vê o aviso e a tela não chama a API", async () => {
    const ch = abrir(() => undefined, false);
    expect(await screen.findByText("Você não tem permissão para esta tela.")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/match-inadimplentes"))).toEqual([]);
    expect(screen.queryByText("Processar")).toBeNull();
  });
});
