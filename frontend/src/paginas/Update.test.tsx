import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const INFO = {
  snapshots: {
    matriculados: { filename: "matriculados_nov.xlsx", row_count: 12345, uploaded_at: "30/11/2026 10:00" },
    inadimplentes: null,
  },
};

function abrir(extra: (c: Chamada) => Response | undefined = () => undefined) {
  return abrirTela("update", (c) => {
    const e = extra(c);
    if (e) return e;
    if (c.url === "/api/upload/info") return json(INFO);
    return undefined;
  });
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const infos = (ch: Chamada[]) => ch.filter((c) => c.url === "/api/upload/info");
const arquivo = (nome = "dados.xlsx") => new File(["abc"], nome);
const escolher = (rotulo: string, ...fs: File[]) => fireEvent.change(screen.getByLabelText(rotulo), { target: { files: fs } });

describe("Upload Acadêmico", () => {
  it("abre: uma consulta de info e mostra o último arquivo de cada tipo", async () => {
    const ch = abrir();
    expect(await screen.findByText("✓ matriculados_nov.xlsx")).toBeTruthy();
    expect(screen.getByText("12.345 linhas · 30/11/2026 10:00")).toBeTruthy();
    expect(within(screen.getByTestId("snap-inadimplentes")).getByText("Nenhum snapshot")).toBeTruthy();
    expect(infos(ch).length).toBe(1);
    expect(escritas(ch)).toEqual([]);
  });

  it("envia matriculados: POST /api/upload com file e tipo, aviso de sucesso e info de novo", async () => {
    const ch = abrir((c) => (c.url === "/api/upload" ? json({ ok: true, snapshot_rows: 2500 }) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Matriculados", arquivo("m.xlsx"));
    await waitFor(() => expect(screen.getAllByText("Upload concluído! (2.500 linhas)").length).toBeGreaterThan(0));
    const w = escritas(ch);
    expect(w.length).toBe(1);
    expect([w[0].url, w[0].metodo]).toEqual(["/api/upload", "POST"]);
    expect((w[0].formulario!.get("file") as File).name).toBe("m.xlsx");
    expect(w[0].formulario!.get("tipo")).toBe("matriculados");
    await waitFor(() => expect(infos(ch).length).toBe(2));
  });

  it("extensão inválida: avisa e não envia nada", async () => {
    const ch = abrir();
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Matriculados", arquivo("foto.png"));
    expect((await screen.findByRole("alert")).textContent).toContain("Aceitos: .xlsx, .xlsm ou .zip");
    expect(escritas(ch)).toEqual([]);
  });

  it("erro do servidor fica na tela e não recarrega a info", async () => {
    const ch = abrir((c) => (c.url === "/api/upload" ? json({ error: "Arquivo de matriculados deve conter as colunas: RGM." }, 400) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Matriculados", arquivo());
    expect((await screen.findByRole("alert")).textContent).toContain("deve conter as colunas: RGM.");
    expect(infos(ch).length).toBe(1);
  });

  it("inadimplentes em lote: POST /api/upload-batch com files, tipo e nivel", async () => {
    const ch = abrir((c) => (c.url === "/api/upload-batch" ? json({ ok: true, files_count: 2, snapshot_rows: 10, warning: "1 arquivo sem data" }) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Inadimplentes", arquivo("a.xlsx"), arquivo("b.zip"));
    expect(await screen.findByText(/2 arquivo\(s\) processado\(s\)! \(10 linhas\) ⚠ 1 arquivo sem data/)).toBeTruthy();
    const w = escritas(ch)[0];
    expect(w.url).toBe("/api/upload-batch");
    expect((w.formulario!.getAll("files") as File[]).map((f) => f.name)).toEqual(["a.xlsx", "b.zip"]);
    expect(w.formulario!.get("tipo")).toBe("inadimplentes");
    expect(w.formulario!.get("nivel")).toBe("null");
  });

  it("sem rematrícula: manda o subtipo; sem snapshot ainda pede o outro arquivo", async () => {
    const ch = abrir((c) => (c.url === "/api/upload" ? json({ ok: true, snapshot_rows: 0 }) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Adimplente", arquivo());
    expect(await screen.findByText(/adimplente recebido! Envie o outro arquivo\./)).toBeTruthy();
    expect(screen.getByTestId("sem-remat-adimplente").textContent).toBe("✓ Recebido");
    const f = escritas(ch)[0].formulario!;
    expect([f.get("tipo"), f.get("subtipo")]).toEqual(["sem_rematricula", "adimplente"]);
  });

  it("sem rematrícula: com linhas mostra o snapshot criado", async () => {
    abrir((c) => (c.url === "/api/upload" ? json({ ok: true, snapshot_rows: 900 }) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    escolher("Arquivo Inadimplente", arquivo());
    expect((await screen.findAllByText(/Snapshot criado! \(900 linhas\)/)).length).toBeGreaterThan(0);
    expect(screen.getByTestId("sem-remat-inadimplente").textContent).toBe("✓ 900 linhas");
  });

  it("processar pasta do servidor: POST /api/upload-folder com {tipo}", async () => {
    const ch = abrir((c) => (c.url === "/api/upload-folder" ? json({ ok: true, snapshot_rows: 77 }) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    fireEvent.click(screen.getByLabelText("Processar pasta do servidor: Concluintes"));
    expect(await screen.findByText("✓ Processado! 77 linhas")).toBeTruthy();
    const w = escritas(ch)[0];
    expect([w.url, w.metodo, w.corpo]).toEqual(["/api/upload-folder", "POST", JSON.stringify({ tipo: "concluintes" })]);
  });

  it("pasta não encontrada: mostra o erro do servidor", async () => {
    abrir((c) => (c.url === "/api/upload-folder" ? json({ error: "Pasta não encontrada: /x" }, 404) : undefined));
    await screen.findByText("✓ matriculados_nov.xlsx");
    fireEvent.click(screen.getByLabelText("Processar pasta do servidor: Acesso AVA"));
    expect((await screen.findByRole("alert")).textContent).toContain("Pasta não encontrada: /x");
  });

  it("sem permissão (403) na info: aviso do front e nenhum envio", async () => {
    const ch = abrir((c) => (c.url === "/api/upload/info" ? json({ error: "negado" }, 403) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("Você não tem permissão para esta tela.");
    expect(escritas(ch)).toEqual([]);
  });

  it("erro na info (500) aparece na tela", async () => {
    abrir((c) => (c.url === "/api/upload/info" ? json({ error: "banco fora" }, 500) : undefined));
    expect((await screen.findByRole("alert")).textContent).toContain("banco fora");
  });

  it("sem a página no menu do usuário: tela não encontrada e nenhuma chamada da tela", async () => {
    const ch = abrirTela("update", () => json({}), true, ["dashboard"]);
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/upload") || c.url.startsWith("/api/premiacoes-internas"))).toEqual([]);
  });
});
