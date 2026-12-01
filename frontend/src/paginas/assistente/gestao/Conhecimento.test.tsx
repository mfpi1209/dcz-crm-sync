import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ErroIA } from "../cliente";
import { Conhecimento, type Doc, type RespostaDocs } from "./Conhecimento";
import { renderizar, rotas } from "./testeUtil";

vi.mock("../cliente", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../cliente")>()),
  ia: vi.fn(),
  baixar: vi.fn(),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.restoreAllMocks();
});

const DOC: Doc = {
  id: 11,
  title: "Política de descontos",
  description: "Regras",
  category: "Comercial",
  source_type: "texto",
  source_ref: null,
  original_name: null,
  mime: null,
  size_bytes: 100,
  author_id: 1,
  author_name: "Admin",
  owner_team: "Time A",
  version: 2,
  status: "erro",
  index_error: "Falha ao gerar embedding",
  indexed_version: 1,
  publish_requested: true,
  valid_until: "2026-12-31",
  created_at: "2026-11-01T10:00:00+00:00",
  updated_at: "2026-11-02T10:00:00+00:00",
  published_at: null,
  visibilidade: [{ kind: "equipe", value: "Time A" }],
};

const ADMIN: RespostaDocs = { docs: [DOC], categorias: ["Comercial", "Geral"], gestao: { total: true, equipes: [] } };
const COORD: RespostaDocs = { docs: [DOC], categorias: ["Comercial"], gestao: { total: false, equipes: ["Time A", "Time B"] } };

function corpoDoPost(chamadas: { metodo: string; corpo: unknown }[]): FormData {
  return chamadas.find((c) => c.metodo === "POST")!.corpo as FormData;
}

describe("Base de conhecimento", () => {
  it("lista os documentos com situação e erro de indexação", async () => {
    rotas({ "GET /api/conhecimento/docs": ADMIN });
    renderizar(<Conhecimento />);
    const tabela = await screen.findByRole("table", { name: "Documentos da base" });
    expect(within(tabela).getByText("Política de descontos")).toBeTruthy();
    expect(within(tabela).getByText("Erro")).toBeTruthy();
    expect(within(tabela).getByText("Falha ao gerar embedding")).toBeTruthy();
    expect(within(tabela).getByText("31/12/2026")).toBeTruthy();
  });

  it("admin cria documento de texto: FormData com os campos esperados", async () => {
    const chamadas = rotas({ "GET /api/conhecimento/docs": ADMIN, "POST /api/conhecimento/docs": () => DOC });
    renderizar(<Conhecimento />);
    fireEvent.click(await screen.findByRole("button", { name: /Novo documento/ }));
    const form = screen.getByRole("form", { name: "Novo documento" });
    fireEvent.change(within(form).getByLabelText("Título"), { target: { value: "Tabela de preços" } });
    fireEvent.change(within(form).getByLabelText("Categoria"), { target: { value: "Comercial" } });
    fireEvent.change(within(form).getByLabelText("Equipe responsável"), { target: { value: "Time A" } });
    fireEvent.change(within(form).getByLabelText("Válido até"), { target: { value: "2027-01-31" } });
    fireEvent.click(within(form).getByLabelText("Todos"));
    fireEvent.click(within(form).getByLabelText("Perfil Consultor"));
    fireEvent.change(within(form).getByLabelText("Conteúdo"), { target: { value: "Graduação: R$ 99" } });
    fireEvent.submit(form);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "POST")).toBe(true));
    const fd = corpoDoPost(chamadas);
    expect(fd).toBeInstanceOf(FormData);
    expect(fd.get("titulo")).toBe("Tabela de preços");
    expect(fd.get("categoria")).toBe("Comercial");
    expect(fd.get("tipo")).toBe("texto");
    expect(fd.get("texto")).toBe("Graduação: R$ 99");
    expect(fd.get("equipe_responsavel")).toBe("Time A");
    expect(fd.get("validade")).toBe("2027-01-31");
    expect(JSON.parse(String(fd.get("visibilidade")))).toEqual([
      { kind: "todos", value: "" },
      { kind: "perfil", value: "consultor" },
    ]);
    expect(fd.has("arquivo")).toBe(false);
  });

  it("admin envia arquivo e link do jeito que o servidor espera", async () => {
    const chamadas = rotas({ "GET /api/conhecimento/docs": ADMIN, "POST /api/conhecimento/docs": () => DOC });
    renderizar(<Conhecimento />);
    fireEvent.click(await screen.findByRole("button", { name: /Novo documento/ }));
    const form = screen.getByRole("form", { name: "Novo documento" });
    fireEvent.change(within(form).getByLabelText("Título"), { target: { value: "Manual" } });
    fireEvent.click(within(form).getByRole("button", { name: "Arquivo" }));
    const arquivo = new File(["%PDF"], "manual.pdf", { type: "application/pdf" });
    fireEvent.change(within(form).getByLabelText("Arquivo"), { target: { files: [arquivo] } });
    fireEvent.submit(form);
    await waitFor(() => expect(chamadas.some((c) => c.metodo === "POST")).toBe(true));
    const fd = corpoDoPost(chamadas);
    expect(fd.get("tipo")).toBe("texto");
    expect((fd.get("arquivo") as File).name).toBe("manual.pdf");
    expect(fd.has("texto")).toBe(false);
  });

  it("coordenador só escolhe as próprias equipes e vê a recusa 403 do servidor", async () => {
    const chamadas = rotas({
      "GET /api/conhecimento/docs": COORD,
      "POST /api/conhecimento/docs": () => {
        throw new ErroIA(403, "Coordenador só pode liberar o conteúdo para as próprias equipes.");
      },
    });
    renderizar(<Conhecimento />);
    expect(await screen.findByText(/Você gerencia os documentos das equipes: Time A, Time B/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Novo documento/ }));
    const form = screen.getByRole("form", { name: "Novo documento" });

    // Sem "Todos", sem perfis, sem campo livre: só as equipes dele.
    expect(within(form).queryByLabelText("Todos")).toBeNull();
    expect(within(form).queryByLabelText("Perfil Consultor")).toBeNull();
    expect(within(form).queryByLabelText("Equipe que pode ver")).toBeNull();
    expect(within(form).getByLabelText("Equipe Time A")).toBeTruthy();
    expect(within(form).getByLabelText("Equipe Time B")).toBeTruthy();
    const equipe = within(form).getByLabelText("Equipe responsável") as HTMLSelectElement;
    expect(Array.from(equipe.options).map((o) => o.value)).toEqual(["", "Time A", "Time B"]);

    fireEvent.change(within(form).getByLabelText("Título"), { target: { value: "Roteiro" } });
    fireEvent.change(within(form).getByLabelText("Conteúdo"), { target: { value: "Passo 1" } });
    // Sem equipe responsável: a tela barra antes de ir ao servidor.
    fireEvent.submit(form);
    expect(await screen.findByText("Escolha uma das suas equipes como responsável.")).toBeTruthy();
    expect(chamadas.some((c) => c.metodo === "POST")).toBe(false);

    fireEvent.change(equipe, { target: { value: "Time B" } });
    fireEvent.click(within(form).getByLabelText("Equipe Time B"));
    fireEvent.submit(form);
    expect(await screen.findByText("Coordenador só pode liberar o conteúdo para as próprias equipes.")).toBeTruthy();
    const fd = corpoDoPost(chamadas);
    expect(fd.get("equipe_responsavel")).toBe("Time B");
    expect(JSON.parse(String(fd.get("visibilidade")))).toEqual([{ kind: "equipe", value: "Time B" }]);
  });

  it("detalhe: publica, despublica com confirmação e mostra versões e prévia", async () => {
    const chamadas = rotas({
      "GET /api/conhecimento/docs": ADMIN,
      "GET /api/conhecimento/docs/11": {
        ...DOC,
        versoes: [
          { version: 2, content_hash: "b", created_by: 1, created_at: "2026-11-02T10:00:00+00:00", chars: 1200, arquivo: false },
          { version: 1, content_hash: "a", created_by: 1, created_at: "2026-11-01T10:00:00+00:00", chars: 900, arquivo: true },
        ],
        trechos: 4,
        previa: "Desconto máximo de 10%.",
      },
      "POST /api/conhecimento/docs/11/publicar": () => DOC,
      "POST /api/conhecimento/docs/11/despublicar": () => DOC,
    });
    renderizar(<Conhecimento />);
    fireEvent.click(await screen.findByRole("button", { name: "Política de descontos" }));
    const detalhe = await screen.findByRole("region", { name: "Documento Política de descontos" });
    expect(within(detalhe).getByText("Desconto máximo de 10%.")).toBeTruthy();
    expect(within(detalhe).getByText("Baixar arquivo")).toBeTruthy();
    expect(within(detalhe).getByText(/4 trecho\(s\)/)).toBeTruthy();

    fireEvent.click(within(detalhe).getByRole("button", { name: /Publicar/ }));
    expect(await within(detalhe).findByText("Publicação pedida.")).toBeTruthy();

    vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(within(detalhe).getByRole("button", { name: /Despublicar/ }));
    expect(chamadas.some((c) => c.caminho.endsWith("/despublicar"))).toBe(false);
  });
});
