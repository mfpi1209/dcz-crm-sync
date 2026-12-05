import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, type Chamada, json } from "../../testeTela";

vi.mock("../../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const PAINEL = { ok: true, canal: "", subiu: 0, caiu: 0, igual: 0, linhas: [], canais: [], snapshots: [] };
const CANAIS = { canais: ["APROVADOS", "BALCAO ESTRATEGICO"], tem_siaa: true };

type Rotas = Record<string, (c: Chamada) => Response>;

function abrir(rotas: Rotas) {
  return abrirTela("precos_bwipo", (c) => {
    if (c.url.startsWith("/api/bwipo-precos/painel")) return json(PAINEL);
    const r = rotas[c.url];
    return r ? r(c) : undefined;
  });
}

const planilha = () => new File(["x"], "curso pós.xlsx");
async function escolher(rotulo: string) {
  fireEvent.change(await screen.findByLabelText(rotulo), { target: { files: [planilha()] } });
}
const chamadasDe = (ch: Chamada[], url: string) => ch.filter((c) => c.url === url);

describe("IA da Pós (documents_precos)", () => {
  const PREVIEW = {
    matches: [
      { curso: "Psicopedagogia", duracao: "12 meses", valor_atual: "150", novo_valor: "140", needs_update: true },
      { curso: "Gestão Escolar", duracao: "6 meses", valor_atual: "99", novo_valor: "99", needs_update: false },
    ],
    nao_encontrado: [{ curso: "Neuroeducação", duracao: "12 meses" }],
    total_atualizar: 1,
    total_sem_mudanca: 1,
    total_nao_enc: 1,
  };

  it("planilha → canais (com PREÇO SIAA) → Verificar não grava e mostra a tabela", async () => {
    const ch = abrir({
      "/api/listar_canais_pos": () => json(CANAIS),
      "/api/preview_pos_canal": () => json(PREVIEW),
    });
    await escolher("Planilha da IA da Pós");
    const canal = (await screen.findByLabelText("Canal da IA da Pós")) as HTMLSelectElement;
    expect([...canal.options].map((o) => o.textContent)).toEqual(["— Selecione um canal —", "PREÇO SIAA", "APROVADOS", "BALCAO ESTRATEGICO"]);

    const verificar = screen.getByRole("button", { name: "Verificar IA" });
    expect((verificar as HTMLButtonElement).disabled).toBe(true);
    fireEvent.change(canal, { target: { value: "__SIAA__" } });
    fireEvent.click(verificar);

    const regiao = await screen.findByRole("region", { name: "Verificação da IA da Pós" });
    const p = chamadasDe(ch, "/api/preview_pos_canal")[0].formulario!;
    expect(p.get("tipo")).toBe("pos");
    expect(p.get("canal")).toBe("__SIAA__");
    expect((p.get("file") as File).name).toBe("curso pós.xlsx");
    expect(chamadasDe(ch, "/api/atualizar_pos_canal")).toHaveLength(0);

    const linhas = within(regiao).getAllByRole("row").slice(1);
    // Ordem por nome dentro de cada grupo, como a antiga.
    expect(linhas.map((l) => l.textContent)).toEqual([
      "Sem mudançaGestão Escolar6 mesesR$ 99R$ 99",
      "AtualizarPsicopedagogia12 mesesR$ 150R$ 140",
      "Não encontradoNeuroeducação",
    ]);
    fireEvent.click(within(regiao).getByRole("button", { name: /Serão atualizados/ }));
    expect(within(regiao).getAllByRole("row")).toHaveLength(2);
    fireEvent.click(within(regiao).getByRole("button", { name: /Serão atualizados/ }));
    expect(within(regiao).getAllByRole("row")).toHaveLength(4);
  });

  it("Atualizar pede a mesma confirmação da antiga; sem o ok não grava", async () => {
    const ch = abrir({
      "/api/listar_canais_pos": () => json(CANAIS),
      "/api/preview_pos_canal": () => json(PREVIEW),
      "/api/atualizar_pos_canal": () => json({ atualizados: 1, erros: 0, ultimo_erro: "" }),
    });
    await escolher("Planilha da IA da Pós");
    fireEvent.change(await screen.findByLabelText("Canal da IA da Pós"), { target: { value: "APROVADOS" } });
    const atualizar = screen.getByRole("button", { name: "Atualizar IA" }) as HTMLButtonElement;
    expect(atualizar.disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Verificar IA" }));
    await waitFor(() => expect(atualizar.disabled).toBe(false));

    const conf = vi.spyOn(window, "confirm").mockReturnValueOnce(false);
    fireEvent.click(atualizar);
    expect(conf).toHaveBeenCalledWith("Confirma a atualização da IA (Supabase) para Pós-Graduação?");
    expect(chamadasDe(ch, "/api/atualizar_pos_canal")).toHaveLength(0);

    conf.mockReturnValueOnce(true);
    fireEvent.click(atualizar);
    expect(await screen.findByText("1 documentos atualizados no Supabase.")).toBeTruthy();
    const f = chamadasDe(ch, "/api/atualizar_pos_canal")[0].formulario!;
    expect(f.get("canal")).toBe("APROVADOS");
    expect(f.get("tipo")).toBe("pos");
    // Depois de gravar, Atualizar trava até verificar de novo.
    expect((screen.getByRole("button", { name: "Atualizar IA" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("trocar o canal depois de verificar trava o Atualizar", async () => {
    abrir({ "/api/listar_canais_pos": () => json(CANAIS), "/api/preview_pos_canal": () => json(PREVIEW) });
    await escolher("Planilha da IA da Pós");
    const canal = await screen.findByLabelText("Canal da IA da Pós");
    fireEvent.change(canal, { target: { value: "APROVADOS" } });
    fireEvent.click(screen.getByRole("button", { name: "Verificar IA" }));
    const atualizar = screen.getByRole("button", { name: "Atualizar IA" }) as HTMLButtonElement;
    await waitFor(() => expect(atualizar.disabled).toBe(false));
    fireEvent.change(canal, { target: { value: "BALCAO ESTRATEGICO" } });
    expect(atualizar.disabled).toBe(true);
    expect(screen.queryByRole("region", { name: "Verificação da IA da Pós" })).toBeNull();
  });

  it("trocar a planilha depois de verificar tira a verificação e trava na hora", async () => {
    const ch = abrir({ "/api/listar_canais_pos": () => json(CANAIS), "/api/preview_pos_canal": () => json(PREVIEW) });
    await escolher("Planilha da IA da Pós");
    fireEvent.change(await screen.findByLabelText("Canal da IA da Pós"), { target: { value: "APROVADOS" } });
    fireEvent.click(screen.getByRole("button", { name: "Verificar IA" }));
    await screen.findByRole("region", { name: "Verificação da IA da Pós" });

    const original = planilha();
    fireEvent.change(screen.getByLabelText("Planilha da IA da Pós"), { target: { files: [original] } });
    // Síncrono, antes da cópia terminar: sem tabela, sem canal, Atualizar travado.
    expect(screen.queryByRole("region", { name: "Verificação da IA da Pós" })).toBeNull();
    expect(screen.queryByLabelText("Canal da IA da Pós")).toBeNull();
    expect((screen.getByRole("button", { name: "Atualizar IA" }) as HTMLButtonElement).disabled).toBe(true);

    await waitFor(() => expect(chamadasDe(ch, "/api/listar_canais_pos")).toHaveLength(2));
    const enviado = chamadasDe(ch, "/api/listar_canais_pos")[1].formulario!.get("file") as File;
    expect(enviado.name).toBe("curso pós.xlsx");
    // A cópia em si (File.arrayBuffer) não existe no jsdom; conferida no navegador.
    expect(original.name).toBe(enviado.name);
  });

  it("erro do servidor na verificação aparece na tela", async () => {
    abrir({
      "/api/listar_canais_pos": () => json(CANAIS),
      "/api/preview_pos_canal": () => json({ error: "Coluna CANAL não encontrada" }, 400),
    });
    await escolher("Planilha da IA da Pós");
    fireEvent.change(await screen.findByLabelText("Canal da IA da Pós"), { target: { value: "APROVADOS" } });
    fireEvent.click(screen.getByRole("button", { name: "Verificar IA" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Coluna CANAL não encontrada");
    expect((screen.getByRole("button", { name: "Atualizar IA" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("erro ao ler os canais aparece (a antiga só escrevia no console)", async () => {
    abrir({ "/api/listar_canais_pos": () => json({ error: "Coluna CANAL não encontrada" }, 400) });
    await escolher("Planilha da IA da Pós");
    expect((await screen.findByRole("alert")).textContent).toBe("Coluna CANAL não encontrada");
    expect(screen.queryByLabelText("Canal da IA da Pós")).toBeNull();
  });
});

describe("Salesbot Pós", () => {
  it("uma linha por duração, confirmação e mensagem da antiga", async () => {
    const ch = abrir({
      "/api/listar_canais_pos": () => json(CANAIS),
      "/api/preview_salesbot_pos_canal": () =>
        json({
          matches: [
            {
              curso: "Psicopedagogia",
              needs_update: true,
              slots: [
                { duracao: "6 meses", valor_atual: "120", novo_valor: "110", needs_update: true },
                { duracao: "12 meses", valor_atual: "99", novo_valor: "99", needs_update: false },
              ],
            },
          ],
          nao_encontrado: [{ curso: "Neuroeducação" }],
          total_atualizar: 1,
          total_sem_mudanca: 0,
          total_nao_enc: 1,
        }),
      "/api/atualizar_salesbot_pos_canal": () => json({ atualizados: 3, erros: 1, ultimo_erro: "timeout" }),
    });
    fireEvent.click(await screen.findByRole("tab", { name: "Salesbot" }));
    await escolher("Planilha do Salesbot Pós");
    fireEvent.change(await screen.findByLabelText("Canal do Salesbot Pós"), { target: { value: "__SIAA__" } });
    fireEvent.click(screen.getByRole("button", { name: "Verificar Salesbot Pós" }));

    const regiao = await screen.findByRole("region", { name: "Verificação do Salesbot Pós" });
    expect(within(regiao).getByRole("columnheader", { name: "Novo (Preço SIAA)" })).toBeTruthy();
    expect(within(regiao).getAllByRole("row").slice(1).map((l) => l.textContent)).toEqual([
      "AtualizarPsicopedagogia6 mesesR$ 120R$ 110",
      "Sem mudançaPsicopedagogia12 mesesR$ 99R$ 99",
      "Não encontradoNeuroeducação",
    ]);
    expect(within(regiao).queryByRole("button", { name: /Só na planilha/ })).toBeNull();
    expect(chamadasDe(ch, "/api/preview_salesbot_pos_canal")[0].formulario!.get("canal")).toBe("__SIAA__");

    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Atualizar Salesbot Pós" }));
    expect(conf).toHaveBeenCalledWith("Confirma a atualização do Salesbot Pós?");
    expect(await screen.findByText(/3 salesbots atualizados\. 1 com erro\. Último erro: timeout/)).toBeTruthy();
    expect(chamadasDe(ch, "/api/atualizar_salesbot_pos_canal")[0].formulario!.get("canal")).toBe("__SIAA__");
  });
});

describe("Educação Corporativa", () => {
  it("mapeamento campo ↔ canal: campo usado uma vez só, vai como JSON, e a confirmação da antiga", async () => {
    const ch = abrir({
      "/api/listar_canais_corporativa": () => json(CANAIS),
      "/api/listar_campos_corporativa": () => json([{ id: "valor", label: "VALOR" }, { id: "preco_siaa", label: "PREÇO SIAA" }]),
      "/api/preview_corporativa_canais": () =>
        json({
          matches: [
            { curso: "Gestão", grau: "MBA", modalidade: "EAD", needs_update: true, diff: { valor: { atual: "100", novo: "90" }, preco_siaa: { atual: "200", novo: "200" } } },
          ],
          nao_encontrado: [{ curso: "Liderança", grau: "MBA", modalidade: "EAD" }],
          total_atualizar: 1,
          total_sem_mudanca: 0,
          total_nao_enc: 1,
          total_so_plan: 0,
          campos: [{ id: "valor", label: "VALOR" }, { id: "preco_siaa", label: "PREÇO SIAA" }],
          mapping: { valor: "APROVADOS", preco_siaa: "__SIAA__" },
        }),
      "/api/atualizar_corporativa_canais": () => json({ atualizados: 1, erros: 0, ultimo_erro: "" }),
    });
    await escolher("Planilha da Educação Corporativa");
    const add = await screen.findByRole("button", { name: "+ Adicionar mapeamento" });
    const verificar = screen.getByRole("button", { name: "Verificar IA Corp" }) as HTMLButtonElement;
    expect(verificar.disabled).toBe(true);

    fireEvent.click(add);
    await waitFor(() => expect((screen.getByLabelText("Campo do mapeamento 1") as HTMLSelectElement).options.length).toBe(3));
    fireEvent.change(screen.getByLabelText("Campo do mapeamento 1"), { target: { value: "valor" } });
    fireEvent.change(screen.getByLabelText("Canal do mapeamento 1"), { target: { value: "APROVADOS" } });
    fireEvent.click(add);
    const campo2 = screen.getByLabelText("Campo do mapeamento 2") as HTMLSelectElement;
    expect([...campo2.options].find((o) => o.value === "valor")!.disabled).toBe(true);
    fireEvent.change(campo2, { target: { value: "preco_siaa" } });
    fireEvent.change(screen.getByLabelText("Canal do mapeamento 2"), { target: { value: "__SIAA__" } });
    fireEvent.click(verificar);

    const regiao = await screen.findByRole("region", { name: "Verificação da IA da Corporativa" });
    expect(JSON.parse(chamadasDe(ch, "/api/preview_corporativa_canais")[0].formulario!.get("mapping") as string)).toEqual([
      { campo: "valor", canal: "APROVADOS" },
      { campo: "preco_siaa", canal: "__SIAA__" },
    ]);
    expect(within(regiao).getByText("VALOR ← APROVADOS")).toBeTruthy();
    expect(within(regiao).getByText("PREÇO SIAA ← PREÇO SIAA")).toBeTruthy();
    expect(within(regiao).getAllByRole("row")[1].textContent).toBe("AtualizarGestãoMBAEADR$ 100R$ 90R$ 200");

    const conf = vi.spyOn(window, "confirm").mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Atualizar IA Corp" }));
    expect(conf).toHaveBeenCalledWith("Confirma a atualização da IA (Supabase) para Educação Corporativa?");
    expect(await screen.findByText("1 documentos atualizados no Supabase.")).toBeTruthy();
    const f = chamadasDe(ch, "/api/atualizar_corporativa_canais")[0].formulario!;
    expect(f.get("tipo")).toBe("corp");
    expect(JSON.parse(f.get("mapping") as string)).toHaveLength(2);
  });
});
