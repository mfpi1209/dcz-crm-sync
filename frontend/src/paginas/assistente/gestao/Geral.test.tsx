import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ErroIA } from "../cliente";
import { Geral, mudancas, type RespostaConfig } from "./Geral";
import { renderizar, rotas } from "./testeUtil";

vi.mock("../cliente", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../cliente")>()),
  ia: vi.fn(),
  baixar: vi.fn(),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

const CONFIG = {
  enabled: false,
  assistant_name: "Assistente IA",
  model: "gpt-x",
  instructions: "Seja objetivo.",
  max_output_tokens: 2000,
  max_input_tokens: 24000,
  max_tool_calls: 8,
  max_tool_rounds: 5,
  temperature: null,
  reasoning_effort: "",
  verbosity: "",
  run_timeout_s: 120,
  history_messages: 12,
  summary_trigger_tokens: 12000,
  summary_model: "",
  action_ttl_minutes: 15,
  rate_per_minute: 6,
  knowledge_top_k: 6,
  attachments_enabled: false,
  attachments_retention_days: 90,
};

const RESPOSTA: RespostaConfig = {
  config: CONFIG,
  infra: { max_sessoes: 200, embedding: "text-embedding-3-small" },
  faltando: ["OPENAI_API_KEY"],
};

describe("Geral", () => {
  it("carrega a configuração, mostra o que falta e a infraestrutura", async () => {
    rotas({ "GET /api/admin/config": RESPOSTA });
    renderizar(<Geral />);
    expect(await screen.findByDisplayValue("Assistente IA")).toBeTruthy();
    expect(screen.getByText("OPENAI_API_KEY")).toBeTruthy();
    expect(screen.getByText("Sessões simultâneas")).toBeTruthy();
    expect(screen.getByText("text-embedding-3-small")).toBeTruthy();
  });

  it("envia só as chaves que mudaram", async () => {
    const chamadas = rotas({
      "GET /api/admin/config": RESPOSTA,
      "PUT /api/admin/config": (c: { corpo: unknown }) => ({ config: { ...CONFIG, ...(c.corpo as object) } }),
    });
    renderizar(<Geral />);
    fireEvent.change(await screen.findByLabelText("Nome do assistente"), { target: { value: "Eduit IA" } });
    fireEvent.change(screen.getByLabelText("Máx. chamadas de ferramenta por resposta"), { target: { value: "10" } });
    fireEvent.change(screen.getByLabelText("Temperatura"), { target: { value: "0,3" } });
    fireEvent.change(screen.getByLabelText("Esforço de raciocínio"), { target: { value: "low" } });
    fireEvent.click(screen.getByLabelText("Assistente ligado para os usuários"));
    fireEvent.click(screen.getByRole("button", { name: /Salvar configurações/ }));
    await screen.findByText("Configurações salvas.");
    const put = chamadas.find((c) => c.metodo === "PUT");
    expect(put?.corpo).toEqual({
      enabled: true,
      assistant_name: "Eduit IA",
      max_tool_calls: 10,
      temperature: 0.3,
      reasoning_effort: "low",
    });
  });

  it("sem mudança não chama o servidor", async () => {
    const chamadas = rotas({ "GET /api/admin/config": RESPOSTA });
    renderizar(<Geral />);
    await screen.findByDisplayValue("Assistente IA");
    fireEvent.click(screen.getByRole("button", { name: /Salvar configurações/ }));
    expect(await screen.findByText("Nada mudou.")).toBeTruthy();
    expect(chamadas.some((c) => c.metodo === "PUT")).toBe(false);
  });

  it("mostra os erros por campo que o servidor devolve", async () => {
    rotas({
      "GET /api/admin/config": RESPOSTA,
      "PUT /api/admin/config": () => {
        throw new ErroIA(400, "Configuração inválida.", undefined, {
          erro: "Configuração inválida.",
          campos: { model: "texto de até 100 caracteres" },
        });
      },
    });
    renderizar(<Geral />);
    fireEvent.change(await screen.findByLabelText("Modelo"), { target: { value: "m".repeat(120) } });
    fireEvent.click(screen.getByRole("button", { name: /Salvar configurações/ }));
    expect(await screen.findByText("texto de até 100 caracteres")).toBeTruthy();
    expect(screen.getByText("Configuração inválida.")).toBeTruthy();
  });

  it("Aceitar anexos manda attachments_enabled e os dias de guarda", async () => {
    const chamadas = rotas({
      "GET /api/admin/config": RESPOSTA,
      "PUT /api/admin/config": (c: { corpo: unknown }) => ({ config: { ...CONFIG, ...(c.corpo as object) } }),
    });
    renderizar(<Geral />);
    expect(await screen.findByDisplayValue("90")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Aceitar anexos"));
    fireEvent.change(screen.getByLabelText("Dias de guarda dos anexos"), { target: { value: "30" } });
    fireEvent.click(screen.getByRole("button", { name: /Salvar configurações/ }));
    await screen.findByText("Configurações salvas.");
    expect(chamadas.find((c) => c.metodo === "PUT")?.corpo).toEqual({ attachments_enabled: true, attachments_retention_days: 30 });
    expect((screen.getByLabelText("Aceitar anexos") as HTMLInputElement).checked).toBe(true);
  });

  it("o erro do teste de imagem aparece junto da chave Aceitar anexos", async () => {
    const msg = "O modelo gpt-x não leu a imagem de teste: o modelo não aceita imagem";
    rotas({
      "GET /api/admin/config": RESPOSTA,
      "PUT /api/admin/config": () => {
        throw new ErroIA(400, msg, undefined, { erro: msg, campos: ["attachments_enabled"] });
      },
    });
    renderizar(<Geral />);
    fireEvent.click(await screen.findByLabelText("Aceitar anexos"));
    fireEvent.click(screen.getByRole("button", { name: /Salvar configurações/ }));
    // no campo e no aviso geral do formulário
    await waitFor(() => expect(screen.getAllByText(msg)).toHaveLength(2));
    const erros = screen.getAllByText(msg);
    expect(erros.some((e) => e.id === "erro-attachments_enabled")).toBe(true);
    expect(screen.getByLabelText("Aceitar anexos").getAttribute("aria-describedby")).toBe("erro-attachments_enabled");
  });

  it("verifica os modelos e testa o modelo escolhido", async () => {
    const chamadas = rotas({
      "GET /api/admin/config": RESPOSTA,
      "GET /api/admin/modelos": {
        modelos: [{ id: "gpt-x" }, { id: "luna-mini" }],
        procurados: { luna: ["luna-mini"], sol: [] },
        aviso: "A lista vem da própria conta da OpenAI.",
      },
      "POST /api/admin/modelos/testar": { ok: true, resposta: "ok", latencia_ms: 321 },
    });
    renderizar(<Geral />);
    fireEvent.click(await screen.findByRole("button", { name: /Verificar modelos disponíveis/ }));
    expect(await screen.findByText((_, el) => el?.tagName === "P" && el.textContent === "luna: luna-mini")).toBeTruthy();
    expect(screen.getByText("não encontrado na conta")).toBeTruthy();
    expect(screen.getByText("A lista vem da própria conta da OpenAI.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Testar modelo/ }));
    expect(await screen.findByText(/Modelo respondeu em 321 ms/)).toBeTruthy();
    expect(chamadas.find((c) => c.caminho === "/api/admin/modelos/testar")?.corpo).toEqual({ model: "gpt-x", reasoning_effort: "" });
  });

  it("mudancas(): temperatura vazia vira null e inteiro inválido segue como texto", () => {
    expect(mudancas({ temperature: 0.5, max_tool_calls: 8 }, { temperature: "", max_tool_calls: "8" })).toEqual({ temperature: null });
    expect(mudancas({ max_tool_calls: 8 }, { max_tool_calls: "abc" })).toEqual({ max_tool_calls: "abc" });
  });
});
