import { cleanup, fireEvent, screen } from "@testing-library/react";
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
