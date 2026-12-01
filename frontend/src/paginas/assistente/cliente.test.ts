import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({ api: vi.fn() }));
vi.mock("../../api", async (orig) => {
  const real = await orig<typeof import("../../api")>();
  return { ...real, api: mocks.api };
});

import { acompanhar, ENDERECO_SEM_SERVICO, ErroIA, esquecerSessao, ia } from "./cliente";

const SESSAO = { ativo: true, token: "tok", expira_em_s: 300, url: "/ai" };

beforeEach(() => {
  esquecerSessao();
  mocks.api.mockResolvedValue(SESSAO);
});
afterEach(() => {
  vi.unstubAllGlobals();
});

describe("cliente do assistente", () => {
  it("200 com HTML (o /ai caiu no painel ou no proxy) vira erro claro, não dados vazios", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("<!DOCTYPE html><html></html>", {
      status: 200, headers: { "Content-Type": "text/html" },
    })));
    const erro = (await ia("/api/eu").catch((e) => e)) as ErroIA;
    expect(erro).toBeInstanceOf(ErroIA);
    expect(erro.message).toBe(ENDERECO_SEM_SERVICO);
    expect(erro.status).toBe(502);
  });

  it("resposta JSON normal continua passando, com o token do painel", async () => {
    const f = vi.fn(async () => new Response(JSON.stringify({ ok: 1 }), {
      status: 200, headers: { "Content-Type": "application/json" },
    }));
    vi.stubGlobal("fetch", f);
    expect(await ia("/api/eu")).toEqual({ ok: 1 });
    const [url, init] = f.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/ai/api/eu");
    expect((init.headers as Record<string, string>).Authorization).toBe("Bearer tok");
  });

  it("streaming que não é SSE para na hora com o mesmo aviso (sem ficar tentando)", async () => {
    const f = vi.fn(async () => new Response("<html>nao encontrado</html>", {
      status: 200, headers: { "Content-Type": "text/html" },
    }));
    vi.stubGlobal("fetch", f);
    const erro = (await acompanhar("r1", () => {}).catch((e) => e)) as ErroIA;
    expect(erro).toBeInstanceOf(ErroIA);
    expect(erro.message).toBe(ENDERECO_SEM_SERVICO);
    expect(f).toHaveBeenCalledTimes(1);
  });
});
