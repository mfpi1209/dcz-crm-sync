import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { navegador } from "../../api";
import { ErroMcp, esquecerSessao, mcp, pedeFrase, relogio } from "./cliente";

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

const SESSAO = { ativo: true, token: "tok-1", expira_em_s: 300, url: "https://mcp.exemplo/", mcp_url: "https://mcp.exemplo/mcp" };

let agora = 1_000_000;
beforeEach(() => {
  esquecerSessao();
  agora = 1_000_000;
  relogio.agora = () => agora;
});
afterEach(() => {
  vi.restoreAllMocks();
});

describe("cliente do MCP", () => {
  it("pega o token no painel e chama o serviço em /admin/api com Bearer", async () => {
    const f = vi.spyOn(globalThis, "fetch").mockImplementation(async (u) => (String(u) === "/api/mcp/sessao" ? json(SESSAO) : json({ ok: 1 })));
    const r = await mcp<{ ok: number }>("/eu");
    expect(r).toEqual({ ok: 1 });
    const [url, init] = f.mock.calls[1];
    expect(url).toBe("https://mcp.exemplo/admin/api/eu");
    expect((init?.headers as Record<string, string>).Authorization).toBe("Bearer tok-1");
    expect(init?.credentials).toBe("omit");
  });

  it("reaproveita o token e renova 60 s antes de vencer", async () => {
    let n = 0;
    const f = vi.spyOn(globalThis, "fetch").mockImplementation(async (u) =>
      String(u) === "/api/mcp/sessao" ? json({ ...SESSAO, token: `tok-${++n}` }) : json({}),
    );
    await mcp("/eu");
    await mcp("/eu");
    expect(f.mock.calls.filter((c) => c[0] === "/api/mcp/sessao")).toHaveLength(1);
    agora += 241_000; // passou de 300 - 60 s
    await mcp("/eu");
    expect(f.mock.calls.filter((c) => c[0] === "/api/mcp/sessao")).toHaveLength(2);
    const ultima = f.mock.calls[f.mock.calls.length - 1][1];
    expect((ultima?.headers as Record<string, string>).Authorization).toBe("Bearer tok-2");
  });

  it("com 401 do serviço, renova o token uma vez e repete", async () => {
    let n = 0;
    let chamadasServico = 0;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (u) => {
      if (String(u) === "/api/mcp/sessao") return json({ ...SESSAO, token: `tok-${++n}` });
      chamadasServico += 1;
      return chamadasServico === 1 ? json({ erro: "Sessão do painel inválida ou vencida." }, 401) : json({ ok: true });
    });
    expect(await mcp("/painel")).toEqual({ ok: true });
    expect(n).toBe(2);
  });

  it("erro do serviço vira ErroMcp com a mensagem {erro}", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (u) =>
      String(u) === "/api/mcp/sessao" ? json(SESSAO) : json({ erro: "Confirmação reforçada: digite CONFIRMAR." }, 400),
    );
    const e = (await mcp("/credenciais", { method: "POST", corpo: {} }).catch((x) => x)) as ErroMcp;
    expect(e).toBeInstanceOf(ErroMcp);
    expect(e.status).toBe(400);
    expect(e.message).toBe("Confirmação reforçada: digite CONFIRMAR.");
    expect(pedeFrase(e)).toBe(true);
  });

  it("MCP desligado no painel (404) e Entrar como (403) mostram a mensagem do painel", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(json({ ativo: false, error: "O MCP externo está desligado." }, 404));
    await expect(mcp("/eu")).rejects.toThrow("O MCP externo está desligado.");
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(json({ ativo: false, error: 'Você está usando "Entrar como".' }, 403));
    await expect(mcp("/eu")).rejects.toThrow('Você está usando "Entrar como".');
  });

  it("sem login no painel vai para o login", async () => {
    const ir = vi.spyOn(navegador, "irPara").mockImplementation(() => {});
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(json({ error: "Não autenticado" }, 401));
    await expect(mcp("/eu")).rejects.toThrow("Sessão expirada");
    expect(ir).toHaveBeenCalledWith("/login");
  });
});
