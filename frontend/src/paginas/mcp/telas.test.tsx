import { cleanup, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../../testeTela";
import { TELAS_NOVAS } from "../../telas";
import { TITULOS } from "../../titulos";
import { esquecerSessao } from "./cliente";

/** As duas telas do MCP externo registradas no front novo, de ponta a ponta (painel → token → serviço). */

const SESSAO = { ativo: true, token: "tok", expira_em_s: 300, url: "https://mcp.exemplo", mcp_url: "https://mcp.exemplo/mcp" };
const EU = { id: 1, nome: "Adm", perfil: "admin", role: "admin", acesso: true, admin: true, pode_automacao: false, mcp_url: "https://mcp.exemplo/mcp", servico_ativo: true };

beforeEach(() => esquecerSessao());
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("registro das telas do MCP", () => {
  it("as duas telas estão no TELAS_NOVAS com nome", () => {
    expect(TELAS_NOVAS.mcp_gestao).toBeTruthy();
    expect(TELAS_NOVAS.mcp_conexoes).toBeTruthy();
    expect(TITULOS.mcp_gestao).toBe("Gerenciamento MCP");
    expect(TITULOS.mcp_conexoes).toBe("Minhas conexões MCP");
  });

  it("/app/mcp_conexoes pede o token ao painel e chama o serviço com ele", async () => {
    const chamadas = abrirTela(
      "mcp_conexoes",
      (c) => {
        if (c.url === "/api/mcp/sessao") return json(SESSAO);
        if (c.url === "https://mcp.exemplo/admin/api/eu") return json({ ...EU, admin: false, acesso: false });
        if (c.url.startsWith("https://mcp.exemplo/admin/api/")) return json({ conexoes: [], acoes: [], plataformas: [], recursos: {}, ferramentas: [], mcp_url: "" });
        return undefined;
      },
      false,
      ["dashboard", "mcp_conexoes"],
    );
    expect(await screen.findByText("Seu usuário ainda não está liberado para o MCP.")).toBeTruthy();
    expect(chamadas.filter((c) => c.url === "/api/mcp/sessao")).toHaveLength(1);
  });

  it("/app/mcp_gestao abre para admin", async () => {
    abrirTela("mcp_gestao", (c) => {
      if (c.url === "/api/mcp/sessao") return json(SESSAO);
      if (c.url === "https://mcp.exemplo/admin/api/eu") return json(EU);
      if (c.url === "https://mcp.exemplo/admin/api/painel")
        return json({
          numeros: { liberados: 0, conexoes: 0, chamadas_24h: 0, negadas_24h: 0, erros_24h: 0, pendentes: 0, clientes: 0 },
          top_ferramentas: [],
          por_plataforma: [],
          servico_ativo: true,
        });
      return undefined;
    });
    expect(await screen.findByRole("navigation", { name: "Abas do gerenciamento MCP" })).toBeTruthy();
    expect(await screen.findByRole("group", { name: "Usuários liberados" })).toBeTruthy();
  });

  it("MCP desligado no painel: a tela mostra o aviso do painel", async () => {
    abrirTela("mcp_gestao", (c) => (c.url === "/api/mcp/sessao" ? json({ ativo: false, error: "O MCP externo está desligado." }, 404) : undefined));
    expect(await screen.findByText("O MCP externo está desligado.")).toBeTruthy();
  });

  it("sem a tela no /api/me (flag desligada), a rota não abre", async () => {
    abrirTela("mcp_conexoes", () => undefined, false, ["dashboard"]);
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
  });
});
