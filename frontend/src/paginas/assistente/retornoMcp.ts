/**
 * Volta do login OAuth de uma integração MCP (ex.: Bwipo). O serviço redireciona para
 * /app/assistente_ia?mcp=conectado ou ?mcp=erro&motivo=..., e a tela abre direto em
 * Gestão → Integrações mostrando o resultado.
 */
export interface RetornoMcp {
  ok: boolean;
  motivo: string;
}

export function retornoMcp(): RetornoMcp | null {
  const q = new URLSearchParams(window.location.search);
  const s = q.get("mcp");
  if (s !== "conectado" && s !== "erro") return null;
  return { ok: s === "conectado", motivo: (q.get("motivo") ?? "").slice(0, 300) };
}

/** Tira ?mcp= da barra de endereço para o aviso não voltar ao recarregar. */
export function limparRetornoMcp(): void {
  const u = new URL(window.location.href);
  if (!u.searchParams.has("mcp")) return;
  u.searchParams.delete("mcp");
  u.searchParams.delete("motivo");
  window.history.replaceState(window.history.state, "", u.pathname + u.search + u.hash);
}

/** Saída para a tela de login do CRM (objeto para os testes poderem trocar). */
export const navegacao = {
  ir(url: string): void {
    window.location.assign(url);
  },
};
