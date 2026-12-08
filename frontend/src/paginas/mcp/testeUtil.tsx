import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import type { ReactElement } from "react";
import { vi } from "vitest";
import { mcp } from "./cliente";

/** Apoio dos testes do MCP externo (o módulo `cliente` é trocado por vi.mock em cada teste). */

export interface Chamada {
  metodo: string;
  caminho: string;
  corpo: unknown;
}

export type Rota = (c: Chamada) => unknown;

/** Responde às chamadas de `mcp()` pelo "MÉTODO caminho" (ou só o caminho sem a query). */
export function rotas(mapa: Record<string, Rota | unknown>): Chamada[] {
  const chamadas: Chamada[] = [];
  vi.mocked(mcp).mockImplementation((async (caminho: string, init: { method?: string; corpo?: unknown } = {}) => {
    const c: Chamada = { metodo: init.method || "GET", caminho, corpo: init.corpo };
    chamadas.push(c);
    const semQuery = caminho.split("?")[0];
    const chave = [`${c.metodo} ${caminho}`, `${c.metodo} ${semQuery}`].find((k) => k in mapa);
    if (!chave) return new Promise(() => {}); // sem rota: fica carregando
    const r = mapa[chave];
    return typeof r === "function" ? (r as Rota)(c) : r;
  }) as typeof mcp);
  return chamadas;
}

export function renderizar(ui: ReactElement) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  return render(<QueryClientProvider client={qc}>{ui}</QueryClientProvider>);
}
