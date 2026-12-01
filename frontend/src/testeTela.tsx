import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { vi } from "vitest";
import { App, FUTURO_ROUTER } from "./App";
import type { Me } from "./me";

/** Apoio dos testes de tela: usuário falso, resposta JSON e a tela montada dentro do App. */

export function usuario(pagina: string, admin = true, paginas: string[] = ["dashboard", pagina]): Me {
  return {
    user_id: 1,
    username: "adm",
    role: admin ? "admin" : "viewer",
    categoria: null,
    display_name: "Adm",
    nav: {
      is_admin: admin,
      is_comercial: false,
      is_suporte_comercial: false,
      pagina_inicial: "dashboard",
      paginas,
      secoes: {},
      grupos: {},
    },
  };
}

export function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

export interface Chamada {
  url: string;
  metodo: string;
  corpo: string | null;
  /** Corpo multipart (upload), quando a tela envia FormData. */
  formulario?: FormData | null;
}

/** Monta o App na rota da tela; `resposta` atende as APIs da tela (devolve undefined para 404). */
export function abrirTela(
  pagina: string,
  resposta: (c: Chamada) => Response | undefined,
  admin = true,
  paginasDoUsuario?: string[],
  extraMe?: Partial<Me>,
) {
  const chamadas: Chamada[] = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const c: Chamada = {
      url: String(entrada),
      metodo: (init?.method ?? "GET").toUpperCase(),
      corpo: typeof init?.body === "string" ? init.body : null,
    };
    if (init?.body instanceof FormData) c.formulario = init.body;
    chamadas.push(c);
    if (c.url === "/api/me") return json({ ...usuario(pagina, admin, paginasDoUsuario), ...extraMe });
    if (c.url === "/api/me/fixadas") return json({ fixadas: [], mais_usadas: [] });
    if (c.url === "/api/avisos/nao-lidos") return resposta(c) ?? json({ count: 0 });
    return resposta(c) ?? json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={[`/${pagina}`]} future={FUTURO_ROUTER}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return chamadas;
}
