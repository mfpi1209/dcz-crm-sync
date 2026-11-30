import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../App";
import type { Me } from "../../me";

vi.mock("../../rastreio", () => ({ registrarAcesso: vi.fn() }));

function json(corpo: unknown, status = 200) {
  return new Response(JSON.stringify(corpo), { status, headers: { "Content-Type": "application/json" } });
}

function me(paginas: string[] = ["inscricao_automatica"]): Me {
  return {
    user_id: 1,
    username: "ana@eduit.com.br",
    role: "comercial",
    categoria: null,
    display_name: "Ana Souza",
    nav: {
      is_admin: false,
      is_comercial: true,
      is_suporte_comercial: false,
      pagina_inicial: "inscricao_automatica",
      paginas,
      secoes: { comercial: true },
      grupos: { comercial: paginas },
    },
  };
}

interface Opcoes {
  caminho?: string;
  paginas?: string[];
  ligada?: boolean;
  modo?: "real" | "ensaio";
  simulacao?: boolean;
  falha?: boolean;
}

let chamadas: string[];

function Local() {
  return <output data-testid="local">{useLocation().pathname + useLocation().search}</output>;
}

function abrir(o: Opcoes = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada) => {
    const url = String(entrada);
    if (url === "/api/me") return json(me(o.paginas));
    if (url.startsWith("/api/inscricao-auto/")) {
      chamadas.push(url);
      if (o.falha) return json({ error: "serviço fora do ar" }, 502);
      if (url.endsWith("orq/automacao")) {
        return json({ ok: true, automacao: { ligada: o.ligada ?? true, desde: null, falhasSeguidas: 0 } });
      }
      if (url.endsWith("orq/health")) return json({ ok: true, modo: o.modo ?? "real", simulacao: o.simulacao ?? false });
    }
    return json({}, 404);
  });
  const cliente = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={cliente}>
      <MemoryRouter initialEntries={[o.caminho ?? "/inscricao_automatica"]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const NOMES_ABAS = ["Visão geral", "Fila", "Nova inscrição", "Régua", "Relatórios", "Manutenção", "Configuração"];

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Inscrição - Automática (casca)", () => {
  it("redireciona para visao-geral e mostra as 7 abas", async () => {
    abrir();
    const nav = await screen.findByRole("navigation", { name: "Inscrição - Automática" });
    expect(within(nav).getAllByRole("link")).toHaveLength(7);
    for (const nome of NOMES_ABAS) expect(within(nav).getByRole("link", { name: new RegExp(nome) })).toBeTruthy();
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/visao-geral"));
    expect(within(nav).getByRole("link", { name: /Visão geral/ }).getAttribute("aria-current")).toBe("page");
    expect(screen.getByText("Leads do CRM Bwipo inscritos na loja com vínculo no SIAA.")).toBeTruthy();
  });

  it("abas ainda não migradas apontam para a tela atual", async () => {
    abrir({ caminho: "/inscricao_automatica/configuracao" });
    expect(await screen.findByText("Esta aba ainda está na tela atual")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Abrir na tela atual" }).getAttribute("href")).toBe("/#inscricao_automatica");
  });

  it("deep link com sub-rota marca a aba certa e mantém título da página", async () => {
    abrir({ caminho: "/inscricao_automatica/fila?status=falhas" });
    const nav = await screen.findByRole("navigation", { name: "Inscrição - Automática" });
    const fila = within(nav).getByRole("link", { name: /Fila/ });
    expect(fila.getAttribute("aria-current")).toBe("page");
    // Link absoluto: dentro da rota com splat, "fila" relativo viraria /fila/fila.
    expect(fila.getAttribute("href")).toBe("/inscricao_automatica/fila");
    expect(within(nav).getByRole("link", { name: /Visão geral/ }).getAttribute("aria-current")).toBeNull();
    expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/fila?status=falhas");
    // A barra de cima continua com o título da tela (useMatch com sub-rota).
    expect(screen.getAllByText("Inscrição - Automática").length).toBeGreaterThan(1);
  });

  it("aceita sub-rotas dentro da aba", async () => {
    abrir({ caminho: "/inscricao_automatica/regua/modelos" });
    const nav = await screen.findByRole("navigation", { name: "Inscrição - Automática" });
    expect(within(nav).getByRole("link", { name: /Régua/ }).getAttribute("aria-current")).toBe("page");
  });

  it("selo mostra ligada · modo real, em verde", async () => {
    abrir();
    const selo = await screen.findByText("Automação CRM Bwipo: ligada · modo real");
    expect(selo.getAttribute("data-tom")).toBe("ok");
    expect(selo.getAttribute("title")).toContain("CRM Bwipo");
  });

  it("selo desligada fica vermelho e simulação aparece no modo", async () => {
    abrir({ ligada: false, simulacao: true });
    const selo = await screen.findByText("Automação CRM Bwipo: desligada · modo simulação");
    expect(selo.getAttribute("data-tom")).toBe("erro");
  });

  it("papel muda conforme inscricao_automatica_admin", async () => {
    abrir();
    expect(await screen.findByText("Você opera")).toBeTruthy();
    cleanup();
    abrir({ paginas: ["inscricao_automatica", "inscricao_automatica_admin"] });
    expect(await screen.findByText("Você administra")).toBeTruthy();
  });

  it("Atualizar consulta a API de novo", async () => {
    // Numa aba ainda não migrada: só as duas consultas da casca.
    abrir({ caminho: "/inscricao_automatica/configuracao" });
    await screen.findByText("Automação CRM Bwipo: ligada · modo real");
    const antes = chamadas.length;
    expect(antes).toBe(2); // sem remontar ao redirecionar do índice para a primeira aba
    fireEvent.click(screen.getByRole("button", { name: /Atualizar/ }));
    await waitFor(() => expect(chamadas.length).toBe(antes + 2));
  });

  it("erro na API mostra aviso no cabeçalho sem derrubar as abas", async () => {
    abrir({ falha: true });
    expect(await screen.findByText(/Não consegui consultar o serviço agora \(serviço fora do ar\)/)).toBeTruthy();
    const nav = screen.getByRole("navigation", { name: "Inscrição - Automática" });
    expect(within(nav).getAllByRole("link")).toHaveLength(7);
    expect(screen.getByText("Automação: —")).toBeTruthy();
  });
});
