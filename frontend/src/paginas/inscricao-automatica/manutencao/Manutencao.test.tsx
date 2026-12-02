import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, FUTURO_ROUTER } from "../../../App";
import type { Me } from "../../../me";

vi.mock("../../../rastreio", () => ({ registrarAcesso: vi.fn() }));

const json = (c: unknown, status = 200) => new Response(JSON.stringify(c), { status, headers: { "Content-Type": "application/json" } });

function me(admin: boolean): Me {
  const paginas = admin ? ["inscricao_automatica", "inscricao_automatica_admin"] : ["inscricao_automatica"];
  return {
    user_id: 1, username: "ana@eduit.com.br", role: "comercial", categoria: null, display_name: "Ana",
    nav: { is_admin: admin, is_comercial: true, is_suporte_comercial: false, pagina_inicial: "inscricao_automatica", paginas, secoes: { comercial: true }, grupos: { comercial: paginas } },
  };
}

const DIAG = {
  ok: true,
  id: "d1",
  status: "concluido",
  modelo: "claude-x",
  eventos: [{ em: "2026-11-30T10:00:00Z", tipo: "ferramenta", texto: "vtex.orders" }],
  aplicadas: [],
  diagnostico: {
    categoria: "cupom_campanha",
    confianca: "alta",
    resumo: "Cupom vencido",
    causa: "A campanha acabou",
    evidencias: ["HTTP 400 no cupom"],
    acoes: [
      { tipo: "reexecutar", titulo: "Reexecutar em ensaio", motivo: "Conferir", motor: "http", modo: "ensaio" },
      { tipo: "conferir_manual", titulo: "Conferir no SIAA", motivo: "Manual" },
    ],
  },
};

interface Op {
  admin?: boolean;
  caminho?: string;
  iaSemChave?: boolean;
  agente404?: boolean;
}
let chamadas: { metodo: string; url: string; corpo?: Record<string, unknown> }[];
let logs: string[];

function Local() {
  const l = useLocation();
  return <output data-testid="local">{l.pathname + l.search}</output>;
}

function abrir(o: Op = {}) {
  chamadas = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    if (url === "/api/me") return json(me(!!o.admin));
    const rota = url.replace("/api/inscricao-auto/", "");
    const metodo = init?.method ?? "GET";
    chamadas.push({ metodo, url: rota, corpo: init?.body ? JSON.parse(String(init.body)) : undefined });
    if (rota === "orq/automacao") return json({ ok: true, automacao: { ligada: true } });
    if (rota === "orq/health") return json({ ok: true, modo: "real", simulacao: false });
    if (rota === "manutencao")
      return json({
        ok: true,
        ia: o.iaSemChave ? { credencial: false } : { credencial: true, chave: "sk-ant-…9f3a", modelo: "claude-x" },
        problemas: [{ id: "J000001", criadoEm: "2026-11-30T10:00:00Z", nome: "Ana Souza", curso: "Administração", polo: "SP", modo: "real", motor: "http", status: "FALHA", erro: "timeout" }],
        diagnosticos: [{ id: "d1", email: "ana@exemplo.com", status: "concluido", resumo: "Cupom vencido" }],
      });
    if (rota === "manutencao/diagnosticos/d1") return json(DIAG);
    if (rota === "manutencao/diagnosticos" && metodo === "POST") return json({ ok: true, id: "d1" });
    if (rota === "manutencao/aplicar") return json({ ok: true, jobId: "00000000-0000-0000-0000-000000000001", modo: "ensaio", motor: "http" });
    if (rota === "manutencao/ia" && metodo === "PUT") return json({ ok: true, credencial: true, chave: "sk-ant-…1234" });
    if (rota === "orq/agente/verificar") return json({ ok: true });
    if (rota === "orq/agente") return o.agente404 ? json({ error: "sem agente" }, 404) : json({ ok: true, agente: { rodando: false, abrirPr: true, ultima: { em: new Date().toISOString(), ok: false, checks: [{ nome: "api", ok: false, achados: 1 }], achados: [{ tipo: "api_mudou", alvo: "orderForm", detalhe: { faltando: ["x"], status: 200 } }] }, historico: [] } });
    if (rota.startsWith("orq/eventos")) return json({ eventos: [{ em: "2026-11-30T10:00:00Z", nivel: "erro", mensagem: "Disjuntor abriu" }] });
    return json({}, 404);
  });
  vi.spyOn(console, "log").mockImplementation((...a) => void logs.push(a.join(" ")));
  vi.spyOn(console, "error").mockImplementation((...a) => void logs.push(a.join(" ")));
  vi.spyOn(console, "warn").mockImplementation((...a) => void logs.push(a.join(" ")));
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={[o.caminho ?? "/inscricao_automatica/manutencao"]} future={FUTURO_ROUTER}>
        <App />
        <Local />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  logs = [];
});
logs = [];

const seletor = () => screen.getByRole("navigation", { name: "Seções da manutenção" });

describe("Manutenção: sub-rotas na URL", () => {
  it("o índice vai para problemas e o seletor reflete a URL", async () => {
    abrir();
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/manutencao/problemas"));
    expect(within(seletor()).getAllByRole("link").map((l) => l.textContent)).toEqual(["Problemas", "Diagnóstico IA", "Chave da IA", "Agente", "Eventos"]);
    expect(within(seletor()).getByRole("link", { name: "Problemas" }).getAttribute("aria-current")).toBe("page");
    expect(await screen.findByText("Ana Souza")).toBeTruthy();
  });

  it.each([
    ["diagnostico-ia", "Diagnóstico IA", /Escolha um problema/],
    ["chave-ia", "Chave da IA", /O diagnóstico usa o Claude/],
    ["agente", "Agente", /O agente confere/],
    ["eventos", "Eventos", null],
  ])("deep link %s marca a sub-aba e mostra o conteúdo", async (sub, nome, texto) => {
    abrir({ caminho: `/inscricao_automatica/manutencao/${sub}` });
    const link = await within(await screen.findByRole("navigation", { name: "Seções da manutenção" })).findByRole("link", { name: nome });
    expect(link.getAttribute("aria-current")).toBe("page");
    if (texto) expect(await screen.findByText(texto)).toBeTruthy();
    else expect(await screen.findByText("Disjuntor abriu")).toBeTruthy();
  });

  it("clicar numa sub-aba muda a URL", async () => {
    abrir();
    fireEvent.click(await within(await screen.findByRole("navigation", { name: "Seções da manutenção" })).findByRole("link", { name: "Eventos" }));
    expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/manutencao/eventos");
  });

  it("sub-rota desconhecida volta para problemas", async () => {
    abrir({ caminho: "/inscricao_automatica/manutencao/xyz" });
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/manutencao/problemas"));
  });
});

describe("Manutenção: problemas e diagnóstico", () => {
  it("Diagnosticar abre o diagnóstico na URL com o id", async () => {
    abrir();
    fireEvent.click(await screen.findByRole("button", { name: /Diagnosticar: Ana Souza/ }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/manutencao/diagnostico-ia?id=d1"));
    expect(chamadas.find((c) => c.url === "manutencao/diagnosticos")?.corpo).toEqual({ jobId: "J000001" });
    expect(await screen.findByText("Cupom vencido", { selector: "p" })).toBeTruthy();
  });

  it("confirma antes de aplicar o diagnóstico (admin) e só então chama o serviço", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/manutencao/diagnostico-ia?id=d1" });
    fireEvent.click(await screen.findByRole("button", { name: "Aplicar: Reexecutar em ensaio" }));
    const dlg = await screen.findByRole("dialog", { name: 'Aplicar "Reexecutar em ensaio"?' });
    expect(chamadas.some((c) => c.url === "manutencao/aplicar")).toBe(false);
    // Voltar não aplica
    fireEvent.click(within(dlg).getByRole("button", { name: "Voltar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(chamadas.some((c) => c.url === "manutencao/aplicar")).toBe(false);
    // Esc também não
    fireEvent.click(screen.getByRole("button", { name: "Aplicar: Reexecutar em ensaio" }));
    fireEvent.keyDown(await screen.findByRole("dialog"), { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(chamadas.some((c) => c.url === "manutencao/aplicar")).toBe(false);
    // Confirmar aplica e leva para a Nova inscrição acompanhando a execução
    fireEvent.click(screen.getByRole("button", { name: "Aplicar: Reexecutar em ensaio" }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Aplicar" }));
    await waitFor(() => expect(chamadas.find((c) => c.url === "manutencao/aplicar")?.corpo).toEqual({ diagId: "d1", indice: 0 }));
    await waitFor(() => expect(screen.getByTestId("local").textContent).toBe("/inscricao_automatica/nova-inscricao?job=00000000-0000-0000-0000-000000000001"));
  });

  it("operador não vê Aplicar; ação manual fica desabilitada", async () => {
    abrir({ caminho: "/inscricao_automatica/manutencao/diagnostico-ia?id=d1" });
    await screen.findByText("Reexecutar em ensaio");
    expect(screen.queryByRole("button", { name: /Aplicar:/ })).toBeNull();
    expect(screen.getByText("Aplicar é de quem administra.")).toBeTruthy();
    expect((screen.getByRole("button", { name: "Manual" }) as HTMLButtonElement).disabled).toBe(true);
  });
});

describe("Manutenção: chave da IA", () => {
  it("campo de senha; operador não vê o formulário, só a máscara do servidor", async () => {
    abrir({ caminho: "/inscricao_automatica/manutencao/chave-ia" });
    expect(await screen.findByText(/IA configurada · chave sk-ant-…9f3a · modelo claude-x/)).toBeTruthy();
    expect(screen.queryByLabelText("Chave da API da Anthropic")).toBeNull();
    expect(screen.getByText("Cadastrar ou trocar a chave é de quem administra.")).toBeTruthy();
  });

  it("admin: salvar pede confirmação, envia a chave uma vez, apaga o campo e não registra em log", async () => {
    const SEGREDO = "sk-ant-api03-SEGREDO-DE-TESTE";
    abrir({ admin: true, caminho: "/inscricao_automatica/manutencao/chave-ia" });
    const campo = (await screen.findByLabelText("Chave da API da Anthropic")) as HTMLInputElement;
    expect(campo.type).toBe("password");
    expect(screen.queryByRole("button", { name: /Mostrar chave/ })).toBeNull();
    fireEvent.change(campo, { target: { value: SEGREDO } });
    fireEvent.click(screen.getByRole("button", { name: /Salvar/ }));
    const dlg = await screen.findByRole("dialog", { name: "Salvar a chave da IA?" });
    expect(chamadas.some((c) => c.url === "manutencao/ia")).toBe(false);
    expect(dlg.textContent).not.toContain(SEGREDO);
    fireEvent.click(within(dlg).getByRole("button", { name: "Salvar chave" }));
    expect(await screen.findByText("Chave salva (sk-ant-…1234).")).toBeTruthy();
    expect(chamadas.filter((c) => c.url === "manutencao/ia")).toHaveLength(1);
    expect(chamadas.find((c) => c.url === "manutencao/ia")!.corpo).toEqual({ chave: SEGREDO });
    expect((screen.getByLabelText("Chave da API da Anthropic") as HTMLInputElement).value).toBe("");
    expect(document.body.textContent).not.toContain(SEGREDO);
    expect(logs.join("\n")).not.toContain(SEGREDO);
  });
});

describe("Manutenção: agente", () => {
  it("operador vê o resultado mas não os botões", async () => {
    abrir({ caminho: "/inscricao_automatica/manutencao/agente" });
    expect(await screen.findByText("A loja mudou uma resposta da API")).toBeTruthy();
    expect(screen.queryByRole("button", { name: /Verificar/ })).toBeNull();
  });

  it("admin confirma antes de verificar", async () => {
    abrir({ admin: true, caminho: "/inscricao_automatica/manutencao/agente" });
    await screen.findByText("A loja mudou uma resposta da API");
    fireEvent.click(screen.getByRole("button", { name: "Verificar e corrigir" }));
    const dlg = await screen.findByRole("dialog", { name: "Verificar e corrigir?" });
    expect(chamadas.some((c) => c.url.startsWith("orq/agente/verificar"))).toBe(false);
    fireEvent.click(within(dlg).getByRole("button", { name: "Verificar e corrigir" }));
    await waitFor(() => expect(chamadas.some((c) => c.url === "orq/agente/verificar?corrigir=true" && c.metodo === "POST")).toBe(true));
  });

  it("agente inativo (404) avisa sem erro", async () => {
    abrir({ caminho: "/inscricao_automatica/manutencao/agente", agente404: true });
    expect(await screen.findByText("O agente de manutenção não está ativo neste serviço.")).toBeTruthy();
  });
});
