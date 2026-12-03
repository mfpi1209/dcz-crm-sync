import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CartaoEnvio } from "./CartaoEnvio";
import type { Regua } from "./tipos";

const estado = { admin: true, finalTelefone: "1234" as string | null };
vi.mock("../ui/papel", () => ({ useAdmin: () => estado.admin }));
const chamadas: { rota: string; corpo?: unknown }[] = [];
vi.mock("../bruto", () => ({
  chamarBruto: async (rota: string, o?: { corpo: unknown }) => {
    if (rota === "orq/regua/modelos") return { ok: true, modelos: [{ nome: "m_prova", status: "APPROVED", corpo: "Oi" }], prontas: [{ id: "interno:t1", tipo: "interno", nome: "Boas-vindas", categoria: "", corpo: "Olá, tudo bem?", temArquivo: false }] };
    if (rota === "orq/regua/boletim-teste") return { ok: false };
    if (rota === "orq/regua/envios") return { ok: true, envios: { itens: [{ chave: "J000001:prova", jobId: "J000001", mensagem: "prova", estado: "indeterminada", motivo: "timeout", criadoEm: "2026-12-01T13:00:00Z" }] } };
    chamadas.push({ rota, corpo: o?.corpo });
    return { ok: true, previa: { modelo: "m_prova", canal: "canal1", texto: "Oi", contato: { nome: "Marcelo", finalTelefone: estado.finalTelefone } } };
  },
  erroDe: () => "erro",
}));
afterEach(() => {
  cleanup();
  chamadas.length = 0;
  estado.admin = true;
  estado.finalTelefone = "1234";
});

const regua = (r: object = { envio: "crm", canalId: "c", bloqueio: { ativo: true, numero: "76748", finalTelefone: "1234" }, mensagens: { prova: { ativa: false, modelo: "m_prova" } } }) => ({ fases: [], formas: [], editavel: { regua: r } }) as unknown as Regua;
const montar = (r = regua()) => render(<QueryClientProvider client={new QueryClient()}><CartaoEnvio regua={r} onAviso={() => undefined} /></QueryClientProvider>);

describe("Envio das mensagens", () => {
  it("testar mostra para quem vai e só envia depois de confirmar", async () => {
    montar();
    fireEvent.click(screen.getByRole("button", { name: /^Testar/ }));
    await screen.findByText(/para Marcelo, telefone com final 1234/);
    expect(chamadas).toEqual([{ rota: "orq/regua/testar", corpo: { mensagem: "prova" } }]);
    fireEvent.click(screen.getByRole("button", { name: "Enviar teste" }));
    await waitFor(() => expect(chamadas[1]?.corpo).toEqual({ mensagem: "prova", enviar: true }));
    expect(chamadas).toHaveLength(2);
  });
  it("troca pela mensagem pronta do CRM só depois de confirmar", async () => {
    montar();
    fireEvent.click(screen.getByRole("button", { name: "Trocar mensagem · Link da prova" }));
    fireEvent.click(await screen.findByRole("button", { name: "Mensagens prontas (1)" }));
    fireEvent.click(screen.getByRole("button", { name: "Boas-vindas" }));
    fireEvent.click(screen.getByRole("button", { name: "Usar esta mensagem" }));
    expect(chamadas).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Trocar mensagem" }));
    await waitFor(() => expect(chamadas[0]?.corpo).toEqual({ regua: { mensagens: { prova: { pronta: "interno:t1", prontaTexto: "Olá, tudo bem?" } } } }));
  });
  it("mensagem com botão do link não aceita mensagem pronta", async () => {
    montar(regua({ envio: "crm", mensagens: { prova: { modelo: "m_prova", botao: "{{x}}" } } }));
    fireEvent.click(screen.getByRole("button", { name: "Trocar mensagem · Link da prova" }));
    fireEvent.click(await screen.findByRole("button", { name: "Mensagens prontas (1)" }));
    fireEvent.click(screen.getByText("Não servem (1)"));
    fireEvent.click(screen.getByRole("button", { name: /Boas-vindas.*precisa do botão/ }));
    expect((screen.getByRole("button", { name: "Usar esta mensagem" }) as HTMLButtonElement).disabled).toBe(true);
  });
  it("sem saber o telefone do contato, não oferece o envio", async () => {
    estado.finalTelefone = null;
    montar();
    fireEvent.click(screen.getByRole("button", { name: /^Testar/ }));
    await screen.findByRole("alert");
    expect(screen.queryByRole("button", { name: "Enviar teste" })).toBeNull();
  });
  it("direto com bloqueio diz que só o negócio recebe; liberado, avisa que são todos", async () => {
    const r = montar();
    fireEvent.click(screen.getByRole("button", { name: "Mudar para Direto" }));
    expect(screen.getByText(/só para o negócio 76748/)).toBeTruthy();
    expect(chamadas).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Mudar" }));
    await waitFor(() => expect(chamadas[0]?.corpo).toEqual({ regua: { envio: "direto" } }));
    r.unmount();
    montar(regua({ envio: "crm", bloqueio: { ativo: false, numero: "", finalTelefone: "" }, mensagens: { prova: { modelo: "m" } } }));
    expect(screen.getByText("Liberado para todos")).toBeTruthy();
    expect((screen.getByRole("button", { name: /^Testar/ }) as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Mudar para Direto" }));
    expect(screen.getByText(/TODOS os alunos/)).toBeTruthy();
  });
  it("define o negócio liberado e só libera todos com confirmação", async () => {
    montar(regua({ envio: "crm", mensagens: { prova: { modelo: "m" } } }));
    expect(screen.getByText("Bloqueado: ninguém recebe")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Número do negócio liberado"), { target: { value: " 76748 " } });
    fireEvent.click(screen.getByRole("button", { name: "Só este negócio" }));
    await waitFor(() => expect(chamadas[0]).toEqual({ rota: "orq/regua/bloqueio", corpo: { negocio: "76748" } }));
    fireEvent.click(screen.getByRole("button", { name: "Liberar todos" }));
    expect(chamadas).toHaveLength(1);
    const bs = screen.getAllByRole("button", { name: "Liberar todos" });
    fireEvent.click(bs[bs.length - 1]);
    await waitFor(() => expect(chamadas[1]?.corpo).toEqual({ liberarTodos: true, confirmo: true }));
  });
  it("envio incerto pode ser reenviado com confirmação", async () => {
    montar();
    fireEvent.click(await screen.findByRole("button", { name: "Reenviar" }));
    fireEvent.click(screen.getByRole("button", { name: "Conferi, reenviar" }));
    await waitFor(() => expect(chamadas[0]).toEqual({ rota: "orq/regua/reenviar", corpo: { chave: "J000001:prova", confirmo: true } }));
  });
  it("quem só opera não vê ações; serviço antigo não mostra o cartão", () => {
    estado.admin = false;
    const r = montar();
    expect(screen.queryAllByRole("button")).toHaveLength(0);
    r.unmount();
    montar(regua({ mensagens: {} }));
    expect(screen.queryByRole("region", { name: "Envio das mensagens" })).toBeNull();
  });
});
