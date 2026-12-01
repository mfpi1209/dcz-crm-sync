import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const siaa = (c: Chamada) => c.url.startsWith("/siaa-sessao/");
const api = (r: (c: Chamada) => Response) => (c: Chamada) => (siaa(c) ? r(c) : undefined);
const cartao = (n: string) => screen.getByRole("region", { name: n });
const colar = (n: string, v: string) => fireEvent.change(screen.getByLabelText(`cURL ${n}`), { target: { value: v } });
const botao = (acao: string, n: string) => fireEvent.click(screen.getByRole("button", { name: `${acao} ${n}` }));

describe("Atualizar sessão SIAA", () => {
  it("ao abrir não chama nada e mostra os três cartões", async () => {
    const c = abrirTela("siaa_sessao", () => undefined);
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    expect(cartao("Financeiro (Tesouraria)")).toBeTruthy();
    expect(cartao("Consulta de inscrições")).toBeTruthy();
    expect(c.filter(siaa)).toEqual([]);
  });

  it("campo vazio: avisa e não chama", async () => {
    const c = abrirTela("siaa_sessao", api(() => json({ ok: true })));
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    botao("Testar", "Acadêmico");
    expect(within(cartao("Acadêmico")).getByText("Cole o cURL antes de testar.")).toBeTruthy();
    botao("Salvar", "Acadêmico");
    expect(within(cartao("Acadêmico")).getByText("Cole o cURL antes de salvar.")).toBeTruthy();
    expect(c.filter(siaa)).toEqual([]);
  });

  it("testar módulo comum: POST certo e mensagem de sessão viva", async () => {
    const c = abrirTela("siaa_sessao", api(() => json({ ok: true, alive: true })));
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    colar("Acadêmico", "  curl x  ");
    botao("Testar", "Acadêmico");
    expect(await within(cartao("Acadêmico")).findByText("Sessão respondeu com sucesso (HTTP 200).")).toBeTruthy();
    expect(within(cartao("Acadêmico")).getByText("VIVO")).toBeTruthy();
    const ch = c.filter(siaa);
    expect(ch.length).toBe(1);
    expect(ch[0]).toMatchObject({ url: "/siaa-sessao/testar", metodo: "POST" });
    expect(JSON.parse(ch[0].corpo!)).toEqual({ module: "academico", cookie: "curl x" });
  });

  it("testar módulo comum morto", async () => {
    abrirTela("siaa_sessao", api(() => json({ ok: true, alive: false, status: 302 })));
    await screen.findByRole("region", { name: "Financeiro (Tesouraria)" }, { timeout: 5000 });
    colar("Financeiro (Tesouraria)", "c");
    botao("Testar", "Financeiro (Tesouraria)");
    expect(await screen.findByText("Sessão morta (HTTP 302). Cole um cURL novo.")).toBeTruthy();
    expect(within(cartao("Financeiro (Tesouraria)")).getByText("MORTO")).toBeTruthy();
  });

  it("testar inscrições: classes de resposta", async () => {
    let resp: Record<string, unknown> = { ok: true, classe: "sessao_expirada" };
    abrirTela("siaa_sessao", api(() => json(resp)));
    await screen.findByRole("region", { name: "Consulta de inscrições" }, { timeout: 5000 });
    colar("Consulta de inscrições", "c");
    botao("Testar", "Consulta de inscrições");
    expect(await screen.findByText("Sessão expirada. Faça login no SIAA e copie um cURL novo.")).toBeTruthy();
    resp = { ok: true, etapa: "formulario", motivo: "x", formularios_encontrados: ["a", "b"] };
    botao("Testar", "Consulta de inscrições");
    expect(await screen.findByText("A página abriu, mas o formulário da consulta não foi identificado (x). Formulários na página: a, b.")).toBeTruthy();
    resp = { ok: true, alive: true, formulario: "f1" };
    botao("Testar", "Consulta de inscrições");
    expect(await screen.findByText("Sessão válida: a página abriu e o ping JSF respondeu (formulário f1).")).toBeTruthy();
  });

  it("erro do servidor fica na tela", async () => {
    abrirTela("siaa_sessao", api(() => json({ ok: false, error: "siaa sessao nao configurado" }, 500)));
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    colar("Acadêmico", "c");
    botao("Salvar", "Acadêmico");
    expect(await screen.findByText("siaa sessao nao configurado")).toBeTruthy();
    expect(within(cartao("Acadêmico")).getByText("ERRO")).toBeTruthy();
  });

  it("salvar módulo comum mantém o campo e mostra os caracteres", async () => {
    const c = abrirTela("siaa_sessao", api(() => json({ ok: true, length: 42 })));
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    colar("Acadêmico", "abc");
    botao("Salvar", "Acadêmico");
    expect(await screen.findByText("Salvo com sucesso (42 chars).")).toBeTruthy();
    expect(c.filter(siaa)[0]).toMatchObject({ url: "/siaa-sessao/salvar", metodo: "POST" });
    expect((screen.getByLabelText("cURL Acadêmico") as HTMLTextAreaElement).value).toBe("abc");
  });

  it("salvar inscrições limpa o campo e confirma; sem confirmação avisa", async () => {
    let resp: Record<string, unknown> = { ok: true, publicacao: { sonda_validou: true, vinculo: "V1" } };
    abrirTela("siaa_sessao", api(() => json(resp)));
    await screen.findByRole("region", { name: "Consulta de inscrições" }, { timeout: 5000 });
    colar("Consulta de inscrições", "curl segredo");
    botao("Salvar", "Consulta de inscrições");
    expect(await screen.findByText("Sessão salva e confirmada pelo SIAA (vínculo: V1).")).toBeTruthy();
    expect((screen.getByLabelText("cURL Consulta de inscrições") as HTMLTextAreaElement).value).toBe("");
    resp = { ok: true, publicacao: {}, sonda: { classe: "sessao_expirada", motivo: "m" } };
    colar("Consulta de inscrições", "outro");
    botao("Salvar", "Consulta de inscrições");
    expect(await screen.findByText(/Sessão salva, mas a confirmação não passou \(sessao_expirada, m\)/)).toBeTruthy();
    expect(within(cartao("Consulta de inscrições")).getByText("SALVO SEM CONFIRMAR")).toBeTruthy();
  });

  it("testar todos e salvar todos só enviam os campos preenchidos", async () => {
    const c = abrirTela("siaa_sessao", api(() => json({ ok: true, alive: true, length: 1 })));
    await screen.findByRole("region", { name: "Acadêmico" }, { timeout: 5000 });
    colar("Acadêmico", "a");
    colar("Consulta de inscrições", "i");
    fireEvent.click(screen.getByRole("button", { name: "Testar todos" }));
    await waitFor(() => expect(c.filter(siaa).length).toBe(2));
    expect(c.filter(siaa).map((x) => JSON.parse(x.corpo!).module).sort()).toEqual(["academico", "inscricoes"]);
    fireEvent.click(screen.getByRole("button", { name: "Salvar todos" }));
    await waitFor(() => expect(c.filter(siaa).length).toBe(4));
    expect(c.filter(siaa).slice(2).every((x) => x.url === "/siaa-sessao/salvar")).toBe(true);
  });

  it("quem não é admin vê o aviso e a tela não chama nada", async () => {
    const c = abrirTela("siaa_sessao", api(() => json({ ok: true })), false);
    expect(await screen.findByText("Você não tem permissão para esta tela.", {}, { timeout: 5000 })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Testar todos" })).toBeNull();
    expect(c.filter(siaa)).toEqual([]);
  });
});
