import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { CAP_LEAD_URL, CAP_WEBHOOK_URL, urlCursos } from "./Captacao";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const GRAD = [{ content: "Direito" }, { content: "Administração" }, { content: "Direito" }, { content: null }, { content: "Pedagogia" }];
const POS = [{ content: "MBA em Gestão" }];

interface Opcoes {
  grad?: () => Response;
  pos?: () => Response;
  lead?: () => Response;
  webhook?: () => Response;
}
function api(o: Opcoes = {}) {
  return (c: Chamada) => {
    if (c.url === urlCursos("cursos_salesbot_nome")) return (o.grad ?? (() => json(GRAD)))();
    if (c.url === urlCursos("cursos_salesbot_pos_nome")) return (o.pos ?? (() => json(POS)))();
    if (c.url === CAP_LEAD_URL) return (o.lead ?? (() => new Response(null, { status: 204 })))();
    if (c.url === CAP_WEBHOOK_URL) return (o.webhook ?? (() => json({ ok: true })))();
    return undefined;
  };
}
const abrir = (o?: Opcoes) => abrirTela("captacao", api(o));

async function preencherBasico() {
  fireEvent.change(await screen.findByLabelText(/Nome Completo/, {}, { timeout: 5000 }), { target: { value: "Maria Oliveira" } });
  fireEvent.change(screen.getByLabelText(/Contato/), { target: { value: "11912345678" } });
}
const enviar = () => fireEvent.click(screen.getByRole("button", { name: /FINALIZAR CADASTRO|QUERO SABER MAIS!/ }));

describe("Captação Externa", () => {
  it("carrega as duas listas de cursos nas URLs exatas, uma vez cada, sem enviar nada", async () => {
    const c = abrir();
    await preencherBasico();
    expect(c.filter((x) => x.url === urlCursos("cursos_salesbot_nome")).length).toBe(1);
    expect(c.filter((x) => x.url === urlCursos("cursos_salesbot_pos_nome")).length).toBe(1);
    expect(c.filter((x) => x.url === CAP_LEAD_URL || x.url === CAP_WEBHOOK_URL)).toEqual([]);
  });

  it("máscara do contato e resumo ao vivo", async () => {
    abrir();
    await preencherBasico();
    expect((screen.getByLabelText(/Contato/) as HTMLInputElement).value).toBe("(11) 91234-5678");
    const resumo = screen.getByLabelText("Resumo do Lead");
    expect(within(resumo).getByText("Maria Oliveira")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Pós-Graduação" }));
    expect(within(resumo).getAllByText("Pós-Graduação").length).toBe(2);
  });

  it("autocomplete: lista sem repetidos, filtra e seleciona", async () => {
    abrir();
    await preencherBasico();
    await waitFor(() => expect(screen.getByLabelText("Curso Desejado")).toBeTruthy());
    fireEvent.click(screen.getByRole("button", { name: "Graduação" }));
    const opcoes = () => within(screen.getByRole("listbox")).getAllByRole("option").map((o) => o.textContent);
    await waitFor(() => expect(opcoes()).toEqual(["Administração", "Direito", "Pedagogia"]));
    fireEvent.change(screen.getByLabelText("Curso Desejado"), { target: { value: "dir" } });
    expect(opcoes()).toEqual(["Direito"]);
    fireEvent.mouseDown(screen.getByRole("option", { name: "Direito" }));
    expect((screen.getByLabelText("Curso Desejado") as HTMLInputElement).value).toBe("Direito");
    expect(screen.queryByRole("listbox")).toBeNull();
  });

  it("lista de cursos indisponível: avisa e deixa digitar livremente", async () => {
    abrir({ grad: () => json({}, 500) });
    await preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Graduação" }));
    expect(await screen.findByText("Lista de cursos ainda não carregada. Você pode digitar livremente.")).toBeTruthy();
  });

  it("valida o ensino médio e não envia", async () => {
    const c = abrir();
    await preencherBasico();
    enviar();
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione se a pessoa está no ensino médio.");
    fireEvent.click(screen.getByRole("button", { name: "Sim" }));
    enviar();
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione em qual ano do ensino médio a pessoa está.");
    expect(c.filter((x) => x.url === CAP_LEAD_URL || x.url === CAP_WEBHOOK_URL)).toEqual([]);
  });

  it("envia o mesmo corpo ao Flask e ao n8n, mostra toast, lista recente e limpa o formulário", async () => {
    const c = abrir();
    await preencherBasico();
    fireEvent.change(screen.getByLabelText("E-mail"), { target: { value: "m@x.com" } });
    fireEvent.click(screen.getByRole("button", { name: "Sim" }));
    fireEvent.change(screen.getByLabelText(/Ano do ensino médio/), { target: { value: "2" } });
    fireEvent.click(screen.getByRole("button", { name: "Graduação" }));
    fireEvent.change(screen.getByLabelText("Curso Desejado"), { target: { value: "Direito" } });
    fireEvent.change(screen.getByLabelText("Grau"), { target: { value: "Bacharelado" } });
    fireEvent.click(screen.getByRole("button", { name: "Semipresencial" }));
    fireEvent.click(screen.getByLabelText("Nota do ENEM"));
    enviar();
    expect(await screen.findByText(/Lead cadastrado! Os dados foram enviados\./)).toBeTruthy();
    const flask = c.filter((x) => x.url === CAP_LEAD_URL);
    const n8n = c.filter((x) => x.url === CAP_WEBHOOK_URL);
    expect(flask.length).toBe(1);
    expect(n8n.length).toBe(1);
    expect(flask[0].metodo).toBe("POST");
    expect(n8n[0].corpo).toBe(flask[0].corpo);
    const corpo = JSON.parse(flask[0].corpo!);
    expect(corpo.hora).toMatch(/^\d{2}:\d{2}$/);
    delete corpo.hora;
    expect(corpo).toEqual({
      nome: "Maria Oliveira",
      contato: "(11) 91234-5678",
      email: "m@x.com",
      nivel: "Graduação",
      curso: "Direito",
      grau: "Bacharelado",
      modalidade: "Semi",
      ingresso: "ENEM",
      tipo: "promotor",
      usuario_logado: "adm",
      promotor: "adm",
      ensino_medio: true,
      ano_em: 2,
    });
    const recentes = screen.getByLabelText("Cadastrados recentemente");
    expect(within(recentes).getByText("Maria Oliveira")).toBeTruthy();
    expect(within(recentes).getByText("Direito")).toBeTruthy();
    expect((screen.getByLabelText(/Nome Completo/) as HTMLInputElement).value).toBe("");
    expect((screen.getByLabelText("Curso Desejado") as HTMLInputElement).value).toBe("");
  });

  it("pós-graduação: sem grau, ingresso e semipresencial; ingresso vai como Pós-Graduação", async () => {
    const c = abrir();
    await preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Não" }));
    fireEvent.click(screen.getByRole("button", { name: "Pós-Graduação" }));
    expect(screen.queryByLabelText("Grau")).toBeNull();
    expect(screen.queryByRole("button", { name: "Semipresencial" })).toBeNull();
    expect(screen.queryByLabelText("Vestibular")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "EAD" }));
    enviar();
    await screen.findByText(/Lead cadastrado!/);
    const corpo = JSON.parse(c.find((x) => x.url === CAP_LEAD_URL)!.corpo!);
    expect(corpo).toMatchObject({ nivel: "Pós-Graduação", ingresso: "Pós-Graduação", modalidade: "EAD", ensino_medio: false, ano_em: null, curso: "---", grau: "---" });
  });

  it("modo candidato: outros textos, sem coluna lateral, tipo candidato e promotor '---'", async () => {
    const c = abrir();
    await preencherBasico();
    fireEvent.click(screen.getByRole("tab", { name: "Candidato" }));
    expect(screen.getByText("Bem-vindo(a)!")).toBeTruthy();
    expect(screen.queryByLabelText("Resumo do Lead")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Não" }));
    enviar();
    expect(await screen.findByText(/Cadastro recebido! Em breve entraremos em contato\./)).toBeTruthy();
    expect(JSON.parse(c.find((x) => x.url === CAP_LEAD_URL)!.corpo!)).toMatchObject({ tipo: "candidato", promotor: "---", usuario_logado: "adm" });
  });

  it("basta uma das duas gravações dar certo", async () => {
    abrir({ webhook: () => json({}, 500) });
    await preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Não" }));
    enviar();
    expect(await screen.findByText(/Lead cadastrado!/)).toBeTruthy();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("falha nas duas: erro do servidor na tela e o que foi digitado é mantido", async () => {
    abrir({ lead: () => json({ ok: false, error: "supabase nao configurado" }, 500), webhook: () => json({}, 500) });
    await preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Não" }));
    enviar();
    expect((await screen.findByRole("alert")).textContent).toBe("Não foi possível salvar o cadastro. Tente novamente. (supabase nao configurado)");
    expect((screen.getByLabelText(/Nome Completo/) as HTMLInputElement).value).toBe("Maria Oliveira");
    expect(screen.getByRole("button", { name: "FINALIZAR CADASTRO" })).toHaveProperty("disabled", false);
  });

  it("LIMPAR zera o formulário sem chamar o servidor", async () => {
    const c = abrir();
    await preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "LIMPAR" }));
    expect((screen.getByLabelText(/Nome Completo/) as HTMLInputElement).value).toBe("");
    expect(c.filter((x) => x.url === CAP_LEAD_URL || x.url === CAP_WEBHOOK_URL)).toEqual([]);
  });

  it("link do vocacional leva o usuário na UTM", async () => {
    abrir();
    await preencherBasico();
    await waitFor(() => expect((screen.getByRole("link", { name: /Fazer Vocacional/ }) as HTMLAnchorElement).href).toBe("https://descubra.cruzeiroead.com.br/?utm_source=adm"));
  });

  it("usuário sem a página não vê a tela e não chama nada", async () => {
    const c = abrirTela("captacao", api(), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 50));
    expect(c.filter((x) => x.url.startsWith("https://") || x.url === CAP_LEAD_URL)).toEqual([]);
  });
});
