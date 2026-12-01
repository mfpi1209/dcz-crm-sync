import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { CADASTRO_WEBHOOK_URL, CONSULTORES_URL } from "./CadastroLeads";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const CONSULTORES = [
  { id_lead: 11, nome: "Ana" },
  { id_lead: 12, nome: "Bia <b>x</b>" },
  { id_lead: 11, nome: "Ana repetida" },
  { id_lead: null, nome: "Sem id" },
  { id_lead: 13, nome: "" },
];

function api(envio: (c: Chamada) => Response = () => json({ ok: true }), lista: () => Response = () => json(CONSULTORES)) {
  return (c: Chamada) => {
    if (c.url === CONSULTORES_URL) return lista();
    if (c.url === CADASTRO_WEBHOOK_URL) return envio(c);
    return undefined;
  };
}

async function preencher(origem = "Indicação") {
  fireEvent.change(await screen.findByLabelText("Nome Completo do Lead", {}, { timeout: 5000 }), { target: { value: " Maria " } });
  fireEvent.change(screen.getByLabelText("Celular"), { target: { value: "(11) 91234-5678" } });
  await screen.findByRole("option", { name: "Ana" });
  fireEvent.change(screen.getByLabelText("O Seu Nome"), { target: { value: "11" } });
  fireEvent.click(screen.getByLabelText(origem));
}

describe("Cadastro de Leads", () => {
  it("carrega os consultores na URL exata, sem repetidos nem sem id/nome", async () => {
    const c = abrirTela("cadastro_leads", api());
    await screen.findByRole("option", { name: "Ana" }, { timeout: 5000 });
    expect(screen.getAllByRole("option").map((o) => o.textContent)).toEqual(["Selecione...", "Ana", "Bia <b>x</b>"]);
    const chamada = c.filter((x) => x.url === CONSULTORES_URL);
    expect(chamada.length).toBe(1);
    expect(c.filter((x) => x.url === CADASTRO_WEBHOOK_URL)).toEqual([]);
  });

  it("erro ao carregar consultores aparece no seletor", async () => {
    abrirTela("cadastro_leads", api(undefined, () => json({}, 500)));
    expect(await screen.findByText("Erro ao carregar — recarregue a página", {}, { timeout: 5000 })).toBeTruthy();
  });

  it("valida cada campo e não envia", async () => {
    const c = abrirTela("cadastro_leads", api());
    const enviar = await screen.findByRole("button", { name: "CADASTRAR LEAD" }, { timeout: 5000 });
    fireEvent.click(enviar);
    expect((await screen.findByRole("alert")).textContent).toBe("Informe o nome completo do lead.");
    fireEvent.change(screen.getByLabelText("Nome Completo do Lead"), { target: { value: "Maria" } });
    fireEvent.click(enviar);
    expect((await screen.findByRole("alert")).textContent).toBe("Informe o celular.");
    fireEvent.change(screen.getByLabelText("Celular"), { target: { value: "119" } });
    fireEvent.click(enviar);
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione o seu nome.");
    await screen.findByRole("option", { name: "Ana" });
    fireEvent.change(screen.getByLabelText("O Seu Nome"), { target: { value: "11" } });
    fireEvent.click(enviar);
    expect((await screen.findByRole("alert")).textContent).toBe("Selecione o tipo de origem.");
    expect(c.filter((x) => x.url === CADASTRO_WEBHOOK_URL)).toEqual([]);
  });

  it("envia o POST com o corpo certo, avisa no toast e limpa o formulário", async () => {
    const c = abrirTela("cadastro_leads", api());
    await preencher("Presencial / Telefone");
    fireEvent.click(screen.getByRole("button", { name: "CADASTRAR LEAD" }));
    await waitFor(() => expect(c.filter((x) => x.url === CADASTRO_WEBHOOK_URL).length).toBe(1));
    const envio = c.find((x) => x.url === CADASTRO_WEBHOOK_URL)!;
    expect(envio.metodo).toBe("POST");
    expect(JSON.parse(envio.corpo!)).toEqual({ nome: "Maria", celular: "(11) 91234-5678", radioGroup1: "Presencial/Telefone", tipo: "11" });
    expect(await screen.findByText("Lead cadastrado com sucesso!")).toBeTruthy();
    expect((screen.getByLabelText("Nome Completo do Lead") as HTMLInputElement).value).toBe("");
    expect((screen.getByLabelText("O Seu Nome") as HTMLSelectElement).value).toBe("");
  });

  it("erro do envio fica na tela e mantém o que foi digitado", async () => {
    abrirTela("cadastro_leads", api(() => json({}, 500)));
    await preencher();
    fireEvent.click(screen.getByRole("button", { name: "CADASTRAR LEAD" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao enviar. Tente novamente.");
    expect((screen.getByLabelText("Nome Completo do Lead") as HTMLInputElement).value).toBe(" Maria ");
  });

  it("sem a página na lista do usuário, não abre a tela nem chama nada", async () => {
    const c = abrirTela("cadastro_leads", api(), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 300));
    expect(screen.queryByRole("button", { name: "CADASTRAR LEAD" })).toBeNull();
    expect(c.filter((x) => x.url === CONSULTORES_URL || x.url === CADASTRO_WEBHOOK_URL)).toEqual([]);
  });
});
