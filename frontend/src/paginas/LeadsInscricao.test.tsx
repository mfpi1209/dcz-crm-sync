import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { URL_WEBHOOK } from "./LeadsInscricao";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const RESP = [
  {
    filtro: { consultor_nome_resolvido: "Hugo Silva", consultor_status_resolvido: "ATIVO" },
    qtd_leads_do_consultor: 2,
    lead_ids_do_consultor: [111, 222],
    total_leads_bruto: 40,
  },
];

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta: (c: Chamada) => Response | undefined, extra?: { kommo_user_id: number }) {
  return abrirTela("leads_inscricao", resposta, true, undefined, extra);
}
const webhook = (ch: Chamada[]) => ch.filter((c) => c.url === URL_WEBHOOK);

describe("Leads em inscrição automática", () => {
  it("não chama nada ao abrir e exige escolher o consultor", async () => {
    const ch = abrir(() => undefined);
    fireEvent.click(await screen.findByRole("button", { name: "Listar leads" }));
    expect(await screen.findByText(/selecione seu nome antes/)).toBeTruthy();
    expect(webhook(ch)).toHaveLength(0);
  });

  it("pré-seleciona o consultor do usuário e lista pelo webhook", async () => {
    const ch = abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined), { kommo_user_id: 12158628 });
    await waitFor(() => expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe("12158628"));
    expect(webhook(ch)).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Listar leads" }));
    expect(await screen.findByText("Hugo Silva")).toBeTruthy();
    const w = webhook(ch);
    expect(w).toHaveLength(1);
    expect(w[0].metodo).toBe("POST");
    expect(JSON.parse(w[0].corpo ?? "{}")).toEqual({ origem: "painel_eduit", consultor_nome: "Hugo", responsible_user_id: 12158628 });
    expect(screen.getByText("Total bruto: 40")).toBeTruthy();
    expect(screen.getByText("ATIVO")).toBeTruthy();
    expect(screen.getByText("111").getAttribute("href")).toBe("https://admamoeduitcombr.kommo.com/leads/detail/111");
    expect(screen.getByText("222").getAttribute("target")).toBe("_blank");
  });

  it("sem leads mostra aviso", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? json({ qtd_leads_do_consultor: 0, lead_ids_do_consultor: [] }) : undefined));
    fireEvent.change(await screen.findByRole("combobox"), { target: { value: "8239958" } });
    fireEvent.click(screen.getByRole("button", { name: "Listar leads" }));
    expect(await screen.findByText("Nenhum lead encontrado para você neste momento.")).toBeTruthy();
  });

  it("erro do webhook aparece na tela", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? json({}, 500) : undefined));
    fireEvent.change(await screen.findByRole("combobox"), { target: { value: "8239958" } });
    fireEvent.click(screen.getByRole("button", { name: "Listar leads" }));
    expect((await screen.findByRole("alert")).textContent).toContain("Ocorreu um erro ao listar os leads");
  });

  it("Atualizar lista limpa o resultado e volta ao consultor do usuário", async () => {
    abrir((c) => (c.url === URL_WEBHOOK ? json(RESP) : undefined), { kommo_user_id: 12158628 });
    await waitFor(() => expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe("12158628"));
    fireEvent.click(screen.getByRole("button", { name: "Listar leads" }));
    await screen.findByText("Hugo Silva");
    fireEvent.change(screen.getByRole("combobox"), { target: { value: "8239958" } });
    fireEvent.click(screen.getByRole("button", { name: "Atualizar lista" }));
    expect(screen.queryByText("Hugo Silva")).toBeNull();
    expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe("12158628");
  });

  it("sem a página no /api/me a tela não abre nem chama o webhook", async () => {
    const ch = abrirTela("leads_inscricao", () => json(RESP), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(webhook(ch)).toHaveLength(0);
  });
});
