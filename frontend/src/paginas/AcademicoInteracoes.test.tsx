import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { CLAIMS_INTERVALO_MS } from "./AcademicoInteracoes";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const BASE = "/api/academico-interacoes";
const RESUMO = {
  total: 100,
  interagiram: 40,
  nao_interagiram: 60,
  me: { user_id: 1, username: "adm", display_name: "Adm" },
  contatos: [
    { telefone: "11911110001", rgm: "111", data: "2026-11-10T10:00:00", ligacao_feita: null },
    { telefone: "11922220002", rgm: "222", data: "2026-11-12T10:00:00", ligacao_feita: null, puxado_por: { user_id: 2, username: "outro", display_name: "Zé <b>Outro</b>", claimed_at: "2026-11-12T11:00:00" } },
    { telefone: "11933330003", rgm: null, data: "2026-11-11T10:00:00", ligacao_feita: "não atendido", puxado_por: { user_id: 1, username: "adm", display_name: "Adm" } },
    { telefone: "11944440004", rgm: "444", data: "2026-11-13T10:00:00", ligacao_feita: "atendido" },
  ],
};
const PREVIEW = {
  ok: true,
  dashboard_user: { display_name: "Adm", username: "adm" },
  crm_user: { name: "Ana CRM", email: "ana@x.com" },
  lead: { crm_url: "https://crm/lead/9", contact: { phone: "+55 11 91111-0001", name: "Fulano" }, deal: { title: "Lead <i>1</i>", number: 55 } },
  claimed_by: null,
  can_atender: true,
};

interface Opcoes {
  resumo?: (c: Chamada) => Response;
  ligacao?: (c: Chamada) => Response;
  preview?: (c: Chamada) => Response;
  atender?: (c: Chamada) => Response;
  claims?: (c: Chamada) => Response;
}
function api(o: Opcoes = {}) {
  return (c: Chamada) => {
    if (c.url.startsWith(`${BASE}/resumo`)) return (o.resumo ?? (() => json(RESUMO)))(c);
    if (c.url === `${BASE}/ligacao`) return (o.ligacao ?? (() => json({ ok: true })))(c);
    if (c.url.startsWith(`${BASE}/atender-preview`)) return (o.preview ?? (() => json(PREVIEW)))(c);
    if (c.url === `${BASE}/atender`) return (o.atender ?? (() => json({ ok: true, crm_url: "https://crm/lead/9", claimed_by: { user_id: 1, username: "adm", display_name: "Adm" } })))(c);
    if (c.url === `${BASE}/claims`) return (o.claims ?? (() => json({ claims: {} })))(c);
    return undefined;
  };
}
const abrir = (o?: Opcoes) => abrirTela("academico_interacoes", api(o));
const telefones = () => screen.getAllByRole("row").slice(1).map((r) => within(r).getAllByRole("button")[0].textContent);
const carregada = () => screen.findByRole("button", { name: "11911110001" }, { timeout: 5000 });
const botoes = (tel: string) => ({ ok: screen.getByLabelText(`Atendeu: ${tel}`), no: screen.getByLabelText(`Não atendeu: ${tel}`) });

function falsaAba() {
  const aba = { document: { write: vi.fn(), close: vi.fn() }, location: { replace: vi.fn() }, focus: vi.fn(), close: vi.fn() };
  const abrirJanela = vi.spyOn(window, "open").mockReturnValue(aba as unknown as Window);
  return { aba, abrirJanela };
}

describe("Interações Acadêmicas", () => {
  it("carrega na URL exata, uma vez, ordena (meus, de outros, sem dono) e esconde quem já atendeu", async () => {
    const c = abrir();
    await carregada();
    expect(c.filter((x) => x.url.startsWith(`${BASE}`)).map((x) => x.url)).toEqual([`${BASE}/resumo`]);
    expect(telefones()).toEqual(["11933330003", "11922220002", "11911110001"]);
    expect(screen.getByText("Total de registros").parentElement?.textContent).toContain("100");
    expect(screen.getByText("Interagiram").parentElement?.textContent).toContain("(40.0%)");
    expect(screen.getByText("Atendidos").parentElement?.textContent).toContain("1");
    expect(screen.getByText("Falta ligar").parentElement?.textContent).toContain("3");
    expect(screen.getByText("(3 telefones)")).toBeTruthy();
    // textos do servidor sempre como texto
    expect(screen.getByText("Zé <b>Outro</b>")).toBeTruthy();
  });

  it("Filtrar manda de/ate; Limpar volta sem parâmetros", async () => {
    const c = abrir();
    await carregada();
    fireEvent.change(screen.getByLabelText("De"), { target: { value: "2026-11-01" } });
    fireEvent.change(screen.getByLabelText("Até"), { target: { value: "2026-11-30" } });
    fireEvent.click(screen.getByRole("button", { name: "Filtrar" }));
    await waitFor(() => expect(c.some((x) => x.url === `${BASE}/resumo?de=2026-11-01&ate=2026-11-30`)).toBe(true));
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Limpar filtro de data" }));
    await waitFor(() => expect(c.filter((x) => x.url === `${BASE}/resumo`).length).toBe(2));
    expect((screen.getByLabelText("De") as HTMLInputElement).value).toBe("");
  });

  it("Atualizar consulta de novo com o mesmo filtro", async () => {
    const c = abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(c.filter((x) => x.url === `${BASE}/resumo`).length).toBe(2));
  });

  it("erro do servidor fica na tela", async () => {
    abrir({ resumo: () => json({ error: "Supabase fora" }, 502) });
    expect((await screen.findByText(/Erro ao carregar: Supabase fora/, {}, { timeout: 5000 })).textContent).toContain("Supabase fora");
    expect(screen.getByText("Falha ao carregar os dados.")).toBeTruthy();
  });

  it("busca por telefone ou RGM e filtro de atribuição", async () => {
    abrir();
    await carregada();
    fireEvent.change(screen.getByLabelText("Filtrar por telefone ou RGM"), { target: { value: "222" } });
    expect(telefones()).toEqual(["11922220002"]);
    expect(screen.getByText("(1 de 3 telefones)")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Filtrar por telefone ou RGM"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Filtrar por atribuição"), { target: { value: "meus" } });
    expect(telefones()).toEqual(["11933330003"]);
    fireEvent.change(screen.getByLabelText("Filtrar por atribuição"), { target: { value: "sem" } });
    expect(telefones()).toEqual(["11911110001"]);
    fireEvent.change(screen.getByLabelText("Filtrar por telefone ou RGM"), { target: { value: "zzz" } });
    expect(screen.getByText("Nenhum telefone encontrado.")).toBeTruthy();
  });

  it("Atendeu: POST da ligação, toast, a linha fica com badge e os totais mudam; ao atualizar, sai da lista", async () => {
    const c = abrir();
    await carregada();
    fireEvent.click(botoes("11911110001").ok);
    expect(await screen.findByText("Ligação registrada: atendido.")).toBeTruthy();
    const post = c.find((x) => x.url === `${BASE}/ligacao`)!;
    expect(post.metodo).toBe("POST");
    expect(JSON.parse(post.corpo!)).toEqual({ telefone: "11911110001", status: "atendido" });
    expect(telefones()).toContain("11911110001");
    expect(within(screen.getByText("11911110001").closest("tr")!).getByText("Atendido")).toBeTruthy();
    expect(screen.getByText("Atendidos").parentElement?.textContent).toContain("2");
    // desfazer o clique errado
    fireEvent.click(botoes("11911110001").no);
    await waitFor(() => expect(JSON.parse(c.filter((x) => x.url === `${BASE}/ligacao`)[1].corpo!)).toEqual({ telefone: "11911110001", status: "não atendido" }));
  });

  it("Atendeu marcado some da lista na próxima carga do servidor", async () => {
    let carga = 0;
    abrir({
      resumo: () => {
        carga++;
        if (carga === 1) return json(RESUMO);
        return json({ ...RESUMO, contatos: RESUMO.contatos.map((x) => (x.telefone === "11911110001" ? { ...x, ligacao_feita: "atendido" } : x)) });
      },
    });
    await carregada();
    fireEvent.click(botoes("11911110001").ok);
    await screen.findByText("Ligação registrada: atendido.");
    fireEvent.click(screen.getByRole("button", { name: "Atualizar" }));
    await waitFor(() => expect(telefones()).toEqual(["11933330003", "11922220002"]));
  });

  it("erro do servidor ao registrar ligação aparece na tela e reabilita os botões", async () => {
    abrir({ ligacao: () => json({ error: "Supabase caiu" }, 502) });
    await carregada();
    fireEvent.click(botoes("11911110001").no);
    expect((await screen.findByText(/Erro ao registrar ligação: Supabase caiu/)).textContent).toContain("Supabase caiu");
    expect((botoes("11911110001").no as HTMLButtonElement).disabled).toBe(false);
    expect(screen.getByText("Atendidos").parentElement?.textContent).toContain("1");
  });

  it("puxar atendimento: preview na URL exata, confirmação, POST, abre a aba no CRM e fecha o modal", async () => {
    const c = abrir();
    const { aba, abrirJanela } = falsaAba();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    expect(await within(modal).findByText("Ana CRM, vai atender?")).toBeTruthy();
    expect(within(modal).getByText("Lead <i>1</i> · #55")).toBeTruthy();
    expect(c.filter((x) => x.url.startsWith(`${BASE}/atender-preview`)).map((x) => x.url)).toEqual([`${BASE}/atender-preview?telefone=11911110001`]);
    expect(c.some((x) => x.url === `${BASE}/atender`)).toBe(false);
    fireEvent.click(within(modal).getByRole("button", { name: "Sim, vou atender" }));
    await waitFor(() => expect(aba.location.replace).toHaveBeenCalledWith("https://crm/lead/9"));
    expect(abrirJanela).toHaveBeenCalledWith("about:blank", "_blank");
    const post = c.find((x) => x.url === `${BASE}/atender`)!;
    expect(post.metodo).toBe("POST");
    expect(JSON.parse(post.corpo!)).toEqual({ telefone: "11911110001", rgm: "111" });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // o "puxado por" aparece na hora, sem esperar o poll
    expect(within(screen.getByText("11911110001").closest("tr")!).getByText("Você")).toBeTruthy();
  });

  it("cancelar no modal não grava nada", async () => {
    const c = abrir();
    const { abrirJanela } = falsaAba();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    await within(modal).findByText("Ana CRM, vai atender?");
    fireEvent.click(within(modal).getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(c.some((x) => x.url === `${BASE}/atender`)).toBe(false);
    expect(abrirJanela).not.toHaveBeenCalled();
  });

  it("Esc fecha o modal", async () => {
    abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    await screen.findByRole("dialog");
    fireEvent.keyDown(document, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("já puxado por outro: avisa, não oferece confirmar e deixa abrir o CRM só para consultar", async () => {
    abrir({ preview: () => json({ ...PREVIEW, claimed_by: { user_id: 2, username: "outro", display_name: "Zé Outro" }, can_atender: false }) });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    expect(await within(modal).findByText("Já puxado por Zé Outro")).toBeTruthy();
    expect(within(modal).queryByRole("button", { name: /vou atender/ })).toBeNull();
    expect((within(modal).getByRole("link", { name: "Abrir lead no CRM" }) as HTMLAnchorElement).href).toBe("https://crm/lead/9");
    expect(within(modal).getByText("Pode abrir no CRM só para consultar.")).toBeTruthy();
  });

  it("erro no preview: mostra a mensagem do servidor e não deixa confirmar", async () => {
    abrir({ preview: () => json({ error: "EDUIT_CRM_TOKEN não configurado no .env" }, 503) });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    expect((await within(modal).findByRole("alert")).textContent).toBe("EDUIT_CRM_TOKEN não configurado no .env");
    expect(within(modal).getByText("Não foi possível puxar")).toBeTruthy();
    expect((within(modal).getByRole("button", { name: "Sim, vou atender" }) as HTMLButtonElement).disabled).toBe(true);
  });

  it("409 ao confirmar (outra pessoa puxou antes): fecha a aba em branco, mostra a mensagem e o link", async () => {
    const { aba } = falsaAba();
    abrir({
      atender: () => json({ error: "Este atendimento já foi puxado por Zé.", claimed_by: { user_id: 2, username: "outro", display_name: "Zé" }, crm_url: "https://crm/lead/9" }, 409),
    });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    await within(modal).findByText("Ana CRM, vai atender?");
    fireEvent.click(within(modal).getByRole("button", { name: "Sim, vou atender" }));
    expect((await within(modal).findByRole("alert")).textContent).toBe("Este atendimento já foi puxado por Zé.");
    expect(aba.close).toHaveBeenCalled();
    expect(aba.location.replace).not.toHaveBeenCalled();
    expect(within(modal).getByRole("link", { name: "Abrir lead no CRM" })).toBeTruthy();
    expect(within(modal).queryByRole("button", { name: /vou atender/ })).toBeNull();
  });

  it("erro ao atribuir no CRM: mensagem do servidor no modal, aba fechada e botão liberado", async () => {
    const { aba } = falsaAba();
    abrir({ atender: () => json({ error: "Falha ao atribuir o lead no CRM EduIT" }, 502) });
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    await within(modal).findByText("Ana CRM, vai atender?");
    fireEvent.click(within(modal).getByRole("button", { name: "Sim, vou atender" }));
    expect((await within(modal).findByRole("alert")).textContent).toBe("Falha ao atribuir o lead no CRM EduIT");
    expect(aba.close).toHaveBeenCalled();
    expect((within(modal).getByRole("button", { name: "Sim, vou atender" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("aba bloqueada pelo navegador: lead atribuído e link para abrir o CRM", async () => {
    vi.spyOn(window, "open").mockReturnValue(null);
    abrir();
    await carregada();
    fireEvent.click(screen.getByRole("button", { name: "11911110001" }));
    const modal = await screen.findByRole("dialog");
    await within(modal).findByText("Ana CRM, vai atender?");
    fireEvent.click(within(modal).getByRole("button", { name: "Sim, vou atender" }));
    expect((await within(modal).findByRole("alert")).textContent).toContain("O navegador bloqueou a nova aba");
    expect((within(modal).getByRole("link", { name: "Abrir lead no CRM" }) as HTMLAnchorElement).href).toBe("https://crm/lead/9");
  });

  describe("atualização de quem puxou (a cada 8 s)", () => {
    function capturarIntervalo() {
      const reais = globalThis.setInterval;
      let tick: (() => void) | null = null;
      vi.spyOn(globalThis, "setInterval").mockImplementation(((fn: () => void, ms?: number, ...args: unknown[]) => {
        if (ms === CLAIMS_INTERVALO_MS) {
          tick = fn;
          return 999 as unknown as ReturnType<typeof setInterval>;
        }
        return (reais as (...a: unknown[]) => ReturnType<typeof setInterval>)(fn, ms, ...args);
      }) as typeof setInterval);
      return () => tick;
    }

    it("manda os telefones e atualiza o 'puxado por' na tela", async () => {
      const tick = capturarIntervalo();
      const c = abrir({ claims: () => json({ claims: { "11911110001": { user_id: 3, username: "bia", display_name: "Bia Puxou", claimed_at: "2026-11-14T10:00:00" } }, me: { user_id: 1, username: "adm" } }) });
      await carregada();
      expect(c.some((x) => x.url === `${BASE}/claims`)).toBe(false);
      tick()!();
      expect(await screen.findByText("Bia Puxou")).toBeTruthy();
      const post = c.find((x) => x.url === `${BASE}/claims`)!;
      expect(post.metodo).toBe("POST");
      expect(JSON.parse(post.corpo!)).toEqual({ telefones: ["11911110001", "11922220002", "11933330003", "11944440004"] });
      expect(telefones()).toEqual(["11933330003", "11922220002", "11911110001"]);
    });

    it("falha é silenciosa e aba oculta não chama", async () => {
      const tick = capturarIntervalo();
      const c = abrir({ claims: () => json({ error: "x" }, 500) });
      await carregada();
      tick()!();
      await waitFor(() => expect(c.filter((x) => x.url === `${BASE}/claims`).length).toBe(1));
      await new Promise((r) => setTimeout(r, 20));
      expect(screen.queryByRole("alert")).toBeNull();
      vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
      tick()!();
      await new Promise((r) => setTimeout(r, 20));
      expect(c.filter((x) => x.url === `${BASE}/claims`).length).toBe(1);
    });
  });

  it("sem permissão (403): aviso do front", async () => {
    abrir({ resumo: () => json({ error: "negado" }, 403) });
    expect((await screen.findByText(/Você não tem permissão para esta tela\./, {}, { timeout: 5000 })).textContent).toContain("Você não tem permissão");
  });

  it("usuário sem a página não vê a tela e não chama nada", async () => {
    const c = abrirTela("academico_interacoes", api(), false, ["dashboard"]);
    await waitFor(() => expect(c.some((x) => x.url === "/api/me")).toBe(true));
    await new Promise((r) => setTimeout(r, 50));
    expect(c.filter((x) => x.url.startsWith(BASE))).toEqual([]);
  });
});
