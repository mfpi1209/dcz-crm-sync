import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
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

const FORMAS = [
  { id: "vest", label: "Vestibular Múltipla Escolha", formaIngresso: "Vestibular", departamento: "Graduação", cupom: true, camposExtras: [] },
  { id: "enem", label: "ENEM", formaIngresso: "ENEM", departamento: "Graduação", cupom: false, camposExtras: [{ key: "notaEnem", label: "Nota do ENEM", tipo: "nota", obrigatorio: true }] },
];

interface Op {
  admin?: boolean;
  modos?: { real?: boolean; ensaio?: boolean };
  loja?: { producao: boolean; conta?: string };
  operador?: boolean;
  ocupado?: boolean;
  campanha?: { cupom?: string; obrigatorio?: boolean };
  cupomValido?: boolean;
  respostaInscricao?: { status: number; corpo: unknown };
}
let posts: { rota: string; corpo: Record<string, unknown> }[];

function abrir(o: Op = {}) {
  posts = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (entrada, init) => {
    const url = String(entrada);
    if (url === "/api/me") return json(me(!!o.admin));
    const rota = url.replace("/api/inscricao-auto/", "");
    if (init?.method === "POST") {
      posts.push({ rota, corpo: JSON.parse(String(init.body)) });
      if (rota === "cupom/validar") return json(o.cupomValido === false ? { valido: false, erro: "Cupom expirado" } : { valido: true, resumo: "10% off", conferidoEm: { curso: "Administração", polo: "Polo SP" } });
      if (rota === "inscricoes") return o.respostaInscricao ? json(o.respostaInscricao.corpo, o.respostaInscricao.status) : json({ ok: true, checks: [{ nome: "Lead", ok: true }, { nome: "SIAA", ok: false, detalhe: "CPF já inscrito" }] });
    }
    if (rota === "orq/automacao") return json({ ok: true, automacao: { ligada: true } });
    if (rota === "orq/health") return json({ ok: true, modo: "real", simulacao: false });
    if (rota === "status") return json({ ok: true, modos: o.modos ?? {}, loja: o.loja ?? { producao: true }, operador: o.operador ?? true, ocupado: o.ocupado ?? false, motores: { http: true, auto: true, playwright: false }, formas: FORMAS });
    if (rota === "catalogo/cursos") return json({ cursos: [{ nome: "Administração", skuId: 10, nivel: "grad", formas: ["Vestibular", "ENEM"] }, { nome: "Pedagogia", skuId: 11, nivel: "grad", formas: ["Vestibular"] }] });
    if (rota === "catalogo/polos") return json({ polos: [{ id: "P1", nome: "Polo SP", cidade: "São Paulo" }] });
    if (rota === "campanha") return json({ ok: true, ...(o.campanha ?? {}) });
    if (rota === "inscricoes") return json({ inscricoes: [] });
    return json({}, 404);
  });
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={["/inscricao_automatica/nova-inscricao"]} future={FUTURO_ROUTER}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const modoRadio = (nome: RegExp) => screen.getByRole("radio", { name: nome }) as HTMLInputElement;
const campo = (nome: RegExp | string) => screen.getByLabelText(nome) as HTMLInputElement;

async function preencherValido() {
  await screen.findByLabelText("Nome completo");
  fireEvent.change(campo("Curso"), { target: { value: "Administração" } });
  fireEvent.change(campo("Polo"), { target: { value: "P1" } });
  fireEvent.change(campo("Nome completo"), { target: { value: "Ana Souza" } });
  fireEvent.change(campo("E-mail"), { target: { value: "ana@exemplo.com" } });
  fireEvent.change(campo(/Telefone/), { target: { value: "11999999999" } });
  fireEvent.change(campo("CPF"), { target: { value: "52998224725" } });
  fireEvent.change(campo("Nascimento"), { target: { value: "15052000" } });
  fireEvent.change(campo("CEP"), { target: { value: "01310100" } });
}

describe("Nova inscrição: modo do formulário manual", () => {
  it("com tudo travado só a validação fica liberada, e os outros mostram cadeado e motivo", async () => {
    abrir();
    await screen.findByLabelText("Nome completo");
    await waitFor(() => expect(modoRadio(/Ensaio/).disabled).toBe(true));
    expect(modoRadio(/Só validação/).disabled).toBe(false);
    expect(modoRadio(/Só validação/).checked).toBe(true);
    expect(modoRadio(/Real/).disabled).toBe(true);
    expect(screen.getByText(/Ensaio desligado no serviço \(UI_PERMITIR_ENSAIO=1\)/)).toBeTruthy();
    expect(screen.getByText(/Inscrição real travada no servidor/)).toBeTruthy();
    expect(screen.getAllByText("lock").length).toBe(2);
    expect(screen.getByText(/Vale só para este formulário\. A automação do CRM Bwipo, no topo da página, tem modo próprio/)).toBeTruthy();
  });

  it("ensaio liberado habilita o ensaio e mantém o real travado", async () => {
    abrir({ modos: { ensaio: true } });
    await waitFor(() => expect(modoRadio(/Ensaio/).disabled).toBe(false));
    expect(modoRadio(/Real/).disabled).toBe(true);
  });

  it("real liberado no servidor continua desabilitado para quem opera, com o motivo", async () => {
    abrir({ modos: { ensaio: true, real: true } });
    await waitFor(() => expect(modoRadio(/Ensaio/).disabled).toBe(false));
    expect(modoRadio(/Real/).disabled).toBe(true);
    expect(screen.getByText(/Só quem administra pode inscrever de verdade/)).toBeTruthy();
    expect(screen.getByText(/A inscrição real é só de quem administra/)).toBeTruthy();
  });

  it("admin com real liberado escolhe Real e vê o botão de inscrever", async () => {
    abrir({ admin: true, modos: { ensaio: true, real: true } });
    await waitFor(() => expect(modoRadio(/Real/).disabled).toBe(false));
    fireEvent.click(modoRadio(/Real/));
    expect(screen.getByRole("button", { name: /Inscrever de verdade/ })).toBeTruthy();
  });
});

describe("Nova inscrição: avisos", () => {
  it("loja que não é produção, atendente faltando e inscrição em execução", async () => {
    abrir({ loja: { producao: false, conta: "cruzeirodosulqa" }, operador: false, ocupado: true });
    expect(await screen.findByText(/não é a produção\./)).toBeTruthy();
    expect(screen.getByText(/Falta cadastrar o atendente/)).toBeTruthy();
    expect(screen.getByText("Há uma inscrição em execução no serviço.")).toBeTruthy();
  });
});

describe("Nova inscrição: validação do formulário", () => {
  it("mostra mensagem por campo, marca aria-invalid e não envia", async () => {
    abrir();
    await screen.findByLabelText("Nome completo");
    fireEvent.change(campo("CPF"), { target: { value: "52998224724" } });
    fireEvent.change(campo("CEP"), { target: { value: "0131" } });
    fireEvent.click(screen.getByRole("button", { name: /Validar dados/ }));
    expect(await screen.findByText("CPF inválido: confira os dígitos.")).toBeTruthy();
    expect(screen.getByText("O CEP tem 8 dígitos (00000-000).")).toBeTruthy();
    expect(screen.getByText("Escolha o curso.")).toBeTruthy();
    expect(campo("CPF").getAttribute("aria-invalid")).toBe("true");
    expect(campo("CPF").getAttribute("aria-describedby")).toBeTruthy();
    expect(campo("CEP").getAttribute("aria-invalid")).toBe("true");
    expect(posts.filter((p) => p.rota === "inscricoes")).toHaveLength(0);
    // corrigir limpa o erro do campo
    fireEvent.change(campo("CEP"), { target: { value: "01310100" } });
    expect(screen.queryByText("O CEP tem 8 dígitos (00000-000).")).toBeNull();
  });

  it("cupom obrigatório da campanha vem preenchido; apagado, avisa", async () => {
    abrir({ campanha: { cupom: "EAD2027", obrigatorio: true } });
    await waitFor(() => expect(campo("Cupom de desconto").value).toBe("EAD2027"));
    fireEvent.change(campo("Cupom de desconto"), { target: { value: "" } });
    fireEvent.click(screen.getByRole("button", { name: /Validar dados/ }));
    expect(await screen.findByText("A campanha exige um cupom.")).toBeTruthy();
  });

  it("forma sem cupom desabilita o campo e o botão Validar; ENEM pede a nota", async () => {
    abrir({ campanha: { cupom: "EAD2027" } });
    await screen.findByLabelText("Nome completo");
    fireEvent.change(campo("Forma de ingresso"), { target: { value: "enem" } });
    expect(campo("Cupom de desconto").disabled).toBe(true);
    expect(campo("Cupom de desconto").value).toBe("");
    expect((screen.getByRole("button", { name: "Validar" }) as HTMLButtonElement).disabled).toBe(true);
    expect(campo("Nota do ENEM")).toBeTruthy();
  });
});

describe("Nova inscrição: cupom na loja", () => {
  it("Validar sem cupom pede o cupom", async () => {
    abrir();
    await screen.findByLabelText("Nome completo");
    fireEvent.click(screen.getByRole("button", { name: "Validar" }));
    expect(await screen.findByText("Informe um cupom.")).toBeTruthy();
  });

  it("cupom válido mostra o resumo e onde foi conferido", async () => {
    abrir();
    await screen.findByLabelText("Nome completo");
    fireEvent.change(campo("Curso"), { target: { value: "Administração" } });
    fireEvent.change(campo("Polo"), { target: { value: "P1" } });
    fireEvent.change(campo("Cupom de desconto"), { target: { value: "EAD2027" } });
    fireEvent.click(screen.getByRole("button", { name: "Validar" }));
    expect(await screen.findByText("Cupom válido — 10% off (conferido em Administração · Polo SP)")).toBeTruthy();
    expect(posts.find((p) => p.rota === "cupom/validar")?.corpo).toMatchObject({ cupom: "EAD2027", skuId: 10, poleId: "P1", forma: "vest" });
  });

  it("cupom recusado mostra o motivo; espaço no cupom nem chega à loja", async () => {
    abrir({ cupomValido: false });
    await screen.findByLabelText("Nome completo");
    fireEvent.change(campo("Cupom de desconto"), { target: { value: "ABC 1" } });
    fireEvent.click(screen.getByRole("button", { name: "Validar" }));
    expect(await screen.findByText("O cupom não pode ter espaços.")).toBeTruthy();
    expect(posts).toHaveLength(0);
    fireEvent.change(campo("Cupom de desconto"), { target: { value: "VELHO" } });
    fireEvent.click(screen.getByRole("button", { name: "Validar" }));
    expect(await screen.findByText("Cupom recusado: Cupom expirado")).toBeTruthy();
  });
});

describe("Nova inscrição: envio", () => {
  it("validação envia modo validar e lista as verificações", async () => {
    abrir();
    await preencherValido();
    fireEvent.click(screen.getByRole("button", { name: /Validar dados/ }));
    expect(await screen.findByText("1 verificação(ões) com problema.")).toBeTruthy();
    const env = posts.find((p) => p.rota === "inscricoes")!.corpo;
    expect(env).toMatchObject({ modo: "validar", skuId: 10, poleId: "P1", forma: "vest", cpf: "529.982.247-25", motor: "http", cep: "01310-100" });
    const lista = screen.getByRole("list", { name: "Verificações" });
    expect(within(lista).getByText(/✗ SIAA/)).toBeTruthy();
    expect(within(lista).getByText("CPF já inscrito")).toBeTruthy();
  });

  it("erros 422 do servidor aparecem no campo certo", async () => {
    abrir({ respostaInscricao: { status: 422, corpo: { ok: false, erros: { skuId: "Curso fora do catálogo", cpf: "CPF já cadastrado" } } } });
    await preencherValido();
    fireEvent.click(screen.getByRole("button", { name: /Validar dados/ }));
    expect(await screen.findByText("Curso fora do catálogo")).toBeTruthy();
    expect(screen.getByText("CPF já cadastrado")).toBeTruthy();
    expect(campo("Curso").getAttribute("aria-invalid")).toBe("true");
    expect(screen.getByText("Corrija os campos destacados.")).toBeTruthy();
  });

  it("real pede confirmação antes de enviar", async () => {
    abrir({ admin: true, modos: { ensaio: true, real: true }, respostaInscricao: { status: 200, corpo: { ok: true, id: "11111111-1111-1111-1111-111111111111" } } });
    await preencherValido();
    await waitFor(() => expect(modoRadio(/Real/).disabled).toBe(false));
    fireEvent.click(modoRadio(/Real/));
    fireEvent.click(screen.getByRole("button", { name: /Inscrever de verdade/ }));
    const dlg = await screen.findByRole("dialog", { name: "Criar a inscrição REAL?" });
    expect(posts.filter((p) => p.rota === "inscricoes")).toHaveLength(0);
    fireEvent.click(within(dlg).getByRole("button", { name: "Voltar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(posts.filter((p) => p.rota === "inscricoes")).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: /Inscrever de verdade/ }));
    fireEvent.click(within(await screen.findByRole("dialog")).getByRole("button", { name: "Inscrever de verdade" }));
    await waitFor(() => expect(posts.filter((p) => p.rota === "inscricoes")).toHaveLength(1));
    expect(posts.find((p) => p.rota === "inscricoes")!.corpo.modo).toBe("real");
    expect(await screen.findByText(/Execução iniciada \(real\)/)).toBeTruthy();
  });
});
