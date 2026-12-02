import { act, cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const JOB = { status: "running", total: 10, processados: 4, sucesso: 3, sem_materias: 1, erros: 0, ultimo_rgm: "50574191", ultimo_aluno: "Ana Lima", eta_segundos: 90 };
const FIM = { ...JOB, status: "done", processados: 10 };

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, admin = true) {
  return abrirTela(
    "materias_alunos",
    (c) => {
      if (c.url === "/api/materias-alunos/status") return json({ ok: true, job: null });
      return resposta(c);
    },
    admin,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const confirmar = (v: boolean) => vi.spyOn(window, "confirm").mockReturnValue(v);

function enviarArquivo() {
  const f = new File(["x"], "matriculados.xlsx", { type: "application/octet-stream" });
  fireEvent.change(screen.getByLabelText("Arquivo .xlsx"), { target: { files: [f] } });
}
const dataIni = () => screen.getByLabelText("Data inicial");

describe("Matérias dos Alunos", () => {
  it("ao abrir lê só o status e não mostra progresso sem job rodando", async () => {
    const ch = abrir();
    await screen.findByText("Relação de matriculados por polo");
    await waitFor(() => expect(ch.some((c) => c.url === "/api/materias-alunos/status")).toBe(true));
    expect(ch.filter((c) => c.url.startsWith("/api/materias-alunos")).map((c) => `${c.metodo} ${c.url}`)).toEqual(["GET /api/materias-alunos/status"]);
    expect(screen.queryByLabelText("Progresso")).toBeNull();
    expect((screen.getByText("Iniciar processamento") as HTMLButtonElement).disabled).toBe(true);
  });

  it("valida arquivo e data antes de enviar", async () => {
    const ch = abrir();
    await screen.findByText("Analisar");
    fireEvent.click(screen.getByText("Analisar"));
    expect(await screen.findByText("Envie a planilha antes.")).toBeTruthy();
    enviarArquivo();
    fireEvent.click(screen.getByText("Analisar"));
    expect((await screen.findByRole("alert")).textContent).toContain("Escolha uma Data Matrícula");
    fireEvent.change(screen.getByLabelText("Modo da data"), { target: { value: "intervalo" } });
    fireEvent.change(dataIni(), { target: { value: "2026-11-10" } });
    fireEvent.change(screen.getByLabelText("Data final"), { target: { value: "2026-11-01" } });
    fireEvent.click(screen.getByText("Analisar"));
    expect(await screen.findByText("A data inicial não pode ser maior que a final.")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("Analisar envia o arquivo e os filtros e mostra os números; Iniciar só depois", async () => {
    const ch = abrir((c) => (c.url === "/api/materias-alunos/preview" ? json({ ok: true, total: 1200, ja_consultados: 200, pendentes: 1000, eta_segundos: 15000 }) : undefined));
    await screen.findByText("Analisar");
    enviarArquivo();
    fireEvent.change(dataIni(), { target: { value: "2026-11-10" } });
    fireEvent.click(screen.getByText("Analisar"));
    expect(await screen.findByText("1.200")).toBeTruthy();
    expect(screen.getByText("4h 10min")).toBeTruthy();
    const e = escritas(ch);
    expect(e.map((c) => `${c.metodo} ${c.url}`)).toEqual(["POST /api/materias-alunos/preview"]);
    const f = e[0].formulario!;
    expect((f.get("matriculados") as File).name).toBe("matriculados.xlsx");
    expect([f.get("modo_data"), f.get("data_ini"), f.get("data_matricula"), f.get("intervalo"), f.get("data_fim")]).toEqual(["unica", "2026-11-10", "2026-11-10", "15", null]);
    expect((screen.getByText("Iniciar processamento") as HTMLButtonElement).disabled).toBe(false);
  });

  it("tudo pendente já consultado: avisa e trava o Iniciar", async () => {
    abrir((c) => (c.url === "/api/materias-alunos/preview" ? json({ ok: true, total: 5, ja_consultados: 5, pendentes: 0, eta_segundos: 0 }) : undefined));
    await screen.findByText("Analisar");
    enviarArquivo();
    fireEvent.change(screen.getByLabelText("Modo da data"), { target: { value: "tudo" } });
    fireEvent.click(screen.getByText("Analisar"));
    expect(await screen.findByText("Todos os RGMs desse filtro já foram consultados.")).toBeTruthy();
    expect((screen.getByText("Iniciar processamento") as HTMLButtonElement).disabled).toBe(true);
  });

  it("erro do servidor ao analisar fica na tela", async () => {
    abrir((c) => (c.url === "/api/materias-alunos/preview" ? json({ ok: false, error: "Planilha sem a coluna RGM" }, 400) : undefined));
    await screen.findByText("Analisar");
    enviarArquivo();
    fireEvent.change(dataIni(), { target: { value: "2026-11-10" } });
    fireEvent.click(screen.getByText("Analisar"));
    expect(await screen.findByText("Erro ao analisar: Planilha sem a coluna RGM")).toBeTruthy();
  });

  async function prepararInicio(resposta: (c: Chamada) => Response | undefined) {
    const ch = abrir((c) => {
      if (c.url === "/api/materias-alunos/preview") return json({ ok: true, total: 10, ja_consultados: 0, pendentes: 10, eta_segundos: 150 });
      return resposta(c);
    });
    await screen.findByText("Analisar");
    enviarArquivo();
    fireEvent.change(dataIni(), { target: { value: "2026-11-10" } });
    fireEvent.click(screen.getByText("Analisar"));
    await screen.findByText("Pendentes");
    await waitFor(() => expect((screen.getByText("Iniciar processamento") as HTMLButtonElement).disabled).toBe(false));
    return ch;
  }

  it("Iniciar pede confirmação, grava com POST /start e mostra o progresso", async () => {
    const conf = confirmar(true);
    const ch = await prepararInicio((c) => (c.url === "/api/materias-alunos/start" ? json({ ok: true, job: JOB }) : undefined));
    fireEvent.click(screen.getByText("Iniciar processamento"));
    expect(await screen.findByLabelText("Progresso")).toBeTruthy();
    expect(conf).toHaveBeenCalledWith("Iniciar processamento em lote? O intervalo entre alunos é 15s.");
    expect(escritas(ch).map((c) => `${c.metodo} ${c.url}`)).toEqual(["POST /api/materias-alunos/preview", "POST /api/materias-alunos/start"]);
    expect(document.querySelector("[data-rotulo-progresso]")?.textContent).toBe("4 / 10 (40%)");
    expect(document.querySelector("[data-situacao]")?.textContent).toBe("Estimativa: 1min");
    expect(document.querySelector("[data-ultimo-rgm]")?.textContent).toBe("50574191");
    expect(screen.getByText("Cancelar")).toBeTruthy();
  });

  it("Iniciar com a confirmação recusada não grava", async () => {
    confirmar(false);
    const ch = await prepararInicio(() => undefined);
    fireEvent.click(screen.getByText("Iniciar processamento"));
    expect(escritas(ch).map((c) => c.url)).toEqual(["/api/materias-alunos/preview"]);
  });

  it("Iniciar com sessão do SIAA expirada mostra o aviso com o texto do servidor", async () => {
    confirmar(true);
    await prepararInicio((c) => (c.url === "/api/materias-alunos/start" ? json({ ok: false, session_expired: true, error: "Cookie morto <b>x</b>" }, 503) : undefined));
    fireEvent.click(screen.getByText("Iniciar processamento"));
    const banner = await screen.findByLabelText("Sessão do SIAA expirada");
    expect(banner.textContent).toContain("Cookie morto <b>x</b>");
    expect(banner.querySelector("b")).toBeNull();
    expect(banner.querySelector("a")?.getAttribute("href")).toBe("/#siaa_sessao");
    fireEvent.click(screen.getByText("Fechar"));
    expect(screen.queryByLabelText("Sessão do SIAA expirada")).toBeNull();
  });

  it("Iniciar com outro erro do servidor aparece na tela", async () => {
    confirmar(true);
    await prepararInicio((c) => (c.url === "/api/materias-alunos/start" ? json({ ok: false, error: "Já existe um job rodando" }, 409) : undefined));
    fireEvent.click(screen.getByText("Iniciar processamento"));
    expect(await screen.findByText("Erro ao iniciar: Já existe um job rodando")).toBeTruthy();
  });

  it("com job rodando ao abrir, retoma o progresso e atualiza a cada 3 s até terminar", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let n = 0;
    const ch = abrirTela("materias_alunos", (c) => {
      if (c.url === "/api/materias-alunos/status") return json({ ok: true, job: n++ === 0 ? JOB : FIM });
      return undefined;
    });
    expect(await screen.findByLabelText("Progresso")).toBeTruthy();
    expect(screen.getByText("Cancelar")).toBeTruthy();
    expect((screen.getByText("Analisar") as HTMLButtonElement).disabled).toBe(true);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3100);
    });
    await waitFor(() => expect(document.querySelector("[data-situacao]")?.textContent).toBe("Concluído"));
    expect(screen.queryByText("Cancelar")).toBeNull();
    const antes = ch.filter((c) => c.url === "/api/materias-alunos/status").length;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000);
    });
    expect(ch.filter((c) => c.url === "/api/materias-alunos/status").length).toBe(antes);
  });

  it("job com sessão expirada mostra o aviso com a mensagem do job", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let n = 0;
    abrirTela("materias_alunos", (c) => {
      if (c.url === "/api/materias-alunos/status") return json({ ok: true, job: n++ === 0 ? JOB : { ...JOB, status: "session_expired", ultima_msg: "SIAA 302" } });
      return undefined;
    });
    await screen.findByLabelText("Progresso");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3100);
    });
    expect((await screen.findByLabelText("Sessão do SIAA expirada")).textContent).toContain("SIAA 302");
    expect(document.querySelector("[data-situacao]")?.textContent).toBe("Sessão expirada");
  });

  it("Cancelar pede confirmação e manda POST /cancel; recusar não grava", async () => {
    const conf = confirmar(false);
    const ch = abrirTela("materias_alunos", (c) => {
      if (c.url === "/api/materias-alunos/status") return json({ ok: true, job: JOB });
      if (c.url === "/api/materias-alunos/cancel") return json({ ok: true });
      return undefined;
    });
    await screen.findByLabelText("Progresso");
    fireEvent.click(screen.getByText("Cancelar"));
    expect(conf).toHaveBeenCalledWith("Cancelar o processamento em andamento?");
    expect(escritas(ch)).toEqual([]);
    conf.mockReturnValue(true);
    fireEvent.click(screen.getByText("Cancelar"));
    await waitFor(() => expect(escritas(ch).map((c) => `${c.metodo} ${c.url}`)).toEqual(["POST /api/materias-alunos/cancel"]));
    expect(await screen.findByText("Cancelamento pedido.")).toBeTruthy();
  });

  it("quem não é admin vê o aviso e a tela não chama a API", async () => {
    const ch = abrir(() => undefined, false);
    expect(await screen.findByText("Você não tem permissão para esta tela.")).toBeTruthy();
    expect(ch.filter((c) => c.url.startsWith("/api/materias-alunos"))).toEqual([]);
    expect(screen.queryByText("Analisar")).toBeNull();
  });
});
