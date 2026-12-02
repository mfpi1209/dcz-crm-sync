import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const CONFIG = {
  janela_inicio_h: 9, janela_fim_h: 18, corte_min: 30, teto_diario: 3000, rampa: [100, 200], lote_max: 500, exp_segura_por_mil: 8, exp_encerra_por_mil: 15, exp_min_casos: 20,
  nivel_alvo: "graduacao", classificador: "regras", crm_rpm: 60, fila_sobe_segura: 20, fila_sobe_pausa: 40, atendentes_min: 2, falha_envio_max: 0.05, controle_pct: 5, max_msgs_ciclo: 2,
};
const ESTADO = {
  ok: true,
  instalado: true,
  controle: { ligado: true, parada_geral: false, parada_motivo: "", atualizado_por: "marcelo", atualizado_em: "2026-12-01T12:00:00Z" },
  worker: { modo: "simulacao", ultimo_tick_em: "2026-12-01T12:30:00Z", ultimo_erro: null, config: CONFIG },
  worker_vivo: true,
  fila: [{ ok: true, decisao: "liberar", aguardando: 12, maior_espera_s: 600, atendentes_online: 5, lida_em: "2026-12-01T12:30:00Z", motivo: "fila baixa" }],
  lotes: [{ ordem: 1, mensagem: "lembrete_dia10", tamanho_previsto: 300, tamanho: 280, entregues: 270, falhas: 10, parar_reclamar: 2, status: "simulado", liberado_em: "2026-12-01T12:00:00Z", motivo: "ok <b>x</b>" }],
  plano: {
    status: "proposto", simulado: true, ciclo: "2026-12", aprovado_por: null,
    resumo: { total: 1500, lotes: 5, adiados: 20, controle: 75, acoes: [{ frente: "dia10", mensagem: "lembrete_dia10", elegiveis: 1400, fora_do_alvo: 30, exclusoes: { sem_telefone: 12 } }], por_estado: { em_dia: 900 } },
  },
  carga: null,
  estados: { em_dia: "Em dia" },
  experiencia: { casos: 3, min_casos: 20, por_mil: 2.5, entregues: 1200, segura_por_mil: 8, encerra_por_mil: 15 },
  respostas: [{ rotulo: "ja_paguei", n: 7, revisar: 1 }],
  agenda: [{ dia: "2026-12-10", mensagens: ["lembrete_dia10"] }],
};
const DIARIO = { ok: true, itens: [{ criado_em: "2026-12-01T12:00:00Z", autor: "marcelo", texto: "Motor ligado na página." }] };
const BRACO = { alunos: 1000, em_dia: 800, taxa_em_dia: 0.8, taxa_ate_dia25: 0.9 };
const DIF = { diferenca_pp: 2.5, de_pp: 1.0, ate_pp: 4.0, conclusivo: true, a_mais: 25 };
const RESULTADOS = {
  ok: true, instalado: true, ciclos: ["2026-12", "2026-11"],
  textos: [{ mensagem: "firme", variante: "A", angulo: "tom firme", corpo: "Olá {nome}", botoes: ["Pagar"], problemas: [], aprovado: false }],
  resultado: {
    ciclo: "2026-12", motor: BRACO, controle: { ...BRACO, alunos: 50, em_dia: 38, taxa_em_dia: 0.76 }, em_dia: DIF, cobertura: { taxa: 0.95, receberam: 950, controle_que_recebeu: 0 },
    dia10_fechado: false, dia25_fechado: false, corte_dia10: "2026-12-14", corte_dia25: "2026-12-28", amostra_minima_controle: 100,
    por_estado: [{ estado: "em_dia", motor: BRACO, controle: BRACO, em_dia: DIF }],
    por_mensagem: [{ mensagem: "lembrete_dia10", variante: "A", sairam: 500, taxa_entrega: 0.9, taxa_leitura: 0.5, taxa_resposta: 0.1, parar_por_mil: 3, taxa_em_dia: 0.8 }],
    respostas: { ja_paguei: 4 },
  },
  comportamento: { ciclo: "2026-12", previsao: null, ritmo: null, ciclos_de_base: [], alunos_no_ciclo: 1500, pagaram_ate_hoje: 10, amostra_minima: 30, por_estado: [], por_estado_atual: {} },
};
const PADRAO = { inicio: "09:00", lotes: [100, 200, 300], pela_folga: false, intervalo_min: 30, fila_sobe_segura: 20, fila_sobe_pausa: 40, base: "dia", corte_ia: 0.1, atend_por_hora: 6, teto_dia: 0 };
const RODADAS = { ok: true, configurada: true, local: false, padrao: PADRAO, rodadas: [{ dia: "2026-11-19", arquivo: "r1.json", enviados: 4000, foram_a_atendente: 300 }, { dia: "2026-11-24", arquivo: "r2.json", enviados: 5000, foram_a_atendente: 400 }] };
const LADO = { enviados: 4000, primeiro_envio: "10:00", ultimo_envio: "15:00", pico: 40, hora_do_pico: "11:30", foram_a_atendente: 300, min_fila_acima_de_30: 12, espera_p50_min: 5, espera_p90_min: 20, sem_atendimento_no_fim: 3 };
const N = 841;
const REPRISE = {
  ok: true, parametros: { ...PADRAO, inicio: "09:30" },
  motor: { ...LADO, lotes: 8, nao_enviados: 0, min_segurando: 20, min_pausado: 0, fila_base: 4 },
  real: { ...LADO, primeiro_envio: "11:00", ultimo_envio: "16:00", pico: 90, hora_do_pico: "12:00" },
  horas: [{ hora: 9, atendentes: 5, motor_enviados: 100, motor_pico: 10, real_enviados: 0, real_pico: 0 }],
  lotes: [{ n: 1, inicio: "09:30", fim: "09:40", enviados: 100, fila: 4, atendentes: 5 }],
  trechos: [{ estado: "segurando", de: "10:00", ate: "10:20", minutos: 20, motivo: "fila subiu", causa: "fila alta" }],
  avisos: ["Aviso da reprise <i>x</i>"],
  serie: {
    de_min: 480,
    motor: Array.from({ length: N }, (_, i) => i % 40), real: Array.from({ length: N }, (_, i) => i % 90),
    motor_envios: Array.from({ length: N }, (_, i) => (i % 30 === 0 ? 10 : 0)), real_envios: Array.from({ length: N }, (_, i) => (i % 50 === 0 ? 20 : 0)),
  },
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function abrir(resposta: (c: Chamada) => Response | undefined = () => undefined, opcoes: { estado?: unknown; rodadas?: unknown; admin?: boolean; resultados?: unknown } = {}) {
  return abrirTela(
    "motor_ativacoes",
    (c) => {
      const r = resposta(c);
      if (r) return r;
      if (c.url === "/api/motor/estado") return json(opcoes.estado ?? ESTADO);
      if (c.url === "/api/motor/diario?limit=120") return json(DIARIO);
      if (c.url.startsWith("/api/motor/resultados")) return json(opcoes.resultados ?? RESULTADOS);
      if (c.url === "/api/motor/reprise/rodadas") return json(opcoes.rodadas ?? { ok: true, configurada: false, rodadas: [], padrao: PADRAO });
      if (c.url === "/api/motor/reprise") return json(REPRISE);
      return undefined;
    },
    opcoes.admin ?? true,
  );
}
const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET");
const confirmar = (v: boolean) => vi.spyOn(window, "confirm").mockReturnValue(v);
const perguntar = (v: string | null) => vi.spyOn(window, "prompt").mockReturnValue(v);
const botao = (nome: string) => screen.findByRole("button", { name: nome });

describe("Motor de Ativações", () => {
  it("ao abrir lê estado, diário, resultados e rodadas (URLs exatas) e mostra os dados", async () => {
    const ch = abrir();
    expect(await screen.findByText("Simulação")).toBeTruthy();
    await waitFor(() => expect(ch.some((c) => c.url === "/api/motor/reprise/rodadas")).toBe(true));
    expect(ch.filter((c) => c.url.startsWith("/api/motor")).map((c) => `${c.metodo} ${c.url}`).sort()).toEqual([
      "GET /api/motor/diario?limit=120",
      "GET /api/motor/estado",
      "GET /api/motor/reprise/rodadas",
      "GET /api/motor/resultados",
    ]);
    expect(screen.getByText(/Modo simulação: o motor monta os lotes/)).toBeTruthy();
    expect(screen.getByText("Ativo")).toBeTruthy();
    expect(screen.getByText("Plano do dia (simulado)")).toBeTruthy();
    expect(screen.getByText("Aguardando aprovação")).toBeTruthy();
    expect(screen.getByText("sem telefone 12")).toBeTruthy();
    expect(screen.getByText("Em dia 900")).toBeTruthy();
    expect(screen.getByText("Motor ligado na página.")).toBeTruthy();
    expect(screen.getByText(/Expediente: 9h às 18h/)).toBeTruthy();
    expect(screen.getByText("Já paguei 7 · 1 para revisão")).toBeTruthy();
    expect(screen.getByText(/3 alunos pediram para parar ou reclamaram, em 1\.200 mensagens: 2,5 por 1\.000/)).toBeTruthy();
    expect(screen.getByText("Libera")).toBeTruthy();
    expect(escritas(ch)).toEqual([]);
  });

  it("textos do servidor não viram HTML", async () => {
    abrir();
    const celula = await screen.findByText("ok <b>x</b>");
    expect(celula.querySelector("b")).toBeNull();
  });

  it("atualiza estado e diário a cada 30 s", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const ch = abrir();
    await screen.findByText("Simulação");
    const n = () => ch.filter((c) => c.url === "/api/motor/estado").length;
    expect(n()).toBe(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30100);
    });
    await waitFor(() => expect(n()).toBe(2));
    expect(ch.filter((c) => c.url === "/api/motor/diario?limit=120").length).toBe(2);
    expect(ch.filter((c) => c.url.startsWith("/api/motor/resultados")).length).toBe(1);
  });

  it("erro do servidor ao ler o estado aparece na tela", async () => {
    abrir((c) => (c.url === "/api/motor/estado" ? json({ ok: false, error: "Sem permissão para o Motor de Ativações." }, 403) : undefined));
    expect(await screen.findByText("Sem permissão para o Motor de Ativações.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Ligar" })).toBeNull();
  });

  it("sem a página no menu a tela não abre nem chama a API", async () => {
    const ch = abrirTela("motor_ativacoes", () => json({}), false, ["dashboard"]);
    expect(await screen.findByText("Voltar ao início")).toBeTruthy();
    expect(ch.some((c) => c.url.startsWith("/api/motor"))).toBe(false);
  });

  it("não instalado: só 'Instalar o motor'; cancelar a confirmação não grava", async () => {
    const conf = confirmar(false);
    const ch = abrir(undefined, { estado: { ok: true, instalado: false, agenda: [] } });
    expect(await screen.findByText("Não instalado")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Ligar" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Parada geral" })).toBeNull();
    fireEvent.click(await botao("Instalar o motor"));
    expect(conf).toHaveBeenCalledWith("Criar as tabelas do motor neste banco? Só são criadas tabelas motor_. O motor continua desligado e em simulação.");
    expect(escritas(ch)).toEqual([]);
  });

  it("instalar confirmado faz POST /api/motor/instalar com {} e avisa no toast", async () => {
    confirmar(true);
    const ch = abrir((c) => (c.url === "/api/motor/instalar" ? json({ ok: true }) : undefined), { estado: { ok: true, instalado: false, agenda: [] } });
    fireEvent.click(await botao("Instalar o motor"));
    expect(await screen.findByText("Tabelas do motor criadas. O motor segue desligado.")).toBeTruthy();
    expect(escritas(ch).map((c) => `${c.metodo} ${c.url} ${c.corpo}`)).toEqual(["POST /api/motor/instalar {}"]);
  });

  it("instalar por quem não é admin: mostra a recusa do servidor", async () => {
    confirmar(true);
    abrir((c) => (c.url === "/api/motor/instalar" ? json({ ok: false, error: "Só administrador pode instalar o motor." }, 403) : undefined), { estado: { ok: true, instalado: false, agenda: [] }, admin: false });
    fireEvent.click(await botao("Instalar o motor"));
    expect((await screen.findByRole("alert")).textContent).toContain("Só administrador pode instalar o motor.");
  });

  it("Ligar pede confirmação; recusar não grava; confirmar faz POST /api/motor/controle", async () => {
    const e = { ...ESTADO, controle: { ...ESTADO.controle, ligado: false } };
    const conf = confirmar(false);
    const ch = abrir((c) => (c.url === "/api/motor/controle" ? json({ ok: true }) : undefined), { estado: e });
    expect(await screen.findByText("Desligado")).toBeTruthy();
    fireEvent.click(await botao("Ligar"));
    expect(conf).toHaveBeenCalledWith("Ligar o motor? Em simulação nada é enviado. Com o worker em envio real, os lotes saem depois da aprovação do plano.");
    expect(escritas(ch)).toEqual([]);
    conf.mockReturnValue(true);
    fireEvent.click(await botao("Ligar"));
    expect(await screen.findByText("Motor ligado.")).toBeTruthy();
    expect(escritas(ch).map((c) => `${c.metodo} ${c.url} ${c.corpo}`)).toEqual(['POST /api/motor/controle {"acao":"ligar","motivo":""}']);
  });

  it("Desligar não pede confirmação (como a antiga) e faz POST", async () => {
    const conf = confirmar(true);
    const ch = abrir((c) => (c.url === "/api/motor/controle" ? json({ ok: true }) : undefined));
    fireEvent.click(await botao("Desligar"));
    expect(await screen.findByText("Motor desligado.")).toBeTruthy();
    expect(conf).not.toHaveBeenCalled();
    expect(escritas(ch).map((c) => c.corpo)).toEqual(['{"acao":"desligar","motivo":""}']);
  });

  it("Parada geral pergunta o motivo; cancelar não grava; com motivo faz POST", async () => {
    const ask = perguntar(null);
    const ch = abrir((c) => (c.url === "/api/motor/controle" ? json({ ok: true }) : undefined));
    fireEvent.click(await botao("Parada geral"));
    expect(ask).toHaveBeenCalledWith("Parada geral: nenhum lote sai até alguém liberar. Motivo (opcional):", "");
    expect(escritas(ch)).toEqual([]);
    ask.mockReturnValue("fila estourou");
    fireEvent.click(await botao("Parada geral"));
    expect(await screen.findByText("Parada geral acionada.")).toBeTruthy();
    expect(escritas(ch).map((c) => c.corpo)).toEqual(['{"acao":"parar","motivo":"fila estourou"}']);
  });

  it("parada acionada: mostra a faixa e o botão 'Liberar parada' (sem confirmação)", async () => {
    const e = { ...ESTADO, controle: { ligado: true, parada_geral: true, parada_motivo: "teste", atualizado_por: "ana", atualizado_em: null } };
    const conf = confirmar(true);
    const ch = abrir((c) => (c.url === "/api/motor/controle" ? json({ ok: true }) : undefined), { estado: e });
    expect(await screen.findByText("PARADA GERAL acionada por ana: teste. Nenhum lote sai até a parada ser liberada.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Parada geral" })).toBeNull();
    fireEvent.click(await botao("Liberar parada"));
    expect(await screen.findByText("Parada liberada.")).toBeTruthy();
    expect(conf).not.toHaveBeenCalled();
    expect(escritas(ch).map((c) => c.corpo)).toEqual(['{"acao":"retomar","motivo":""}']);
  });

  it("recusa do servidor ao gravar o controle aparece na tela, sem aviso de sucesso", async () => {
    perguntar("x");
    abrir((c) => (c.url === "/api/motor/controle" ? json({ ok: false, error: "Sem permissão para o Motor de Ativações." }, 403) : undefined));
    fireEvent.click(await botao("Parada geral"));
    expect((await screen.findByRole("alert")).textContent).toContain("Sem permissão para o Motor de Ativações.");
    expect(screen.queryByText("Parada geral acionada.")).toBeNull();
  });

  it("envio real: faixa de aviso forte e a campanha do dia", async () => {
    const e = { ...ESTADO, worker: { ...ESTADO.worker, modo: "real" }, plano: { ...ESTADO.plano, simulado: false, etiqueta_dia: "dia-1", campanha: { estado: "enviando", total: 100, processados: 40, falhas: 1, janela: "10h" } } };
    abrir(undefined, { estado: e });
    expect(await screen.findByText("Envio real")).toBeTruthy();
    expect(screen.getByText(/^ENVIO REAL: com o plano do dia aprovado/)).toBeTruthy();
    expect(screen.getByText("Etiqueta do dia: dia-1. Campanha do dia enviando: 40 de 100 processados, 1 falhas, janela 10h.")).toBeTruthy();
    expect(screen.getByText("Janelas de envio de hoje")).toBeTruthy();
    expect(screen.getByText("Enviado hoje")).toBeTruthy();
  });

  it("Aprovar plano simulado: confirmação; recusar não grava; confirmar faz POST com etiqueta vazia", async () => {
    const conf = confirmar(false);
    const ch = abrir((c) => (c.url === "/api/motor/plano/aprovar" ? json({ ok: true }) : undefined));
    fireEvent.click(await botao("Aprovar plano"));
    expect(conf).toHaveBeenCalledWith("Aprovar o plano simulado de hoje? Em simulação a aprovação não envia nada.");
    expect(escritas(ch)).toEqual([]);
    conf.mockReturnValue(true);
    fireEvent.click(await botao("Aprovar plano"));
    expect(await screen.findByText("Plano aprovado.")).toBeTruthy();
    expect(escritas(ch).map((c) => `${c.metodo} ${c.url} ${c.corpo}`)).toEqual(['POST /api/motor/plano/aprovar {"etiqueta":""}']);
  });

  it("Aprovar plano real pede a etiqueta: vazia ou cancelada não grava; preenchida faz POST", async () => {
    const e = { ...ESTADO, plano: { ...ESTADO.plano, simulado: false } };
    const ask = perguntar("   ");
    const ch = abrir((c) => (c.url === "/api/motor/plano/aprovar" ? json({ ok: true }) : undefined), { estado: e });
    fireEvent.click(await botao("Aprovar plano"));
    expect(ask).toHaveBeenCalled();
    expect(escritas(ch)).toEqual([]);
    ask.mockReturnValue(null);
    fireEvent.click(await botao("Aprovar plano"));
    expect(escritas(ch)).toEqual([]);
    ask.mockReturnValue(" etq-1 ");
    fireEvent.click(await botao("Aprovar plano"));
    await waitFor(() => expect(escritas(ch).map((c) => c.corpo)).toEqual(['{"etiqueta":"etq-1"}']));
  });

  it("plano já aprovado: não mostra o botão de aprovar", async () => {
    abrir(undefined, { estado: { ...ESTADO, plano: { ...ESTADO.plano, status: "aprovado", aprovado_por: "ana" } } });
    expect(await screen.findByText("Aprovado por ana")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Aprovar plano" })).toBeNull();
  });

  it("resultado do ciclo: números, aviso de ciclo aberto, tabelas; trocar o ciclo refaz a leitura com ?ciclo=", async () => {
    const ch = abrir((c) => (c.url === "/api/motor/resultados?ciclo=2026-11" ? json({ ...RESULTADOS, resultado: { ...RESULTADOS.resultado, ciclo: "2026-11" } }) : undefined));
    const bloco = await screen.findByLabelText("Resultado do ciclo");
    expect(bloco.querySelector("[data-cartao=efeito]")?.textContent).toBe("+2,5 p.p.");
    expect(within(bloco).getByText(/entre \+1,0 p\.p\. e \+4,0 p\.p\. · 25 alunos a mais em dia/)).toBeTruthy();
    expect(within(bloco).getByText(/Ciclo em andamento: "pagou em dia" só fecha depois de/)).toBeTruthy();
    expect(within(bloco).getByText(/Grupo de controle com 50 alunos: abaixo de 100/)).toBeTruthy();
    expect(within(bloco).getByText("Respostas: Já paguei 4")).toBeTruthy();
    expect(screen.getByLabelText("Textos dos avisos").textContent).toContain("Proposta: falta aprovar e cadastrar");
    fireEvent.change(within(bloco).getByLabelText("Ciclo"), { target: { value: "2026-11" } });
    await waitFor(() => expect(ch.some((c) => c.url === "/api/motor/resultados?ciclo=2026-11")).toBe(true));
    expect(escritas(ch)).toEqual([]);
  });

  it("reprise some quando o servidor não tem rodadas e não chama a reprise", async () => {
    const ch = abrir();
    await screen.findByText("Simulação");
    await waitFor(() => expect(ch.some((c) => c.url === "/api/motor/reprise/rodadas")).toBe(true));
    expect(screen.queryByLabelText("Reprise de uma rodada real")).toBeNull();
    expect(ch.some((c) => c.url === "/api/motor/reprise")).toBe(false);
  });

  it("reprise com rodadas: mostra o bloco, roda a rodada padrão e refaz só no clique", async () => {
    const ch = abrir(undefined, { rodadas: RODADAS });
    const bloco = await screen.findByLabelText("Reprise de uma rodada real");
    await within(bloco).findByText("Motor e dia real");
    const corpoInicial = JSON.parse(escritas(ch)[0].corpo || "{}");
    expect(escritas(ch).map((c) => `${c.metodo} ${c.url}`)).toEqual(["POST /api/motor/reprise"]);
    expect(corpoInicial.arquivo).toBe("r1.json");
    expect(corpoInicial.parametros).toEqual({ inicio: "09:00", lotes: [100, 200, 300], pela_folga: false, intervalo_min: 30, fila_sobe_segura: 20, fila_sobe_pausa: 40, base: "dia", corte_ia: 0.1, atend_por_hora: 6, teto_dia: 0 });
    expect(within(bloco).getByText("19/11/2026 · 4.000 envios · 300 foram a atendente")).toBeTruthy();
    expect((within(bloco).getByLabelText("Início (9h às 10h)") as HTMLInputElement).value).toBe("09:30");
    expect(within(bloco).getByText("Aviso da reprise <i>x</i>")).toBeTruthy();
    expect(within(bloco).getByText("fila alta")).toBeTruthy();
    expect(within(bloco).getByRole("img").getAttribute("aria-label")).toContain("Envios acumulados");
    expect(escritas(ch).length).toBe(1);
    fireEvent.change(within(bloco).getByLabelText("Rodada"), { target: { value: "r2.json" } });
    fireEvent.change(within(bloco).getByLabelText("Tamanho do lote"), { target: { value: "folga" } });
    expect(escritas(ch).length).toBe(1);
    fireEvent.click(within(bloco).getByRole("button", { name: "Refazer a rodada" }));
    await waitFor(() => expect(escritas(ch).length).toBe(2));
    const c2 = JSON.parse(escritas(ch)[1].corpo || "{}");
    expect(c2.arquivo).toBe("r2.json");
    expect(c2.parametros.pela_folga).toBe(true);
    fireEvent.click(within(bloco).getByRole("button", { name: "Voltar ao padrão" }));
    await waitFor(() => expect(escritas(ch).length).toBe(3));
    expect(JSON.parse(escritas(ch)[2].corpo || "{}").parametros.pela_folga).toBe(false);
  });

  it("erro da reprise aparece no bloco", async () => {
    abrir((c) => (c.url === "/api/motor/reprise" ? json({ ok: false, error: "Pasta de rodadas não configurada (MOTOR_REPRISE_DIR)." }, 404) : undefined), { rodadas: RODADAS });
    const bloco = await screen.findByLabelText("Reprise de uma rodada real");
    expect(await within(bloco).findByText("Pasta de rodadas não configurada (MOTOR_REPRISE_DIR).")).toBeTruthy();
  });
});
