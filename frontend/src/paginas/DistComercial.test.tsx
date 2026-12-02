import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type Chamada, abrirTela, json } from "../testeTela";
import { calcularModo, chaveTurno, detectarAlteracoes, mapaCompleto, payloadSnapshot, segmentosDaJanela, URL_CARREGAR, URL_CRIAR, URL_EXCLUIR, URL_SALVAR } from "./dist-comercial/base";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const ANA = { id: 1, id_lead: 111, nome: "Ana", status: "ATIVO", quantidade_leads: 2, observacao: "" };
const BIA = { id: 2, id_lead: 222, nome: "Bia", status: "INATIVO", quantidade_leads: 1, observacao: "folga" };
const MAPA = { "111": "dia", "222": "noite" };
const REGRA = { id: 7, hora_inicio: "17:00:00", hora_fim: "22:00:00", turno_alvo: "noite", enabled: true, last_run_at: null, last_run_result: null };
const SNAPS = { dia: null, noite: { payload: { "222": "INATIVO", "333": "ATIVO" }, taken_at: "2026-12-01T20:00:00Z", taken_by: "adm" } };

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

interface Op {
  lista?: unknown;
  mapa?: () => Response;
  n8n?: (c: Chamada) => Response;
  snaps?: unknown;
  regras?: unknown[];
  extra?: (c: Chamada) => Response | undefined;
}

function abrir(o: Op = {}) {
  return abrirTela(
    "dist_comercial",
    (c) => {
      const x = o.extra?.(c);
      if (x) return x;
      if (c.url === "/api/dist-comercial/turno-map" && c.metodo === "GET") return (o.mapa ?? (() => json({ ok: true, map: MAPA })))();
      if (c.url === "/api/dist-comercial/turno-map" && c.metodo === "PUT") return json({ ok: true });
      if (c.url === URL_CARREGAR || c.url === URL_SALVAR || c.url === URL_CRIAR || c.url === URL_EXCLUIR) {
        if (o.n8n) return o.n8n(c);
        return c.url === URL_CARREGAR ? json(o.lista ?? [ANA, BIA]) : json({ ok: true });
      }
      if (c.url === "/api/dist-comercial/snapshot" && c.metodo === "GET") return json({ ok: true, snapshots: o.snaps ?? { dia: null, noite: null } });
      if (c.url === "/api/dist-comercial/snapshot" && c.metodo === "POST") return json({ ok: true, count: 1 });
      if (c.url === "/api/dist-comercial/rules" && c.metodo === "GET") return json({ ok: true, rules: o.regras ?? [REGRA] });
      if (c.url === "/api/dist-comercial/apply-log?limit=20") return json({ ok: true, log: [{ resultado: "ok", turno_alvo: "noite", origem: "auto", autor: null, executed_at: "2026-12-01T20:00:00Z", mensagem: "aplicado" }] });
      if (c.url.startsWith("/api/dist-comercial/")) return json({ ok: true });
      return undefined;
    },
    true,
    ["dashboard", "dist_comercial"],
  );
}

const escritas = (ch: Chamada[]) => ch.filter((c) => c.metodo !== "GET" && c.url !== URL_CARREGAR);
const corpo = (c: Chamada) => JSON.parse(c.corpo ?? "{}");
const linha = (nome: string) => screen.getByText(nome).closest("tr") as HTMLElement;
const esperar = () => screen.findByText("Ana");
const botao = (nome: string) => screen.getByRole("button", { name: nome });

describe("contas", () => {
  const dados = [ANA, BIA];
  it("chave, mapa completo e payload do snapshot", () => {
    expect(chaveTurno({ id: 5, id_lead: null })).toBe("5");
    expect(chaveTurno(ANA)).toBe("111");
    expect(mapaCompleto(dados, { "222": "noite" })).toEqual({ "111": "dia", "222": "noite" });
    expect(payloadSnapshot(dados, MAPA, "noite")).toEqual({ "222": "INATIVO" });
    expect(payloadSnapshot(dados, MAPA, "dia")).toEqual({ "111": "ATIVO" });
  });
  it("detecta alterações com o corpo da antiga", () => {
    const depois = [{ ...ANA, status: "INATIVO", observacao: "x" }, { ...BIA, quantidade_leads: 3 }];
    expect(detectarAlteracoes(depois, dados).map((a) => [a.nome, a.campo, a.valorAnterior, a.valorNovo, a.status])).toEqual([
      ["Ana", "status", "ATIVO", "INATIVO", "INATIVO"],
      ["Ana", "observacao", "(vazio)", "x", "INATIVO"],
      ["Bia", "quantidade_leads", 1, 3, "INATIVO"],
    ]);
  });
  it("Modo: alvo usa o snapshot, oposto vira INATIVO", () => {
    const p = calcularModo(dados, "noite", MAPA, { "222": "INATIVO" });
    expect(p.mudancas.map((m) => [m.pessoa.nome, m.novoStatus])).toEqual([["Ana", "INATIVO"]]);
    expect(p.semMudanca).toBe(1);
    const q = calcularModo(dados, "noite", MAPA, null);
    expect(q.mudancas.map((m) => [m.pessoa.nome, m.novoStatus])).toEqual([["Ana", "INATIVO"], ["Bia", "ATIVO"]]);
  });
  it("régua cruzando a meia-noite tem dois trechos do alvo", () => {
    expect(segmentosDaJanela("17:00", "22:00").map((s) => s.tipo)).toEqual(["oposto", "alvo", "oposto"]);
    expect(segmentosDaJanela("22:00", "06:00").map((s) => [s.de, s.ate, s.tipo])).toEqual([[0, 360, "alvo"], [360, 1320, "oposto"], [1320, 1440, "alvo"]]);
  });
});

describe("carga", () => {
  it("lê a divisão e depois o n8n, mostra dia e noite e não grava nada", async () => {
    const ch = abrir();
    await esperar();
    const urls = ch.map((c) => c.url).filter((u) => u.includes("dist-comercial") || u.startsWith("https://"));
    expect(urls).toEqual(["/api/dist-comercial/turno-map", URL_CARREGAR]);
    expect(ch.find((c) => c.url === URL_CARREGAR)?.metodo).toBe("POST");
    expect(escritas(ch)).toEqual([]);
    expect(linha("Ana").getAttribute("data-turno")).toBe("dia");
    expect(linha("Bia").getAttribute("data-turno")).toBe("noite");
    expect(screen.getByText("2 registros")).toBeTruthy();
    await waitFor(() => expect(screen.getByText("2 registros carregados com sucesso!")).toBeTruthy());
  });
  it("filtro por status só filtra na tela", async () => {
    const ch = abrir();
    await esperar();
    const n = ch.length;
    fireEvent.change(screen.getByLabelText("Filtrar por"), { target: { value: "INATIVO" } });
    expect(screen.queryByText("Ana")).toBeNull();
    expect(screen.getByText("Bia")).toBeTruthy();
    expect(ch.length).toBe(n);
  });
  it("falha do n8n mostra o erro na tela", async () => {
    abrir({ n8n: () => json({}, 500) });
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao carregar dados. Tente novamente.");
  });
  it("resposta que não é lista também é erro", async () => {
    abrir({ lista: { erro: true } });
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao carregar dados. Tente novamente.");
  });
  it("sem a divisão dia/noite, bloqueia mover, Turno e Excluir (ela é reescrita inteira)", async () => {
    const ch = abrir({ mapa: () => json({ error: "banco fora" }, 500) });
    await esperar();
    expect((await screen.findAllByRole("alert"))[0].textContent).toContain("Não foi possível carregar a divisão dia/noite: banco fora");
    expect((botao("Turno dia") as HTMLButtonElement).disabled).toBe(true);
    expect((within(linha("Ana")).getByRole("button", { name: /→ Noite/ }) as HTMLButtonElement).disabled).toBe(true);
    expect((within(linha("Ana")).getByRole("button", { name: /Excluir/ }) as HTMLButtonElement).disabled).toBe(true);
    expect(escritas(ch)).toEqual([]);
  });
});

describe("turno e edição", () => {
  it("mover de turno envia o mapa completo (PUT)", async () => {
    const ch = abrir();
    await esperar();
    fireEvent.click(within(linha("Ana")).getByRole("button", { name: /→ Noite/ }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    const w = escritas(ch)[0];
    expect([w.metodo, w.url, corpo(w)]).toEqual(["PUT", "/api/dist-comercial/turno-map", { map: { "111": "noite", "222": "noite" } }]);
    await waitFor(() => expect(linha("Ana").getAttribute("data-turno")).toBe("noite"));
  });

  it("Turno noite: cancelar não muda; confirmar muda só a tela (pendente até Salvar)", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = abrir({ snaps: SNAPS });
    await esperar();
    fireEvent.click(botao("Turno noite"));
    await waitFor(() => expect(conf).toHaveBeenCalled());
    expect(conf.mock.calls[0][0]).toBe(
      "Aplicar Modo NOITE\n(respeitando snapshot anterior — quem estava INATIVO permanece INATIVO)\n\n  ATIVAR:    0 consultor(es)\n  INATIVAR:  1 consultor(es)\n  Sem mudanca: 1\n\nAs mudancas ficam pendentes ate voce clicar em SALVAR.\nAo SALVAR, o snapshot NOITE sera atualizado com o estado final.",
    );
    expect(within(linha("Ana")).getByText("Ativo", { selector: "span" })).toBeTruthy();
    conf.mockReturnValue(true);
    fireEvent.click(botao("Turno noite"));
    await waitFor(() => expect(within(linha("Ana")).getByText("Inativo", { selector: "span" })).toBeTruthy());
    expect(escritas(ch)).toEqual([]);
    expect(ch.filter((c) => c.url === "/api/dist-comercial/snapshot").length).toBe(2);
  });

  it("Turno sem diferença avisa na tela e não pede confirmação", async () => {
    const conf = vi.spyOn(window, "confirm");
    abrir({ lista: [{ ...ANA, status: "ATIVO" }] });
    await esperar();
    fireEvent.click(botao("Turno dia"));
    expect((await screen.findByText("Todos os consultores ja estao no modo DIA.")).textContent).toBeTruthy();
    expect(conf).not.toHaveBeenCalled();
  });

  it("Salvar sem alteração não chama o n8n", async () => {
    const ch = abrir();
    await esperar();
    fireEvent.click(botao("Salvar"));
    expect(await screen.findByText("Nenhuma alteração detectada")).toBeTruthy();
    expect(ch.filter((c) => c.url === URL_SALVAR)).toEqual([]);
  });

  it("Salvar envia as alterações ao n8n com o corpo da antiga; sem Turno pendente não há snapshot", async () => {
    const ch = abrir();
    await esperar();
    fireEvent.change(within(linha("Ana")).getByLabelText("Status de Ana"), { target: { value: "INATIVO" } });
    const obs = within(linha("Bia")).getByLabelText("Observação de Bia");
    fireEvent.change(obs, { target: { value: "volta segunda" } });
    fireEvent.blur(obs);
    const qtd = within(linha("Bia")).getByLabelText("Quantidade de leads de Bia");
    fireEvent.change(qtd, { target: { value: "4" } });
    fireEvent.blur(qtd);
    fireEvent.click(botao("Salvar"));
    await waitFor(() => expect(ch.filter((c) => c.url === URL_SALVAR).length).toBe(1));
    const c = ch.find((x) => x.url === URL_SALVAR)!;
    const b = corpo(c);
    expect(typeof b.timestamp).toBe("string");
    expect(b.alteracoes).toEqual([
      { id_lead: 111, nome: "Ana", campo: "status", valorAnterior: "ATIVO", valorNovo: "INATIVO", status: "INATIVO" },
      { id_lead: 222, nome: "Bia", campo: "quantidade_leads", valorAnterior: 1, valorNovo: 4, status: "INATIVO" },
      { id_lead: 222, nome: "Bia", campo: "observacao", valorAnterior: "folga", valorNovo: "volta segunda", status: "INATIVO" },
    ]);
    await screen.findByText("3 alteração(ões) salva(s) com sucesso!");
    expect(escritas(ch).map((x) => x.url)).toEqual([URL_SALVAR]);
    fireEvent.click(botao("Salvar"));
    expect(await screen.findByText("Nenhuma alteração detectada")).toBeTruthy();
  });

  it("Turno + Salvar grava o mapa completo e o snapshot do turno", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = abrir();
    await esperar();
    fireEvent.click(botao("Turno noite"));
    await waitFor(() => expect(within(linha("Ana")).getByText("Inativo", { selector: "span" })).toBeTruthy());
    fireEvent.click(botao("Salvar"));
    await waitFor(() => expect(escritas(ch).map((x) => x.metodo + " " + x.url)).toEqual([`POST ${URL_SALVAR}`, "PUT /api/dist-comercial/turno-map", "POST /api/dist-comercial/snapshot"]));
    const [, put, snap] = escritas(ch);
    expect(corpo(put)).toEqual({ map: { "111": "dia", "222": "noite" } });
    expect(corpo(snap)).toEqual({ turno: "noite", payload: { "222": "ATIVO" } });
    expect(await screen.findByText("Snapshot do turno NOITE atualizado (1 consultor[es]). Regra automatica vai usar esta configuracao.")).toBeTruthy();
  });

  it("falha ao salvar no n8n: mensagem na tela e nada de snapshot", async () => {
    const ch = abrir({ n8n: (c) => (c.url === URL_SALVAR ? json({}, 500) : json([ANA, BIA])) });
    await esperar();
    fireEvent.change(within(linha("Ana")).getByLabelText("Status de Ana"), { target: { value: "INATIVO" } });
    fireEvent.click(botao("Salvar"));
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao salvar alterações. Tente novamente.");
    expect(escritas(ch).length).toBe(1);
  });

  it("Salvar não envia duas vezes no duplo clique", async () => {
    const ch = abrir();
    await esperar();
    fireEvent.change(within(linha("Ana")).getByLabelText("Status de Ana"), { target: { value: "INATIVO" } });
    fireEvent.click(botao("Salvar"));
    fireEvent.click(botao("Salvar"));
    await screen.findByText("1 alteração(ões) salva(s) com sucesso!");
    expect(ch.filter((c) => c.url === URL_SALVAR).length).toBe(1);
  });
});

describe("adicionar e excluir consultor", () => {
  const abrirAdd = async (o: Op = {}) => {
    const ch = abrir(o);
    await esperar();
    fireEvent.click(botao("Adicionar"));
    return ch;
  };
  const preencher = (nome: string, id: string) => {
    fireEvent.change(screen.getByLabelText("Nome"), { target: { value: nome } });
    fireEvent.change(screen.getByLabelText(/ID Kommo/), { target: { value: id } });
  };
  const enviar = () => fireEvent.submit(screen.getByRole("form", { name: "Adicionar consultor" }));

  it("valida nome, id e id repetido sem chamar o n8n", async () => {
    const ch = await abrirAdd();
    preencher("   ", "5");
    enviar();
    expect((await screen.findByRole("alert")).textContent).toBe("Informe o nome do consultor");
    preencher("Caio", "0");
    enviar();
    await waitFor(() => expect(screen.getByRole("alert").textContent).toBe("ID Kommo inválido"));
    preencher("Caio", "222");
    enviar();
    await waitFor(() => expect(screen.getByRole("alert").textContent).toBe("Este ID Kommo já está cadastrado no painel"));
    expect(ch.filter((c) => c.url === URL_CRIAR)).toEqual([]);
  });

  it("cancelar não grava", async () => {
    const ch = await abrirAdd();
    preencher("Caio", "333");
    fireEvent.click(screen.getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(ch.filter((c) => c.url === URL_CRIAR)).toEqual([]);
  });

  it("cadastra com o corpo da antiga (quantidade limitada a 1–5) e relê a lista", async () => {
    const ch = await abrirAdd();
    preencher("  Caio ", "333");
    fireEvent.change(screen.getByLabelText("Status"), { target: { value: "INATIVO" } });
    fireEvent.change(screen.getByLabelText("Quantidade de leads"), { target: { value: "9" } });
    fireEvent.change(screen.getByLabelText("Observação"), { target: { value: " novo " } });
    enviar();
    await waitFor(() => expect(ch.filter((c) => c.url === URL_CRIAR).length).toBe(1));
    const b = corpo(ch.find((c) => c.url === URL_CRIAR)!);
    expect(typeof b.timestamp).toBe("string");
    delete b.timestamp;
    expect(b).toEqual({ nome: "Caio", id_lead: 333, status: "INATIVO", quantidade_leads: 5, observacao: "novo" });
    await waitFor(() => expect(ch.filter((c) => c.url === URL_CARREGAR).length).toBe(2));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("erro do n8n fica na janela", async () => {
    await abrirAdd({ n8n: (c) => (c.url === URL_CRIAR ? json({}, 500) : json([ANA, BIA])) });
    preencher("Caio", "333");
    enviar();
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao cadastrar. Verifique o webhook criar_consultor no n8n.");
    expect(screen.getByRole("dialog")).toBeTruthy();
  });

  const excluirAna = () => fireEvent.click(within(linha("Ana")).getByRole("button", { name: /Excluir/ }));

  it("Excluir: cancelar não chama o n8n", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = abrir();
    await esperar();
    excluirAna();
    expect(conf).toHaveBeenCalledWith('Excluir "Ana" da distribuição comercial?\n\nIsso remove o consultor do painel (cadastro no n8n). Não apaga o usuário no Kommo.');
    expect(ch.filter((c) => c.url === URL_EXCLUIR)).toEqual([]);
  });

  it("Excluir: n8n, divisão sem o consultor, snapshots limpos e lista relida", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = abrir({ snaps: { dia: { payload: { "111": "ATIVO", "444": "ATIVO" } }, noite: { payload: { "222": "ATIVO" } } } });
    await esperar();
    excluirAna();
    await waitFor(() => expect(ch.filter((c) => c.url === URL_CARREGAR).length).toBe(2));
    const e = escritas(ch).map((x) => [x.metodo, x.url, corpo(x)] as const);
    const del = e[0];
    expect(del[1]).toBe(URL_EXCLUIR);
    expect({ ...del[2], timestamp: "t" }).toEqual({ id: 1, id_lead: 111, nome: "Ana", timestamp: "t" });
    expect(e[1]).toEqual(["PUT", "/api/dist-comercial/turno-map", { map: { "222": "noite" } }]);
    expect(e[2]).toEqual(["POST", "/api/dist-comercial/snapshot", { turno: "dia", payload: { "444": "ATIVO" } }]);
    expect(e.length).toBe(3);
  });

  it("Excluir: 404 do webhook mostra a mensagem da antiga e não mexe na divisão", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    const ch = abrir({ n8n: (c) => (c.url === URL_EXCLUIR ? json({}, 404) : json([ANA, BIA])) });
    await esperar();
    excluirAna();
    expect((await screen.findByRole("alert")).textContent).toBe("Webhook excluir_consultor ainda não existe no n8n. Crie o fluxo espelhando criar_consultor (remover a linha do cadastro).");
    expect(escritas(ch).map((x) => x.url)).toEqual([URL_EXCLUIR]);
    expect(screen.getByText("Ana")).toBeTruthy();
  });
});

describe("regras automáticas", () => {
  const abrirRegras = async (o: Op = {}) => {
    const ch = abrir(o);
    await esperar();
    fireEvent.click(botao("Regras"));
    await screen.findByTestId("regra-7");
    return ch;
  };

  it("ao abrir lê regras, snapshots e histórico (e nada mais)", async () => {
    const ch = await abrirRegras({ snaps: SNAPS });
    const lidas = ch.filter((c) => c.url.startsWith("/api/dist-comercial/") && c.url !== "/api/dist-comercial/turno-map").map((c) => c.url).sort();
    expect(lidas).toEqual(["/api/dist-comercial/apply-log?limit=20", "/api/dist-comercial/rules", "/api/dist-comercial/snapshot"]);
    expect(escritas(ch)).toEqual([]);
    expect(screen.getByText("Snapshot DIA")).toBeTruthy();
    expect(screen.getByText(/Nunca criado/)).toBeTruthy();
    expect(screen.getByText(/consultor\(es\) no snapshot/)).toBeTruthy();
  });

  it("criar regra: corpo da antiga e relê só as regras", async () => {
    const ch = await abrirRegras();
    fireEvent.click(screen.getByRole("button", { name: "Adicionar regra" }));
    fireEvent.change(screen.getByLabelText("Turno da janela", { selector: "form select" }), { target: { value: "dia" } });
    expect((screen.getByLabelText("Começa às") as HTMLInputElement).value).toBe("07:00");
    expect((screen.getByLabelText("Termina às") as HTMLInputElement).value).toBe("17:00");
    fireEvent.click(screen.getByRole("button", { name: "Criar regra" }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    const w = escritas(ch)[0];
    expect([w.metodo, w.url, corpo(w)]).toEqual(["POST", "/api/dist-comercial/rules", { hora_inicio: "07:00", hora_fim: "17:00", turno_alvo: "dia", enabled: true }]);
    await waitFor(() => expect(ch.filter((c) => c.url === "/api/dist-comercial/rules" && c.metodo === "GET").length).toBe(2));
  });

  it("criar regra recusada pelo servidor mostra a mensagem na janela", async () => {
    await abrirRegras({ extra: (c) => (c.metodo === "POST" && c.url === "/api/dist-comercial/rules" ? json({ error: "hora_inicio e hora_fim nao podem ser iguais" }, 400) : undefined) });
    fireEvent.click(screen.getByRole("button", { name: "Adicionar regra" }));
    fireEvent.click(screen.getByRole("button", { name: "Criar regra" }));
    expect((await screen.findByText(/Falha ao criar regra/)).textContent).toBe("Falha ao criar regra: hora_inicio e hora_fim nao podem ser iguais");
  });

  it("editar: PATCH só com o campo mudado", async () => {
    const ch = await abrirRegras();
    fireEvent.change(screen.getByLabelText("Início da regra 7"), { target: { value: "18:30" } });
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    expect([escritas(ch)[0].metodo, escritas(ch)[0].url, corpo(escritas(ch)[0])]).toEqual(["PATCH", "/api/dist-comercial/rules/7", { hora_inicio: "18:30" }]);
    fireEvent.click(screen.getByLabelText("Regra 7 ativa"));
    await waitFor(() => expect(escritas(ch).length).toBe(2));
    expect(corpo(escritas(ch)[1])).toEqual({ enabled: false });
    fireEvent.change(screen.getByLabelText("Turno da regra 7"), { target: { value: "dia" } });
    await waitFor(() => expect(escritas(ch).length).toBe(3));
    expect(corpo(escritas(ch)[2])).toEqual({ turno_alvo: "dia" });
  });

  it("remover: cancelar não chama; confirmar faz DELETE", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = await abrirRegras();
    fireEvent.click(screen.getByLabelText("Remover regra 7"));
    expect(conf).toHaveBeenCalledWith("Remover esta regra? Ela para de disparar imediatamente.");
    expect(escritas(ch)).toEqual([]);
    conf.mockReturnValue(true);
    fireEvent.click(screen.getByLabelText("Remover regra 7"));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    expect([escritas(ch)[0].metodo, escritas(ch)[0].url]).toEqual(["DELETE", "/api/dist-comercial/rules/7"]);
  });

  it("limpar snapshot: confirmação da antiga, cancelar não chama, confirmar faz DELETE", async () => {
    const conf = vi.spyOn(window, "confirm").mockReturnValue(false);
    const ch = await abrirRegras({ snaps: SNAPS });
    fireEvent.click(screen.getByRole("button", { name: "Limpar snapshot" }));
    expect(conf).toHaveBeenCalledWith(
      "Limpar o snapshot do turno NOITE?\n\nRegras automaticas para este turno vao FALHAR ate voce criar um novo snapshot (aplicando Modo NOITE + SALVAR).",
    );
    expect(escritas(ch)).toEqual([]);
    conf.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Limpar snapshot" }));
    await waitFor(() => expect(escritas(ch).length).toBe(1));
    expect([escritas(ch)[0].metodo, escritas(ch)[0].url]).toEqual(["DELETE", "/api/dist-comercial/snapshot/noite"]);
    expect(await screen.findByText("Snapshot removido.")).toBeTruthy();
  });

  it("falha de leitura aparece na janela (não finge que não há regras)", async () => {
    abrir({ extra: (c) => (c.url === "/api/dist-comercial/rules" ? json({ error: "banco fora" }, 500) : undefined) });
    await esperar();
    fireEvent.click(botao("Regras"));
    expect((await screen.findByText(/Não foi possível carregar as regras/)).textContent).toContain("banco fora");
    expect(screen.queryByText(/Sem regras configuradas/)).toBeNull();
  });
});
