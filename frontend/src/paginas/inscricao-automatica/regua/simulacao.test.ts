import { describe, expect, it } from "vitest";
import { montarMomentos, nomeCenario } from "./simulacao";
import type { Op, Regua } from "./tipos";
import { resultadoProva } from "../ui/prova";
import type { Job } from "../tipos";

// Régua mínima: forma com prova e o evento "abriu e não concluiu" do serviço.
const REGUA = {
  geradoEm: "2026-12-01T10:00:00Z",
  crm1: { ok: true },
  formas: [{ chave: "prova", nome: "Vestibular Prova", linkTipo: "prova", mensagem: "prova" }],
  fases: [
    {
      nome: "Prova",
      eventos: [
        { id: "resultado.inscrito", titulo: "Inscrito", quando: "ok", gatilho: "ok", servico: { tags: ["inscrito"] } },
        { id: "prova.abriu", titulo: "Abriu a prova", quando: "1º clique", gatilho: "link", servico: { tags: ["Abriu a prova"] } },
        { id: "prova.abriuSemTerminar", titulo: "Abriu e não concluiu", quando: "3 h depois de abrir", gatilho: "acompanhamento", servico: { tags: ["Prova não concluída"], situacao: "Abriu a prova e não concluiu" }, mensagem: null },
      ],
    },
  ],
  editavel: { acompanhamento: { naoAbriuHoras: 24, abriuSemTerminarHoras: 3, intervaloMin: 15, intervaloRapidoMin: 2 } },
  resumo: {},
} as unknown as Regua;

describe("simulação: abriu a prova e não concluiu", () => {
  const op = { forma: "prova", inscricao: "ok", abre: "60", resultado: "naoConcluiu" } as Op;

  it("depois do prazo desde o clique, o card recebe o aviso e o aluno não recebe mensagem", () => {
    const ms = montarMomentos(REGUA, op);
    const aviso = ms.find((m) => m.titulo === "3 h sem concluir");
    expect(aviso).toBeTruthy();
    expect(aviso!.faixas.crm.length).toBeGreaterThan(0);
    expect(JSON.stringify(aviso!.faixas.aluno)).toContain("atendente");
    // não chega a "Termina a prova" nem a resultado
    expect(ms.some((m) => m.titulo === "Termina a prova")).toBe(false);
  });

  it("prazo 0 não gera o aviso", () => {
    const r = { ...REGUA, editavel: { acompanhamento: { ...(REGUA as unknown as { editavel: { acompanhamento: object } }).editavel.acompanhamento, abriuSemTerminarHoras: 0 } } } as unknown as Regua;
    expect(montarMomentos(r, op).some((m) => /sem concluir/.test(m.titulo))).toBe(false);
  });

  it("o nome do cenário cita a opção", () => {
    expect(nomeCenario(REGUA, op).toLowerCase()).toContain("naoconcluiu".toLowerCase().slice(0, 3));
  });
});

describe("fila: rótulo da prova", () => {
  it("abriu e não concluiu → atenção, atendente avisado", () => {
    const j = { id: "J9", status: "sucesso", resumo: { forma: "Vestibular Múltipla Escolha" } } as unknown as Job;
    const r = resultadoProva(j, { ok: true, porJob: { J9: { id: "J9", abriu: true, abriuSemTerminar: true } } } as never);
    expect(r).toEqual(["atencao", "Abriu e não concluiu", "atendente avisado"]);
  });
});
