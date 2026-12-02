import { describe, expect, it } from "vitest";
import { resultadoProva, resultadoSemProva } from "./prova";
import type { ItemAcompanhamento, Job } from "../tipos";

const job = (id: string, forma: string) => ({ id, status: "sucesso", resumo: { forma } }) as unknown as Job;
const item = (o: Partial<ItemAcompanhamento>): ItemAcompanhamento => ({ id: "J1", semProva: true, consultadoEm: "2026-12-01T20:00:00Z", ...o });

describe("resultado das inscrições sem prova (status da loja, nomes de 'Minhas inscrições')", () => {
  it("ENEM: aprovado pela nota (1) e matriculado (5), não 'Sem prova'", () => {
    const acomp = { ok: true, porJob: { J1: item({ status: 5, enemComNota: true }) } };
    expect(resultadoProva(job("J1", "ENEM"), acomp)).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
    expect(resultadoSemProva("ENEM", item({ status: 1 }))).toEqual(["ok", "Aprovado", "pela nota do ENEM · realizar matrícula"]);
  });
  it("ENEM sem nota aguarda a nota; ENEM com nota ainda 0 pede atenção", () => {
    expect(resultadoSemProva("ENEM sem nota", item({ status: 0 }))).toEqual(["ativo", "Aguardando nota do ENEM", "inscrito"]);
    expect(resultadoSemProva("ENEM", item({ status: 0, enemComNota: true }))).toEqual(["atencao", "Inscrito", "nota do ENEM ainda não aplicada"]);
  });
  it("Transferência e Segunda Graduação: análise de documentos → aprovado / não aprovado → matriculado", () => {
    expect(resultadoSemProva("Transferência", item({ status: 0 }))).toEqual(["ativo", "Inscrito", "análise de documentos"]);
    expect(resultadoSemProva("Transferência", item({ status: 0, proximaConsulta: "2026-12-01T17:00:00.000Z" }))).toEqual(["ativo", "Inscrito", "análise de documentos · nova consulta às 14:00"]);
    expect(resultadoSemProva("Segunda Graduação", item({ status: 1 }))).toEqual(["ok", "Aprovado", "documentos aprovados · realizar matrícula"]);
    expect(resultadoSemProva("Transferência", item({ status: 2 }))).toEqual(["erro", "Não aprovado", "análise de documentos"]);
    expect(resultadoSemProva("Segunda Graduação", item({ status: 5 }))).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
  });
  it("Pós: pré-inscrito aguardando pagamento → matriculado; 9 = transferido", () => {
    expect(resultadoSemProva("Pós Graduação", item({ status: null }))).toEqual(["ativo", "Pré-inscrito", "aguardando pagamento"]);
    expect(resultadoSemProva("Pós Graduação", item({ status: 5 }))).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
    expect(resultadoSemProva("Pós Graduação", item({ status: 9 }))).toEqual(["neutro", "Transferido", "para o vestibular Atua"]);
  });
  it("demais códigos da loja", () => {
    expect(resultadoSemProva("ENEM", item({ status: 4 }))).toEqual(["atencao", "Lista de espera", ""]);
    expect(resultadoSemProva("ENEM", item({ status: 6 }))).toEqual(["erro", "Não classificado", "prazo de matrícula encerrado"]);
    expect(resultadoSemProva("ENEM", item({ status: 10 }))).toEqual(["ok", "Aprovado", "iniciar matrícula"]);
    expect(resultadoSemProva("ENEM", item({ status: 42 }))).toEqual(["neutro", "Código 42 na loja", ""]);
  });
  it("antes da 1ª consulta e com o serviço antigo", () => {
    expect(resultadoSemProva("ENEM", item({ status: null, consultadoEm: null }))).toEqual(["neutro", "Sem prova", "consultando a loja"]);
    expect(resultadoProva(job("J2", "ENEM"), { ok: true, porJob: {} })).toEqual(["neutro", "Sem prova", ""]);
  });
});

describe("próximo follow-up na Fila", () => {
  it("mostra passo e dia; sem próximo, nada", async () => {
    const { textoFollowup } = await import("./prova");
    expect(textoFollowup({ tag: "ENEM · Aprovado pela nota", desde: "2026-12-01T13:00:00Z", proximo: { em: "2026-12-02T13:00:00Z", passo: 1, total: 2 } })).toBe("aviso ao atendente 1/2 em 02/12");
    expect(textoFollowup({ tag: "x", desde: "2026-12-01T13:00:00Z", proximo: null })).toBeNull();
    expect(textoFollowup(null)).toBeNull();
  });
});

describe("vestibular: o estado final da loja vale na tela", () => {
  const r = (o: Partial<ItemAcompanhamento>) => resultadoProva(job("J1", "Vestibular Múltipla Escolha"), { ok: true, porJob: { J1: { id: "J1", consultadoEm: "2026-12-02T11:47:00Z", ...o } as ItemAcompanhamento } });
  it("matriculado aparece mesmo sem ter passado por aprovado, e vence o aprovado", () => {
    expect(r({ status: 5, abriu: true })).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
    expect(r({ status: 5, resultado: "aprovado", matriculado: true })).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
    expect(r({ status: 1, resultado: "aprovado", matriculado: true })).toEqual(["ok", "Matriculado", "matrícula finalizada"]);
  });
  it("outros estados finais usam o nome da loja; o resto continua igual", () => {
    expect(r({ status: 11 })).toEqual(["atencao", "Ausente", "nova inscrição"]);
    expect(r({ status: 1, resultado: "aprovado" })).toEqual(["ok", "Aprovado", ""]);
    expect(r({ status: 0, abriu: true })).toEqual(["ativo", "Abriu a prova", "aguardando nota"]);
    expect(r({ status: 0 })).toEqual(["neutro", "Prova liberada", "ainda não abriu"]);
    expect(r({ status: 4, regresso: true })).toEqual(["neutro", "Regresso", "sem prova"]);
  });
});
