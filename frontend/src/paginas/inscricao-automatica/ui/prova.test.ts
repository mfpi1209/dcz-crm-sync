import { describe, expect, it } from "vitest";
import { resultadoProva, resultadoSemProva } from "./prova";
import type { ItemAcompanhamento, Job } from "../tipos";

const job = (id: string, forma: string) => ({ id, status: "sucesso", resumo: { forma } }) as unknown as Job;
const item = (o: Partial<ItemAcompanhamento>): ItemAcompanhamento => ({ id: "J1", semProva: true, consultadoEm: "2026-12-01T20:00:00Z", ...o });

describe("resultado das inscrições sem prova (status da loja)", () => {
  it("ENEM aprovado na loja (1 ou 5) → Aprovado, não 'Sem prova'", () => {
    const acomp = { ok: true, porJob: { J1: item({ status: 5, enemComNota: true }) } };
    expect(resultadoProva(job("J1", "ENEM"), acomp)).toEqual(["ok", "Aprovado", "etapa de matrícula"]);
    expect(resultadoSemProva("ENEM", item({ status: 1 }))).toEqual(["ok", "Aprovado", "pela nota do ENEM"]);
  });
  it("Transferência e Segunda Graduação: análise de documentos, aprovado ou não aprovado", () => {
    expect(resultadoSemProva("Transferência", item({ status: 0 }))).toEqual(["ativo", "Análise de documentos", "aguardando a faculdade"]);
    expect(resultadoSemProva("Segunda Graduação", item({ status: 1 }))).toEqual(["ok", "Aprovado", "análise de documentos"]);
    expect(resultadoSemProva("Transferência", item({ status: 2 }))).toEqual(["erro", "Não aprovado", "análise de documentos"]);
  });
  it("Pós: aguardando pagamento até a matrícula", () => {
    expect(resultadoSemProva("Pós Graduação", item({ status: null }))).toEqual(["ativo", "Aguardando pagamento", ""]);
    expect(resultadoSemProva("Pós Graduação", item({ status: 5 }))).toEqual(["ok", "Na matrícula", ""]);
  });
  it("ENEM sem nota aguarda a nota; ENEM com nota ainda 0 na loja pede atenção", () => {
    expect(resultadoSemProva("ENEM sem nota", item({ status: 0 }))).toEqual(["ativo", "Aguardando nota do ENEM", ""]);
    expect(resultadoSemProva("ENEM", item({ status: 0, enemComNota: true }))).toEqual(["atencao", "Nota do ENEM pendente", "a loja ainda não aprovou"]);
  });
  it("antes da 1ª consulta e código desconhecido", () => {
    expect(resultadoSemProva("ENEM", item({ status: null, consultadoEm: null }))).toEqual(["neutro", "Sem prova", "consultando a loja"]);
    expect(resultadoSemProva("Pós Graduação", item({ status: 9 }))).toEqual(["neutro", "Código 9 na loja", ""]);
  });
  it("serviço antigo (sem item) continua mostrando 'Sem prova'", () => {
    expect(resultadoProva(job("J2", "ENEM"), { ok: true, porJob: {} })).toEqual(["neutro", "Sem prova", ""]);
  });
});
