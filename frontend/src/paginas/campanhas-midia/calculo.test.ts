import { describe, expect, it } from "vitest";
import {
  filtrar, filtrarPorTexto, fmtDataHora, fmtPct, infoOrigem, ordenar, ordenarConferencia, origensHoje, rankingCursos, resumoConferencia, resumoHoje, tomConversao, totaisCanal,
} from "./calculo";

const item = (chave: string, leads: number, matriculas: number, mat = 0) => ({
  chave,
  maduras: { leads, matriculas, taxa: leads ? matriculas / leads : null },
  maturando: { leads: mat, matriculas: 0, taxa: null },
});

describe("Campanhas: cálculos", () => {
  it("resumo de hoje compara com a média das duas semanas na mesma hora", () => {
    const r = resumoHoje({ hoje: [0, 2, 5], "semana_-1": [0, 1, 4], "semana_-2": [1, 1, 3] });
    expect(r).toEqual({ hoje: 5, media: 3.5, diferenca: 1.5, variacaoPct: (1.5 / 3.5) * 100 });
  });

  it("sem histórico, a variação fica vazia (não vira 0% nem infinito)", () => {
    expect(resumoHoje({ hoje: [3] }).variacaoPct).toBeNull();
    expect(resumoHoje({ hoje: [3], "semana_-1": [0], "semana_-2": [0] }).variacaoPct).toBeNull();
  });

  it("origens de hoje: participação e média, com rótulo e cor fixos por origem", () => {
    const r = origensHoje({ google: { hoje: [3], "semana_-1": [2], "semana_-2": [2] }, meta: { hoje: [1], "semana_-1": [4], "semana_-2": [2] } });
    expect(r.map((o) => o.chave)).toEqual(["google", "meta"]);
    expect(r[0]).toMatchObject({ rotulo: "Google Ads", cor: "--canal-google", hoje: 3, media: 2, participacao: 75 });
    expect(r[1]).toMatchObject({ rotulo: "Meta Ads", cor: "--canal-meta", media: 3 });
  });

  it("ranking de cursos ordena por hoje e traz a tendência", () => {
    const r = rankingCursos({ A: { hoje: [1], "semana_-1": [2], "semana_-2": [2] }, B: { hoje: [6], "semana_-1": [2], "semana_-2": [4] } });
    expect(r.map((c) => c.curso)).toEqual(["B", "A"]);
    expect(r[0].variacaoPct).toBe(100);
    expect(r[1].variacaoPct).toBe(-50);
  });

  it("totais do canal somam só as semanas maduras; maturando à parte", () => {
    const t = totaisCanal([item("a", 10, 2, 5), item("b", 30, 1, 4)]);
    expect(t).toEqual({ leads: 40, matriculas: 3, taxa: 3 / 40, maturando: 9 });
    expect(totaisCanal([]).taxa).toBeNull();
  });

  it("cor da conversão é relativa à média ponderada do canal", () => {
    expect(tomConversao(0.12, 0.1)).toBe("bom");
    expect(tomConversao(0.07, 0.1)).toBe("medio");
    expect(tomConversao(0.04, 0.1)).toBe("ruim");
    expect(tomConversao(null, 0.1)).toBeNull();
    expect(tomConversao(0.1, null)).toBeNull();
  });

  it("ordena por qualquer coluna e busca sem acento", () => {
    const itens = [item("Administração", 10, 1), item("Direito", 30, 3), item("Pedagogia", 20, 5)];
    expect(ordenar(itens, "matriculas", true).map((i) => i.chave)).toEqual(["Pedagogia", "Direito", "Administração"]);
    expect(ordenar(itens, "leads", false).map((i) => i.chave)).toEqual(["Administração", "Pedagogia", "Direito"]);
    expect(filtrar(itens, "administracao").map((i) => i.chave)).toEqual(["Administração"]);
  });

  it("conferência: resumo e divergências primeiro", () => {
    const c = [{ id: "a", ok: true }, { id: "b", ok: null }, { id: "c", ok: false }];
    expect(resumoConferencia(c)).toEqual({ ok: 1, fora: 1, sem: 1 });
    expect(ordenarConferencia(c).map((i) => i.id)).toEqual(["c", "b", "a"]);
  });

  it("porcentagem em pt-BR com 1 casa; vazio vira travessão", () => {
    expect(fmtPct(0.12)).toBe("12,0%");
    expect(fmtPct(null)).toBe("—");
  });
});

describe("rotuloSite", () => {
  it("nomeia a origem do formulário e mantém o resto como veio", async () => {
    const { rotuloSite } = await import("./calculo");
    expect(rotuloSite("form-cruzeiro")).toBe("Cruzeiro EAD (formulário)");
    expect(rotuloSite("form-eduit")).toBe("Eduit (formulário)");
    expect(rotuloSite("soead.com.br")).toBe("soead.com.br");
  });
});

describe("Rastreio", () => {
  it("filtrarPorTexto ignora acento e caixa", () => {
    const itens = [{ c: "Pós Graduação" }, { c: "grad" }];
    expect(filtrarPorTexto(itens, "pos", (i) => i.c)).toEqual([{ c: "Pós Graduação" }]);
    expect(filtrarPorTexto(itens, "  ", (i) => i.c)).toHaveLength(2);
  });
  it("fmtDataHora mostra dia e hora de São Paulo", () => {
    expect(fmtDataHora("2026-12-10T15:11:02+00:00")).toBe("10/12, 12:11");
    expect(fmtDataHora(null)).toBe("—");
    expect(fmtDataHora("x")).toBe("—");
  });
  it("Sem rastro tem rótulo próprio", () => {
    expect(infoOrigem("sem_rastro").rotulo).toBe("Sem rastro");
  });
});
