import { describe, expect, it } from "vitest";
import {
  fmtReais,
  agruparPorPeriodo, entradasPorDia, evolucaoPorGrao, inicioPeriodo, valorMetrica,
  filtrar, filtrarPorTexto, fmtDataHora, fmtPct, infoOrigem, linhasConversao, ordenar, ordenarConferencia, origensHoje, rankingCursos, resumoConferencia, resumoHoje, tomConversao, totaisCanal,
} from "./calculo";

const item = (chave: string, leads: number, matriculas: number, mat = 0) => ({
  chave,
  maduras: { leads, matriculas, taxa: leads ? matriculas / leads : null },
  maturando: { leads: mat, matriculas: 0, taxa: null },
});

describe("Campanhas: cálculos", () => {
  it("resumo de hoje compara com ontem na mesma hora", () => {
    const r = resumoHoje({ hoje: [0, 2, 5], ontem: [0, 1, 4], "semana_-1": [1, 1, 3] });
    expect(r).toEqual({ hoje: 5, ontem: 4, diferenca: 1, variacaoPct: 25 });
  });

  it("sem ontem, a variação fica vazia (não vira 0% nem infinito)", () => {
    expect(resumoHoje({ hoje: [3], "semana_-1": [2] })).toMatchObject({ ontem: null, diferenca: null, variacaoPct: null });
    expect(resumoHoje({ hoje: [3], ontem: [0] }).variacaoPct).toBeNull();
  });

  it("origens de hoje: participação e ontem, com rótulo e cor fixos por origem", () => {
    const r = origensHoje({ google: { hoje: [3], ontem: [2] }, meta: { hoje: [1], ontem: [4] } });
    expect(r.map((o) => o.chave)).toEqual(["google", "meta"]);
    expect(r[0]).toMatchObject({ rotulo: "Google Ads", cor: "--canal-google", hoje: 3, ontem: 2, participacao: 75, variacaoPct: 50 });
    expect(r[1]).toMatchObject({ rotulo: "Meta Ads", cor: "--canal-meta", ontem: 4, variacaoPct: -75 });
  });

  it("ranking de cursos ordena por hoje e traz a tendência contra ontem", () => {
    const r = rankingCursos({ A: { hoje: [1], ontem: [2] }, B: { hoje: [6], ontem: [3] } });
    expect(r.map((c) => c.curso)).toEqual(["B", "A"]);
    expect(r[0].variacaoPct).toBe(100);
    expect(r[1].variacaoPct).toBe(-50);
  });

  it("conversão por linha: leads e matrículas das semanas maduras, ordenadas por leads", () => {
    const r = linhasConversao([item("meta", 10, 2, 5), item("google", 300, 9, 40), item("vazio", 0, 0, 0)]);
    expect(r.map((l) => l.chave)).toEqual(["google", "meta"]);
    expect(r[1]).toEqual({ chave: "meta", leads: 10, matriculas: 2, taxa: 0.2, maturando: 5 });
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

describe("Rastreio: semana/mês e formulários + WhatsApp", () => {
  it("semana começa na segunda; mês no dia 1", () => {
    expect(inicioPeriodo("2026-12-13", "semana")).toBe("2026-12-07");
    expect(inicioPeriodo("2026-12-07", "semana")).toBe("2026-12-07");
    expect(inicioPeriodo("2026-12-13", "mes")).toBe("2026-12-01");
  });
  it("soma os dias por período em ordem", () => {
    const r = agruparPorPeriodo([
      { dia: "2026-12-08", valores: { a: 1 } }, { dia: "2026-11-30", valores: { a: 2, b: 1 } }, { dia: "2026-12-09", valores: { a: 3 } },
    ], "semana");
    expect(r).toEqual([
      { inicio: "2026-11-30", rotulo: "30/11", valores: { a: 2, b: 1 } },
      { inicio: "2026-12-07", rotulo: "07/12", valores: { a: 4 } },
    ]);
    expect(agruparPorPeriodo([{ dia: "2026-11-30", valores: { a: 2 } }, { dia: "2026-12-01", valores: { a: 1 } }], "mes").map((x) => x.rotulo)).toEqual(["11/2026", "12/2026"]);
  });
  it("campanha = google+meta+outras; orgânico à parte, para formulário e clique", () => {
    const r = entradasPorDia([{ dia: "2026-12-09", google: 5, meta: 1, outras: 1, organico: 2 }], [{ dia: "2026-12-09", google: 3, meta: 0, outras: 0, organico: 4 }]);
    expect(r).toEqual([{ dia: "2026-12-09", valores: { form_campanha: 7, form_organico: 2, whats_campanha: 3, whats_organico: 4 } }]);
  });
});

describe("Evolução da aba Hoje", () => {
  const dias = Array.from({ length: 65 }, (_, i) => ({ dia: new Date(Date.UTC(2026, 9, 1 + i)).toISOString().slice(0, 10), leads: 10, matriculas: 1 }));
  it("dia: últimos 30 e os 30 anteriores alinhados; sem dado vira null", () => {
    const r = evolucaoPorGrao(dias, "dia");
    expect(r.atual).toHaveLength(30);
    expect(r.atual[0].inicio).toBe("2026-11-05");
    expect(r.anterior[0]?.inicio).toBe("2026-10-06");
    const curto = evolucaoPorGrao(dias.slice(0, 40), "dia");
    expect(curto.anterior.slice(0, 20).every((p) => p === null)).toBe(true);
    expect(curto.anterior[20]?.inicio).toBe("2026-10-01");
  });
  it("conversão em % sobre os leads do mesmo período", () => {
    expect(valorMetrica({ rotulo: "", inicio: "", leads: 20, matriculas: 3, gasto: 0, leads_meta: 0 }, "conversao")).toBe(15);
    expect(valorMetrica({ rotulo: "", inicio: "", leads: 0, matriculas: 3, gasto: 0, leads_meta: 0 }, "conversao")).toBeNull();
    expect(valorMetrica(null, "leads")).toBeNull();
  });
  it("custo por lead Meta = gasto ÷ leads Meta do período; o gasto soma por semana", () => {
    expect(valorMetrica({ rotulo: "", inicio: "", leads: 50, matriculas: 1, gasto: 300, leads_meta: 12 }, "custo_lead")).toBe(25);
    expect(valorMetrica({ rotulo: "", inicio: "", leads: 50, matriculas: 1, gasto: 300, leads_meta: 0 }, "custo_lead")).toBeNull();
    const semanas = evolucaoPorGrao([
      { dia: "2026-12-07", leads: 1, matriculas: 0, gasto_meta: 100.5, leads_meta: 2 },
      { dia: "2026-12-08", leads: 1, matriculas: 0, gasto_meta: 50, leads_meta: 3 },
    ], "semana").atual;
    const sem = semanas[semanas.length - 1];
    expect([sem.gasto, sem.leads_meta]).toEqual([150.5, 5]);
  });
  it("fmtReais", () => {
    expect(fmtReais(1234.5)).toMatch(/1\.234,50/);
    expect(fmtReais(1234.5, true)).toMatch(/1\.235$/);
    expect(fmtReais(null)).toBe("—");
  });
});
