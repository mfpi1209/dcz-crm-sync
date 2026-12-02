import { describe, expect, it } from "vitest";
import { juntarPolos, nomePolo } from "./formato";

describe("nomePolo: polos novos do SIAA (30/11/2026)", () => {
  it("São Mateus, Cidade Ademar e Vila Gustavo têm nome próprio", () => {
    expect(nomePolo("9205 - POLO SP_SÃO MATEUS (MATEO BEI)")).toBe("São Mateus");
    expect(nomePolo("9206 - POLO SP_CIDADE ADEMAR")).toBe("Cidade Ademar");
    expect(nomePolo("9207 - POLO SP_VILA GUSTAVO (JD. BRASIL)")).toBe("Vila Gustavo");
  });

  it("os polos antigos continuam iguais", () => {
    expect(nomePolo("8932 - POLO SP_IBIRAPUERA (INDIANÓPOLIS)")).toBe("Ibirapuera");
    expect(nomePolo("7984 - CEB POLO SP_SAPOPEMBA (VILA EMA)")).toBe("Sapopemba");
  });

  it("juntarPolos soma o polo novo com a variação sem acento", () => {
    expect(juntarPolos({ "9205 - POLO SP_SÃO MATEUS (MATEO BEI)": 3, "Sao Mateus": 1 })).toEqual([["São Mateus", 4]]);
  });
});
