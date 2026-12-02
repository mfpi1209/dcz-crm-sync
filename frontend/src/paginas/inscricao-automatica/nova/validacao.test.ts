import { describe, expect, it } from "vitest";
import {
  mascaraCep,
  mascaraCpf,
  mascaraNascimento,
  validarCep,
  validarCpf,
  validarCupom,
  validarEmail,
  validarNascimento,
  validarNome,
  validarTelefone,
} from "./validacao";

describe("CPF", () => {
  it("aceita CPF com dígitos verificadores corretos", () => {
    expect(validarCpf("529.982.247-25", "real")).toBe("");
  });
  it("recusa dígito errado, tamanho errado e vazio, com mensagem", () => {
    expect(validarCpf("529.982.247-24", "ensaio")).toBe("CPF inválido: confira os dígitos.");
    expect(validarCpf("123", "validar")).toBe("O CPF tem 11 dígitos.");
    expect(validarCpf("", "validar")).toBe("Informe o CPF.");
  });
  it("CPF de teste (dígitos iguais) vale na validação e no ensaio, não na real", () => {
    expect(validarCpf("111.111.111-11", "validar")).toBe("");
    expect(validarCpf("111.111.111-11", "ensaio")).toBe("");
    expect(validarCpf("111.111.111-11", "real")).toBe("CPF de teste (dígitos iguais) não vale na inscrição real.");
  });
  it("máscara", () => {
    expect(mascaraCpf("52998224725")).toBe("529.982.247-25");
    expect(mascaraCpf("5299")).toBe("529.9");
  });
});

describe("CEP", () => {
  it("valida 8 dígitos", () => {
    expect(validarCep("01310-100")).toBe("");
    expect(validarCep("0131")).toBe("O CEP tem 8 dígitos (00000-000).");
    expect(validarCep("")).toBe("Informe o CEP.");
    expect(validarCep("00000-000")).toBe("CEP inválido.");
  });
  it("máscara", () => {
    expect(mascaraCep("01310100")).toBe("01310-100");
  });
});

describe("cupom", () => {
  it("opcional vazio passa; obrigatório vazio avisa", () => {
    expect(validarCupom("", false)).toBe("");
    expect(validarCupom("  ", true)).toBe("A campanha exige um cupom.");
  });
  it("recusa espaço, símbolo e excesso", () => {
    expect(validarCupom("ABC 12", false)).toBe("O cupom não pode ter espaços.");
    expect(validarCupom("ABC$12", false)).toBe("Use só letras, números, ponto, hífen e sublinhado no cupom.");
    expect(validarCupom("A".repeat(41), false)).toBe("O cupom tem no máximo 40 caracteres.");
    expect(validarCupom("EAD-2027_1", true)).toBe("");
  });
});

describe("outros campos", () => {
  it("nascimento", () => {
    expect(validarNascimento("31/02/2000")).toBe("Data de nascimento inexistente.");
    expect(validarNascimento("15/05/2000")).toBe("");
    expect(validarNascimento("15/05/2999")).toBe("A data de nascimento está no futuro.");
    expect(validarNascimento("15052000")).toBe("Use o formato DD/MM/AAAA.");
    expect(mascaraNascimento("15052000")).toBe("15/05/2000");
  });
  it("telefone, e-mail e nome", () => {
    expect(validarTelefone("11999999999")).toBe("");
    expect(validarTelefone("999")).toBe("Telefone com DDD: 10 ou 11 dígitos.");
    expect(validarEmail("a@b")).toBe("E-mail inválido.");
    expect(validarEmail("ana@exemplo.com")).toBe("");
    expect(validarNome("Ana")).toBe("Informe nome e sobrenome.");
    expect(validarNome("Ana Souza")).toBe("");
  });
});
