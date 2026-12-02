/** Validações do formulário (mensagens em português, por campo). O servidor confere de novo: aqui só evita ida e volta. */

export const soDigitos = (v: string) => v.replace(/\D/g, "");

export function mascaraCpf(v: string): string {
  return soDigitos(v)
    .slice(0, 11)
    .replace(/(\d{3})(\d)/, "$1.$2")
    .replace(/(\d{3})\.(\d{3})(\d)/, "$1.$2.$3")
    .replace(/\.(\d{3})(\d{1,2})$/, ".$1-$2");
}
export const mascaraCep = (v: string) => soDigitos(v).slice(0, 8).replace(/(\d{5})(\d)/, "$1-$2");
export const mascaraNascimento = (v: string) =>
  soDigitos(v).slice(0, 8).replace(/(\d{2})(\d)/, "$1/$2").replace(/(\d{2})\/(\d{2})(\d)/, "$1/$2/$3");

function digitoCpf(base: string, pesoInicial: number): number {
  const soma = base.split("").reduce((a, c, i) => a + Number(c) * (pesoInicial - i), 0);
  const resto = (soma * 10) % 11;
  return resto === 10 ? 0 : resto;
}

/** CPF de teste do ensaio: 11 dígitos iguais (ex.: 111.111.111-11). O servidor recusa na inscrição real. */
export const ehCpfDeTeste = (digitos: string) => digitos.length === 11 && /^(\d)\1{10}$/.test(digitos);

/** Devolve a mensagem de erro ou "" quando está certo. */
export function validarCpf(valor: string, modo: "validar" | "ensaio" | "real"): string {
  const d = soDigitos(valor);
  if (!d) return "Informe o CPF.";
  if (d.length !== 11) return "O CPF tem 11 dígitos.";
  if (ehCpfDeTeste(d)) {
    return modo === "real" ? "CPF de teste (dígitos iguais) não vale na inscrição real." : "";
  }
  if (digitoCpf(d.slice(0, 9), 10) !== Number(d[9]) || digitoCpf(d.slice(0, 10), 11) !== Number(d[10])) {
    return "CPF inválido: confira os dígitos.";
  }
  return "";
}

export function validarCep(valor: string): string {
  const d = soDigitos(valor);
  if (!d) return "Informe o CEP.";
  if (d.length !== 8) return "O CEP tem 8 dígitos (00000-000).";
  if (/^0+$/.test(d)) return "CEP inválido.";
  return "";
}

export function validarNascimento(valor: string, hoje = new Date()): string {
  const m = /^(\d{2})\/(\d{2})\/(\d{4})$/.exec(valor.trim());
  if (!m) return "Use o formato DD/MM/AAAA.";
  const [dia, mes, ano] = [Number(m[1]), Number(m[2]), Number(m[3])];
  const d = new Date(ano, mes - 1, dia);
  if (d.getFullYear() !== ano || d.getMonth() !== mes - 1 || d.getDate() !== dia) return "Data de nascimento inexistente.";
  if (d > hoje) return "A data de nascimento está no futuro.";
  if (ano < 1900) return "Confira o ano de nascimento.";
  return "";
}

export function validarTelefone(valor: string): string {
  const d = soDigitos(valor);
  if (!d) return "Informe o telefone com DDD.";
  if (d.length < 10 || d.length > 11) return "Telefone com DDD: 10 ou 11 dígitos.";
  return "";
}

export function validarEmail(valor: string): string {
  const v = valor.trim();
  if (!v) return "Informe o e-mail.";
  return /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(v) ? "" : "E-mail inválido.";
}

export function validarNome(valor: string): string {
  const v = valor.trim();
  if (!v) return "Informe o nome completo.";
  return v.split(/\s+/).length < 2 ? "Informe nome e sobrenome." : "";
}

/** Cupom no formulário: obrigatório só quando a campanha exige e a forma aceita cupom. */
export function validarCupom(valor: string, obrigatorio: boolean): string {
  const v = valor.trim();
  if (!v) return obrigatorio ? "A campanha exige um cupom." : "";
  if (v.length > 40) return "O cupom tem no máximo 40 caracteres.";
  if (/\s/.test(v)) return "O cupom não pode ter espaços.";
  if (!/^[\w.\-]+$/.test(v)) return "Use só letras, números, ponto, hífen e sublinhado no cupom.";
  return "";
}
