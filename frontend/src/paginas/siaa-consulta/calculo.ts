/**
 * Cálculos da Consulta SIAA, copiados da tela antiga (templates/partials/_siaa_consulta.html):
 * referência do título (AASMM/CC), buckets de pagamento das mensalidades e formatos.
 * Funções puras; nada daqui guarda dado do aluno.
 */

export interface RefTitulo {
  year: number;
  semester: number;
  month: number;
  sortKey: number;
}

export interface Titulo {
  tipo_titulo?: unknown;
  numero_titulo?: unknown;
  vencimento?: unknown;
  atraso?: unknown;
  total?: unknown;
  data_pagamento?: unknown;
  valor_pago?: unknown;
  tipo_pagamento?: unknown;
}

export function brl(v: unknown): string {
  if (v == null || v === "") return "—";
  const n = typeof v === "number" ? v : parseFloat(String(v).replace(",", "."));
  if (Number.isNaN(n)) return String(v);
  return n.toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
}

export function atrasoRotulo(a: unknown): string {
  if (a == null || a === "") return "—";
  const s = String(a).trim();
  if (!s) return "—";
  if (s === "0") return "Sem atraso";
  if (/^\d+$/.test(s)) return `${s} dias`;
  return s;
}

/** Formato do número do título: YY[S][MM]/CC. S = semestre (1 ou 2); MM = parcela do semestre (01 a 06). */
export function refDoTitulo(numero: unknown): RefTitulo | null {
  if (numero == null) return null;
  const raw = String(numero).trim();
  if (!raw) return null;
  const base = raw.split(/\s/)[0];
  const m = /^(\d{2})(\d)(\d{2})(?:\d*)\/\d+/.exec(base);
  if (!m) return null;
  const yy = parseInt(m[1], 10);
  const semester = parseInt(m[2], 10);
  const parcela = parseInt(m[3], 10);
  if (semester !== 1 && semester !== 2) return null;
  if (parcela < 1 || parcela > 6) return null;
  // Semestre 1: parcelas 01..06 = jan..jun. Semestre 2: parcelas 01..06 = jul..dez.
  const month = semester === 1 ? parcela : parcela + 6;
  const year = 2000 + yy;
  return { year, semester, month, sortKey: year * 100 + month };
}

export function refRotulo(numero: unknown): string {
  const ref = refDoTitulo(numero);
  if (!ref) return "—";
  return `${String(ref.month).padStart(2, "0")}/${ref.year}`;
}

/** Ordena pela referência; título sem referência válida vai para o fim. */
export function ordenarPorRef<T extends Titulo>(itens: T[] | undefined | null): T[] {
  if (!Array.isArray(itens)) return [];
  const chave = (t: T) => refDoTitulo(t?.numero_titulo)?.sortKey ?? Number.POSITIVE_INFINITY;
  return itens.slice().sort((a, b) => chave(a) - chave(b));
}

function ehMensalidade(tipo: unknown): boolean {
  if (tipo == null) return false;
  const s = String(tipo).trim();
  if (!s) return false;
  if (/^2\D/.test(s)) return true;
  return /mensalidade/i.test(s);
}

function dataPagamento(str: unknown): { day: number; month: number; year: number } | null {
  if (!str) return null;
  const m = /^(\d{2})\/(\d{2})\/(\d{4})$/.exec(String(str).trim());
  if (!m) return null;
  const day = parseInt(m[1], 10);
  const month = parseInt(m[2], 10);
  const year = parseInt(m[3], 10);
  if (day < 1 || day > 31 || month < 1 || month > 12) return null;
  return { day, month, year };
}

function atrasoZero(a: unknown): boolean {
  if (a == null) return true;
  const s = String(a).trim().toLowerCase();
  if (!s) return true;
  if (s === "0" || s === "0 dias" || s === "sem atraso") return true;
  const m = /^(\d+)/.exec(s);
  if (m) return parseInt(m[1], 10) === 0;
  return false;
}

export interface Buckets {
  ate10: number;
  ate25: number;
  apos25: number;
  totalMens: number;
}

/** Quando cada mensalidade paga foi paga em relação ao mês de referência. */
export function bucketsDePagamento(itens: Titulo[] | undefined | null): Buckets {
  const b: Buckets = { ate10: 0, ate25: 0, apos25: 0, totalMens: 0 };
  if (!Array.isArray(itens)) return b;
  for (const it of itens) {
    if (!it || !ehMensalidade(it.tipo_titulo)) continue;
    const ref = refDoTitulo(it.numero_titulo);
    if (!ref) continue;
    const dp = dataPagamento(it.data_pagamento);
    if (!dp) continue;
    b.totalMens++;
    const diff = dp.year * 12 + dp.month - (ref.year * 12 + ref.month);
    if (diff < 0) b.ate10++; // antecipado
    else if (diff === 0) {
      if (dp.day <= 10) b.ate10++;
      else if (dp.day <= 25) b.ate25++;
      else b.apos25++;
    } else if (diff === 1 && dp.day <= 10 && atrasoZero(it.atraso)) b.ate10++; // tolerância do SIAA
    else b.apos25++;
  }
  return b;
}

export const RGM_VALIDO = /^\d{5,15}$/;
