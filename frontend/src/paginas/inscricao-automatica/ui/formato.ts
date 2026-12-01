import type { Tom } from "../Selo";

export const NOME_MOTOR: Record<string, string> = { api: "HTTP", browser: "Playwright" };

export const STATUS_JOB: Record<string, { rotulo: string; tom: Tom }> = {
  na_fila: { rotulo: "Na fila", tom: "neutro" },
  executando: { rotulo: "Executando", tom: "ativo" },
  sucesso: { rotulo: "Inscrito", tom: "ok" },
  recusado: { rotulo: "Recusado (regra)", tom: "neutro" },
  revisao: { rotulo: "Revisão", tom: "atencao" },
  falhou: { rotulo: "Falhou", tom: "erro" },
  manual: { rotulo: "Manual", tom: "atencao" },
  cancelado: { rotulo: "Cancelado", tom: "neutro" },
  ja_concluido: { rotulo: "Já concluído", tom: "neutro" },
};

export const ORIGEM: Record<string, string> = { crm1: "CRM Bwipo", api: "API", painel: "Painel" };

export const FORMA_CURTA: Record<string, string> = {
  "Vestibular Múltipla Escolha": "Múltipla Escolha",
  "Vestibular Redação": "Redação",
  "Pós-Graduação": "Pós",
  "Pós Graduação": "Pós",
};

export const TIPO_LINK: Record<string, string> = {
  prova: "Link da prova",
  pagamento: "Link de pagamento",
  documentos: "Envio de documentos",
};

export function quando(iso?: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

export function ha(iso?: string | number | null): string {
  if (!iso) return "nunca";
  const s = Math.round((Date.now() - (typeof iso === "number" ? iso : Date.parse(iso))) / 1000);
  if (isNaN(s)) return "—";
  if (s < 60) return `há ${s}s`;
  if (s < 3600) return `há ${Math.round(s / 60)} min`;
  if (s < 86400) return `há ${Math.round(s / 3600)} h`;
  return `há ${Math.round(s / 86400)} d`;
}

export function duracao(ms?: number | null): string {
  if (ms == null) return "—";
  const s = Math.round(ms / 1000);
  return s < 90 ? `${s}s` : `${Math.floor(s / 60)} min ${s % 60}s`;
}

/** Só links https saem como <a>. */
export const linkSeguro = (u?: string | null): string | null => (typeof u === "string" && /^https:\/\//i.test(u) ? u : null);

/** Mensagem de erro de qualquer coisa que tenha sido lançada. */
export const textoErro = (e: unknown): string => (e instanceof Error && e.message ? e.message : "Erro desconhecido");
