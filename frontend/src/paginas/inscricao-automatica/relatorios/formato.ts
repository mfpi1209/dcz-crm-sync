import type { Tom } from "../Selo";

export const numero = (n: number | null | undefined): string => (n == null ? "—" : Number(n).toLocaleString("pt-BR"));

/** AAAA-MM-DD → DD/MM/AAAA. */
export const dataBr = (d: string | undefined): string => String(d || "").split("-").reverse().join("/");

export function hms(s: number | null | undefined): string {
  if (s == null) return "—";
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const x = Math.round(s % 60);
  return [h, m, x].map((v) => String(v).padStart(2, "0")).join(":");
}

export function quando(iso: string | null | undefined, comSegundos = false): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    ...(comSegundos ? { second: "2-digit" } : {}),
  });
}

export function ha(iso: string | null | undefined): string {
  if (!iso) return "nunca";
  const s = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (isNaN(s)) return "—";
  if (s < 60) return `há ${Math.max(s, 0)}s`;
  if (s < 3600) return `há ${Math.round(s / 60)} min`;
  if (s < 86400) return `há ${Math.round(s / 3600)} h`;
  return `há ${Math.round(s / 86400)} d`;
}

export interface RotuloTom {
  rotulo: string;
  tom: Tom;
}

export const NOME_MOTOR: Record<string, string> = { api: "HTTP", browser: "Playwright" };
export const ORIGEM_PAINEL: Record<string, string> = { ui: "Interface", crm: "CRM", manutencao: "Manutenção" };

export const STATUS_JOB: Record<string, RotuloTom> = {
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

export const STATUS_CONF: Record<string, RotuloTom> = {
  confirmado: { rotulo: "Confirmado no SIAA", tom: "ok" },
  divergente: { rotulo: "Nº diferente no SIAA", tom: "atencao" },
  ausente: { rotulo: "Não está no SIAA", tom: "erro" },
  pendente: { rotulo: "A conferir", tom: "neutro" },
};
