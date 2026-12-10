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

/** Endereço do CRM Bwipo (o mesmo que o painel antigo usa em match_merge.js). */
export const CRM_BWIPO_WEB = "https://comercialcruzeiro.bwipo.com";

/** Link do negócio no CRM Bwipo (abre o card no Kanban); null se o id não parecer um id de negócio. */
export function linkNegocioCrm(dealId?: string | number | null): string | null {
  const id = String(dealId ?? "").trim();
  return /^[A-Za-z0-9_-]{1,64}$/.test(id) ? `${CRM_BWIPO_WEB}/pipeline?deal=${encodeURIComponent(id)}` : null;
}

/** Tratativa da equipe sobre a inscrição (marca do painel). */
export const TRATATIVA: Record<string, { rotulo: string; tom: Tom }> = {
  em_analise: { rotulo: "Em análise", tom: "ativo" },
  revisado: { rotulo: "Revisado", tom: "atencao" },
  resolvido: { rotulo: "Resolvido", tom: "ok" },
};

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

/** Códigos de recusa da leitura do boletim do ENEM, em texto de gente. Os demais códigos aparecem como vêm. */
export const CODIGO_BOLETIM: Record<string, string> = {
  BOLETIM_ENEM_AUSENTE: "Sem boletim do ENEM no WhatsApp",
  BOLETIM_ENEM_ILEGIVEL: "Boletim do ENEM ilegível ou incompleto",
  BOLETIM_ENEM_OUTRA_PESSOA: "Boletim do ENEM de outra pessoa",
  BOLETIM_ENEM_IA_INDISPONIVEL: "IA indisponível para ler o boletim",
  BOLETIM_ENEM_CRM1_INDISPONIVEL: "CRM Bwipo não entregou os anexos (tenta de novo)",
};

export const textoCodigo = (code: string): string => CODIGO_BOLETIM[code] ?? code;

/** "1 anexo lido" / "3 anexos lidos". */
export const anexosLidos = (n: number): string => `${n} ${n === 1 ? "anexo lido" : "anexos lidos"}`;

/** Média com uma casa e vírgula (741,2). */
export const mediaBr = (n: number): string => n.toLocaleString("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 });

/** Texto do tooltip "tentativa N": uma linha por tentativa anterior (situação, motivo e data). */
export function textoHistorico(historico?: { status: string; code?: string | null; concluidoEm?: string | null }[] | null): string {
  return (historico ?? [])
    .map((h, i) => {
      const s = STATUS_JOB[h.status]?.rotulo ?? h.status;
      return `Tentativa ${i + 1}: ${s}${h.code ? ` (${textoCodigo(h.code)})` : ""}${h.concluidoEm ? `, ${quando(h.concluidoEm)}` : ""}`;
    })
    .join("\n");
}

/** Texto dos códigos SEM_PEDIDO e SEM_PAYLOAD (a rota devolve 409 com `code`; ver `TEXTO_POR_CODIGO` em api.ts). */
export { TEXTO_POR_CODIGO as TEXTO_REESCRITA } from "../../../api";
