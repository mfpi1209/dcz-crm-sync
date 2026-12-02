import { ErroApi, navegador } from "../../api";

/** Tipos, contas e chamadas da Fila de chamados (static/js/chamados_ti.js). */

export const STATUS_ORDEM = ["Novo Ticket", "A Fazer", "Em Produção", "Pausado", "Concluído"] as const;

/** Só variáveis CSS (a antiga usava hex fixo). */
export const COR_STATUS: Record<string, string> = {
  "Novo Ticket": "var(--grafico-novos)",
  "A Fazer": "var(--positivo)",
  "Em Produção": "var(--destaque)",
  Pausado: "var(--aviso)",
  Concluído: "var(--grafico-recompra)",
};

export const CATEGORIAS_POR_DEPTO: Record<string, string[]> = {
  TI: ["Erros/Bugs", "Processos Novos", "Ideias Novas"],
  Marketing: ["Imagem", "Vídeo", "UX / UI", "E-book", "Brinde"],
};

export const VISAO_CHAVE = "cti_view_v1";

export interface ItemChecklist {
  id?: string | number;
  texto: string;
  feito: boolean;
}

export interface Chamado {
  id: number;
  protocolo: string;
  departamento?: string | null;
  titulo: string;
  solicitante?: string;
  setor?: string;
  categoria?: string;
  urgencia?: string;
  status: string;
  status_nota?: string;
  nota?: string;
  bandeira?: string;
  created_at?: string | null;
  prazo_desejado?: string | null;
  responsavel_user_id?: number | null;
  responsavel_nome?: string;
  link_demanda?: string;
  checklist?: ItemChecklist[];
  descricao?: string;
  observacoes?: string;
  briefing?: Record<string, unknown> | null;
}

export interface Lista {
  items?: Chamado[];
  kpis?: Record<string, number>;
  fila_departamentos?: string[];
  abertos_por_departamento?: Record<string, number>;
  is_admin?: boolean;
  user_id?: number | null;
  departamentos_exclusivos?: string[];
}

export interface Evento {
  id?: number;
  status_novo?: string;
  autor_nome?: string;
  nota?: string;
  created_at?: string | null;
}

export interface Detalhe {
  ticket?: Chamado;
  eventos?: Evento[];
  can_manage?: boolean;
  is_admin?: boolean;
  can_assumir?: boolean;
  can_liberar?: boolean;
  sou_responsavel?: boolean;
  message?: string;
}

export interface Resposta {
  ok?: boolean;
  message?: string;
  [chave: string]: unknown;
}

export const textoErro = (e: unknown, padrao = "Falha na operação") => (e instanceof Error && e.message ? e.message : padrao);

/**
 * Chamada da tela. Diferente do `api()` comum, o 403 mantém a mensagem do servidor (a antiga a
 * mostrava: "Chamado é de fulano — só o responsável altera o status."). 401 vai para o login.
 * `ok: false` com status 200 também é erro, como na antiga.
 */
export async function chamar<T extends object>(url: string, init?: RequestInit, padrao = "Não foi possível concluir."): Promise<T> {
  const r = await fetch(url, {
    ...init,
    credentials: "same-origin",
    headers: { Accept: "application/json", ...((init?.headers as Record<string, string>) || {}) },
  });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new ErroApi(401, "Sessão expirada. Entre de novo.");
  }
  const corpo = (await r.json().catch(() => ({}))) as T & Resposta;
  if (!r.ok || corpo?.ok === false) {
    const msg = (corpo?.message as string | undefined) || (corpo?.error as string | undefined);
    throw new ErroApi(r.status, msg || padrao);
  }
  return corpo;
}

export const JSON_HEADERS = { "Content-Type": "application/json" };

/** Espelha `_pode_alterar_status` do servidor: nas filas exclusivas (Marketing) o status é do responsável. */
export function podeAlterar(t: Chamado, meta: Pick<Lista, "is_admin" | "user_id" | "departamentos_exclusivos">): boolean {
  if (meta.is_admin) return true;
  const depto = t.departamento || "TI";
  if (!(meta.departamentos_exclusivos || []).includes(depto)) return true;
  if (t.responsavel_user_id == null) return true;
  return meta.user_id != null && t.responsavel_user_id === meta.user_id;
}

/** Colunas do Kanban = o que a aba de status deixa passar. */
export function colunasVisiveis(status: string): string[] {
  if (status === "abertos") return STATUS_ORDEM.filter((s) => s !== "Concluído");
  if (!status) return [...STATUS_ORDEM];
  return (STATUS_ORDEM as readonly string[]).includes(status) ? [status] : [...STATUS_ORDEM];
}

export function diasAtePrazo(t: Pick<Chamado, "prazo_desejado">, hoje: Date = new Date()): number | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(t.prazo_desejado || "");
  if (!m) return null;
  const alvo = new Date(+m[1], +m[2] - 1, +m[3]);
  const base = new Date(hoje);
  base.setHours(0, 0, 0, 0);
  return Math.round((alvo.getTime() - base.getTime()) / 86400000);
}

export interface Prazo {
  tom: "ok" | "warn" | "bad" | "neutral";
  texto: string;
}

/** Badge de prazo (só Marketing preenche `prazo_desejado`). */
export function prazoBadge(t: Pick<Chamado, "prazo_desejado" | "status">, hoje: Date = new Date()): Prazo | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(t.prazo_desejado || "");
  if (!m) return null;
  const dias = diasAtePrazo(t, hoje) as number;
  if (t.status === "Concluído") return { tom: "ok", texto: "Concluído" };
  if (dias < 0) return { tom: "bad", texto: `Atrasado há ${-dias} ${-dias === 1 ? "dia" : "dias"}` };
  if (dias === 0) return { tom: "warn", texto: "Entrega hoje" };
  if (dias <= 3) return { tom: "warn", texto: `Falta${dias === 1 ? "" : "m"} ${dias} ${dias === 1 ? "dia" : "dias"}` };
  return { tom: "neutral", texto: `Prazo ${m[3]}/${m[2]}` };
}

export function iniciais(nome: string | undefined): string {
  const p = String(nome || "").trim().split(/\s+/).filter(Boolean);
  if (!p.length) return "?";
  return ((p[0][0] || "") + (p[1] ? p[1][0] : "")).toUpperCase();
}

const PROGRESSO_POR_STATUS: Record<string, number> = { "Novo Ticket": 10, "A Fazer": 25, "Em Produção": 75, Pausado: 30, Concluído: 100 };

export function progressoDe(t: Pick<Chamado, "status">, checks: ItemChecklist[]): number {
  if (checks.length) return Math.round((checks.filter((c) => c.feito).length * 100) / checks.length);
  return PROGRESSO_POR_STATUS[t.status] ?? 10;
}

export function nomesDeResponsaveis(itens: Chamado[]): string[] {
  const nomes: string[] = [];
  for (const t of itens) {
    const nome = (t.responsavel_nome || "").trim();
    if (nome && !nomes.includes(nome)) nomes.push(nome);
  }
  return nomes;
}

/** Filtros de responsável e de prazo, feitos no navegador sobre o que o servidor devolveu. */
export function itensVisiveis(itens: Chamado[], resp: string, prazo: string): Chamado[] {
  return itens.filter((t) => {
    const nome = (t.responsavel_nome || "").trim();
    if (resp === "__livre") {
      if (nome) return false;
    } else if (resp !== "todos" && nome !== resp) {
      return false;
    }
    if (prazo !== "todos") {
      if (t.status === "Concluído") return false;
      const dias = diasAtePrazo(t);
      if (dias == null) return false;
      if (prazo === "atrasados" && dias >= 0) return false;
      if (prazo === "hoje" && dias !== 0) return false;
      if (prazo === "amanha" && dias !== 1) return false;
      if (prazo === "proximos_7_dias" && (dias < 0 || dias > 7)) return false;
    }
    return true;
  });
}
