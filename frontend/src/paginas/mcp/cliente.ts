/**
 * Cliente do serviço do MCP externo (processo separado do painel, `mcp_service/`).
 *
 * - O token curto (5 min) vem do painel: GET /api/mcp/sessao (cookie de sessão do painel).
 *   Ele é renovado sozinho 60 s antes de vencer e, se o serviço responder 401, uma vez na hora.
 * - Todas as chamadas vão para `<url>/admin/api<caminho>` com `Authorization: Bearer <token>`.
 * - Os erros do serviço vêm como `{"erro": "..."}`; o do painel, como `{"error": "..."}`.
 * Mesmo molde do cliente do Assistente IA (`paginas/assistente/cliente.ts`).
 */
import { navegador } from "../../api";

interface Sessao {
  ativo: boolean;
  token: string;
  expira_em_s: number;
  url: string;
  mcp_url: string;
}

export class ErroMcp extends Error {
  constructor(
    public readonly status: number,
    mensagem: string,
    public readonly corpo?: Record<string, unknown>,
  ) {
    super(mensagem);
    this.name = "ErroMcp";
  }
}

let sessao: { token: string; url: string; vence: number } | null = null;
let pedindo: Promise<void> | null = null;

/** Testes: troca o relógio e esquece a sessão. */
export const relogio = { agora: () => Date.now() };
export function esquecerSessao() {
  sessao = null;
  pedindo = null;
}

function textoDe(corpo: unknown): string | undefined {
  if (corpo && typeof corpo === "object") {
    const c = corpo as Record<string, unknown>;
    const msg = c.erro || c.error || c.detail;
    if (typeof msg === "string" && msg) return msg;
  }
  return undefined;
}

async function pedirSessao(): Promise<Sessao> {
  let r: Response;
  try {
    r = await fetch("/api/mcp/sessao", { credentials: "same-origin", headers: { Accept: "application/json" } });
  } catch {
    throw new ErroMcp(0, "Sem conexão com o painel. Verifique a internet e tente de novo.");
  }
  let corpo: unknown = null;
  try {
    corpo = await r.json();
  } catch {
    corpo = null;
  }
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new ErroMcp(401, "Sessão expirada. Entre de novo.");
  }
  const s = corpo as Partial<Sessao> | null;
  if (!r.ok || !s?.ativo || !s.token) {
    const padrao = r.status === 404 ? "O MCP externo está desligado." : `O painel respondeu ${r.status}.`;
    throw new ErroMcp(r.status, textoDe(corpo) || padrao);
  }
  return s as Sessao;
}

async function renovar(): Promise<void> {
  if (!pedindo) {
    pedindo = pedirSessao()
      .then((s) => {
        sessao = { token: s.token, url: (s.url || "").replace(/\/$/, ""), vence: relogio.agora() + (s.expira_em_s - 60) * 1000 };
      })
      .finally(() => {
        pedindo = null;
      });
  }
  return pedindo;
}

async function token(forcar = false): Promise<{ token: string; url: string }> {
  if (forcar || !sessao || relogio.agora() >= sessao.vence) await renovar();
  return sessao!;
}

/** Chamada à API de gestão do serviço (`/admin/api<caminho>`). `corpo` vira JSON. */
export async function mcp<T>(caminho: string, init: { method?: string; corpo?: unknown; signal?: AbortSignal } = {}): Promise<T> {
  for (let tentativa = 0; tentativa < 2; tentativa++) {
    const { token: t, url } = await token(tentativa > 0);
    const headers: Record<string, string> = { Authorization: `Bearer ${t}`, Accept: "application/json" };
    let body: string | undefined;
    if (init.corpo !== undefined) {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(init.corpo);
    }
    let r: Response;
    try {
      r = await fetch(`${url}/admin/api${caminho}`, { method: init.method || "GET", headers, body, signal: init.signal, credentials: "omit" });
    } catch (e) {
      if ((e as Error).name === "AbortError") throw e;
      throw new ErroMcp(0, "Sem conexão com o serviço MCP. Verifique a internet e tente de novo.");
    }
    if (r.status === 401 && tentativa === 0) continue;
    let dados: unknown = null;
    try {
      dados = await r.json();
    } catch {
      dados = null;
    }
    if (!r.ok) {
      throw new ErroMcp(r.status, textoDe(dados) || `O serviço MCP respondeu ${r.status}.`, (dados as Record<string, unknown>) || undefined);
    }
    return dados as T;
  }
  throw new ErroMcp(401, "Sessão do MCP expirada. Recarregue a página.");
}

/** O serviço recusou porque a mudança amplia acesso e falta a frase digitada. */
export function pedeFrase(e: unknown): boolean {
  return e instanceof ErroMcp && e.status === 400 && /CONFIRMAR/.test(e.message);
}

// ── Tipos das respostas do serviço (mcp_service/app/admin_api.py) ──────────
export interface EuMcp {
  id: number;
  nome: string;
  perfil: string;
  role: string;
  acesso: boolean;
  admin: boolean;
  pode_automacao: boolean;
  mcp_url: string;
  servico_ativo: boolean;
}

export interface AcaoMcp {
  id: string;
  tool: string;
  risco: string;
  status: string;
  previa: { antes?: unknown; depois?: unknown; justificativa?: string | null; [k: string]: unknown } | null;
  resultado: unknown;
  erro: string | null;
  plataforma: string | null;
  client_id: string | null;
  user_id: number;
  confirmado_por: number | null;
  so_admin_confirma: boolean;
  exige_outro_admin: boolean;
  criado_em: string | null;
  expira_em: string | null;
  confirmado_em: string | null;
  finalizado_em: string | null;
  args?: unknown;
  precisa_codigo?: boolean;
  /** Só na tela do painel (nunca vai ao cliente MCP): o solicitante (destrutiva) ou o admin (privilégio) digita. */
  codigo?: string;
}

export interface Conexao {
  id: string;
  user_id?: number;
  client_id: string;
  cliente: string;
  plataforma: string;
  tipo: "oauth" | "automacao";
  escopos: string[];
  criado_em: string | null;
  ultimo_uso_em: string | null;
  ultimo_ip?: string | null;
  expira_em: string | null;
  revogada_em: string | null;
  motivo_revogacao: string | null;
}

export interface Efetivas {
  usuario: { id: number; nome: string; perfil: string; equipes_que_gerencia: string[] };
  recursos: Record<string, { rotulo: string; leitura: string; escrita: string }>;
  ferramentas: { nome: string; titulo: string; acao: string; risco: string; liberada: boolean; motivo: string | null }[];
  conexao: unknown;
  personalizado?: Record<string, string>;
  ferramentas_personalizadas?: Record<string, boolean>;
}
