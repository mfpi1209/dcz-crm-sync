/**
 * Cliente do serviço do Assistente IA (processo separado do painel, em `/ai`).
 *
 * - O token curto (5 min) vem do painel: GET /api/assistente/sessao (cookie de sessão do painel).
 *   Ele é renovado sozinho 60 s antes de vencer e, se o serviço responder 401, uma vez na hora.
 * - Todas as chamadas levam `Authorization: Bearer <token>`; o navegador nunca vê chave de API.
 * - O streaming usa fetch + ReadableStream (SSE), que aceita cabeçalho de autorização e
 *   reconecta a partir do último evento (`Last-Event-ID`).
 */
import { api, ErroApi } from "../../api";

interface Sessao {
  ativo: boolean;
  token: string;
  expira_em_s: number;
  url: string;
}

export class ErroIA extends Error {
  constructor(
    public readonly status: number,
    mensagem: string,
    public readonly codigo?: string,
    public readonly corpo?: Record<string, unknown>,
  ) {
    super(mensagem);
    this.name = "ErroIA";
  }
}

export const ENDERECO_SEM_SERVICO =
  "O assistente não respondeu por este endereço. Avise o administrador (o caminho /ai deste domínio não chega ao serviço).";

let sessao: { token: string; url: string; vence: number } | null = null;
let pedindo: Promise<void> | null = null;

/** Testes: troca o relógio e esquece a sessão. */
export const relogio = { agora: () => Date.now() };
export function esquecerSessao() {
  sessao = null;
  pedindo = null;
}

async function renovar(): Promise<void> {
  if (!pedindo) {
    pedindo = api<Sessao>("/api/assistente/sessao")
      .then((s) => {
        if (!s.ativo) throw new ErroIA(404, "O Assistente IA está desligado.");
        sessao = { token: s.token, url: s.url.replace(/\/$/, ""), vence: relogio.agora() + (s.expira_em_s - 60) * 1000 };
      })
      .catch((e) => {
        if (e instanceof ErroApi) throw new ErroIA(e.status, e.message);
        throw e;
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

function mensagemDe(corpo: unknown, status: number): { msg: string; codigo?: string } {
  if (corpo && typeof corpo === "object") {
    const c = corpo as Record<string, unknown>;
    const msg = (c.erro || c.error || c.detail) as string | undefined;
    if (typeof msg === "string") return { msg, codigo: c.codigo as string | undefined };
  }
  if (status === 0) return { msg: "Sem conexão com o assistente." };
  return { msg: `O assistente respondeu ${status}.` };
}

/** Chamada ao serviço. `corpo` objeto vira JSON; FormData vai como multipart. */
export async function ia<T>(caminho: string, init: { method?: string; corpo?: unknown; signal?: AbortSignal } = {}): Promise<T> {
  for (let tentativa = 0; tentativa < 2; tentativa++) {
    const { token: t, url } = await token(tentativa > 0);
    const headers: Record<string, string> = { Authorization: `Bearer ${t}`, Accept: "application/json" };
    let body: BodyInit | undefined;
    if (init.corpo instanceof FormData) body = init.corpo;
    else if (init.corpo !== undefined) {
      headers["Content-Type"] = "application/json";
      body = JSON.stringify(init.corpo);
    }
    let r: Response;
    try {
      r = await fetch(`${url}${caminho}`, { method: init.method || "GET", headers, body, signal: init.signal, credentials: "omit" });
    } catch (e) {
      if ((e as Error).name === "AbortError") throw e;
      throw new ErroIA(0, "Sem conexão com o assistente. Verifique a internet e tente de novo.");
    }
    if (r.status === 401 && tentativa === 0) continue;
    let dados: unknown = null;
    try {
      dados = await r.json();
    } catch {
      dados = null;
    }
    if (!r.ok) {
      const { msg, codigo } = mensagemDe(dados, r.status);
      throw new ErroIA(r.status, msg, codigo, (dados as Record<string, unknown>) || undefined);
    }
    // 200 que não é JSON do assistente: o endereço /ai deste domínio não chega ao serviço
    // (ex.: caiu no painel ou numa página do proxy). Erro claro em vez de dados vazios.
    if (dados === null || typeof dados !== "object") {
      throw new ErroIA(502, ENDERECO_SEM_SERVICO, "sem_servico");
    }
    return dados as T;
  }
  throw new ErroIA(401, "Sessão do assistente expirada. Recarregue a página.");
}

/** Endereço para baixar um arquivo do serviço (vai com o token na query? Não: baixa via fetch). */
export async function baixar(caminho: string): Promise<Blob> {
  const { token: t, url } = await token();
  const r = await fetch(`${url}${caminho}`, { headers: { Authorization: `Bearer ${t}` } });
  if (!r.ok) throw new ErroIA(r.status, "Não foi possível baixar o arquivo.");
  return r.blob();
}

export interface Evento {
  id?: string;
  tipo: string;
  dados: Record<string, unknown>;
}

/** Interpreta um bloco SSE ("event: x\ndata: {...}"). Exportado para teste. */
export function lerBloco(bloco: string): Evento | null {
  let tipo = "message";
  let id: string | undefined;
  const dados: string[] = [];
  for (const linha of bloco.split("\n")) {
    if (linha.startsWith(":")) continue;
    if (linha.startsWith("event:")) tipo = linha.slice(6).trim();
    else if (linha.startsWith("data:")) dados.push(linha.slice(5).trimStart());
    else if (linha.startsWith("id:")) id = linha.slice(3).trim();
  }
  if (!dados.length) return null;
  try {
    return { id, tipo, dados: JSON.parse(dados.join("\n")) };
  } catch {
    return null;
  }
}

const FINAIS = new Set(["fim", "erro", "cancelada"]);

/**
 * Acompanha os eventos de uma execução até o fim. Reconecta (até 5 vezes) a partir do último
 * evento recebido se a conexão cair no meio.
 */
export async function acompanhar(runId: string, aoEvento: (e: Evento) => void, signal?: AbortSignal): Promise<void> {
  let ultimo = "0-0";
  let falhas = 0;
  while (!signal?.aborted) {
    try {
      const { token: t, url } = await token(falhas > 0);
      const r = await fetch(`${url}/api/execucoes/${encodeURIComponent(runId)}/eventos`, {
        headers: { Authorization: `Bearer ${t}`, Accept: "text/event-stream", "Last-Event-ID": ultimo },
        signal,
        credentials: "omit",
      });
      if (!r.ok || !r.body) {
        let corpo: unknown = null;
        try {
          corpo = await r.json();
        } catch {
          corpo = null;
        }
        const { msg } = mensagemDe(corpo, r.status);
        if (r.status === 404 || r.status === 403) throw new ErroIA(r.status, msg);
        throw new Error(msg);
      }
      if (!(r.headers.get("content-type") || "").includes("text/event-stream")) {
        throw new ErroIA(502, ENDERECO_SEM_SERVICO, "sem_servico");
      }
      const leitor = r.body.getReader();
      const dec = new TextDecoder();
      let buffer = "";
      for (;;) {
        const { value, done } = await leitor.read();
        if (done) break;
        buffer += dec.decode(value, { stream: true }).replace(/\r\n/g, "\n");
        let corte: number;
        while ((corte = buffer.indexOf("\n\n")) >= 0) {
          const bloco = buffer.slice(0, corte);
          buffer = buffer.slice(corte + 2);
          const ev = lerBloco(bloco);
          if (!ev) continue;
          if (ev.id) ultimo = ev.id;
          falhas = 0;
          aoEvento(ev);
          if (FINAIS.has(ev.tipo)) return;
        }
      }
      throw new Error("conexão encerrada");
    } catch (e) {
      if ((e as Error).name === "AbortError" || signal?.aborted) return;
      if (e instanceof ErroIA) throw e;
      falhas += 1;
      if (falhas > 5) throw new ErroIA(0, "A conexão com o assistente caiu. A resposta pode ter sido concluída: recarregue a conversa.");
      await new Promise((ok) => setTimeout(ok, Math.min(500 * 2 ** falhas, 5000)));
    }
  }
}

// ── Tipos das respostas do serviço ─────────────────────────────────────────
/** Regras de anexo que o serviço manda em `/api/eu` (limites vêm das variáveis `AI_ATTACH_*`). */
export interface RegrasAnexos {
  ligado: boolean;
  imagem_mb: number;
  arquivo_mb: number;
  max_imagens: number;
  max_arquivos: number;
  max_total: number;
  tipos_imagem: string[];
  tipos_arquivo: string[];
}

export interface Eu {
  usuario: { id: number; nome: string; perfil: "admin" | "coordenador" | "consultor"; equipes: string[] };
  assistente: { nome: string; ligado: boolean; modelo_definido: boolean; anexos?: RegrasAnexos };
  pode: { configurar: boolean; supervisionar: boolean; gerir_conhecimento: boolean };
  sugestoes: string[];
}

export interface AnexoPublico {
  id: string;
  tipo: "imagem" | "arquivo";
  nome: string;
  tamanho: number;
  expirado: boolean;
  /** "gerado" = arquivo que o assistente produziu (ex.: resultado de uma análise de planilha). */
  origem?: "usuario" | "gerado";
  analise?: EstadoAnalise;
}

export type EstadoAnalise = "pendente" | "preparando" | "pronta" | "erro" | null;

/** Estado da preparação de uma planilha grande (Parquet no worker). */
export async function estadoAnexo(id: string): Promise<{ analise: EstadoAnalise; linhas: number | null; erro: string | null }> {
  return ia(`/api/anexos/${encodeURIComponent(id)}/estado`);
}

/** Sobe um anexo (multipart, campo `arquivo`). O id volta para ir junto da mensagem. */
export async function enviarAnexo(
  arquivo: File,
  signal?: AbortSignal,
): Promise<AnexoPublico & { linhas?: number; truncado?: boolean }> {
  const fd = new FormData();
  fd.append("arquivo", arquivo, arquivo.name);
  const r = await ia<Omit<AnexoPublico, "expirado"> & { linhas?: number; truncado?: boolean }>("/api/anexos", {
    method: "POST",
    corpo: fd,
    signal,
  });
  return { ...r, expirado: false };
}

/** Nome do print colado (Ctrl+V): `print-AAAAMMDD-HHMMSS.png`, na hora local. */
export function nomeDoPrint(agora: Date = new Date()): string {
  const d = (n: number) => String(n).padStart(2, "0");
  return (
    `print-${agora.getFullYear()}${d(agora.getMonth() + 1)}${d(agora.getDate())}` +
    `-${d(agora.getHours())}${d(agora.getMinutes())}${d(agora.getSeconds())}.png`
  );
}

/** Extensão em minúsculas, com o ponto ("" se não tiver). */
export function extensao(nome: string): string {
  const i = nome.lastIndexOf(".");
  return i > 0 ? nome.slice(i).toLowerCase() : "";
}

/**
 * Confere tipo, tamanho e quantidade antes de subir (o serviço confere de novo pela assinatura).
 * `ja` = anexos válidos que já estão na pergunta. Devolve a mensagem de erro ou null.
 */
export function validarAnexo(arquivo: File, regras: RegrasAnexos, ja: { imagens: number; arquivos: number }): string | null {
  const ext = extensao(arquivo.name);
  const imagem = regras.tipos_imagem.includes(ext);
  if (!imagem && !regras.tipos_arquivo.includes(ext)) {
    const aceitos = [...regras.tipos_imagem, ...regras.tipos_arquivo].map((t) => t.slice(1).toUpperCase()).join(", ");
    return `Tipo de arquivo não aceito. Aceitos: ${aceitos}.`;
  }
  const mb = imagem ? regras.imagem_mb : regras.arquivo_mb;
  if (arquivo.size > mb * 1024 * 1024) return `${imagem ? "Imagem" : "Arquivo"} grande demais: até ${mb} MB.`;
  if (ja.imagens + ja.arquivos >= regras.max_total) return `Até ${regras.max_total} anexos por mensagem.`;
  if (imagem && ja.imagens >= regras.max_imagens) return `Até ${regras.max_imagens} imagens por mensagem.`;
  if (!imagem && ja.arquivos >= regras.max_arquivos) return `Até ${regras.max_arquivos} arquivos por mensagem.`;
  return null;
}

export interface Conversa {
  id: number;
  titulo: string;
  criada_em: string;
  atualizada_em: string;
}

export interface Fonte {
  tipo: string;
  titulo: string;
  link?: string | null;
  doc_id?: number;
  versao?: number;
  atualizado_em?: string;
}

export interface Acao {
  id: string;
  status: "pendente" | "executando" | "executada" | "falhou" | "expirada" | "cancelada" | "reconfirmar";
  ferramenta: string;
  negocio: string | null;
  deal_url: string | null;
  antes: Record<string, unknown>;
  depois: Record<string, unknown>;
  resumo: string;
  consequencias: string;
  expira_em: string;
  resultado: unknown;
  erro: string | null;
}

export interface Mensagem {
  id: number;
  papel: "user" | "assistant";
  status: "ok" | "gerando" | "erro" | "cancelada" | "fila";
  erro: string | null;
  run_id: string | null;
  criada_em: string;
  conteudo: string;
  oculta: boolean;
  fontes: Fonte[];
  acoes: Acao[];
  sem_fundamento: boolean;
  avaliacao: number | null;
  /** Só nas mensagens do usuário. */
  anexos?: AnexoPublico[];
  // supervisão
  ferramentas?: { nome: string; status: string; ms: number }[];
  latencia_ms?: number | null;
  tokens_entrada?: number;
  tokens_saida?: number;
  modelo?: string | null;
}

export interface ConversaAberta {
  id: number;
  titulo: string;
  mensagens: Mensagem[];
}

export interface Execucao {
  run_id: string;
  mensagem_usuario_id: number;
  mensagem_id: number;
  titulo: string;
}
