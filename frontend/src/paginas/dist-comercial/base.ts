import { apiResposta } from "../../api";

/**
 * Distribuição Comercial (página `dist_comercial`): tipos, endereços e contas puras.
 * Espelha static/js/dist_comercial.js. As quatro chamadas ao n8n (carregar, salvar, criar, excluir)
 * saem direto do navegador, como na antiga; a divisão dia/noite, os snapshots e as regras ficam no Flask.
 */

const N8N = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook";
export const URL_CARREGAR = `${N8N}/distribuicaocomercial`;
export const URL_SALVAR = `${N8N}/edicao_distrib`;
export const URL_CRIAR = `${N8N}/criar_consultor`;
export const URL_EXCLUIR = `${N8N}/excluir_consultor`;

export const URL_MAPA = "/api/dist-comercial/turno-map";
export const URL_SNAPSHOT = "/api/dist-comercial/snapshot";
export const URL_REGRAS = "/api/dist-comercial/rules";
export const URL_LOG = "/api/dist-comercial/apply-log?limit=20";

export type Turno = "dia" | "noite";

export interface Pessoa {
  id: number;
  id_lead?: number | string | null;
  nome?: string | null;
  status?: string | null;
  quantidade_leads?: number | null;
  observacao?: string | null;
  [chave: string]: unknown;
}

export interface Alteracao {
  id_lead: Pessoa["id_lead"];
  nome: Pessoa["nome"];
  campo: "status" | "quantidade_leads" | "observacao";
  valorAnterior: unknown;
  valorNovo: unknown;
  status: Pessoa["status"];
}

export interface Snapshot {
  payload?: Record<string, string> | null;
  taken_at?: string | null;
  taken_by?: string | null;
}
export type Snapshots = Record<Turno, Snapshot | null>;

export interface Regra {
  id: number;
  hora_inicio?: string | null;
  hora_fim?: string | null;
  turno_alvo?: string | null;
  enabled?: boolean;
  last_run_at?: string | null;
  last_run_result?: string | null;
}

export interface EntradaLog {
  resultado?: string | null;
  turno_alvo?: string | null;
  origem?: string | null;
  autor?: string | null;
  executed_at?: string | null;
  mensagem?: string | null;
}

export const clonar = <T,>(v: T): T => JSON.parse(JSON.stringify(v)) as T;

/** Chave estável do consultor: id_lead (ou, sem ele, o id da linha). */
export function chaveTurno(p: Pessoa | null | undefined): string {
  return String((p && (p.id_lead ?? p.id)) || "").trim();
}

export function ehNoite(p: Pessoa, mapa: Record<string, string>): boolean {
  const k = chaveTurno(p);
  return !!k && mapa[k] === "noite";
}

/** Mapa completo (dia + noite) de quem está na lista; é o que a antiga enviava ao servidor. */
export function mapaCompleto(dados: Pessoa[], mapa: Record<string, string>): Record<string, string> {
  const completo: Record<string, string> = {};
  for (const p of dados) {
    const k = chaveTurno(p);
    if (!k) continue;
    completo[k] = mapa[k] === "noite" ? "noite" : "dia";
  }
  return completo;
}

/** Só os consultores do turno alvo, com o status atual (ATIVO/INATIVO). */
export function payloadSnapshot(dados: Pessoa[], mapa: Record<string, string>, alvo: Turno): Record<string, string> {
  const payload: Record<string, string> = {};
  for (const p of dados) {
    const k = chaveTurno(p);
    if (!k) continue;
    const turno: Turno = mapa[k] === "noite" ? "noite" : "dia";
    if (turno !== alvo) continue;
    const st = (p.status || "").toUpperCase();
    if (st === "ATIVO" || st === "INATIVO") payload[k] = st;
  }
  return payload;
}

/** Diferenças entre o que está na tela e o que foi lido/salvo por último (corpo do SALVAR). */
export function detectarAlteracoes(dados: Pessoa[], inicial: Pessoa[]): Alteracao[] {
  const alteracoes: Alteracao[] = [];
  for (const atual of dados) {
    const antes = inicial.find((p) => p.id === atual.id);
    if (!antes) continue;
    if (atual.status !== antes.status) {
      alteracoes.push({ id_lead: atual.id_lead, nome: atual.nome, campo: "status", valorAnterior: antes.status, valorNovo: atual.status, status: atual.status });
    }
    if (atual.quantidade_leads !== antes.quantidade_leads) {
      alteracoes.push({
        id_lead: atual.id_lead,
        nome: atual.nome,
        campo: "quantidade_leads",
        valorAnterior: antes.quantidade_leads,
        valorNovo: atual.quantidade_leads,
        status: atual.status,
      });
    }
    if (atual.observacao !== antes.observacao) {
      alteracoes.push({
        id_lead: atual.id_lead,
        nome: atual.nome,
        campo: "observacao",
        valorAnterior: antes.observacao || "(vazio)",
        valorNovo: atual.observacao || "(vazio)",
        status: atual.status,
      });
    }
  }
  return alteracoes;
}

export interface PrevisaoModo {
  mudancas: { pessoa: Pessoa; novoStatus: "ATIVO" | "INATIVO" }[];
  ativados: number;
  inativados: number;
  semMudanca: number;
}

/**
 * "Turno dia/noite": o turno alvo recebe o status do snapshot (quem não está nele, ou sem snapshot, fica ATIVO);
 * o turno oposto vira INATIVO. Só calcula; nada é gravado.
 */
export function calcularModo(dados: Pessoa[], alvo: Turno, mapa: Record<string, string>, snap: Record<string, string> | null): PrevisaoModo {
  const previa: PrevisaoModo = { mudancas: [], ativados: 0, inativados: 0, semMudanca: 0 };
  for (const p of dados) {
    const k = chaveTurno(p);
    const noite = !!k && mapa[k] === "noite";
    const pertence = alvo === "noite" ? noite : !noite;
    let novoStatus: "ATIVO" | "INATIVO";
    if (pertence) {
      if (snap && k && k in snap) {
        novoStatus = String(snap[k] || "").toUpperCase() === "INATIVO" ? "INATIVO" : "ATIVO";
      } else {
        novoStatus = "ATIVO";
      }
    } else {
      novoStatus = "INATIVO";
    }
    if ((p.status || "").toUpperCase() !== novoStatus) {
      previa.mudancas.push({ pessoa: p, novoStatus });
      if (novoStatus === "ATIVO") previa.ativados++;
      else previa.inativados++;
    } else {
      previa.semMudanca++;
    }
  }
  return previa;
}

/** Texto da confirmação do Modo (idêntico ao da antiga, inclusive sem acentos). */
export function textoConfirmaModo(alvo: Turno, comSnapshot: boolean, previa: PrevisaoModo): string {
  const nome = alvo === "noite" ? "NOITE" : "DIA";
  const modo = comSnapshot
    ? "(respeitando snapshot anterior — quem estava INATIVO permanece INATIVO)"
    : "(primeira aplicacao — todos do turno alvo ficam ATIVO)";
  return (
    "Aplicar Modo " + nome + "\n" + modo + "\n\n" +
    "  ATIVAR:    " + previa.ativados + " consultor(es)\n" +
    "  INATIVAR:  " + previa.inativados + " consultor(es)\n" +
    "  Sem mudanca: " + previa.semMudanca + "\n\n" +
    "As mudancas ficam pendentes ate voce clicar em SALVAR.\n" +
    "Ao SALVAR, o snapshot " + nome + " sera atualizado com o estado final."
  );
}

export function minutos(hhmm: string | null | undefined): number {
  if (!hhmm) return 0;
  const partes = String(hhmm).split(":");
  const h = parseInt(partes[0], 10) || 0;
  const m = parseInt(partes[1], 10) || 0;
  return (h % 24) * 60 + (m % 60);
}

export interface Segmento {
  de: number;
  ate: number;
  tipo: "alvo" | "oposto";
}

/** Régua de 24 h: a janela do turno alvo; cruzando a meia-noite (ex.: 22:00 às 06:00) são dois trechos. */
export function segmentosDaJanela(inicio: string, fim: string): Segmento[] {
  const total = 24 * 60;
  const a = minutos(inicio);
  const b = minutos(fim);
  const segs: Segmento[] =
    a < b
      ? [
          { de: 0, ate: a, tipo: "oposto" },
          { de: a, ate: b, tipo: "alvo" },
          { de: b, ate: total, tipo: "oposto" },
        ]
      : [
          { de: 0, ate: b, tipo: "alvo" },
          { de: b, ate: a, tipo: "oposto" },
          { de: a, ate: total, tipo: "alvo" },
        ];
  return segs.filter((s) => s.ate > s.de);
}

export function formatarData(iso: string | null | undefined): string {
  if (!iso) return "";
  try {
    return new Date(iso).toLocaleString("pt-BR");
  } catch {
    return iso;
  }
}

export function textoDoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Erro desconhecido.";
}

/** POST/PUT/PATCH JSON no Flask (mesmas regras do api(): 401 leva ao login, erro traz a mensagem do servidor). */
export function enviarJson(url: string, metodo: string, corpo: unknown): Promise<Response> {
  return apiResposta(url, { method: metodo, headers: { "Content-Type": "application/json" }, body: JSON.stringify(corpo) });
}
