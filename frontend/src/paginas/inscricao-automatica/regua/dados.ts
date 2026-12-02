import { RAIZ } from "../chaves";
import type { Editavel, EventoRegua, FormaRegua, MensagemRegua, Op, Regua, ServicoCard } from "./tipos";

export const chavesRegua = {
  regua: [RAIZ, "regua", "dados"] as const,
  modelos: [RAIZ, "regua", "modelos"] as const,
};

export const RAIZ_REGUA = "/inscricao_automatica/regua";

export const ESTADO: Record<string, { tom: "ok" | "atencao" | "erro" | "neutro" | "ativo"; rotulo: string }> = {
  ligada: { tom: "ok", rotulo: "Ligada" },
  desligada: { tom: "atencao", rotulo: "Desligada" },
  falta: { tom: "erro", rotulo: "Falta" },
  "sem leitura": { tom: "neutro", rotulo: "Sem leitura" },
  informativo: { tom: "ativo", rotulo: "No CRM Bwipo" },
};

/** De onde vem a tag que dispara cada mensagem (mesma tabela do serviço, regua.js → tagMensagem). */
export const TAG_DA_MENSAGEM: Record<string, string[]> = {
  prova: ["crm1", "retorno", "tagsLink", "prova"],
  provaRedacao: ["crm1", "retorno", "tagsLink", "provaRedacao"],
  documentos: ["crm1", "retorno", "tagsLink", "documentos"],
  pagamento: ["crm1", "retorno", "tagsLink", "pagamento"],
  enem: ["crm1", "retorno", "tagsForma", "enem"],
  enemSemNota: ["crm1", "retorno", "tagsForma", "enemSemNota"],
  naoAbriu: ["acompanhamento", "tags", "naoAbriu"],
  aprovado: ["acompanhamento", "tags", "aprovado"],
  reprovado: ["acompanhamento", "tags", "reprovado"],
};

export const NOME_MENSAGEM: Record<string, string> = {
  prova: "Link da prova",
  provaRedacao: "Link da redação",
  documentos: "Pedido de documentos",
  pagamento: "Link de pagamento",
  enem: "Confirmação do ENEM",
  enemSemNota: "Confirmação do ENEM sem nota",
  naoAbriu: "Lembrete da prova",
  aprovado: "Aviso de aprovado",
  reprovado: "Aviso de reprovado",
};

export const DESFECHO_DO_EVENTO: Record<string, string> = {
  "resultado.inscrito": "inscrito",
  "resultado.pendencia": "pendencia",
  "resultado.manual": "manual",
  "resultado.desligada": "manual",
  "resultado.revisao": "revisao",
};

export function ler(obj: unknown, caminho: string[]): unknown {
  return caminho.reduce<unknown>((o, k) => (o == null ? undefined : (o as Record<string, unknown>)[k]), obj);
}

export function eventosDe(r: Regua): EventoRegua[] {
  return r.fases.flatMap((f) => f.eventos);
}
export const eventoPorId = (r: Regua, id: string) => eventosDe(r).find((e) => e.id === id) ?? null;
export const formaPorChave = (r: Regua, chave: string): FormaRegua | null => r.formas.find((f) => f.chave === chave) ?? null;
export const nomeFase = (f: { id: string; nome?: string } | null | undefined) => (f ? f.nome || `fase ${String(f.id).slice(-6)}` : null);
export const nomeForma = (f: FormaRegua | null, padrao = "") => (f ? f.nome.replace("Vestibular ", "") : padrao);
export const temProva = (r: Regua, op: Op) => formaPorChave(r, op.forma)?.linkTipo === "prova";

export function servicoDe(ev: EventoRegua | null | undefined, forma?: string): ServicoCard | null {
  if (!ev) return null;
  if (ev.porForma && forma && ev.porForma[forma]) return ev.porForma[forma];
  return ev.servico ?? null;
}

export function acompanhamento(r: Regua): Record<string, number | undefined> {
  const a = (r.editavel as Editavel).acompanhamento;
  return (a && typeof a === "object" ? a : {}) as Record<string, number | undefined>;
}

export function tempo(min: number): string {
  const m = Math.max(0, Math.round(min));
  if (m < 60) return `${m} min`;
  const d = Math.floor(m / 1440);
  const hh = Math.floor((m % 1440) / 60);
  const mm = m % 60;
  if (d) return [`${d} d`, hh ? `${hh} h` : "", mm ? `${mm} min` : ""].filter(Boolean).join(" ");
  return mm ? `${hh} h ${mm} min` : `${hh} h`;
}

export const vinculoDe = (r: Regua, chave: string) => (ler(r.editavel, ["regua", "mensagens", chave]) ?? {}) as Record<string, unknown> & {
  modelo?: string;
  previa?: string;
  automacaoId?: string;
  variaveis?: string[];
};
export const tagDe = (r: Regua, chave: string) => String(ler(r.editavel, TAG_DA_MENSAGEM[chave] ?? []) ?? "").trim();
export const placeholders = (t?: string) =>
  [...new Set([...String(t ?? "").matchAll(/\{\{\s*(\d+)\s*\}\}/g)].map((x) => x[1]))].sort((a, b) => Number(a) - Number(b));

export interface CampoEvento {
  rotulo: string;
  caminho: string[];
  tipo: "texto" | "fase" | "numero" | "area" | "lista" | "automacao";
  ajuda?: string;
  max?: number;
  min?: number;
  secao?: string;
}

/** Campos editáveis do evento (em `editavel`). `forma` é a forma escolhida para a tag da forma. */
export function camposDoEvento(r: Regua, ev: EventoRegua | null, forma: string): CampoEvento[] {
  if (!ev) return [];
  const c: CampoEvento[] = [];
  const m = ev.mensagem?.chave ?? null;
  const d = DESFECHO_DO_EVENTO[ev.id];
  if (ev.id === "entrada.gatilho")
    c.push({ rotulo: "Fase gatilho no CRM Bwipo", caminho: ["crm1", "retorno", "etapaGatilho"], tipo: "fase", ajuda: "O card que entra nesta fase dispara a inscrição (automação do CRM Bwipo → webhook)." });
  if (d) {
    c.push({ rotulo: `Tag${d === "inscrito" ? " do inscrito" : " da falha"}`, caminho: ["crm1", "retorno", "tags", d], tipo: "texto", max: 60 });
    c.push({ rotulo: "Mover para a fase", caminho: ["crm1", "retorno", "etapas", d], tipo: "fase", ajuda: "Vazio: o card fica onde está." });
  }
  if (ev.id === "resultado.inscrito" && forma)
    c.push({ rotulo: `Tag da forma (${formaPorChave(r, forma)?.nome ?? forma})`, caminho: ["crm1", "retorno", "tagsForma", forma], tipo: "texto", max: 60 });
  if (ev.id.startsWith("naoIniciou.")) {
    c.push({ rotulo: "Tag quando não inicia", caminho: ["crm1", "retorno", "tags", "naoIniciou"], tipo: "texto", max: 60 });
    c.push({ rotulo: "Devolver para a fase", caminho: ["crm1", "retorno", "etapas", "naoIniciou"], tipo: "fase", ajuda: "Vale para dados faltando e fila cheia." });
  }
  if (ev.id === "link.documentos")
    c.push({ rotulo: "Consultar o resultado na loja às", caminho: ["acompanhamento", "documentosHorarios"], tipo: "lista", max: 12, ajuda: "Horários de Brasília (HH:MM), um por linha. A análise de documentos leva dias: a loja é consultada só nesses horários. Vazio: a cada 15 min." });
  if (ev.id === "prova.abriu") c.push({ rotulo: "Tag no 1º clique", caminho: ["acompanhamento", "tags", "abriu"], tipo: "texto", max: 60 });
  if (ev.id === "prova.naoAbriu")
    c.push({ rotulo: "Lembrete depois de", caminho: ["acompanhamento", "naoAbriuHoras"], tipo: "numero", min: 0, max: 720, ajuda: "Horas sem abrir o link. 0 = sem lembrete." });
  if (ev.id === "prova.abriuSemTerminar") {
    c.push({ rotulo: "Avisar depois de", caminho: ["acompanhamento", "abriuSemTerminarHoras"], tipo: "numero", min: 0, max: 720, ajuda: "Horas desde o 1º clique no link, ainda sem resultado. 0 = sem aviso." });
    c.push({ rotulo: "Tag do aviso", caminho: ["acompanhamento", "tags", "abriuSemTerminar"], tipo: "texto", max: 60 });
  }
  if (ev.id === "prova.aprovado" || ev.id === "prova.reprovado" || ev.id === "prova.abriuSemTerminar")
    c.push({ rotulo: "Mover para a fase", caminho: ["acompanhamento", "etapas", ev.id.split(".")[1]], tipo: "fase", ajuda: "Vazio: o card fica onde está." });
  if (m) {
    if (TAG_DA_MENSAGEM[m]) c.push({ rotulo: "Tag que dispara a mensagem", caminho: TAG_DA_MENSAGEM[m], tipo: "texto", max: 60, secao: "Mensagem ao aluno" });
    const base = ["regua", "mensagens", m];
    // com a régua numa automação só, o vínculo é automático: o seletor some
    if (!r.unica) c.push({ rotulo: "Automação no CRM Bwipo", caminho: [...base, "automacaoId"], tipo: "automacao", max: 64, ajuda: 'A automação "tag → template do WhatsApp" que envia esta mensagem. Vazio: o botão abaixo cria uma, desligada.' });
    c.push({ rotulo: "Canal do WhatsApp (id no CRM Bwipo)", caminho: ["regua", "canalId"], tipo: "texto", max: 64, ajuda: 'Das automações e modelos criados aqui. Vazio: todos os canais, como a "Prova liberada". Vale para todas as mensagens.' });
    c.push({ rotulo: "Modelo da Meta", caminho: [...base, "modelo"], tipo: "texto", max: 512, ajuda: "Nome do template aprovado (minúsculas, números e _)." });
    c.push({ rotulo: "Cabeçalho", caminho: [...base, "cabecalho"], tipo: "texto", max: 60 });
    c.push({ rotulo: "Texto (prévia)", caminho: [...base, "previa"], tipo: "area", max: 1024, ajuda: "Cópia do texto do modelo para a simulação; não muda o template na Meta." });
    c.push({ rotulo: "Variáveis no envio", caminho: [...base, "variaveis"], tipo: "lista", max: 10, ajuda: "Uma por linha, na ordem {{1}}, {{2}}… do texto. Ex.: {{contact.name | first}}" });
    c.push({ rotulo: "Texto do botão", caminho: [...base, "botaoTexto"], tipo: "texto", max: 25 });
    c.push({ rotulo: "Variável do botão", caminho: [...base, "botao"], tipo: "texto", max: 200, ajuda: "Ex.: {{dealCustomFields.codigodolinkdaprova}}" });
    c.push({ rotulo: "Atraso", caminho: [...base, "atrasoMin"], tipo: "numero", min: 0, max: 10080, ajuda: "Minutos depois do gatilho (só para a simulação, por enquanto)." });
  }
  return c;
}

/** Valor inicial (texto) do campo, a partir da régua salva. */
export function valorInicial(r: Regua, c: CampoEvento): string {
  const v = ler(r.editavel, c.caminho);
  if (c.tipo === "lista") return Array.isArray(v) ? v.join("\n") : "";
  if (c.tipo === "numero") return String(v ?? 0);
  return v == null ? "" : String(v);
}

export function gravar(obj: Record<string, unknown>, caminho: string[], valor: unknown) {
  let o = obj;
  caminho.slice(0, -1).forEach((k) => {
    const prox = o[k];
    o[k] = prox && typeof prox === "object" ? prox : {};
    o = o[k] as Record<string, unknown>;
  });
  o[caminho[caminho.length - 1]] = valor;
}

/** Diferenças entre o rascunho da gaveta e a régua salva: o `patch` do PUT e os rótulos mudados. */
export function patchDoRascunho(r: Regua, campos: CampoEvento[], rascunho: Record<string, string>) {
  const patch: Record<string, unknown> = {};
  const mudancas: string[] = [];
  for (const c of campos) {
    const bruto = rascunho[c.caminho.join(".")];
    if (bruto === undefined) continue;
    const antes = ler(r.editavel, c.caminho);
    let valor: unknown;
    if (c.tipo === "numero") {
      valor = Number(bruto);
      if (!Number.isFinite(valor)) continue;
    } else if (c.tipo === "lista") {
      valor = bruto.split("\n").map((x) => x.trim()).filter(Boolean).slice(0, c.max);
    } else valor = bruto.trim();
    const igual =
      c.tipo === "lista"
        ? JSON.stringify(antes ?? []) === JSON.stringify(valor)
        : (antes ?? (c.tipo === "numero" ? 0 : "")) === valor;
    if (igual) continue;
    gravar(patch, c.caminho, valor);
    mudancas.push(c.rotulo);
  }
  return { patch, mudancas };
}

/** Parâmetros do simulador que reproduzem o evento ("Simular este cenário"). */
export function paramsDoEvento(r: Regua, ev: EventoRegua, formaAtual: string): URLSearchParams {
  const p = new URLSearchParams();
  const msg = ev.mensagem?.chave;
  const daMsg = msg ? r.formas.find((f) => f.mensagem === msg) : null;
  const comProva = r.formas.find((f) => f.linkTipo === "prova");
  const forma = (daMsg ?? (formaPorChave(r, formaAtual) ?? r.formas[0]))?.chave ?? "";
  const prova = ev.id.startsWith("prova.");
  const f = prova && !formaPorChave(r, forma)?.linkTipo ? comProva?.chave ?? forma : forma;
  if (f) p.set("forma", f);
  const insc: Record<string, string> = {
    "naoIniciou.dados": "dados",
    "naoIniciou.duplicado": "jaInscrito",
    "resultado.pendencia": "recusou",
    "resultado.manual": "falhou",
    "resultado.desligada": "falhou",
  };
  if (insc[ev.id]) p.set("inscricao", insc[ev.id]);
  if (ev.id === "prova.naoAbriu") p.set("abre", "nunca");
  if (ev.id === "prova.aprovado") p.set("resultado", "aprovado");
  if (ev.id === "prova.reprovado") p.set("resultado", "reprovado");
  return p;
}

export const mensagemLegivel = (m: MensagemRegua | null | undefined) => (m?.chave ? (NOME_MENSAGEM[m.chave] ?? m.chave) : "");
