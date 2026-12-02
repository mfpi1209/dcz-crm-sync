/**
 * Rótulos e regras de texto da Conexão SIAA, copiados de static/js/conexao_siaa.js
 * (mesmos nomes de estado, mesmas contas de duração e de situação por módulo).
 */
import type { Agenda, Alvos, Execucao, ModuloRenov, StatusRenovacao, Tentativas, Worker } from "./tipos";

export const TZ = "America/Sao_Paulo";
export const DIAS = ["Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom"];

export type Tom = "ok" | "warn" | "bad" | "neutral";
export type MapaSelo = Record<string, [string, Tom]>;

export const MODULOS: [string, string, string][] = [
  ["academico", "Acadêmico", "school"],
  ["financeiro", "Financeiro", "payments"],
  ["inscricoes", "Inscrições", "how_to_reg"],
];
// Inscrições aparece na renovação quando a API a relata (SIAA_RENOVACAO_INSCRICOES=1).
export const MODULOS_RENOVACAO = MODULOS;
export const MODULOS_PADRAO = MODULOS.slice(0, 2);
export const MODULOS_MANUAIS = ["inscricoes"];

export const ESTADOS: MapaSelo = {
  valida: ["Válida", "ok"],
  expirada: ["Expirada", "bad"],
  indisponivel: ["Indisponível", "bad"],
  inconclusiva: ["Inconclusiva", "warn"],
  fora_da_agenda: ["Fora da agenda", "neutral"],
  pausa_manual: ["Pausa manual", "neutral"],
  pausa_indisponibilidade: ["Pausa por indisponibilidade", "warn"],
  desatualizada: ["Verificação desatualizada", "warn"],
  sem_dados: ["Sem dados", "neutral"],
  nao_configurada: ["Não configurada", "neutral"],
  atualizacao_manual: ["Atualização manual necessária", "bad"],
};
export const MODOS: Record<string, string> = { get: "GET", jsf: "Ping JSF", get_fallback: "GET (fallback do JSF)" };
export const CLASSES: Record<string, string> = {
  disponivel: "Disponível", sessao_expirada: "Sessão expirada", indisponivel_siaa: "SIAA indisponível",
  inconclusivo: "Inconclusivo", visao_expirada: "Visão expirada", http_403: "HTTP 403", falha: "Falha",
  fora_da_agenda: "Fora da agenda", pausa_manual: "Pausa manual", adiado: "Adiado",
};
export const ORIGENS: Record<string, string> = { agendada: "Agendada", reabertura: "Reabertura da janela", inicio: "Início do worker" };
export const FORA: Record<string, string> = {
  publicacao_sonda_sincrona: "Sonda síncrona da publicação (confirma a sessão antes de publicar).",
  teste_manual_session_api: "Botão Testar da página de semeadura da session-api.",
  consulta_manual_painel: "Consultas manuais feitas no painel (Consulta SIAA e Matérias dos Alunos).",
  jobs_do_painel: "Jobs do painel que consultam o SIAA (por exemplo, lotes de Matérias dos Alunos).",
};

// ── Datas e durações ──
export function data(iso: string | null | undefined, comSegundos = false): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return "—";
  const o: Intl.DateTimeFormatOptions = {
    timeZone: TZ, day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit", hour12: false,
  };
  if (comSegundos) o.second = "2-digit";
  return d.toLocaleString("pt-BR", o);
}

export function duracao(seg: number): string {
  seg = Math.max(0, Math.round(seg));
  if (seg < 60) return seg + " s";
  if (seg < 3600) return Math.floor(seg / 60) + " min";
  if (seg < 86400) return Math.floor(seg / 3600) + " h " + Math.floor((seg % 3600) / 60) + " min";
  return Math.floor(seg / 86400) + " d";
}

export function ha(iso: string | null | undefined, agora = Date.now()): string | null {
  if (!iso) return null;
  const d = new Date(iso);
  if (isNaN(d.getTime())) return null;
  const diff = (agora - d.getTime()) / 1000;
  return diff < 5 ? "agora" : "há " + duracao(diff);
}

export function emBreve(iso: string | null | undefined, agora = Date.now()): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return "";
  const diff = (d.getTime() - agora) / 1000;
  if (diff <= 0) return " (agora)";
  return " (em " + duracao(diff) + ")";
}

export function atravessa(ini: string | null | undefined, fim: string | null | undefined): boolean {
  return !!(ini && fim && /^\d\d:\d\d$/.test(ini) && /^\d\d:\d\d$/.test(fim) && fim < ini);
}

export function diasTexto(dias: number[] | null | undefined): string {
  if (!dias || !dias.length) return "nenhum dia";
  return dias
    .slice()
    .sort()
    .map((d) => DIAS[d])
    .join(", ");
}

/** Texto do modo e da configuração. `w` = worker (segundos) ou `a` = agenda (minutos). */
export function intervaloTexto(
  w: Partial<Pick<Worker, "intervalo_modo" | "intervalo_min_s" | "intervalo_max_s" | "intervalo_s">> | null,
  a: Partial<Pick<Agenda, "intervalo_modo" | "intervalo_min_min" | "intervalo_max_min" | "intervalo_s">> | null,
): string {
  const modo = w?.intervalo_modo || a?.intervalo_modo || "fixo";
  if (modo === "aleatorio") {
    const mn = w && w.intervalo_min_s ? w.intervalo_min_s / 60 : a?.intervalo_min_min;
    const mx = w && w.intervalo_max_s ? w.intervalo_max_s / 60 : a?.intervalo_max_min;
    return "Aleatório: " + (mn || "?") + " a " + (mx || "?") + " min";
  }
  const fixo = a?.intervalo_s || w?.intervalo_s;
  return "Fixo: " + (fixo ? fixo + " s" : "padrão do serviço");
}

/** Tom do selo de uma linha do histórico de verificações. */
export function tomHistorico(classe: string | null): Tom {
  if (classe === "disponivel") return "ok";
  if (classe && ["fora_da_agenda", "pausa_manual", "adiado"].includes(classe)) return "neutral";
  if (classe === "sessao_expirada" || classe === "indisponivel_siaa") return "bad";
  return "warn";
}

// ── Renovação automática ──
export const RN_MOTIVOS: Record<string, string> = {
  execucao_ativa: "Execução em andamento", episodio_bloqueado: "Episódio bloqueado após falha ou resultado incerto",
  ultima_execucao_falhou: "A última execução falhou", config_inativa: "Renovação automática desativada",
  suspensa: "Novas renovações suspensas", janela_fechada: "Fora da agenda", renovacao_ok: "Renovação concluída",
  configuracao_ilegivel: "Configuração de agenda ou pausa ilegível", pausa_manual: "Pausa manual ativa",
  disponibilidade_pausa: "SIAA em pausa por indisponibilidade", disponibilidade_desconhecida: "Disponibilidade desconhecida",
  sem_evidencia: "Sessões válidas: nada a renovar", tentativa_consumida: "Tentativa automática deste episódio já usada",
  evidencia_nao_fresca: "Expiração ainda não confirmada por verificação recente", aguardando_executor: "Aguardando o executor",
  estado_ilegivel: "Estado da renovação ilegível: intervenção necessária",
  aguardando_repeticao: "Aguardando a próxima tentativa automática",
  confirmando_recuperacao: "Confirmando a recuperação da sessão",
  orcamento_esgotado: "Tentativas automáticas esgotadas",
};
export const RN_ESTADOS: MapaSelo = {
  desativada: ["Desativada", "neutral"],
  aguardando_agenda: ["Aguardando agenda", "neutral"],
  monitorando: ["Monitorando", "ok"],
  em_execucao: ["Em execução", "warn"],
  concluida: ["Concluída", "ok"],
  bloqueada: ["Bloqueada", "bad"],
  falhou: ["Falhou", "bad"],
};
export const RN_EXEC_ESTADOS: MapaSelo = {
  pendente: ["Pendente", "warn"], atribuida: ["Atribuída", "warn"], em_execucao: ["Em execução", "warn"],
  concluida: ["Concluída", "ok"], falhou: ["Falhou", "bad"], incerta: ["Incerta", "bad"],
  cancelada: ["Cancelada", "neutral"], interrompida: ["Interrompida", "bad"],
};
export const RN_ATIVAS = ["pendente", "atribuida", "em_execucao"];
export const RN_TIPOS: Record<string, string> = { manual: "Manual", automatica: "Automática" };
export const RN_ETAPAS: Record<string, string> = {
  preparacao: "Preparação", navegador: "Abrindo o navegador", login_local: "Login local",
  login_remoto: "Login remoto", credenciais_enviadas: "Credenciais enviadas", autenticado: "Autenticado no SIAA",
  coleta_academico: "Coleta do Acadêmico", coleta_financeiro: "Coleta do Financeiro", coleta_inscricoes: "Coleta de Inscrições",
  publicacao: "Publicação das sessões", finalizando: "Finalizando",
};
export const RN_ERROS: Record<string, string> = {
  prova_ja_ativa: "Já havia outra execução em andamento no executor.",
  preparacao_recusada: "A preparação foi recusada antes do login.",
  disponibilidade_bloqueia: "A disponibilidade do SIAA impediu a renovação.",
  navegador_falhou: "O navegador do executor falhou.",
  canvas_indisponivel: "A tela do Windows App não ficou pronta a tempo (não é recusa de credencial).",
  login_falhou: "O login não foi concluído.",
  mfa_herdado_ou_ambiguo: "A verificação em duas etapas (MFA) ficou ambígua ou herdada.",
  conta_divergente: "A conta exibida não é a esperada.",
  autenticacao_recusada: "O SIAA recusou a autenticação.",
  politica_inesperada: "Apareceu uma política ou tela inesperada.",
  coleta_falhou: "A coleta da sessão falhou.",
  publicacao_incerta: "A publicação das sessões ficou incerta.",
  prazo_excedido: "O prazo da renovação foi excedido.",
  saida_inesperada: "O executor terminou de forma inesperada.",
  desconhecido: "Falha sem causa classificada.",
  tela_desconhecida: "O login parou numa tela não reconhecida.",
  desafio_expirado: "O desafio de login expirou.",
  transacao_invalida: "A transação de login ficou inválida.",
  credencial_rejeitada: "A senha foi recusada.",
  conta_bloqueada: "A conta está bloqueada.",
  codigo_rejeitado: "O código de verificação foi recusado.",
  solicitacao_negada: "A solicitação de login foi negada.",
};
export const RN_ACOES: Record<string, string> = {
  nenhuma: "Nenhuma ação necessária.",
  aguardar: "Aguardar a próxima verificação.",
  revisar_e_liberar: "Revisar e liberar nova tentativa.",
  intervencao_humana: "Intervenção humana necessária.",
  renovacao_manual: "Renovação manual disponível.",
};
export const RN_BLOQUEIOS: Record<string, string> = {
  falha_login: "falha de login", falhou: "execução falhou", incerta: "publicação incerta",
  interrompida: "execução interrompida", publicacao_incerta: "publicação incerta",
  falha_execucao: "execução falhou", resultado_incerto: "resultado incerto",
  execucao_interrompida: "execução interrompida", cancelamentos_repetidos: "cancelamentos repetidos",
  nao_executado: "não executado (a execução parou antes)",
  orcamento_esgotado: "tentativas automáticas esgotadas",
};
/** Visão por módulo (API com episodio.modulos_visao). Sem o campo (API antiga), a tabela antiga. */
export const RN_VISAO: MapaSelo = {
  resolvido: ["Resolvido", "ok"],
  confirmando_recuperacao: ["Confirmando recuperação", "warn"],
  aguardando_tentativa: ["Aguardando nova tentativa automática", "warn"],
  aguardando_primeira_tentativa: ["Aguardando renovação", "warn"],
  acao_manual: ["Ação manual necessária", "bad"],
};
export const RN_GATILHOS: Record<string, string> = { sessao_expirada: "Sessão expirada", manual: "Pedido manual" };
export const RN_RESULTADOS: MapaSelo = {
  completo: ["Sucesso completo", "ok"],
  parcial: ["Parcial", "warn"],
  falha: ["Falha", "bad"],
  cancelada: ["Cancelada", "neutral"],
};
export const RN_SITUACOES: MapaSelo = {
  nao_solicitado: ["Não solicitado", "neutral"],
  ok: ["Renovado", "ok"],
  falhou: ["Falhou", "bad"],
  incerto: ["Incerto", "warn"],
  pendente: ["Pendente", "warn"],
  nao_executado: ["Não executado", "neutral"],
};
export const RN_NAO_EXECUTADO: Record<string, string> = {
  falha_anterior: "a execução parou no módulo anterior",
  falha_antes_da_coleta: "a execução parou antes da coleta",
};
export const RN_LOGIN: Record<string, string> = { ok: "OK", falhou: "Falhou", nao_executado: "Não executado" };
export const RN_COLETA: Record<string, string> = { ok: "OK", falhou: "Falhou", nao_executada: "Não executada" };
export const RN_PUB: Record<string, string> = {
  ok: "Confirmada", incerto: "Incerta", divergente: "Divergente", incompativel: "Incompatível",
  nao_publicada: "Não publicada", nao_executada: "Não executada",
};
export const RN_MSG_409: Record<string, string> = {
  execucao_ativa: "Já existe uma renovação em andamento.",
  pausa_manual: "A pausa manual está ativa; desative-a antes de renovar.",
  alvos_mudaram: "Os módulos atingidos mudaram desde a confirmação. Os dados foram recarregados; confira e confirme de novo.",
  episodio_nao_bloqueado: "Não há módulo para liberar agora. Os dados foram recarregados.",
  versao: "Outra pessoa alterou a configuração. Os dados foram recarregados; confira e tente de novo.",
};

export function rnLabel(mapa: Record<string, string>, v: string | null | undefined, vazio = "—"): string {
  if (v === null || v === undefined || v === "") return vazio;
  return mapa[v] !== undefined ? mapa[v] : String(v).replace(/_/g, " ");
}

/** Texto e tom de um selo de mapa (valor desconhecido: o próprio valor, neutro). */
export function seloDe(mapa: MapaSelo, v: string | null | undefined, vazio = "Sem dados"): [string, Tom] {
  if (v && mapa[v]) return mapa[v];
  return [v ? String(v).replace(/_/g, " ") : vazio, "neutral"];
}

export function rnDuracao(e: Execucao, agora = Date.now()): string {
  if (e.duracao_ms !== null && e.duracao_ms !== undefined) return duracao(e.duracao_ms / 1000);
  if (e.inicio && e.estado && RN_ATIVAS.includes(e.estado)) return duracao((agora - new Date(e.inicio).getTime()) / 1000) + " (em andamento)";
  return "—";
}
export function simNao(v: boolean | null | undefined): string {
  return v === true ? "Sim" : v === false ? "Não" : "—";
}
export function nomeMod(m: string): string {
  const x = MODULOS_RENOVACAO.find((mm) => mm[0] === m);
  return x ? x[1] : String(m);
}
export function nomesMods(lista: string[] | null | undefined): string {
  return (lista || []).map(nomeMod).join(" e ");
}
/** Módulos mostrados numa execução: os dois de sempre e Inscrições só se a execução a tem. */
export function rnModulosDaExecucao(e: Execucao | null | undefined): [string, string, string][] {
  return MODULOS_RENOVACAO.filter((mm) => MODULOS_PADRAO.some((p) => p[0] === mm[0]) || !!e?.modulos?.[mm[0] as ModuloRenov]);
}
export function rnTentativasTexto(t: Tentativas | null | undefined): string {
  if (!t) return "—";
  if (t.compartilhado) return `${t.usadas} de ${t.limite} usadas · ${t.restantes} restante(s) (orçamento do episódio)`;
  return t.usadas ? "Tentativa automática usada" : "Tentativa automática disponível";
}
export function rnValidos(lista: unknown): ModuloRenov[] | null {
  return Array.isArray(lista) ? (MODULOS_RENOVACAO.map((mm) => mm[0]).filter((m) => lista.includes(m)) as ModuloRenov[]) : null;
}
/** Execução antiga sem `modulos_solicitados` = os dois módulos. */
export function rnSolicitados(e: Execucao | null | undefined): ModuloRenov[] {
  const l = rnValidos(e?.modulos_solicitados);
  return l === null ? (MODULOS_PADRAO.map((mm) => mm[0]) as ModuloRenov[]) : l;
}
/** Situação de um módulo na execução: a da API; sem ela (backend antigo), derivada sem inventar falha. */
export function rnSituacao(e: Execucao, m: ModuloRenov): string | null {
  if (!rnSolicitados(e).includes(m)) return "nao_solicitado";
  const x = e.modulos?.[m] || ({} as Partial<NonNullable<Execucao["modulos"]>[ModuloRenov]>);
  if (x?.situacao && RN_SITUACOES[x.situacao]) return x.situacao;
  if (x?.publicacao === "ok" && x?.sessao_validada === true) return "ok";
  if (e.estado && RN_ATIVAS.includes(e.estado)) return "pendente";
  return null;
}
/** Detalhe de um resultado parcial: quais módulos renovaram e quais não. */
export function rnParcialTexto(e: Execucao): string {
  if (e.resultado !== "parcial") return "";
  const sol = rnSolicitados(e);
  const ok = sol.filter((m) => rnSituacao(e, m) === "ok");
  const nao = sol.filter((m) => rnSituacao(e, m) !== "ok");
  if (!nao.length) return "Renovado: " + nomesMods(ok) + " · resultado incerto (ver erro)";
  return "Renovado: " + (nomesMods(ok) || "nenhum") + " · não renovado: " + nomesMods(nao);
}
/** Alvos dos controles (status.alvos). null = backend antigo (sem o campo). */
export function rnAlvo(s: StatusRenovacao | null | undefined, chave: keyof Alvos): ModuloRenov[] | null {
  const a = s?.alvos;
  if (!a || typeof a !== "object") return null;
  return rnValidos(a[chave]);
}
export function rnAlvoRenovarTexto(s: StatusRenovacao | null | undefined): string {
  const l = rnAlvo(s, "renovar_agora");
  return l && l.length ? nomesMods(l) : "os dois módulos (Acadêmico e Financeiro)";
}
export function rnPodeLiberar(s: StatusRenovacao | null | undefined): boolean {
  const ep = s?.episodio;
  if (!ep || !ep.id) return false;
  const l = rnAlvo(s, "liberar");
  if (l !== null) return l.length > 0;
  return !!ep.bloqueado;
}
export function rnGatilho(e: Execucao): string {
  const g = e.gatilho || { modulos: [], motivo: null };
  const mods = nomesMods(g.modulos);
  const motivo = rnLabel(RN_GATILHOS, g.motivo);
  return (mods ? mods + " · " : "") + motivo;
}
export function renovAtiva(s: StatusRenovacao | null | undefined): boolean {
  if (!s) return false;
  if (s.estado === "em_execucao") return true;
  return !!(s.execucao_atual && s.execucao_atual.estado && RN_ATIVAS.includes(s.execucao_atual.estado));
}

/** 32 caracteres hexadecimais (o servidor exige este formato no pedido_id). */
export function novoPedidoId(): string {
  const b = new Uint8Array(16);
  try {
    crypto.getRandomValues(b);
  } catch {
    for (let i = 0; i < 16; i++) b[i] = Math.floor(Math.random() * 256);
  }
  return Array.from(b, (x) => ("0" + x.toString(16)).slice(-2)).join("");
}

export const INC_ESTADOS: MapaSelo = {
  aberto: ["Aberto", "bad"],
  recuperado: ["Recuperado", "ok"],
  recuperado_sem_aviso: ["Recuperado (sem aviso)", "neutral"],
};
