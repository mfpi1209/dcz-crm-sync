import type { ConfigFollowups, PassoFollowup, Regua } from "./tipos";

const H = 3600000;
const FUSO = -3 * H; // Brasília

export const NOME_GRUPO: Record<string, string> = {
  prova: "Vestibular",
  enem: "ENEM",
  documentos: "Transferência e Segunda",
  pos: "Pós e MBA",
};

export interface Tema {
  id: string;
  grupo: string;
  rotulo: string;
  tags: string[];
  acao: string;
  passos: PassoFollowup[];
}

/** Passos em uso: os salvos, o formato antigo (dias do atendente) ou os sugeridos pelo serviço. */
export function passosEmUso(fu: ConfigFollowups, id: string, padrao: PassoFollowup[]): PassoFollowup[] {
  const c = fu.situacoes?.[id];
  if (c?.passos) return c.passos;
  if (!c?.atendente) return padrao;
  return [
    ...padrao.filter((p) => p.quem === "aluno"),
    ...c.atendente.map((d, i) => ({ id: `atend${i + 1}`, quem: "atendente" as const, horas: d * 24, hora: "", ligado: true, modelo: "", previa: "", botaoProva: false, texto: "" })),
  ];
}

/** Temas por grupo; formas do mesmo grupo dividem os passos. */
export function temasDe(r: Regua, fu: ConfigFollowups): Tema[] {
  const out: Tema[] = [];
  for (const f of r.situacoesFollowup ?? [])
    for (const s of f.situacoes) {
      const t = out.find((x) => x.id === s.id);
      if (!t) out.push({ id: s.id, grupo: f.grupo, rotulo: s.rotulo, tags: [s.tag], acao: s.acao, passos: passosEmUso(fu, s.id, s.passosPadrao ?? []) });
      else if (!t.tags.includes(s.tag)) t.tags.push(s.tag);
    }
  return out;
}

/** Quando o passo sai, se a inscrição entrar na situação em `desde` (mesma conta do serviço). */
export function saiEm(desde: number, p: PassoFollowup, horario?: ConfigFollowups["horario"]): number | null {
  let t = desde + p.horas * H;
  if (p.hora) {
    const [h, m] = p.hora.split(":").map(Number);
    const meiaNoite = Math.floor((t + FUSO) / (24 * H)) * 24 * H - FUSO;
    const alvo = meiaNoite + (h * 60 + m) * 60000;
    t = alvo >= t ? alvo : alvo + 24 * H;
  }
  if (!horario) return t;
  // fora do horário de envio: espera a próxima abertura
  const min = (x: string) => Number(x.slice(0, 2)) * 60 + Number(x.slice(3, 5));
  for (let n = 0; n < 9; n++) {
    const l = new Date(t + FUSO);
    const agora = l.getUTCHours() * 60 + l.getUTCMinutes();
    const abre = t - agora * 60000 - (t % 60000) + min(horario.inicio) * 60000;
    if (horario.dias.includes(l.getUTCDay())) {
      if (agora < min(horario.inicio)) return abre;
      if (agora < min(horario.fim)) return t;
    }
    t = abre + 24 * H;
  }
  return null;
}

export function textoData(t: number | null): string {
  if (t === null) return "sem dia de envio";
  return new Date(t).toLocaleString("pt-BR", { weekday: "short", day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", timeZone: "America/Sao_Paulo" });
}

/** O que falta para salvar; "" = pode. */
export function problema(passos: PassoFollowup[]): string {
  for (const p of passos) {
    if (!Number.isFinite(p.horas) || p.horas < 0 || p.horas > 1440) return "O tempo vai de 0 a 60 dias.";
    if (p.quem === "aluno" && p.ligado && !p.modelo) return "Escolha o modelo antes de ligar a mensagem ao aluno.";
  }
  return passos.length > 12 ? "São até 12 passos por tema." : "";
}

/** Id novo, que não repete os existentes. */
export function novoId(passos: PassoFollowup[]): string {
  let n = 1;
  while (passos.some((p) => p.id === `p${n}`)) n++;
  return `p${n}`;
}

/** Quando a inscrição entra em cada situação, em uma frase. */
export const QUANDO: Record<string, string> = {
  provaLiberada: "A inscrição foi feita e o aluno ainda não abriu a prova.",
  abriu: "O aluno abriu a prova.",
  abriuSemConcluir: "O aluno abriu a prova e não terminou.",
  aprovado: "A loja mostra aprovado, sem matrícula ainda.",
  aprovadoNota: "Aprovado pela nota do ENEM, sem matrícula ainda.",
  reprovado: "A loja mostra reprovado.",
  aguardandoNota: "Inscrito pelo ENEM sem informar a nota.",
  notaPendente: "Inscrito com nota do ENEM, mas a loja ainda não aprovou.",
  documentos: "Os documentos do aluno estão em análise.",
  naoAprovado: "A análise dos documentos não foi aprovada.",
  aguardandoPagamento: "Inscrito na pós e ainda não pagou.",
  matriculado: "A matrícula foi concluída.",
  atencao: "A loja mostra algo fora do comum, como lista de espera, desistente, ausente ou não classificado. O aviso pede que o atendente olhe.",
};
export const quandoEntra = (id: string) => QUANDO[id.split(".")[1] ?? ""] ?? "";

/** "agora", "há 3 horas", "há 1 dia" (como na nota do card). */
export function haQuanto(horas: number): string {
  if (!horas) return "agora";
  const n = horas % 24 === 0 ? horas / 24 : horas;
  const u = horas % 24 === 0 ? "dia" : "hora";
  return `há ${n} ${u}${n === 1 ? "" : "s"}`;
}

/** Por que o modelo não serve para follow-up; "" = serve. */
export function modeloNaoServe(m: { status?: string; corpo?: string; cabecalho?: string }): string {
  if (m.status && m.status !== "APPROVED") return m.status === "PENDING" ? "em análise na Meta" : "não aprovado pela Meta";
  return /\{\{/.test(`${m.corpo ?? ""}${m.cabecalho ?? ""}`) ? "tem campo para preencher" : "";
}
