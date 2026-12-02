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
