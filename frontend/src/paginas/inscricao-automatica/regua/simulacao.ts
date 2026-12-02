import { acompanhamento, eventoPorId, formaPorChave, nomeFase, NOME_MENSAGEM, servicoDe, temProva } from "./dados";
import type { EventoRegua, MensagemRegua, Op, Regua, ServicoCard } from "./tipos";

export type Faixa = "aluno" | "crm" | "servico";
export type TomEv = "ok" | "erro" | "atencao" | "neutro" | "info";

export interface Detalhe {
  titulo: string;
  texto?: string;
  sv?: ServicoCard;
  m?: MensagemRegua | null;
  temM?: boolean;
}
export interface Ev {
  rotulo: string;
  icone: string;
  tom: TomEv;
  det: Detalhe;
  recebe?: boolean;
  falta?: boolean;
  incerto?: boolean;
  m?: MensagemRegua | null;
  nome?: string;
}
export interface Momento {
  t: number;
  titulo: string;
  icone: string;
  faixas: Record<Faixa, Ev[]>;
}

export const FAIXAS: Faixa[] = ["aluno", "crm", "servico"];
export const ICONE_FAIXA: Record<Faixa, string> = { aluno: "smartphone", crm: "view_kanban", servico: "settings" };
export const NOME_FAIXA: Record<Faixa, string> = { aluno: "Aluno", crm: "Card no CRM Bwipo", servico: "Serviço" };

export const OPCOES = {
  inscricao: [["ok", "Deu certo"], ["recusou", "Loja recusou"], ["falhou", "Falha técnica"], ["dados", "Dados faltando"], ["jaInscrito", "Já inscrito"]],
  abre: [["30", "30 min"], ["60", "1 h"], ["360", "6 h"], ["2880", "2 dias"], ["nunca", "Nunca abre"]],
  resultado: [["aprovado", "Aprovado"], ["reprovado", "Reprovado"], ["naoConcluiu", "Não conclui"]],
} as const;
const ROTULO_ABRE: Record<string, string> = { "30": "abre em 30 min", "60": "abre em 1 h", "360": "abre em 6 h", "2880": "abre em 2 dias", nunca: "nunca abre" };

const DURACAO_PROVA_MIN = 60; // as duas provas dão 60 min (texto dos modelos)
const JANELA_DIAS = 14; // acompanhamento.janelaDias (padrão do serviço)

export function nomeCenario(r: Regua, op: Op): string {
  const f = formaPorChave(r, op.forma);
  const partes = [f ? f.nome.replace("Vestibular ", "") : op.forma];
  const insc = OPCOES.inscricao.find(([v]) => v === op.inscricao);
  if (op.inscricao !== "ok") partes.push(insc ? insc[1].toLowerCase() : op.inscricao);
  else if (temProva(r, op)) {
    partes.push(ROTULO_ABRE[op.abre] ?? op.abre);
    if (op.abre !== "nunca") partes.push(op.resultado);
  }
  return partes.join(" · ");
}

/** Momentos do cenário `op`: o que o aluno recebe, o que muda no card e o que o serviço faz, em cada tempo. */
export function montarMomentos(r: Regua, op: Op): Momento[] {
  const mapa = new Map<number, Momento>();
  const marco = (t: number, titulo?: string, icone?: string) => {
    if (!mapa.has(t)) mapa.set(t, { t, titulo: titulo ?? "", icone: icone ?? "", faixas: { aluno: [], crm: [], servico: [] } });
    return mapa.get(t) as Momento;
  };
  const add = (t: number, faixa: Faixa, e: Ev) => marco(t, e.rotulo, e.icone).faixas[faixa].push(e);
  const fim = () => [...mapa.values()].sort((a, b) => a.t - b.t);
  const ac = acompanhamento(r);
  const forma = formaPorChave(r, op.forma);
  const ev = (id: string) => eventoPorId(r, id);

  const crm = (t: number, sv: ServicoCard | null | undefined, { tom = "info", titulo }: { tom?: TomEv; titulo?: string } = {}) => {
    if (!sv) return;
    const partes: string[] = [];
    if (sv.fase) partes.push(`→ ${nomeFase(sv.fase)}`);
    if (sv.tags?.length) partes.push(sv.tags.length === 1 ? `tag ${sv.tags[0]}` : `+${sv.tags.length} tags`);
    if (!partes.length && sv.nota) partes.push("Nota no card");
    if (!partes.length) return;
    add(t, "crm", { rotulo: partes.join(" · "), icone: sv.fase ? "move_down" : "sell", tom, det: { titulo: titulo ?? "Card no CRM Bwipo", sv } });
  };
  const msg = (t: number, chave: string, e: EventoRegua | null) => {
    const m = e?.mensagem;
    const nome = NOME_MENSAGEM[chave] ?? e?.titulo ?? "Mensagem";
    const det: Detalhe = { titulo: nome, m, temM: true };
    if (!m || m.estado === "falta")
      return add(t, "aluno", { rotulo: `Não recebe nada (${nome.toLowerCase()})`, icone: "notifications_off", tom: "erro", falta: true, m, nome, det });
    if (m.estado === "desligada")
      return add(t, "aluno", { rotulo: `${nome}: automação desligada`, icone: "pause_circle", tom: "atencao", falta: true, m, nome, det });
    // sem ler o CRM Bwipo não dá para confirmar que sai, mas o texto do modelo é conhecido: o celular mostra o balão marcado
    if (m.estado === "sem leitura")
      return add(t, "aluno", { rotulo: `${nome} (não confirmado: CRM Bwipo não lido)`, icone: "help", tom: "neutro", incerto: true, m, nome, det });
    add(t, "aluno", { rotulo: `Recebe: ${nome}`, icone: "chat", tom: "ok", recebe: true, m, nome, det });
  };
  const sv = (t: number, rotulo: string, { icone = "settings", tom = "neutro", texto = "" }: { icone?: string; tom?: TomEv; texto?: string } = {}) =>
    add(t, "servico", { rotulo, icone, tom, det: { titulo: rotulo, texto } });

  marco(0, "Formulário preenchido", "edit_note");
  add(0, "aluno", { rotulo: "Preenche o formulário", icone: "edit_note", tom: "neutro", det: { titulo: "Formulário de inscrição", texto: "O atendente manda o formulário pelo WhatsApp (automação de formulário do CRM Bwipo). Com ele preenchido, o card vai para a fase gatilho." } });
  marco(1, "Dispara a inscrição", "bolt");
  crm(1, ev("entrada.gatilho")?.servico, { tom: "neutro", titulo: "Card vai para a fase gatilho" });
  sv(1, "Recebe e põe na fila", { icone: "inbox", texto: "A automação do CRM Bwipo chama o serviço (webhook). A inscrição entra na fila e roda uma por vez, no motor HTTP (Playwright de contingência)." });

  const insc = op.inscricao;
  if (insc === "dados" || insc === "jaInscrito") {
    const e = ev(insc === "dados" ? "naoIniciou.dados" : "naoIniciou.duplicado");
    const m = marco(1);
    m.titulo = insc === "dados" ? "Não começa: falta dado" : "Não começa: já inscrito";
    m.icone = "block";
    sv(1, m.titulo, { icone: "block", tom: "erro", texto: e?.gatilho ?? "" });
    crm(1, e?.servico, { tom: "erro", titulo: e?.titulo ?? "Devolvido" });
    add(1, "aluno", { rotulo: "Nada (o atendente corrige)", icone: "support_agent", tom: "neutro", det: { titulo: "O aluno não recebe nada", texto: "O card volta com a nota do motivo; alguém corrige e dispara de novo." } });
    return fim();
  }
  const T = 3; // ~2 min de fila e inscrição
  if (insc !== "ok") {
    const e = ev(insc === "recusou" ? "resultado.pendencia" : "resultado.manual");
    marco(T, insc === "recusou" ? "Loja recusou" : "Falha técnica", "error");
    sv(T, insc === "recusou" ? "Loja recusa a inscrição" : "Os dois motores falham", { icone: "error", tom: "erro", texto: e?.gatilho ?? "" });
    crm(T, e?.servico, { tom: "erro", titulo: e?.titulo ?? "Devolvido" });
    add(T, "aluno", { rotulo: "Nada (o atendente assume)", icone: "support_agent", tom: "neutro", det: { titulo: "O aluno não recebe nada", texto: "A inscrição fica para o processo manual; a nota no card traz o log do erro." } });
    return fim();
  }
  marco(T, "Inscrito", "task_alt");
  sv(T, "Inscreve na loja e confere o SIAA", { icone: "task_alt", tom: "ok", texto: "Pedido criado na loja com o nº de inscrição do SIAA conferido." });
  crm(T, servicoDe(ev("resultado.inscrito"), op.forma), { tom: "ok", titulo: "Inscrito" });
  if (forma?.mensagem) {
    const e = ev(`link.${forma.mensagem}`);
    msg(T + (e?.mensagem?.atrasoMin ?? 0), forma.mensagem, e);
  }
  if (!temProva(r, op)) return fim();

  const lembreteMin = (Number(ac.naoAbriuHoras) || 0) * 60;
  const abre = op.abre === "nunca" ? null : Number(op.abre);
  if (lembreteMin > 0 && (abre == null || abre >= lembreteMin)) {
    const t = T + lembreteMin;
    marco(t, `${ac.naoAbriuHoras} h sem abrir`, "schedule");
    sv(t, "Vê que o link não foi aberto", { icone: "schedule", tom: "atencao", texto: "O acompanhamento da prova vê que o link não foi aberto no prazo do lembrete." });
    crm(t, ev("prova.naoAbriu")?.servico, { tom: "atencao", titulo: "Não abriu a prova" });
    msg(t, "naoAbriu", ev("prova.naoAbriu"));
  }
  if (abre == null) {
    const t = T + JANELA_DIAS * 1440;
    marco(t, "Para de acompanhar", "stop_circle");
    sv(t, `Para de consultar (${JANELA_DIAS} dias)`, { icone: "stop_circle", texto: "Sem prova feita no período, o serviço deixa de consultar a loja." });
    return fim();
  }
  const tA = T + abre;
  const rapido = Number(ac.intervaloRapidoMin) || Number(ac.intervaloMin) || 15;
  marco(tA, "Abre a prova", "touch_app");
  add(tA, "aluno", { rotulo: "Abre o link da prova", icone: "touch_app", tom: "info", det: { titulo: "Abre o link da prova", texto: `Tem ${DURACAO_PROVA_MIN} min para terminar.` } });
  crm(tA, ev("prova.abriu")?.servico, { tom: "info", titulo: "Abriu a prova" });
  sv(tA, `Passa a consultar a cada ${rapido} min`, { icone: "manage_search", tom: "info", texto: `Quem abriu o link entra na rodada rápida por até ${ac.rapidoAteHoras || 6} h (uma consulta para todos os alunos).` });
  if (op.resultado === "naoConcluiu") {
    // abriu e não terminou: passado o prazo desde o 1º clique, o atendente é avisado (o aluno não recebe nada)
    const h = Number(ac.abriuSemTerminarHoras) || 0;
    if (h > 0) {
      const t = tA + h * 60;
      const e = ev("prova.abriuSemTerminar");
      marco(t, `${h} h sem concluir`, "hourglass_bottom");
      sv(t, "Vê que a prova não foi concluída", { icone: "hourglass_bottom", tom: "atencao", texto: `Abriu o link há ${h} h e a loja segue sem resultado.` });
      crm(t, e?.servico, { tom: "atencao", titulo: e?.titulo ?? "Abriu e não concluiu" });
      add(t, "aluno", { rotulo: "Nada (o atendente fala com ele)", icone: "support_agent", tom: "neutro", det: { titulo: "O aluno não recebe mensagem automática", texto: "O card ganha a tag e a nota; o atendente chama o aluno." } });
    }
    return fim();
  }
  const tF = tA + DURACAO_PROVA_MIN;
  marco(tF, "Termina a prova", "flag");
  add(tF, "aluno", { rotulo: "Envia a prova", icone: "flag", tom: "info", det: { titulo: "Termina a prova", texto: "A loja muda o status 1 a 2 min depois." } });
  const tR = tF + 2 + rapido;
  const res = op.resultado;
  const er = ev(`prova.${res}`);
  marco(tR, res === "aprovado" ? "Aprovado" : "Reprovado", res === "aprovado" ? "verified" : "cancel");
  sv(tR, "Lê o resultado na loja", { icone: res === "aprovado" ? "verified" : "cancel", tom: res === "aprovado" ? "ok" : "atencao", texto: `Até ${2 + rapido} min depois que o aluno termina.` });
  crm(tR, er?.servico, { tom: res === "aprovado" ? "ok" : "atencao", titulo: er?.titulo ?? res });
  msg(tR, res, er);
  if (op.forma === "redacao" && Number(ac.redacaoRecheckDias) > 0) {
    const t = tR + Number(ac.redacaoRecheckDias) * 1440;
    marco(t, "Fim da reconsulta", "history");
    sv(t, `Deixa de reconsultar (${ac.redacaoRecheckDias} dias)`, { icone: "history", texto: "A Redação é corrigida por pessoa e a nota pode mudar; até aqui, se mudar, o card recebe o novo resultado." });
  }
  return fim();
}

export function tomDoMomento(m: Momento): "erro" | "atencao" | "ok" | "" {
  if (m.faixas.aluno.some((e) => e.falta && e.tom === "erro")) return "erro";
  if ([...m.faixas.servico, ...m.faixas.crm].some((e) => e.tom === "erro")) return "erro";
  if (m.faixas.aluno.some((e) => e.falta)) return "atencao";
  if (m.faixas.aluno.some((e) => e.recebe)) return "ok";
  return "";
}

/** Resumo do que o aluno recebe até o instante `tVis` (Infinity = tudo). */
export function veredito(momentos: Momento[], tVis: number) {
  const doAluno = momentos.filter((m) => m.t <= tVis).flatMap((m) => m.faixas.aluno);
  return {
    recebe: doAluno.filter((e) => e.recebe).length,
    incertos: doAluno.filter((e) => e.incerto).length,
    faltas: doAluno.filter((e) => e.falta).map((e) => e.nome ?? ""),
    fim: momentos.length ? momentos[momentos.length - 1].t : 0,
  };
}
