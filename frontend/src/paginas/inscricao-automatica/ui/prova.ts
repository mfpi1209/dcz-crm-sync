import { useQuery } from "@tanstack/react-query";
import { chamar } from "../api";
import { chaves } from "../chaves";
import type { ItemAcompanhamento, Job, RespostaAcompanhamento } from "../tipos";
import type { Tom } from "../Selo";

const SEM_PROVA = /ENEM|Segunda|Transfer|Pós|R2|Forma[cç][aã]o Pedag/i;

export interface Acompanhamento {
  porJob: Record<string, ItemAcompanhamento>;
  ok: boolean;
}

/** Resultado da prova por inscrição (`orq/acompanhamento`), relido a cada 60 s. */
export function useAcompanhamento(): Acompanhamento {
  const q = useQuery({
    queryKey: chaves.acompanhamento,
    queryFn: () => chamar<RespostaAcompanhamento>("orq/acompanhamento"),
    refetchInterval: 60_000,
    staleTime: 60_000,
  });
  const lista = q.data?.ok && q.data.acompanhamento ? (q.data.acompanhamento.lista ?? []) : null;
  return { ok: !!lista, porJob: lista ? Object.fromEntries(lista.map((x) => [x.id, x])) : {} };
}

/** " · nova consulta às 14:00" (Transferência e Segunda Graduação, consultadas em horários fixos). */
function proxima(a: ItemAcompanhamento): string {
  if (!a.proximaConsulta) return "";
  const d = new Date(a.proximaConsulta);
  if (Number.isNaN(d.getTime())) return "";
  return ` · nova consulta às ${d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit", timeZone: "America/Sao_Paulo" })}`;
}

/**
 * Inscrição sem prova (ENEM, Segunda Graduação, Transferência, Pós): o status da loja (statusGraduacao), com os
 * mesmos nomes que o aluno vê em "Minhas inscrições" (tabela da loja, app my-account-custom), detalhados pela forma.
 */
export function resultadoSemProva(forma: string, a: ItemAcompanhamento): [Tom, string, string] {
  const enem = /ENEM/i.test(forma);
  const semNota = /sem nota/i.test(forma);
  const docs = /Segunda|Transfer/i.test(forma);
  const pos = /P[oó]s|MBA/i.test(forma);
  const s = a.status;
  if ((s === null || s === undefined) && !a.consultadoEm) return ["neutro", "Sem prova", "consultando a loja"];
  switch (s) {
    case null:
    case undefined:
      return ["ativo", "Pré-inscrito", pos ? "aguardando pagamento" : "a loja ainda não processou"];
    case 0:
      if (enem && semNota) return ["ativo", "Aguardando nota do ENEM", "inscrito"];
      if (enem) return ["atencao", "Inscrito", "nota do ENEM ainda não aplicada"];
      if (docs) return ["ativo", "Inscrito", `análise de documentos${proxima(a)}`];
      return ["ativo", "Inscrito", "aguardando processo seletivo"];
    case 1:
      return ["ok", "Aprovado", enem ? "pela nota do ENEM · realizar matrícula" : docs ? "documentos aprovados · realizar matrícula" : "realizar matrícula"];
    case 2:
      return docs ? ["erro", "Não aprovado", "análise de documentos"] : ["erro", "Reprovado", "nova inscrição"];
    case 3:
      return ["atencao", "Desistente", "ausente"];
    case 4:
      return ["atencao", "Lista de espera", ""];
    case 5:
      return ["ok", "Matriculado", "matrícula finalizada"];
    case 6:
      return ["erro", "Não classificado", "prazo de matrícula encerrado"];
    case 7:
      return ["ok", "Convocado", "realizar matrícula"];
    case 8:
      return ["erro", "Não classificado", "curso extinto"];
    case 9:
      return ["neutro", "Transferido", "para o vestibular Atua"];
    case 10:
      return ["ok", "Aprovado", "iniciar matrícula"];
    case 11:
      return ["atencao", "Ausente", "nova inscrição"];
    default:
      return ["neutro", `Código ${s} na loja`, ""];
  }
}

/** [tom, rótulo, detalhe] ou null quando não há o que mostrar. */
export function resultadoProva(j: Job, acomp: Acompanhamento): [Tom, string, string] | null {
  if (j.status !== "sucesso" || j.modo === "ensaio") return null;
  const forma = j.resumo?.forma ?? "";
  const a = acomp.porJob[j.id];
  if (a?.semProva) return resultadoSemProva(forma, a);
  if (a) {
    if (a.regresso) return ["neutro", "Regresso", "sem prova"];
    // a loja pode pular direto para "matriculado" (5) ou mostrar outro estado final: vale o nome da loja
    if (a.matriculado || a.status === 5) return resultadoSemProva(forma, { ...a, status: 5 });
    if (a.status != null && ![0, 1, 2, 4].includes(a.status)) return resultadoSemProva(forma, a);
    if (a.resultado === "aprovado") return ["ok", "Aprovado", ""];
    if (a.resultado === "reprovado") return ["erro", "Reprovado", ""];
    if (a.resultado) return ["neutro", String(a.resultado), ""];
    if (a.abriu && a.abriuSemTerminar) return ["atencao", "Abriu e não concluiu", "atendente avisado"];
    if (a.abriu) return ["ativo", "Abriu a prova", "aguardando nota"];
    if (a.naoAbriu) return ["atencao", "Não abriu", "lembrete enviado"];
    return ["neutro", "Prova liberada", "ainda não abriu"];
  }
  if (SEM_PROVA.test(forma)) return ["neutro", "Sem prova", ""];
  return acomp.ok ? ["neutro", "—", "fora do acompanhamento"] : null;
}

/** "aviso ao atendente 1/2 em 03/12" (follow-ups ligados); null sem próximo aviso. */
export function textoFollowup(s: ItemAcompanhamento["situacao"]): string | null {
  const p = s?.proximo;
  if (!p) return null;
  const d = new Date(p.em);
  if (Number.isNaN(d.getTime())) return null;
  const dia = d.toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", timeZone: "America/Sao_Paulo" });
  return `${p.quem === "aluno" ? "mensagem ao aluno" : "aviso ao atendente"} ${p.passo}/${p.total} em ${dia}`;
}

/** Grupos do filtro "Resultado" da Fila, a partir do rótulo que a coluna Resultado mostra. */
export const GRUPOS_RESULTADO = [
  { valor: "aguardando_prova", nome: "Aguardando prova", rotulos: ["Prova liberada", "Abriu a prova", "Abriu e não concluiu"] },
  { valor: "nao_abriu", nome: "Não abriu a prova", rotulos: ["Não abriu"] },
  { valor: "aguardando_resultado", nome: "Aguardando resultado (sem prova)", rotulos: ["Pré-inscrito", "Inscrito", "Aguardando nota do ENEM", "Lista de espera"] },
  { valor: "aprovado", nome: "Aprovado", rotulos: ["Aprovado", "Convocado"] },
  { valor: "reprovado", nome: "Reprovado / não aprovado", rotulos: ["Reprovado", "Não aprovado", "Não classificado"] },
  { valor: "desistente", nome: "Desistente / ausente", rotulos: ["Desistente", "Ausente"] },
  { valor: "matriculado", nome: "Matriculado", rotulos: ["Matriculado"] },
] as const;

/** Grupo do resultado da inscrição para o filtro; "" quando não há resultado (não inscrita, ensaio, fora do acompanhamento). */
export function grupoDoResultado(j: Job, acomp: Acompanhamento): string {
  const r = resultadoProva(j, acomp);
  if (!r) return "";
  return GRUPOS_RESULTADO.find((g) => (g.rotulos as readonly string[]).includes(r[1]))?.valor ?? "";
}
