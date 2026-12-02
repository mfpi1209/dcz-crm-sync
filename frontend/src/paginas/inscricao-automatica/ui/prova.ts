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

/**
 * Inscrição sem prova: o status da loja (statusGraduacao) traduzido pela forma de ingresso.
 * 1 = aprovado (ENEM com nota já entra aprovado; Segunda Graduação e Transferência depois da análise dos documentos),
 * 5 = etapa seguinte, a matrícula; 2 = não aprovado; 4 = regresso; 0/vazio = ainda na etapa da forma.
 */
export function resultadoSemProva(forma: string, a: ItemAcompanhamento): [Tom, string, string] {
  const enem = /ENEM/i.test(forma);
  const docs = /Segunda|Transfer/i.test(forma);
  const pos = /P[oó]s|MBA/i.test(forma);
  const s = a.status;
  if (s === 1) return ["ok", "Aprovado", enem ? "pela nota do ENEM" : docs ? "análise de documentos" : ""];
  if (s === 5) return pos ? ["ok", "Na matrícula", ""] : ["ok", "Aprovado", "etapa de matrícula"];
  if (s === 2) return docs ? ["erro", "Não aprovado", "análise de documentos"] : ["erro", "Reprovado", ""];
  if (s === 4) return ["neutro", "Regresso", "sem prova"];
  if (s !== null && s !== undefined && s !== 0) return ["neutro", `Código ${s} na loja`, ""];
  if (!a.consultadoEm) return ["neutro", "Sem prova", "consultando a loja"];
  if (enem) return a.enemComNota ? ["atencao", "Nota do ENEM pendente", "a loja ainda não aprovou"] : ["ativo", "Aguardando nota do ENEM", ""];
  if (docs) return ["ativo", "Análise de documentos", "aguardando a faculdade"];
  if (pos) return ["ativo", "Aguardando pagamento", ""];
  return ["neutro", "Sem prova", ""];
}

/** [tom, rótulo, detalhe] ou null quando não há o que mostrar. */
export function resultadoProva(j: Job, acomp: Acompanhamento): [Tom, string, string] | null {
  if (j.status !== "sucesso" || j.modo === "ensaio") return null;
  const forma = j.resumo?.forma ?? "";
  const a = acomp.porJob[j.id];
  if (a?.semProva) return resultadoSemProva(forma, a);
  if (a) {
    if (a.regresso) return ["neutro", "Regresso", "sem prova"];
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
