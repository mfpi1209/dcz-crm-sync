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

/** [tom, rótulo, detalhe] ou null quando não há o que mostrar. */
export function resultadoProva(j: Job, acomp: Acompanhamento): [Tom, string, string] | null {
  if (j.status !== "sucesso" || j.modo === "ensaio") return null;
  const forma = j.resumo?.forma ?? "";
  const a = acomp.porJob[j.id];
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
