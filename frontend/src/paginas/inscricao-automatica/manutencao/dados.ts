import { useQuery } from "@tanstack/react-query";
import { chamar } from "../api";
import { RAIZ } from "../chaves";

export const PAPEL_ADMIN = "inscricao_automatica_admin";
export const RAIZ_MANUTENCAO = "/inscricao_automatica/manutencao";

export interface Problema {
  id: string;
  criadoEm: string;
  nome: string;
  curso?: string;
  polo?: string;
  modo: string;
  motor?: string;
  status?: string;
  erro?: string;
  diagnosticos?: unknown[];
}
export interface DiagnosticoResumo {
  id: string;
  email?: string;
  jobId?: string;
  status: string;
  resumo?: string;
}
export interface Manutencao {
  ok: boolean;
  ia?: { credencial?: boolean; chave?: string; modelo?: string };
  problemas?: Problema[];
  diagnosticos?: DiagnosticoResumo[];
}

/** Resposta de `manutencao` (problemas, diagnósticos e estado da IA), compartilhada pelas sub-abas. */
export function useManutencao() {
  return useQuery({
    queryKey: [RAIZ, "manutencao", "geral"],
    queryFn: () => chamar<Manutencao>("manutencao"),
    refetchInterval: 15_000,
  });
}
