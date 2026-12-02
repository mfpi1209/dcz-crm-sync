import { createContext, useContext } from "react";
import type { Obj } from "./rascunho";

export interface Etapa { id: string; nome: string; funil?: string }
export interface AutomacaoCrm { id: string; nome: string; ativa?: boolean }

export interface CtxConfig {
  cfg: Obj;
  original: Obj;
  segredos: Record<string, boolean>;
  fases: Etapa[];
  /** `null` = lista do CRM Bwipo indisponível (o campo volta a pedir o id). */
  automacoes: AutomacaoCrm[] | null;
  editavel: boolean;
  mudar: (caminho: string, valor: unknown) => void;
}

export const CtxCfg = createContext<CtxConfig | null>(null);

export function useCfg(): CtxConfig {
  const c = useContext(CtxCfg);
  if (!c) throw new Error("useCfg fora de Automacao");
  return c;
}
