import { api } from "../../api";

/** Todas as chamadas da tela passam pelo proxy do Flask (routes/inscricao_auto.py), que confere a permissão. */
const BASE = "/api/inscricao-auto/";

export function chamar<T>(rota: string, init?: RequestInit): Promise<T> {
  return api<T>(BASE + rota, init);
}

/** Resposta de `orq/automacao` (a chave geral da automação e o disjuntor). */
export interface Automacao {
  ok: boolean;
  automacao: {
    ligada: boolean;
    desde?: string | null;
    motivo?: string | null;
    por?: string | null;
    falhasSeguidas?: number;
    janela?: Record<string, unknown> | null;
    politica?: { falhasSeguidas?: number } & Record<string, unknown>;
  };
}

/** Resposta de `orq/health`. */
export interface Saude {
  ok: boolean;
  modo: "real" | "ensaio";
  simulacao: boolean;
}
