import { RAIZ } from "../chaves";

/** Chaves dos Relatórios (sob a raiz do módulo: o botão Atualizar invalida tudo). */
export const chavesRelatorios = {
  painel: (filtros: unknown) => [RAIZ, "relatorios", "painel", filtros] as const,
  afiliados: (de: string, ate: string) => [RAIZ, "relatorios", "afiliados", de, ate] as const,
  relatorio: (qs: string) => [RAIZ, "relatorios", "siaa", "linhas", qs] as const,
  conferencia: [RAIZ, "relatorios", "siaa", "conferencia"] as const,
};
