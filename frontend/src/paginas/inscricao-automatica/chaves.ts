/** Chaves das consultas do módulo. Tudo começa por RAIZ: o botão Atualizar invalida por ela. */
export const RAIZ = "inscricao-automatica";

export const chaves = {
  raiz: [RAIZ] as const,
  automacao: [RAIZ, "automacao"] as const,
  saude: [RAIZ, "saude"] as const,
  config: [RAIZ, "config"] as const,
  acompanhamento: [RAIZ, "acompanhamento"] as const,
  ultimas: [RAIZ, "fila", "ultimas"] as const,
  fila: (status: string) => [RAIZ, "fila", "lista", status] as const,
  filaRaiz: [RAIZ, "fila"] as const,
  retorno: [RAIZ, "retorno"] as const,
};
