/** Chaves das consultas do módulo. Tudo começa por RAIZ: o botão Atualizar invalida por ela. */
export const RAIZ = "inscricao-automatica";

export const chaves = {
  raiz: [RAIZ] as const,
  automacao: [RAIZ, "automacao"] as const,
  saude: [RAIZ, "saude"] as const,
};
