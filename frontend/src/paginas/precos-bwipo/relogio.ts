/**
 * Espera entre as consultas do acompanhamento da subida da Pós (2 s, como a antiga).
 * Separada num objeto para os testes trocarem por uma espera imediata.
 */
export const relogio = {
  esperar(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise((ok) => {
      const t = setTimeout(ok, ms);
      signal?.addEventListener("abort", () => {
        clearTimeout(t);
        ok();
      });
    });
  },
};
