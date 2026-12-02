/**
 * Espera entre as consultas do acompanhamento da subida da Pós (2 s, como a antiga).
 * Separada num objeto para os testes trocarem por uma espera imediata.
 */
export const relogio = {
  esperar(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise((ok) => {
      if (signal?.aborted) return ok();
      const fim = () => {
        clearTimeout(t);
        signal?.removeEventListener("abort", fim);
        ok();
      };
      const t = setTimeout(fim, ms);
      signal?.addEventListener("abort", fim, { once: true });
    });
  },
};
