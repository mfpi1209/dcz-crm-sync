/**
 * Resposta dos webhooks do n8n (04/12/2026).
 *
 * Quando a consulta não acha nada, o n8n responde 200 com o corpo em branco, em vez de `[]`.
 * As telas tratavam isso como erro ("Erro ao carregar", "não retornou JSON válido").
 * Corpo em branco = sem dados: devolve `vazio`. Texto que não é JSON continua sendo erro.
 */
export async function jsonDoN8n<T>(r: Response, vazio: T): Promise<T> {
  const texto = await r.text();
  if (!texto.trim()) return vazio;
  try {
    return JSON.parse(texto) as T;
  } catch {
    throw new Error(`O webhook respondeu, mas não retornou JSON válido.\n\nResposta recebida:\n${texto.slice(0, 500)}`);
  }
}
