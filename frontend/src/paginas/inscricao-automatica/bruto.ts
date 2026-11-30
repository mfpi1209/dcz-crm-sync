import { navegador, SEM_PERMISSAO } from "../../api";

/** Resposta do proxy com o corpo JSON espalhado (como a tela atual): `ok`, `http` e o que o serviço devolveu. */
export type Bruto<T = Record<string, unknown>> = { ok: boolean; http: number } & T;

/**
 * Chamada ao proxy que NÃO lança em 4xx/5xx: a Nova inscrição precisa do corpo de 422 (`erros` por campo),
 * 412 (IA sem chave) e 404. Falha de rede vira `{ ok: false, http: 0, erro }`.
 * Em 401 manda para o login, como `api()`.
 */
export async function chamarBruto<T = Record<string, unknown>>(
  rota: string,
  opcoes: { method?: string; corpo?: unknown } = {},
): Promise<Bruto<T & { erro?: string; error?: string; motivo?: string; problemas?: string[] }>> {
  const method = opcoes.method ?? "GET";
  const init: RequestInit = { method, credentials: "same-origin", headers: { Accept: "application/json" } };
  if (method !== "GET") {
    init.headers = { Accept: "application/json", "Content-Type": "application/json" };
    init.body = JSON.stringify(opcoes.corpo ?? {});
  }
  let r: Response;
  try {
    r = await fetch(`/api/inscricao-auto/${rota}`, init);
  } catch (e) {
    return { ok: false, http: 0, erro: `Sem resposta do painel: ${(e as Error).message}` } as never;
  }
  if (r.status === 401) navegador.irPara("/login");
  let j: Record<string, unknown> = {};
  try {
    const bruto = await r.json();
    j = bruto && typeof bruto === "object" && !Array.isArray(bruto) ? bruto : { dados: bruto };
  } catch {
    /* sem corpo */
  }
  if (r.status === 403 && !j.erro && !j.error) j.erro = SEM_PERMISSAO;
  return { ok: r.ok, http: r.status, ...j } as never;
}

export function erroDe(r: { http: number; erro?: string; error?: string; motivo?: string; problemas?: string[] }): string {
  if (r.problemas?.length) return `Não salvei: ${r.problemas.join("; ")}.`;
  return r.erro || r.error || r.motivo || `Erro HTTP ${r.http}`;
}
