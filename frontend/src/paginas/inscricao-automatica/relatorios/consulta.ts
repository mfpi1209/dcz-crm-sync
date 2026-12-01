import { ErroApi } from "../../../api";
import { chamar } from "../api";

/** Como a tela atual: resposta 200 com `ok: false` também é erro (com a mensagem do serviço). */
export async function consultar<T extends { ok?: boolean }>(rota: string): Promise<T> {
  const r = await chamar<T & { erro?: string; error?: string; motivo?: string }>(rota);
  if (r && r.ok === false) throw new Error(r.erro || r.error || r.motivo || "O serviço recusou a consulta.");
  return r;
}

export const semRota = (e: unknown): boolean => e instanceof ErroApi && e.status === 404;
