import { chamar } from "../api";

interface Falha { ok?: boolean; erro?: string; error?: string; motivo?: string }

/** POST com corpo JSON; trata `ok: false` (mesmo com status 200) como erro, como a tela atual. */
export async function postar<T extends object = Record<string, never>>(
  rota: string,
  corpo: unknown = {},
): Promise<T> {
  const r = await chamar<T & Falha>(rota, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(corpo),
  });
  if (r && r.ok === false) throw new Error(r.erro || r.error || r.motivo || "Erro desconhecido");
  return r;
}
