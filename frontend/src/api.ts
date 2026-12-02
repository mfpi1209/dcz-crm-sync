/**
 * Cliente das APIs do Flask (mesmo endereço, cookie de sessão enviado sozinho).
 *
 * - 401: a sessão caiu. Vai para o login do painel e volta para esta tela depois.
 * - 403: sem permissão. `permissoes.exige_pagina` responde {"error": "..."}.
 * - Outros erros: ErroApi com a mensagem do servidor, quando houver.
 */

export class ErroApi extends Error {
  constructor(
    public readonly status: number,
    mensagem: string,
  ) {
    super(mensagem);
    this.name = "ErroApi";
  }
}

export const SEM_PERMISSAO = "Você não tem permissão para esta tela.";

/** Troca de página do navegador; separada para os testes. */
export const navegador = {
  irPara(url: string) {
    window.location.assign(url);
  },
};

/** Códigos de recusa do serviço de inscrição que têm texto próprio (a tela mostra este, não o do servidor). */
export const TEXTO_POR_CODIGO: Record<string, string> = {
  SEM_PEDIDO: "Esta inscrição não tem pedido da loja para marcar como não vinculado.",
  SEM_PAYLOAD: "Não há dados guardados desta inscrição para reescrever na loja.",
};

async function mensagemDoErro(r: Response): Promise<string> {
  try {
    const corpo = await r.json();
    return (corpo?.code && TEXTO_POR_CODIGO[corpo.code]) || corpo?.error || corpo?.erro || corpo?.message || `Erro ${r.status}`;
  } catch {
    return `Erro ${r.status}`;
  }
}

export async function api<T>(caminho: string, init?: RequestInit): Promise<T> {
  const r = await apiResposta(caminho, init);
  return (await r.json()) as T;
}

/**
 * Mesmas regras do `api()` (401, 403, erro com a mensagem do servidor), mas devolve a Response
 * de um pedido bem-sucedido: para quem precisa do status (200 × 201) ou de um arquivo
 * (blob + Content-Disposition).
 */
export async function apiResposta(caminho: string, init?: RequestInit): Promise<Response> {
  const r = await fetch(caminho, {
    ...init,
    credentials: "same-origin",
    headers: { Accept: "application/json", ...((init?.headers as Record<string, string>) || {}) },
  });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new ErroApi(401, "Sessão expirada. Entre de novo.");
  }
  if (r.status === 403) {
    throw new ErroApi(403, SEM_PERMISSAO);
  }
  if (!r.ok) {
    throw new ErroApi(r.status, await mensagemDoErro(r));
  }
  return r;
}

/**
 * Regra opcional de novas tentativas (401/403 não melhoram tentando de novo). O main.tsx usa
 * `retry: false` global (como o painel antigo); uma tela que queira repetir pode usar esta regra.
 */
export function tentarDeNovo(tentativas: number, erro: unknown): boolean {
  return !(erro instanceof ErroApi && (erro.status === 401 || erro.status === 403)) && tentativas < 2;
}
