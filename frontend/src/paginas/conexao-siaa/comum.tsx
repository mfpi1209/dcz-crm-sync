import { type ReactNode, useId } from "react";
import { apiResposta, ErroApi } from "../../api";
import { type MapaSelo, seloDe, type Tom } from "./formato";

export const API = "/api/conexao-siaa";

export function Selo({ tom, children }: { tom: Tom; children: ReactNode }) {
  return (
    <span className="selo" data-tom={tom} data-selo>
      {children}
    </span>
  );
}

export function SeloMapa({ mapa, valor, vazio }: { mapa: MapaSelo; valor: string | null | undefined; vazio?: string }) {
  const [texto, tom] = seloDe(mapa, valor, vazio);
  return <Selo tom={tom}>{texto}</Selo>;
}

/** Cartão com título; vira uma região acessível com o nome do título. */
export function Cartao({
  titulo,
  icone,
  direita,
  children,
  className = "",
}: {
  titulo: string;
  icone: string;
  direita?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  const id = useId();
  return (
    <section className={`cartao p-5 min-w-0 ${className}`} aria-labelledby={id}>
      <div className="flex items-center justify-between gap-3 flex-wrap mb-3">
        <h2 id={id} className="text-[15px] flex items-center gap-2">
          <span className="material-symbols-outlined" style={{ color: "var(--primary)" }} aria-hidden>
            {icone}
          </span>
          {titulo}
        </h2>
        {direita}
      </div>
      {children}
    </section>
  );
}

/** Lista de pares rótulo → valor. */
export function Kv({ linhas, larguraRotulo = 170 }: { linhas: [string, ReactNode][]; larguraRotulo?: number }) {
  return (
    <dl className="grid gap-x-3 gap-y-2 text-[13px] m-0" style={{ gridTemplateColumns: `${larguraRotulo}px minmax(0, 1fr)` }}>
      {linhas.map(([r, v]) => (
        <div key={r} className="contents">
          <dt style={{ color: "var(--text-muted)" }}>{r}</dt>
          <dd className="m-0 break-words">{v}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Caixa({ tom, children, papel }: { tom: Tom; children: ReactNode; papel?: "alert" | "status" }) {
  return (
    <div className="caixa-aviso" data-tom={tom} role={papel}>
      {children}
    </div>
  );
}

export function Fraco({ children }: { children: ReactNode }) {
  return (
    <span className="text-xs" style={{ color: "var(--text-muted)" }}>
      {children}
    </span>
  );
}

export function Dica({ children, className = "" }: { children: ReactNode; className?: string }) {
  return (
    <div className={`text-xs ${className}`} style={{ color: "var(--text-muted)" }}>
      {children}
    </div>
  );
}

export function Mono({ children }: { children: ReactNode }) {
  return <span className="font-mono text-xs">{children}</span>;
}

/** Linha única da tabela para carregando, vazio e erro. */
export function LinhaAviso({ colunas, texto, erro = false }: { colunas: number; texto: string; erro?: boolean }) {
  return (
    <tr>
      <td colSpan={colunas} className="py-7 text-center" style={{ color: erro ? "var(--danger)" : "var(--text-muted)" }}>
        {texto}
      </td>
    </tr>
  );
}

export const RESPOSTA_INESPERADA = "Resposta inesperada do painel.";
export const SEM_CONEXAO = "Sem conexão com o painel.";

/** Erro sem JSON: o `api()` devolve "Erro NNN" (o servidor desta tela sempre manda `error` no JSON). */
function semJson(e: ErroApi) {
  return /^Erro \d+$/.test(e.message);
}

/**
 * Mensagem de um erro, como o `csFetch` da antiga: a do servidor; resposta sem JSON (erro, ou 200
 * com corpo que não é JSON) → "Resposta inesperada do painel."; sem resposta → "Sem conexão com o painel.".
 */
export function mensagem(e: unknown, padrao: string): string {
  if (e instanceof ErroApi) return semJson(e) ? RESPOSTA_INESPERADA : e.message || padrao;
  if (e instanceof SyntaxError) return RESPOSTA_INESPERADA;
  return SEM_CONEXAO;
}

export interface RespostaEscrita {
  /** 0 = sem resposta (rede). */
  status: number;
  /** Corpo da resposta de sucesso. */
  dados: Record<string, unknown> | null;
  /** Em erro: o `error` do servidor (em 409 é o código, ex.: "execucao_ativa"). */
  erro: string | null;
}

/**
 * Escrita (PUT/POST) com o mesmo tratamento do `api()` (401 → login, 403 → sem permissão),
 * devolvendo o status, como o `csFetch` da antiga: a tela precisa distinguir 200 × 201 e 409.
 */
export async function escrever(method: "PUT" | "POST", caminho: string, corpo: unknown): Promise<RespostaEscrita> {
  try {
    const r = await apiResposta(API + caminho, {
      method,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(corpo),
    });
    try {
      return { status: r.status, dados: (await r.json()) as Record<string, unknown>, erro: null };
    } catch {
      return { status: r.status, dados: null, erro: RESPOSTA_INESPERADA };
    }
  } catch (e) {
    if (e instanceof ErroApi) return { status: e.status, dados: null, erro: semJson(e) ? RESPOSTA_INESPERADA : e.message };
    return { status: 0, dados: null, erro: SEM_CONEXAO };
  }
}
