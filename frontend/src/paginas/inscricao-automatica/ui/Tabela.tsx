import type { ReactNode } from "react";

export interface Coluna {
  chave: string;
  titulo: ReactNode;
  /** Texto para leitores de tela quando o título é só um ícone ou vazio. */
  rotuloSr?: string;
  /** Coluna fixa à direita (ações). */
  fixa?: boolean;
  numerica?: boolean;
}

/** Tabela do módulo: rola na horizontal e deixa a coluna de ações fixa à direita. */
export function Tabela({
  legenda,
  colunas,
  vazio,
  carregando,
  erro,
  children,
}: {
  legenda: string;
  colunas: Coluna[];
  vazio: string;
  carregando?: boolean;
  erro?: string | null;
  /** Linhas (<tr>); sem filhos aparece a mensagem de vazio. */
  children: ReactNode[] | ReactNode;
}) {
  const linhas = Array.isArray(children) ? children : children ? [children] : [];
  const aviso = erro ?? (carregando ? "Carregando…" : linhas.length === 0 ? vazio : null);
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao">
        <caption className="sr-only">{legenda}</caption>
        <thead>
          <tr>
            {colunas.map((c) => (
              <th
                key={c.chave}
                scope="col"
                className={`text-left whitespace-nowrap ${c.fixa ? "sticky right-0" : ""}`}
                style={c.fixa ? { background: "var(--bg-card)" } : undefined}
              >
                {c.rotuloSr ? <span className="sr-only">{c.rotuloSr}</span> : c.titulo}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {aviso ? (
            <tr>
              <td
                colSpan={colunas.length}
                className="py-8 text-center"
                style={{ color: erro ? "var(--insa-err)" : "var(--text-muted)" }}
              >
                <span className="insa-vazio">
                  <span className="material-symbols-outlined" aria-hidden>
                    {erro ? "error" : carregando ? "progress_activity" : "inbox"}
                  </span>
                  <span>{aviso}</span>
                </span>
              </td>
            </tr>
          ) : (
            linhas
          )}
        </tbody>
      </table>
    </div>
  );
}

/** Texto pequeno embaixo do valor da célula. */
export function Sub({ children }: { children: ReactNode }) {
  return (
    <small className="block text-[0.7rem]" style={{ color: "var(--text-muted)" }}>
      {children}
    </small>
  );
}
