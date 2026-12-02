import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../api";

/**
 * Logs / Relatórios (página `logs`). Mesma API e mesmos textos da tela antiga
 * (templates/partials/_logs.html + loadLogFiles/viewLogFile em static/js/config.js).
 * Os dois cartões de cima são fixos também na tela antiga.
 */

export interface ArquivoLog {
  name: string;
  dir: string;
  path: string;
  size: number;
  modified: string;
}

export interface VisaoLog {
  name: string;
  total_lines: number;
  showing: number;
  lines: string[];
}

const LINHAS = [
  { valor: "100", rotulo: "100 linhas" },
  { valor: "200", rotulo: "200 linhas" },
  { valor: "500", rotulo: "500 linhas" },
  { valor: "1000", rotulo: "1000 linhas" },
  { valor: "0", rotulo: "Todas" },
];

function tamanho(bytes: number): string {
  return bytes > 1048576 ? `${(bytes / 1048576).toFixed(1)} MB` : `${(bytes / 1024).toFixed(0)} KB`;
}

/** Mantém as barras do caminho (pasta/arquivo) e protege o resto. */
function caminho(path: string): string {
  return path.split("/").map(encodeURIComponent).join("/");
}

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha ao carregar";
}

export function Logs() {
  const [arquivo, setArquivo] = useState<string | null>(null);
  const [linhas, setLinhas] = useState("200");

  const lista = useQuery({ queryKey: ["logs", "arquivos"], queryFn: () => api<{ files?: ArquivoLog[] }>("/api/logs") });
  const visao = useQuery({
    queryKey: ["logs", "ver", arquivo, linhas],
    queryFn: () => api<VisaoLog>(`/api/logs/view/${caminho(arquivo ?? "")}?tail=${encodeURIComponent(linhas)}`),
    enabled: arquivo !== null,
  });

  // Abre no fim do arquivo, como a tela antiga.
  const painel = useRef<HTMLPreElement>(null);
  useEffect(() => {
    if (visao.data && painel.current) painel.current.scrollTop = painel.current.scrollHeight;
  }, [visao.data]);

  const arquivos = lista.data?.files ?? [];
  const titulo = !arquivo
    ? "Selecione um arquivo"
    : visao.data
      ? `${visao.data.name} (${visao.data.showing}/${visao.data.total_lines} linhas)`
      : arquivo;

  let conteudo = "Clique em um arquivo para visualizar.";
  if (arquivo) {
    if (visao.isPending) conteudo = "Carregando...";
    else if (visao.isError) conteudo = `Erro: ${textoErro(visao.error)}`;
    else if (visao.data) conteudo = visao.data.lines.join("\n");
  }

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>Visualize e baixe logs de execução e relatórios.</p>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-5">
        <section className="cartao p-5 lg:col-span-2" aria-label="Estado da sincronização">
          <div className="flex items-center justify-between mb-4">
            <h2 className="text-sm">Estado da Sincronização</h2>
            <span className="inline-flex text-[11px] font-semibold px-2.5 py-0.5 rounded-full border bg-emerald-500/15 text-emerald-700 dark:text-emerald-300 border-emerald-500/40">
              Ativo
            </span>
          </div>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Consulte os logs de sincronização abaixo.</p>
        </section>
        <section className="cartao p-5" aria-label="Últimos negócios">
          <h2 className="text-sm mb-4">Últimos Negócios</h2>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>—</p>
        </section>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-5">
        <section className="cartao p-4" aria-label="Arquivos">
          <div className="flex items-center justify-between mb-3">
            <h2 className="text-sm">Arquivos</h2>
            <button type="button" className="controle" disabled={lista.isFetching} onClick={() => lista.refetch()}>
              Atualizar
            </button>
          </div>
          <div className="flex flex-col gap-1 max-h-[70vh] overflow-y-auto text-sm">
            {lista.isPending && <p style={{ color: "var(--text-muted)" }}>Carregando...</p>}
            {lista.isError && (
              <p role="alert" style={{ color: "var(--negativo)" }}>
                Não foi possível carregar: {textoErro(lista.error)}
              </p>
            )}
            {lista.data && arquivos.length === 0 && (
              <p className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhum arquivo encontrado.</p>
            )}
            {arquivos.map((f) => (
              <button
                key={f.path}
                type="button"
                aria-pressed={arquivo === f.path}
                onClick={() => setArquivo(f.path)}
                className="cartao-agente text-left px-3 py-2"
              >
                <div className="font-medium text-xs truncate">{f.name}</div>
                <div className="text-[10px]" style={{ color: "var(--text-muted)" }}>
                  {f.dir} · {tamanho(f.size)} · {f.modified || "—"}
                </div>
              </button>
            ))}
          </div>
        </section>

        <section className="cartao overflow-hidden lg:col-span-2" aria-label="Visualizador">
          <div className="flex flex-wrap items-center justify-between gap-2 px-4 py-3" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
            <span className="text-xs font-semibold" style={{ color: "var(--text-muted)" }}>{titulo}</span>
            <div className="flex gap-2 items-center">
              <select
                aria-label="Linhas"
                className="controle"
                value={linhas}
                onChange={(e) => setLinhas(e.target.value)}
              >
                {LINHAS.map((l) => (
                  <option key={l.valor} value={l.valor}>{l.rotulo}</option>
                ))}
              </select>
              {arquivo && (
                <a
                  className="controle"
                  href={`/api/logs/download/${caminho(arquivo)}`}
                  target="_blank"
                  rel="noreferrer"
                >
                  <span className="material-symbols-outlined text-[18px]" aria-hidden>download</span>
                  Baixar
                </a>
              )}
            </div>
          </div>
          <pre
            ref={painel}
            aria-label="Conteúdo do arquivo"
            className="p-4 h-[65vh] overflow-auto text-xs whitespace-pre-wrap font-mono"
            style={{ color: "var(--text-secondary)" }}
          >
            {conteudo}
          </pre>
        </section>
      </div>
    </div>
  );
}
