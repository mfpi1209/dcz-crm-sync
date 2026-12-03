import { useCallback, useEffect, useRef, useState } from "react";
import { type AnexoPublico, baixar, ErroIA, extensao } from "./cliente";

/**
 * Anexos do chat (02/12/2026): chips da barra da pergunta, miniatura autenticada e anexos da
 * mensagem enviada. Os bytes vêm do serviço com o token (`baixar`), viram URL local e a URL é
 * liberada ao sair da tela.
 */

export function tamanhoLegivel(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${Math.round(bytes / 1024)} KB`;
  return `${(bytes / 1048576).toLocaleString("pt-BR", { maximumFractionDigits: 1 })} MB`;
}

function iconeDoArquivo(nome: string): string {
  const ext = extensao(nome);
  if (ext === ".xlsx" || ext === ".csv") return "table_chart";
  if (ext === ".pdf") return "picture_as_pdf";
  if (ext === ".pptx") return "slideshow";
  if (ext === ".json") return "data_object";
  return "description";
}

/** Anexo na barra da pergunta, antes de a mensagem sair. */
export interface ChipAnexo {
  chave: string;
  nome: string;
  tamanho: number;
  tipo: "imagem" | "arquivo";
  estado: "enviando" | "pronto" | "erro";
  /** id do serviço, quando pronto. */
  id?: string;
  erro?: string;
  /** URL local do próprio arquivo (só imagem), sem rede. */
  previa?: string;
  /** Planilha grande: preparo da análise (o envio da pergunta não espera por ele). */
  analise?: "pendente" | "preparando" | "pronta" | "erro";
  linhas?: number | null;
  erroAnalise?: string | null;
  /** A tela parou de consultar o preparo (2 min, falhas seguidas ou 404/410) sem ele terminar. */
  demorando?: boolean;
}

function textoAnalise(c: ChipAnexo): string | null {
  if (c.demorando && c.analise !== "pronta" && c.analise !== "erro") {
    return "A preparação está demorando; você pode enviar a pergunta e o assistente aguarda.";
  }
  if (c.analise === "pendente" || c.analise === "preparando") return "Preparando a planilha…";
  if (c.analise === "pronta") return c.linhas != null ? `Pronta para análise (${c.linhas.toLocaleString("pt-BR")} linhas)` : "Pronta para análise";
  return null;
}

export function ChipsDaPergunta({ chips, aoRemover }: { chips: ChipAnexo[]; aoRemover: (chave: string) => void }) {
  if (!chips.length) return null;
  return (
    <ul className="flex flex-wrap gap-2 px-1 pt-1" aria-label="Anexos da pergunta">
      {chips.map((c) => {
        const erro = c.estado === "erro";
        return (
          <li
            key={c.chave}
            className="flex items-center gap-2 rounded-xl border px-2 py-1 max-w-full"
            style={{ borderColor: erro ? "var(--negativo)" : "var(--border)", background: "var(--bg-elevated)" }}
            aria-busy={c.estado === "enviando"}
          >
            {c.tipo === "imagem" && c.previa ? (
              <img src={c.previa} alt={c.nome} className="w-9 h-9 rounded-md object-cover flex-none" />
            ) : (
              <span className="material-symbols-outlined text-[20px] flex-none" aria-hidden style={{ color: "var(--text-secondary)" }}>
                {c.tipo === "imagem" ? "image" : iconeDoArquivo(c.nome)}
              </span>
            )}
            <span className="min-w-0 flex flex-col">
              <span className="truncate max-w-[14rem] text-xs font-medium" style={{ color: "var(--text-primary)" }}>{c.nome}</span>
              {erro ? (
                <span role="alert" className="text-[11px] max-w-[16rem]" style={{ color: "var(--negativo)" }}>{c.erro}</span>
              ) : c.analise === "erro" ? (
                <span role="alert" className="text-[11px] max-w-[16rem]" style={{ color: "var(--negativo)" }}>
                  {c.erroAnalise || "Não foi possível preparar a planilha."}
                </span>
              ) : (
                <span className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                  {c.estado === "enviando" ? "Enviando…" : (textoAnalise(c) ?? tamanhoLegivel(c.tamanho))}
                </span>
              )}
            </span>
            <button type="button" className="botao-icone !w-6 !h-6 flex-none" aria-label={`Remover anexo ${c.nome}`} onClick={() => aoRemover(c.chave)}>
              <span className="material-symbols-outlined text-[16px]" aria-hidden>close</span>
            </button>
          </li>
        );
      })}
    </ul>
  );
}

function Expirado({ a }: { a: AnexoPublico }) {
  return (
    <span className="fonte-chip opacity-80" title="O prazo de guarda venceu ou o anexo foi apagado.">
      <span className="material-symbols-outlined text-[14px]" aria-hidden>{a.tipo === "imagem" ? "hide_image" : "draft"}</span>
      {a.nome} <span className="italic">expirado</span>
    </span>
  );
}

/**
 * Imagem em tamanho maior, por cima da tela. Mostra a miniatura já carregada (recodificada até 2048 px, sem
 * EXIF); o original só vem pelo botão Baixar.
 */
function Ampliada({ src, nome, aoFechar, aoBaixar }: { src: string; nome: string; aoFechar: () => void; aoBaixar: () => void }) {
  useEffect(() => {
    const tecla = (e: KeyboardEvent) => {
      if (e.key === "Escape") aoFechar();
    };
    window.addEventListener("keydown", tecla);
    return () => window.removeEventListener("keydown", tecla);
  }, [aoFechar]);
  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label={`Imagem ${nome}`}
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      style={{ background: "rgba(0, 0, 0, 0.75)" }}
      onClick={aoFechar}
    >
      <img src={src} alt={nome} className="max-w-full max-h-full rounded-lg" onClick={(e) => e.stopPropagation()} />
      <div className="absolute top-3 right-3 flex gap-2">
        <button
          type="button"
          className="botao-icone"
          aria-label={`Baixar ${nome}`}
          title="Baixar o original"
          onClick={(e) => {
            e.stopPropagation();
            aoBaixar();
          }}
        >
          <span className="material-symbols-outlined" aria-hidden>download</span>
        </button>
        <button type="button" className="botao-icone" aria-label="Fechar imagem" autoFocus onClick={aoFechar}>
          <span className="material-symbols-outlined" aria-hidden>close</span>
        </button>
      </div>
    </div>
  );
}

function Miniatura({ a }: { a: AnexoPublico }) {
  const [src, setSrc] = useState<string | null>(null);
  const [falha, setFalha] = useState<"expirado" | "erro" | null>(null);
  const [aberta, setAberta] = useState(false);
  const montado = useRef(false);
  const baixando = useRef(false);

  useEffect(() => {
    let vivo = true;
    let url: string | null = null;
    (async () => {
      try {
        const blob = await baixar(`/api/anexos/${encodeURIComponent(a.id)}/miniatura`);
        url = URL.createObjectURL(blob);
        if (!vivo) {
          URL.revokeObjectURL(url);
          url = null;
          return;
        }
        setSrc(url);
      } catch (e) {
        if (vivo) setFalha(e instanceof ErroIA && e.status === 410 ? "expirado" : "erro");
      }
    })();
    return () => {
      vivo = false;
      if (url) URL.revokeObjectURL(url);
    };
  }, [a.id]);

  useEffect(() => {
    montado.current = true;
    return () => {
      montado.current = false;
    };
  }, []);

  const fechar = useCallback(() => setAberta(false), []);

  /**
   * Baixa o original (até 16 MB, pode ter EXIF) só por ação explícita; clique repetido durante o download é
   * ignorado. A URL do original vive só até o navegador começar a salvar.
   */
  async function baixarOriginal() {
    if (baixando.current) return;
    baixando.current = true;
    try {
      const blob = await baixar(`/api/anexos/${encodeURIComponent(a.id)}`);
      if (!montado.current) return; // saiu da tela durante o download: nem cria a URL
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = a.nome || "imagem";
      document.body.appendChild(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (e) {
      if (montado.current && e instanceof ErroIA && e.status === 410) {
        setAberta(false);
        setFalha("expirado");
      }
    } finally {
      baixando.current = false;
    }
  }

  if (falha === "expirado") return <Expirado a={a} />;
  return (
    <>
      <button
        type="button"
        className="rounded-lg overflow-hidden border flex items-center justify-center w-20 h-20"
        style={{ borderColor: "var(--border)", background: "var(--bg-elevated)" }}
        aria-label={`Abrir imagem ${a.nome}`}
        title={a.nome}
        onClick={() => {
          if (src) setAberta(true);
        }}
      >
        {src ? (
          <img src={src} alt={a.nome} className="w-full h-full object-cover" />
        ) : (
          <span className="material-symbols-outlined text-[22px]" aria-hidden style={{ color: "var(--text-muted)" }}>
            {falha ? "broken_image" : "image"}
          </span>
        )}
      </button>
      {aberta && src && <Ampliada src={src} nome={a.nome} aoFechar={fechar} aoBaixar={() => void baixarOriginal()} />}
    </>
  );
}

function Arquivo({ a }: { a: AnexoPublico }) {
  const gerado = a.origem === "gerado";
  const [falha, setFalha] = useState<"expirado" | "erro" | null>(null);
  async function baixarArquivo() {
    try {
      const url = URL.createObjectURL(await baixar(`/api/anexos/${encodeURIComponent(a.id)}`));
      const link = document.createElement("a");
      link.href = url;
      link.download = a.nome || "anexo";
      document.body.appendChild(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      setFalha(null);
    } catch (e) {
      setFalha(e instanceof ErroIA && e.status === 410 ? "expirado" : "erro");
    }
  }
  if (falha === "expirado") return <Expirado a={a} />;
  return (
    <button
      type="button"
      className="fonte-chip"
      aria-label={gerado ? `Baixar resultado ${a.nome} (${tamanhoLegivel(a.tamanho)})` : `Baixar ${a.nome} (${tamanhoLegivel(a.tamanho)})`}
      title={gerado ? a.nome : undefined}
      onClick={() => void baixarArquivo()}
    >
      <span className="material-symbols-outlined text-[14px]" aria-hidden>{iconeDoArquivo(a.nome)}</span>
      {gerado ? "Resultado (XLSX)" : a.nome} · {tamanhoLegivel(a.tamanho)}
      {falha === "erro" && <span style={{ color: "var(--negativo)" }}> (não baixou, tente de novo)</span>}
    </button>
  );
}

/**
 * Anexos de uma mensagem enviada: miniaturas (clique abre maior) e arquivos (clique baixa).
 * `aoApagar` só para quem pode apagar antes do prazo (admin, na supervisão).
 */
export function AnexosMensagem({ anexos, aoApagar }: { anexos: AnexoPublico[]; aoApagar?: (a: AnexoPublico) => void }) {
  if (!anexos.length) return null;
  const ordem = [...anexos.filter((a) => a.tipo === "imagem"), ...anexos.filter((a) => a.tipo !== "imagem")];
  return (
    <ul className="flex flex-wrap items-center gap-2" aria-label="Anexos">
      {ordem.map((a) => (
        <li key={a.id} className="inline-flex items-center gap-1">
          {a.expirado ? <Expirado a={a} /> : a.tipo === "imagem" ? <Miniatura a={a} /> : <Arquivo a={a} />}
          {aoApagar && !a.expirado && (
            <button
              type="button"
              className="botao-icone !w-7 !h-7"
              style={{ color: "var(--negativo)" }}
              aria-label={`Apagar anexo ${a.nome}`}
              onClick={() => aoApagar(a)}
            >
              <span className="material-symbols-outlined text-[16px]" aria-hidden>delete</span>
            </button>
          )}
        </li>
      ))}
    </ul>
  );
}
