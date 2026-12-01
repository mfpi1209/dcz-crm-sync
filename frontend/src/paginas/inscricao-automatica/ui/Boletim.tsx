import { useQuery } from "@tanstack/react-query";
import { useEffect, useId, useRef } from "react";
import { chamar } from "../api";
import type { BoletimLido, Job, RespostaBoletim } from "../tipos";
import { anexosLidos, mediaBr, textoErro } from "./formato";
import { Sub } from "./Tabela";

const NOTAS = ["linguagens", "humanas", "natureza", "matematica", "redacao"] as const;

/** Média das cinco notas: a que o serviço gravou ou, na falta, a calculada aqui. */
export function mediaDoBoletim(b: BoletimLido): number | null {
  if (typeof b.media === "number") return b.media;
  const v = NOTAS.map((k) => b.notas?.[k]);
  return v.every((n) => typeof n === "number") ? (v as number[]).reduce((a, n) => a + n, 0) / v.length : null;
}

/** Linha sob a situação: de onde vieram as notas, ou quantos anexos foram lidos sem sucesso. */
export function LinhaBoletim({ j }: { j: Job }) {
  if (j.boletim) {
    const m = mediaDoBoletim(j.boletim);
    const ano = j.boletim.ano;
    const detalhe = [m != null && `média ${mediaBr(m)}`, ano && `(ano ${ano})`].filter(Boolean).join(" ");
    return <Sub>{`Notas do ENEM lidas do boletim${detalhe ? ` · ${detalhe}` : ""}`}</Sub>;
  }
  if (j.boletimTentativa) return <Sub>{anexosLidos(j.boletimTentativa.anexosLidos)}</Sub>;
  return null;
}

const MIME_IMAGEM = /^image\/(png|jpe?g|webp|gif)$/i;
const MIME_PDF = /^application\/pdf$/i;

/** Janela com o boletim que o candidato mandou (imagem ou PDF), buscado só ao abrir. */
export function ModalBoletim({ id, onFechar }: { id: string; onFechar: () => void }) {
  const titulo = useId();
  const caixa = useRef<HTMLDivElement>(null);
  const q = useQuery({
    queryKey: ["inscricao-auto", "boletim", id],
    queryFn: () => chamar<RespostaBoletim>(`orq/fila/${id}/boletim`),
    gcTime: 30_000,
    staleTime: Infinity,
    retry: false,
  });

  useEffect(() => {
    const origem = document.activeElement as HTMLElement | null;
    caixa.current?.focus();
    return () => origem?.focus?.();
  }, []);

  const r = q.data;
  const mime = r?.mimeType ?? "";
  const url = r?.ok && r.base64 && (MIME_IMAGEM.test(mime) || MIME_PDF.test(mime)) ? `data:${mime};base64,${r.base64}` : null;
  const pdf = MIME_PDF.test(mime);
  const erro = q.error ? textoErro(q.error) : r && !url ? "Não consegui abrir o boletim desta inscrição." : null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      style={{ background: "rgba(15, 23, 42, .5)" }}
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onFechar();
      }}
    >
      <div
        ref={caixa}
        tabIndex={-1}
        role="dialog"
        aria-modal="true"
        aria-labelledby={titulo}
        onKeyDown={(e) => {
          if (e.key === "Escape") {
            e.stopPropagation();
            onFechar();
          }
        }}
        className="cartao p-5 w-full max-w-3xl max-h-[90vh] flex flex-col gap-3 outline-none"
      >
        <div className="flex items-center justify-between gap-2">
          <h3 id={titulo} className="text-base font-bold m-0" style={{ color: "var(--text-primary)" }}>{`Boletim do ENEM de ${id}`}</h3>
          <button type="button" className="controle" onClick={onFechar}>Fechar</button>
        </div>
        <div className="flex-1 min-h-0 overflow-auto flex flex-col items-center gap-3">
          {q.isPending && <p role="status" className="text-sm m-0" style={{ color: "var(--text-muted)" }}>Carregando o boletim…</p>}
          {erro && <p role="alert" className="text-sm m-0" style={{ color: "var(--insa-err)" }}>{erro}</p>}
          {url && !pdf && <img src={url} alt={`Boletim do ENEM enviado pelo candidato (${id})`} className="max-w-full h-auto rounded-lg" />}
          {url && pdf && (
            <object data={url} type="application/pdf" aria-label={`Boletim do ENEM em PDF (${id})`} className="w-full h-[70vh]">
              <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Seu navegador não mostra PDF aqui. Use o link para baixar.</p>
            </object>
          )}
          {url && (
            <a href={url} download={`boletim-enem-${id}.${pdf ? "pdf" : (mime.split("/")[1] ?? "png").replace("jpeg", "jpg")}`} className="text-sm underline" style={{ color: "var(--primary)" }}>
              Baixar o arquivo
            </a>
          )}
        </div>
      </div>
    </div>
  );
}
