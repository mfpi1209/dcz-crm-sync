import { useRef, useState } from "react";

export const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

/** Lê o arquivo na memória antes de enviar (como a antiga: evita falha de arquivo do OneDrive só na nuvem). */
export async function copiar(f: File): Promise<Blob> {
  const buf = await new Promise<ArrayBuffer>((ok, falha) => {
    const l = new FileReader();
    l.onload = () => ok(l.result as ArrayBuffer);
    l.onerror = () => falha(l.error ?? new Error("leitura falhou"));
    l.readAsArrayBuffer(f);
  });
  return new Blob([buf], { type: f.type || "application/octet-stream" });
}
export const ERRO_LEITURA = (e: unknown) =>
  `Erro ao ler arquivo (OneDrive?): ${mensagemDe(e)}. Tente clicar com botão direito no arquivo > "Sempre manter neste dispositivo".`;

export function Zona({ rotulo, aceita, multiplo, cor, pequena, titulo, aoEscolher }: {
  rotulo: string;
  aceita: string;
  multiplo?: boolean;
  cor: string;
  pequena?: boolean;
  titulo: string;
  aoEscolher: (arquivos: File[]) => void;
}) {
  const entrada = useRef<HTMLInputElement>(null);
  const [sobre, setSobre] = useState(false);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Escolher arquivo: ${titulo}`}
      className={`rounded-xl text-center cursor-pointer ${pequena ? "p-3" : "p-5"}`}
      style={{ border: `2px dashed ${sobre ? cor : "var(--border)"}`, background: sobre ? "var(--bg-elevated)" : "transparent" }}
      onClick={() => entrada.current?.click()}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          entrada.current?.click();
        }
      }}
      onDragOver={(e) => {
        e.preventDefault();
        setSobre(true);
      }}
      onDragLeave={() => setSobre(false)}
      onDrop={(e) => {
        e.preventDefault();
        setSobre(false);
        const f = Array.from(e.dataTransfer.files);
        if (f.length) aoEscolher(multiplo ? f : f.slice(0, 1));
      }}
    >
      <input
        ref={entrada}
        type="file"
        hidden
        accept={aceita}
        multiple={multiplo}
        aria-label={`Arquivo ${titulo}`}
        onClick={(e) => e.stopPropagation()}
        onChange={(e) => {
          const f = Array.from(e.target.files ?? []);
          if (f.length) aoEscolher(f);
          e.target.value = "";
        }}
      />
      <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
        Arraste <strong style={{ color: cor }}>{rotulo}</strong>
      </p>
      <p className="text-[10px] mt-1" style={{ color: "var(--text-muted)" }}>ou clique para selecionar</p>
    </div>
  );
}
