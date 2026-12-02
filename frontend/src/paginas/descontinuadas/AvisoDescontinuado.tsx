import type { ReactNode } from "react";

/** Cartão de aviso das telas descontinuadas (pipeline e sync): título, subtítulo e texto do painel antigo. */
export function AvisoDescontinuado({
  titulo,
  subtitulo,
  icone,
  texto,
  children,
}: {
  titulo: string;
  subtitulo: string;
  icone: string;
  texto: string;
  children?: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-6 max-w-2xl">
      <div>
        <h2 className="text-lg mb-1">{titulo}</h2>
        <p className="text-sm leading-relaxed" style={{ color: "var(--text-muted)" }}>{subtitulo}</p>
      </div>
      <div className="cartao p-8 text-center">
        <span className="material-symbols-outlined text-4xl mb-3" style={{ color: "var(--text-muted)" }} aria-hidden>
          {icone}
        </span>
        <p className="text-sm leading-relaxed" style={{ color: "var(--text-primary)" }}>{texto}</p>
        {children}
      </div>
    </div>
  );
}
