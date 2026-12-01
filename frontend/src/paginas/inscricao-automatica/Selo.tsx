import type { ReactNode } from "react";

export type Tom = "ok" | "erro" | "atencao" | "ativo" | "neutro";

const CORES: Record<Tom, { fundo: string; texto: string }> = {
  ok: { fundo: "var(--insa-ok-bg)", texto: "var(--insa-ok)" },
  erro: { fundo: "var(--insa-err-bg)", texto: "var(--insa-err)" },
  atencao: { fundo: "var(--insa-warn-bg)", texto: "var(--insa-warn)" },
  ativo: { fundo: "var(--insa-info-bg)", texto: "var(--insa-info)" },
  neutro: { fundo: "var(--insa-neutral-bg)", texto: "var(--insa-neutral)" },
};

/** Pílula de status do módulo (mesmos tons de .insa-pill da tela atual). */
export function Selo({ tom, title, children }: { tom: Tom; title?: string; children: ReactNode }) {
  const c = CORES[tom];
  return (
    <span
      data-tom={tom}
      title={title}
      className="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-[0.72rem] font-bold whitespace-nowrap"
      style={{ background: c.fundo, color: c.texto }}
    >
      {children}
    </span>
  );
}
