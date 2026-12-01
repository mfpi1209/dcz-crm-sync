import type { ReactNode } from "react";

export type TomAlerta = "ok" | "erro" | "atencao" | "info";

const CORES: Record<TomAlerta, { fundo: string; texto: string }> = {
  ok: { fundo: "var(--insa-ok-bg)", texto: "var(--insa-ok)" },
  erro: { fundo: "var(--insa-err-bg)", texto: "var(--insa-err)" },
  atencao: { fundo: "var(--insa-warn-bg)", texto: "var(--insa-warn)" },
  info: { fundo: "var(--insa-info-bg)", texto: "var(--insa-info)" },
};

/** Faixa de aviso (mesmos tons de .insa-alert). Erro anuncia como alerta; os demais, como status. */
export function Alerta({ tom, children }: { tom: TomAlerta; children: ReactNode }) {
  const c = CORES[tom];
  return (
    <div
      role={tom === "erro" ? "alert" : "status"}
      data-tom={tom}
      className="rounded-[10px] px-3.5 py-2.5 text-[13px] leading-snug"
      style={{ background: c.fundo, color: c.texto, border: "1px solid currentColor" }}
    >
      {children}
    </div>
  );
}
