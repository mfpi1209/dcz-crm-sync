import type { ReactNode } from "react";

/** Cartão de indicador do módulo. */
export function Kpi({ titulo, valor, detalhe, destaque }: { titulo: string; valor: ReactNode; detalhe?: ReactNode; destaque?: boolean }) {
  return (
    <div className="cartao p-4" role="group" aria-label={titulo}>
      <p className="rotulo mb-1">{titulo}</p>
      <p className="text-2xl font-extrabold tabular-nums" style={{ color: destaque ? "var(--primary)" : "var(--text-primary)" }}>
        {valor}
      </p>
      {detalhe && (
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          {detalhe}
        </p>
      )}
    </div>
  );
}
