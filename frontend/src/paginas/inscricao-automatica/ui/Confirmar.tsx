import { type ReactNode, useEffect, useId, useRef } from "react";

/**
 * Janela de confirmação acessível: role="dialog" com nome e descrição, foco no botão de cancelar
 * ao abrir (a ação é a segunda opção, para não confirmar sem querer), Tab preso dentro, Esc fecha
 * e o foco volta para quem abriu.
 */
export function Confirmar({
  titulo,
  children,
  acao,
  ocupado,
  aoConfirmar,
  aoCancelar,
}: {
  titulo: string;
  children: ReactNode;
  /** Texto do botão que confirma (ex.: "Conferir agora"). */
  acao: string;
  ocupado?: boolean;
  aoConfirmar: () => void;
  aoCancelar: () => void;
}) {
  const idTitulo = useId();
  const idTexto = useId();
  const caixa = useRef<HTMLDivElement>(null);
  const cancelar = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    const anterior = document.activeElement as HTMLElement | null;
    cancelar.current?.focus();
    return () => anterior?.focus?.();
  }, []);

  function teclado(ev: React.KeyboardEvent) {
    if (ev.key === "Escape") {
      ev.stopPropagation();
      aoCancelar();
      return;
    }
    if (ev.key !== "Tab" || !caixa.current) return;
    const foco = Array.from(caixa.current.querySelectorAll<HTMLElement>("button:not([disabled])"));
    if (!foco.length) return;
    const primeiro = foco[0];
    const ultimo = foco[foco.length - 1];
    if (ev.shiftKey && document.activeElement === primeiro) {
      ev.preventDefault();
      ultimo.focus();
    } else if (!ev.shiftKey && document.activeElement === ultimo) {
      ev.preventDefault();
      primeiro.focus();
    }
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      style={{ background: "rgba(15, 23, 42, 0.55)" }}
      onMouseDown={(ev) => ev.target === ev.currentTarget && aoCancelar()}
    >
      <div
        ref={caixa}
        role="dialog"
        aria-modal="true"
        aria-labelledby={idTitulo}
        aria-describedby={idTexto}
        onKeyDown={teclado}
        className="cartao p-6 w-full max-w-md flex flex-col gap-3"
      >
        <h2 id={idTitulo} className="text-base font-bold" style={{ color: "var(--text-primary)" }}>
          {titulo}
        </h2>
        <div id={idTexto} className="text-sm" style={{ color: "var(--text-secondary)" }}>
          {children}
        </div>
        <div className="flex justify-end gap-2 mt-2">
          <button type="button" ref={cancelar} className="controle" onClick={aoCancelar}>
            Cancelar
          </button>
          <button type="button" className="controle controle-primario" disabled={ocupado} onClick={aoConfirmar}>
            {acao}
          </button>
        </div>
      </div>
    </div>
  );
}
