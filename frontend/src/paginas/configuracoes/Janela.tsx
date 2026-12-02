import { useEffect, useRef, type ReactNode } from "react";

/**
 * Janela sobre a tela (os modais de Novo usuário, Editar usuário e Regra da antiga).
 * Fecha no X, no Esc ou clicando fora; fechar nunca grava.
 */
export function Janela({
  titulo,
  largura = "max-w-3xl",
  onFechar,
  rodape,
  children,
}: {
  titulo: string;
  largura?: string;
  onFechar: () => void;
  rodape: ReactNode;
  children: ReactNode;
}) {
  const painel = useRef<HTMLDivElement>(null);
  const fechar = useRef(onFechar);
  fechar.current = onFechar;
  useEffect(() => {
    const anterior = document.activeElement as HTMLElement | null;
    if (!painel.current?.contains(document.activeElement)) painel.current?.focus();
    const tecla = (e: KeyboardEvent) => {
      if (e.key === "Escape") fechar.current();
    };
    document.addEventListener("keydown", tecla);
    return () => {
      document.removeEventListener("keydown", tecla);
      anterior?.focus?.();
    };
  }, []);

  return (
    <div
      className="fixed inset-0 z-[80] flex items-start justify-center p-4 overflow-y-auto fundo-gaveta"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onFechar();
      }}
    >
      <div
        ref={painel}
        role="dialog"
        aria-modal="true"
        aria-label={titulo}
        tabIndex={-1}
        className={`cartao w-full ${largura} my-8 flex flex-col overflow-hidden outline-none`}
        style={{ background: "var(--bg-card)" }}
      >
        <div className="px-5 py-3 flex items-center justify-between gap-3" style={{ borderBottom: "1px solid var(--border)" }}>
          <h2 className="text-sm">{titulo}</h2>
          <button type="button" className="botao-icone" aria-label="Fechar" onClick={onFechar}>
            <span className="material-symbols-outlined" aria-hidden>close</span>
          </button>
        </div>
        <div className="p-5 max-h-[70vh] overflow-y-auto">{children}</div>
        <div className="px-5 py-3 flex flex-wrap gap-3 justify-end" style={{ borderTop: "1px solid var(--border)" }}>
          {rodape}
        </div>
      </div>
    </div>
  );
}
