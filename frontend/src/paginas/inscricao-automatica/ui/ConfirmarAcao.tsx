import { type ReactNode, useEffect, useId, useRef, useState } from "react";

interface Props {
  titulo: string;
  texto: ReactNode;
  /** Rótulo do botão que confirma. */
  acao: string;
  /** Ação destrutiva (inscrição real): botão e texto em vermelho. */
  perigo?: boolean;
  /** Devolve o texto do erro (o diálogo continua aberto) ou nada (fecha). */
  onConfirmar: () => Promise<string | void> | string | void;
  onCancelar: () => void;
}

const FOCAVEIS = 'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

/**
 * Modal de confirmação acessível: role="dialog" + aria-modal, foco inicial em "Voltar" (o botão seguro),
 * Tab preso dentro do diálogo, Esc cancela (menos durante a execução) e o foco volta a quem abriu.
 */
export function ConfirmarAcao({ titulo, texto, acao, perigo = false, onConfirmar, onCancelar }: Props) {
  const idTitulo = useId();
  const idTexto = useId();
  const caixa = useRef<HTMLDivElement>(null);
  const voltar = useRef<HTMLButtonElement>(null);
  const [ocupado, setOcupado] = useState(false);
  const [erro, setErro] = useState("");

  useEffect(() => {
    const origem = document.activeElement as HTMLElement | null;
    voltar.current?.focus();
    return () => origem?.focus?.();
  }, []);

  async function confirmar() {
    setOcupado(true);
    setErro("");
    try {
      const e = await onConfirmar();
      if (e) setErro(e);
      else onCancelar();
    } catch (e) {
      setErro((e as Error).message);
    } finally {
      setOcupado(false);
    }
  }

  function teclado(ev: React.KeyboardEvent) {
    if (ev.key === "Escape") {
      ev.stopPropagation();
      if (!ocupado) onCancelar();
      return;
    }
    if (ev.key !== "Tab") return;
    const itens = Array.from(caixa.current?.querySelectorAll<HTMLElement>(FOCAVEIS) ?? []);
    if (!itens.length) return;
    const primeiro = itens[0];
    const ultimo = itens[itens.length - 1];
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
      style={{ background: "rgba(2, 8, 20, 0.55)" }}
      onKeyDown={teclado}
    >
      <div
        ref={caixa}
        role="dialog"
        aria-modal="true"
        aria-labelledby={idTitulo}
        aria-describedby={idTexto}
        className="cartao p-5 flex flex-col gap-3 w-full max-w-md"
        style={{ boxShadow: "0 20px 50px -12px rgba(2, 8, 20, 0.45)" }}
      >
        <h3 id={idTitulo} className="text-base font-bold" style={{ color: "var(--text-primary)" }}>
          {titulo}
        </h3>
        <div id={idTexto} className="text-sm" style={{ color: perigo ? "var(--insa-err)" : "var(--text-secondary)" }}>
          {texto}
        </div>
        {erro && (
          <p role="alert" className="text-sm font-semibold" style={{ color: "var(--insa-err)" }}>
            {erro}
          </p>
        )}
        <div className="flex justify-end gap-2 flex-wrap">
          <button ref={voltar} type="button" className="controle" disabled={ocupado} onClick={onCancelar}>
            Voltar
          </button>
          <button
            type="button"
            className="controle controle-primario"
            style={perigo ? { background: "var(--insa-err)", borderColor: "var(--insa-err)", color: "#fff" } : undefined}
            disabled={ocupado}
            aria-busy={ocupado}
            onClick={() => void confirmar()}
          >
            {ocupado ? "Aguarde…" : acao}
          </button>
        </div>
      </div>
    </div>
  );
}
