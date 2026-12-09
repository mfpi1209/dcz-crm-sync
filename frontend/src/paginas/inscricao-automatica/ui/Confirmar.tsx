import { type ReactNode, useEffect, useId, useRef, useState } from "react";

export interface PropsConfirmar {
  titulo: string;
  texto: string;
  acao: string;
  perigo?: boolean;
  alertaTexto?: boolean;
  /** Conteúdo extra entre o texto e o campo de motivo (ex.: escolha da tratativa). */
  extra?: ReactNode;
  /** Rótulo do campo de motivo opcional; sem ele o campo não aparece. */
  campoMotivo?: string;
  ocupado?: boolean;
  /** Erro da última tentativa: o diálogo continua aberto mostrando o motivo. */
  erro?: string | null;
  onConfirmar: (motivo: string) => void;
  onCancelar: () => void;
}

const FOCAVEIS = 'button:not([disabled]), textarea:not([disabled]), input:not([disabled]), a[href]';

/** Modal de confirmação: foco no primeiro controle, Tab preso dentro, Esc cancela e o foco volta a quem abriu. */
export function Confirmar(p: PropsConfirmar) {
  const id = useId();
  const caixa = useRef<HTMLDivElement>(null);
  const voltar = useRef<HTMLButtonElement>(null);
  const campo = useRef<HTMLTextAreaElement>(null);
  const [motivo, setMotivo] = useState("");
  const ocupado = !!p.ocupado;

  useEffect(() => {
    const origem = document.activeElement as HTMLElement | null;
    (campo.current ?? voltar.current)?.focus();
    return () => origem?.focus?.();
  }, []);

  function teclas(e: React.KeyboardEvent) {
    if (e.key === "Escape") {
      e.stopPropagation();
      if (!ocupado) p.onCancelar();
      return;
    }
    if (e.key !== "Tab" || !caixa.current) return;
    const itens = Array.from(caixa.current.querySelectorAll<HTMLElement>(FOCAVEIS));
    if (itens.length === 0) return;
    const primeiro = itens[0];
    const ultimo = itens[itens.length - 1];
    const ativo = document.activeElement;
    if (e.shiftKey && (ativo === primeiro || !caixa.current.contains(ativo))) {
      e.preventDefault();
      ultimo.focus();
    } else if (!e.shiftKey && (ativo === ultimo || !caixa.current.contains(ativo))) {
      e.preventDefault();
      primeiro.focus();
    }
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      style={{ background: "rgba(15, 23, 42, .5)" }}
      onMouseDown={(e) => {
        if (e.target === e.currentTarget && !ocupado) p.onCancelar();
      }}
    >
      <div
        ref={caixa}
        role="dialog"
        aria-modal="true"
        aria-labelledby={`${id}-t`}
        aria-describedby={`${id}-d`}
        onKeyDown={teclas}
        className="cartao p-5 w-full max-w-md flex flex-col gap-3"
      >
        <h3 id={`${id}-t`} className="text-base font-bold" style={{ color: "var(--text-primary)" }}>{p.titulo}</h3>
        <p
          id={`${id}-d`}
          className="text-sm"
          style={{ color: p.alertaTexto ? "var(--insa-err)" : "var(--text-secondary)", fontWeight: p.alertaTexto ? 600 : undefined }}
        >
          {p.texto}
        </p>
        {p.extra}
        {p.campoMotivo && (
          <label className="flex flex-col gap-1 text-xs font-semibold" style={{ color: "var(--text-secondary)" }}>
            {p.campoMotivo}
            <textarea
              ref={campo}
              rows={2}
              value={motivo}
              disabled={ocupado}
              onChange={(e) => setMotivo(e.target.value)}
              className="rounded-lg border p-2 text-sm font-normal"
              style={{ borderColor: "var(--border)", background: "transparent", color: "var(--text-primary)" }}
            />
          </label>
        )}
        {p.erro && (
          <p role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{p.erro}</p>
        )}
        <div className="flex justify-end gap-2 mt-1">
          <button ref={voltar} type="button" className="controle" disabled={ocupado} onClick={p.onCancelar}>
            Voltar
          </button>
          <button
            type="button"
            className="controle controle-primario"
            style={p.perigo ? { background: "var(--insa-err)", borderColor: "var(--insa-err)", color: "#fff" } : undefined}
            disabled={ocupado}
            aria-busy={ocupado}
            onClick={() => p.onConfirmar(motivo.trim())}
          >
            {p.acao}
          </button>
        </div>
      </div>
    </div>
  );
}
