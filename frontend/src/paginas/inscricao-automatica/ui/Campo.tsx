import { cloneElement, type ReactElement, useId } from "react";

interface Props {
  rotulo: string;
  erro?: string;
  ajuda?: string;
  largo?: boolean;
  /** Um único controle (input/select); recebe id, aria-invalid e aria-describedby. */
  children: ReactElement<Record<string, unknown>>;
}

/** Rótulo + controle + ajuda + mensagem de erro por campo, ligados por id (leitor de tela e aria-invalid). */
export function Campo({ rotulo, erro, ajuda, largo, children }: Props) {
  const id = useId();
  const idErro = `${id}-erro`;
  const idAjuda = `${id}-ajuda`;
  const descr = [erro ? idErro : "", ajuda ? idAjuda : ""].filter(Boolean).join(" ") || undefined;
  return (
    <div className={`flex flex-col gap-1 min-w-0 ${largo ? "sm:col-span-2" : ""}`}>
      <label htmlFor={id} className="text-[11px] font-semibold uppercase tracking-wide" style={{ color: "var(--text-secondary)" }}>
        {rotulo}
      </label>
      {cloneElement(children, {
        id,
        "aria-invalid": erro ? true : undefined,
        "aria-describedby": descr,
      })}
      {ajuda && (
        <small id={idAjuda} className="text-[11px]" style={{ color: "var(--text-muted)" }}>
          {ajuda}
        </small>
      )}
      {erro && (
        <small id={idErro} className="text-[11px] font-semibold" style={{ color: "var(--insa-err)" }}>
          {erro}
        </small>
      )}
    </div>
  );
}

/** Classe dos campos de texto e selects do módulo (mesma altura dos botões `.controle`). */
export const CLASSE_CAMPO = "controle font-normal w-full min-w-0";
