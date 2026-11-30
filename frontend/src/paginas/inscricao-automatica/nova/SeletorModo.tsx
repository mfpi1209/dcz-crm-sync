import { useId } from "react";
import type { ModoInscricao, StatusNova } from "./tipos";

export interface OpcaoModo {
  modo: ModoInscricao;
  rotulo: string;
  descricao: string;
  /** Motivo do bloqueio; vazio quando liberado. */
  trava: string;
}

/** O que cada modo do formulário manual permite, conforme o que o servidor liberou e o papel de quem opera. */
export function opcoesDeModo(status: StatusNova | undefined, admin: boolean): OpcaoModo[] {
  const m = status?.modos ?? {};
  return [
    { modo: "validar", rotulo: "Só validação (seguro)", descricao: "Confere os dados na loja e no SIAA; não cria nada.", trava: "" },
    {
      modo: "ensaio",
      rotulo: "Ensaio",
      descricao: "Roda até antes do pedido; não cria pedido.",
      trava: m.ensaio ? "" : "Ensaio desligado no serviço (UI_PERMITIR_ENSAIO=1).",
    },
    {
      modo: "real",
      rotulo: "Real",
      descricao: "Cria o pedido na loja com vínculo no SIAA.",
      trava: !m.real ? "Inscrição real travada no servidor." : !admin ? "Só quem administra pode inscrever de verdade." : "",
    },
  ];
}

interface Props {
  opcoes: OpcaoModo[];
  valor: ModoInscricao;
  desabilitado: boolean;
  onChange: (m: ModoInscricao) => void;
}

/** Seletor explícito do modo da inscrição manual (não é o modo da automação do CRM Bwipo). */
export function SeletorModo({ opcoes, valor, desabilitado, onChange }: Props) {
  const nome = useId();
  return (
    <fieldset className="border-0 p-0 m-0 flex flex-col gap-2">
      <legend className="text-[11px] font-semibold uppercase tracking-wide mb-1" style={{ color: "var(--text-secondary)" }}>
        Modo desta inscrição manual
      </legend>
      <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
        Vale só para este formulário. A automação do CRM Bwipo, no topo da página, tem modo próprio.
      </p>
      <div className="grid gap-2 sm:grid-cols-3">
        {opcoes.map((o) => {
          const travado = !!o.trava;
          const marcado = valor === o.modo;
          const idDescr = `${nome}-${o.modo}`;
          return (
            <label
              key={o.modo}
              className="rounded-[10px] p-3 flex flex-col gap-1 text-[13px]"
              style={{
                border: `1px solid ${marcado ? (o.modo === "real" ? "var(--insa-err)" : "var(--primary)") : "var(--border)"}`,
                background: marcado ? "var(--bg-elevated)" : "transparent",
                opacity: travado ? 0.65 : 1,
                cursor: travado || desabilitado ? "not-allowed" : "pointer",
              }}
            >
              <span className="flex items-center gap-2 font-semibold" style={{ color: "var(--text-primary)" }}>
                <input
                  type="radio"
                  name={nome}
                  value={o.modo}
                  checked={marcado}
                  disabled={travado || desabilitado}
                  aria-describedby={idDescr}
                  onChange={() => onChange(o.modo)}
                />
                {o.rotulo}
                {travado && (
                  <span className="material-symbols-outlined text-base" aria-hidden title={o.trava}>
                    lock
                  </span>
                )}
              </span>
              <span id={idDescr} className="text-xs" style={{ color: travado ? "var(--insa-warn)" : "var(--text-secondary)" }}>
                {travado ? `Travado: ${o.trava}` : o.descricao}
              </span>
            </label>
          );
        })}
      </div>
    </fieldset>
  );
}
