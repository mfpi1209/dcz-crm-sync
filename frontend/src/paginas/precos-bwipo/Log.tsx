import { useCallback, useEffect, useRef, useState } from "react";
import { Cartao } from "./comum";
import type { LinhaLog, TipoLog } from "./tipos";

export type Logar = (alvo: string, texto: string, tipo: TipoLog) => void;

/** Log da tela (bpLog): uma linha por evento, com a hora local. */
export function useLog(): [LinhaLog[], Logar] {
  const [linhas, setLinhas] = useState<LinhaLog[]>([]);
  const seq = useRef(0);
  const logar = useCallback<Logar>((alvo, texto, tipo) => {
    const hora = new Date().toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    seq.current += 1;
    const id = seq.current;
    setLinhas((l) => [...l, { id, hora, alvo, texto, tipo }]);
  }, []);
  return [linhas, logar];
}

const COR: Record<TipoLog, string | undefined> = { ok: "var(--positivo)", erro: "var(--negativo)", info: undefined };

export function Log({ linhas }: { linhas: LinhaLog[] }) {
  const caixa = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (caixa.current) caixa.current.scrollTop = caixa.current.scrollHeight;
  }, [linhas.length]);
  return (
    <Cartao titulo="Log" icone="receipt_long" semPadding>
      <div ref={caixa} className="max-h-[22rem] overflow-auto">
        {!linhas.length && (
          <p className="px-5 pb-5 text-sm" style={{ color: "var(--text-muted)" }}>
            O CRM, cada site e a base da IA aparecem aqui, curso a curso, quando a atualização roda.
          </p>
        )}
        <ol aria-label="Log">
          {linhas.map((l) => (
            <li
              key={l.id}
              data-tipo={l.tipo}
              className="grid grid-cols-[4.5rem_8.5rem_minmax(0,1fr)] gap-2 items-baseline px-5 py-1.5 border-t text-xs leading-snug"
              style={{ borderColor: "var(--border)" }}
            >
              <span className="tabular-nums" style={{ color: "var(--text-muted)" }}>
                {l.hora}
              </span>
              <span data-alvo className="font-semibold" style={{ color: COR[l.tipo] }}>
                {l.alvo}
              </span>
              <span data-texto style={{ color: l.tipo === "erro" ? COR.erro : undefined }}>
                {l.texto}
              </span>
            </li>
          ))}
        </ol>
      </div>
    </Cartao>
  );
}
