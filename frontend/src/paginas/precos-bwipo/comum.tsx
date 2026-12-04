import { type ReactNode, useEffect, useId, useRef } from "react";
import { ErroApi, SEM_PERMISSAO } from "../../api";

export function textoErro(e: unknown): string {
  if (e instanceof ErroApi && e.status === 403) return SEM_PERMISSAO;
  return `Não foi possível carregar: ${(e as Error)?.message ?? e}`;
}

/** Cartão com título (vira uma região com nome para leitores de tela). */
export function Cartao({
  titulo,
  icone,
  sub,
  acoes,
  children,
  semPadding,
}: {
  titulo: string;
  icone: string;
  sub?: ReactNode;
  acoes?: ReactNode;
  children: ReactNode;
  semPadding?: boolean;
}) {
  const id = useId();
  return (
    <section className={`cartao ${semPadding ? "overflow-hidden" : "p-5"}`} aria-labelledby={id}>
      <div className={`flex flex-wrap items-center justify-between gap-3 ${semPadding ? "px-5 pt-5 pb-3" : "mb-4"}`}>
        <div>
          <h2 className="text-sm flex items-center gap-2">
            <span className="material-symbols-outlined text-[18px]" style={{ color: "var(--text-muted)" }} aria-hidden>
              {icone}
            </span>
            <span id={id}>{titulo}</span>
          </h2>
          {sub && (
            <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
              {sub}
            </p>
          )}
        </div>
        {acoes}
      </div>
      {children}
    </section>
  );
}

export function Indicador({ rotulo, valor, cor, detalhe }: { rotulo: string; valor: string; cor?: string; detalhe?: string }) {
  return (
    <div className="cartao p-5" role="group" aria-label={rotulo}>
      <p className="rotulo mb-1">{rotulo}</p>
      <p className="text-2xl font-headline font-extrabold tabular-nums" style={cor ? { color: cor } : undefined}>
        {valor}
      </p>
      {detalhe != null && (
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          {detalhe}
        </p>
      )}
    </div>
  );
}

/** Seletor de arquivo com o visual de controle (o input fica escondido dentro do rótulo). */
export function EscolherArquivo({
  rotulo,
  nome,
  desligado,
  onEscolher,
}: {
  rotulo: string;
  nome: string | null;
  desligado?: boolean;
  onEscolher: (f: File) => void;
}) {
  return (
    <label className={`controle cursor-pointer max-w-full ${desligado ? "opacity-60 pointer-events-none" : ""}`}>
      <input
        type="file"
        accept=".xlsx,.xlsm"
        className="sr-only"
        aria-label={rotulo}
        disabled={desligado}
        onChange={(e) => {
          const f = e.target.files?.[0];
          if (f) onEscolher(f);
          // Escolher o mesmo arquivo de novo (salvo no Excel) volta a disparar a leitura.
          e.target.value = "";
        }}
      />
      <span className="material-symbols-outlined text-[18px]" aria-hidden>
        upload_file
      </span>
      <span className="truncate">{nome ?? "Escolher planilha"}</span>
    </label>
  );
}

/** Menu suspenso de cotas (o + da tela antiga). Fecha com Esc ou clique fora. */
export function MenuCotas({
  opcoes,
  onEscolher,
  onFechar,
}: {
  opcoes: { canal: string; label: string }[];
  onEscolher: (canal: string) => void;
  onFechar: () => void;
}) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const tecla = (e: KeyboardEvent) => e.key === "Escape" && onFechar();
    const fora = (e: MouseEvent) => {
      if (ref.current && !ref.current.parentElement?.contains(e.target as Node)) onFechar();
    };
    document.addEventListener("keydown", tecla);
    document.addEventListener("mousedown", fora);
    return () => {
      document.removeEventListener("keydown", tecla);
      document.removeEventListener("mousedown", fora);
    };
  }, [onFechar]);
  return (
    <div
      ref={ref}
      role="menu"
      className="absolute left-0 top-full mt-1 z-30 min-w-[200px] max-w-[320px] max-h-[280px] overflow-auto p-1.5 rounded-xl border shadow-lg"
      style={{ background: "var(--bg-card)", borderColor: "var(--border)" }}
    >
      {opcoes.length ? (
        opcoes.map((c) => (
          <button
            key={c.canal}
            type="button"
            role="menuitem"
            className="flex w-full text-left px-2.5 py-2 rounded-lg text-[13px] hover:bg-[var(--primary-light)]"
            onClick={() => onEscolher(c.canal)}
          >
            {c.label}
          </button>
        ))
      ) : (
        <p className="px-3 py-2 text-sm" style={{ color: "var(--text-muted)" }}>
          Nenhuma outra cota na planilha.
        </p>
      )}
    </div>
  );
}

/** Botão redondo de + (cota para todos ou só num curso). */
export function BotaoMais({ rotulo, onClick }: { rotulo: string; onClick: () => void }) {
  return (
    <button
      type="button"
      aria-label={rotulo}
      onClick={onClick}
      className="w-9 h-9 rounded-full border border-dashed text-xl leading-none hover:text-[var(--primary)] hover:border-[var(--primary)]"
      style={{ borderColor: "var(--border)" }}
    >
      <span aria-hidden>+</span>
    </button>
  );
}

/** Botão de tirar (×), sem texto no conteúdo (o nome vem do aria-label). */
export function BotaoTirar({ rotulo, onClick }: { rotulo: string; onClick: () => void }) {
  return (
    <button
      type="button"
      aria-label={rotulo}
      onClick={onClick}
      className="w-[18px] h-[18px] rounded-full leading-none before:content-['×'] hover:text-[var(--text-primary)]"
      style={{ color: "var(--text-muted)" }}
    />
  );
}
