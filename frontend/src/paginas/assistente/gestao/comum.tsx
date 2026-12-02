import { useQuery } from "@tanstack/react-query";
import { cloneElement, isValidElement, useId, type ReactNode } from "react";
import { ErroIA, ia } from "../cliente";

/** Peças comuns às abas da Gestão do Assistente IA. */

export const PERFIS = ["admin", "coordenador", "consultor"] as const;
export const ROTULO_PERFIL: Record<string, string> = {
  admin: "Admin",
  coordenador: "Coordenador",
  consultor: "Consultor",
};

/** Classe dos campos de uma linha (mesma altura dos botões). */
export const ENTRADA = "controle font-normal w-full";
/** Caixa de texto de várias linhas. */
export const AREA = "w-full rounded-[10px] border px-3 py-2 text-sm bg-transparent";
export const ESTILO_AREA = { borderColor: "var(--border)", color: "var(--text-primary)" } as const;

export function textoErro(e: unknown): string {
  if (e instanceof ErroIA) return e.message;
  if (e instanceof Error) return e.message;
  return "Erro inesperado.";
}

export function AvisoErro({ erro }: { erro: unknown }) {
  if (!erro) return null;
  return (
    <div role="alert" className="cartao p-4 text-sm flex items-start gap-2" style={{ color: "var(--negativo)" }}>
      <span className="material-symbols-outlined text-[18px]" aria-hidden>error</span>
      <span>{textoErro(erro)}</span>
    </div>
  );
}

export function AvisoOk({ texto }: { texto: string | null | undefined }) {
  if (!texto) return null;
  return (
    <p role="status" className="text-sm flex items-center gap-1" style={{ color: "var(--positivo)" }}>
      <span className="material-symbols-outlined text-[18px]" aria-hidden>check_circle</span>
      {texto}
    </p>
  );
}

export function Carregando({ texto = "Carregando…" }: { texto?: string }) {
  return (
    <p className="text-sm py-4" style={{ color: "var(--text-muted)" }}>
      {texto}
    </p>
  );
}

export function Vazio({ texto }: { texto: string }) {
  return (
    <p className="text-sm py-4 text-center" style={{ color: "var(--text-muted)" }}>
      {texto}
    </p>
  );
}

export function Indicador({ rotulo, valor, contexto, cor }: { rotulo: string; valor: ReactNode; contexto?: ReactNode; cor?: string }) {
  return (
    <div className="cartao p-4" role="group" aria-label={rotulo}>
      <p className="rotulo mb-1">{rotulo}</p>
      <p className="text-xl font-headline font-extrabold tabular-nums" style={cor ? { color: cor } : undefined}>
        {valor}
      </p>
      {contexto && (
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          {contexto}
        </p>
      )}
    </div>
  );
}

const CORES_SELO: Record<string, string> = {
  positivo: "var(--positivo)",
  negativo: "var(--negativo)",
  aviso: "var(--aviso)",
  primario: "var(--primary)",
  destaque: "var(--destaque)",
  neutro: "var(--text-muted)",
};

export type CorSelo = keyof typeof CORES_SELO;

export function Selo({ cor = "neutro", children, titulo }: { cor?: CorSelo; children: ReactNode; titulo?: string }) {
  const c = CORES_SELO[cor] ?? CORES_SELO.neutro;
  return (
    <span
      title={titulo}
      className="inline-flex items-center gap-1 text-[11px] font-semibold px-2 py-0.5 rounded-full border whitespace-nowrap"
      style={{ color: c, borderColor: c }}
    >
      {children}
    </span>
  );
}

export function Campo({
  rotulo,
  children,
  ajuda,
  erro,
  className = "",
}: {
  rotulo: string;
  children: ReactNode;
  ajuda?: ReactNode;
  erro?: string | null;
  className?: string;
}) {
  const base = useId();
  const elemento = isValidElement<{ id?: string; "aria-describedby"?: string }>(children) ? children : null;
  const id = elemento?.props.id ?? `${base}-campo`;
  const idAjuda = ajuda || erro ? `${base}-ajuda` : undefined;
  return (
    <div className={`flex flex-col gap-1 text-sm min-w-0 ${className}`}>
      <label className="rotulo" htmlFor={id}>
        {rotulo}
      </label>
      {elemento ? cloneElement(elemento, { id, "aria-describedby": idAjuda }) : children}
      {(ajuda || erro) && (
        <span id={idAjuda} className="flex flex-col">
          {ajuda && (
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>
              {ajuda}
            </span>
          )}
          {erro && (
            <span className="text-xs" role="alert" style={{ color: "var(--negativo)" }}>
              {erro}
            </span>
          )}
        </span>
      )}
    </div>
  );
}

export function Caixa({
  marcado,
  onChange,
  children,
  desligado,
  descritoPor,
}: {
  marcado: boolean;
  onChange: (v: boolean) => void;
  children: ReactNode;
  desligado?: boolean;
  /** id do texto de erro/ajuda ligado à caixa. */
  descritoPor?: string;
}) {
  return (
    <label className="inline-flex items-center gap-2 text-sm cursor-pointer">
      <input type="checkbox" checked={marcado} disabled={desligado} aria-describedby={descritoPor} onChange={(e) => onChange(e.target.checked)} />
      <span>{children}</span>
    </label>
  );
}

/** Tabela que rola na horizontal no celular. */
export function Tabela({ rotulo, children, alturaMax }: { rotulo: string; children: ReactNode; alturaMax?: string }) {
  return (
    <div className={`overflow-x-auto ${alturaMax ? "overflow-y-auto" : ""}`} style={alturaMax ? { maxHeight: alturaMax } : undefined}>
      <table className="tabela-cartao" aria-label={rotulo}>
        {children}
      </table>
    </div>
  );
}

export function Secao({ titulo, icone, children, acoes }: { titulo: string; icone?: string; children: ReactNode; acoes?: ReactNode }) {
  return (
    <section className="cartao overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 px-5 pt-4 pb-3">
        <h2 className="text-sm font-semibold flex items-center gap-2 mr-auto">
          {icone && (
            <span className="material-symbols-outlined text-[18px]" aria-hidden style={{ color: "var(--primary)" }}>
              {icone}
            </span>
          )}
          {titulo}
        </h2>
        {acoes}
      </div>
      {children}
    </section>
  );
}

export function JsonDetalhe({ valor, rotulo = "ver detalhes" }: { valor: unknown; rotulo?: string }) {
  if (valor === null || valor === undefined) return <span style={{ color: "var(--text-muted)" }}>—</span>;
  return (
    <details>
      <summary className="cursor-pointer text-xs" style={{ color: "var(--primary)" }}>
        {rotulo}
      </summary>
      <pre className="text-[11px] whitespace-pre-wrap break-all max-w-[480px] max-h-64 overflow-auto mt-1">
        {JSON.stringify(valor, null, 2)}
      </pre>
    </details>
  );
}

// ── formatos ────────────────────────────────────────────────────────────
export function dataHora(iso: string | null | undefined): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" });
}

export function data(iso: string | null | undefined): string {
  if (!iso) return "—";
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(iso);
  if (m) return `${m[3]}/${m[2]}/${m[1]}`;
  return dataHora(iso);
}

export function num(n: unknown): string {
  return Number(n || 0).toLocaleString("pt-BR");
}

export function usd(n: unknown): string {
  const v = Number(n || 0);
  return `US$ ${v.toLocaleString("pt-BR", { minimumFractionDigits: 2, maximumFractionDigits: v !== 0 && Math.abs(v) < 1 ? 4 : 2 })}`;
}

function iso(d: Date): string {
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

export function hoje(): string {
  return iso(new Date());
}

export function inicioDoMes(): string {
  const d = new Date();
  return iso(new Date(d.getFullYear(), d.getMonth(), 1));
}

/** Monta `?a=1&b=2` sem os vazios. */
export function qs(params: Record<string, string | number | null | undefined>): string {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === null || v === undefined || v === "") continue;
    p.set(k, String(v));
  }
  const s = p.toString();
  return s ? `?${s}` : "";
}

export function confirmar(texto: string): boolean {
  return window.confirm(texto);
}

// ── período ─────────────────────────────────────────────────────────────
export interface Periodo {
  de: string;
  ate: string;
}

export function periodoDoMes(): Periodo {
  return { de: inicioDoMes(), ate: hoje() };
}

export function SeletorPeriodo({ valor, onChange }: { valor: Periodo; onChange: (p: Periodo) => void }) {
  return (
    <div className="intervalo max-w-full">
      <span className="material-symbols-outlined text-[18px] mr-1" aria-hidden>
        calendar_month
      </span>
      <input type="date" aria-label="De" value={valor.de} onChange={(e) => onChange({ ...valor, de: e.target.value })} />
      <span className="px-1" aria-hidden>
        –
      </span>
      <input type="date" aria-label="Até" value={valor.ate} onChange={(e) => onChange({ ...valor, ate: e.target.value })} />
    </div>
  );
}

// ── usuários do painel (só admin consegue a lista) ──────────────────────
export interface UsuarioPainel {
  id: number;
  username: string;
  role: string;
  categoria: string;
  kommo_user_id: number | null;
}

export function useUsuariosPainel(ativo: boolean) {
  return useQuery({
    queryKey: ["ia-admin", "painel", "usuarios"],
    queryFn: () => ia<{ itens: UsuarioPainel[] }>("/api/admin/painel/usuarios"),
    enabled: ativo,
    staleTime: 5 * 60_000,
  });
}

/** Nome do usuário pelo id (cai para "#id" sem a lista). */
export function useNomeUsuario(ativo: boolean): (id: number | null | undefined) => string {
  const q = useUsuariosPainel(ativo);
  const mapa = new Map((q.data?.itens ?? []).map((u) => [u.id, u.username]));
  return (id) => {
    if (id === null || id === undefined) return "—";
    const n = mapa.get(id);
    return n ? `${n} (#${id})` : `#${id}`;
  };
}
