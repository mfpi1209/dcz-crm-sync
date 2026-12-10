/** Peças visuais da tela Campanhas: cartão, indicador, barra, variação, estado indisponível, esqueleto. */
import type { ReactNode } from "react";
import { fmtNum } from "./calculo";

export const corTexto2 = { color: "var(--text-secondary)" } as const;

export function Icone({ nome, cor, tamanho = 18 }: { nome: string; cor?: string; tamanho?: number }) {
  return (
    <span className="material-symbols-outlined" aria-hidden style={{ fontSize: tamanho, color: cor ?? "var(--text-secondary)" }}>
      {nome}
    </span>
  );
}

export function Cartao({ titulo, icone, acao, children, className = "", testid }: {
  titulo?: string; icone?: string; acao?: ReactNode; children: ReactNode; className?: string; testid?: string;
}) {
  return (
    <section className={`cartao p-5 flex flex-col gap-4 ${className}`} data-testid={testid}>
      {(titulo || acao) && (
        <header className="flex items-center justify-between gap-3">
          <h3 className="flex items-center gap-2 text-sm font-semibold" style={{ color: "var(--text-primary)" }}>
            {icone && <Icone nome={icone} />}
            {titulo}
          </h3>
          {acao}
        </header>
      )}
      {children}
    </section>
  );
}

/** Indicador com número grande. `valor` já formatado; `testid` vai no número. */
export function Kpi({ rotulo, valor, icone, sub, testid, destaque }: {
  rotulo: string; valor: ReactNode; icone: string; sub?: ReactNode; testid?: string; destaque?: string;
}) {
  return (
    <div className="cartao p-4 flex flex-col gap-1 min-w-0">
      <div className="flex items-center justify-between text-xs font-medium" style={corTexto2}>
        <span>{rotulo}</span>
        <Icone nome={icone} cor={destaque} />
      </div>
      <div className="text-3xl font-bold tabular-nums tracking-tight truncate" style={{ color: "var(--text-primary)" }} data-testid={testid}>{valor}</div>
      {sub !== undefined && <div className="text-xs truncate" style={corTexto2}>{sub}</div>}
    </div>
  );
}

/** Variação em % com seta; verde quando sobe, vermelho quando cai. Sem base, mostra "sem histórico". */
export function Variacao({ pct, compacta, testid }: { pct: number | null; compacta?: boolean; testid?: string }) {
  if (pct == null) return <span className="text-xs" style={corTexto2} data-testid={testid}>{compacta ? "—" : "sem histórico"}</span>;
  const sobe = pct > 0.05;
  const desce = pct < -0.05;
  const cor = sobe ? "var(--positivo)" : desce ? "var(--negativo)" : "var(--text-secondary)";
  const seta = sobe ? "arrow_upward" : desce ? "arrow_downward" : "remove";
  const texto = `${pct > 0 ? "+" : ""}${fmtNum(pct, 1)}%`;
  return (
    <span className={`inline-flex items-center gap-0.5 font-semibold tabular-nums ${compacta ? "text-xs" : "text-sm"}`} style={{ color: cor }} data-testid={testid}>
      <Icone nome={seta} cor={cor} tamanho={compacta ? 14 : 16} />
      {texto}
    </span>
  );
}

/** Linha de ranking: rótulo, barra proporcional, valor. Cor da barra = entidade (ou neutra). */
export function BarraRanking({ rotulo, valor, max, cor = "--grafico-novos", extra, testid, marcador }: {
  rotulo: string; valor: number; max: number; cor?: string; extra?: ReactNode; testid?: string; marcador?: string;
}) {
  return (
    <div className="flex flex-col gap-1" data-testid={testid}>
      <div className="flex items-center justify-between gap-3 text-sm">
        <span className="flex items-center gap-2 min-w-0">
          {marcador && <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${marcador})` }} />}
          <span className="truncate" title={rotulo}>{rotulo}</span>
        </span>
        <span className="flex items-center gap-2 shrink-0">
          <span className="font-semibold tabular-nums">{fmtNum(valor)}</span>
          {extra}
        </span>
      </div>
      <div className="h-1.5 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
        <div className="h-full rounded-full" style={{ width: `${max ? Math.max((valor / max) * 100, valor ? 2 : 0) : 0}%`, background: `var(${cor})` }} />
      </div>
    </div>
  );
}

/** Métrica sem fonte: pílula discreta "Indisponível: motivo". Nunca um zero. */
export function Indisponivel({ rotulo, motivo, testid }: { rotulo: string; motivo: string; testid?: string }) {
  return (
    <div className="flex items-center gap-2 text-xs rounded-full px-3 py-1.5 border border-dashed" style={{ borderColor: "var(--border)", ...corTexto2 }} data-testid={testid}>
      <Icone nome="block" tamanho={14} />
      <span className="font-medium">{rotulo}</span>
      <span>Indisponível: {motivo}</span>
    </div>
  );
}

export function Esqueleto({ altura = "h-28", className = "" }: { altura?: string; className?: string }) {
  return <div className={`cartao animate-pulse ${altura} ${className}`} style={{ background: "var(--surface-variant)" }} aria-hidden />;
}

export function EsqueletoAba() {
  return (
    <div className="flex flex-col gap-4" aria-busy="true" aria-label="Carregando">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">{[0, 1, 2, 3].map((i) => <Esqueleto key={i} />)}</div>
      <Esqueleto altura="h-72" />
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4"><Esqueleto altura="h-56" /><Esqueleto altura="h-56" /></div>
    </div>
  );
}

export function Erro({ e }: { e: unknown }) {
  return (
    <div className="cartao p-4 flex items-center gap-2 text-sm" style={{ color: "var(--negativo)" }}>
      <Icone nome="error" cor="var(--negativo)" />
      {e instanceof Error && e.message ? e.message : "Falha ao carregar"}
    </div>
  );
}

/** Botões tipo "segmento" (canal, dimensão). */
export function Segmentos<T extends string>({ opcoes, valor, aoMudar, rotulo }: {
  opcoes: { valor: T; rotulo: string; cor?: string }[]; valor: T; aoMudar: (v: T) => void; rotulo: string;
}) {
  return (
    <div className="inline-flex flex-wrap gap-1 p-1 rounded-lg" style={{ background: "var(--surface-variant)" }} role="group" aria-label={rotulo}>
      {opcoes.map((o) => {
        const ativo = o.valor === valor;
        return (
          <button
            key={o.valor}
            type="button"
            aria-pressed={ativo}
            onClick={() => aoMudar(o.valor)}
            className="flex items-center gap-2 px-3 py-1.5 rounded-md text-sm font-medium transition-colors"
            style={ativo ? { background: "var(--bg-card)", color: "var(--text-primary)", boxShadow: "0 1px 2px rgba(0,0,0,.08)" } : corTexto2}
          >
            {o.cor && <span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: `var(${o.cor})` }} />}
            {o.rotulo}
          </button>
        );
      })}
    </div>
  );
}

/** Primeiro dia com dados de leads (services.leads_midia.CORTE). */
export const INICIO_DADOS = "2026-10-01";
/** Hoje em Brasília, AAAA-MM-DD. */
export const hojeISO = () => new Date().toLocaleDateString("sv-SE", { timeZone: "America/Sao_Paulo" });
const dataValida = (v: string) => /^\d{4}-\d{2}-\d{2}$/.test(v);

export interface Intervalo { ini: string; fim: string }
export const SEM_INTERVALO: Intervalo = { ini: "", fim: "" };
/** Query string das datas escolhidas ("" quando nenhuma). */
export function qsIntervalo(i: Intervalo, sep = "?") {
  const p = new URLSearchParams();
  if (i.ini) p.set("ini", i.ini);
  if (i.fim) p.set("fim", i.fim);
  const s = p.toString();
  return s ? `${sep}${s}` : "";
}

/** "De … até …" com dois campos de data (01/10/2026 a hoje). Qualquer um pode ficar vazio; Limpar volta ao padrão. */
export function SeletorIntervalo({ valor, aoMudar, rotuloPadrao, testid = "seletor-datas" }: {
  valor: Intervalo; aoMudar: (v: Intervalo) => void; rotuloPadrao: string; testid?: string;
}) {
  const max = hojeISO();
  const escolhido = !!(valor.ini || valor.fim);
  const mudar = (campo: keyof Intervalo, v: string) => {
    if (v && !dataValida(v)) return;
    aoMudar({ ...valor, [campo]: v });
  };
  return (
    <div className="inline-flex flex-wrap items-center gap-2 text-sm" data-testid={testid}>
      <Icone nome="date_range" tamanho={18} />
      <label className="flex items-center gap-1.5"><span style={corTexto2}>De</span>
        <input type="date" className="controle text-sm" min={INICIO_DADOS} max={valor.fim || max} value={valor.ini}
          onChange={(e) => mudar("ini", e.target.value)} aria-label="Data inicial" />
      </label>
      <label className="flex items-center gap-1.5"><span style={corTexto2}>até</span>
        <input type="date" className="controle text-sm" min={valor.ini || INICIO_DADOS} max={max} value={valor.fim}
          onChange={(e) => mudar("fim", e.target.value)} aria-label="Data final" />
      </label>
      {escolhido
        ? <button type="button" className="text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => aoMudar(SEM_INTERVALO)}>Limpar ({rotuloPadrao})</button>
        : <span className="text-xs" style={corTexto2}>{rotuloPadrao}</span>}
    </div>
  );
}
