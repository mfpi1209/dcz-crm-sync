import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { rotuloPeriodo } from "./dashboard/formato";
import { EvolucaoRemat } from "./rematricula/Evolucao";
import type { Evolucao as RespTimeline } from "./dashboard/tipos";

/**
 * Rematrícula (página `rematricula`). Mesmos dados da tela antiga (templates/partials/_rematricula.html +
 * static/js/rematricula.js): `GET /api/dashboard/ciclos-distinct?tipo=rematricula` (uma vez; o ciclo salvo em
 * `dash_ciclo_v2` vale se ainda existe, senão o mais recente) e, com o ciclo definido, duas séries de
 * `GET /api/dashboard/timeline?granularity=...&scope=rematricula` (mensal, com clique no mês para ver os dias, e diária).
 * Só consulta; sem atualização periódica. A seção "Fila SIAA" (iframe) já está oculta na antiga e não foi migrada.
 */
export const CHAVE_CICLO = "dash_ciclo_v2";
const POS = "Pós-Graduação";

interface CicloRemat {
  nome: string;
  rematricula?: number | null;
  total?: number | null;
}

function lerSalvo(): string | null {
  try {
    return localStorage.getItem(CHAVE_CICLO);
  } catch {
    return null;
  }
}
function salvarCiclo(c: string) {
  try {
    if (c) localStorage.setItem(CHAVE_CICLO, c);
    else localStorage.removeItem(CHAVE_CICLO);
  } catch {
    /* sem armazenamento: só não lembra o ciclo */
  }
}

const numero = (n: number) => n.toLocaleString("pt-BR");
const msg = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha ao carregar");

export function urlTimeline(gran: "month" | "day", f: { ciclo: string; nivel: string }, de: string, ate: string): string {
  const p = new URLSearchParams({ granularity: gran, scope: "rematricula" });
  if (f.nivel) p.set("nivel", f.nivel);
  if (f.ciclo) p.set("ciclo", f.ciclo);
  if (de) p.set("from", de);
  if (ate) p.set("to", ate);
  return `/api/dashboard/timeline?${p.toString()}`;
}

function pedir<T>(url: string, signal: AbortSignal) {
  return api<T>(url, { signal });
}

export function Rematricula() {
  const ciclosQ = useQuery({
    queryKey: ["rematricula", "ciclos"],
    retry: false,
    staleTime: Infinity,
    queryFn: ({ signal }) => {
      const limite = typeof AbortSignal.any === "function" ? AbortSignal.any([signal, AbortSignal.timeout(45000)]) : signal;
      return pedir<CicloRemat[]>("/api/dashboard/ciclos-distinct?tipo=rematricula", limite);
    },
  });
  const ciclos = useMemo(() => (Array.isArray(ciclosQ.data) ? ciclosQ.data : []), [ciclosQ.data]);

  const [cicloEsc, setCicloEsc] = useState<string | null>(null);
  const [nivel, setNivel] = useState("");
  const [de, setDe] = useState("");
  const [ate, setAte] = useState("");
  const [drill, setDrill] = useState<{ chave: string; periodo: string; de: string; ate: string } | null>(null);

  const prontos = !ciclosQ.isPending;
  const abertura = useMemo(() => {
    const salvo = lerSalvo();
    const nomes = ciclos.map((c) => c.nome);
    return salvo && nomes.includes(salvo) ? salvo : (ciclos[0]?.nome ?? "");
  }, [ciclos]);
  const ciclo = cicloEsc ?? abertura;
  const chave = JSON.stringify([ciclo, nivel, de, ate]);
  const detalhe = drill && drill.chave === chave ? drill : null;

  // O ciclo aplicado fica salvo para a próxima vez (como o _rematFilters da antiga).
  useEffect(() => {
    if (prontos) salvarCiclo(ciclo);
  }, [prontos, ciclo]);

  const f = { ciclo, nivel };
  const mensalQ = useQuery({
    queryKey: ["rematricula", "mensal", chave, detalhe?.periodo ?? ""],
    enabled: prontos,
    retry: false,
    queryFn: ({ signal }) =>
      detalhe ? pedir<RespTimeline>(urlTimeline("day", f, detalhe.de, detalhe.ate), signal) : pedir<RespTimeline>(urlTimeline("month", f, de, ate), signal),
  });
  const diarioQ = useQuery({
    queryKey: ["rematricula", "diario", chave],
    enabled: prontos,
    retry: false,
    queryFn: ({ signal }) => pedir<RespTimeline>(urlTimeline("day", f, de, ate), signal),
  });

  const posOnly = nivel === POS;
  const rotuloSerie = posOnly ? "Veteranos" : "Rematrículas concluídas";

  const mensal = mensalQ.data;
  const periodosM = mensal?.periods ?? [];
  const granM = detalhe ? "day" : "month";
  const rotulosM = useMemo(() => periodosM.map((p) => rotuloPeriodo(p, granM)), [periodosM, granM]);
  const dadosM = mensal && !mensal.error ? (mensal.series?.rematricula ?? []) : undefined;

  const diario = diarioQ.data;
  const periodosD = diario?.periods ?? [];
  const rotulosD = useMemo(() => periodosD.map((p) => rotuloPeriodo(p, "day")), [periodosD]);
  const remat = diario && !diario.error ? (diario.series?.rematricula ?? []) : undefined;

  const total = remat ? remat.reduce((a, b) => a + (Number(b) || 0), 0) : null;
  const diasComDado = remat ? remat.filter((v) => Number(v) > 0).length : 0;
  const pico = remat ? (remat.length ? Math.max(...remat.map((v) => Number(v) || 0)) : 0) : null;
  const media = total != null ? (diasComDado ? Math.round(total / diasComDado) : 0) : null;
  const faixaD = diario?.range ? `${diario.range.from} → ${diario.range.to}` : "";
  const partesSub = [ciclo ? `ciclo ${ciclo}` : "", diario?.range?.from && diario.range.to ? `${diario.range.from} → ${diario.range.to}` : ""].filter(Boolean);
  const subHero = partesSub.length ? partesSub.join(" · ") : "rematrículas no ciclo · data de matrícula";
  const faixaM = mensal?.range ? `${mensal.range.from} → ${mensal.range.to}` : "";
  const periodoM = detalhe ? detalhe.periodo : [ciclo ? `Ciclo ${ciclo}` : "", faixaM].filter(Boolean).join(" · ");

  function abrirMes(i: number) {
    const periodo = periodosM[i];
    if (!periodo || detalhe) return;
    const [y, m] = periodo.split("-");
    const ultimo = new Date(parseInt(y, 10), parseInt(m, 10), 0).getDate();
    setDrill({ chave, periodo, de: `${y}-${m}-01`, ate: `${y}-${m}-${String(ultimo).padStart(2, "0")}` });
  }

  const erroCiclos = ciclosQ.isError;
  const erroM = mensalQ.isError ? msg(mensalQ.error) : mensal?.error ? mensal.error : null;
  const erroD = diarioQ.isError ? msg(diarioQ.error) : diario?.error ? diario.error : null;
  const campo = "controle min-w-[10rem]";
  const rot = "rotulo block mb-1.5";

  return (
    <div className="max-w-7xl flex flex-col gap-6">
      <p className="text-[10px] font-bold uppercase tracking-[0.2em] flex items-center gap-1.5" style={{ color: "var(--primary)" }}>
        <span className="material-symbols-outlined text-[12px]" aria-hidden>school</span>
        Acadêmico · Rematrícula
      </p>
      <section className="cartao overflow-hidden" aria-label="Rematrículas concluídas">
        <div className="px-5 py-4" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
          <h2 className="text-sm flex items-center gap-2">
            <span className="material-symbols-outlined text-base" aria-hidden style={{ color: "var(--positivo)" }}>task_alt</span>
            Rematrículas concluídas (novo ciclo)
          </h2>
          <p className="text-[11px] mt-1 max-w-3xl" style={{ color: "var(--text-muted)" }}>
            Alunos que <strong>efetivaram rematrícula</strong> no ciclo selecionado (<strong>Graduação EAD · empresa 12</strong>), pela <strong>data de matrícula</strong> no relatório de matriculados (Bases
            Matriculados do Disparador). Inadimplência e fila de campanha ficam em seções separadas.
          </p>
        </div>
        <div className="p-4 flex flex-wrap items-end gap-4" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
          <label>
            <span className={rot}>Ciclo destino</span>
            <select className={campo} value={ciclo} onChange={(e) => setCicloEsc(e.target.value)} title="Contagem entre parênteses = rematrículas Graduação EAD (empresa 12)">
              {ciclosQ.isPending ? (
                <option value="">Carregando…</option>
              ) : erroCiclos ? (
                <option value="">Erro ao carregar ciclos</option>
              ) : (
                <>
                  <option value="">Todos os ciclos</option>
                  {ciclos.map((c) => {
                    const r = c.rematricula ?? c.total;
                    return (
                      <option key={c.nome} value={c.nome}>
                        {c.nome}
                        {r != null ? ` (${numero(Number(r))} rematr.)` : ""}
                      </option>
                    );
                  })}
                </>
              )}
            </select>
          </label>
          <label>
            <span className={rot}>Nível</span>
            <select className={campo} value={nivel} onChange={(e) => setNivel(e.target.value)}>
              <option value="">Todos os níveis</option>
              <option value="Graduação">Graduação</option>
              <option value={POS}>Pós-Graduação</option>
            </select>
          </label>
          <label>
            <span className={rot}>De</span>
            <input type="date" className="controle" value={de} onChange={(e) => setDe(e.target.value)} />
          </label>
          <label>
            <span className={rot}>Até</span>
            <input type="date" className="controle" value={ate} onChange={(e) => setAte(e.target.value)} />
          </label>
          <button
            type="button"
            className="text-[11px] px-2 py-2"
            style={{ color: "var(--text-muted)" }}
            onClick={() => {
              setDe("");
              setAte("");
            }}
          >
            Limpar datas
          </button>
        </div>
        {erroCiclos && (
          <p role="alert" className="px-5 pt-4 text-sm" style={{ color: "var(--negativo)" }}>
            Não foi possível carregar os ciclos: {msg(ciclosQ.error)}
          </p>
        )}
        <div className="p-5 grid grid-cols-1 sm:grid-cols-3 gap-4" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
          <div className="rounded-xl p-4" style={{ border: "1px solid var(--positivo)" }}>
            <p className="rotulo">Rematrículas no ciclo</p>
            <p className="text-3xl font-bold font-mono mt-1" data-teste="hero-total">{total == null ? "—" : numero(total)}</p>
            <p className="text-[11px] mt-1" style={{ color: "var(--text-muted)" }}>{subHero}</p>
          </div>
          <div className="rounded-xl p-4" style={{ border: "1px solid var(--border-subtle)" }}>
            <p className="rotulo">Média / dia</p>
            <p className="text-2xl font-bold font-mono mt-1" data-teste="hero-media">{media == null ? "—" : `${numero(media)}/dia`}</p>
          </div>
          <div className="rounded-xl p-4" style={{ border: "1px solid var(--border-subtle)" }}>
            <p className="rotulo">Pico diário</p>
            <p className="text-2xl font-bold font-mono mt-1" style={{ color: "var(--positivo)" }} data-teste="hero-pico">{pico == null ? "—" : numero(pico)}</p>
          </div>
        </div>
        <div className="px-5 py-4 flex flex-wrap items-center justify-between gap-4">
          <h3 className="text-xs flex items-center gap-2">
            <span className="material-symbols-outlined text-sm" aria-hidden style={{ color: "var(--positivo)" }}>show_chart</span>
            Evolução mensal
          </h3>
          <div className="flex items-center gap-2 flex-wrap">
            {detalhe && (
              <button type="button" className="controle" onClick={() => setDrill(null)}>
                <span className="material-symbols-outlined text-sm" aria-hidden>arrow_back</span> Voltar
              </button>
            )}
            {ciclo && <span className="text-[10px] px-2.5 py-1 rounded-full" style={{ color: "var(--primary)", border: "1px solid var(--primary)" }}>Ciclo {ciclo}</span>}
            <span className="text-[10px] font-mono" style={{ color: "var(--text-muted)" }}>{periodoM}</span>
          </div>
        </div>
        <div className="px-5 pb-5">
            <EvolucaoRemat titulo="Evolução mensal" icone="show_chart" rotulos={rotulosM} dados={dadosM} serie={rotuloSerie} erro={erroM} carregando={mensalQ.isFetching} aoClicar={detalhe ? undefined : abrirMes} />
          {!detalhe && <p className="text-[11px] mt-3" style={{ color: "var(--text-muted)" }}>Clique em um mês para ver os dias.</p>}
        </div>
        <div className="px-5 py-4 flex flex-wrap items-center justify-between gap-4" style={{ borderTop: "1px solid var(--border-subtle)" }}>
          <h3 className="text-xs flex items-center gap-2">
            <span className="material-symbols-outlined text-sm" aria-hidden style={{ color: "var(--positivo)" }}>calendar_today</span>
            Evolução diária
          </h3>
          <span className="text-[10px] font-mono" style={{ color: "var(--text-muted)" }}>{[ciclo ? `Ciclo ${ciclo}` : "", faixaD].filter(Boolean).join(" · ")}</span>
        </div>
        <div className="px-5 pb-5">
            <EvolucaoRemat titulo="Evolução diária" icone="calendar_today" rotulos={rotulosD} dados={remat} serie={rotuloSerie} erro={erroD} carregando={diarioQ.isFetching} />
        </div>
      </section>
    </div>
  );
}
