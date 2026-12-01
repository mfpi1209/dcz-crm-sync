import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { api } from "../../api";
import { item } from "../../menu";
import { NOMES_TELAS_NOVAS } from "../../telas";
import { juntarPolos, numero } from "../dashboard/formato";
import type { CicloDistinto } from "../dashboard/tipos";
import type { Serie } from "../dashboard/Grafico";
import { GraficoBarrasEmpilhadas } from "./GraficoBarras";
import type { RespAlunos, RespDistribuicao, RespInadimplencia, RespLinhaDoTempo } from "./tipos";

/**
 * Painel do Supervisor Acadêmico (categoria "Supervisor Acadêmico"), como
 * loadDashboardSupervisorAcademico (static/js/dashboard_supervisor_academico.js).
 * Ao abrir: ciclos-distinct e, com o ciclo escolhido, students, lista-alunos/latest,
 * distribuicao e timeline. "Aplicar" (e trocar o ciclo) busca os quatro de novo.
 */

const CHAVE_CICLO = "dsa_ciclo_v2";
const msg = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha ao carregar");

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

const MESES = ["Jan", "Fev", "Mar", "Abr", "Mai", "Jun", "Jul", "Ago", "Set", "Out", "Nov", "Dez"];
function rotuloPeriodo(p: string): string {
  const m = /^(\d{4})-(\d{2})$/.exec(p);
  if (m) return `${MESES[parseInt(m[2], 10) - 1]}/${m[1].slice(2)}`;
  const d = /^(\d{4})-(\d{2})-(\d{2})$/.exec(p);
  if (d) return `${d[3]}/${d[2]}`;
  return p;
}

const GRANS: { v: "day" | "week" | "month"; t: string }[] = [
  { v: "day", t: "Diário" },
  { v: "week", t: "Semanal" },
  { v: "month", t: "Mensal" },
];

const soma = (a?: number[]) => (a ?? []).reduce((x, y) => x + (Number(y) || 0), 0);

export function PainelSupervisorAcademico() {
  const distintosQ = useQuery({
    queryKey: ["dashboard-supervisor", "ciclos"],
    retry: false,
    staleTime: Infinity,
    queryFn: ({ signal }) => api<CicloDistinto[]>("/api/dashboard/ciclos-distinct", { signal }),
  });
  const distintos = Array.isArray(distintosQ.data) ? distintosQ.data : [];

  // Rascunho dos selects; só vale para as buscas depois de "Aplicar" (ou de trocar o ciclo).
  const [rascunho, setRascunho] = useState({ ciclo: "", nivel: "" });
  const [aplicado, setAplicado] = useState<{ ciclo: string; nivel: string } | null>(null);
  const [versao, setVersao] = useState(0);
  const [gran, setGran] = useState<"day" | "week" | "month">("month");

  // Abertura: ciclo salvo, se ainda existe; senão o mais recente (primeiro da lista).
  const aberturaPronta = !distintosQ.isPending;
  useEffect(() => {
    if (!aberturaPronta || aplicado) return;
    const nomes = distintos.map((c) => c.nome);
    const salvo = lerSalvo();
    const ciclo = salvo && nomes.includes(salvo) ? salvo : (distintos[0]?.nome ?? "");
    setRascunho({ ciclo, nivel: "" });
    setAplicado({ ciclo, nivel: "" });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [aberturaPronta]);

  const f = aplicado;
  const base = (extra: Record<string, string> = {}) => {
    const p = new URLSearchParams(extra);
    if (f?.nivel) p.set("nivel", f.nivel);
    if (f?.ciclo) p.set("ciclo", f.ciclo);
    const qs = p.toString();
    return qs ? "?" + qs : "";
  };
  const chaveF = [versao, f?.ciclo, f?.nivel];

  const alunosQ = useQuery({
    queryKey: ["dashboard-supervisor", "alunos", ...chaveF],
    enabled: !!f,
    retry: false,
    queryFn: ({ signal }) => api<RespAlunos>("/api/dashboard/students" + base(), { signal }),
  });
  const inadQ = useQuery({
    queryKey: ["dashboard-supervisor", "inadimplencia", ...chaveF],
    enabled: !!f,
    retry: false,
    queryFn: ({ signal }) => api<RespInadimplencia>("/api/lista-alunos/latest" + base(), { signal }),
  });
  const distQ = useQuery({
    queryKey: ["dashboard-supervisor", "distribuicao", versao, !!f],
    enabled: !!f,
    retry: false,
    queryFn: ({ signal }) => api<RespDistribuicao>("/api/distribuicao", { signal }),
  });
  const tempoQ = useQuery({
    queryKey: ["dashboard-supervisor", "timeline", ...chaveF, gran],
    enabled: !!f,
    retry: false,
    queryFn: ({ signal }) => api<RespLinhaDoTempo>("/api/dashboard/timeline?" + new URLSearchParams({ granularity: gran, ...(f?.nivel ? { nivel: f.nivel } : {}), ...(f?.ciclo ? { ciclo: f.ciclo } : {}) }).toString(), { signal }),
  });

  const aplicar = (r: { ciclo: string; nivel: string }) => {
    salvarCiclo(r.ciclo);
    setAplicado(r);
    setVersao((v) => v + 1);
  };

  const ocupado = alunosQ.isFetching || inadQ.isFetching || distQ.isFetching || tempoQ.isFetching;

  return (
    <div className="max-w-7xl flex flex-col gap-6">
      <header className="flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div>
          <h2 className="text-2xl">Painel Acadêmico</h2>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Matrículas, inadimplência e fila de atendimento.</p>
        </div>
        <form
          className="flex items-center gap-2 flex-wrap"
          onSubmit={(e) => {
            e.preventDefault();
            aplicar(rascunho);
          }}
        >
          <span className="text-[11px] font-mono px-3 py-1.5 rounded-lg" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border-subtle)", color: "var(--text-muted)" }}>
            {Snapshot(inadQ.data, inadQ.isPending && !!f)}
          </span>
          <label className="sr-only" htmlFor="sa-ciclo">Ciclo</label>
          <select
            id="sa-ciclo"
            className="controle"
            value={rascunho.ciclo}
            onChange={(e) => {
              const r = { ...rascunho, ciclo: e.target.value };
              setRascunho(r);
              aplicar(r);
            }}
          >
            <option value="">Todos os ciclos</option>
            {distintos.map((c) => (
              <option key={c.nome} value={c.nome}>
                {c.nome}
                {c.total != null ? ` (${numero(c.total)})` : ""}
              </option>
            ))}
          </select>
          <label className="sr-only" htmlFor="sa-nivel">Nível</label>
          <select id="sa-nivel" className="controle" value={rascunho.nivel} onChange={(e) => setRascunho({ ...rascunho, nivel: e.target.value })}>
            <option value="">Todos os níveis</option>
            <option value="Graduação">Graduação</option>
            <option value="Pós-Graduação">Pós-Graduação</option>
          </select>
          <button type="submit" className="controle controle-primario" disabled={!f || ocupado}>Aplicar</button>
        </form>
      </header>

      {distintosQ.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>Não foi possível carregar os ciclos: {msg(distintosQ.error)}</p>
      )}

      <Kpis alunos={alunosQ} inad={inadQ} dist={distQ} />

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4 lg:gap-6">
        <section className="cartao p-5 lg:col-span-2">
          <div className="flex flex-wrap items-start justify-between gap-3 mb-3">
            <div>
              <h3 className="text-base">Evolução de matrículas</h3>
              <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>Volume de matrículas no tempo, por tipo.</p>
            </div>
            <div className="flex items-center gap-1" role="group" aria-label="Granularidade">
              {GRANS.map((g) => (
                <button key={g.v} type="button" className={`controle${gran === g.v ? " controle-primario" : ""}`} aria-pressed={gran === g.v} onClick={() => setGran(g.v)}>
                  {g.t}
                </button>
              ))}
            </div>
          </div>
          {tempoQ.isError ? (
            <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>Não foi possível carregar a evolução: {msg(tempoQ.error)}</p>
          ) : (
            <Linha dados={tempoQ.data} />
          )}
        </section>
        <Fila dist={distQ} />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4 lg:gap-6">
        <Polos q={alunosQ} />
        <Situacoes q={alunosQ} />
      </div>
    </div>
  );
}

function Snapshot(d: RespInadimplencia | undefined, carregando: boolean): string {
  if (carregando) return "Carregando…";
  if (d?.ok && d.has_data && d.snapshot) return `${d.snapshot.uploaded_at ?? ""} · ${numero(d.snapshot.row_count)} registros`;
  return "Sem snapshot";
}

type Q<T> = ReturnType<typeof useQuery<T>>;

function Kpis({ alunos, inad, dist }: { alunos: Q<RespAlunos>; inad: Q<RespInadimplencia>; dist: Q<RespDistribuicao> }) {
  const a = alunos.data;
  const sit = a?.by_situacao ?? {};
  const pega = (...nomes: string[]) => nomes.map((n) => sit[n]).find((v) => v) || 0;
  const emCurso = pega("Em Curso", "EM CURSO", "em curso");
  const concluintes = pega("Concluído", "Concluido", "CONCLUIDO", "CONCLUÍDO");
  const remats = a?.totals?.rematricula || 0;
  const total = a?.grand_total || 0;

  const i = inad.data;
  let inadValor = "—";
  let inadSub = "";
  if (i) {
    if (!i.ok || !i.has_data) inadSub = "sem snapshot";
    else {
      const n = i.inadimplentes || 0;
      const t = i.total_alunos || 0;
      const p = i.pct_inadimplencia ?? (t > 0 ? (n / t) * 100 : 0);
      inadValor = numero(n);
      inadSub = t > 0 ? `${p.toLocaleString("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })}% de ${numero(t)}` : "—";
    }
  }
  const d = dist.data;
  const ativos = (d?.distribuicao ?? []).filter((x) => x.status === "Ativo").length;

  const cartoes = [
    { t: "Matriculados", v: a ? numero(emCurso) : "—", s: a ? "Em curso" : "", ic: "school", erro: alunos.error },
    { t: "Inadimplentes", v: inadValor, s: inadSub, ic: "account_balance_wallet", erro: inad.error },
    { t: "Rematrículas", v: a ? numero(remats) : "—", s: a ? (total > 0 ? `${((remats / total) * 100).toLocaleString("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })}% do total` : "—") : "", ic: "autorenew", erro: null },
    { t: "Fila de atendimento", v: d ? numero(d.fila_atendimento ?? 0) : "—", s: d ? `${ativos} distribuidores ativos` : dist.isError ? "serviço fora" : "", ic: "group", erro: dist.error },
    { t: "Concluintes", v: a ? numero(concluintes) : "—", s: a ? "No snapshot" : "", ic: "workspace_premium", erro: null },
  ];
  return (
    <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-5 gap-3 lg:gap-4">
      {cartoes.map((c) => (
        <div key={c.t} className="cartao p-4">
          <span className="material-symbols-outlined text-[20px] mb-2 block" aria-hidden style={{ color: "var(--primary)" }}>{c.ic}</span>
          <p className="rotulo">{c.t}</p>
          <p className="text-2xl font-extrabold tabular-nums">{c.v}</p>
          <p className="text-[10px] mt-1" style={{ color: "var(--text-muted)" }}>{c.s}</p>
          {c.erro ? <p role="alert" className="text-[11px] mt-1" style={{ color: "var(--danger)" }}>{msg(c.erro)}</p> : null}
        </div>
      ))}
    </div>
  );
}

const SERIES_INFO = [
  { chave: "novos", rotulo: "Calouros", cor: "--grafico-2" },
  { chave: "rematricula", rotulo: "Rematrículas", cor: "--grafico-3" },
  { chave: "regresso", rotulo: "Regresso", cor: "--grafico-4" },
  { chave: "recompra", rotulo: "Recompra", cor: "--grafico-5" },
] as const;

function Linha({ dados }: { dados: RespLinhaDoTempo | undefined }) {
  const periodos = dados?.periods;
  const s = dados?.series;
  const rotulos = useMemo(() => (periodos ?? []).map(rotuloPeriodo), [periodos]);
  const series = useMemo<Serie[]>(() => SERIES_INFO.map((i) => ({ rotulo: i.rotulo, dados: s?.[i.chave] ?? [], cor: i.cor })), [s]);
  return (
    <>
      <ul className="flex flex-wrap items-center gap-4 mb-3 text-[11px]" style={{ color: "var(--text-muted)" }}>
        {SERIES_INFO.map((i) => (
          <li key={i.chave} className="flex items-center gap-1.5">
            <span aria-hidden className="inline-block rounded-full" style={{ width: 10, height: 10, background: `var(${i.cor})` }} />
            {i.rotulo}
            <span className="font-bold tabular-nums" style={{ color: "var(--text)" }}>{dados ? numero(soma(s?.[i.chave])) : "—"}</span>
          </li>
        ))}
      </ul>
      <div className="h-[260px] w-full">
        {dados ? <GraficoBarrasEmpilhadas rotulos={rotulos} series={series} descricao="Matrículas por período e tipo" /> : null}
      </div>
    </>
  );
}

function Fila({ dist }: { dist: Q<RespDistribuicao> }) {
  const d = dist.data;
  const captura = d?.fila_atendimento ?? 0;
  const atendidos = (d?.distribuicao ?? []).reduce((a, x) => a + (parseInt(String(x.fila)) || 0), 0);
  const max = Math.max(captura, atendidos, 50);
  return (
    <div className="flex flex-col gap-4">
      <section className="cartao p-5">
        <h3 className="rotulo flex items-center gap-2">
          <span className="material-symbols-outlined text-[18px]" aria-hidden style={{ color: "var(--primary)" }}>queue</span>
          Fila de atendimento
        </h3>
        <p className="text-[10px] mb-3" style={{ color: "var(--text-muted)" }}>Leads aguardando contato.</p>
        <div className="flex items-center justify-between text-xs mb-1.5">
          <span className="font-bold">CAPTURA</span>
          <span className="text-base font-extrabold tabular-nums" style={{ color: "var(--positivo)" }}>{d ? numero(captura) : "—"}</span>
        </div>
        <div className="h-1.5 rounded-full overflow-hidden" aria-hidden style={{ background: "var(--surface-variant)" }}>
          <div className="h-full" style={{ width: `${d ? Math.min(100, Math.round((captura / max) * 100)) : 0}%`, background: "var(--positivo)" }} />
        </div>
        <div className="pt-4 mt-4 flex items-center justify-between" style={{ borderTop: "1px solid var(--border-subtle)" }}>
          <div>
            <p className="rotulo">Total atendidos</p>
            <p className="text-[10px]" style={{ color: "var(--text-muted)" }}>Em distribuidores ativos</p>
          </div>
          <p className="text-2xl font-extrabold tabular-nums">{d ? numero(atendidos) : "—"}</p>
        </div>
        {dist.isError && <p role="alert" className="text-[11px] mt-2" style={{ color: "var(--danger)" }}>Não foi possível carregar a fila: {msg(dist.error)}</p>}
      </section>
      {ATALHOS.map((a) => (
        <a key={a.pagina} href={item(a.pagina, NOMES_TELAS_NOVAS).href} className="cartao-agente p-4 flex items-center justify-between gap-3">
          <span>
            <span className="block rotulo">Acesso rápido</span>
            <span className="block text-sm font-bold">{a.titulo}</span>
          </span>
          <span className="material-symbols-outlined text-[22px]" aria-hidden style={{ color: "var(--primary)" }}>{a.icone}</span>
        </a>
      ))}
    </div>
  );
}

const ATALHOS = [
  { pagina: "distribuicao", titulo: "Distribuição Acadêmica", icone: "share" },
  { pagina: "feedback", titulo: "Feedback Acadêmico", icone: "forum" },
  { pagina: "inadimplencia", titulo: "Inadimplência", icone: "account_balance_wallet" },
  { pagina: "recadastros", titulo: "Recadastros", icone: "how_to_reg" },
];

function Polos({ q }: { q: Q<RespAlunos> }) {
  const ranking = juntarPolos(q.data?.by_polo);
  const max = Math.max(...ranking.map(([, v]) => v), 1);
  return (
    <section className="cartao overflow-hidden self-start w-full">
      <h3 className="text-base flex items-center gap-2 px-5 pt-5 pb-3">
        <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--primary)" }}>location_on</span>
        Matrículas por polo
      </h3>
      <div className="overflow-auto max-h-[360px]">
        <table className="tabela-cartao" aria-label="Matrículas por polo">
          <thead>
            <tr>
              <th className="text-center w-10">#</th>
              <th className="text-left">Polo</th>
              <th className="text-right">Total</th>
              <th className="text-left w-40"><span className="sr-only">Proporção</span></th>
            </tr>
          </thead>
          <tbody>
            {ranking.length ? (
              ranking.map(([nome, total], i) => (
                <tr key={nome}>
                  <td className="text-center text-xs" style={{ color: "var(--text-muted)" }}>{i + 1}</td>
                  <td className="text-xs font-medium">{nome}</td>
                  <td className="text-right font-mono font-semibold text-xs tabular-nums">{numero(total)}</td>
                  <td>
                    <div className="h-2 rounded-full overflow-hidden" aria-hidden style={{ background: "var(--surface-variant)" }}>
                      <div className="h-full rounded-full" style={{ width: `${Math.round((total / max) * 100)}%`, background: "var(--primary)" }} />
                    </div>
                  </td>
                </tr>
              ))
            ) : (
              <tr>
                <td colSpan={4} className="py-5 text-center text-xs" style={{ color: "var(--text-muted)" }}>
                  {q.isError ? `Erro: ${msg(q.error)}` : q.isPending ? "—" : "Sem dados"}
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}

const COR_SIT: Record<string, string> = {
  "Em Curso": "var(--positivo)",
  Cancelado: "var(--negativo)",
  Trancado: "var(--aviso)",
  Transferido: "var(--grafico-5)",
  Concluído: "var(--destaque)",
  Concluido: "var(--destaque)",
};

function Situacoes({ q }: { q: Q<RespAlunos> }) {
  const itens = Object.entries(q.data?.by_situacao ?? {});
  return (
    <section className="cartao p-5">
      <h3 className="text-base flex items-center gap-2 mb-3">
        <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--grafico-5)" }}>school</span>
        Por situação
      </h3>
      {q.isError ? (
        <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>Erro ao carregar: {msg(q.error)}</p>
      ) : !itens.length ? (
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>{q.isPending ? "—" : "Sem dados"}</p>
      ) : (
        <div className="grid grid-cols-2 gap-3">
          {itens.map(([k, v]) => (
            <div key={k} className="rounded-xl p-3" style={{ background: "var(--surface-variant)" }}>
              <p className="text-[10px] font-bold uppercase tracking-wider" style={{ color: COR_SIT[k] ?? "var(--text-secondary)" }}>{k}</p>
              <p className="text-xl font-extrabold tabular-nums mt-1" style={{ color: COR_SIT[k] ?? "var(--text-secondary)" }}>{numero(v)}</p>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
