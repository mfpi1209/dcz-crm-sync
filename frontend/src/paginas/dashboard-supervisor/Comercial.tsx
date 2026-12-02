import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useState, type ReactNode } from "react";
import { api } from "../../api";
import { NOMES_TELAS_NOVAS } from "../../telas";
import { item } from "../../menu";
import { decimal1, numero } from "../dashboard/formato";
import { VisualFunil } from "../dashboard/Funil";
import { GraficoLinha, type Serie } from "../dashboard/Grafico";
import type { Funil } from "../dashboard/tipos";
import type { Kpi, LinhaRanking, MediaPar, RespSupervisor } from "./tipos";

/**
 * Painel do Supervisor Comercial (categoria "Supervisor Comercial"), como
 * loadDashboardSupervisor (static/js/dashboard_supervisor.js): uma chamada ao painel
 * (`/api/dashboard/supervisor`) e uma ao funil (`/api/kommo/funnel-live`), juntas, ao abrir
 * e a cada "Aplicar". Sem atualização periódica (a antiga também não tinha).
 */

const msg = (e: unknown, padrao: string) => (e instanceof Error && e.message ? e.message : padrao);

const pct = (v: number) => `${v > 0 ? "+" : ""}${decimal1(Number(v))}%`;

const rotuloDia = (iso: string) => {
  const m = /^\d{4}-(\d{2})-(\d{2})$/.exec(iso || "");
  return m ? `${m[2]}/${m[1]}` : iso;
};

export function PainelSupervisorComercial() {
  const [aplicado, setAplicado] = useState({ ini: "", fim: "" });
  const [rascunho, setRascunho] = useState({ ini: "", fim: "" });
  // Cada "Aplicar" busca de novo, mesmo com as mesmas datas.
  const [versao, setVersao] = useState(0);

  const painelQ = useQuery({
    queryKey: ["dashboard-supervisor", "painel", versao, aplicado.ini, aplicado.fim],
    retry: false,
    queryFn: async ({ signal }) => {
      const p = new URLSearchParams();
      if (aplicado.ini) p.set("dt_ini", aplicado.ini);
      if (aplicado.fim) p.set("dt_fim", aplicado.fim);
      const qs = p.toString();
      const r = await api<RespSupervisor>("/api/dashboard/supervisor" + (qs ? `?${qs}` : ""), { signal });
      if (!r.ok) throw new Error(r.error || "Não foi possível carregar o painel.");
      return r;
    },
  });
  const funilQ = useQuery({
    queryKey: ["dashboard-supervisor", "funil", versao],
    retry: false,
    queryFn: ({ signal }) => api<Funil>("/api/kommo/funnel-live", { signal }),
  });

  // Como a antiga: as datas mostradas passam a ser as do período que o servidor usou.
  const periodo = painelQ.data?.periodo;
  useEffect(() => {
    if (periodo?.dt_ini || periodo?.dt_fim) setRascunho({ ini: periodo.dt_ini ?? "", fim: periodo.dt_fim ?? "" });
  }, [periodo?.dt_ini, periodo?.dt_fim]);

  const d = painelQ.data;
  const ocupado = painelQ.isFetching || funilQ.isFetching;

  return (
    <div className="max-w-7xl flex flex-col gap-6">
      <header className="flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div>
          <h2 className="text-2xl">Painel Comercial</h2>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Visão consolidada da operação comercial.</p>
        </div>
        <form
          className="flex items-center gap-2 flex-wrap"
          onSubmit={(e) => {
            e.preventDefault();
            setAplicado(rascunho);
            setVersao((v) => v + 1);
          }}
        >
          <label className="sr-only" htmlFor="sc-ini">De</label>
          <input id="sc-ini" type="date" className="controle" value={rascunho.ini} onChange={(e) => setRascunho((r) => ({ ...r, ini: e.target.value }))} />
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>até</span>
          <label className="sr-only" htmlFor="sc-fim">Até</label>
          <input id="sc-fim" type="date" className="controle" value={rascunho.fim} onChange={(e) => setRascunho((r) => ({ ...r, fim: e.target.value }))} />
          <button type="submit" className="controle controle-primario" disabled={ocupado}>Aplicar</button>
        </form>
      </header>

      {painelQ.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>
          {msg(painelQ.error, "Não foi possível carregar o painel.")}
        </p>
      )}

      <Kpis d={d} carregando={painelQ.isPending} />

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4 lg:gap-6">
        <section className="cartao p-5 lg:col-span-2">
          <h3 className="text-base">Performance diária</h3>
          <p className="text-xs mt-0.5 mb-3" style={{ color: "var(--text-muted)" }}>
            Volume de leads e vendas no período (com comparativo de 1 ano atrás).
          </p>
          <Legenda
            itens={[
              { rotulo: "Leads", cor: "--grafico-2" },
              { rotulo: "Vendas", cor: "--grafico-4" },
              { rotulo: "Leads 1 ano atrás", cor: "--grafico-2", tracejada: true },
              { rotulo: "Vendas 1 ano atrás", cor: "--grafico-4", tracejada: true },
            ]}
          />
          <div className="h-[280px] w-full">
            <Performance d={d} />
          </div>
        </section>
        <div className="flex flex-col gap-4">
          <Media titulo="Média de leads por dia" m={d?.medias?.leads_dia} casas={1} />
          <Media titulo="Vendas no período" m={d?.medias?.vendas_total} casas={0} />
        </div>
      </div>

      <section className="cartao p-5">
        {funilQ.isPending ? (
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>Carregando funil…</p>
        ) : funilQ.isError ? (
          <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>{msg(funilQ.error, "Não foi possível carregar o funil.")}</p>
        ) : funilQ.data?.ok && funilQ.data.data ? (
          <VisualFunil dados={funilQ.data.data} />
        ) : (
          <p role="alert" className="text-sm" style={{ color: "var(--danger)" }}>
            {funilQ.data?.warming ? "Funil carregando (primeira carga). Clique em Aplicar daqui a pouco." : funilQ.data?.error || "Não foi possível carregar o funil."}
          </p>
        )}
      </section>

      <Ranking linhas={d?.ranking} campanha={d?.campanha?.nome} carregando={painelQ.isPending} />
      <Totais d={d} />
      <Atalhos />
    </div>
  );
}

function Legenda({ itens }: { itens: { rotulo: string; cor: string; tracejada?: boolean }[] }) {
  return (
    <ul className="flex items-center gap-3 flex-wrap text-[11px] mb-3" style={{ color: "var(--text-muted)" }}>
      {itens.map((i) => (
        <li key={i.rotulo} className="flex items-center gap-1.5">
          <span
            aria-hidden
            className="inline-block"
            style={i.tracejada ? { width: 14, borderTop: `2px dashed var(${i.cor})` } : { width: 10, height: 10, borderRadius: 999, background: `var(${i.cor})` }}
          />
          {i.rotulo}
        </li>
      ))}
    </ul>
  );
}

function Performance({ d }: { d: RespSupervisor | undefined }) {
  const p = d?.performance_diaria;
  const rotulos = useMemo(() => (p?.labels ?? []).map(rotuloDia), [p]);
  const series = useMemo<Serie[]>(
    () => [
      { rotulo: "Leads", dados: p?.leads ?? [], cor: "--grafico-2", semPontos: true },
      { rotulo: "Vendas", dados: p?.vendas ?? [], cor: "--grafico-4", semPontos: true },
      { rotulo: "Leads 1 ano atrás", dados: p?.leads_yoy ?? [], cor: "--grafico-2", tracejada: true, semPontos: true },
      { rotulo: "Vendas 1 ano atrás", dados: p?.vendas_yoy ?? [], cor: "--grafico-4", tracejada: true, semPontos: true },
    ],
    [p],
  );
  if (!d) return null;
  return <GraficoLinha rotulos={rotulos} series={series} maxRotulos={12} descricao="Leads e vendas por dia no período, com o comparativo de um ano atrás" />;
}

const KPIS: { chave: "novos_leads" | "vendas" | "aceites_pendentes" | "leads_parados"; titulo: string; icone: string; unidade: string }[] = [
  { chave: "novos_leads", titulo: "Novos leads", icone: "group_add", unidade: "no período" },
  { chave: "vendas", titulo: "Vendas", icone: "shopping_bag", unidade: "matrículas" },
  { chave: "aceites_pendentes", titulo: "Aceites pendentes", icone: "pending_actions", unidade: "na fila" },
  { chave: "leads_parados", titulo: "Leads parados", icone: "hourglass_empty", unidade: "+24h sem mover" },
];

function Kpis({ d, carregando }: { d: RespSupervisor | undefined; carregando: boolean }) {
  return (
    <div className="grid grid-cols-2 md:grid-cols-4 gap-3 lg:gap-4">
      {KPIS.map((k) => {
        const dado: Kpi | undefined = d?.kpis?.[k.chave];
        const delta = dado?.delta_pct;
        const sobe = (delta ?? 0) >= 0;
        return (
          <div key={k.chave} className="cartao p-4" aria-busy={carregando}>
            <div className="flex items-start justify-between gap-2 mb-2">
              <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--primary)" }}>{k.icone}</span>
              {delta != null && (
                <span className="inline-flex items-center gap-0.5 text-[11px] font-bold" style={{ color: sobe ? "var(--positivo)" : "var(--negativo)" }}>
                  <span className="material-symbols-outlined text-[14px]" aria-hidden>{sobe ? "trending_up" : "trending_down"}</span>
                  {pct(delta)}
                </span>
              )}
            </div>
            <p className="rotulo">{k.titulo}</p>
            <p className="text-2xl font-extrabold tabular-nums">{carregando ? "—" : numero(dado?.valor)}</p>
            <p className="text-[10px] mt-1" style={{ color: "var(--text-muted)" }}>{k.unidade}</p>
          </div>
        );
      })}
    </div>
  );
}

function Media({ titulo, m, casas }: { titulo: string; m: MediaPar | undefined; casas: number }) {
  const f = (v: unknown) =>
    m ? Number(v || 0).toLocaleString("pt-BR", { minimumFractionDigits: casas, maximumFractionDigits: casas }) : "—";
  return (
    <section className="cartao p-5" aria-label={titulo}>
      <p className="rotulo">{titulo}</p>
      <p className="text-3xl font-extrabold tabular-nums mt-1">{f(m?.atual)}</p>
      <dl className="mt-3 text-[11px] flex flex-col gap-1">
        <div className="flex justify-between"><dt style={{ color: "var(--text-muted)" }}>6 meses</dt><dd className="font-semibold tabular-nums">{f(m?.m6)}</dd></div>
        <div className="flex justify-between"><dt style={{ color: "var(--text-muted)" }}>1 ano</dt><dd className="font-semibold tabular-nums">{f(m?.y1)}</dd></div>
      </dl>
    </section>
  );
}

const TIERS: Record<string, { rotulo: string; cor: string }> = {
  supermeta: { rotulo: "SUPER", cor: "var(--aviso)" },
  meta: { rotulo: "META", cor: "var(--positivo)" },
  intermediaria: { rotulo: "INTER", cor: "var(--grafico-5)" },
  base: { rotulo: "BASE", cor: "var(--text-muted)" },
};
const tier = (t?: string) => TIERS[t ?? ""] ?? TIERS.base;

function Ranking({ linhas, campanha, carregando }: { linhas: LinhaRanking[] | undefined; campanha?: string; carregando: boolean }) {
  return (
    <section className="cartao overflow-hidden">
      <div className="px-5 py-4 flex items-center gap-2" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
        <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--aviso)" }}>leaderboard</span>
        <h3 className="text-base">Ranking dos consultores</h3>
        {campanha && <span className="ml-auto text-[11px]" style={{ color: "var(--text-muted)" }}>Campanha: {campanha}</span>}
      </div>
      <div className="overflow-x-auto">
        <table className="tabela-cartao" aria-label="Ranking dos consultores">
          <thead>
            <tr>
              <th className="text-left">Rank</th>
              <th className="text-left">Consultor</th>
              <th className="text-right">Vendas</th>
              <th className="text-right">Leads</th>
              <th className="text-right">Conversão</th>
              <th className="text-center">Status</th>
              <th className="text-left w-44">Progresso</th>
            </tr>
          </thead>
          <tbody>
            {!linhas?.length ? (
              <tr>
                <td colSpan={7} className="py-8 text-center" style={{ color: "var(--text-muted)" }}>
                  {carregando ? "Carregando…" : "Sem dados de consultores no período."}
                </td>
              </tr>
            ) : (
              linhas.map((r) => {
                const t = tier(r.tier);
                const prog = r.progresso || 0;
                return (
                  <tr key={`${r.posicao}-${r.nome}`}>
                    <td className="font-bold" style={{ color: "var(--primary)" }}>#{r.posicao}</td>
                    <td>{r.nome || "—"}</td>
                    <td className="text-right tabular-nums font-semibold">{numero(r.vendas)}</td>
                    <td className="text-right tabular-nums" style={{ color: "var(--text-muted)" }}>{numero(r.leads)}</td>
                    <td className="text-right tabular-nums font-semibold" style={{ color: "var(--positivo)" }}>{decimal1(r.conversao || 0)}%</td>
                    <td className="text-center">
                      <span className="inline-block px-2.5 py-0.5 rounded-full text-[10px] font-bold" style={{ color: t.cor, border: `1px solid ${t.cor}` }}>{t.rotulo}</span>
                    </td>
                    <td>
                      <div className="flex items-center gap-2">
                        <div className="flex-1 h-1.5 rounded-full overflow-hidden" aria-hidden style={{ background: "var(--surface-variant)" }}>
                          <div className="h-full" style={{ width: `${Math.min(100, prog)}%`, background: t.cor }} />
                        </div>
                        <span className="text-[10px] tabular-nums w-9 text-right" style={{ color: "var(--text-muted)" }}>{prog}%</span>
                      </div>
                      {(r.meta_target ?? 0) > 0 && <span className="text-[9px]" style={{ color: "var(--text-muted)" }}>Próx: {r.meta_target}</span>}
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}

const ICONES_STATUS: Record<string, string> = {
  Início: "rocket_launch",
  Construção: "construction",
  Aceleração: "bolt",
  "Meta batida": "verified",
  Encerrado: "flag",
  Aguardando: "schedule",
  "Em andamento": "play_circle",
};

function Totais({ d }: { d: RespSupervisor | undefined }) {
  const t = d?.totais;
  const metaPct = t?.meta_global_pct;
  const semMeta = metaPct == null;
  return (
    <div className="grid grid-cols-2 md:grid-cols-4 gap-3 lg:gap-4">
      <Cartao rotulo="Total de vendas">{d ? numero(t?.total_vendas) : "—"}</Cartao>
      <Cartao rotulo="Média por analista">{d ? decimal1(Number(t?.media_analista || 0)) : "—"}</Cartao>
      <Cartao rotulo="Meta global" sub={d ? (semMeta ? "Sem metas no período" : metaPct >= 100 ? "Meta atingida" : `Restam ${100 - metaPct}%`) : ""}>
        {d && !semMeta ? `${metaPct}%` : "—"}
      </Cartao>
      <section className="cartao p-5 flex flex-col" aria-label="Status da campanha">
        <div className="flex items-start justify-between">
          <p className="rotulo">Status da campanha</p>
          <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--aviso)" }}>
            {ICONES_STATUS[t?.status_campanha ?? ""] ?? ICONES_STATUS["Aceleração"]}
          </span>
        </div>
        <p className="text-2xl font-extrabold mt-2">{t?.status_campanha || "—"}</p>
        <p className="text-[10px] mt-auto pt-2" style={{ color: "var(--text-muted)" }}>{d?.campanha?.nome || d?.periodo?.label || ""}</p>
      </section>
    </div>
  );
}

function Cartao({ rotulo, sub, children }: { rotulo: string; sub?: string; children: ReactNode }) {
  return (
    <section className="cartao p-5" aria-label={rotulo}>
      <p className="rotulo">{rotulo}</p>
      <p className="text-3xl font-extrabold tabular-nums mt-2">{children}</p>
      {sub ? <p className="text-[11px] mt-1" style={{ color: "var(--text-muted)" }}>{sub}</p> : null}
    </section>
  );
}

const ATALHOS = [
  { pagina: "comercial_rgm", titulo: "RGM Comercial", texto: "Time + matrículas", icone: "groups" },
  { pagina: "kommo_sync", titulo: "Sync Comercial", texto: "Kommo", icone: "cloud_sync" },
  { pagina: "leads_parados", titulo: "Leads Parados", texto: "Sem movimentação", icone: "pause_circle" },
  { pagina: "distribuicao", titulo: "Distribuição", texto: "Roteamento de leads", icone: "share" },
  { pagina: "premiacao_admin", titulo: "Premiação", texto: "Metas e tiers", icone: "military_tech" },
];

function Atalhos() {
  return (
    <section className="cartao p-5">
      <h3 className="text-sm mb-3 flex items-center gap-2">
        <span className="material-symbols-outlined text-[18px]" aria-hidden style={{ color: "var(--primary)" }}>apps</span>
        Atalhos operacionais
      </h3>
      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-2">
        {ATALHOS.map((a) => (
          <a key={a.pagina} href={item(a.pagina, NOMES_TELAS_NOVAS).href} className="cartao-agente p-3 flex items-start gap-2">
            <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--primary)" }}>{a.icone}</span>
            <span className="flex flex-col">
              <span className="text-xs font-semibold">{a.titulo}</span>
              <span className="text-[10px]" style={{ color: "var(--text-muted)" }}>{a.texto}</span>
            </span>
          </a>
        ))}
      </div>
    </section>
  );
}
