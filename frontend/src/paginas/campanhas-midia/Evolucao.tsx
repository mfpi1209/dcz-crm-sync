import { type ReactNode, useMemo, useState } from "react";
import { evolucaoPorGrao, fmtNum, type GraoEvolucao, type MetricaEvolucao, PERIODOS_EVOLUCAO, valorMetrica } from "./calculo";
import { PainelEvolucao } from "./Graficos";
import { Cartao, corTexto2, Segmentos, Variacao } from "./ui";

/**
 * Evolução (aba Hoje): leads e matrículas por dia, semana ou mês, com o período anterior tracejado.
 * Os painéis compartilham o mouse (o mesmo ponto aparece nos dois). Conversão = matrículas ÷ leads do mesmo período.
 */

const METRICAS: { valor: MetricaEvolucao; rotulo: string }[] = [
  { valor: "leads", rotulo: "Leads" }, { valor: "matriculas", rotulo: "Matrículas" },
  { valor: "leads_matriculas", rotulo: "Leads × Matrículas" }, { valor: "conversao", rotulo: "Conversão" },
];
const GRAOS: { valor: GraoEvolucao; rotulo: string }[] = [{ valor: "dia", rotulo: "Dia" }, { valor: "semana", rotulo: "Semana" }, { valor: "mes", rotulo: "Mês" }];
const NOME_GRAO: Record<GraoEvolucao, string> = { dia: "dia", semana: "semana", mes: "mês" };
const PAINEIS: Record<"leads" | "matriculas" | "conversao", { nome: string; cor: string }> = {
  leads: { nome: "Leads", cor: "--grafico-novos" },
  matriculas: { nome: "Matrículas", cor: "--positivo" },
  conversao: { nome: "Conversão", cor: "--canal-siaa" },
};
const inteiro = (v: number) => fmtNum(Math.round(v));
const pct = (v: number) => `${fmtNum(v, 1)}%`;

export function Evolucao({ dias, acao }: { dias: { dia: string; leads: number; matriculas: number }[]; acao?: ReactNode }) {
  const [metrica, setMetrica] = useState<MetricaEvolucao>("leads_matriculas");
  const [grao, setGrao] = useState<GraoEvolucao>("dia");
  const [foco, setFoco] = useState<number | null>(null);
  const { atual, anterior } = useMemo(() => evolucaoPorGrao(dias, grao), [dias, grao]);
  const rotulos = useMemo(() => atual.map((p) => p.rotulo), [atual]);
  const rotulosAnteriores = useMemo(() => anterior.map((p) => p?.rotulo ?? null), [anterior]);
  const paineis = metrica === "leads_matriculas" ? (["leads", "matriculas"] as const) : ([metrica] as const);
  const series = useMemo(() => Object.fromEntries((["leads", "matriculas", "conversao"] as const).map((m) => [m, {
    atual: atual.map((p) => valorMetrica(p, m)), anterior: anterior.map((p) => valorMetrica(p, m)),
  }])) as Record<"leads" | "matriculas" | "conversao", { atual: (number | null)[]; anterior: (number | null)[] }>, [atual, anterior]);

  const soma = (k: "leads" | "matriculas", l: typeof anterior) => l.reduce((a, p) => a + (p?.[k] ?? 0), 0);
  const temAnterior = anterior.some((p) => p);
  const tot = { leads: soma("leads", atual), matriculas: soma("matriculas", atual) };
  const ant = { leads: soma("leads", anterior), matriculas: soma("matriculas", anterior) };
  const varPct = (a: number, b: number) => (temAnterior && b ? ((a - b) / b) * 100 : null);
  const conv = tot.leads ? (tot.matriculas / tot.leads) * 100 : null;
  const convAnt = ant.leads ? (ant.matriculas / ant.leads) * 100 : null;
  const pico = (k: "leads" | "matriculas" | "conversao") => {
    let melhor: { v: number; r: string } | null = null;
    atual.forEach((p) => { const v = valorMetrica(p, k); if (v != null && (!melhor || v > melhor.v)) melhor = { v, r: p.rotulo }; });
    return melhor as { v: number; r: string } | null;
  };
  const principal = metrica === "leads_matriculas" ? null : metrica;
  const nomeG = NOME_GRAO[grao];

  type Tile = { rotulo: string; valor: string; extra?: ReactNode; testid: string };
  const tiles: Tile[] = principal == null ? [
    { rotulo: "Leads no período", valor: inteiro(tot.leads), extra: <Variacao pct={varPct(tot.leads, ant.leads)} compacta />, testid: "evolucao-total-leads" },
    { rotulo: "Matrículas no período", valor: inteiro(tot.matriculas), extra: <Variacao pct={varPct(tot.matriculas, ant.matriculas)} compacta />, testid: "evolucao-total-matriculas" },
    { rotulo: "Conversão do período", valor: conv == null ? "—" : pct(conv), extra: <Variacao pct={temAnterior && conv != null && convAnt ? ((conv - convAnt) / convAnt) * 100 : null} compacta />, testid: "evolucao-conversao" },
  ] : principal === "conversao" ? [
    { rotulo: "Conversão do período", valor: conv == null ? "—" : pct(conv), testid: "evolucao-total" },
    { rotulo: "Período anterior", valor: convAnt == null || !temAnterior ? "—" : pct(convAnt), testid: "evolucao-media" },
    { rotulo: `Pico (${nomeG})`, valor: pico("conversao") ? pct(pico("conversao")!.v) : "—", extra: <span className="text-xs" style={corTexto2}>{pico("conversao")?.r}</span>, testid: "evolucao-pico" },
  ] : [
    { rotulo: "Total no período", valor: inteiro(tot[principal]), extra: <Variacao pct={varPct(tot[principal], ant[principal])} compacta />, testid: "evolucao-total" },
    { rotulo: `Média por ${nomeG}`, valor: fmtNum(atual.length ? tot[principal] / atual.length : 0, 1), testid: "evolucao-media" },
    { rotulo: `Pico (${nomeG})`, valor: pico(principal) ? inteiro(pico(principal)!.v) : "—", extra: <span className="text-xs" style={corTexto2}>{pico(principal)?.r}</span>, testid: "evolucao-pico" },
  ];

  const janela = { dia: "últimos 30 dias", semana: "últimas 12 semanas", mes: "últimos 12 meses" }[grao];
  return (
    <Cartao titulo="Evolução" icone="show_chart" acao={acao} testid="evolucao">
      <p className="text-xs -mt-2" style={corTexto2} data-testid="evolucao-explica">
        Todas as origens, {janela} (dados desde 01/10/2026). A linha cheia é o período atual; a tracejada, os {PERIODOS_EVOLUCAO[grao]} {grao === "mes" ? "meses" : `${nomeG}s`} anteriores.
        Leads pelo dia de entrada; matrículas pelo dia da matrícula.{grao !== "dia" ? ` O último ${nomeG} ainda está em andamento.` : ""}
      </p>
      <div className="flex flex-wrap items-center gap-x-6 gap-y-2 text-xs">
        <span className="flex items-center gap-2"><span style={corTexto2}>Métrica</span><Segmentos rotulo="Métrica" valor={metrica} aoMudar={(v) => { setMetrica(v); setFoco(null); }} opcoes={METRICAS} /></span>
        <span className="flex items-center gap-2"><span style={corTexto2}>Granularidade</span><Segmentos rotulo="Granularidade" valor={grao} aoMudar={(v) => { setGrao(v); setFoco(null); }} opcoes={GRAOS} /></span>
        <span className="flex items-center gap-4" style={corTexto2}>
          <span className="flex items-center gap-1.5"><span className="inline-block w-4 h-0.5" style={{ background: "var(--text-secondary)" }} />Atual</span>
          <span className="flex items-center gap-1.5"><span className="inline-block w-4" style={{ borderTop: "2px dashed var(--grafico-texto-fraco)" }} />Período anterior</span>
        </span>
      </div>
      {paineis.map((m) => (
        <div key={m} className="flex flex-col gap-1">
          <span className="flex items-center gap-1.5 text-xs font-semibold"><span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: `var(${PAINEIS[m].cor})` }} />{PAINEIS[m].nome}</span>
          <div className={paineis.length > 1 ? "h-40" : "h-64"} data-testid={`evolucao-painel-${m}`}>
            <PainelEvolucao rotulos={rotulos} atual={series[m].atual} anterior={series[m].anterior} cor={PAINEIS[m].cor} nome={PAINEIS[m].nome}
              formato={m === "conversao" ? pct : inteiro} rotulosAnteriores={rotulosAnteriores} foco={foco} aoFocar={setFoco}
              descricao={`${PAINEIS[m].nome} por ${nomeG}, ${janela}, com o período anterior`} />
          </div>
        </div>
      ))}
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        {tiles.map((t) => (
          <div key={t.testid} className="rounded-xl p-3" style={{ background: "var(--surface-variant)" }}>
            <div className="text-xs" style={corTexto2}>{t.rotulo}</div>
            <div className="flex items-baseline gap-2">
              <span className="text-xl font-bold tabular-nums" data-testid={t.testid}>{t.valor}</span>
              {t.extra}
            </div>
          </div>
        ))}
      </div>
      {!temAnterior && <p className="text-xs" style={corTexto2}>Ainda não há período anterior completo para comparar: os dados começam em 01/10/2026.</p>}
    </Cartao>
  );
}
