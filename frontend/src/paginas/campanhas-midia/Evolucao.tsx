import { type ReactNode, useMemo, useState } from "react";
import { evolucaoPorGrao, fmtNum, fmtReais, type GraoEvolucao, type MetricaEvolucao, PERIODOS_EVOLUCAO, type ValorEvolucao, valorMetrica } from "./calculo";
import { PainelEvolucao } from "./Graficos";
import { Cartao, corTexto2, Segmentos, Variacao } from "./ui";

/**
 * Evolução (aba Hoje): leads e matrículas por dia, semana ou mês, com o período anterior tracejado.
 * Os painéis compartilham o mouse (o mesmo ponto aparece nos dois). Conversão = matrículas ÷ leads do mesmo período.
 * Com o gasto da Meta sincronizado, ganha "Investimento Meta" e "Custo por lead Meta" (gasto ÷ leads do CRM com origem Meta).
 */

const METRICAS: { valor: MetricaEvolucao; rotulo: string }[] = [
  { valor: "leads", rotulo: "Leads" }, { valor: "matriculas", rotulo: "Matrículas" },
  { valor: "leads_matriculas", rotulo: "Leads × Matrículas" }, { valor: "conversao", rotulo: "Conversão" },
];
const METRICAS_GASTO: { valor: MetricaEvolucao; rotulo: string }[] = [
  { valor: "gasto", rotulo: "Investimento Meta" }, { valor: "custo_lead", rotulo: "Custo por lead Meta" },
];
const VALORES: ValorEvolucao[] = ["leads", "matriculas", "conversao", "gasto", "custo_lead"];
const GRAOS: { valor: GraoEvolucao; rotulo: string }[] = [{ valor: "dia", rotulo: "Dia" }, { valor: "semana", rotulo: "Semana" }, { valor: "mes", rotulo: "Mês" }];
const NOME_GRAO: Record<GraoEvolucao, string> = { dia: "dia", semana: "semana", mes: "mês" };
const PAINEIS: Record<ValorEvolucao, { nome: string; cor: string }> = {
  leads: { nome: "Leads", cor: "--grafico-novos" },
  matriculas: { nome: "Matrículas", cor: "--positivo" },
  conversao: { nome: "Conversão", cor: "--canal-siaa" },
  gasto: { nome: "Investimento Meta", cor: "--canal-meta" },
  custo_lead: { nome: "Custo por lead Meta", cor: "--canal-meta" },
};
const inteiro = (v: number) => fmtNum(Math.round(v));
const pct = (v: number) => `${fmtNum(v, 1)}%`;
const reais = (v: number) => fmtReais(v, v >= 100);
const FORMATO: Record<ValorEvolucao, (v: number) => string> = { leads: inteiro, matriculas: inteiro, conversao: pct, gasto: reais, custo_lead: (v) => fmtReais(v) };
// eixo curto: "R$ 500", "1,5 mil"
const eixoReais = (v: number) => (Math.abs(v) >= 1000 ? `${fmtNum(v / 1000, v % 1000 ? 1 : 0)} mil` : `R$ ${fmtNum(Math.round(v))}`);
const EIXO: Partial<Record<ValorEvolucao, (v: number) => string>> = { gasto: eixoReais, custo_lead: eixoReais };

type Dia = { dia: string; leads: number; matriculas: number; gasto_meta?: number; leads_meta?: number };

export function Evolucao({ dias, acao }: { dias: Dia[]; acao?: ReactNode }) {
  const [metrica, setMetrica] = useState<MetricaEvolucao>("leads_matriculas");
  const [grao, setGrao] = useState<GraoEvolucao>("dia");
  const [foco, setFoco] = useState<number | null>(null);
  const { atual, anterior } = useMemo(() => evolucaoPorGrao(dias, grao), [dias, grao]);
  const rotulos = useMemo(() => atual.map((p) => p.rotulo), [atual]);
  const rotulosAnteriores = useMemo(() => anterior.map((p) => p?.rotulo ?? null), [anterior]);
  const comGasto = dias.some((d) => d.gasto_meta != null);
  const paineis: ValorEvolucao[] = metrica === "leads_matriculas" ? ["leads", "matriculas"] : [metrica];
  const series = useMemo(() => Object.fromEntries(VALORES.map((m) => [m, {
    atual: atual.map((p) => valorMetrica(p, m)), anterior: anterior.map((p) => valorMetrica(p, m)),
  }])) as Record<ValorEvolucao, { atual: (number | null)[]; anterior: (number | null)[] }>, [atual, anterior]);

  type Somavel = "leads" | "matriculas" | "gasto" | "leads_meta";
  const soma = (k: Somavel, l: typeof anterior) => l.reduce((a, p) => a + (p?.[k] ?? 0), 0);
  const temAnterior = anterior.some((p) => p);
  const tot = { leads: soma("leads", atual), matriculas: soma("matriculas", atual), gasto: soma("gasto", atual), leads_meta: soma("leads_meta", atual) };
  const ant = { leads: soma("leads", anterior), matriculas: soma("matriculas", anterior), gasto: soma("gasto", anterior), leads_meta: soma("leads_meta", anterior) };
  const varPct = (a: number, b: number) => (temAnterior && b ? ((a - b) / b) * 100 : null);
  const conv = tot.leads ? (tot.matriculas / tot.leads) * 100 : null;
  const convAnt = ant.leads ? (ant.matriculas / ant.leads) * 100 : null;
  const cpl = tot.leads_meta ? tot.gasto / tot.leads_meta : null;
  const cplAnt = ant.leads_meta ? ant.gasto / ant.leads_meta : null;
  const pico = (k: ValorEvolucao) => {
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
  ] : principal === "custo_lead" ? [
    // custo subir é ruim: a seta continua mostrando só a direção, sem cor de bom/ruim
    { rotulo: "Custo por lead do período", valor: fmtReais(cpl), extra: <Variacao pct={temAnterior && cpl != null && cplAnt ? ((cpl - cplAnt) / cplAnt) * 100 : null} compacta />, testid: "evolucao-total" },
    { rotulo: "Período anterior", valor: cplAnt == null || !temAnterior ? "—" : fmtReais(cplAnt), testid: "evolucao-media" },
    { rotulo: "Leads Meta no CRM", valor: inteiro(tot.leads_meta), extra: <span className="text-xs" style={corTexto2}>{fmtReais(tot.gasto, true)} investidos</span>, testid: "evolucao-pico" },
  ] : principal === "gasto" ? [
    { rotulo: "Investido no período", valor: fmtReais(tot.gasto, true), extra: <Variacao pct={varPct(tot.gasto, ant.gasto)} compacta />, testid: "evolucao-total" },
    { rotulo: `Média por ${nomeG}`, valor: fmtReais(atual.length ? tot.gasto / atual.length : 0, true), testid: "evolucao-media" },
    { rotulo: `Pico (${nomeG})`, valor: pico("gasto") ? fmtReais(pico("gasto")!.v, true) : "—", extra: <span className="text-xs" style={corTexto2}>{pico("gasto")?.r}</span>, testid: "evolucao-pico" },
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
        {principal === "gasto" || principal === "custo_lead"
          ? <>Só Meta Ads: gasto da conta de anúncios pela API da Meta; custo por lead = gasto ÷ leads do CRM com origem Meta no mesmo período. </>
          : <>Todas as origens. </>}
        {janela.charAt(0).toUpperCase() + janela.slice(1)} (dados desde 01/10/2026). A linha cheia é o período atual; a tracejada, os {PERIODOS_EVOLUCAO[grao]} {grao === "mes" ? "meses" : `${nomeG}s`} anteriores.
        {" "}{principal === "gasto" || principal === "custo_lead" ? "Gasto pelo dia da entrega do anúncio." : "Leads pelo dia de entrada; matrículas pelo dia da matrícula."}{grao !== "dia" ? ` O último ${nomeG} ainda está em andamento.` : ""}
      </p>
      <div className="flex flex-wrap items-center gap-x-6 gap-y-2 text-xs">
        <span className="flex items-center gap-2"><span style={corTexto2}>Métrica</span><Segmentos rotulo="Métrica" valor={metrica} aoMudar={(v) => { setMetrica(v); setFoco(null); }} opcoes={comGasto ? [...METRICAS, ...METRICAS_GASTO] : METRICAS} /></span>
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
              formato={FORMATO[m]} formatoEixo={EIXO[m]} rotulosAnteriores={rotulosAnteriores} foco={foco} aoFocar={setFoco}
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
