import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useMemo, useState } from "react";
import {
  B, baixar, Cartao, centavos, ComoUsar, DetalheMetrica, emReais, GraficoFin, type Livre, nomeMetrica, nulo, req, SeloNatureza, naturezaDe,
  Tabela, textoErro, valorMetrica,
} from "./comum";
import { Bolhas, Cascata, Estado, KpiDestaque, MapaCalor, SeloEscopo } from "./graficos";
import { TUTORIAL_MODULO } from "./tutoriais";
import { SimulacaoRapida } from "./SimRapida";
import { Cobertura, Configuracoes, Importacao, Metricas, Pendencias, Repasses } from "../Financeiro";
import { Qualidade } from "../FinanceiroDashboards";
import { FinanceiroSimulador } from "../FinanceiroSimulador";

/**
 * Módulo de Inteligência Financeira, redesenho de 10/12/2026: sete áreas em uma página só
 * (as três rotas antigas abrem aqui, cada uma na sua área). Os números vêm prontos de
 * /api/financeiro/dash/<visão> (financeiro/painel.py); a tela só organiza e desenha.
 * Desconhecido nunca vira zero: aparece "sem dados" com o motivo.
 */

export type Area = "visao" | "vida" | "rentabilidade" | "marketing" | "receitas" | "simuladores" | "admin";
const AREAS: [Area, string, string][] = [
  ["visao", "Visão geral", "space_dashboard"], ["vida", "Vida útil do aluno", "timeline"], ["rentabilidade", "Rentabilidade", "paid"],
  ["marketing", "Marketing", "campaign"], ["receitas", "Receitas e despesas", "account_balance_wallet"], ["simuladores", "Simuladores", "tune"],
  ["admin", "Administração", "settings"],
];
type Filtros = Record<string, string>;
type Perm = Record<string, boolean>;

const mesesAtras = (n: number) => {
  const d = new Date();
  d.setDate(1);
  d.setMonth(d.getMonth() - n);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
};
const rot = (c: string) => String(c).slice(0, 7);
const num = (v: unknown) => (nulo(v) ? null : Number(v));

function useDash(visao: string, filtros: Filtros, fresh: number, dim?: string | null, ativo = true) {
  const params = { ...filtros, ...(dim ? { dim } : {}) };
  return useQuery({
    queryKey: ["financeiro", "dash", visao, params, fresh], enabled: ativo,
    queryFn: () => req(`${B}/dash/${visao}?${new URLSearchParams({ ...params, ...(fresh ? { fresh: "1" } : {}) })}`).then((j) => j.data as Livre),
  });
}

/** Página única do módulo. `area` vem da rota antiga (financeiro, financeiro_dashboards, financeiro_simulador). */
export function ModuloFinanceiro({ area: inicial }: { area?: Area }) {
  const status = useQuery({ queryKey: ["financeiro", "status"], queryFn: () => req(`${B}/status`) });
  const perm: Perm = status.data?.permissoes || {};
  const gerencial = !!(perm.financeiro_dashboards || perm.financeiro_consultar);
  const pode: Record<Area, boolean> = {
    visao: gerencial, vida: gerencial, rentabilidade: gerencial, marketing: gerencial,
    receitas: !!(perm.financeiro_consultar || perm.financeiro_conciliar || perm.financeiro_regras),
    simuladores: !!perm.financeiro_simulador,
    admin: !!(perm.financeiro_importar || perm.financeiro_conciliar || perm.financeiro_regras || perm.financeiro_reprocessar || perm.financeiro_consultar),
  };
  const daUrl = new URLSearchParams(window.location.search).get("area") as Area | null;
  const [area, setArea] = useState<Area>(daUrl || inicial || "visao");
  const visiveis = AREAS.filter(([k]) => pode[k]);
  useEffect(() => {   // área sem permissão (ou rota antiga de operador): cai na primeira que pode
    if (status.data && !pode[area] && visiveis.length) setArea(visiveis[0][0]);
  }, [status.data]); // eslint-disable-line react-hooks/exhaustive-deps
  const trocar = (a: Area) => {
    setArea(a);
    const u = new URL(window.location.href);
    u.searchParams.set("area", a);
    window.history.replaceState(null, "", u);
  };
  const [filtros, setFiltros] = useState<Filtros>({ de: mesesAtras(5), ate: mesesAtras(0) });
  const [fresh, setFresh] = useState(0);
  const [detalhe, setDetalhe] = useState<{ titulo: string; m: Livre } | null>(null);
  const abrir = (titulo: string, m: Livre | null | undefined) => m && setDetalhe({ titulo, m });
  const comFiltro = ["visao", "vida", "rentabilidade", "marketing"].includes(area);

  return (
    <div className="max-w-7xl mx-auto flex flex-col gap-4">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-2xl font-headline font-extrabold">Inteligência Financeira</h1>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Quanto custa trazer um aluno, quanto ele deixa e quando o investimento volta.</p>
        </div>
      </header>
      {status.isError && <Estado erro={textoErro(status.error)} />}
      {status.data && !status.data.instalado && <Estado vazio="O módulo financeiro ainda não foi instalado neste banco." />}
      {status.isLoading && <Estado carregando />}
      {status.data?.instalado && (
        <>
          <nav className="fin-areas" aria-label="Áreas do financeiro">
            {visiveis.map(([k, t, ic]) => (
              <button key={k} type="button" aria-current={area === k ? "page" : undefined} onClick={() => trocar(k)}>
                <span className="material-symbols-outlined" aria-hidden="true">{ic}</span>{t}
              </button>
            ))}
          </nav>
          {comFiltro && <BarraFiltros valor={filtros} aoAplicar={(f) => { setFiltros(f); setFresh(0); }} aoRecalcular={() => setFresh(Date.now())}
            exportar={area === "visao" ? "executiva" : area === "vida" ? "permanencia" : area === "rentabilidade" ? "rentabilidade" : "canal"} />}
          <ComoUsar pagina={TUTORIAL_MODULO} aba={area} nomeAba={AREAS.find(([k]) => k === area)?.[1]} />
          {area === "visao" && <AreaVisao filtros={filtros} fresh={fresh} abrir={abrir} irPara={trocar} />}
          {area === "vida" && <AreaVida filtros={filtros} fresh={fresh} abrir={abrir} />}
          {area === "rentabilidade" && <AreaRentabilidade filtros={filtros} fresh={fresh} abrir={abrir} />}
          {area === "marketing" && <AreaMarketing filtros={filtros} fresh={fresh} abrir={abrir} />}
          {area === "receitas" && <AreaReceitas perm={perm} filtros={filtros} fresh={fresh} parametros={status.data.parametros || {}} recarregar={() => status.refetch()} />}
          {area === "simuladores" && <AreaSimuladores />}
          {area === "admin" && <AreaAdmin perm={perm} parametros={status.data.parametros || {}} recarregar={() => status.refetch()} filtros={filtros} abrir={abrir} />}
        </>
      )}
      {detalhe && <DetalheMetrica titulo={detalhe.titulo} m={detalhe.m} aoFechar={() => setDetalhe(null)} />}
    </div>
  );
}

// ── filtros ────────────────────────────────────────────────────────────────
const AVANCADOS: [string, string][] = [["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"], ["nivel", "Nível"],
  ["instituicao_codigo", "Instituição"], ["campanha", "Campanha"]];

function BarraFiltros({ valor, aoAplicar, aoRecalcular, exportar }: {
  valor: Filtros; aoAplicar: (f: Filtros) => void; aoRecalcular: () => void; exportar: string;
}) {
  const [v, setV] = useState<Filtros>(valor);
  const [mais, setMais] = useState(AVANCADOS.some(([k]) => valor[k]));
  const [erro, setErro] = useState<string | null>(null);
  const opcoes = useQuery({ queryKey: ["financeiro", "opcoes"], enabled: mais, staleTime: 600000,
    queryFn: async () => (await req(`${B}/opcoes`)).data as Record<string, string[]> });
  const set = (k: string, x: string) => setV((o) => ({ ...o, [k]: x }));
  const ativos = AVANCADOS.filter(([k]) => valor[k]).length + (valor.canal ? 1 : 0);
  const limpo = () => { const f: Filtros = {}; Object.entries(v).forEach(([k, x]) => { if (x && x.trim()) f[k] = x.trim(); }); return f; };
  return (
    <form className="cartao p-3 flex flex-col gap-3" onSubmit={(e) => { e.preventDefault(); aoAplicar(limpo()); }} aria-label="Filtros">
      <div className="fin-filtros">
        <label><span className="rotulo">Matrículas de</span><input type="month" className="controle" value={v.de || ""} onChange={(e) => set("de", e.target.value)} /></label>
        <label><span className="rotulo">até</span><input type="month" className="controle" value={v.ate || ""} onChange={(e) => set("ate", e.target.value)} /></label>
        <label title="Os valores consideram o que aconteceu até esta data"><span className="rotulo">Dados até</span>
          <input type="date" className="controle" value={v.data_corte || ""} onChange={(e) => set("data_corte", e.target.value)} /></label>
        <label><span className="rotulo">Canal</span>
          <select className="controle" value={v.canal || ""} onChange={(e) => set("canal", e.target.value)}>
            {[["", "todos"], ["google", "Google"], ["meta", "Meta"], ["outra", "Outra origem"], ["nao_atribuido", "Não atribuído"], ["sem_atribuicao", "Sem atribuição"]]
              .map(([a, b]) => <option key={a} value={a}>{b}</option>)}
          </select></label>
        <button type="button" className="controle" aria-expanded={mais} onClick={() => setMais(!mais)}>
          {mais ? "Menos filtros" : "Mais filtros"}{ativos ? ` (${ativos})` : ""}</button>
        <div className="flex gap-2 ml-auto">
          <button type="submit" className="controle controle-primario">Aplicar</button>
          <button type="button" className="controle" title="Calcula de novo agora, sem esperar o cache de 5 minutos" onClick={aoRecalcular}>Recalcular</button>
          <button type="button" className="controle" title="Baixa a tabela desta área em CSV" onClick={() => {
            setErro(null);
            baixar(`${B}/dash/${exportar}/exportar?${new URLSearchParams(valor)}`, undefined, `financeiro_${exportar}.csv`).catch((e) => setErro(textoErro(e)));
          }}>CSV</button>
        </div>
      </div>
      {mais && (
        <div className="fin-filtros">
          {AVANCADOS.map(([k, r]) => (
            <label key={k}><span className="rotulo">{r}</span>
              <input className="controle" list={`fin-op-${k}`} value={v[k] || ""} placeholder={opcoes.isLoading ? "carregando…" : "todos (digite para buscar)"}
                onChange={(e) => set(k, e.target.value)} />
              <datalist id={`fin-op-${k}`}>{(opcoes.data?.[k] || []).map((o) => <option key={o} value={o} />)}</datalist>
            </label>
          ))}
          {ativos > 0 && <button type="button" className="controle" onClick={() => { const f = { de: v.de, ate: v.ate, data_corte: v.data_corte || "" }; setV(f); aoAplicar(Object.fromEntries(Object.entries(f).filter(([, x]) => x))); }}>Limpar filtros</button>}
        </div>
      )}
      {erro && <div className="caixa-aviso" data-tom="bad" role="alert">{erro}</div>}
    </form>
  );
}

type Abrir = (titulo: string, m: Livre | null | undefined) => void;
type PropsArea = { filtros: Filtros; fresh: number; abrir: Abrir };

/** Avisos do motor em uma linha + detalhes recolhidos (em vez de uma caixa longa). */
function Cobertura1({ d }: { d?: Livre }) {
  const av: string[] = d?.avisos || [];
  if (!av.length) return null;
  return (
    <details className="caixa-aviso" data-tom="warn">
      <summary className="cursor-pointer text-sm font-semibold">Alguns números usam estimativa ou estão sem dados ({av.length}). Ver o porquê</summary>
      <ul className="mt-2 text-sm list-disc pl-5">{av.map((a) => <li key={a}>{a}</li>)}</ul>
    </details>
  );
}

// ── 1. Visão geral ─────────────────────────────────────────────────────────
function AreaVisao({ filtros, fresh, abrir, irPara }: PropsArea & { irPara: (a: Area) => void }) {
  const q = useDash("executiva", filtros, fresh);
  const d = q.data;
  if (q.isLoading || q.isError || !d) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  const t = d.total, i = t.indicadores, c = t.custos_centavos, tc = t.totais_centavos, v = d.comparacao?.indicadores || {};
  if (!t.matriculas_validas) return <Estado vazio="Nenhuma matrícula confirmada neste período com estes filtros."
    acao={<p className="text-xs" style={{ color: "var(--text-muted)" }}>Amplie o período, limpe os filtros ou sincronize as matrículas em Administração.</p>} />;
  const ev: Livre[] = d.evolucao || [];
  const pm: Livre[] = d.por_mes_pagamento || [];
  const pb = d.payback_referencia;
  const kpi = (k: string, titulo: string, extra: Livre = {}) => (
    <KpiDestaque titulo={titulo} m={i[k]} variacao={v[k]} aoClicar={() => abrir(titulo, i[k])} {...extra} />
  );
  return (
    <div className="flex flex-col gap-5">
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Matrículas de {rot(d.coorte_de)} a {rot(d.coorte_ate)}, dados até {d.data_corte}. Setas comparam com {rot(d.comparacao.coorte_de)}–{rot(d.comparacao.coorte_ate)} na mesma maturidade
        ({d.comparacao.matriculas_validas} matrículas).
      </p>
      <div className="fin-kpis-destaque">
        <KpiDestaque destaque titulo="Matrículas confirmadas" texto={Number(t.matriculas_validas).toLocaleString("pt-BR")}
          sub={<>{t.matriculas_midia} vieram de mídia paga</>} />
        <KpiDestaque destaque titulo="Comissão reportada" texto={centavos(tc.comissao_reportada)} sub="o que a instituição diz que vai pagar" />
        <KpiDestaque destaque titulo="Repasse recebido (caixa)" texto={nulo(tc.repasse_caixa) ? "não conciliado" : centavos(tc.repasse_caixa)}
          sub={nulo(tc.repasse_caixa) ? <button type="button" className="underline" onClick={() => irPara("receitas")}>conciliar repasses</button> : "conferido no extrato"} />
        {kpi("resultado_apos_aquisicao", "Resultado após aquisição", { destaque: true })}
      </div>
      <div className="fin-kpis">
        <KpiDestaque titulo="Investimento em aquisição" texto={!nulo(c.aquisicao_total) ? centavos(c.aquisicao_total) : !nulo(c.midia) ? centavos(c.midia) : "desconhecido"}
          sub={!nulo(c.aquisicao_total) ? `mídia ${centavos(c.midia)}` : !nulo(c.midia) ? "só mídia: faltam custos diretos e indiretos" : "lance os custos do mês"} />
        {kpi("cac_midia", "CAC de mídia", { inverso: true })}
        {kpi("cac_completo", "CAC operacional", { inverso: true })}
        {kpi("ltv_bruto_realizado", "LTV realizado (caixa)")}
        {kpi("ltv_contribuicao_realizado", "LTV de contribuição (caixa)")}
        {kpi("ltv_cac", "LTV / CAC")}
        {kpi("permanencia_academica_atual", "Permanência")}
        <KpiDestaque titulo="Payback" m={pb?.metrica} sub={pb ? `coorte ${rot(pb.coorte)} (a mais madura)` : undefined}
          aoClicar={pb?.metrica ? () => abrir("Payback", pb.metrica) : undefined} />
      </div>
      <Cobertura1 d={d} />
      <div className="grid gap-5 lg:grid-cols-2">
        <Cartao titulo="Matrículas por mês" nota="Mês em que a matrícula foi confirmada (coorte).">
          <GraficoFin tipo="bar" formato="numero" descricao="Matrículas por coorte" rotulos={ev.map((x) => rot(x.coorte))}
            series={[{ rotulo: "Matrículas", dados: ev.map((x) => x.matriculas) }]} />
        </Cartao>
        <Cartao titulo="CAC por mês" nota="Falha na linha = custo do mês não lançado (não é zero).">
          {ev.some((x) => !nulo(x.cac_midia) || !nulo(x.cac_completo)) ? (
            <GraficoFin descricao="CAC de mídia e operacional por coorte" rotulos={ev.map((x) => rot(x.coorte))}
              series={[{ rotulo: "CAC de mídia", dados: ev.map((x) => num(x.cac_midia)) }, { rotulo: "CAC operacional", dados: ev.map((x) => num(x.cac_completo)), tracejada: true }]} />
          ) : <Estado vazio="Nenhum mês do período tem custo de aquisição lançado. Lance o gasto de mídia em Receitas e despesas." />}
        </Cartao>
        <Cartao titulo="Receita, aquisição e contribuição por coorte" nota="Entrada até hoje de cada turma de matrícula, o que custou trazê-la e o que sobrou depois dos custos recorrentes.">
          <GraficoFin tipo="bar" descricao="Entrada, custo de aquisição e contribuição por coorte" rotulos={ev.map((x) => rot(x.coorte))} series={[
            { rotulo: "Entrada", dados: ev.map((x) => emReais(x.entrada_centavos)) },
            { rotulo: "Custo de aquisição", dados: ev.map((x) => emReais(x.custo_aquisicao_centavos)) },
            { rotulo: "Contribuição", dados: ev.map((x) => emReais(x.contribuicao_centavos)) },
          ]} />
        </Cartao>
        <Cartao titulo={<span className="flex flex-wrap items-center gap-2">Comissão e caixa por mês de pagamento <SeloEscopo global={d.escopo_por_mes_pagamento === "global"} /></span>}
          nota="Pelo mês em que o aluno pagou. Reportada = relatório da instituição; recebido = repasse conciliado.">
          <GraficoFin descricao="Comissão reportada, apurada e repasse por mês de pagamento" rotulos={pm.map((x) => x.mes)} series={[
            { rotulo: "Reportada", dados: pm.map((x) => emReais(x.comissao_reportada)) },
            { rotulo: "Apurada pela regra", dados: pm.map((x) => emReais(x.comissao_apurada)), tracejada: true },
            { rotulo: "Recebido", dados: pm.map((x) => emReais(x.repasse_alocado)) },
          ]} />
        </Cartao>
      </div>
      <Cartao titulo="Da entrada ao resultado" nota="Cada barra parte de onde a anterior terminou. Passo sem dado interrompe a cascata (nada vira zero).">
        <Cascata passos={d.cascata || []} />
      </Cartao>
    </div>
  );
}

// ── 2. Vida útil do aluno ──────────────────────────────────────────────────
function AreaVida({ filtros, fresh, abrir }: PropsArea) {
  const q = useDash("permanencia", filtros, fresh);
  const [metrica, setMetrica] = useState<"pagantes" | "academica">("pagantes");
  const [sel, setSel] = useState<string[]>([]);
  const [dim, setDim] = useState("modalidade");
  const seg = useDash("rentabilidade", filtros, fresh, dim);
  const cs: Livre[] = q.data?.coortes || [];
  useEffect(() => { setSel(cs.filter((c) => c.serie.length > 1).slice(-3).map((c) => c.coorte)); }, [q.data]); // eslint-disable-line react-hooks/exhaustive-deps
  if (q.isLoading || q.isError) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  if (!cs.length) return <Estado vazio="Sem matrículas no período para acompanhar a vida útil." />;
  const campo = metrica === "pagantes" ? "pagantes_por_mes_de_pagamento" : "permanencia_academica";
  const linhas = cs.map((c) => ({ coorte: c.coorte, n: c.matriculas_validas,
    celulas: c.serie.map((s: Livre) => ({ mes: s.mes, pct: s[campo]?.valor ?? null, motivo: s[campo]?.motivo })) }));
  const escolhidas = cs.filter((c) => sel.includes(c.coorte));
  const maior = escolhidas.reduce((m: Livre[], c) => (c.serie.length > m.length ? c.serie : m), []);
  return (
    <div className="flex flex-col gap-5">
      <Cobertura1 d={q.data} />
      <Cartao titulo="Mapa das coortes" nota="Cada linha é uma turma de matrícula; cada coluna, um mês de vida (M0 = mês da matrícula). Clique numa célula para ver a conta. Hachurado = sem dado (não é evasão)."
        acoes={<div className="fin-sub" role="group" aria-label="Medida do mapa">
          <button type="button" aria-pressed={metrica === "pagantes"} onClick={() => setMetrica("pagantes")}>Pagaram no mês</button>
          <button type="button" aria-pressed={metrica === "academica"} onClick={() => setMetrica("academica")}>Ativos (acadêmico)</button>
        </div>}>
        <MapaCalor linhas={linhas} aoClicar={(co, m) => {
          const s = cs.find((c) => c.coorte === co)?.serie.find((x: Livre) => x.mes === m);
          abrir(`${rot(co)} · ${m}`, s?.[campo]);
        }} />
      </Cartao>
      <Cartao titulo="Comparar coortes" nota="Escolha até três turmas de matrícula.">
        <div className="flex flex-wrap gap-2">
          {cs.map((c) => {
            const on = sel.includes(c.coorte);
            return <button key={c.coorte} type="button" className="controle" aria-pressed={on} style={on ? { borderColor: "var(--primary)", color: "var(--primary)" } : undefined}
              onClick={() => setSel((s) => (on ? s.filter((x) => x !== c.coorte) : [...s, c.coorte].slice(-3)))}>{rot(c.coorte)}</button>;
          })}
        </div>
        {escolhidas.length ? (
          <div className="grid gap-5 lg:grid-cols-2">
            <div><p className="rotulo mb-1">Curva de permanência ({metrica === "pagantes" ? "pagaram no mês" : "ativos"}, %)</p>
              <GraficoFin formato="numero" descricao="Curva de permanência por coorte" rotulos={maior.map((s) => s.mes)}
                series={escolhidas.map((c) => ({ rotulo: rot(c.coorte), dados: c.serie.map((s: Livre) => num(s[campo]?.valor)) }))} /></div>
            <div><p className="rotulo mb-1">Contribuição acumulada da coorte (R$; entrada quando faltam os custos recorrentes)</p>
              <GraficoFin descricao="Contribuição acumulada por coorte" rotulos={maior.map((s) => s.mes)}
                series={escolhidas.map((c) => ({ rotulo: rot(c.coorte), dados: c.serie.map((s: Livre) => emReais(s.contribuicao_acumulada_centavos ?? s.entrada_acumulada_centavos)) }))} /></div>
          </div>
        ) : <Estado vazio="Escolha ao menos uma coorte acima." />}
      </Cartao>
      <Cartao titulo="Situação e meses pagos por coorte" nota="Só entra o que está comprovado no SIAA; sem informação fica separado, nunca conta como saída.">
        <Tabela linhas={cs} colunas={[
          ["Coorte", (c) => rot(c.coorte)], ["Matrículas", (c) => c.matriculas_validas],
          ["Ativos", (c) => c.indicadores.permanencia_academica_atual?.contagens?.ativo ?? "—"],
          ["Saíram", (c) => c.indicadores.permanencia_academica_atual?.contagens?.inativo ?? "—"],
          ["Sem informação", (c) => c.indicadores.permanencia_academica_atual?.contagens?.desconhecido ?? "—"],
          ["Meses pagos por matrícula", (c) => <CelM m={c.indicadores.meses_pagos_medio} t="Meses pagos por matrícula" abrir={abrir} />],
          ["Nunca pagaram", (c) => <CelM m={c.indicadores.evasao_sem_pagamento} t="Nunca pagaram" abrir={abrir} />],
        ]} />
      </Cartao>
      <Cartao titulo="Permanência por segmento" acoes={<SeletorDim valor={dim} aoMudar={setDim} opcoes={[["modalidade", "Modalidade"], ["curso", "Curso"], ["polo", "Polo"], ["nivel", "Nível"]]} />}>
        {seg.isLoading ? <Estado carregando /> : (
          <Tabela linhas={((seg.data?.linhas || []) as Livre[]).slice(0, 30)} vazio="Sem dados para este segmento." colunas={[
            [nomeDim(dim), (l) => l.grupo], ["Matrículas", (l) => l.matriculas_validas],
            ["Permanência", (l) => <CelM m={l.indicadores.permanencia_academica_atual} t="Permanência" abrir={abrir} />],
            ["Meses pagos", (l) => <CelM m={l.indicadores.meses_pagos_medio} t="Meses pagos" abrir={abrir} />],
            ["Nunca pagaram", (l) => <CelM m={l.indicadores.evasao_sem_pagamento} t="Nunca pagaram" abrir={abrir} />],
          ]} />
        )}
      </Cartao>
    </div>
  );
}

/** Valor clicável de uma métrica numa tabela. */
function CelM({ m, t, abrir }: { m?: Livre | null; t: string; abrir: Abrir }) {
  if (!m) return <span style={{ color: "var(--text-muted)" }}>—</span>;
  return (
    <button type="button" className="tabular-nums hover:underline inline-flex items-center gap-1" onClick={() => abrir(t, m)}
      style={nulo(m.valor) ? { color: "var(--text-muted)" } : undefined} title={m.motivo || m.observacao}>
      {nulo(m.valor) ? "sem dados" : valorMetrica(m)}{m.natureza === "estimativa" && <SeloNatureza natureza={naturezaDe(m)} />}
    </button>
  );
}
const NOMES_DIM: Record<string, string> = { polo: "Polo", curso: "Curso", modalidade: "Modalidade", nivel: "Nível", instituicao_codigo: "Instituição",
  canal: "Canal", campanha: "Campanha", anuncio: "Anúncio" };
const nomeDim = (k: string) => NOMES_DIM[k] || k;
function SeletorDim({ valor, aoMudar, opcoes }: { valor: string; aoMudar: (k: string) => void; opcoes: [string, string][] }) {
  return (
    <div className="fin-sub" role="group" aria-label="Agrupar por">
      {opcoes.map(([k, t]) => <button key={k} type="button" aria-pressed={valor === k} onClick={() => aoMudar(k)}>{t}</button>)}
    </div>
  );
}

// ── 3. Rentabilidade ───────────────────────────────────────────────────────
const cacDe = (l: Livre) => num(l.indicadores.cac_completo?.valor) ?? num(l.indicadores.cac_midia?.valor);
const ltvDe = (l: Livre) => num(l.indicadores.ltv_contribuicao_realizado?.valor) ?? num(l.indicadores.ltv_bruto_realizado?.valor);

function AreaRentabilidade({ filtros, fresh, abrir }: PropsArea) {
  const [dim, setDim] = useState("polo");
  const q = useDash("rentabilidade", filtros, fresh, dim);
  const ex = useDash("executiva", filtros, fresh);
  const pb = useDash("payback", filtros, fresh);
  const [coorte, setCoorte] = useState<string>("");
  const linhas: Livre[] = q.data?.linhas || [];
  const pontos = useMemo(() => linhas.filter((l) => cacDe(l) !== null && ltvDe(l) !== null)
    .map((l) => ({ rotulo: l.grupo, x: cacDe(l)!, y: ltvDe(l)!, n: l.matriculas_validas })), [linhas]);
  const csPb: Livre[] = pb.data?.coortes || [];
  const c = csPb.find((x) => x.coorte === coorte) || csPb[0];
  return (
    <div className="flex flex-col gap-5">
      <Cartao titulo="Da entrada ao resultado (todo o recorte)" nota="Entrada, custos recorrentes, contribuição, custos de aquisição e resultado.">
        {ex.isLoading ? <Estado carregando /> : <Cascata passos={ex.data?.cascata || []} />}
      </Cartao>
      <Cartao titulo="CAC e LTV por segmento" acoes={<SeletorDim valor={dim} aoMudar={setDim} opcoes={[["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"], ["nivel", "Nível"], ["instituicao_codigo", "Instituição"]]} />}
        nota="LTV de contribuição quando há custos recorrentes; senão o LTV realizado. CAC operacional quando há custos de aquisição; senão o de mídia.">
        {q.isLoading ? <Estado carregando /> : q.isError ? <Estado erro={textoErro(q.error)} /> : !linhas.length ? <Estado vazio="Sem matrículas neste recorte." /> : (
          <div className="grid gap-5 lg:grid-cols-2">
            <GraficoFin tipo="bar" descricao="CAC e LTV por segmento (maiores volumes)" rotulos={linhas.slice(0, 12).map((l) => String(l.grupo).slice(0, 22))} series={[
              { rotulo: "CAC", dados: linhas.slice(0, 12).map(cacDe) }, { rotulo: "LTV", dados: linhas.slice(0, 12).map(ltvDe) },
            ]} altura={320} />
            {pontos.length ? <Bolhas pontos={pontos} /> : <Estado vazio="Para cruzar CAC e LTV é preciso: gasto de mídia lançado, matrículas atribuídas a canais e LTV conhecido (repasse conciliado). Veja o porquê no aviso acima." />}
          </div>
        )}
      </Cartao>
      <Cartao titulo="Curva de payback" nota="Contribuição acumulada da coorte contra o custo para trazê-la. O payback é o mês em que a linha cruza o custo."
        acoes={csPb.length ? <select className="controle" value={c?.coorte || ""} onChange={(e) => setCoorte(e.target.value)} aria-label="Coorte">
          {csPb.map((x) => <option key={x.coorte} value={x.coorte}>{rot(x.coorte)}</option>)}</select> : null}>
        {pb.isLoading ? <Estado carregando /> : !c ? <Estado vazio="Sem coortes no período." /> : (
          <>
            <GraficoFin descricao="Contribuição acumulada e custo de aquisição" rotulos={c.serie.map((s: Livre) => s.mes)} series={[
              { rotulo: "Contribuição acumulada", dados: c.serie.map((s: Livre) => emReais(s.contribuicao_acumulada_centavos)) },
              { rotulo: "Entrada acumulada", dados: c.serie.map((s: Livre) => emReais(s.entrada_acumulada_centavos)), tracejada: true },
              { rotulo: "Custo de aquisição", dados: c.serie.map(() => emReais(c.custo_aquisicao_centavos)) },
            ]} />
            <p className="text-sm">Payback desta coorte: <CelM m={c.payback_contribuicao_caixa} t="Payback" abrir={abrir} /></p>
          </>
        )}
      </Cartao>
      <Cartao titulo={`Ranking por ${nomeDim(dim).toLowerCase()}`}>
        <Ranking linhas={linhas} dim={dim} abrir={abrir} />
      </Cartao>
    </div>
  );
}

function Ranking({ linhas, dim, abrir, marketing }: { linhas: Livre[]; dim: string; abrir: Abrir; marketing?: boolean }) {
  return (
    <Tabela linhas={linhas.slice(0, 50)} vazio="Sem dados neste recorte." colunas={[
      [nomeDim(dim), (l) => l.grupo], ["Matrículas", (l) => l.matriculas_validas],
      ...(marketing ? [["Gasto de mídia", (l: Livre) => centavos(l.custos_centavos?.midia)] as [string, (l: Livre) => ReactNode]] : []),
      ["CAC de mídia", (l) => <CelM m={l.indicadores.cac_midia} t="CAC de mídia" abrir={abrir} />],
      ["CAC operacional", (l) => <CelM m={l.indicadores.cac_completo} t="CAC operacional" abrir={abrir} />],
      ["LTV realizado", (l) => <CelM m={l.indicadores.ltv_bruto_realizado} t="LTV realizado" abrir={abrir} />],
      ["LTV/CAC", (l) => <CelM m={l.indicadores.ltv_cac} t="LTV/CAC" abrir={abrir} />],
      ["Retorno s/ aquisição", (l) => <CelM m={l.indicadores.retorno_sobre_aquisicao} t="Retorno sobre aquisição" abrir={abrir} />],
      ["Resultado", (l) => <CelM m={l.indicadores.resultado_apos_aquisicao} t="Resultado após aquisição" abrir={abrir} />],
    ]} />
  );
}

// ── 4. Marketing ───────────────────────────────────────────────────────────
function AreaMarketing({ filtros, fresh, abrir }: PropsArea) {
  const [dim, setDim] = useState("canal");
  const q = useDash("canal", filtros, fresh, dim);
  const linhas: Livre[] = q.data?.linhas || [];
  const pontos = useMemo(() => linhas.filter((l) => cacDe(l) !== null && ltvDe(l) !== null)
    .map((l) => ({ rotulo: l.grupo, x: cacDe(l)!, y: ltvDe(l)!, n: l.matriculas_validas })), [linhas]);
  if (q.isLoading || q.isError) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  return (
    <div className="flex flex-col gap-5">
      <Cobertura1 d={q.data} />
      <Cartao titulo="Desempenho por origem" acoes={<SeletorDim valor={dim} aoMudar={setDim} opcoes={[["canal", "Canal"], ["campanha", "Campanha"], ["anuncio", "Anúncio"]]} />}
        nota="A origem vem do primeiro anúncio do contato no CRM. CAC de mídia = só o gasto em anúncios; operacional = mídia + equipe e demais custos de aquisição.">
        {!linhas.length ? <Estado vazio="Sem matrículas atribuídas a canais. Gere a atribuição em Administração → Configurações." /> : (
          <div className="grid gap-5 lg:grid-cols-2">
            <GraficoFin tipo="bar" descricao="CAC de mídia e operacional por origem" rotulos={linhas.slice(0, 12).map((l) => String(l.grupo).slice(0, 22))} series={[
              { rotulo: "CAC de mídia", dados: linhas.slice(0, 12).map((l) => num(l.indicadores.cac_midia?.valor)) },
              { rotulo: "CAC operacional", dados: linhas.slice(0, 12).map((l) => num(l.indicadores.cac_completo?.valor)) },
            ]} altura={320} />
            {pontos.length ? <Bolhas pontos={pontos} /> : <Estado vazio="Para cruzar CAC e LTV é preciso: gasto de mídia lançado, matrículas atribuídas a canais e LTV conhecido (repasse conciliado). Veja o porquê no aviso acima." />}
          </div>
        )}
      </Cartao>
      <Cartao titulo={`Ranking por ${nomeDim(dim).toLowerCase()}`}><Ranking linhas={linhas} dim={dim} abrir={abrir} marketing /></Cartao>
    </div>
  );
}

// ── 5. Receitas e despesas ─────────────────────────────────────────────────
function AreaReceitas({ perm, filtros, fresh, parametros, recarregar }: { perm: Perm; filtros: Filtros; fresh: number; parametros: Livre; recarregar: () => void }) {
  const q = useDash("executiva", { de: filtros.de, ate: filtros.ate, ...(filtros.data_corte ? { data_corte: filtros.data_corte } : {}) }, fresh);
  const [msg, setMsg] = useState<{ t: string; tom: "ok" | "bad" | "warn" } | null>(null);
  const avisar = (t: string, tom: "ok" | "bad" | "warn" = "ok") => setMsg({ t, tom });
  const pm: Livre[] = q.data?.por_mes_pagamento || [];
  return (
    <div className="flex flex-col gap-5">
      {msg && <div className="caixa-aviso" data-tom={msg.tom} role="status">{msg.t}</div>}
      <Cartao titulo="Comissão, apurada e recebida por mês" nota="Pelo mês em que o aluno pagou. Saldo = reportada que ainda não chegou como repasse.">
        {q.isLoading ? <Estado carregando /> : !pm.length ? <Estado vazio="Nenhum relatório de repasse importado. Importe em Administração → Importação." /> : (
          <>
            <GraficoFin tipo="bar" descricao="Comissão reportada, apurada e repasse por mês" rotulos={pm.map((x) => x.mes)} series={[
              { rotulo: "Reportada", dados: pm.map((x) => emReais(x.comissao_reportada)) },
              { rotulo: "Apurada pela regra", dados: pm.map((x) => emReais(x.comissao_apurada)) },
              { rotulo: "Recebido", dados: pm.map((x) => emReais(x.repasse_alocado)) },
            ]} />
            <Tabela linhas={pm} colunas={[["Mês", (x) => x.mes], ["Pago pelos alunos", (x) => centavos(x.recebido_aluno)], ["Reportada", (x) => centavos(x.comissao_reportada)],
              ["Apurada", (x) => centavos(x.comissao_apurada)], ["Recebido", (x) => centavos(x.repasse_alocado)], ["Saldo a receber", (x) => centavos(x.saldo_a_repassar_estimado)]]} />
          </>
        )}
      </Cartao>
      <Repasses perm={perm} avisar={avisar} />
      <Configuracoes so="custos" perm={perm} parametros={parametros} avisar={avisar} recarregarStatus={recarregar} />
    </div>
  );
}

// ── 6. Simuladores ─────────────────────────────────────────────────────────
function AreaSimuladores() {
  const [modo, setModo] = useState<"rapida" | "avancada">("rapida");
  return (
    <div className="flex flex-col gap-4">
      <div className="fin-sub self-start" role="group" aria-label="Modo do simulador">
        <button type="button" aria-pressed={modo === "rapida"} onClick={() => setModo("rapida")}>Simulação rápida</button>
        <button type="button" aria-pressed={modo === "avancada"} onClick={() => setModo("avancada")}>Simulação avançada</button>
      </div>
      {modo === "rapida" ? <SimulacaoRapida /> : <FinanceiroSimulador embutido />}
    </div>
  );
}

// ── 7. Administração ───────────────────────────────────────────────────────
type SubAdmin = "config" | "importacao" | "pendencias" | "cobertura" | "auditoria" | "qualidade";
const SUBS: [SubAdmin, string][] = [["importacao", "Importação"], ["pendencias", "Pendências"], ["config", "Regras e calendário"],
  ["cobertura", "Cobertura"], ["qualidade", "Qualidade dos dados"], ["auditoria", "Auditoria da coorte"]];

function AreaAdmin({ perm, parametros, recarregar, filtros, abrir }: { perm: Perm; parametros: Livre; recarregar: () => void; filtros: Filtros; abrir: Abrir }) {
  const [sub, setSub] = useState<SubAdmin>("importacao");
  const [msg, setMsg] = useState<{ t: string; tom: "ok" | "bad" | "warn" } | null>(null);
  const avisar = (t: string, tom: "ok" | "bad" | "warn" = "ok") => setMsg({ t, tom });
  const ql = useDash("qualidade", filtros, 0, null, sub === "qualidade");
  const Cel = ({ m }: { m: Livre | null | undefined }) => <CelM m={m} t={nomeMetrica(String(m?.nome || ""))} abrir={abrir} />;
  return (
    <div className="flex flex-col gap-4">
      <div className="fin-sub self-start flex-wrap" role="group" aria-label="Seções da administração">
        {SUBS.map(([k, t]) => <button key={k} type="button" aria-pressed={sub === k} onClick={() => { setSub(k); setMsg(null); }}>{t}</button>)}
      </div>
      {msg && <div className="caixa-aviso" data-tom={msg.tom} role="status">{msg.t}</div>}
      {sub === "config" && <Configuracoes so="config" perm={perm} parametros={parametros} avisar={avisar} recarregarStatus={recarregar} />}
      {sub === "importacao" && <Importacao perm={perm} avisar={avisar} />}
      {sub === "pendencias" && <Pendencias perm={perm} avisar={avisar} />}
      {sub === "cobertura" && <Cobertura perm={perm} avisar={avisar} />}
      {sub === "auditoria" && <Metricas perm={perm} avisar={avisar} />}
      {sub === "qualidade" && (ql.isLoading ? <Estado carregando /> : ql.data ? <Qualidade d={ql.data} Cel={Cel} /> : <Estado erro={textoErro(ql.error)} />)}
    </div>
  );
}
