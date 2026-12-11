import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useMemo, useState } from "react";
import {
  B, baixar, Cartao, centavos, pedirMotivo, Selo, ComoUsar, DetalheMetrica, emReais, GraficoFin, LegendaNaturezas, type Livre, nomeMetrica, nulo, req,
  SeloNatureza, naturezaDe, Tabela, textoErro, valorMetrica,
} from "./comum";
import { Bolhas, Cascata, Estado, KpiDestaque, MapaCalor, SeloEscopo } from "./graficos";
import { TUTORIAL_MODULO } from "./tutoriais";
import { SimulacaoRapida } from "./SimRapida";
import { CentralPreparacao, FaixaPreparacao } from "./Preparacao";
import { Cobertura, Configuracoes, Importacao, Metricas, Pendencias, Repasses } from "../Financeiro";
import { Qualidade } from "../FinanceiroDashboards";
import { FinanceiroSimulador } from "../FinanceiroSimulador";

/**
 * Módulo de Inteligência Financeira: sete áreas em uma página só (as três rotas antigas abrem
 * aqui, cada uma na sua área). Os números vêm prontos de /api/financeiro/dash/<visão>
 * (financeiro/painel.py); a tela só organiza e desenha. Desconhecido nunca vira zero.
 * Revisão de 10/12/2026: visão executiva enxuta (6 indicadores + "mais indicadores"), evolução por
 * coorte, comparação por semestre e mesma maturidade, central de preparação, CSV com a dimensão
 * escolhida e filtros ativos sempre visíveis.
 */

export type Area = "visao" | "vida" | "rentabilidade" | "marketing" | "receitas" | "simuladores" | "admin";
const AREAS: [Area, string, string][] = [
  ["visao", "Visão geral", "space_dashboard"], ["vida", "Vida útil do aluno", "timeline"], ["rentabilidade", "Rentabilidade", "paid"],
  ["marketing", "Marketing", "campaign"], ["receitas", "Receitas e despesas", "account_balance_wallet"], ["simuladores", "Simuladores", "tune"],
  ["admin", "Administração", "settings"],
];
type Filtros = Record<string, string>;
type Perm = Record<string, boolean>;
type SubAdmin = "preparacao" | "config" | "importacao" | "pendencias" | "cobertura" | "auditoria" | "qualidade";
const DIMS_ORIGEM = ["canal", "campanha", "anuncio"];

const mesesAtras = (n: number) => {
  const d = new Date();
  d.setDate(1);
  d.setMonth(d.getMonth() - n);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
};
/** Último dia do mês anterior (AAAA-MM-DD): o padrão é o último mês fechado, porque o mês corrente ainda
 * não tem relatório de repasse e deixaria LTV, resultado e payback sem dados. */
const fimMesAnterior = () => {
  const d = new Date();
  d.setDate(0);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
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
  const [subAdmin, setSubAdmin] = useState<SubAdmin>("preparacao");
  const [dimRent, setDimRent] = useState("polo");
  const [dimMkt, setDimMkt] = useState("canal");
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
  const irPara = (a: string, sub?: string | null) => {
    const destino = (AREAS.some(([k]) => k === a) ? a : "admin") as Area;
    if (!pode[destino]) return;
    if (sub) setSubAdmin(sub as SubAdmin);
    trocar(destino);
    window.scrollTo?.({ top: 0 });
  };
  const [filtros, setFiltros] = useState<Filtros>({ de: mesesAtras(6), ate: mesesAtras(1), data_corte: fimMesAnterior() });
  const [fresh, setFresh] = useState(0);
  const [detalhe, setDetalhe] = useState<{ titulo: string; m: Livre } | null>(null);
  const abrir = (titulo: string, m: Livre | null | undefined) => m && setDetalhe({ titulo, m });
  const comFiltro = ["vida", "rentabilidade", "marketing"].includes(area);   // na Visão geral a barra fica na análise por coorte
  // CSV respeita filtros E a dimensão escolhida na área
  const exportar: [string, string | null] = area === "visao" ? ["executiva", null] : area === "vida" ? ["permanencia", null]
    : area === "rentabilidade" ? ["rentabilidade", dimRent] : [DIMS_ORIGEM.includes(dimMkt) ? "canal" : "rentabilidade", dimMkt];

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
            exportar={exportar} />}
          <ComoUsar pagina={TUTORIAL_MODULO} aba={area} nomeAba={AREAS.find(([k]) => k === area)?.[1]} />
          {area === "visao" && (
            <>
              <ResultadoDoMes fresh={fresh} irPara={irPara} aoRecalcular={() => setFresh(Date.now())} />
              <AnaliseCoorte barra={<BarraFiltros valor={filtros} aoAplicar={(f) => { setFiltros(f); setFresh(0); }}
                aoRecalcular={() => setFresh(Date.now())} exportar={exportar} />}>
                <AreaVisao filtros={filtros} fresh={fresh} abrir={abrir} irPara={irPara} />
              </AnaliseCoorte>
            </>
          )}
          {area === "vida" && <AreaVida filtros={filtros} fresh={fresh} abrir={abrir} />}
          {area === "rentabilidade" && <AreaRentabilidade filtros={filtros} fresh={fresh} abrir={abrir} dim={dimRent} setDim={setDimRent} />}
          {area === "marketing" && <AreaMarketing filtros={filtros} fresh={fresh} abrir={abrir} dim={dimMkt} setDim={setDimMkt} irPara={irPara} />}
          {area === "receitas" && <AreaReceitas perm={perm} filtros={filtros} fresh={fresh} parametros={status.data.parametros || {}} recarregar={() => status.refetch()} />}
          {area === "simuladores" && <AreaSimuladores />}
          {area === "admin" && <AreaAdmin perm={perm} parametros={status.data.parametros || {}} recarregar={() => status.refetch()} filtros={filtros}
            abrir={abrir} sub={subAdmin} setSub={setSubAdmin} irPara={irPara} />}
        </>
      )}
      {detalhe && <DetalheMetrica titulo={detalhe.titulo} m={detalhe.m} aoFechar={() => setDetalhe(null)} />}
    </div>
  );
}

// ── filtros ────────────────────────────────────────────────────────────────
const AVANCADOS: [string, string][] = [["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"], ["nivel", "Nível"],
  ["instituicao_codigo", "Instituição"], ["campanha", "Campanha"]];
const CANAIS: [string, string][] = [["", "todos"], ["google", "Google"], ["meta", "Meta"], ["outra", "Outra origem"], ["nao_atribuido", "Não atribuído"], ["sem_atribuicao", "Sem atribuição"]];

function BarraFiltros({ valor, aoAplicar, aoRecalcular, exportar }: {
  valor: Filtros; aoAplicar: (f: Filtros) => void; aoRecalcular: () => void; exportar: [string, string | null];
}) {
  const [v, setV] = useState<Filtros>(valor);
  const [mais, setMais] = useState(false);
  const [erro, setErro] = useState<string | null>(null);
  const opcoes = useQuery({ queryKey: ["financeiro", "opcoes"], enabled: mais, staleTime: 600000,
    queryFn: async () => (await req(`${B}/opcoes`)).data as Record<string, string[]> });
  const set = (k: string, x: string) => setV((o) => ({ ...o, [k]: x }));
  const ativos = AVANCADOS.filter(([k]) => valor[k]);
  const limpo = (base: Filtros) => { const f: Filtros = {}; Object.entries(base).forEach(([k, x]) => { if (x && x.trim()) f[k] = x.trim(); }); return f; };
  const tirar = (k: string) => { const f = { ...valor }; delete f[k]; setV(f); aoAplicar(limpo(f)); };
  const [visaoCsv, dimCsv] = exportar;
  return (
    <form className="cartao p-3 flex flex-col gap-3" onSubmit={(e) => { e.preventDefault(); aoAplicar(limpo(v)); }} aria-label="Filtros">
      <div className="fin-filtros">
        <label><span className="rotulo">Matrículas de</span><input type="month" className="controle" value={v.de || ""} onChange={(e) => set("de", e.target.value)} /></label>
        <label><span className="rotulo">até</span><input type="month" className="controle" value={v.ate || ""} onChange={(e) => set("ate", e.target.value)} /></label>
        <label title="Os valores consideram o que aconteceu até esta data"><span className="rotulo">Dados até</span>
          <input type="date" className="controle" value={v.data_corte || ""} onChange={(e) => set("data_corte", e.target.value)} /></label>
        <label><span className="rotulo">Canal</span>
          <select className="controle" value={v.canal || ""} onChange={(e) => set("canal", e.target.value)}>
            {CANAIS.map(([a, b]) => <option key={a} value={a}>{b}</option>)}
          </select></label>
        <button type="button" className="controle" aria-expanded={mais} onClick={() => setMais(!mais)}>
          {mais ? "Menos filtros" : "Mais filtros"}{ativos.length ? ` (${ativos.length})` : ""}</button>
        <div className="flex gap-2 ml-auto">
          <button type="submit" className="controle controle-primario">Aplicar</button>
          <button type="button" className="controle" title="Calcula de novo agora, sem esperar o cache de 5 minutos" onClick={aoRecalcular}>Recalcular</button>
          <button type="button" className="controle" title={`Baixa a tabela desta área em CSV, com os filtros aplicados${dimCsv ? " e agrupada como na tela" : ""}`} onClick={() => {
            setErro(null);
            const q = new URLSearchParams({ ...valor, ...(dimCsv ? { dim: dimCsv } : {}) });
            baixar(`${B}/dash/${visaoCsv}/exportar?${q}`, undefined, `financeiro_${visaoCsv}${dimCsv ? `_${dimCsv}` : ""}.csv`).catch((e) => setErro(textoErro(e)));
          }}>CSV</button>
        </div>
      </div>
      {/* filtro aplicado nunca fica escondido: aparece como etiqueta removível mesmo com o painel fechado */}
      {(ativos.length > 0 || valor.canal) && (
        <div className="flex flex-wrap items-center gap-2 text-xs" aria-label="Filtros ativos">
          <span style={{ color: "var(--text-muted)" }}>Filtrando por:</span>
          {valor.canal && <button type="button" className="selo" onClick={() => tirar("canal")} title="Remover este filtro">Canal: {CANAIS.find(([k]) => k === valor.canal)?.[1] || valor.canal} ✕</button>}
          {ativos.map(([k, r]) => <button key={k} type="button" className="selo" onClick={() => tirar(k)} title="Remover este filtro">{r}: {valor[k]} ✕</button>)}
        </div>
      )}
      {mais && (
        <div className="fin-filtros">
          {AVANCADOS.map(([k, r]) => (
            <label key={k}><span className="rotulo">{r}</span>
              <input className="controle" list={`fin-op-${k}`} value={v[k] || ""} placeholder={opcoes.isLoading ? "carregando…" : "todos (digite para buscar)"}
                onChange={(e) => set(k, e.target.value)} />
              <datalist id={`fin-op-${k}`}>{(opcoes.data?.[k] || []).map((o) => <option key={o} value={o} />)}</datalist>
            </label>
          ))}
          {(ativos.length > 0 || valor.canal) && <button type="button" className="controle" onClick={() => { const f = { de: v.de, ate: v.ate, data_corte: v.data_corte || "" }; setV(f); aoAplicar(limpo(f)); }}>Limpar filtros</button>}
        </div>
      )}
      {erro && <div className="caixa-aviso" data-tom="bad" role="alert">{erro}</div>}
    </form>
  );
}

type Abrir = (titulo: string, m: Livre | null | undefined) => void;
type IrPara = (area: string, sub?: string | null) => void;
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

// ── 1. Visão executiva ─────────────────────────────────────────────────────
const EVOLUCOES: [string, string][] = [["matriculas", "Matrículas"], ["cac", "CAC"], ["ltv", "LTV"], ["contribuicao", "Contribuição"], ["retorno", "Retorno s/ aquisição"]];

// ── 1. Visão geral: resultado do mês do repasse (principal) + análise por coorte (recolhida) ──
const somaMes = (m: string, n: number) => {
  const [a, mm] = m.split("-").map(Number);
  const t = a * 12 + (mm - 1) + n;
  return `${Math.floor(t / 12)}-${String((t % 12) + 1).padStart(2, "0")}`;
};
const NOME_MES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
const mesExtenso = (m: string) => `${NOME_MES[Number(m.slice(5, 7)) - 1]} de ${m.slice(0, 4)}`;

function ResultadoDoMes(props: { fresh: number; irPara: IrPara; aoRecalcular: () => void }) {
  const [ciclos, setCiclos] = useState<{ lista: Livre[]; ultimo?: string }>({ lista: [] });
  return (
    <>
      <ResultadoDoMes1 {...props} aoCiclos={(lista, ultimo) => setCiclos({ lista, ultimo })} />
      <CompararCiclos ciclos={ciclos.lista} ultimo={ciclos.ultimo} fresh={props.fresh} />
    </>
  );
}

function ResultadoDoMes1({ fresh, irPara, aoRecalcular, aoCiclos }: { fresh: number; irPara: IrPara; aoRecalcular: () => void; aoCiclos: (c: Livre[], ultimo?: string) => void }) {
  const [mes, setMes] = useState("");
  const [ciclo, setCiclo] = useState("");
  const q = useQuery({
    queryKey: ["financeiro", "mes", ciclo, mes, fresh],
    queryFn: () => req(`${B}/mes?${new URLSearchParams({ ...(ciclo ? { ciclo } : {}), ...(mes ? { mes } : {}), ...(fresh ? { fresh: "1" } : {}) })}`)
      .then((j) => j.data as Livre),
  });
  const d = q.data;
  const atual: string = mes || d?.mes || "";
  const a: Livre = d?.atual || {};
  const p: Livre = d?.anterior || {};
  const variacao = (k: string) => {
    if (nulo(a[k]) || nulo(p[k]) || !Number(p[k])) return null;
    return { anterior: p[k], variacao_pct: Math.round(((Number(a[k]) - Number(p[k])) / Math.abs(Number(p[k]))) * 1000) / 10 };
  };
  const reais = (v: unknown, vazio: string) => (nulo(v) ? vazio : centavos(v));
  const serie: Livre[] = d?.serie || [];
  const ultimo = d?.ultimo_mes_com_repasse as string | undefined;
  const cic: Livre | null = d?.ciclo || null;
  const ciclos: Livre[] = d?.ciclos || [];
  useEffect(() => { if (d?.ciclos) aoCiclos(d.ciclos, d.ultimo_mes_com_repasse); }, [d?.ciclos]); // eslint-disable-line react-hooks/exhaustive-deps
  const tot: Livre = d?.total || {};
  const piso = cic ? String(cic.inicio) : "";
  const teto = cic ? String(cic.fim) : ultimo || "";
  return (
    <Cartao titulo={atual ? `Resultado do repasse de ${mesExtenso(atual)}` : "Resultado do mês do repasse"}
      nota="Repasse do mês = comissão dos pagamentos que os alunos fizeram no mês, como vem no relatório da instituição. Resultado = repasse − despesas lançadas com competência no mês (mídia, equipe, ferramentas…). Empresa toda; as setas comparam com o mês anterior."
      acoes={
        <div className="flex flex-wrap items-end gap-2">
          <label><span className="rotulo">Ciclo</span>
            <select className="controle" value={ciclo} onChange={(e) => { setCiclo(e.target.value); setMes(""); }}>
              <option value="">últimos 6 meses</option>
              {ciclos.map((c) => <option key={String(c.nome)} value={String(c.nome)}>{String(c.rotulo || c.nome)}</option>)}
            </select></label>
          <button type="button" className="controle" aria-label="Mês anterior" disabled={!atual || (!!piso && atual <= piso)} onClick={() => setMes(somaMes(atual, -1))}>◀</button>
          <label><span className="rotulo">Repasse de</span>
            <input type="month" className="controle" value={atual} min={piso || undefined} max={cic ? teto : undefined}
              onChange={(e) => e.target.value && setMes(e.target.value)} /></label>
          <button type="button" className="controle" aria-label="Próximo mês" disabled={!atual || (!!teto && atual >= teto)} onClick={() => setMes(somaMes(atual, 1))}>▶</button>
          {!cic && ultimo && atual !== ultimo && <button type="button" className="controle" onClick={() => setMes(ultimo)}>Último repasse</button>}
          <button type="button" className="controle" title="Calcula de novo agora, sem esperar o cache de 5 minutos" onClick={aoRecalcular}>Recalcular</button>
        </div>
      }>
      {q.isLoading || q.isError || !d ? <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} /> : (
        <div className="flex flex-col gap-4">
          {(d.avisos || []).map((t: string) => (
            <div key={t} className="caixa-aviso" data-tom="warn" role="status">{t}{" "}
              {t.includes("Importação") && <button type="button" className="underline" onClick={() => irPara("admin", "importacao")}>importar</button>}
              {(t.includes("despesa") || t.includes("mídia")) && <button type="button" className="underline" onClick={() => irPara("receitas")}>lançar despesas</button>}
            </div>
          ))}
          {cic && (
            <div className="caixa-aviso" data-tom="neutral" role="status" aria-label="Total do ciclo">
              <b>Ciclo {String(cic.rotulo || cic.nome)}</b> ({mesExtenso(String(cic.inicio))} a {mesExtenso(String(cic.fim))}):
              {" "}repasse <b>{reais(tot.repasse_centavos, "sem relatório")}</b>
              {" "}· despesas <b>{reais(tot.despesas_centavos, "não lançadas")}</b>
              {" "}· resultado <b>{reais(tot.resultado_centavos, "desconhecido")}</b>
              {!nulo(tot.margem_pct) && <> · margem <b>{String(tot.margem_pct).replace(".", ",")}%</b></>}
              {" "}· {Number(tot.meses_conferidos || 0)} de {tot.meses} meses conferidos
              {" "}· {Number(tot.matriculas_novas || 0).toLocaleString("pt-BR")} matrículas novas.
              {Number(tot.meses_completos) < Number(tot.meses) && (
                <span style={{ color: "var(--text-muted)" }}> O resultado soma só os {tot.meses_completos} de {tot.meses} meses com repasse e despesas lançados.</span>
              )}
            </div>
          )}
          <div className="fin-kpis-exec">
            <KpiDestaque destaque titulo="Comissão reportada" texto={reais(a.repasse_centavos, "sem relatório")} variacao={variacao("repasse_centavos")}
              sub={nulo(a.pago_alunos_centavos) ? undefined : <>alunos pagaram {centavos(a.pago_alunos_centavos)} · é o que o relatório diz, não o caixa</>} />
            <KpiDestaque destaque titulo="Repasse recebido" texto={reais(a.repasse_recebido_centavos, "sem relatório")}
              sub={nulo(a.repasse_a_receber_centavos) ? "conciliado com caixa confirmado" : <>a receber (estimado): {centavos(a.repasse_a_receber_centavos)}</>} />
            <KpiDestaque destaque titulo="Despesas do mês" texto={reais(a.despesas_centavos, "não lançadas")} variacao={variacao("despesas_centavos")} inverso />
            <KpiDestaque destaque titulo={a.fechamento === "conferido" ? "Resultado conferido" : "Resultado estimado"} texto={reais(a.resultado_centavos, "desconhecido")} variacao={variacao("resultado_centavos")}
              sub={nulo(a.resultado_centavos) ? "falta repasse ou despesas" : <><SituacaoMes f={a.fechamento} /> · mês anterior: {reais(p.resultado_centavos, "—")}</>} />
            <KpiDestaque destaque titulo="Margem do mês" texto={nulo(a.margem_pct) ? "desconhecida" : `${String(a.margem_pct).replace(".", ",")}%`}
              sub="resultado ÷ comissão reportada" />
            <KpiDestaque destaque titulo="Alunos pagantes" texto={nulo(a.alunos_pagantes) ? "sem relatório" : Number(a.alunos_pagantes).toLocaleString("pt-BR")}
              variacao={variacao("alunos_pagantes")} />
            <KpiDestaque destaque titulo="Repasse médio por aluno" texto={reais(a.repasse_medio_centavos, "sem relatório")} variacao={variacao("repasse_medio_centavos")} />
            <KpiDestaque destaque titulo="Matrículas novas no mês" texto={Number(a.matriculas_novas || 0).toLocaleString("pt-BR")} variacao={variacao("matriculas_novas")} />
          </div>
          <FechamentoMes mes={atual} bloco={a} checklist={d.checklist || []} aoMudar={aoRecalcular} />
          <div className="grid gap-5 xl:grid-cols-2">
            <div>
              <p className="rotulo mb-2">{cic ? `Meses do ciclo ${cic.rotulo || cic.nome}` : "Últimos 6 meses"}</p>
              <GraficoFin tipo="bar" descricao={cic ? `Repasse, despesas e resultado dos meses do ciclo ${cic.rotulo || cic.nome}` : "Repasse, despesas e resultado dos últimos 6 meses"} rotulos={serie.map((x) => String(x.mes))} series={[
                { rotulo: "Comissão reportada", dados: serie.map((x) => emReais(x.repasse_centavos)) },
                { rotulo: "Repasse recebido", dados: serie.map((x) => emReais(x.repasse_recebido_centavos)) },
                { rotulo: "Despesas", dados: serie.map((x) => emReais(x.despesas_centavos)) },
                { rotulo: "Resultado", dados: serie.map((x) => emReais(x.resultado_centavos)) },
              ]} />
            </div>
            <div className="flex flex-col gap-3">
              <p className="rotulo">Despesas do mês</p>
              <Tabela<Livre> linhas={d.despesas_por_classe || []} vazio="Nenhuma despesa lançada neste mês." colunas={[
                ["Despesa", (x) => x.rotulo], ["Valor", (x) => centavos(x.valor_centavos)],
              ]} />
            </div>
          </div>
          <Tabela linhas={[...serie].reverse()} chave={(x) => String(x.mes)} colunas={[
            ["Mês do repasse", (x) => <button type="button" className="underline" onClick={() => setMes(String(x.mes))}>{mesExtenso(String(x.mes))}</button>],
            ["Comissão reportada", (x) => reais(x.repasse_centavos, "sem relatório")],
            ["Recebido", (x) => reais(x.repasse_recebido_centavos, "—")],
            ["Despesas", (x) => reais(x.despesas_centavos, "não lançadas")],
            ["Resultado", (x) => reais(x.resultado_centavos, "—")],
            ["Margem", (x) => (nulo(x.margem_pct) ? "—" : `${String(x.margem_pct).replace(".", ",")}%`)],
            ["Situação", (x) => <SituacaoMes f={x.fechamento} />],
            ["Alunos pagantes", (x) => (nulo(x.alunos_pagantes) ? "—" : Number(x.alunos_pagantes).toLocaleString("pt-BR"))],
            ["Matrículas novas", (x) => Number(x.matriculas_novas || 0).toLocaleString("pt-BR")],
          ]} />
        </div>
      )}
    </Cartao>
  );
}

const SITUACAO: Record<string, [string, "ok" | "warn" | "neutral", string]> = {
  conferido: ["conferido", "ok", "mês fechado: valores conferidos"],
  alterado_apos_fechamento: ["mudou após conferir", "warn", "algum valor mudou depois da conferência: reabra e confira de novo"],
  provisorio: ["provisório", "neutral", "ainda não conferido: pode mudar"],
};
function SituacaoMes({ f }: { f?: string }) {
  const [t, tom, tit] = SITUACAO[f || "provisorio"] || SITUACAO.provisorio;
  return <Selo tom={tom} titulo={tit}>{t}</Selo>;
}

/** Fechamento do mês: checklist do que precisa estar lançado + conferir/reabrir (com motivo, auditado). */
function FechamentoMes({ mes, bloco, checklist, aoMudar }: { mes: string; bloco: Livre; checklist: Livre[]; aoMudar: () => void }) {
  const [msg, setMsg] = useState<string | null>(null);
  const [ocupado, setOcupado] = useState(false);
  const pronto = checklist.filter((i) => i.obrigatorio).every((i) => i.ok);
  const conferido = bloco.fechamento === "conferido";
  const agir = async (acao: "fechar" | "reabrir") => {
    const motivo = pedirMotivo(acao === "fechar" ? "Conferência do mês (o que foi checado):" : "Motivo para reabrir o mês:");
    if (!motivo) return setMsg("Operação cancelada: motivo obrigatório.");
    setOcupado(true);
    try {
      await req(`${B}/fechamento/${acao}`, { mes, motivo });
      setMsg(acao === "fechar" ? "Mês conferido." : "Mês reaberto: volta a ser provisório.");
      aoMudar();
    } catch (e) { setMsg(textoErro(e)); } finally { setOcupado(false); }
  };
  return (
    <details className="caixa-aviso" data-tom={conferido ? "ok" : "neutral"} aria-label="Fechamento do mês">
      <summary className="cursor-pointer text-sm font-semibold">
        Fechamento de {mesExtenso(mes)}: <SituacaoMes f={bloco.fechamento} />
        {bloco.conferido_por && <span className="font-normal" style={{ color: "var(--text-muted)" }}> por {String(bloco.conferido_por)} em {String(bloco.conferido_em)}</span>}
      </summary>
      <ul className="mt-2 text-sm flex flex-col gap-1">
        {checklist.map((i) => (
          <li key={String(i.item)}>{i.ok ? "✓" : i.obrigatorio ? "✗" : "○"} {String(i.rotulo)}</li>
        ))}
      </ul>
      <div className="mt-2 flex flex-wrap items-center gap-2">
        {conferido ? (
          <button type="button" className="controle" disabled={ocupado} onClick={() => agir("reabrir")}>Reabrir mês</button>
        ) : (
          <button type="button" className="controle" disabled={ocupado || !pronto} title={pronto ? undefined : "Complete os itens marcados com ✗"}
            onClick={() => agir("fechar")}>{bloco.fechamento === "alterado_apos_fechamento" ? "Conferir de novo" : "Conferir mês"}</button>
        )}
        {msg && <span className="text-xs" role="status">{msg}</span>}
      </div>
    </details>
  );
}

const pct = (v: unknown) => (nulo(v) ? "—" : `${String(v).replace(".", ",")}%`);

/** Até três ciclos do Dashboard Comercial lado a lado, alinhados pelo mês do ciclo. */
function CompararCiclos({ ciclos, ultimo, fresh }: { ciclos: Livre[]; ultimo?: string; fresh: number }) {
  const [sel, setSel] = useState<string[]>([]);
  // começa nos dois ciclos mais recentes que já têm relatório (ciclo futuro não tem o que comparar)
  useEffect(() => {
    if (!sel.length && ciclos.length) setSel(ciclos.filter((c) => !ultimo || String(c.inicio) <= ultimo).slice(0, 2).map((c) => String(c.nome)));
  }, [ciclos, ultimo]); // eslint-disable-line react-hooks/exhaustive-deps
  const q = useQuery({
    queryKey: ["financeiro", "ciclos", sel, fresh],
    enabled: sel.length > 0,
    queryFn: () => req(`${B}/ciclos/comparar?${new URLSearchParams({ ciclos: sel.join(","), ...(fresh ? { fresh: "1" } : {}) })}`).then((j) => j.data as Livre),
  });
  const cs: Livre[] = q.data?.ciclos || [];
  const n = Number(q.data?.meses_comparaveis || 0);
  const maxM = cs.length ? Math.max(...cs.map((c) => Number(c.meses))) : 0;
  const rotM = Array.from({ length: maxM }, (_, k) => `Mês ${k + 1}`);
  if (!ciclos.length) return null;
  return (
    <Cartao titulo="Comparar ciclos"
      nota="Até três ciclos do Dashboard Comercial, alinhados pelo mês do ciclo (Mês 1 = primeiro mês). Resultado = comissão reportada − despesas. A coluna 'comparável' soma só os meses que estão completos em todos os ciclos escolhidos; o total de um ciclo incompleto não deve ser comparado.">
      <div className="flex flex-wrap gap-2" role="group" aria-label="Ciclos para comparar">
        {ciclos.map((c) => {
          const k = String(c.nome), on = sel.includes(k);
          return <button key={k} type="button" className="controle" aria-pressed={on} style={on ? { borderColor: "var(--primary)", color: "var(--primary)" } : undefined}
            onClick={() => setSel((s) => (on ? s.filter((x) => x !== k) : [...s, k].slice(-3)))}>{String(c.rotulo || c.nome)}</button>;
        })}
      </div>
      {!sel.length ? <Estado vazio="Escolha até três ciclos acima." /> : q.isLoading || q.isError ? (
        <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />
      ) : (
        <div className="flex flex-col gap-4 mt-3">
          {(q.data?.avisos || []).map((t: string) => <div key={t} className="caixa-aviso" data-tom="warn" role="status">{t}</div>)}
          <Tabela<Livre> linhas={cs} chave={(c) => String(c.nome)} colunas={[
            ["Ciclo", (c) => <b>{String(c.rotulo)}</b>],
            ["Meses completos", (c) => <>{c.meses_completos} de {c.meses} {c.situacao === "completo" ? <Selo tom="ok">completo</Selo> : <Selo tom="warn">incompleto</Selo>}</>],
            ["Conferidos", (c) => `${c.meses_conferidos} de ${c.meses}`],
            ["Comissão reportada", (c) => centavos(c.total.repasse_centavos)],
            ["Recebido", (c) => centavos(c.total.repasse_recebido_centavos)],
            ["Despesas", (c) => centavos(c.total.despesas_centavos)],
            ["Resultado (meses completos)", (c) => centavos(c.total.resultado_centavos)],
            ["Margem", (c) => pct(c.total.margem_pct)],
            [`Comparável (${n} ${n === 1 ? "mês" : "meses"})`, (c) => (n ? <>{centavos(c.comparavel.resultado_centavos)} · {pct(c.comparavel.margem_pct)}</> : "—")],
          ]} />
          {maxM > 0 && (
            <div className="grid gap-5 xl:grid-cols-2">
              <div><p className="rotulo mb-1">Resultado acumulado por mês do ciclo (R$)</p>
                <GraficoFin descricao="Resultado acumulado de cada ciclo por mês do ciclo" rotulos={rotM}
                  series={cs.map((c) => ({ rotulo: String(c.rotulo), dados: rotM.map((_, k) => emReais(c.serie[k]?.resultado_acumulado_centavos)) }))} /></div>
              <div><p className="rotulo mb-1">Resultado mensal (R$)</p>
                <GraficoFin tipo="bar" descricao="Resultado mensal de cada ciclo por mês do ciclo" rotulos={rotM}
                  series={cs.map((c) => ({ rotulo: String(c.rotulo), dados: rotM.map((_, k) => emReais(c.serie[k]?.resultado_centavos)) }))} /></div>
            </div>
          )}
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>Mês sem relatório ou sem despesas fica vazio (não é zero) e interrompe o acumulado.</p>
        </div>
      )}
    </Cartao>
  );
}

/** Análise por coorte de matrículas: em segundo plano, só calcula quando aberta. */
function AnaliseCoorte({ barra, children }: { barra: ReactNode; children: ReactNode }) {
  const [aberto, setAberto] = useState(false);
  return (
    <details className="cartao p-4" open={aberto} onToggle={(e) => setAberto((e.target as HTMLDetailsElement).open)}>
      <summary className="cursor-pointer font-semibold">Análise por coorte de matrículas (CAC, LTV, permanência, payback)</summary>
      {aberto && <div className="mt-3 flex flex-col gap-4">{barra}{children}</div>}
    </details>
  );
}

function AreaVisao({ filtros, fresh, abrir, irPara }: PropsArea & { irPara: IrPara }) {
  const q = useDash("executiva", filtros, fresh);
  const [evo, setEvo] = useState("matriculas");
  const d = q.data;
  if (q.isLoading || q.isError || !d) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  const t = d.total, i = t.indicadores, c = t.custos_centavos, tc = t.totais_centavos, v = d.comparacao?.indicadores || {};
  if (!t.matriculas_validas) return (
    <div className="flex flex-col gap-4">
      <FaixaPreparacao irPara={irPara} dataCorte={filtros.data_corte} />
      <Estado vazio="Nenhuma matrícula confirmada neste período com estes filtros."
        acao={<p className="text-xs" style={{ color: "var(--text-muted)" }}>Amplie o período, limpe os filtros ou sincronize as matrículas em Administração.</p>} />
    </div>
  );
  const ev: Livre[] = d.evolucao || [];
  const pb = d.payback_referencia;
  // CAC operacional quando há custo de aquisição completo; senão o de mídia, dito no título
  const cacOp = !nulo(i.cac_completo?.valor) ? ["cac_completo", "CAC operacional"] : !nulo(i.cac_midia?.valor) ? ["cac_midia", "CAC (só mídia)"] : ["cac_completo", "CAC operacional"];
  const ltvK = !nulo(i.ltv_contribuicao_realizado?.valor) ? ["ltv_contribuicao_realizado", "LTV de contribuição"] : !nulo(i.ltv_bruto_realizado?.valor) ? ["ltv_bruto_realizado", "LTV (sem custos recorrentes)"] : ["ltv_contribuicao_realizado", "LTV de contribuição"];
  const kpi = (k: string, titulo: string, extra: Livre = {}) => (
    <KpiDestaque titulo={titulo} m={i[k]} variacao={v[k]} aoClicar={() => abrir(titulo, i[k])} {...extra} />
  );
  const rotulos = ev.map((x) => rot(x.coorte));
  const serieEvo = evo === "matriculas" ? { formato: "numero" as const, tipo: "bar" as const, series: [{ rotulo: "Matrículas", dados: ev.map((x) => x.matriculas) }] }
    : evo === "cac" ? { series: [{ rotulo: "CAC de mídia", dados: ev.map((x) => num(x.cac_midia)) }, { rotulo: "CAC operacional", dados: ev.map((x) => num(x.cac_completo)), tracejada: true }] }
      : evo === "ltv" ? { series: [{ rotulo: "LTV de contribuição", dados: ev.map((x) => num(x.ltv_contribuicao)) }, { rotulo: "LTV sem custos recorrentes", dados: ev.map((x) => num(x.ltv_bruto)), tracejada: true }] }
        : evo === "contribuicao" ? { tipo: "bar" as const, series: [{ rotulo: "Entrada", dados: ev.map((x) => emReais(x.entrada_centavos)) },
          { rotulo: "Custo de aquisição", dados: ev.map((x) => emReais(x.custo_aquisicao_centavos)) }, { rotulo: "Contribuição", dados: ev.map((x) => emReais(x.contribuicao_centavos)) }] }
          : { formato: "numero" as const, series: [{ rotulo: "Retorno sobre aquisição (x)", dados: ev.map((x) => num(x.retorno_sobre_aquisicao)) }] };
  const comparar: [string, string][] = [[cacOp[0], cacOp[1]], [ltvK[0], ltvK[1]], ["resultado_apos_aquisicao", "Resultado após aquisição"],
    ["permanencia_academica_atual", "Permanência"], ["ltv_cac", "LTV / CAC"], ["retorno_sobre_aquisicao", "Retorno sobre aquisição"]];
  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-col gap-2">
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Matrículas de <b>{rot(d.coorte_de)}</b> a <b>{rot(d.coorte_ate)}</b>, dados até {d.data_corte}. As setas comparam com {rot(d.comparacao.coorte_de)}–{rot(d.comparacao.coorte_ate)} na <b>mesma maturidade</b> ({d.comparacao.matriculas_validas} matrículas).
        </p>
        <LegendaNaturezas />
      </div>
      <FaixaPreparacao irPara={irPara} dataCorte={filtros.data_corte} />
      <div className="fin-kpis-exec">
        <KpiDestaque destaque titulo="Matrículas" texto={Number(t.matriculas_validas).toLocaleString("pt-BR")}
          sub={<>{t.matriculas_midia} de mídia paga · antes: {Number(d.comparacao.matriculas_validas).toLocaleString("pt-BR")}</>} />
        {kpi(cacOp[0], cacOp[1], { destaque: true, inverso: true })}
        {kpi(ltvK[0], ltvK[1], { destaque: true })}
        {kpi("resultado_apos_aquisicao", "Resultado após aquisição", { destaque: true })}
        {kpi("permanencia_academica_atual", "Permanência", { destaque: true })}
        <KpiDestaque destaque titulo="Payback" m={pb?.metrica} sub={pb ? `coorte ${rot(pb.coorte)} (a mais madura)` : "sem coorte madura"}
          aoClicar={pb?.metrica ? () => abrir("Payback", pb.metrica) : undefined} />
      </div>
      <details className="cartao p-4">
        <summary className="cursor-pointer font-semibold">Mais indicadores (investimento, comissão, caixa, CAC de mídia, LTV/CAC, retorno)</summary>
        <div className="fin-kpis mt-3">
          <KpiDestaque titulo="Investimento em aquisição" texto={!nulo(c.aquisicao_total) ? centavos(c.aquisicao_total) : !nulo(c.midia) ? centavos(c.midia) : "desconhecido"}
            sub={!nulo(c.aquisicao_total) ? `mídia ${centavos(c.midia)}` : !nulo(c.midia) ? "só mídia: faltam custos diretos e indiretos" : "lance os custos do mês"} />
          <KpiDestaque titulo="Comissão reportada" texto={centavos(tc.comissao_reportada)} sub={<SeloNatureza natureza="reportado" />} />
          <KpiDestaque titulo="Repasse recebido (caixa)" texto={nulo(tc.repasse_caixa) ? "não conciliado" : centavos(tc.repasse_caixa)}
            sub={nulo(tc.repasse_caixa) ? <button type="button" className="underline" onClick={() => irPara("receitas")}>conciliar repasses</button> : <SeloNatureza natureza="realizado" />} />
          {kpi("cac_midia", "CAC de mídia", { inverso: true })}
          {kpi("cac_completo", "CAC operacional", { inverso: true })}
          {kpi("ltv_bruto_realizado", "LTV sem custos recorrentes")}
          {kpi("ltv_cac", "LTV / CAC")}
          {kpi("retorno_sobre_aquisicao", "Retorno sobre aquisição")}
        </div>
      </details>
      <Cobertura1 d={d} />
      <div className="grid gap-5 xl:grid-cols-2">
        <Cartao titulo="Evolução por coorte" nota="Cada ponto é uma turma de matrícula (mês da confirmação). Coortes novas tiveram menos meses para gerar entrada: compare LTV e retorno entre coortes de idade parecida."
          acoes={<SeletorDim valor={evo} aoMudar={setEvo} opcoes={EVOLUCOES} />}>
          <GraficoFin descricao={`Evolução de ${EVOLUCOES.find(([k]) => k === evo)?.[1]} por coorte`} rotulos={rotulos} {...serieEvo} />
          {ev.some((x) => x.estimado) && evo !== "matriculas" && evo !== "cac" && <p className="text-xs"><SeloNatureza natureza="estimativa" /> parte da entrada é comissão reportada ainda não recebida.</p>}
        </Cartao>
        <Cartao titulo="Comparação com o período anterior" nota="Mesmo número de meses, mesma maturidade (data de corte recuada).">
          <Tabela linhas={comparar} colunas={[
            ["Indicador", ([, n]) => n],
            ["Agora", ([k, n]) => <CelM m={i[k]} t={n} abrir={abrir} />],
            ["Antes", ([k]) => (nulo(v[k]?.anterior) ? <span style={{ color: "var(--text-muted)" }}>sem dados</span> : valorMetrica({ ...i[k], valor: v[k].anterior }))],
            ["Variação", ([k]) => (nulo(v[k]?.variacao_pct) ? "—" : `${Number(v[k].variacao_pct) > 0 ? "+" : ""}${Number(v[k].variacao_pct).toLocaleString("pt-BR")}%`)],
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
type Medida = "pagantes" | "academica" | "financeira";
const CAMPO: Record<Medida, string> = { pagantes: "pagantes_por_mes_de_pagamento", academica: "permanencia_academica", financeira: "permanencia_financeira" };
const SIMBOLO_NAT: Record<string, [string, string]> = { realizado: ["✓", "caixa conferido"], estimado: ["◐", "estimado pela comissão reportada"], indisponivel: ["⊘", "sem dado"] };

function AreaVida({ filtros, fresh, abrir }: PropsArea) {
  const q = useDash("permanencia", filtros, fresh);
  const [medida, setMedida] = useState<Medida>("pagantes");
  const [modo, setModo] = useState<"coortes" | "semestres">("coortes");
  const [sel, setSel] = useState<string[]>([]);
  const [selSem, setSelSem] = useState<string[]>([]);
  const [mesma, setMesma] = useState(true);
  const [dim, setDim] = useState("modalidade");
  const seg = useDash("rentabilidade", filtros, fresh, dim);
  const cs: Livre[] = q.data?.coortes || [];
  const sems: Livre[] = q.data?.semestres || [];
  useEffect(() => {
    setSel(cs.filter((c) => c.serie.length > 1).slice(-3).map((c) => c.coorte));
    setSelSem(sems.slice(-3).map((s) => s.semestre));
  }, [q.data]); // eslint-disable-line react-hooks/exhaustive-deps
  if (q.isLoading || q.isError) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  if (!cs.length) return <Estado vazio="Sem matrículas no período para acompanhar a vida útil." />;
  const campo = CAMPO[medida];
  const linhas = cs.map((c) => ({ coorte: c.coorte, n: c.matriculas_validas,
    celulas: c.serie.map((s: Livre) => ({ mes: s.mes, pct: s[campo]?.valor ?? null, motivo: s[campo]?.motivo })) }));
  // comparação: coortes mensais ou semestres, cortadas na menor maturidade quando "mesma maturidade"
  const itens = modo === "coortes"
    ? cs.filter((c) => sel.includes(c.coorte)).map((c) => ({ nome: rot(c.coorte), n: c.matriculas_validas, serie: c.serie.map((s: Livre) => ({
      mes: s.mes, perm: s[CAMPO[medida]], contrib: s.contribuicao_acumulada_por_aluno_centavos ?? s.entrada_acumulada_por_aluno_centavos,
      nat: s.natureza_entrada })) }))
    : sems.filter((s) => selSem.includes(s.semestre)).map((s) => ({ nome: s.semestre, n: s.matriculas, serie: s.serie.map((x: Livre) => ({
      mes: x.mes, perm: x[medida === "pagantes" ? "pagantes_observados" : CAMPO[medida]], contrib: x.contribuicao_acumulada_por_aluno_centavos ?? x.entrada_acumulada_por_aluno_centavos,
      nat: x.estimado ? "estimado" : "realizado" })) }));
  const tam = itens.length ? (mesma ? Math.min(...itens.map((x) => x.serie.length)) : Math.max(...itens.map((x) => x.serie.length))) : 0;
  const rotM = Array.from({ length: tam }, (_, k) => `M${k}`);
  const corta = (s: Livre[]) => rotM.map((_, k) => s[k]);
  return (
    <div className="flex flex-col gap-5">
      <Cobertura1 d={q.data} />
      <Cartao titulo="Mapa das coortes" nota="Cada linha é uma turma de matrícula; cada coluna, um mês de vida (M0 = mês da matrícula). Clique numa célula para ver a conta. Hachurado = sem dado (não é evasão)."
        acoes={<SeletorDim valor={medida} aoMudar={(k) => setMedida(k as Medida)} opcoes={[["pagantes", "Pagamentos observados"], ["academica", "Permanência acadêmica"], ["financeira", "Permanência financeira"]]} />}>
        {medida === "financeira" && <p className="text-xs" style={{ color: "var(--text-muted)" }}>Permanência financeira = pagou a mensalidade esperada no mês, pelo calendário real da turma (a partir da data do 1º pagamento; rematrícula conta como pagamento). Quem cancelou continua devendo na conta (é a perda); quem concluiu sai. Matrícula sem turma ou turma sem 1º pagamento fica fora da base e a cobertura vira parcial.</p>}
        {medida === "pagantes" && <p className="text-xs" style={{ color: "var(--text-muted)" }}>Pagamentos observados = quem aparece pagando no relatório do mês. Não é retenção definitiva.</p>}
        <MapaCalor linhas={linhas} aoClicar={(co, m) => {
          const s = cs.find((c) => c.coorte === co)?.serie.find((x: Livre) => x.mes === m);
          abrir(`${rot(co)} · ${m}`, s?.[campo]);
        }} />
      </Cartao>
      <Cartao titulo="Comparar turmas" nota="Até três coortes mensais ou três ciclos do Dashboard Comercial (o ciclo de cada coorte vem do cadastro real; sem ciclo cadastrado, usa o semestre). Com 'mesma maturidade', as curvas param no mês que todas já viveram."
        acoes={<div className="flex flex-wrap items-center gap-2">
          <SeletorDim valor={modo} aoMudar={(k) => setModo(k as "coortes" | "semestres")} opcoes={[["coortes", "Coortes mensais"], ["semestres", "Ciclos"]]} />
          <label className="text-xs flex items-center gap-1"><input type="checkbox" checked={mesma} onChange={(e) => setMesma(e.target.checked)} /> mesma maturidade</label>
        </div>}>
        <div className="flex flex-wrap gap-2">
          {(modo === "coortes" ? cs.map((c) => [c.coorte, rot(c.coorte)]) : sems.map((s) => [s.semestre, `${s.semestre} (${s.matriculas})`])).map(([k, r]) => {
            const lista = modo === "coortes" ? sel : selSem;
            const on = lista.includes(k);
            const setL = modo === "coortes" ? setSel : setSelSem;
            return <button key={k} type="button" className="controle" aria-pressed={on} style={on ? { borderColor: "var(--primary)", color: "var(--primary)" } : undefined}
              onClick={() => setL((s) => (on ? s.filter((x) => x !== k) : [...s, k].slice(-3)))}>{r}</button>;
          })}
        </div>
        {itens.length && tam ? (
          <>
            <div className="grid gap-5 lg:grid-cols-2">
              <div><p className="rotulo mb-1">{medida === "pagantes" ? "Pagaram no mês" : medida === "financeira" ? "Pagaram a mensalidade esperada" : "Ativos (acadêmico)"} (%)</p>
                <GraficoFin formato="numero" descricao="Curva de permanência por turma" rotulos={rotM}
                  series={itens.map((x) => ({ rotulo: x.nome, dados: corta(x.serie).map((s) => num(s?.perm?.valor)) }))} /></div>
              <div><p className="rotulo mb-1">Contribuição acumulada por aluno (R$; entrada quando faltam os custos recorrentes)</p>
                <GraficoFin descricao="Contribuição acumulada por aluno" rotulos={rotM}
                  series={itens.map((x) => ({ rotulo: x.nome, dados: corta(x.serie).map((s) => emReais(s?.contrib)) }))} /></div>
            </div>
            <div>
              <p className="rotulo mb-1">Cobertura dos dados de entrada por mês</p>
              <div className="overflow-x-auto"><table className="text-xs tabular-nums"><thead><tr><th className="text-left pr-3">Turma</th>{rotM.map((m) => <th key={m} className="px-1">{m}</th>)}</tr></thead>
                <tbody>{itens.map((x) => <tr key={x.nome}><td className="pr-3 font-semibold">{x.nome}</td>{corta(x.serie).map((s, k) => {
                  const [sim, tit] = SIMBOLO_NAT[s?.nat] || SIMBOLO_NAT.indisponivel;
                  return <td key={k} className="px-1 text-center" title={tit}>{sim}</td>;
                })}</tr>)}</tbody></table></div>
              <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>✓ caixa conferido · ◐ estimado pela comissão reportada · ⊘ sem dado</p>
            </div>
          </>
        ) : <Estado vazio={modo === "semestres" && !sems.length ? "Sem ciclos no período." : "Escolha ao menos uma turma acima."} />}
      </Cartao>
      <Cartao titulo="Permanência financeira por turma"
        nota="Turmas reais do calendário (Dashboard Comercial). M0 = mês do 1º pagamento da turma. Mensalidades esperadas até o último mês fechado × pagas.">
        <Tabela<Livre> linhas={(q.data?.turmas || []) as Livre[]} chave={(t) => `${t.turma}-${t.primeiro_pagamento}`}
          vazio="Nenhuma matrícula ligada a turma com data do 1º pagamento. Preencha o 1º pagamento das turmas em Administração → Calendário."
          colunas={[
            ["Turma", (t) => t.turma], ["1º pagamento", (t) => rot(String(t.primeiro_pagamento))], ["Matrículas", (t) => t.matriculas],
            ["Meses vividos", (t) => t.meses_vividos],
            ["Mensalidades pagas / esperadas", (t) => `${t.mensalidades_pagas} / ${t.mensalidades_esperadas}`],
            ["Permanência financeira", (t) => <CelM m={t.permanencia_financeira_acumulada} t={`Permanência financeira · ${t.turma}`} abrir={abrir} />],
            ["Último mês", (t) => { const u = t.serie[t.serie.length - 1]; return u ? <CelM m={u.permanencia_financeira} t={`${t.turma} · ${u.mes}`} abrir={abrir} /> : "—"; }],
          ]} />
        {Number(q.data?.turmas?.[0]?.sem_base_de_cobranca || 0) > 0 && (
          <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>{q.data?.turmas[0].sem_base_de_cobranca} matrícula(s) do período sem turma ou sem 1º pagamento ficam fora desta conta.</p>
        )}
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
    <div className="fin-sub flex-wrap" role="group" aria-label="Escolha">
      {opcoes.map(([k, t]) => <button key={k} type="button" aria-pressed={valor === k} onClick={() => aoMudar(k)}>{t}</button>)}
    </div>
  );
}

// ── 3. Rentabilidade ───────────────────────────────────────────────────────
const cacDe = (l: Livre) => num(l.indicadores.cac_completo?.valor) ?? num(l.indicadores.cac_midia?.valor);
const ltvDe = (l: Livre) => num(l.indicadores.ltv_contribuicao_realizado?.valor) ?? num(l.indicadores.ltv_bruto_realizado?.valor);
const pontosDe = (linhas: Livre[]) => linhas.filter((l) => cacDe(l) !== null && ltvDe(l) !== null)
  .map((l) => ({ rotulo: l.grupo, x: cacDe(l)!, y: ltvDe(l)!, n: l.matriculas_validas }));

/** Gráfico só quando há dado; senão uma linha curta com o motivo (não um retângulo vazio). */
function OuVazio({ tem, motivo, children }: { tem: boolean; motivo: string; children: ReactNode }) {
  return tem ? <>{children}</> : <p className="text-sm py-2" style={{ color: "var(--text-muted)" }}>{motivo}</p>;
}

function AreaRentabilidade({ filtros, fresh, abrir, dim, setDim }: PropsArea & { dim: string; setDim: (k: string) => void }) {
  const q = useDash("rentabilidade", filtros, fresh, dim);
  const ex = useDash("executiva", filtros, fresh);
  const pb = useDash("payback", filtros, fresh);
  const [coorte, setCoorte] = useState<string>("");
  const linhas: Livre[] = q.data?.linhas || [];
  const pontos = useMemo(() => pontosDe(linhas), [linhas]);
  const csPb: Livre[] = pb.data?.coortes || [];
  const c = csPb.find((x) => x.coorte === coorte) || csPb[0];
  const top = linhas.slice(0, 12);
  return (
    <div className="flex flex-col gap-5">
      <Cartao titulo="Da entrada ao resultado (todo o recorte)" nota="Entrada, custos recorrentes, contribuição, custos de aquisição e resultado.">
        {ex.isLoading ? <Estado carregando /> : <Cascata passos={ex.data?.cascata || []} />}
      </Cartao>
      <Cartao titulo="CAC e LTV por segmento" acoes={<SeletorDim valor={dim} aoMudar={setDim} opcoes={[["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"], ["nivel", "Nível"], ["instituicao_codigo", "Instituição"]]} />}
        nota="LTV de contribuição quando há custos recorrentes; senão o LTV sem eles. CAC operacional quando há custos de aquisição; senão o de mídia.">
        {q.isLoading ? <Estado carregando /> : q.isError ? <Estado erro={textoErro(q.error)} /> : !linhas.length ? <Estado vazio="Sem matrículas neste recorte." /> : (
          <div className="grid gap-5 lg:grid-cols-2">
            <OuVazio tem={top.some((l) => cacDe(l) !== null || ltvDe(l) !== null)} motivo="Nenhum segmento tem CAC ou LTV conhecido: falta gasto de mídia lançado ou relatório de repasse.">
              <GraficoFin tipo="bar" descricao="CAC e LTV por segmento (maiores volumes)" rotulos={top.map((l) => String(l.grupo).slice(0, 22))} series={[
                { rotulo: "CAC", dados: top.map(cacDe) }, { rotulo: "LTV", dados: top.map(ltvDe) },
              ]} altura={320} />
            </OuVazio>
            <OuVazio tem={pontos.length > 0} motivo="Para cruzar CAC e LTV é preciso gasto de mídia lançado, matrículas atribuídas a canais e LTV conhecido.">
              <Bolhas pontos={pontos} />
            </OuVazio>
          </div>
        )}
      </Cartao>
      <Cartao titulo="Curva de payback" nota="Contribuição acumulada da coorte contra o custo para trazê-la. O payback é o mês em que a linha cruza o custo. O caixa entra no mês em que o repasse foi recebido."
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
      ["LTV", (l) => <CelM m={l.indicadores.ltv_bruto_realizado} t="LTV" abrir={abrir} />],
      ["LTV/CAC", (l) => <CelM m={l.indicadores.ltv_cac} t="LTV/CAC" abrir={abrir} />],
      ["Retorno s/ aquisição", (l) => <CelM m={l.indicadores.retorno_sobre_aquisicao} t="Retorno sobre aquisição" abrir={abrir} />],
      ["Resultado", (l) => <CelM m={l.indicadores.resultado_apos_aquisicao} t="Resultado após aquisição" abrir={abrir} />],
    ]} />
  );
}

// ── 4. Marketing ───────────────────────────────────────────────────────────
const ORDENS: [string, string][] = [["matriculas", "Mais matrículas"], ["cac", "Menor CAC"], ["ltv_cac", "Maior LTV/CAC"]];

function AreaMarketing({ filtros, fresh, abrir, dim, setDim, irPara }: PropsArea & { dim: string; setDim: (k: string) => void; irPara: IrPara }) {
  const origem = DIMS_ORIGEM.includes(dim);
  const q = useDash(origem ? "canal" : "rentabilidade", filtros, fresh, dim);
  const [ordem, setOrdem] = useState("matriculas");
  const brutas: Livre[] = q.data?.linhas || [];
  const linhas = useMemo(() => {
    const l = [...brutas];
    const k = (x: Livre) => (ordem === "cac" ? cacDe(x) : num(x.indicadores.ltv_cac?.valor));
    if (ordem !== "matriculas") l.sort((a, b) => { const va = k(a), vb = k(b); if (va === null) return 1; if (vb === null) return -1; return ordem === "cac" ? va - vb : vb - va; });
    return l;
  }, [brutas, ordem]);
  const pontos = useMemo(() => pontosDe(linhas), [linhas]);
  if (q.isLoading || q.isError) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : null} />;
  const top = linhas.slice(0, 12);
  const temCac = top.some((l) => !nulo(l.indicadores.cac_midia?.valor) || !nulo(l.indicadores.cac_completo?.valor));
  return (
    <div className="flex flex-col gap-5">
      <Cobertura1 d={q.data} />
      <Cartao titulo="Desempenho por origem e segmento"
        acoes={<SeletorDim valor={dim} aoMudar={setDim} opcoes={[["canal", "Canal"], ["campanha", "Campanha"], ["anuncio", "Anúncio"], ["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"]]} />}
        nota="A origem vem do primeiro anúncio do contato no CRM. CAC de mídia = só o gasto em anúncios; operacional = mídia + equipe e demais custos de aquisição.">
        {!linhas.length ? <Estado vazio="Sem matrículas atribuídas neste recorte." acao={<button type="button" className="controle" onClick={() => irPara("admin", "preparacao")}>Ver o que falta</button>} /> : (
          <div className="grid gap-5 lg:grid-cols-2">
            <div>
              <p className="rotulo mb-1">Matrículas ({nomeDim(dim).toLowerCase()}, maiores volumes)</p>
              <GraficoFin tipo="bar" formato="numero" descricao="Matrículas por origem" rotulos={linhas.slice(0, 12).map((l) => String(l.grupo).slice(0, 22))}
                series={[{ rotulo: "Matrículas", dados: linhas.slice(0, 12).map((l) => l.matriculas_validas) }]} altura={280} />
            </div>
            <div>
              <p className="rotulo mb-1">CAC × LTV (tamanho = matrículas)</p>
              <OuVazio tem={pontos.length > 0} motivo="Sem pontos para cruzar: falta gasto de mídia lançado no mês, atribuição de canal ou LTV conhecido. Veja a Central de preparação.">
                <Bolhas pontos={pontos} />
              </OuVazio>
            </div>
            <div className="lg:col-span-2">
              <p className="rotulo mb-1">CAC de mídia e operacional</p>
              <OuVazio tem={temCac} motivo="Nenhum grupo tem CAC: o gasto de mídia dos meses do recorte não foi lançado ou conferido.">
                <GraficoFin tipo="bar" descricao="CAC de mídia e operacional por origem" rotulos={top.map((l) => String(l.grupo).slice(0, 22))} series={[
                  { rotulo: "CAC de mídia", dados: top.map((l) => num(l.indicadores.cac_midia?.valor)) },
                  { rotulo: "CAC operacional", dados: top.map((l) => num(l.indicadores.cac_completo?.valor)) },
                ]} altura={260} />
              </OuVazio>
            </div>
          </div>
        )}
      </Cartao>
      <Cartao titulo={`Ranking por ${nomeDim(dim).toLowerCase()}`} acoes={<SeletorDim valor={ordem} aoMudar={setOrdem} opcoes={ORDENS} />}
        nota="Sem dado fica no fim da lista, nunca como zero. O CSV baixa esta mesma tabela, com os filtros aplicados.">
        <Ranking linhas={linhas} dim={dim} abrir={abrir} marketing />
      </Cartao>
    </div>
  );
}

// ── 5. Receitas e despesas ─────────────────────────────────────────────────
function AreaReceitas({ perm, filtros, fresh, parametros, recarregar }: { perm: Perm; filtros: Filtros; fresh: number; parametros: Livre; recarregar: () => void }) {
  const q = useDash("executiva", { de: filtros.de, ate: filtros.ate, ...(filtros.data_corte ? { data_corte: filtros.data_corte } : {}) }, fresh);
  const [msg, setMsg] = useState<{ t: string; tom: "ok" | "bad" | "warn" } | null>(null);
  const avisar = (t: string, tom: "ok" | "bad" | "warn" = "ok") => setMsg({ t, tom });
  const rl: Livre[] = q.data?.relogios || [];
  const pm: Livre[] = q.data?.por_mes_pagamento || [];
  const segmento = Object.keys(filtros).some((k) => !["de", "ate", "data_corte"].includes(k) && filtros[k]);
  return (
    <div className="flex flex-col gap-5">
      {msg && <div className="caixa-aviso" data-tom={msg.tom} role="status">{msg.t}</div>}
      {segmento && <div className="caixa-aviso" data-tom="warn" role="status">Esta área mostra o total da empresa: os filtros de canal, polo, curso e campanha não se aplicam aqui.</div>}
      <Cartao titulo={<span className="flex flex-wrap items-center gap-2">Comissão e caixa: três datas diferentes <SeloEscopo global /></span>}
        nota="Mês do pagamento do aluno (quando a comissão nasce), competência da comissão (como a instituição organiza o relatório) e data efetiva do recebimento do repasse (quando o dinheiro chegou). O caixa e o payback usam só a última.">
        {q.isLoading ? <Estado carregando /> : !rl.length ? <Estado vazio="Nenhum relatório de repasse importado. Importe em Administração → Importação." /> : (
          <>
            <GraficoFin tipo="bar" descricao="Comissão por mês de pagamento, por competência e caixa por data de recebimento" rotulos={rl.map((x) => x.mes)} series={[
              { rotulo: "Comissão (mês do pagamento)", dados: rl.map((x) => emReais(x.comissao_por_pagamento_centavos)) },
              { rotulo: "Comissão (competência)", dados: rl.map((x) => emReais(x.comissao_por_competencia_centavos)) },
              { rotulo: "Caixa (data do recebimento)", dados: rl.map((x) => emReais(x.repasse_recebido_total_centavos)) },
            ]} />
            <Tabela linhas={rl} colunas={[["Mês", (x) => x.mes],
              ["Comissão pelo pagamento", (x) => centavos(x.comissao_por_pagamento_centavos)],
              ["Ainda não conciliada", (x) => centavos(x.reportada_nao_conciliada_centavos)],
              ["Comissão pela competência", (x) => (nulo(x.comissao_por_competencia_centavos) ? <span style={{ color: "var(--text-muted)" }}>não informada</span> : centavos(x.comissao_por_competencia_centavos))],
              ["Recebido no mês", (x) => centavos(x.repasse_recebido_total_centavos)],
              ["Recebido e conciliado", (x) => centavos(x.caixa_por_recebimento_centavos)],
              ["Extrato do mês", (x) => (x.cobertura_caixa ? <SeloNatureza natureza="realizado" titulo={`conferido (${x.cobertura_caixa})`} /> : <SeloNatureza natureza="indisponivel" titulo="extrato do mês não marcado como conferido" />)],
            ]} />
          </>
        )}
      </Cartao>
      <details className="cartao p-4">
        <summary className="cursor-pointer font-semibold">Detalhe por mês de pagamento (pago pelos alunos, apurada pela regra, saldo)</summary>
        <div className="mt-3">
          <Tabela linhas={pm} vazio="Nenhum relatório importado." colunas={[["Mês", (x) => x.mes], ["Pago pelos alunos", (x) => centavos(x.recebido_aluno)], ["Reportada", (x) => centavos(x.comissao_reportada)],
            ["Apurada", (x) => centavos(x.comissao_apurada)], ["Recebido", (x) => centavos(x.repasse_alocado)], ["Saldo a receber", (x) => centavos(x.saldo_a_repassar_estimado)]]} />
        </div>
      </details>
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
const SUBS: [SubAdmin, string][] = [["preparacao", "Central de preparação"], ["importacao", "Importação"], ["pendencias", "Pendências"],
  ["config", "Regras e calendário"], ["cobertura", "Cobertura"], ["qualidade", "Qualidade dos dados"], ["auditoria", "Auditoria da coorte"]];

function AreaAdmin({ perm, parametros, recarregar, filtros, abrir, sub, setSub, irPara }: {
  perm: Perm; parametros: Livre; recarregar: () => void; filtros: Filtros; abrir: Abrir; sub: SubAdmin; setSub: (s: SubAdmin) => void; irPara: IrPara;
}) {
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
      {sub === "preparacao" && <CentralPreparacao irPara={irPara} dataCorte={filtros.data_corte} />}
      {sub === "config" && <Configuracoes so="config" perm={perm} parametros={parametros} avisar={avisar} recarregarStatus={recarregar} />}
      {sub === "importacao" && <Importacao perm={perm} avisar={avisar} />}
      {sub === "pendencias" && <Pendencias perm={perm} avisar={avisar} />}
      {sub === "cobertura" && <Cobertura perm={perm} avisar={avisar} />}
      {sub === "auditoria" && <Metricas perm={perm} avisar={avisar} />}
      {sub === "qualidade" && (ql.isLoading ? <Estado carregando /> : ql.data ? <Qualidade d={ql.data} Cel={Cel} /> : <Estado erro={textoErro(ql.error)} />)}
    </div>
  );
}
