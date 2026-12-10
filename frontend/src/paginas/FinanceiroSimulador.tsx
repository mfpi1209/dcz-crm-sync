import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useRef, useState } from "react";
import {
  Abas, Aviso, baixar, Cartao, DetalheMetrica, GraficoFin, Kpi, type Livre, mes, type Natureza, naturezaDe, nulo, numero, reais, req, SeloNatureza,
  Tabela, textoErro, valorDe, valorMetrica, ValorSinal,
  ComoUsar,
} from "./financeiro/comum";
import { TUTORIAL_SIMULADOR } from "./financeiro/tutoriais";

/**
 * Planejamento e Simulação (página `financeiro_simulador`, etapa 6). A tela só coleta premissas e
 * exibe o que o servidor calcula (POST /api/financeiro/simulador/simular, financeiro/simulador.py):
 * nenhuma fórmula aqui. Toda saída do simulador é PROJEÇÃO; o histórico aparece como realizado ou
 * estimativa, com a origem. Nulo = indisponível, nunca zero. Salvar cenário/meta exige
 * `financeiro_simulador` (o servidor confere); consultar aceita também `financeiro_consultar`.
 */

const S = "/api/financeiro/simulador";
const M = "/api/financeiro/metas";

type Aba = "resumo" | "mensal" | "caixa" | "cacmax" | "permanencia" | "cenarios" | "distribuicao" | "metas" | "salvos";
const ABAS: [Aba, string][] = [
  ["resumo", "Investimento, CAC e matrículas"], ["mensal", "Projeção mensal"], ["caixa", "Payback e fluxo de caixa"], ["cacmax", "CAC máximo"],
  ["permanencia", "Permanência"], ["cenarios", "Cenários"], ["distribuicao", "Distribuição do investimento"], ["metas", "Metas"], ["salvos", "Cenários salvos"],
];
const NOMES: Record<string, string> = {
  ltv_bruto: "LTV bruto projetado", ltv_contribuicao: "LTV de contribuição projetado", cac_midia: "CAC de mídia", cac_completo: "CAC completo",
  ltv_cac: "LTV/CAC", payback_contribuicao: "Payback de contribuição (caixa)", payback_bruto: "Payback bruto (caixa)",
  margem_contribuicao: "Margem de contribuição por matrícula", resultado_apos_aquisicao: "Resultado após aquisição por matrícula",
  matriculas: "Matrículas no horizonte", investimento_midia: "Investimento em mídia", comissao: "Comissão (competência)", repasse: "Repasse (caixa)",
  fluxo_acumulado: "Fluxo de caixa acumulado", exposicao_maxima_caixa: "Exposição máxima de caixa", payback_investimento: "Payback do investimento (mês)",
  payback_unitario: "Payback por matrícula (mês)", cac_maximo: "CAC máximo aceitável", ltv_contribuicao_realizado: "LTV de contribuição realizado",
  margem_contribuicao_realizada: "Margem de contribuição", permanencia_academica_atual: "Permanência acadêmica atual",
  matriculas_validas: "Matrículas válidas", repasse_caixa: "Repasse em caixa", comissao_reportada: "Comissão reportada",
};
const nome = (k: string) => NOMES[k] || String(k).replace(/_/g, " ");
/** No resumo do portfólio a margem é o total do horizonte. */
const nomeR = (k: string) => (k === "margem_contribuicao" ? "Margem de contribuição no horizonte" : nome(k));
/** Indicadores realizados (histórico e metas): a margem do motor é o total do período. */
const nomeM = (k: string) => nome(k === "margem_contribuicao" ? "margem_contribuicao_realizada" : k);
const pct = (v: unknown) => (nulo(v) ? "indisponível" : `${numero(v)}%`);
const UN_RESUMO: Record<string, (v: unknown) => string> = {
  matriculas: numero, investimento_midia: reais, comissao: reais, repasse: reais, margem_contribuicao: reais, fluxo_acumulado: reais,
  exposicao_maxima_caixa: reais, payback_investimento: mes, ltv_bruto: reais, ltv_contribuicao: reais, cac_midia: reais, cac_completo: reais,
  ltv_cac: numero, payback_unitario: mes, cac_maximo: reais,
};
/** Valor do resumo com o status do motor: payback nulo pode ser "não alcançado" (calculado). */
const vr = (r: Livre, k: string) => (nulo(r[k]) && r[`${k}_status`] === "nao_alcancado" ? "não alcançado" : (UN_RESUMO[k] || numero)(r[k]));
const fmtU = (v: unknown, u: string) => (u === "BRL" ? reais(v) : u === "percentual" ? pct(v) : numero(v));
const MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"];
const AJ: Record<string, string> = { cac_pct: "CAC", permanencia_pp: "Permanência (p.p.)", mensalidade_pct: "Mensalidade", volume_pct: "Volume" };
const COLS_AJ = Object.keys(AJ);

type Seg = { nome: string; participacao_pct: string; mensalidade: string; comissao_pct: string };
type LinhaDist = { tipo: string; nome: string; participacao_pct: string; cac_midia: string; segmento: string };
type Dist = { investimento_total_mensal: string; linhas: LinhaDist[] };

function ym(desloc: number) {
  const h = new Date();
  const d = new Date(h.getFullYear(), h.getMonth() + desloc, 1);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
}
const PADRAO = () => ({
  p: { inicio: ym(1), horizonte_meses: "24", modo_aquisicao: "investimento" } as Record<string, string>,
  segs: [{ nome: "EAD", participacao_pct: "", mensalidade: "", comissao_pct: "30" }, { nome: "Demais modalidades", participacao_pct: "", mensalidade: "", comissao_pct: "25" }] as Seg[],
  origem: { segmentos: "manual" } as Livre,
});
const DIST_PADRAO = (): Dist => ({
  investimento_total_mensal: "",
  linhas: [{ tipo: "canal", nome: "Google", participacao_pct: "", cac_midia: "", segmento: "" }, { tipo: "canal", nome: "Meta", participacao_pct: "", cac_midia: "", segmento: "" }],
});
const natOrigem = (o: Livre | string | undefined): [Natureza, string] =>
  typeof o === "string" ? [o as Natureza, ""] : [(o?.natureza || "manual") as Natureza, o?.base || ""];

export function FinanceiroSimulador({ embutido }: { embutido?: boolean } = {}) {
  const status = useQuery({ queryKey: ["financeiro", "status"], queryFn: () => req("/api/financeiro/status") });
  const podeSalvar = !!status.data?.permissoes?.financeiro_simulador;
  const semPerm = podeSalvar ? undefined : "Precisa da permissão Planejamento e Simulação";

  const ini = PADRAO();
  const [p, setP] = useState<Record<string, string>>(ini.p);
  const [segs, setSegs] = useState<Seg[]>(ini.segs);
  const [saz, setSaz] = useState<string[]>(Array(12).fill(""));
  const [cen, setCen] = useState<Record<string, Record<string, string>>>({ conservador: {}, otimista: {} });
  const [origem, setOrigem] = useState<Livre>(ini.origem);
  const [dist, setDist] = useState<Dist>(DIST_PADRAO());
  const [hist, setHist] = useState<Livre | null>(null);
  const [histMsg, setHistMsg] = useState<ReactNode>("");
  const [ultimo, setUltimo] = useState<Livre | null>(null);
  const [cenarioId, setCenarioId] = useState<number | null>(null);
  const [nomeCen, setNomeCen] = useState("");
  const [msg, setMsg] = useState<{ t: string; erro?: boolean } | null>(null);
  const [aba, setAba] = useState<Aba>("resumo");
  const [detalhe, setDetalhe] = useState<Livre | null>(null);
  const [ocupado, setOcupado] = useState(false);
  // auditoria item 3: mudar premissa marca o resultado como desatualizado e recalcula (300 ms de espera,
  // a requisição anterior é cancelada); resposta velha nunca sobrescreve a nova.
  const [desatualizado, setDesatualizado] = useState(false);
  const emVoo = useRef<AbortController | null>(null);
  const seq = useRef(0);   // só a resposta da última chamada vale, mesmo se o cancelamento chegar tarde
  const primeira = useRef(true);

  const salvos = useQuery({
    queryKey: ["financeiro", "cenarios"], enabled: aba === "salvos" || aba === "metas",
    queryFn: async () => (await req(`${S}/cenarios`)).data as Livre[],
  });

  const mudarP = (k: string, v: string) => {
    setP((x) => ({ ...x, [k]: v }));
    if (origem[k]) setOrigem((o) => ({ ...o, [k]: "manual" }));
  };
  const mudarSeg = (i: number, k: keyof Seg, v: string) => {
    setSegs((s) => s.map((x, j) => (j === i ? { ...x, [k]: v } : x)));
    if (origem.segmentos) setOrigem((o) => ({ ...o, segmentos: "manual" }));
  };

  function coletar() {
    return {
      ...p,
      curva_pagantes_pct: p.curva_pagantes_pct ? p.curva_pagantes_pct.split(/[;\s]+/).filter(Boolean) : [],
      segmentos: segs,
      sazonalidade_pct: saz.some(Boolean) ? saz : null,
      cenario_conservador: cen.conservador,
      cenario_otimista: cen.otimista,
      origem,
    };
  }
  const corpo = () => ({ premissas: coletar(), distribuicao: dist.linhas.length ? dist : null });

  function preencher(pr: Livre) {
    const novo: Record<string, string> = {};
    Object.entries(pr).forEach(([k, v]) => {
      if (["segmentos", "sazonalidade_pct", "cenario_conservador", "cenario_otimista", "origem"].includes(k)) return;
      novo[k] = Array.isArray(v) ? v.join("; ") : nulo(v) ? "" : String(v);
    });
    setP(novo);
    setSegs(pr.segmentos?.length ? pr.segmentos : [{ nome: "", participacao_pct: "", mensalidade: "", comissao_pct: "" }]);
    setSaz(MESES.map((_, k) => String(pr.sazonalidade_pct?.[k] ?? "")));
    setCen({ conservador: pr.cenario_conservador || {}, otimista: pr.cenario_otimista || {} });
    setOrigem(pr.origem || {});
  }

  async function simular(c = corpo()) {
    emVoo.current?.abort();
    const ctl = new AbortController();
    emVoo.current = ctl;
    const meu = ++seq.current;
    setOcupado(true);
    setMsg({ t: "Simulando…" });
    try {
      const u = (await req(`${S}/simular`, c, "POST", ctl.signal)).data;
      if (ctl.signal.aborted || meu !== seq.current) return false;
      setUltimo(u);
      setDesatualizado(false);
      setMsg({ t: `Simulado: ${u.inicio}, ${u.horizonte_meses} meses · simulador ${u.simulador_versao} · motor ${u.motor_versao}` });
      return true;
    } catch (e) {
      if (ctl.signal.aborted || meu !== seq.current) return false;
      setMsg({ t: `${textoErro(e)} O resultado abaixo é das premissas anteriores.`, erro: true });
      return false;
    } finally {
      if (emVoo.current === ctl) setOcupado(false);
    }
  }

  useEffect(() => {
    if (primeira.current) { primeira.current = false; return; }
    if (!ultimo) return;          // ainda não simulou: nada a recalcular
    setDesatualizado(true);
    const t = window.setTimeout(() => { simular(); }, 800);
    return () => window.clearTimeout(t);
  }, [p, segs, saz, cen, dist]); // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => () => emVoo.current?.abort(), []);

  async function usarHistorico(filtros: Record<string, string>) {
    setHistMsg("Calculando…");
    try {
      const h = (await req(`${S}/historico?${new URLSearchParams(filtros)}`)).data;
      const s = h.sugestoes as Livre;
      const novoP = { ...p };
      const novaOrigem = { ...origem };
      let n = 0;
      // auditoria item 4: premissa que veio de um histórico anterior e agora não tem base é limpa
      // (não fica o número velho como se fosse do novo recorte); o que foi digitado à mão fica.
      const doHistorico = (k: string) => origem[k] && typeof origem[k] === "object" && origem[k].natureza !== "manual";
      Object.entries(s).forEach(([k, x]) => {
        if (k === "segmentos" || k === "curva_pagantes_pct") return;
        if (nulo(x?.valor)) {
          if (doHistorico(k)) { novoP[k] = ""; novaOrigem[k] = { natureza: "indisponivel", base: x?.motivo || "sem base no histórico" }; }
          return;
        }
        novoP[k] = String(x.valor);
        novaOrigem[k] = { natureza: x.natureza, base: x.base };
        n++;
      });
      if (!s.curva_pagantes_pct?.valor && doHistorico("curva_pagantes_pct")) {
        novoP.curva_pagantes_pct = "";
        novaOrigem.curva_pagantes_pct = { natureza: "indisponivel", base: s.curva_pagantes_pct?.motivo || "sem base no histórico" };
      }
      if (s.curva_pagantes_pct?.valor) {
        novoP.curva_pagantes_pct = s.curva_pagantes_pct.valor.join("; ");
        novaOrigem.curva_pagantes_pct = { natureza: s.curva_pagantes_pct.natureza, base: s.curva_pagantes_pct.base, pontos: s.curva_pagantes_pct.pontos };
        n++;
      }
      if (s.segmentos?.length) {
        setSegs(s.segmentos.map((g: Livre) => ({
          nome: g.nome, participacao_pct: String(g.participacao_pct.valor ?? ""), mensalidade: String(g.mensalidade.valor ?? ""), comissao_pct: String(g.comissao_pct.valor ?? ""),
        })));
        novaOrigem.segmentos = { natureza: "estimativa", base: "participação realizada; mensalidade e comissão estimadas do histórico" };
        n++;
      } else if (doHistorico("segmentos")) {
        setSegs([{ nome: "", participacao_pct: "", mensalidade: "", comissao_pct: "" }]);
        novaOrigem.segmentos = { natureza: "indisponivel", base: "sem base no histórico deste recorte" };
      }
      setP(novoP);
      setOrigem(novaOrigem);
      setHist(h);
      const faltam = Object.entries(s).filter(([, x]) => !Array.isArray(x) && nulo(x?.valor)).map(([k, x]) => `${nome(k)} (${x.motivo})`);
      setHistMsg(<>{n} premissas preenchidas a partir de {h.periodo}.{faltam.length > 0 && <> <b>Sem base:</b> {faltam.join("; ")}.</>}</>);
    } catch (e) {
      setHistMsg(textoErro(e));
    }
  }

  async function salvar() {
    try {
      const c = (await req(`${S}/cenarios${cenarioId ? `/${cenarioId}` : ""}`, { nome: nomeCen, ...corpo() }, cenarioId ? "PUT" : "POST")).data;
      setCenarioId(c.id);
      setMsg({ t: `Cenário "${c.nome}" salvo (revisão ${c.revisao}).` });
      salvos.refetch();
    } catch (e) { setMsg({ t: textoErro(e), erro: true }); }
  }
  async function abrir(id: number) {
    try {
      const c = (await req(`${S}/cenarios/${id}`)).data;
      setCenarioId(c.id);
      setNomeCen(c.nome);
      preencher(c.premissas);
      const d = c.distribuicao || DIST_PADRAO();
      setDist(d);
      setAba("resumo");
      if (await simular({ premissas: c.premissas, distribuicao: c.distribuicao })) {
        setMsg({ t: `Cenário "${c.nome}" aberto (revisão ${c.revisao}). Salvar grava uma nova revisão.` });
      }
    } catch (e) { setMsg({ t: textoErro(e), erro: true }); }
  }
  function novo() {
    const n = PADRAO();
    setP(n.p); setSegs(n.segs); setOrigem(n.origem); setSaz(Array(12).fill("")); setCen({ conservador: {}, otimista: {} });
    setDist(DIST_PADRAO()); setCenarioId(null); setNomeCen(""); setHist(null); setUltimo(null); setMsg(null);
  }

  /** Campo de premissa com o selo da origem (histórico ou manual). */
  const campo = ({ k, rotulo, tipo, dica, largo, titulo }: { k: string; rotulo: string; tipo?: string; dica?: string; largo?: boolean; titulo?: string }) => {
    const o = origem[k];
    const [nat, base] = natOrigem(o);
    const pontos = k === "curva_pagantes_pct" && o?.pontos ? (o.pontos as Livre[]).map((x) => `${x.mes}: ${x.valor}% (${x.coortes_base} matrículas)`).join("\n") : titulo;
    return (
      <label key={k} className="flex flex-col gap-1" style={largo ? { gridColumn: "span 2" } : undefined}>
        <span className="rotulo flex flex-wrap items-center gap-1">{rotulo} {o && <SeloNatureza natureza={nat} titulo={base} />}</span>
        <input className="controle" type={tipo || "text"} inputMode={tipo ? undefined : "decimal"} value={p[k] ?? ""} placeholder={dica} title={pontos}
          onChange={(e) => mudarP(k, e.target.value)} />
      </label>
    );
  };
  const grade = { display: "grid", gap: "0.6rem", gridTemplateColumns: "repeat(auto-fill, minmax(150px, 1fr))", alignItems: "end" } as const;

  /** KPI de uma métrica do motor (clicável) ou de um valor do resumo da projeção. */
  const KpiM = ({ titulo, m }: { titulo: string; m: Livre }) => (
    <Kpi titulo={titulo} valor={valorMetrica(m)} natureza={naturezaDe(m)} nota={m?.motivo || m?.observacao} negativo={!nulo(m?.valor) && Number(m.valor) < 0}
      aoClicar={m ? () => setDetalhe(m) : undefined} />
  );
  const KpiV = ({ titulo, texto, nota, v, nat }: { titulo: string; texto: string; nota?: string; v?: unknown; nat?: Natureza }) => (
    <Kpi titulo={titulo} valor={texto} nota={nota} negativo={!nulo(v) && Number(v) < 0} natureza={nat || (texto.includes("indisponível") ? "indisponivel" : "projecao")} />
  );
  const Cel = ({ m }: { m: Livre | null | undefined }) => !m ? <span style={{ color: "var(--text-muted)" }}>—</span> : (
    <span className="inline-flex flex-wrap items-center gap-1">
      <button type="button" className="tabular-nums hover:underline" onClick={() => setDetalhe(m)} style={nulo(m.valor) ? { color: "var(--text-muted)" } : undefined}>
        {valorMetrica(m)}
      </button>
      <SeloNatureza natureza={naturezaDe(m)} titulo={m.motivo} />
    </span>
  );
  const Kpis = ({ children }: { children: ReactNode }) => (
    <div className="grid gap-3" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))" }}>{children}</div>
  );
  const semSim = <Aviso>Clique em Simular para ver esta visão.</Aviso>;
  const sinal = (v: unknown, f: (x: unknown) => string = reais) => <ValorSinal v={v} texto={f(v)} />;

  function visao(): ReactNode {
    const u = ultimo;
    if (aba === "metas") return <Metas podeSalvar={podeSalvar} semPerm={semPerm} salvos={salvos.data || []} Cel={Cel} />;
    if (aba === "salvos") return <Salvos podeSalvar={podeSalvar} semPerm={semPerm} lista={salvos} abrir={abrir} cenarioId={cenarioId} setCenarioId={setCenarioId} />;
    if (aba === "distribuicao") return <Distribuicao dist={dist} setDist={setDist} simular={() => simular()} res={u?.distribuicao} ocupado={ocupado} />;
    if (!u) return semSim;
    const ui = u.unitario.indicadores, t = u.projecao.totais, ms: Livre[] = u.projecao.meses, m0 = ms[0] || {};
    if (aba === "resumo") return (
      <>
        {hist && (
          <Cartao titulo={`Realizado no histórico (${hist.periodo})`} nota="Resultado do motor das etapas 1 a 5, com a cobertura de cada fonte. Não se mistura com a projeção abaixo.">
            <Kpis>{Object.entries(hist.realizado as Livre).map(([k, m]) => <KpiM key={k} titulo={nomeM(k)} m={m} />)}</Kpis>
          </Cartao>
        )}
        <Cartao titulo="Projeção: investimento, CAC e matrículas" nota={`Coorte de referência de ${u.unitario.base_matriculas} matrículas para LTV, CAC e payback (mesmas fórmulas do realizado).`}>
          <Kpis>
            <KpiV titulo="Matrículas no 1º mês" texto={numero(m0.matriculas)} nota="investimento ÷ CAC ou informado" />
            <KpiV titulo="Investimento em mídia no 1º mês" texto={reais(m0.investimento_midia)} nota="matrículas × CAC ou informado" />
            <KpiV titulo="Matrículas no horizonte" texto={numero(t.matriculas)} nota={`${u.horizonte_meses} meses`} />
            <KpiV titulo="Investimento em mídia no horizonte" texto={reais(t.investimento_midia)} />
            <KpiM titulo="CAC de mídia" m={ui.cac_midia} /><KpiM titulo="CAC completo" m={ui.cac_completo} />
            <KpiM titulo={nome("ltv_bruto")} m={ui.ltv_bruto} /><KpiM titulo={nome("ltv_contribuicao")} m={ui.ltv_contribuicao} />
            <KpiM titulo="LTV/CAC" m={ui.ltv_cac} /><KpiM titulo={nome("payback_contribuicao")} m={ui.payback_contribuicao} />
            <KpiM titulo="CAC máximo aceitável" m={u.cac_maximo.cac_maximo} /><KpiM titulo={nome("resultado_apos_aquisicao")} m={ui.resultado_apos_aquisicao} />
          </Kpis>
        </Cartao>
      </>
    );
    if (aba === "mensal") {
      const tot = { competencia: "Total", matriculas: t.matriculas, pagantes: null, investimento_midia: t.investimento_midia, aquisicao_fixos: t.aquisicao_fixos,
        comissao: t.comissao, repasse: t.repasse, custos_recorrentes: t.custos_recorrentes, margem_contribuicao: t.margem_contribuicao, fluxo_caixa: t.fluxo_caixa, fluxo_acumulado: t.fluxo_caixa };
      return (
        <>
          <Cartao titulo="Comissão, repasse e margem por mês" nota="Comissão no mês do pagamento do aluno; repasse no caixa da Eduit depois do prazo informado; margem = comissão − custos recorrentes.">
            <GraficoFin descricao="Comissão, repasse e margem por mês (projeção)" rotulos={ms.map((m) => m.competencia)} series={[
              { rotulo: "Comissão (competência)", dados: ms.map((m) => valorDe({ valor: m.comissao })) },
              { rotulo: "Repasse (caixa)", dados: ms.map((m) => valorDe({ valor: m.repasse })), tracejada: true },
              { rotulo: "Margem de contribuição", dados: ms.map((m) => valorDe({ valor: m.margem_contribuicao })) },
            ]} />
          </Cartao>
          <Cartao titulo="Projeção mensal" nota="Valores arredondados ao centavo por mês; o total soma os meses.">
            <Tabela linhas={[...ms, tot]} colunas={[
              ["Mês", (m) => m.competencia], ["Matrículas", (m) => numero(m.matriculas)], ["Pagantes", (m) => numero(m.pagantes)],
              ["Mídia", (m) => reais(m.investimento_midia)], ["Aquisição fixa", (m) => reais(m.aquisicao_fixos)], ["Comissão", (m) => reais(m.comissao)],
              ["Repasse (caixa)", (m) => reais(m.repasse)], ["Custos recorrentes", (m) => reais(m.custos_recorrentes)],
              ["Margem de contribuição", (m) => sinal(m.margem_contribuicao)], ["Fluxo do mês", (m) => sinal(m.fluxo_caixa)], ["Fluxo acumulado", (m) => sinal(m.fluxo_acumulado)],
            ]} />
          </Cartao>
        </>
      );
    }
    if (aba === "caixa") return (
      <>
        <Cartao titulo="Payback e fluxo de caixa do portfólio"
          nota="Entradas = repasse em caixa; saídas = mídia + aquisição fixa + custos recorrentes. Payback do investimento = 1º mês em que o acumulado volta a ≥ 0.">
          <Kpis>
            <KpiM titulo="Payback do investimento" m={t.payback_investimento} />
            <KpiV titulo="Exposição máxima de caixa" texto={reais(t.exposicao_maxima_caixa)} v={t.exposicao_maxima_caixa} nota="pior saldo acumulado no horizonte" />
            <KpiV titulo="Fluxo acumulado no horizonte" texto={reais(t.fluxo_caixa)} v={t.fluxo_caixa} />
            <KpiM titulo={nome("payback_contribuicao")} m={ui.payback_contribuicao} /><KpiM titulo={nome("payback_bruto")} m={ui.payback_bruto} />
          </Kpis>
          <GraficoFin descricao="Fluxo de caixa projetado" rotulos={ms.map((m) => m.competencia)} series={[
            { rotulo: "Fluxo acumulado", dados: ms.map((m) => valorDe({ valor: m.fluxo_acumulado })) },
            { rotulo: "Fluxo do mês", dados: ms.map((m) => valorDe({ valor: m.fluxo_caixa })), tracejada: true },
          ]} />
        </Cartao>
        <Cartao titulo={`Coorte de referência (${u.unitario.base_matriculas} matrículas)`}
          nota="O payback por matrícula é o 1º mês em que a contribuição acumulada alcança o CAC completo (função de payback do motor).">
          <Tabela linhas={(u.unitario.curva || []) as Livre[]} vazio={u.unitario.motivo || "Premissas insuficientes."} colunas={[
            ["Mês", (x) => x.mes], ["Pagantes %", (x) => pct(x.pagantes_pct)], ["Comissão", (x) => reais(x.comissao)], ["Repasse (caixa)", (x) => reais(x.repasse_caixa)],
            ["Custo recorrente", (x) => reais(x.custo_recorrente)], ["Contribuição acumulada (caixa)", (x) => sinal(x.contribuicao_acumulada_caixa)],
          ]} />
        </Cartao>
      </>
    );
    if (aba === "cacmax") {
      const c = u.cac_maximo;
      const linhas: [string, Livre, string][] = [
        ["Pela meta de LTV/CAC", c.por_ltv_cac, "LTV de contribuição ÷ LTV/CAC mínimo"],
        ["Pela meta de payback", c.por_payback, "maior contribuição acumulada (caixa) até o mês máximo"],
        ["Pela meta de margem após aquisição", c.por_margem, "LTV de contribuição × (1 − margem mínima)"],
      ];
      return (
        <Cartao titulo="CAC máximo aceitável" nota="Maior CAC completo que ainda cumpre cada meta informada. Meta em branco não restringe.">
          <Tabela linhas={linhas} colunas={[
            ["Restrição", (l) => l[0]], ["Meta", (l) => (nulo(l[1]?.meta) ? "—" : l[1].meta)], ["CAC máximo", (l) => <Cel m={l[1]} />],
            ["Como", (l) => <span style={{ color: "var(--text-muted)" }}>{l[2]}</span>],
          ]} />
          <Kpis><KpiM titulo="CAC máximo (a restrição mais dura)" m={c.cac_maximo} /><KpiM titulo="CAC completo projetado" m={ui.cac_completo} /><KpiM titulo="Folga" m={c.folga} /></Kpis>
          {c.restricao && <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            Restrição que limita: {({ por_ltv_cac: "LTV/CAC", por_payback: "payback", por_margem: "margem" } as Record<string, string>)[c.restricao]}</p>}
        </Cartao>
      );
    }
    if (aba === "permanencia") {
      const s: Livre[] = u.sensibilidade;
      const pp = (x: Livre) => `${x.permanencia_pp > 0 ? "+" : ""}${x.permanencia_pp} p.p.`;
      return (
        <Cartao titulo="Impacto da permanência" nota="A curva de pagantes sobe ou desce os pontos percentuais em todos os meses a partir de M1 (limitada a 0–100%).">
          <GraficoFin tipo="bar" descricao="LTV de contribuição por variação de permanência" rotulos={s.map(pp)}
            series={[{ rotulo: "LTV de contribuição", dados: s.map((x) => valorDe({ valor: x.ltv_contribuicao })) }]} />
          <Tabela linhas={s} colunas={[
            ["Permanência", (x) => `${pp(x)}${x.permanencia_pp === 0 ? " (base)" : ""}`], ["LTV de contribuição", (x) => reais(x.ltv_contribuicao)],
            ["Δ LTV", (x) => sinal(x.delta.ltv_contribuicao)], ["LTV/CAC", (x) => numero(x.ltv_cac)], ["Payback por matrícula", (x) => mes(x.payback_unitario)],
            ["CAC máximo", (x) => reais(x.cac_maximo)], ["Repasse no horizonte", (x) => reais(x.repasse)], ["Fluxo acumulado", (x) => sinal(x.fluxo_acumulado)],
            ["Δ fluxo", (x) => sinal(x.delta.fluxo_acumulado)],
          ]} />
        </Cartao>
      );
    }
    // cenários
    const c = u.cenarios, ks = ["conservador", "base", "otimista"];
    const tit = (k: string) => k[0].toUpperCase() + k.slice(1);
    const ajustes = ks.map((k) => Object.entries(c[k].ajustes as Livre).filter(([, v]) => Number(v) !== 0)
      .map(([a, v]) => `${AJ[a]} ${Number(v) > 0 ? "+" : ""}${numero(v)}${a === "permanencia_pp" ? "" : "%"}`).join(", ") || "premissas informadas");
    return (
      <Cartao titulo="Conservador × base × otimista" nota="Os ajustes de cada cenário são premissas (editáveis no bloco 7). Em branco = padrão do simulador.">
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>{ks.map((k, i) => <span key={k}><b>{k}</b>: {ajustes[i]}{i < 2 ? " · " : ""}</span>)}</p>
        <Tabela linhas={Object.keys(UN_RESUMO)} colunas={[
          ["Indicador", (k) => nomeR(k)], ...ks.map((x) => [tit(x), (k: string) => <ValorSinal v={c[x].resumo[k]} texto={vr(c[x].resumo, k)} />] as [string, (k: string) => ReactNode]),
        ]} />
        <h3 className="font-semibold">Fluxo de caixa acumulado</h3>
        <GraficoFin descricao="Fluxo acumulado por cenário" rotulos={c.base.fluxo_acumulado_mensal.map((x: Livre) => x.competencia)}
          series={ks.map((k, i) => ({ rotulo: tit(k), dados: c[k].fluxo_acumulado_mensal.map((x: Livre) => valorDe(x)), tracejada: i === 1 }))} />
      </Cartao>
    );
  }

  const naProjecao = ultimo && ["resumo", "mensal", "caixa", "cacmax", "permanencia", "cenarios"].includes(aba);
  const [nSeg, bSeg] = natOrigem(origem.segmentos);

  return (
    <div className="max-w-7xl mx-auto flex flex-col gap-5">
      {!embutido && <header>
        <h1 className="text-2xl font-bold">Planejamento e Simulação</h1>
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Projeções a partir de premissas. Os cálculos vêm do mesmo motor dos dashboards; nada aqui é resultado realizado.
        </p>
      </header>}

      <Cartao>
        <div className="flex flex-wrap items-center gap-2 text-xs" style={{ color: "var(--text-muted)" }}>
          <span>Legenda:</span>
          {(["realizado", "estimativa", "projecao", "indisponivel", "manual"] as Natureza[]).map((n) => <SeloNatureza key={n} natureza={n} />)}
        </div>

        <p className="text-sm">Comece pelos grupos <b>2</b> e <b>3</b>. Os demais refinam a projeção e começam fechados: abra só o que quiser ajustar.</p>
        <form onSubmit={(e) => {
          e.preventDefault();
          const v: Record<string, string> = {};
          new FormData(e.currentTarget).forEach((x, k) => { if (typeof x === "string" && x.trim()) v[k] = x.trim(); });
          usarHistorico(v);
        }}>
          <Grupo titulo="1 · Partir do histórico (opcional)" largo fechado>
            <div style={grade}>
              {([["de", "Coorte de", "month", ym(-5)], ["ate", "Coorte até", "month", ym(0)], ["data_corte", "Data de corte", "date", ""],
                ["polo", "Polo", "text", ""], ["modalidade", "Modalidade", "text", ""]] as string[][]).map(([n, r, t, d]) => (
                <label key={n} className="flex flex-col gap-1"><span className="rotulo">{r}</span>
                  <input name={n} type={t} className="controle" defaultValue={d} placeholder={t === "text" ? "todos" : undefined} /></label>
              ))}
              <label className="flex flex-col gap-1"><span className="rotulo">Canal</span>
                <select name="canal" className="controle">
                  {[["", "todos"], ["google", "Google"], ["meta", "Meta"], ["outra", "Outra origem"], ["nao_atribuido", "Não atribuído"]].map(([v, t]) => <option key={v} value={v}>{t}</option>)}
                </select></label>
              <button type="submit" className="controle">Usar histórico</button>
            </div>
            {histMsg && <p className="text-xs" role="status">{histMsg}</p>}
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>Preenche só o que o histórico sustenta. Campo sem base fica em branco para você informar: ausência nunca vira zero.</p>
          </Grupo>
        </form>

        <form autoComplete="off" className="flex flex-col gap-3" onSubmit={(e) => { e.preventDefault(); simular(); }}>
          <div className="grid gap-3 lg:grid-cols-2">
            <Grupo titulo="2 · Calendário e horizonte (essencial)">
              <div style={grade}>
                {campo({ k: "inicio", rotulo: "Início", tipo: "month" })}
                {campo({ k: "horizonte_meses", rotulo: "Horizonte (meses)", tipo: "number" })}
                {campo({ k: "meses_captacao", rotulo: "Meses de captação", tipo: "number", dica: "todos" })}
                {campo({ k: "duracao_meses", rotulo: "Duração do curso (meses)", tipo: "number" })}
                {campo({ k: "prazo_repasse_meses", rotulo: "Prazo de repasse (meses)", tipo: "number" })}
              </div>
              <details>
                <summary className="text-xs cursor-pointer" style={{ color: "var(--text-muted)" }}>Sazonalidade da captação (% do volume, jan a dez; vazio = uniforme)</summary>
                <div style={{ ...grade, gridTemplateColumns: "repeat(auto-fill, minmax(70px, 1fr))" }} className="mt-2">
                  {MESES.map((m, i) => (
                    <label key={m} className="flex flex-col gap-1"><span className="rotulo">{m}</span>
                      <input className="controle" inputMode="decimal" value={saz[i]} onChange={(e) => setSaz((s) => s.map((x, j) => (j === i ? e.target.value : x)))} /></label>
                  ))}
                </div>
              </details>
            </Grupo>
            <Grupo titulo="3 · Aquisição (essencial)">
              <div style={grade}>
                <label className="flex flex-col gap-1"><span className="rotulo">Informar</span>
                  <select className="controle" value={p.modo_aquisicao || "investimento"} onChange={(e) => mudarP("modo_aquisicao", e.target.value)}>
                    <option value="investimento">investimento → matrículas</option><option value="matriculas">matrículas → investimento</option>
                  </select></label>
                {campo({ k: "investimento_midia_mensal", rotulo: "Investimento em mídia/mês (R$)" })}
                {campo({ k: "matriculas_mes", rotulo: "Matrículas/mês" })}
                {campo({ k: "cac_midia", rotulo: "CAC de mídia (R$)" })}
                {campo({ k: "custos_aquisicao_fixos_mensal", rotulo: "Custos fixos de aquisição/mês (R$)", titulo: "equipe comercial, ferramentas, comissões de captação" })}
              </div>
            </Grupo>
            <Grupo largo fechado titulo={<>4 · Mix, mensalidade e comissão {origem.segmentos && <SeloNatureza natureza={nSeg} titulo={bSeg} />}</>}>
              <div className="overflow-x-auto">
                <table className="tabela-cartao w-full text-sm">
                  <thead><tr><th className="text-left">Segmento</th><th className="text-left">Participação %</th><th className="text-left">Mensalidade (R$)</th><th className="text-left">Comissão Eduit %</th><th /></tr></thead>
                  <tbody>
                    {segs.map((s, i) => (
                      <tr key={i}>
                        {(["nome", "participacao_pct", "mensalidade", "comissao_pct"] as (keyof Seg)[]).map((k) => (
                          <td key={k}><input className="controle w-full" aria-label={`${k} do segmento ${i + 1}`} inputMode={k === "nome" ? undefined : "decimal"} value={s[k] ?? ""}
                            onChange={(e) => mudarSeg(i, k, e.target.value)} /></td>
                        ))}
                        <td><button type="button" className="botao-icone" title="remover" aria-label="Remover segmento" onClick={() => {
                          setSegs((x) => x.filter((_, j) => j !== i)); setOrigem((o) => ({ ...o, segmentos: "manual" }));
                        }}><span className="material-symbols-outlined">close</span></button></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <div className="flex flex-wrap items-center gap-3">
                <button type="button" className="controle" onClick={() => setSegs((x) => [...x, { nome: "", participacao_pct: "", mensalidade: "", comissao_pct: "" }])}>+ segmento</button>
                <span className="text-xs" style={{ color: "var(--text-muted)" }}>Comissão padrão das regras publicadas: 30% no EAD e 25% nos demais.</span>
              </div>
            </Grupo>
            <Grupo fechado titulo="5 · Permanência e custos">
              <div style={grade}>
                {campo({ k: "curva_pagantes_pct", rotulo: "Curva de pagantes % (M0; M1; M2…)", dica: "100; 92; 88; 85", largo: true })}
                {campo({ k: "retencao_mensal_apos_pct", rotulo: "Retenção mensal após a curva %" })}
                {campo({ k: "custo_recorrente_por_aluno_mes", rotulo: "Custo recorrente por aluno/mês (R$)" })}
                {campo({ k: "custos_recorrentes_fixos_mes", rotulo: "Custos recorrentes fixos/mês (R$)" })}
              </div>
            </Grupo>
            <Grupo fechado titulo="6 · Metas de rentabilidade e payback">
              <div style={grade}>
                {campo({ k: "meta_ltv_cac_min", rotulo: "LTV/CAC mínimo" })}
                {campo({ k: "meta_payback_max_meses", rotulo: "Payback máximo (meses)", tipo: "number" })}
                {campo({ k: "meta_margem_min_pct", rotulo: "Margem mínima após aquisição %" })}
              </div>
            </Grupo>
            <Grupo largo fechado titulo="7 · Ajustes dos cenários">
              <div className="overflow-x-auto">
                <table className="tabela-cartao w-full text-sm">
                  <thead><tr><th className="text-left">Cenário</th>{COLS_AJ.map((a) => <th key={a} className="text-left">{AJ[a]}{a === "permanencia_pp" ? "" : " %"}</th>)}</tr></thead>
                  <tbody>
                    {["conservador", "otimista"].map((c) => (
                      <tr key={c}><td>{c === "conservador" ? "Conservador" : "Otimista"}</td>
                        {COLS_AJ.map((a) => (
                          <td key={a}><input className="controle w-full" placeholder="padrão" aria-label={`${AJ[a]} no cenário ${c}`} value={cen[c][a] ?? ""}
                            onChange={(e) => setCen((x) => ({ ...x, [c]: { ...x[c], [a]: e.target.value } }))} /></td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </Grupo>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <button type="submit" className="controle controle-primario" disabled={ocupado}>Simular</button>
            <input className="controle" placeholder="nome do cenário" aria-label="Nome do cenário" value={nomeCen} onChange={(e) => setNomeCen(e.target.value)} />
            <button type="button" className="controle" disabled={!podeSalvar} title={semPerm} onClick={salvar}>Salvar cenário</button>
            <button type="button" className="controle" onClick={novo}>Novo</button>
            <button type="button" className="controle" onClick={() => baixar(`${S}/exportar`, corpo(), "simulacao.csv").catch((e) => setMsg({ t: textoErro(e), erro: true }))}>Exportar CSV</button>
            {msg && <span className="text-xs" role="status" style={{ color: msg.erro ? "var(--negativo)" : "var(--text-muted)" }}>{msg.t}</span>}
          </div>
        </form>
      </Cartao>

      {desatualizado && ultimo && (
        <div className="caixa-aviso" data-tom="warn" role="status">
          {ocupado ? "Recalculando com as premissas novas…" : "As premissas mudaram: o resultado abaixo é da simulação anterior."}
          {!ocupado && <button type="button" className="controle ml-2" onClick={() => simular()}>Simular agora</button>}
        </div>
      )}
      <Abas abas={ABAS} atual={aba} aoTrocar={setAba} rotulo="Visões do simulador" />
      <ComoUsar pagina={TUTORIAL_SIMULADOR} aba={aba} nomeAba={ABAS.find(([k]) => k === aba)?.[1]} />
      {naProjecao && (ultimo!.avisos || []).length > 0 && <Aviso>{ultimo!.avisos.map((a: string) => <div key={a}>• {a}</div>)}</Aviso>}
      <div className={desatualizado ? "fin-recalc" : undefined}>{visao()}</div>
      {detalhe && <DetalheMetrica titulo={nome(String(detalhe.nome || "").replace(/_projetad[oa]$/, ""))} m={detalhe} aoFechar={() => setDetalhe(null)} />}
    </div>
  );
}

/** Grupos progressivos (revisão 10/12/2026): 2 e 3 abertos (o essencial); os demais refinam e começam fechados. */
function Grupo({ titulo, children, largo, fechado }: { titulo: ReactNode; children: ReactNode; largo?: boolean; fechado?: boolean }) {
  return (
  <details open={!fechado} className="flex flex-col gap-2 p-3 rounded-xl" style={{ border: "1px solid var(--border-subtle)", gridColumn: largo ? "1 / -1" : undefined }}>
    <summary className="text-sm font-semibold px-1 cursor-pointer">{titulo}</summary>
    <div className="flex flex-col gap-2 mt-2">{children}</div>
  </details>
  );
}

type CelT = (p: { m: Livre | null | undefined }) => ReactNode;

function Distribuicao({ dist, setDist, simular, res, ocupado }: { dist: Dist; setDist: (d: Dist) => void; simular: () => void; res?: Livre | null; ocupado: boolean }) {
  const mudar = (i: number, k: keyof LinhaDist, v: string) => setDist({ ...dist, linhas: dist.linhas.map((l, j) => (j === i ? { ...l, [k]: v } : l)) });
  return (
    <Cartao titulo="Distribuição do investimento entre canais, campanhas e modalidades"
      nota="Cada linha tem o próprio CAC de mídia; com segmento, usa a mensalidade e a comissão daquele segmento.">
      <div className="flex flex-wrap items-end gap-2">
        <label className="flex flex-col gap-1"><span className="rotulo">Investimento total/mês (R$)</span>
          <input className="controle" inputMode="decimal" value={dist.investimento_total_mensal} onChange={(e) => setDist({ ...dist, investimento_total_mensal: e.target.value })} /></label>
        <button type="button" className="controle" onClick={() => setDist({ ...dist, linhas: [...dist.linhas, { tipo: "canal", nome: "", participacao_pct: "", cac_midia: "", segmento: "" }] })}>+ linha</button>
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={simular}>Simular distribuição</button>
      </div>
      <div className="overflow-x-auto">
        <table className="tabela-cartao w-full text-sm">
          <thead><tr>{["Tipo", "Nome", "Participação %", "CAC de mídia (R$)", "Segmento", ""].map((t) => <th key={t} className="text-left">{t}</th>)}</tr></thead>
          <tbody>
            {dist.linhas.map((l, i) => (
              <tr key={i}>
                <td><select className="controle" aria-label={`Tipo da linha ${i + 1}`} value={l.tipo} onChange={(e) => mudar(i, "tipo", e.target.value)}>
                  {["canal", "campanha", "modalidade"].map((t) => <option key={t}>{t}</option>)}</select></td>
                {(["nome", "participacao_pct", "cac_midia", "segmento"] as (keyof LinhaDist)[]).map((k) => (
                  <td key={k}><input className="controle w-full" aria-label={`${k} da linha ${i + 1}`} value={l[k]} placeholder={k === "segmento" ? "mix" : undefined}
                    title={k === "segmento" ? "nome do segmento do bloco 4; vazio = mix" : undefined} onChange={(e) => mudar(i, k, e.target.value)} /></td>
                ))}
                <td><button type="button" className="botao-icone" aria-label="Remover linha" onClick={() => setDist({ ...dist, linhas: dist.linhas.filter((_, j) => j !== i) })}>
                  <span className="material-symbols-outlined">close</span></button></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {res && (
        <>
          <Tabela linhas={res.linhas} colunas={[
            ["Linha", (x: Livre) => <>{x.nome} <span className="text-xs" style={{ color: "var(--text-muted)" }}>{x.tipo}{x.segmento ? ` · ${x.segmento}` : ""}</span></>],
            ["Part.", (x) => pct(x.participacao_pct)], ["Investimento/mês", (x) => reais(x.investimento_mensal)], ["CAC de mídia", (x) => reais(x.cac_midia)],
            ["Matrículas/mês", (x) => numero(x.matriculas_mes)], ["LTV de contribuição", (x) => reais(x.ltv_contribuicao)], ["LTV/CAC de mídia", (x) => numero(x.ltv_cac_midia)],
            ["Payback", (x) => mes(x.payback_meses)], ["Resultado sobre mídia/mês", (x) => <ValorSinal v={x.resultado_sobre_midia_mensal} texto={reais(x.resultado_sobre_midia_mensal)} />],
            ["", (x) => <span className="text-xs" style={{ color: "var(--text-muted)" }}>{x.motivo || ""}</span>],
          ]} />
          <div className="grid gap-3" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))" }}>
            {([["Investimento distribuído/mês", res.totais.investimento_mensal, reais, `não alocado: ${pct(res.nao_alocado_pct)}`],
              ["Matrículas/mês", res.totais.matriculas_mes, numero, ""], ["CAC de mídia médio", res.totais.cac_midia_medio, reais, "razão das somas"],
              ["Resultado sobre mídia/mês", res.totais.resultado_sobre_midia_mensal, reais, ""]] as [string, unknown, (v: unknown) => string, string][]).map(([t, v, f, n]) => (
              <Kpi key={t} titulo={t} valor={f(v)} nota={n || undefined} negativo={!nulo(v) && Number(v) < 0} natureza={nulo(v) ? "indisponivel" : "projecao"} />
            ))}
          </div>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>{res.observacao}</p>
        </>
      )}
      {!res && <p className="text-xs" style={{ color: "var(--text-muted)" }}>Preencha as premissas acima e clique em Simular distribuição.</p>}
    </Cartao>
  );
}

function Metas({ podeSalvar, semPerm, salvos, Cel }: { podeSalvar: boolean; semPerm?: string; salvos: Livre[]; Cel: CelT }) {
  const [corte, setCorte] = useState("");
  const [fresh, setFresh] = useState(0);
  const [erro, setErro] = useState<string | null>(null);
  const q = useQuery({
    queryKey: ["financeiro", "metas", corte, fresh],
    queryFn: async () => (await req(`${M}/acompanhamento?${new URLSearchParams({ ...(corte ? { data_corte: corte } : {}), ...(fresh ? { fresh: "1" } : {}) })}`)).data as Livre,
  });
  const d = q.data;
  const SITUACAO: Record<string, [Natureza, string]> = { atingida: ["realizado", "atingida"], nao_atingida: ["estimativa", "não atingida"], indisponivel: ["indisponivel", "indisponível"] };
  return (
    <Cartao titulo="Metas financeiras" nota="Realizado vem do motor (com cobertura); a projeção vem do cenário vinculado. Indisponível não conta como não atingida.">
      {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
      {erro && <Aviso tom="bad">{erro}</Aviso>}
      {d && (
        <form className="grid gap-3 items-end" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(150px, 1fr))" }} onSubmit={async (e) => {
          e.preventDefault();
          const f = e.currentTarget;
          const v: Livre = {};
          new FormData(f).forEach((x, k) => { if (typeof x === "string" && x.trim()) v[k] = x.trim(); });
          const escopo: Livre = {};
          ["polo", "modalidade", "canal"].forEach((k) => { if (v[k]) escopo[k] = v[k]; delete v[k]; });
          try { await req(M, { ...v, escopo }); setErro(null); f.reset(); q.refetch(); } catch (er) { setErro(textoErro(er)); }
        }}>
          <label className="flex flex-col gap-1"><span className="rotulo">Nome</span><input name="nome" className="controle" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Indicador</span>
            <select name="indicador" className="controle">{Object.keys(d.indicadores).map((k) => <option key={k} value={k}>{nomeM(k)}</option>)}</select></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Sentido</span>
            <select name="sentido" className="controle"><option value="minimo">pelo menos</option><option value="maximo">no máximo</option></select></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Alvo</span><input name="valor_alvo" className="controle" inputMode="decimal" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Coorte de</span><input name="periodo_inicio" type="month" className="controle" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Coorte até</span><input name="periodo_fim" type="month" className="controle" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Polo</span><input name="polo" className="controle" placeholder="todos" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Modalidade</span><input name="modalidade" className="controle" placeholder="todas" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Canal</span><input name="canal" className="controle" placeholder="todos" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Cenário (projeção)</span>
            <select name="cenario_id" className="controle"><option value="">nenhum</option>{salvos.map((c) => <option key={c.id} value={c.id}>{c.nome}</option>)}</select></label>
          <button type="submit" className="controle controle-primario" disabled={!podeSalvar} title={semPerm}>Cadastrar meta</button>
        </form>
      )}
      <div className="flex flex-wrap items-end gap-2">
        <label className="flex flex-col gap-1"><span className="rotulo">Data de corte</span>
          <input type="date" className="controle" value={corte || d?.data_corte || ""} onChange={(e) => setCorte(e.target.value)} /></label>
        <button type="button" className="controle" onClick={() => setFresh(Date.now())}>Recalcular</button>
      </div>
      {q.isLoading ? <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando metas…</p> : (
        <Tabela linhas={d?.metas || []} vazio="Nenhuma meta cadastrada." colunas={[
          ["Meta", (m: Livre) => <>{m.nome}<div className="text-xs" style={{ color: "var(--text-muted)" }}>
            {nomeM(m.indicador)} · {String(m.periodo_inicio).slice(0, 7)} a {String(m.periodo_fim).slice(0, 7)}{Object.keys(m.escopo || {}).length ? ` · ${JSON.stringify(m.escopo)}` : ""}</div></>],
          ["Alvo", (m) => `${m.sentido === "minimo" ? "≥" : "≤"} ${fmtU(m.valor_alvo, m.unidade)}`],
          ["Realizado", (m) => <Cel m={{ ...m.realizado, unidade: m.unidade === "quantidade" ? "razao" : m.realizado.unidade }} />],
          ["Situação", (m) => { const [n, t] = SITUACAO[m.situacao] || SITUACAO.indisponivel; return (
            <span className="inline-flex flex-wrap items-center gap-1"><span className="selo" data-tom={n === "realizado" ? "ok" : n === "estimativa" ? "warn" : "neutral"}>{t}</span>
              {m.em_andamento && <span className="text-xs" style={{ color: "var(--text-muted)" }}>em andamento</span>}</span>); }],
          // A cor segue a situação (em meta "no máximo", ficar abaixo do alvo é bom), não o sinal.
          ["Diferença", (m) => nulo(m.diferenca) ? "—" : <span style={m.situacao === "nao_atingida" ? { color: "var(--negativo)" } : undefined}>{fmtU(m.diferenca, m.unidade)}</span>],
          ["Projeção do cenário", (m) => m.projecao ? (
            <span className="inline-flex flex-col gap-0.5">
              <span>{fmtU(m.projecao.valor, m.unidade)} <SeloNatureza natureza={nulo(m.projecao.valor) ? "indisponivel" : "projecao"} titulo={m.projecao.cenario_nome} /></span>
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>{m.projecao.cenario_nome}</span>
            </span>) : <span style={{ color: "var(--text-muted)" }}>—</span>],
          ["", (m) => (
            <button type="button" className="controle" disabled={!podeSalvar} title={semPerm} onClick={async () => {
              if (!window.confirm("Desativar esta meta?")) return;
              try { await req(`${M}/${m.id}/desativar`, {}); q.refetch(); } catch (er) { setErro(textoErro(er)); }
            }}>desativar</button>)],
        ]} />
      )}
    </Cartao>
  );
}

function Salvos({ podeSalvar, semPerm, lista, abrir, cenarioId, setCenarioId }: {
  podeSalvar: boolean; semPerm?: string; lista: { data?: Livre[]; isLoading: boolean; refetch: () => unknown };
  abrir: (id: number) => void; cenarioId: number | null; setCenarioId: (id: number | null) => void;
}) {
  const [sel, setSel] = useState<number[]>([]);
  const [cmp, setCmp] = useState<Livre | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const falhar = (e: unknown) => setErro(textoErro(e));
  const cs: Livre[] = cmp?.cenarios || [];
  return (
    <>
      <Cartao titulo="Cenários salvos">
        {erro && <Aviso tom="bad">{erro}</Aviso>}
        <Tabela linhas={lista.data || []} vazio={lista.isLoading ? "Carregando…" : "Nenhum cenário salvo."} colunas={[
          ["", (c: Livre) => <input type="checkbox" aria-label={`Selecionar ${c.nome}`} checked={sel.includes(c.id)}
            onChange={(e) => setSel((s) => (e.target.checked ? [...s, c.id] : s.filter((x) => x !== c.id)))} />],
          ["Cenário", (c) => <><b>{c.nome}</b> <span className="text-xs" style={{ color: "var(--text-muted)" }}>rev {c.revisao}</span>
            <div className="text-xs" style={{ color: "var(--text-muted)" }}>{c.descricao || ""}</div></>],
          ["Início", (c) => c.inicio], ["Horizonte", (c) => `${c.horizonte_meses} m`], ["LTV/CAC", (c) => numero(c.resumo.ltv_cac)],
          ["Payback", (c) => vr(c.resumo, "payback_unitario")], ["Fluxo acumulado", (c) => <ValorSinal v={c.resumo.fluxo_acumulado} texto={reais(c.resumo.fluxo_acumulado)} />],
          ["Atualizado", (c) => <>{String(c.atualizado_em).slice(0, 16).replace("T", " ")}<div className="text-xs" style={{ color: "var(--text-muted)" }}>{c.atualizado_por || ""}</div></>],
          ["", (c) => (
            <div className="flex flex-wrap gap-1">
              <button type="button" className="controle" onClick={() => abrir(c.id)}>abrir</button>
              <button type="button" className="controle" onClick={() => baixar(`${S}/cenarios/${c.id}/exportar`, undefined, `cenario_${c.id}.csv`).catch(falhar)}>CSV</button>
              <button type="button" className="controle" disabled={!podeSalvar} title={semPerm} onClick={async () => {
                if (!window.confirm("Arquivar este cenário? Ele sai da lista, mas fica no histórico.")) return;
                try { await req(`${S}/cenarios/${c.id}/arquivar`, {}); if (cenarioId === c.id) setCenarioId(null); lista.refetch(); } catch (e) { falhar(e); }
              }}>arquivar</button>
            </div>)],
        ]} />
        <div>
          <button type="button" className="controle" onClick={async () => {
            try { setCmp((await req(`${S}/cenarios/comparar?ids=${sel.join(",")}`)).data); setErro(null); } catch (e) { falhar(e); }
          }}>Comparar selecionados (2 a 4)</button>
        </div>
      </Cartao>
      {cmp && cs.length > 0 && (
        <Cartao titulo="Comparação de cenários" nota="Cada cenário é recalculado com o simulador atual; horizontes diferentes aparecem como estão.">
          <Tabela linhas={cmp.indicadores as string[]} colunas={[
            ["Indicador", (k) => nomeR(k)], ...cs.map((c) => [c.nome, (k: string) => <ValorSinal v={c.resumo[k]} texto={vr(c.resumo, k)} />] as [string, (k: string) => ReactNode]),
          ]} />
          <h3 className="font-semibold">Fluxo de caixa acumulado</h3>
          <GraficoFin descricao="Fluxo acumulado por cenário salvo" rotulos={cs[0].fluxo_acumulado_mensal.map((x: Livre) => x.competencia)}
            series={cs.slice(0, 3).map((c, i) => ({ rotulo: c.nome, dados: c.fluxo_acumulado_mensal.map((x: Livre) => valorDe(x)), tracejada: i === 1 }))} />
          {cs.length > 3 && <p className="text-xs" style={{ color: "var(--text-muted)" }}>O gráfico mostra os 3 primeiros cenários; todos estão na tabela.</p>}
          <div>
            <button type="button" className="controle" onClick={() => baixar(`${S}/cenarios/comparar/exportar?ids=${cs.map((c) => c.id).join(",")}`, undefined, "comparacao.csv").catch(falhar)}>
              Exportar comparação (CSV)</button>
          </div>
        </Cartao>
      )}
    </>
  );
}
