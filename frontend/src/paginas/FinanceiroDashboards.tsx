import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import {
  Abas, Aviso, B, baixar, Cartao, centavos, DetalheMetrica, emReais, GraficoFin, type Livre, nulo, req, Tabela, textoErro, valorDe, valorMetrica,
} from "./financeiro/comum";

/**
 * Dashboards Financeiros (página `financeiro_dashboards`, etapa 5). Só exibe o que o motor devolve
 * (GET /api/financeiro/dash/<visao>, financeiro/painel.py, cache de 5 min): nenhuma fórmula aqui.
 * Nulo nunca vira zero; status e cobertura vêm prontos. Clique num valor para ver o detalhe.
 */

type Visao = "executiva" | "cac" | "permanencia" | "ltv" | "payback" | "canal" | "rentabilidade" | "qualidade";
const VISOES: [Visao, string][] = [
  ["executiva", "Visão executiva"], ["cac", "CAC"], ["permanencia", "Permanência por coorte"], ["ltv", "LTV e margem"], ["payback", "Payback"],
  ["canal", "Canal, campanha e anúncio"], ["rentabilidade", "Rentabilidade por polo, curso e modalidade"], ["qualidade", "Qualidade e cobertura"],
];
const NOMES: Record<string, string> = {
  cac_midia: "CAC de mídia", custo_midia_por_matricula_total: "Custo de mídia por matrícula (total)", cac_completo: "CAC operacional completo",
  receita_reconhecida_por_matricula: "Receita reconhecida por matrícula (comissão reportada)", ltv_bruto_realizado: "LTV realizado bruto (caixa)",
  ltv_contribuicao_realizado: "LTV de contribuição (caixa)", ltv_cac: "LTV/CAC", margem_contribuicao: "Margem de contribuição",
  resultado_apos_aquisicao: "Resultado após aquisição", permanencia_academica_atual: "Permanência acadêmica (na data de corte)",
  meses_pagos_medio: "Meses pagos por matrícula", evasao_sem_pagamento: "Evasão sem pagamento", nunca_pagaram: "Nunca pagaram",
  payback_contribuicao_caixa: "Payback de contribuição (caixa)", payback_bruto_caixa: "Payback bruto (caixa)",
};
const nome = (k: string) => NOMES[k] || String(k).replace(/_/g, " ");
const mesLbl = (s: string) => (s ? String(s).slice(0, 7) : s);

function mesesAtras(n: number) {
  const h = new Date();
  const d = new Date(h.getFullYear(), h.getMonth() - n, 1);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
}

/** Valor de uma métrica com o símbolo de status (legenda no topo da tela). */
const textoMetrica = valorMetrica;
function Simbolo({ m }: { m: Livre }) {
  if (m.status === "nao_atingiu") return <span title="coorte ainda não chegou a esse mês" style={{ color: "var(--text-muted)" }}>…</span>;
  if (nulo(m.valor)) return <span title={m.motivo || "indisponível"} style={{ color: "var(--text-muted)" }}>⊘</span>;
  return m.cobertura === "validado"
    ? <span title="realizado, fontes completas" style={{ color: "var(--positivo)" }}>✓</span>
    : <span title="cobertura parcial" style={{ color: "var(--aviso)" }}>◐</span>;
}

export function FinanceiroDashboards() {
  const [visao, setVisao] = useState<Visao>("executiva");
  const [dim, setDim] = useState<string | null>(null);
  const [filtros, setFiltros] = useState<Record<string, string>>({ de: mesesAtras(5), ate: mesesAtras(0) });
  const [fresh, setFresh] = useState(0);
  const [detalhe, setDetalhe] = useState<Livre | null>(null);
  const [erroCsv, setErroCsv] = useState<string | null>(null);

  const params = { ...filtros, ...(dim ? { dim } : {}) };
  const q = useQuery({
    queryKey: ["financeiro", "dash", visao, params, fresh],
    queryFn: () => req(`${B}/dash/${visao}?${new URLSearchParams({ ...params, ...(fresh ? { fresh: "1" } : {}) })}`).then((j) => j.data as Livre),
  });

  /** Célula clicável: valor + status; abre o detalhe da métrica. */
  const Cel = ({ m }: { m: Livre | null | undefined }) => !m ? <span style={{ color: "var(--text-muted)" }}>—</span> : (
    <button type="button" className="text-left tabular-nums hover:underline" onClick={() => setDetalhe(m)}
      style={nulo(m.valor) ? { color: "var(--text-muted)" } : undefined}>
      {textoMetrica(m)} <Simbolo m={m} />
    </button>
  );
  const d = q.data;

  return (
    <div className="max-w-7xl mx-auto flex flex-col gap-5">
      <header>
        <h1 className="text-2xl font-bold">Dashboards Financeiros</h1>
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Tudo vem do motor de cálculo do módulo financeiro. Clique em qualquer valor para ver numerador, denominador, cobertura e motivo.
        </p>
      </header>

      <Cartao>
        <form className="grid gap-3 items-end" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(150px, 1fr))" }} onSubmit={(e) => {
          e.preventDefault();
          const v: Record<string, string> = {};
          new FormData(e.currentTarget).forEach((x, k) => { if (typeof x === "string" && x.trim()) v[k] = x.trim(); });
          setFiltros(v);
          setFresh(0);
        }}>
          {([["de", "Coorte de", "month"], ["ate", "Coorte até", "month"], ["data_corte", "Data de corte", "date"], ["polo", "Polo"], ["curso", "Curso"],
            ["modalidade", "Modalidade"], ["nivel", "Nível"], ["instituicao_codigo", "Instituição"], ["campanha", "Campanha"]] as [string, string, string?][]).map(([n, r, t]) => (
            <label key={n} className="flex flex-col gap-1"><span className="rotulo">{r}</span>
              <input name={n} type={t || "text"} className="controle" defaultValue={filtros[n]} placeholder={t ? undefined : "todos"} /></label>
          ))}
          <label className="flex flex-col gap-1"><span className="rotulo">Canal</span>
            <select name="canal" className="controle" defaultValue={filtros.canal || ""}>
              {[["", "todos"], ["google", "Google"], ["meta", "Meta"], ["outra", "Outra origem"], ["nao_atribuido", "Não atribuído"], ["sem_atribuicao", "Sem atribuição gerada"]]
                .map(([v, t]) => <option key={v} value={v}>{t}</option>)}
            </select></label>
          <div className="flex flex-wrap gap-2">
            <button type="submit" className="controle controle-primario">Aplicar</button>
            <button type="button" className="controle" title="Recalcula agora, sem o cache de 5 minutos" onClick={() => setFresh(Date.now())}>Recalcular</button>
            <button type="button" className="controle" onClick={() => {
              setErroCsv(null);
              baixar(`${B}/dash/${visao}/exportar?${new URLSearchParams(params)}`, undefined, `financeiro_${visao}.csv`).catch((e) => setErroCsv(textoErro(e)));
            }}>Exportar CSV</button>
          </div>
        </form>
        <div className="flex flex-wrap items-center gap-3 text-xs" style={{ color: "var(--text-muted)" }}>
          <span>Legenda:</span>
          <span><span style={{ color: "var(--positivo)" }}>✓</span> realizado</span>
          <span><span style={{ color: "var(--aviso)" }}>◐</span> parcial (cobertura incompleta)</span>
          <span>⊘ indisponível</span><span>… não atingiu</span>
          {d && <span>Calculado em {d.cache_gerado_em} · corte {d.data_corte} · {d.relogio} · motor {d.motor_versao}</span>}
        </div>
        {erroCsv && <Aviso tom="bad">{erroCsv}</Aviso>}
      </Cartao>

      <Abas abas={VISOES} atual={visao} aoTrocar={(v) => { setVisao(v); setDim(null); }} rotulo="Visões" />
      {(d?.avisos || []).length > 0 && <Aviso>{d!.avisos.map((a: string) => <div key={a}>• {a}</div>)}</Aviso>}
      {q.isLoading && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Calculando…</p>}
      {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
      {d && !q.isFetching && (
        <>
          {visao === "executiva" && <Executiva d={d} abrir={setDetalhe} />}
          {visao === "cac" && <Cac d={d} Cel={Cel} />}
          {visao === "permanencia" && <Permanencia d={d} Cel={Cel} />}
          {visao === "ltv" && <Ltv d={d} Cel={Cel} />}
          {visao === "payback" && <Payback d={d} Cel={Cel} />}
          {visao === "canal" && <Segmento d={d} Cel={Cel} titulo="Performance por canal, campanha e anúncio" dims={[["canal", "Canal"], ["campanha", "Campanha"], ["anuncio", "Anúncio"]]} aoDim={setDim} />}
          {visao === "rentabilidade" && <Segmento d={d} Cel={Cel} titulo="Rentabilidade por segmento"
            dims={[["polo", "Polo"], ["curso", "Curso"], ["modalidade", "Modalidade"], ["nivel", "Nível"], ["instituicao_codigo", "Instituição"]]} aoDim={setDim} />}
          {visao === "qualidade" && <Qualidade d={d} Cel={Cel} />}
        </>
      )}
      {detalhe && <DetalheMetrica titulo={nome(detalhe.nome)} m={detalhe} aoFechar={() => setDetalhe(null)} />}
    </div>
  );
}

type CelT = (p: { m: Livre | null | undefined }) => ReactNode;
const Grade2 = ({ children }: { children: ReactNode }) => <div className="grid gap-5 lg:grid-cols-2">{children}</div>;

function Executiva({ d, abrir }: { d: Livre; abrir: (m: Livre) => void }) {
  const t = d.total, i = t.indicadores, tc = t.totais_centavos;
  const pm: Livre[] = d.por_mes_pagamento;
  const Bloco = ({ titulo, valor, nota, m }: { titulo: string; valor: ReactNode; nota?: string; m?: Livre }) => (
    <div className="cartao p-4" role="group" aria-label={titulo}>
      <p className="rotulo mb-1">{titulo}</p>
      {m ? <button type="button" className="text-xl font-extrabold tabular-nums text-left hover:underline" onClick={() => abrir(m)}>{textoMetrica(m)} <Simbolo m={m} /></button>
        : <p className="text-xl font-extrabold tabular-nums">{valor}</p>}
      {nota && <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>{nota}</p>}
    </div>
  );
  return (
    <>
      <Cartao titulo="Indicadores do recorte">
        <div className="grid gap-3" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(210px, 1fr))" }}>
          <Bloco titulo="Matrículas válidas no recorte" valor={Number(t.matriculas_validas).toLocaleString("pt-BR")} nota={`${t.matriculas_midia} atribuídas a mídia`} />
          <Bloco titulo="Recebido dos alunos" valor={centavos(tc.recebido_aluno)} nota="pago à instituição; não é receita Eduit" />
          <Bloco titulo="Comissão reportada" valor={centavos(tc.comissao_reportada)} nota="o que a Eduit recebe (relatório)" />
          <Bloco titulo="Repasse confirmado (caixa)" valor={centavos(tc.repasse_caixa)} nota={nulo(tc.repasse_caixa) ? "cobertura de caixa não marcada" : "alocado e confirmado"} />
          {["receita_reconhecida_por_matricula", "cac_midia", "cac_completo", "ltv_bruto_realizado", "ltv_cac", "permanencia_academica_atual",
            "evasao_sem_pagamento", "meses_pagos_medio"].map((k) => <Bloco key={k} titulo={nome(k)} valor="" m={i[k]} nota={i[k]?.motivo || undefined} />)}
        </div>
      </Cartao>
      <Grade2>
        <Cartao titulo="Comissão e caixa por mês do pagamento" nota="Comissão reportada, apurada pelo painel e repasse confirmado. Não se somam: são etapas da mesma receita. Sem filtros de segmento.">
          <GraficoFin rotulos={pm.map((r) => r.mes)} descricao="Comissão e caixa por mês" series={[
            { rotulo: "Comissão reportada", dados: pm.map((r) => emReais(r.comissao_reportada)) },
            { rotulo: "Comissão apurada", dados: pm.map((r) => emReais(r.comissao_apurada)), tracejada: true },
            { rotulo: "Repasse confirmado", dados: pm.map((r) => emReais(r.repasse_alocado)) },
          ]} />
        </Cartao>
        <Cartao titulo="Matrículas válidas por coorte">
          <GraficoFin tipo="bar" formato="numero" descricao="Matrículas por coorte" rotulos={d.matriculas_por_coorte.map((r: Livre) => mesLbl(r.coorte))}
            series={[{ rotulo: "Matrículas", dados: d.matriculas_por_coorte.map((r: Livre) => r.n) }]} />
        </Cartao>
      </Grade2>
      <Cartao titulo="Detalhe mensal">
        <Tabela linhas={pm} vazio="Sem pagamentos no recorte." colunas={[
          ["Mês", (r) => r.mes], ["Recebido do aluno", (r) => centavos(r.recebido_aluno)], ["Comissão apurada", (r) => centavos(r.comissao_apurada)],
          ["Comissão reportada", (r) => centavos(r.comissao_reportada)], ["Repasse alocado (caixa)", (r) => centavos(r.repasse_alocado)],
          ["Saldo a repassar (estimado)", (r) => centavos(r.saldo_a_repassar_estimado)], ["Fora da base (Sem Repasse)", (r) => centavos(r.recebido_fora_da_base)],
        ]} />
      </Cartao>
    </>
  );
}

function Cac({ d, Cel }: { d: Livre; Cel: CelT }) {
  const c: Livre[] = d.coortes;
  return (
    <>
      <Cartao titulo="CAC por coorte" nota="Barra ausente = indisponível (custo não lançado/conferido ou sem matrícula atribuída a mídia).">
        <GraficoFin tipo="bar" descricao="CAC por coorte" rotulos={c.map((x) => mesLbl(x.coorte))} series={[
          { rotulo: "CAC de mídia", dados: c.map((x) => valorDe(x.indicadores.cac_midia)) },
          { rotulo: "CAC operacional completo", dados: c.map((x) => valorDe(x.indicadores.cac_completo)) },
        ]} />
      </Cartao>
      <Cartao titulo="Detalhe">
        <Tabela linhas={c} vazio="Sem matrículas no recorte." colunas={[
          ["Coorte", (x) => mesLbl(x.coorte)], ["Matrículas", (x) => x.matriculas_validas], ["Atribuídas a mídia", (x) => x.matriculas_midia],
          ["Custo de mídia", (x) => centavos(x.custos_centavos.midia)], ["Aquisição direta", (x) => centavos(x.custos_centavos.aquisicao_direto)],
          ["Aquisição indireta", (x) => centavos(x.custos_centavos.aquisicao_indireto)], ["CAC de mídia", (x) => <Cel m={x.indicadores.cac_midia} />],
          ["Mídia / matrícula total", (x) => <Cel m={x.indicadores.custo_midia_por_matricula_total} />], ["CAC completo", (x) => <Cel m={x.indicadores.cac_completo} />],
        ]} />
      </Cartao>
    </>
  );
}

function Permanencia({ d, Cel }: { d: Livre; Cel: CelT }) {
  const c: Livre[] = d.coortes;
  const k = Math.max(0, ...c.map((x) => x.serie.length));
  const meses = Array.from({ length: k }, (_, i) => i);
  return (
    <>
      <Cartao titulo="Permanência acadêmica por coorte (vínculo ativo / ativos + saídas)"
        nota="Saída = transferido (inclui quem sumiu do SIAA), cancelado ou trancado. Desconhecidos e concluídos ficam fora do denominador e aparecem no detalhe.">
        <Tabela linhas={c} vazio="Sem matrículas no recorte." colunas={[
          ["Coorte", (x) => mesLbl(x.coorte)], ["Matrículas", (x) => x.matriculas_validas],
          ...meses.map((i) => [`M${i}`, (x: Livre) => x.serie[i] ? <Cel m={x.serie[i].permanencia_academica} /> : ""] as [string, (x: Livre) => ReactNode]),
        ]} />
      </Cartao>
      <Cartao titulo="Pagantes observados por mês de pagamento" nota="Matrículas com Valor Comissão > 0 no mês ÷ base da coorte. Não é retenção definitiva; mês sem relatório = sem cobertura.">
        <Tabela linhas={c} vazio="Sem matrículas no recorte." colunas={[
          ["Coorte", (x) => mesLbl(x.coorte)],
          ...meses.map((i) => [`M${i}`, (x: Livre) => x.serie[i] ? <Cel m={x.serie[i].pagantes_por_mes_de_pagamento} /> : ""] as [string, (x: Livre) => ReactNode]),
        ]} />
      </Cartao>
      <Grade2>
        <Cartao titulo="Evasão sem pagamento por coorte" nota="Saiu sem nunca gerar Valor Comissão (zero meses).">
          <GraficoFin tipo="bar" formato="numero" descricao="Evasão sem pagamento (%)" rotulos={c.map((x) => mesLbl(x.coorte))}
            series={[{ rotulo: "Evasão sem pagamento (%)", dados: c.map((x) => valorDe(x.indicadores.evasao_sem_pagamento)) }]} />
        </Cartao>
        <Cartao titulo="Meses pagos e permanência financeira">
          <Tabela linhas={c} colunas={[
            ["Coorte", (x) => mesLbl(x.coorte)], ["Meses pagos / matrícula", (x) => <Cel m={x.indicadores.meses_pagos_medio} />],
            ["Evasão sem pagamento", (x) => <Cel m={x.indicadores.evasao_sem_pagamento} />], ["Nunca pagaram", (x) => <Cel m={x.indicadores.nunca_pagaram} />],
            ["Permanência financeira M0", (x) => <Cel m={x.serie[0]?.permanencia_financeira} />],
          ]} />
        </Cartao>
      </Grade2>
    </>
  );
}

function Ltv({ d, Cel }: { d: Livre; Cel: CelT }) {
  const c: Livre[] = d.coortes;
  return (
    <>
      <Cartao titulo="Receita por matrícula por coorte"
        nota="Reconhecida = comissão reportada pela instituição. Caixa = repasse confirmado e conciliado. Realizado até a data de corte; não é projeção.">
        <GraficoFin tipo="bar" descricao="Receita por matrícula" rotulos={c.map((x) => mesLbl(x.coorte))} series={[
          { rotulo: "Receita reconhecida / matrícula", dados: c.map((x) => valorDe(x.indicadores.receita_reconhecida_por_matricula)) },
          { rotulo: "LTV realizado bruto (caixa)", dados: c.map((x) => valorDe(x.indicadores.ltv_bruto_realizado)) },
        ]} />
      </Cartao>
      <Cartao titulo="LTV e margem de contribuição">
        <Tabela linhas={c} vazio="Sem matrículas no recorte." colunas={[
          ["Coorte", (x) => mesLbl(x.coorte)], ["Matrículas", (x) => x.matriculas_validas],
          ["Receita reconhecida / matr.", (x) => <Cel m={x.indicadores.receita_reconhecida_por_matricula} />], ["LTV bruto (caixa)", (x) => <Cel m={x.indicadores.ltv_bruto_realizado} />],
          ["LTV contribuição", (x) => <Cel m={x.indicadores.ltv_contribuicao_realizado} />], ["LTV/CAC", (x) => <Cel m={x.indicadores.ltv_cac} />],
          ["Margem de contribuição", (x) => <Cel m={x.indicadores.margem_contribuicao} />], ["Resultado após aquisição", (x) => <Cel m={x.indicadores.resultado_apos_aquisicao} />],
        ]} />
      </Cartao>
    </>
  );
}

function Payback({ d, Cel }: { d: Livre; Cel: CelT }) {
  const c: Livre[] = d.coortes;
  const [i, setI] = useState(0);
  const x = c[i];
  const pb = x ? (x.payback_contribuicao_caixa.acumulado ? x.payback_contribuicao_caixa : x.payback_bruto_caixa) : null;
  const rotulos: string[] = x ? x.serie.map((s: Livre) => s.mes) : [];
  const acum: (number | null)[] = rotulos.map((_, k) => emReais(pb?.acumulado?.[k]));
  const custo = emReais(pb?.denominador);
  const vazio = !acum.some((y) => y !== null) && custo === null;
  const custoAq = (y: Livre) => {
    const cc = y.custos_centavos;
    // Indisponível se qualquer parcela faltar (nunca soma parcial).
    return [cc.midia, cc.aquisicao_direto, cc.aquisicao_indireto].some(nulo) ? null : Number(cc.midia) + Number(cc.aquisicao_direto) + Number(cc.aquisicao_indireto);
  };
  return (
    <>
      <Cartao titulo="Payback por coorte"
        nota='Primeiro mês em que o caixa acumulado alcança o custo de aquisição. "Indeterminado" = falta cobertura de caixa ou de custos; "não alcançado" = ainda não pagou.'>
        <Tabela linhas={c} vazio="Sem matrículas no recorte." colunas={[
          ["Coorte", (y) => mesLbl(y.coorte)], ["Matrículas", (y) => y.matriculas_validas],
          ["Payback de contribuição", (y) => <Cel m={y.payback_contribuicao_caixa} />], ["Payback bruto", (y) => <Cel m={y.payback_bruto_caixa} />],
          ["Custo de aquisição", (y) => centavos(custoAq(y))],
        ]} />
      </Cartao>
      {x && (
        <Cartao titulo="Curva da coorte" nota="Contribuição acumulada calculada pelo motor (sem preencher meses sem dado) e custo de aquisição da coorte.">
          <label className="flex items-center gap-2 text-sm"><span className="rotulo">Coorte</span>
            <select className="controle" value={i} onChange={(e) => setI(Number(e.target.value))}>
              {c.map((y, k) => <option key={k} value={k}>{mesLbl(y.coorte)}</option>)}
            </select></label>
          {vazio ? <p className="text-sm" style={{ color: "var(--text-muted)" }}>Sem série para desenhar nesta coorte: {pb?.motivo || "dados indisponíveis"}.</p> : (
            <GraficoFin descricao="Curva de payback da coorte" rotulos={rotulos} series={[
              { rotulo: pb?.nome === "payback_bruto_caixa" ? "Caixa acumulado (bruto)" : "Contribuição acumulada", dados: acum },
              { rotulo: "Custo de aquisição", dados: rotulos.map(() => custo), tracejada: true },
            ]} />
          )}
        </Cartao>
      )}
    </>
  );
}

function Segmento({ d, Cel, titulo, dims, aoDim }: { d: Livre; Cel: CelT; titulo: string; dims: [string, string][]; aoDim: (k: string) => void }) {
  const l: Livre[] = d.linhas;
  const top = l.slice(0, 15);
  return (
    <>
      <Cartao titulo={titulo} nota="Os 15 grupos com mais matrículas. Valores realizados até a data de corte, com coortes de maturidades diferentes.">
        <label className="flex items-center gap-2 text-sm"><span className="rotulo">Agrupar por</span>
          <select className="controle" value={d.dimensao} onChange={(e) => aoDim(e.target.value)}>
            {dims.map(([k, t]) => <option key={k} value={k}>{t}</option>)}
          </select></label>
        <GraficoFin tipo="bar" descricao="Receita reconhecida por matrícula por grupo" rotulos={top.map((x) => x.grupo)}
          series={[{ rotulo: "Receita reconhecida / matrícula", dados: top.map((x) => valorDe(x.indicadores.receita_reconhecida_por_matricula)) }]} />
      </Cartao>
      <Cartao titulo="Detalhe">
        <Tabela linhas={l} vazio="Sem matrículas no recorte." colunas={[
          ["Grupo", (x) => x.grupo], ["Matrículas", (x) => x.matriculas_validas], ["Mídia", (x) => x.matriculas_midia],
          ["Comissão reportada", (x) => centavos(x.totais_centavos.comissao_reportada)],
          ["Receita reconhecida / matr.", (x) => <Cel m={x.indicadores.receita_reconhecida_por_matricula} />], ["LTV bruto (caixa)", (x) => <Cel m={x.indicadores.ltv_bruto_realizado} />],
          ["CAC de mídia", (x) => <Cel m={x.indicadores.cac_midia} />], ["CAC completo", (x) => <Cel m={x.indicadores.cac_completo} />],
          ["Resultado após aquisição", (x) => <Cel m={x.indicadores.resultado_apos_aquisicao} />], ["Margem", (x) => <Cel m={x.indicadores.margem_contribuicao} />],
          ["Meses pagos", (x) => <Cel m={x.indicadores.meses_pagos_medio} />], ["Evasão sem pagamento", (x) => <Cel m={x.indicadores.evasao_sem_pagamento} />],
          ["Permanência atual", (x) => <Cel m={x.indicadores.permanencia_academica_atual} />],
        ]} />
      </Cartao>
    </>
  );
}

function Qualidade({ d, Cel }: { d: Livre; Cel: CelT }) {
  const fontes: string[] = d.fontes_esperadas;
  const meses = [...new Set((d.cobertura as Livre[]).map((c) => c.competencia as string))].sort();
  const st = (f: string, m: string) => {
    const c = (d.cobertura as Livre[]).find((x) => x.fonte === f && x.competencia === m);
    if (!c) return <span title="sem marcação = desconhecido" style={{ color: "var(--text-muted)" }}>?</span>;
    const tom = c.status === "completo" ? "ok" : c.status === "parcial" ? "warn" : "neutral";
    return <span className="selo" data-tom={tom} title={c.observacao || ""}>{c.status}</span>;
  };
  return (
    <>
      <Cartao titulo="Cobertura por fonte e mês" nota='"Completo" só depois da conferência explícita; mês sem marcação = desconhecido, nunca zero.'>
        {meses.length ? (
          <Tabela linhas={fontes} colunas={[["Fonte", (f) => f], ...meses.map((m) => [mesLbl(m), (f: string) => st(f, m)] as [string, (f: string) => ReactNode])]} />
        ) : <p className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhuma cobertura marcada: todos os meses estão como desconhecidos.</p>}
      </Cartao>
      <Grade2>
        <Cartao titulo="Completude dos vínculos">
          <Tabela linhas={Object.entries(d.taxas as Livre)} colunas={[
            ["Indicador", (x) => nome(x[0])], ["Valor", (x) => <Cel m={x[1]} />],
            ["Numerador / denominador", (x) => `${x[1].numerador ?? "—"} / ${x[1].denominador ?? "—"}`],
          ]} />
        </Cartao>
        <Cartao titulo="Pendências abertas por tipo">
          {d.pendencias_abertas.length ? (
            <GraficoFin tipo="bar" formato="numero" descricao="Pendências abertas por tipo" rotulos={d.pendencias_abertas.map((p: Livre) => p.tipo)}
              series={[{ rotulo: "Pendências abertas", dados: d.pendencias_abertas.map((p: Livre) => p.n) }]} />
          ) : <p className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhuma.</p>}
        </Cartao>
      </Grade2>
      <Cartao titulo="Últimas importações">
        <Tabela linhas={d.importacoes} colunas={[
          ["Lote", (x: Livre) => `#${x.id}`], ["Arquivo", (x) => x.arquivo_nome], ["Status", (x) => x.status],
          ["Período", (x) => x.periodo_inicio ? `${x.periodo_inicio} → ${x.periodo_fim}` : ""],
          ["Novos", (x) => x.pub ? x.pub.pagamentos_novos : ""], ["Pendências", (x) => x.pub ? x.pub.pendencias : ""],
        ]} />
      </Cartao>
      <Cartao titulo="Regras de comissão publicadas">
        <Tabela linhas={d.regras_publicadas} colunas={[
          ["Regra", (x: Livre) => `${x.chave} · r${x.revisao}`], ["Nome", (x) => x.nome], ["%", (x) => x.percentual],
          ["Vigência", (x) => x.vigencia_desde_sempre ? "desde sempre" : x.vigencia_inicio],
        ]} />
      </Cartao>
    </>
  );
}
