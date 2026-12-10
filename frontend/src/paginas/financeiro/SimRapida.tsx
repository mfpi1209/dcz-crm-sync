import { useEffect, useRef, useState } from "react";
import { Cartao, GraficoFin, type Livre, reais, req, SeloNatureza, Tabela, textoErro } from "./comum";

/**
 * Simulação rápida (redesenho 10/12/2026, revisão do mesmo dia): orçamento, CAC operacional e LTV de
 * contribuição, mais horizonte do LTV e meta de LTV/CAC. Tudo é calculado no servidor
 * (POST /api/financeiro/simulador/rapida → financeiro/simulador.rapida), inclusive os cenários.
 * Cada mudança espera 300 ms; a requisição anterior é cancelada e, além disso, só a resposta da
 * última chamada é aceita (número de sequência): premissa nova nunca é sobrescrita por resposta velha.
 */
type Campo = "orcamento" | "cac" | "ltv" | "horizonte_meses" | "meta_ltv_cac";
const INICIAIS: Record<Campo, string> = { orcamento: "75000", cac: "120", ltv: "430", horizonte_meses: "24", meta_ltv_cac: "3" };
const CONTROLES: { k: Campo; rotulo: string; min: number; max: number; passo: number; dica: string }[] = [
  { k: "orcamento", rotulo: "Orçamento de aquisição (R$)", min: 0, max: 500000, passo: 1000, dica: "quanto vai investir para trazer alunos" },
  { k: "cac", rotulo: "CAC operacional (R$)", min: 10, max: 1000, passo: 5, dica: "custo para trazer uma matrícula (mídia + equipe)" },
  { k: "ltv", rotulo: "LTV de contribuição (R$)", min: 0, max: 3000, passo: 10, dica: "o que cada aluno deixa depois dos custos recorrentes" },
];
const NOME_CEN: Record<string, string> = { conservador: "Conservador", base: "Base", otimista: "Otimista" };
const n = (v: unknown) => (v === null || v === undefined || v === "" ? null : Number(v));

export function SimulacaoRapida() {
  const [v, setV] = useState<Record<Campo, string>>(INICIAIS);
  const [res, setRes] = useState<Livre | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [calculando, setCalculando] = useState(false);
  const atual = useRef<AbortController | null>(null);
  const seq = useRef(0);

  useEffect(() => {
    setCalculando(true);
    const t = window.setTimeout(async () => {
      atual.current?.abort();
      const ctl = new AbortController();
      atual.current = ctl;
      const meu = ++seq.current;
      try {
        const r = (await req(`/api/financeiro/simulador/rapida`, v, "POST", ctl.signal)).data;
        if (ctl.signal.aborted || meu !== seq.current) return;
        setRes(r); setErro(null); setCalculando(false);
      } catch (e) {
        if (ctl.signal.aborted || meu !== seq.current) return;
        setRes(null);   // premissa inválida: não deixa o resultado anterior como se fosse deste
        setErro(textoErro(e));
        setCalculando(false);
      }
    }, 300);
    return () => window.clearTimeout(t);
  }, [v]);
  useEffect(() => () => atual.current?.abort(), []);

  const mudar = (k: Campo, x: string) => setV((o) => ({ ...o, [k]: x }));
  const alterado = (Object.keys(INICIAIS) as Campo[]).some((k) => v[k] !== INICIAIS[k]);
  const cen: Livre[] = res?.cenarios || [];
  const meta = res ? Number(res.meta_ltv_cac).toLocaleString("pt-BR") : "";
  return (
    <div className="grid gap-5 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.3fr)]">
      <Cartao titulo="Premissas" nota="Arraste ou digite. O resultado e os gráficos recalculam sozinhos."
        acoes={<button type="button" className="controle" disabled={!alterado} onClick={() => setV(INICIAIS)}>Restaurar valores iniciais</button>}>
        <div className="flex flex-col gap-5">
          {CONTROLES.map((c) => (
            <div key={c.k} className="flex flex-col gap-1">
              <div className="flex items-center justify-between gap-3">
                <label htmlFor={`sr-${c.k}`} className="rotulo">{c.rotulo}</label>
                <input id={`sr-${c.k}`} className="controle w-32 text-right tabular-nums" inputMode="decimal" value={v[c.k]}
                  onChange={(e) => mudar(c.k, e.target.value)} />
              </div>
              <input type="range" className="fin-slider" min={c.min} max={c.max} step={c.passo} aria-label={`${c.rotulo} (controle deslizante)`}
                value={Number(String(v[c.k]).replace(",", ".")) || 0} onChange={(e) => mudar(c.k, e.target.value)} />
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>{c.dica}</span>
            </div>
          ))}
          <div className="grid grid-cols-2 gap-3">
            <label className="flex flex-col gap-1"><span className="rotulo">Horizonte do LTV (meses)</span>
              <input className="controle tabular-nums" inputMode="numeric" value={v.horizonte_meses} onChange={(e) => mudar("horizonte_meses", e.target.value)} />
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>em quanto tempo o aluno deixa esse LTV</span></label>
            <label className="flex flex-col gap-1"><span className="rotulo">Meta de LTV/CAC (x)</span>
              <input className="controle tabular-nums" inputMode="decimal" value={v.meta_ltv_cac} onChange={(e) => mudar("meta_ltv_cac", e.target.value)} />
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>abaixo dela o cenário aparece em alerta</span></label>
          </div>
        </div>
      </Cartao>
      <div className="flex flex-col gap-5">
        <Cartao titulo={<span className="flex items-center gap-2">Resultado <SeloNatureza natureza="projecao" titulo={res?.observacao} />
          {calculando && <span className="text-xs font-normal" role="status" style={{ color: "var(--text-muted)" }}>recalculando…</span>}</span>}
          nota={res ? `Hipótese simplificada: todo o orçamento vira matrícula ao CAC informado e cada uma gera o LTV informado em até ${res.horizonte_ltv_meses} meses. Para prazos, repasse e permanência use a Simulação avançada.` : undefined}>
          {erro && <div className="caixa-aviso" data-tom="bad" role="alert">{erro}</div>}
          {res && (
            <div className={`grid gap-4 sm:grid-cols-2 ${calculando ? "fin-recalc" : ""}`} aria-live="polite">
              <div className="cartao p-4"><p className="rotulo">Matrículas</p><p className="fin-num-grande tabular-nums">{Number(res.matriculas).toLocaleString("pt-BR")}</p>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>investimento usado {reais(res.investimento_usado)}</p></div>
              <div className="cartao p-4"><p className="rotulo">Contribuição gerada</p><p className="fin-num-grande tabular-nums">{reais(res.contribuicao)}</p>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>LTV considerado em até {res.horizonte_ltv_meses} meses</p></div>
              <div className="cartao p-4 kpi-destaque"><p className="rotulo">Resultado após aquisição</p>
                <p className="fin-num-grande tabular-nums" style={{ color: Number(res.resultado_apos_aquisicao) < 0 ? "var(--negativo)" : "var(--positivo)" }}>{reais(res.resultado_apos_aquisicao)}</p></div>
              <div className="cartao p-4"><p className="rotulo">LTV / CAC</p>
                <p className="fin-num-grande tabular-nums" style={{ color: res.atinge_meta ? "var(--positivo)" : "var(--negativo)" }}>
                  {Number(res.ltv_cac).toLocaleString("pt-BR", { minimumFractionDigits: 2 })}x</p>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                  {res.atinge_meta ? `atinge a meta de ${meta}x` : `abaixo da meta de ${meta}x: CAC máximo ${reais(res.cac_maximo_para_meta)}`}</p></div>
            </div>
          )}
        </Cartao>
        {res && cen.length > 0 && (
          <Cartao titulo="Cenários" nota="Mesmo orçamento; muda só o CAC e o LTV, como indicado em cada cenário.">
            <div className={calculando ? "fin-recalc" : undefined}>
              <GraficoFin tipo="bar" altura={240} descricao="Investimento, contribuição e resultado por cenário" rotulos={cen.map((c) => NOME_CEN[c.cenario] || c.cenario)} series={[
                { rotulo: "Investimento", dados: cen.map((c) => n(c.investimento_usado)) },
                { rotulo: "Contribuição", dados: cen.map((c) => n(c.contribuicao)) },
                { rotulo: "Resultado", dados: cen.map((c) => n(c.resultado_apos_aquisicao)) },
              ]} />
              <Tabela linhas={cen} colunas={[
                ["Cenário", (c) => <span className="font-semibold">{NOME_CEN[c.cenario] || c.cenario}</span>],
                ["Premissa", (c) => <span className="text-xs">{c.premissa}</span>],
                ["CAC", (c) => reais(c.cac)], ["LTV", (c) => reais(c.ltv)], ["Matrículas", (c) => Number(c.matriculas).toLocaleString("pt-BR")],
                ["Resultado", (c) => <span style={{ color: Number(c.resultado_apos_aquisicao) < 0 ? "var(--negativo)" : undefined }}>{reais(c.resultado_apos_aquisicao)}</span>],
                ["LTV/CAC", (c) => <span title={c.atinge_meta ? "atinge a meta" : "abaixo da meta"}>{Number(c.ltv_cac).toLocaleString("pt-BR", { minimumFractionDigits: 2 })}x {c.atinge_meta ? "✓" : "⚠"}</span>],
              ]} />
            </div>
          </Cartao>
        )}
      </div>
    </div>
  );
}
