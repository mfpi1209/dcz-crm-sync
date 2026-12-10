import { useEffect, useRef, useState } from "react";
import { Cartao, type Livre, reais, req, SeloNatureza, textoErro } from "./comum";

/**
 * Simulação rápida (redesenho 10/12/2026): orçamento, CAC operacional e LTV de contribuição.
 * O cálculo é do servidor (POST /api/financeiro/simulador/rapida, financeiro/simulador.rapida).
 * Cada mudança espera 300 ms; a requisição anterior é cancelada; resultado antigo fica esmaecido
 * e marcado como "recalculando" até chegar o novo (auditoria item 3: nada de resultado velho como atual).
 */
const CONTROLES: { k: "orcamento" | "cac" | "ltv"; rotulo: string; min: number; max: number; passo: number; dica: string }[] = [
  { k: "orcamento", rotulo: "Orçamento de aquisição", min: 0, max: 500000, passo: 1000, dica: "quanto vai investir para trazer alunos (R$)" },
  { k: "cac", rotulo: "CAC operacional", min: 10, max: 1000, passo: 5, dica: "custo para trazer uma matrícula (mídia + equipe)" },
  { k: "ltv", rotulo: "LTV de contribuição", min: 0, max: 3000, passo: 10, dica: "o que cada aluno deixa depois dos custos recorrentes" },
];

export function SimulacaoRapida() {
  const [v, setV] = useState({ orcamento: "75000", cac: "120", ltv: "430" });
  const [res, setRes] = useState<Livre | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [calculando, setCalculando] = useState(false);
  const atual = useRef<AbortController | null>(null);

  useEffect(() => {
    setCalculando(true);
    const t = window.setTimeout(async () => {
      atual.current?.abort();
      const ctl = new AbortController();
      atual.current = ctl;
      try {
        const r = (await req(`/api/financeiro/simulador/rapida`, v, "POST", ctl.signal)).data;
        if (!ctl.signal.aborted) { setRes(r); setErro(null); setCalculando(false); }
      } catch (e) {
        if (ctl.signal.aborted) return;
        setRes(null);   // premissa inválida: não deixa o resultado anterior como se fosse deste
        setErro(textoErro(e));
        setCalculando(false);
      }
    }, 300);
    return () => window.clearTimeout(t);
  }, [v]);
  useEffect(() => () => atual.current?.abort(), []);

  const ltvCac = res ? Number(res.ltv_cac) : null;
  return (
    <div className="grid gap-5 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)]">
      <Cartao titulo="Premissas" nota="Arraste ou digite. O resultado recalcula sozinho.">
        <div className="flex flex-col gap-5">
          {CONTROLES.map((c) => (
            <div key={c.k} className="flex flex-col gap-1">
              <div className="flex items-center justify-between gap-3">
                <label htmlFor={`sr-${c.k}`} className="rotulo">{c.rotulo}</label>
                <input id={`sr-${c.k}`} className="controle w-32 text-right tabular-nums" inputMode="decimal" value={v[c.k]}
                  onChange={(e) => setV((o) => ({ ...o, [c.k]: e.target.value }))} />
              </div>
              <input type="range" className="fin-slider" min={c.min} max={c.max} step={c.passo} aria-label={`${c.rotulo} (controle deslizante)`}
                value={Number(String(v[c.k]).replace(",", ".")) || 0} onChange={(e) => setV((o) => ({ ...o, [c.k]: e.target.value }))} />
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>{c.dica}</span>
            </div>
          ))}
        </div>
      </Cartao>
      <Cartao titulo={<span className="flex items-center gap-2">Resultado <SeloNatureza natureza="projecao" titulo={res?.observacao} />
        {calculando && <span className="text-xs font-normal" role="status" style={{ color: "var(--text-muted)" }}>recalculando…</span>}</span>}
        nota="Hipótese simplificada: todo o orçamento vira matrícula ao CAC informado e cada uma gera o LTV informado. Para prazos, repasse e permanência use a Simulação avançada.">
        {erro && <div className="caixa-aviso" data-tom="bad" role="alert">{erro}</div>}
        {res && (
          <div className={`grid gap-4 sm:grid-cols-2 ${calculando ? "fin-recalc" : ""}`} aria-live="polite">
            <div className="cartao p-4"><p className="rotulo">Matrículas</p><p className="fin-num-grande tabular-nums">{Number(res.matriculas).toLocaleString("pt-BR")}</p>
              <p className="text-xs" style={{ color: "var(--text-muted)" }}>investimento usado {reais(res.investimento_usado)}</p></div>
            <div className="cartao p-4"><p className="rotulo">Contribuição gerada</p><p className="fin-num-grande tabular-nums">{reais(res.contribuicao)}</p></div>
            <div className="cartao p-4 kpi-destaque"><p className="rotulo">Resultado após aquisição</p>
              <p className="fin-num-grande tabular-nums" style={Number(res.resultado_apos_aquisicao) < 0 ? { color: "var(--negativo)" } : { color: "var(--positivo)" }}>{reais(res.resultado_apos_aquisicao)}</p></div>
            <div className="cartao p-4"><p className="rotulo">LTV / CAC</p>
              <p className="fin-num-grande tabular-nums" style={ltvCac !== null && ltvCac < 1 ? { color: "var(--negativo)" } : undefined}>
                {Number(res.ltv_cac).toLocaleString("pt-BR", { minimumFractionDigits: 2 })}x</p>
              <p className="text-xs" style={{ color: "var(--text-muted)" }}>{ltvCac !== null && ltvCac < 1 ? "cada aluno deixa menos do que custou" : ltvCac !== null && ltvCac >= 3 ? "saudável (3x ou mais)" : "positivo, mas apertado"}</p></div>
          </div>
        )}
      </Cartao>
    </div>
  );
}
