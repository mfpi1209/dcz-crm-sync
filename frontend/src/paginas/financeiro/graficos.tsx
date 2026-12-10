import { BubbleController, Chart, LinearScale, PointElement, Tooltip, BarController, BarElement, CategoryScale } from "chart.js";
import { type ReactNode, useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";
import { centavos, emReais, type Livre, nulo, SeloNatureza, naturezaDe, valorMetrica } from "./comum";

/**
 * Peças visuais do redesenho do financeiro (10/12/2026): cartões de destaque, estados de tela,
 * cascata, dispersão CAC × LTV e mapa de calor das coortes. Os números chegam prontos do servidor;
 * aqui só há desenho (a escala do tamanho da bolha é a única conta, e é visual).
 */

Chart.register(BubbleController, PointElement, LinearScale, Tooltip, BarController, BarElement, CategoryScale);

const BRL = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL", maximumFractionDigits: 0 });

/** Indicador grande, com subtítulo, tendência (do servidor) e selo de natureza. Clique abre o detalhe. */
export function KpiDestaque({ titulo, m, texto, sub, variacao, inverso, destaque, aoClicar }: {
  titulo: string;
  m?: Livre | null;
  texto?: string;
  sub?: ReactNode;
  variacao?: Livre | null;
  inverso?: boolean;            // CAC: subir é ruim
  destaque?: boolean;
  aoClicar?: () => void;
}) {
  const valor = texto ?? valorMetrica(m);
  const vazio = texto === undefined && (!m || nulo(m.valor));
  const vp = variacao?.variacao_pct;
  const subiu = !nulo(vp) && Number(vp) > 0;
  const bom = nulo(vp) || Number(vp) === 0 ? null : inverso ? !subiu : subiu;
  const titulo2 = m?.natureza === "estimativa" ? titulo.replace("(caixa)", "(estimado)") : titulo;
  const corpo = (
    <>
      <div className="flex items-start justify-between gap-2">
        <p className="rotulo">{titulo2}</p>
        {m && <SeloNatureza natureza={naturezaDe(m)} titulo={m.motivo || m.observacao} />}
      </div>
      <p className={`${destaque ? "text-3xl" : "text-2xl"} font-headline font-extrabold tabular-nums mt-1`}
        style={vazio ? { color: "var(--text-muted)", fontSize: "1.1rem" } : !nulo(m?.valor) && Number(m?.valor) < 0 ? { color: "var(--negativo)" } : undefined}>
        {vazio ? "sem dados" : valor}
      </p>
      <div className="flex flex-wrap items-center gap-2 mt-1 text-xs" style={{ color: "var(--text-muted)" }}>
        {!nulo(vp) && (
          <span className="tabular-nums font-semibold" style={{ color: bom === null ? "var(--text-muted)" : bom ? "var(--positivo)" : "var(--negativo)" }}
            title={`Período anterior: ${variacao?.anterior ?? "—"}`}>
            {subiu ? "▲" : Number(vp) < 0 ? "▼" : "■"} {Number(vp).toLocaleString("pt-BR", { maximumFractionDigits: 1 })}%
          </span>
        )}
        {vazio && m?.motivo ? <span>{m.motivo}</span> : sub}
      </div>
    </>
  );
  const cls = `cartao p-4 text-left flex flex-col ${destaque ? "kpi-destaque" : ""}`;
  return aoClicar ? (
    <button type="button" className={`${cls} hover:opacity-90`} onClick={aoClicar} aria-label={`${titulo2}: ${vazio ? "sem dados" : valor} (ver detalhe)`}>{corpo}</button>
  ) : <div className={cls} role="group" aria-label={titulo2}>{corpo}</div>;
}

/** Carregando / erro / sem dados, sempre com uma frase acionável. */
export function Estado({ carregando, erro, vazio, acao, children }: {
  carregando?: boolean; erro?: string | null; vazio?: string | false; acao?: ReactNode; children?: ReactNode;
}) {
  if (carregando) return (
    <div className="grid gap-3" aria-busy="true" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))" }}>
      {[0, 1, 2, 3].map((i) => <div key={i} className="cartao p-4 esqueleto" style={{ height: 96 }} />)}
    </div>
  );
  if (erro) return <div className="caixa-aviso" data-tom="bad" role="alert">Não foi possível carregar: {erro}. Tente Recalcular; se continuar, avise o TI.</div>;
  if (vazio) return (
    <div className="cartao p-6 text-center flex flex-col items-center gap-2" role="status">
      <span className="material-symbols-outlined" aria-hidden="true" style={{ fontSize: 32, color: "var(--text-muted)" }}>inbox</span>
      <p className="text-sm">{vazio}</p>
      {acao}
    </div>
  );
  return <>{children}</>;
}

/** Selo de escopo quando o gráfico ignora o filtro de segmento. */
export function SeloEscopo({ global }: { global: boolean }) {
  return global ? <span className="selo" data-tom="warn" title="Este gráfico não aceita filtro de polo, curso, canal ou campanha">todos os segmentos</span> : null;
}

/** Cascata: barras flutuantes de/até (centavos) prontas do servidor. Passo desconhecido = barra ausente. */
export function Cascata({ passos }: { passos: Livre[] }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const pos = lerCor("--positivo"), neg = lerCor("--negativo"), tot = lerCor("--grafico-novos"), txt = lerCor("--text-muted"), grade = lerCor("--grafico-grade");
    const g = new Chart(tela.current, {
      type: "bar",
      data: {
        labels: passos.map((p) => p.rotulo),
        datasets: [{
          data: passos.map((p) => (nulo(p.de) ? null : [emReais(p.de), emReais(p.ate)])) as never,
          backgroundColor: passos.map((p) => (p.tipo === "total" ? tot : Number(p.valor) < 0 ? neg : pos)),
          borderRadius: 4, borderSkipped: false,
        }],
      },
      options: {
        responsive: true, maintainAspectRatio: false, animation: { duration: 300 },
        plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => centavos(passos[c.dataIndex].valor) } } },
        scales: {
          x: { grid: { display: false }, ticks: { color: txt, font: { size: 11 } } },
          y: { grid: { color: grade }, ticks: { color: txt, font: { size: 10 }, callback: (v) => BRL.format(Number(v)) } },
        },
      },
    });
    return () => g.destroy();
  }, [passos, tema]);
  const falta = passos.find((p) => nulo(p.valor));
  if (!passos.some((p) => !nulo(p.de))) return (
    <p className="text-sm py-6 text-center" role="status" style={{ color: "var(--text-muted)" }}>
      Sem dados para a cascata{falta ? `: falta "${falta.rotulo}"` : ""}. Nada é desenhado como zero.
    </p>
  );
  return (
    <>
      <div style={{ height: 300 }}><canvas ref={tela} role="img" aria-label="Cascata da entrada até o resultado após aquisição" /></div>
      {falta && <p className="text-xs" style={{ color: "var(--text-muted)" }}>A cascata para em "{falta.rotulo}": esse valor ainda não é conhecido.</p>}
    </>
  );
}

/** Dispersão CAC × LTV: cada bolha é um segmento; o tamanho é o volume de matrículas. */
export function Bolhas({ pontos, aoClicar }: { pontos: { rotulo: string; x: number; y: number; n: number }[]; aoClicar?: (rotulo: string) => void }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const cor = lerCor("--grafico-novos"), txt = lerCor("--text-muted"), grade = lerCor("--grafico-grade"), fundo = lerCor("--bg-card");
    const maior = Math.max(1, ...pontos.map((p) => p.n));
    const g = new Chart(tela.current, {
      type: "bubble",
      data: { datasets: [{ data: pontos.map((p) => ({ x: p.x, y: p.y, r: 4 + Math.sqrt(p.n / maior) * 22 })), backgroundColor: cor, borderColor: fundo, borderWidth: 2 }] },
      options: {
        responsive: true, maintainAspectRatio: false, animation: { duration: 300 },
        onClick: (_e, el) => { if (el[0] && aoClicar) aoClicar(pontos[el[0].index].rotulo); },
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { label: (c) => { const p = pontos[c.dataIndex]; return `${p.rotulo}: CAC ${BRL.format(p.x)} · LTV ${BRL.format(p.y)} · ${p.n} matrículas`; } } },
        },
        scales: {
          x: { title: { display: true, text: "CAC", color: txt }, grid: { color: grade }, ticks: { color: txt, callback: (v) => BRL.format(Number(v)) } },
          y: { title: { display: true, text: "LTV", color: txt }, grid: { color: grade }, ticks: { color: txt, callback: (v) => BRL.format(Number(v)) } },
        },
      },
    });
    return () => g.destroy();
  }, [pontos, tema, aoClicar]);
  return <div style={{ height: 320 }}><canvas ref={tela} role="img" aria-label="Dispersão de CAC por LTV por segmento" /></div>;
}

/** Mapa de calor das coortes: linhas = coortes, colunas = M0..Mn; a cor é o próprio percentual do servidor. */
export function MapaCalor({ linhas, aoClicar }: {
  linhas: { coorte: string; n: number; celulas: { mes: string; pct: string | null; status?: string; motivo?: string }[] }[];
  aoClicar?: (coorte: string, mes: string) => void;
}) {
  const colunas = linhas.reduce((m, l) => (l.celulas.length > m.length ? l.celulas.map((c) => c.mes) : m), [] as string[]);
  return (
    <div className="overflow-x-auto">
      <table className="mapa-calor text-xs tabular-nums" role="grid" aria-label="Pagantes por mês de vida, por coorte">
        <thead><tr><th className="text-left">Coorte</th><th>Matr.</th>{colunas.map((c) => <th key={c}>{c}</th>)}</tr></thead>
        <tbody>
          {linhas.map((l) => (
            <tr key={l.coorte}>
              <th className="text-left font-semibold whitespace-nowrap">{l.coorte.slice(0, 7)}</th>
              <td style={{ color: "var(--text-muted)" }}>{l.n}</td>
              {colunas.map((c, i) => {
                const cel = l.celulas[i];
                const pct = cel?.pct;
                const titulo = !cel ? "mês ainda não chegou" : nulo(pct) ? `sem dado: ${cel.motivo || "fonte ausente"}` : `${l.coorte.slice(0, 7)} · ${c}: ${pct}% pagaram`;
                return (
                  <td key={c} title={titulo}>
                    {cel ? (
                      <button type="button" className="celula-calor" onClick={() => aoClicar?.(l.coorte, c)} aria-label={titulo}
                        style={nulo(pct) ? undefined : { background: `color-mix(in srgb, var(--grafico-novos) ${pct}%, transparent)` }}
                        data-vazio={nulo(pct) ? "1" : undefined}>
                        {nulo(pct) ? "?" : `${Number(pct).toLocaleString("pt-BR", { maximumFractionDigits: 0 })}%`}
                      </button>
                    ) : null}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
