import { useRef } from "react";
import { Cartao } from "../comum";
import { cor, hexRgba, paleta, useGrafico } from "../grafico";
import { type PontoResumo, type Resumo, dataCurta } from "./tipos";

/**
 * Um quadro por competência, cada um com a própria escala (zoom), do primeiro ao último upload
 * dela (09/12/2026, escolha do usuário). A variação fica escrita no topo, porque as alturas de
 * quadros diferentes não se comparam. Usado em "Alunos devendo", "Valor em aberto" e "% recuperado".
 */
export interface Metrica {
  campo: "alunos_devendo" | "valor_aberto" | "repasse_aberto" | "pct_recuperado_alunos";
  formatar: (v: number) => string;
  /** "cai": queda é boa (devendo, valor). "sobe": alta é boa (% recuperado). */
  melhorQuando: "cai" | "sobe";
  /** "pct": variação relativa (−13,6%). "pp": diferença em pontos percentuais (+10,84 p.p.). */
  variacao: "pct" | "pp";
  /** Linha a mais no tooltip (ex.: média por aluno). */
  extra?: (p: PontoResumo) => string;
  /** Forma curta para o eixo (ex.: "R$ 590 mil"); sem ela, usa `formatar`. */
  formatarEixo?: (v: number) => string;
}

/** O valor não quebra no meio ("R$" e número juntos); a linha só quebra na seta. */
const inteiro = (s: string) => s.replace(/ /g, " ");

export function QuadrosPorMes({ titulo, icone, resumo, metrica, nota }: { titulo: string; icone: string; resumo: Resumo; metrica: Metrica; nota?: string }) {
  const cores = paleta();
  return (
    <Cartao titulo={titulo} icone={icone}>
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3">
        {resumo.series.map((s, i) => (
          <Quadro key={s.competencia} label={s.label} pontos={s.pontos} corSerie={cores[i % cores.length]} metrica={metrica} />
        ))}
      </div>
      <p className="text-xs mt-3" style={{ color: "var(--text-muted)" }}>
        {nota ? `${nota} ` : ""}Cada quadro tem a própria escala, para a variação do mês aparecer.
      </p>
    </Cartao>
  );
}

const sinal = (v: number) => (v > 0 ? "+" : v < 0 ? "−" : "");

function Quadro({ label, pontos, corSerie, metrica }: { label: string; pontos: PontoResumo[]; corSerie: string; metrica: Metrica }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const { campo, formatar, melhorQuando, variacao, extra } = metrica;
  const formatarEixo = metrica.formatarEixo ?? formatar;
  const valores = pontos.map((p) => Number(p[campo]));
  const primeiro = valores[0] ?? 0;
  const ultimo = valores[valores.length - 1] ?? 0;
  const temVariacao = valores.length > 1;
  const diff = ultimo - primeiro;
  const textoVar =
    variacao === "pp"
      ? `${sinal(diff)}${Math.abs(diff).toFixed(2).replace(".", ",")} p.p.`
      : `${sinal(diff)}${Math.abs(primeiro ? (diff / primeiro) * 100 : 0).toFixed(1).replace(".", ",")}%`;
  const bom = melhorQuando === "cai" ? diff < 0 : diff > 0;

  useGrafico(
    canvas,
    () => {
      const texto = cor("--grafico-texto");
      const grade = cor("--grafico-grade");
      const lo = Math.min(...valores);
      const hi = Math.max(...valores);
      const folga = Math.max((hi - lo) * 0.35, Math.abs(hi) * 0.01, campo === "pct_recuperado_alunos" ? 0.5 : 1);
      const min = Math.max(0, lo - folga);
      return {
        type: "line",
        data: {
          labels: pontos.map((p) => dataCurta(p.data)),
          datasets: [
            {
              label,
              data: valores,
              borderColor: corSerie,
              backgroundColor: corSerie.startsWith("#") ? hexRgba(corSerie, 0.12) : corSerie,
              fill: "start",
              borderWidth: 4,
              pointRadius: 6,
              pointHoverRadius: 8,
              pointBackgroundColor: corSerie,
              pointBorderColor: "#fff",
              pointBorderWidth: 2,
              tension: 0,
            },
          ],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: {
            legend: { display: false },
            tooltip: {
              callbacks: {
                label: (ctx) => ` ${formatar(ctx.parsed.y)}`,
                afterLabel: (ctx) => (extra ? ` ${extra(pontos[ctx.dataIndex])}` : ""),
              },
            },
          },
          scales: {
            x: { ticks: { color: texto, font: { size: 11 } }, grid: { display: false } },
            y: {
              min: campo === "pct_recuperado_alunos" ? min : Math.floor(min),
              max: campo === "pct_recuperado_alunos" ? hi + folga * 0.4 : Math.ceil(hi + folga * 0.4),
              ticks: { color: texto, font: { size: 11 }, maxTicksLimit: 3, callback: (v) => formatarEixo(Number(v)) },
              grid: { color: grade },
            },
          },
        },
      };
    },
    [pontos, corSerie, campo],
  );

  return (
    <div className="rounded-lg p-3" role="group" aria-label={label} style={{ background: "var(--bg-elevated)" }}>
      <div className="flex justify-between items-baseline text-xs">
        <span className="flex items-center gap-1.5" style={{ color: "var(--text-secondary)" }}>
          <span className="inline-block w-2.5 h-2.5 rounded-sm" style={{ background: corSerie }} aria-hidden />
          {label}
        </span>
        <span className="font-semibold" style={{ color: temVariacao && bom ? "var(--positivo)" : "var(--text-secondary)" }}>
          {temVariacao ? textoVar : "1 upload"}
        </span>
      </div>
      <p className="text-lg font-bold tabular-nums mt-0.5 mb-1 leading-snug">
        {temVariacao ? `${inteiro(formatar(primeiro))} → ${inteiro(formatar(ultimo))}` : inteiro(formatar(ultimo))}
      </p>
      <div className="relative h-28">
        <canvas ref={canvas} aria-label={`Gráfico: ${label}`} role="img" />
      </div>
    </div>
  );
}
