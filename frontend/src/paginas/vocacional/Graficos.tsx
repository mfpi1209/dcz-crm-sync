import {
  ArcElement,
  BarController,
  BarElement,
  CategoryScale,
  Chart,
  DoughnutController,
  Filler,
  Legend,
  LinearScale,
  LineController,
  LineElement,
  PointElement,
  Tooltip,
  type ChartConfiguration,
  type TooltipItem,
} from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(ArcElement, BarController, BarElement, CategoryScale, DoughnutController, Filler, Legend, LinearScale, LineController, LineElement, PointElement, Tooltip);

/** Cor da série `i` (as dez do tema, que mudam no claro/escuro). */
export const varSerie = (i: number) => `--grafico-${(i % 10) + 1}`;

/** Cor com transparência: só dá para fazer em hexadecimal de 6 dígitos (as `--grafico-*` são). */
const comAlfa = (cor: string, alfa: string) => (/^#[0-9a-f]{6}$/i.test(cor) ? cor + alfa : cor);

export interface SerieVoc {
  rotulo: string;
  dados: number[];
  /** Nome da variável CSS da cor, ou uma por ponto (rosca). */
  cor: string | string[];
  /** Linha com área preenchida. */
  preenchida?: boolean;
}

interface Props {
  tipo: "line" | "bar" | "doughnut";
  rotulos: string[];
  series: SerieVoc[];
  descricao: string;
  /** Barras na horizontal. */
  horizontal?: boolean;
  empilhado?: boolean;
  /** Legenda do gráfico (com a cor do texto do tema). Sem ela, a tela já diz o que cada série é. */
  legenda?: boolean;
  /** Rosca: mostra o valor e a porcentagem na dica. */
  porcentagem?: boolean;
  /** Barras: soma do dia no pé da dica (Status por dia). */
  totalNaDica?: boolean;
  /** Barras do funil por canal etc.: espessura máxima. */
  espessura?: number;
}

/** Um só componente para os gráficos da tela: linha, barras e rosca, sempre com as cores e a grade do tema. */
export function GraficoVoc({ tipo, rotulos, series, descricao, horizontal, empilhado, legenda, porcentagem, totalNaDica, espessura }: Props) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  // As telas passam listas novas a cada desenho; o gráfico só é refeito quando o conteúdo muda.
  const conteudo = JSON.stringify([tipo, rotulos, series, horizontal, empilhado, legenda, porcentagem, totalNaDica, espessura]);
  const vivo = useRef({ rotulos, series });
  vivo.current = { rotulos, series };
  useEffect(() => {
    if (!tela.current) return;
    const { rotulos, series } = vivo.current;
    const texto = lerCor("--text-secondary");
    const fraco = lerCor("--text-muted");
    const grade = lerCor("--grafico-grade");
    const legendaOpc = legenda
      ? { position: (tipo === "doughnut" ? "bottom" : "top") as "bottom" | "top", labels: { color: texto, font: { size: 11 }, usePointStyle: true, pointStyle: "circle" as const, padding: 14 } }
      : { display: false };

    const datasets = series.map((s) => {
      if (tipo === "doughnut") {
        const cores = (Array.isArray(s.cor) ? s.cor : [s.cor]).map((c) => lerCor(c));
        return { label: s.rotulo, data: s.dados, backgroundColor: cores, borderColor: lerCor("--bg-card"), borderWidth: 3, hoverOffset: 8 };
      }
      const cor = lerCor(Array.isArray(s.cor) ? s.cor[0] : s.cor);
      if (tipo === "line") {
        return {
          label: s.rotulo,
          data: s.dados,
          borderColor: cor,
          backgroundColor: comAlfa(cor, "22"),
          fill: !!s.preenchida,
          tension: 0.35,
          borderWidth: 2.5,
          pointRadius: 4,
          pointHoverRadius: 6,
          pointBackgroundColor: cor,
        };
      }
      const fundo = Array.isArray(s.cor) ? s.cor.map((c) => lerCor(c)) : cor;
      return { label: s.rotulo, data: s.dados, backgroundColor: fundo, borderRadius: 6, maxBarThickness: espessura ?? 48, ...(empilhado ? { stack: "s" } : {}) };
    });

    const dica: Record<string, unknown> = {};
    if (tipo === "doughnut" && porcentagem) {
      dica.callbacks = {
        label: (item: TooltipItem<"doughnut">) => {
          const total = (item.dataset.data as number[]).reduce((a, b) => a + b, 0);
          const val = Number(item.raw);
          return ` ${item.label}: ${val} (${((val / total) * 100).toFixed(1).replace(".", ",")}%)`;
        },
      };
    }
    if (tipo === "bar" && totalNaDica) {
      dica.mode = "index";
      dica.intersect = false;
      dica.callbacks = { afterBody: (itens: TooltipItem<"bar">[]) => `\nTotal do dia: ${itens.reduce((s, i) => s + Number(i.raw), 0)}` };
    }

    const config = {
      type: tipo,
      data: { labels: rotulos, datasets },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        ...(tipo === "bar" && horizontal ? { indexAxis: "y" as const } : {}),
        ...(tipo === "doughnut" ? { cutout: "55%" } : {}),
        ...(tipo === "line" ? { interaction: { mode: "index" as const, intersect: false } } : {}),
        plugins: { legend: legendaOpc, tooltip: dica },
        ...(tipo === "doughnut"
          ? {}
          : {
              scales: {
                [horizontal ? "y" : "x"]: { stacked: !!empilhado, grid: tipo === "line" ? { color: grade } : { display: false }, ticks: { color: horizontal ? texto : tipo === "line" ? fraco : texto, font: { size: 11 } } },
                [horizontal ? "x" : "y"]: { stacked: !!empilhado, beginAtZero: true, grid: { color: grade }, ticks: { color: fraco, font: { size: 11 }, stepSize: 1 } },
              },
            }),
      },
    } as unknown as ChartConfiguration;
    const grafico = new Chart(tela.current, config);
    return () => grafico.destroy();
      // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [conteudo, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
