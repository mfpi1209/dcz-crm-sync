/** Gráficos da tela Campanhas (chart.js). Cores lidas das variáveis CSS: redesenham ao trocar o tema. */
import {
  ArcElement, BarController, BarElement, CategoryScale, Chart, DoughnutController, Filler, LinearScale, LineController,
  LineElement, PointElement, Tooltip,
} from "chart.js";
import { useEffect, useRef } from "react";
import type { Plugin } from "chart.js";
import { lerCor, useTema } from "../dashboard/Grafico";
import { fmtNum } from "./calculo";

Chart.register(LineController, LineElement, PointElement, CategoryScale, LinearScale, Tooltip, Filler, DoughnutController, ArcElement, BarController, BarElement);

/** Hex (#rrggbb) com transparência. Outro formato volta como veio. */
export function comAlfa(cor: string, alfa: number): string {
  const m = /^#([0-9a-f]{6})$/i.exec(cor.trim());
  if (!m) return cor;
  const n = parseInt(m[1], 16);
  return `rgba(${(n >> 16) & 255}, ${(n >> 8) & 255}, ${n & 255}, ${alfa})`;
}

function eixos() {
  const grade = lerCor("--grafico-grade");
  const texto = lerCor("--grafico-texto");
  return {
    x: { grid: { display: false }, border: { display: false }, ticks: { color: texto, font: { size: 11 }, maxRotation: 0, autoSkipPadding: 12 } },
    y: { grid: { color: grade }, border: { display: false }, beginAtZero: true, ticks: { color: texto, font: { size: 11 }, precision: 0 } },
  };
}

/** Rosca de participação. A legenda com quantidade e % fica na tela (mesmas cores). */
export function Rosca({ rotulos, valores, cores, descricao }: { rotulos: string[]; valores: number[]; cores: string[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const total = valores.reduce((a, b) => a + b, 0);
    const g = new Chart(tela.current, {
      type: "doughnut",
      data: { labels: rotulos, datasets: [{ data: valores, backgroundColor: cores.map(lerCor), borderColor: lerCor("--bg-card"), borderWidth: 2, hoverOffset: 4 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        cutout: "68%",
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { label: (c) => ` ${c.label}: ${fmtNum(Number(c.parsed))} (${total ? fmtNum((Number(c.parsed) / total) * 100, 1) : "0"}%)` } },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, cores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}


export interface PilhaDia { rotulo: string; valores: Record<string, number> }

/** Entradas por dia empilhadas por canal (ordem fixa, cor fixa por canal); 1px da cor do cartão separa as pilhas. */
export function BarrasEmpilhadas({ dias, canais, descricao, horizontal = false }: {
  dias: PilhaDia[]; canais: { chave: string; rotulo: string; cor: string }[]; descricao: string; horizontal?: boolean;
}) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const ax = eixos();
    const fundo = lerCor("--bg-card");
    const g = new Chart(tela.current, {
      type: "bar",
      data: {
        labels: dias.map((d) => d.rotulo),
        datasets: canais.map((c) => ({
          label: c.rotulo,
          data: dias.map((d) => d.valores[c.chave] ?? 0),
          backgroundColor: lerCor(c.cor),
          borderColor: fundo,
          borderWidth: 1,
          maxBarThickness: 28,
          borderRadius: horizontal ? 3 : 0,
          stack: "entradas",
        })),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        indexAxis: horizontal ? "y" : "x",
        interaction: { mode: "index", axis: horizontal ? "y" : "x", intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            callbacks: {
              label: (i) => ` ${i.dataset.label}: ${fmtNum(Number(i.raw))}`,
              footer: (itens) => `Total: ${fmtNum(itens.reduce((a, i) => a + Number(i.raw), 0))}`,
            },
          },
        },
        // Horizontal: categoria (período) no eixo y, valores no x com a grade.
        scales: horizontal
          ? { x: { ...ax.y, stacked: true }, y: { ...ax.x, stacked: true } }
          : { x: { ...ax.x, stacked: true }, y: { ...ax.y, stacked: true } },
      },
    });
    return () => g.destroy();
  }, [dias, canais, tema, horizontal]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}

/** Linha vertical na posição sob o mouse (crosshair). */
const crosshair: Plugin<"line"> = {
  id: "crosshair",
  afterDatasetsDraw(chart) {
    const ativo = chart.tooltip?.getActiveElements?.()[0];
    if (!ativo) return;
    const { ctx, chartArea } = chart;
    const x = chart.getDatasetMeta(ativo.datasetIndex).data[ativo.index]?.x;
    if (x == null) return;
    ctx.save();
    ctx.strokeStyle = lerCor("--grafico-texto-fraco");
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(x, chartArea.top);
    ctx.lineTo(x, chartArea.bottom);
    ctx.stroke();
    ctx.restore();
  },
};

/**
 * Um painel da Evolução: período atual (linha cheia com área) e anterior (tracejada).
 * `foco` sincroniza o mouse entre os painéis: o painel ao lado mostra o mesmo ponto.
 */
export function PainelEvolucao({ rotulos, atual, anterior, cor, nome, formato, formatoEixo, rotulosAnteriores, foco, aoFocar, descricao }: {
  rotulos: string[]; atual: (number | null)[]; anterior: (number | null)[]; cor: string; nome: string;
  /** formatoEixo: versão curta para o eixo (a largura do eixo é fixa para alinhar os painéis). */
  formato: (v: number) => string; formatoEixo?: (v: number) => string; rotulosAnteriores: (string | null)[]; foco: number | null; aoFocar: (i: number | null) => void; descricao: string;
}) {
  const tela = useRef<HTMLCanvasElement>(null);
  const grafico = useRef<Chart<"line"> | null>(null);
  const focar = useRef(aoFocar);
  focar.current = aoFocar;
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const c = lerCor(cor);
    const ax = eixos();
    const g = new Chart(tela.current, {
      type: "line",
      data: {
        labels: rotulos,
        datasets: [
          { label: nome, data: atual, borderColor: c, backgroundColor: comAlfa(c, 0.14), fill: true, borderWidth: 2, pointRadius: 0,
            pointHoverRadius: 5, pointHoverBackgroundColor: c, pointHoverBorderColor: lerCor("--bg-card"), pointHoverBorderWidth: 2, pointHitRadius: 14, tension: 0.35 },
          { label: `${nome} (período anterior)`, data: anterior, borderColor: lerCor("--grafico-texto-fraco"), borderDash: [4, 4], borderWidth: 1.5,
            fill: false, pointRadius: 0, pointHoverRadius: 0, pointHitRadius: 14, tension: 0.35, spanGaps: false },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { mode: "index", intersect: false },
        onHover: (_e, els) => focar.current(els.length ? els[0].index : null),
        plugins: {
          legend: { display: false },
          tooltip: {
            filter: (i) => i.datasetIndex === 0 || i.parsed.y != null,
            callbacks: {
              title: (i) => `${i[0]?.label ?? ""}`,
              label: (i) => i.datasetIndex === 0
                ? ` ${nome}: ${i.parsed.y == null ? "—" : formato(i.parsed.y)}`
                : ` Anterior${rotulosAnteriores[i.dataIndex] ? ` (${rotulosAnteriores[i.dataIndex]})` : ""}: ${formato(i.parsed.y)}`,
            },
          },
        },
        // Largura fixa do eixo: os painéis empilhados ficam alinhados ponto a ponto.
        scales: { ...ax, y: { ...ax.y, afterFit: (e) => { e.width = 52; }, ticks: { ...ax.y.ticks, maxTicksLimit: 4, callback: (v) => (formatoEixo ?? formato)(Number(v)) } } },
      },
      plugins: [crosshair],
    });
    grafico.current = g;
    tela.current.onmouseleave = () => focar.current(null);
    return () => { g.destroy(); grafico.current = null; };
  }, [rotulos, atual, anterior, cor, nome, formato, formatoEixo, rotulosAnteriores, tema]);
  useEffect(() => {
    const g = grafico.current;
    if (!g || !g.setActiveElements) return;
    const ativos = foco == null ? [] : [{ datasetIndex: 0, index: foco }];
    g.setActiveElements(ativos);
    g.tooltip?.setActiveElements(ativos, { x: 0, y: 0 });
    g.update();
  }, [foco]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
