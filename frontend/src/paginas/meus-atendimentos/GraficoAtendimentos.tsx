import { CategoryScale, Chart, Legend, LinearScale, LineController, LineElement, PointElement, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(LineController, LineElement, PointElement, CategoryScale, LinearScale, Tooltip, Legend);

/** Atendimentos por dia (eixo da esquerda) e nota média de 0 a 10 (eixo da direita, tracejada). A legenda fica na tela. */
export function GraficoAtendimentos({ rotulos, atendimentos, notas, descricao }: { rotulos: string[]; atendimentos: number[]; notas: (number | null)[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-secondary");
    const cA = lerCor("--grafico-total");
    const cN = lerCor("--positivo");
    const g = new Chart(tela.current, {
      type: "line",
      data: {
        labels: rotulos,
        datasets: [
          { label: "Atendimentos", data: atendimentos, yAxisID: "y", borderColor: cA, backgroundColor: cA, fill: false, tension: 0.4, borderWidth: 3, pointRadius: 3, pointHoverRadius: 5 },
          { label: "Nota média", data: notas, yAxisID: "y1", borderColor: cN, backgroundColor: cN, borderDash: [5, 5], fill: false, tension: 0.4, borderWidth: 2.5, pointRadius: 3, pointHoverRadius: 5, spanGaps: true },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: { legend: { display: false } },
        scales: {
          x: { grid: { display: false }, ticks: { color: texto, font: { size: 10, weight: "bold" } } },
          y: { position: "left", beginAtZero: true, grid: { color: grade }, ticks: { color: texto, font: { size: 11 } } },
          y1: { position: "right", min: 0, max: 10, grid: { drawOnChartArea: false }, ticks: { color: texto, font: { size: 11 } } },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, atendimentos, notas, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
