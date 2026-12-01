import { CategoryScale, Chart, Filler, Legend, LinearScale, LineController, LineElement, PointElement, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(LineController, LineElement, PointElement, CategoryScale, LinearScale, Tooltip, Legend, Filler);

export interface PontoDia {
  date: string;
  atendimentos?: number | null;
  nota_media?: number | null;
}

/** Atendimentos por dia (eixo da esquerda) e nota do atendimento (0 a 10, eixo da direita). */
export function GraficoDia({ dados, descricao }: { dados: PontoDia[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const ord = [...dados].sort((a, b) => new Date(a.date).getTime() - new Date(b.date).getTime());
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-secondary");
    const cA = lerCor("--grafico-total");
    const cN = lerCor("--positivo");
    const g = new Chart(tela.current, {
      type: "line",
      data: {
        labels: ord.map((d) => new Date(d.date + "T00:00:00").toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit" })),
        datasets: [
          { label: "Atendimentos", data: ord.map((d) => d.atendimentos || 0), borderColor: cA, backgroundColor: cA, fill: false, tension: 0.4, yAxisID: "y" },
          { label: "Nota Atendimento", data: ord.map((d) => (d.nota_media != null ? d.nota_media : null)), borderColor: cN, backgroundColor: cN, borderDash: [5, 5], tension: 0.4, yAxisID: "y1", spanGaps: true },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: "index", intersect: false },
        plugins: { legend: { position: "top", labels: { color: texto } } },
        scales: {
          x: { grid: { color: grade }, ticks: { color: texto } },
          y: { type: "linear", position: "left", grid: { color: grade }, ticks: { color: texto }, title: { display: true, text: "Atendimentos", color: texto } },
          y1: { type: "linear", position: "right", min: 0, max: 10, grid: { drawOnChartArea: false }, ticks: { color: texto }, title: { display: true, text: "Nota", color: texto } },
        },
      },
    });
    return () => g.destroy();
  }, [dados, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
