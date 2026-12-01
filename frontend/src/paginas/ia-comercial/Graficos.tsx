import { ArcElement, CategoryScale, Chart, DoughnutController, LinearScale, LineController, LineElement, PointElement, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(ArcElement, CategoryScale, DoughnutController, LinearScale, LineController, LineElement, PointElement, Tooltip);

/** Mensagens por dia (ou por bloco de dias). Uma série só: sem legenda. */
export function GraficoMensagens({ rotulos, valores, descricao }: { rotulos: string[]; valores: number[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-secondary");
    const cor = lerCor("--grafico-total");
    const g = new Chart(tela.current, {
      type: "line",
      data: { labels: rotulos, datasets: [{ label: "Mensagens", data: valores, borderColor: cor, backgroundColor: cor, fill: false, tension: 0.35, borderWidth: 2, pointRadius: 3, pointHoverRadius: 5 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { grid: { display: false }, ticks: { color: texto, font: { size: 11 } } },
          y: { beginAtZero: true, grid: { color: grade }, ticks: { color: texto, precision: 0, font: { size: 11 } } },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}

/** Rosca dos tópicos. A legenda (nome, quantidade e %) fica na tela. */
export function GraficoTopicos({ rotulos, valores, cores, descricao }: { rotulos: string[]; valores: number[]; cores: string[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const g = new Chart(tela.current, {
      type: "doughnut",
      data: { labels: rotulos, datasets: [{ data: valores, backgroundColor: cores.map(lerCor), borderWidth: 0 }] },
      options: { responsive: true, maintainAspectRatio: false, cutout: "70%", plugins: { legend: { display: false }, tooltip: { enabled: true } } },
    });
    return () => g.destroy();
  }, [rotulos, valores, cores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
