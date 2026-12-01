import { BarController, BarElement, CategoryScale, Chart, LinearScale, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(BarController, BarElement, CategoryScale, LinearScale, Tooltip);

const CORES = ["--grafico-1", "--grafico-2", "--grafico-3", "--grafico-4", "--grafico-5", "--grafico-6", "--grafico-7", "--grafico-8", "--grafico-9", "--grafico-10"];

/** Leads atualizados por etapa (barras horizontais), como o gráfico da tela antiga. Sem legenda: cada barra tem o nome da etapa no eixo. */
export function GraficoAtividade({ rotulos, valores, descricao }: { rotulos: string[]; valores: number[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-secondary");
    const cores = rotulos.map((_, i) => lerCor(CORES[i % CORES.length]));
    const g = new Chart(tela.current, {
      type: "bar",
      data: { labels: rotulos, datasets: [{ label: "Leads atualizados", data: valores, backgroundColor: cores, borderColor: cores, borderWidth: 1, borderRadius: 4 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        indexAxis: "y",
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { label: (c) => ` ${Number(c.parsed.x ?? 0).toLocaleString("pt-BR")} leads` } },
        },
        scales: {
          x: { beginAtZero: true, grid: { color: grade }, ticks: { color: texto } },
          y: { grid: { display: false }, ticks: { color: texto, font: { size: 11 } } },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
