import { ArcElement, BarController, BarElement, CategoryScale, Chart, Legend, LinearScale, PieController, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(ArcElement, BarController, BarElement, CategoryScale, LinearScale, PieController, Tooltip, Legend);

/** Cor da série `i`: as dez do tema (mudam no claro/escuro). */
const corSerie = (i: number) => lerCor(`--grafico-${(i % 10) + 1}`);

/** Leads por consultor: barras de uma série só, sem legenda. */
export function GraficoConsultores({ rotulos, valores, descricao }: { rotulos: string[]; valores: number[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const texto = lerCor("--text-secondary");
    const grade = lerCor("--grafico-grade");
    const g = new Chart(tela.current, {
      type: "bar",
      data: { labels: rotulos, datasets: [{ label: "Leads", data: valores, backgroundColor: lerCor("--grafico-total"), borderRadius: 8, maxBarThickness: 48 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: texto, font: { size: 11 } }, grid: { display: false } },
          y: { ticks: { color: texto, font: { size: 11 } }, grid: { color: grade }, beginAtZero: true },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}

/** Distribuição por origem: pizza com a legenda à direita (cor do texto lida do tema). */
export function GraficoOrigens({ rotulos, valores, descricao }: { rotulos: string[]; valores: number[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const texto = lerCor("--text-secondary");
    const g = new Chart(tela.current, {
      type: "pie",
      data: { labels: rotulos, datasets: [{ data: valores, backgroundColor: valores.map((_, i) => corSerie(i)), borderWidth: 0 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { position: "right", labels: { color: texto, font: { size: 12 }, padding: 12, usePointStyle: true, pointStyle: "circle" } } },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}

/** Leads por dia, empilhados por origem. */
export function GraficoDiaOrigem({ dias, series, descricao }: { dias: string[]; series: { origem: string; valores: number[] }[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const texto = lerCor("--text-secondary");
    const grade = lerCor("--grafico-grade");
    const g = new Chart(tela.current, {
      type: "bar",
      data: {
        labels: dias,
        datasets: series.map((s, i) => ({ label: s.origem, data: s.valores, backgroundColor: corSerie(i), borderRadius: 4, maxBarThickness: 40 })),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { labels: { color: texto, font: { size: 11 }, usePointStyle: true, pointStyle: "circle", padding: 12 } } },
        scales: {
          x: { stacked: true, ticks: { color: texto, font: { size: 11 } }, grid: { display: false } },
          y: { stacked: true, ticks: { color: texto, font: { size: 11 } }, grid: { color: grade }, beginAtZero: true },
        },
      },
    });
    return () => g.destroy();
  }, [dias, series, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
