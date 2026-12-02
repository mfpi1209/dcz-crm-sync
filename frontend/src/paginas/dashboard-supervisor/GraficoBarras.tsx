import { BarController, BarElement, CategoryScale, Chart, LinearScale, Tooltip } from "chart.js";
import { useEffect, useRef, useState } from "react";
import { rotuloEixo } from "../dashboard/formato";
import type { Serie } from "../dashboard/Grafico";

Chart.register(BarController, BarElement, CategoryScale, LinearScale, Tooltip);

const lerCor = (nome: string) => getComputedStyle(document.documentElement).getPropertyValue(nome).trim() || "#64748b";

function useTema(): string {
  const [tema, setTema] = useState(() => document.documentElement.className);
  useEffect(() => {
    const obs = new MutationObserver(() => setTema(document.documentElement.className));
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
    return () => obs.disconnect();
  }, []);
  return tema;
}

/** Barras empilhadas (evolução de matrículas do painel acadêmico). Sem legenda do chart.js: a tela tem a sua. */
export function GraficoBarrasEmpilhadas({ rotulos, series, descricao }: { rotulos: string[]; series: Serie[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-muted");
    const grafico = new Chart(tela.current, {
      type: "bar",
      data: {
        labels: rotulos,
        datasets: series.map((s) => ({ label: s.rotulo, data: s.dados, backgroundColor: lerCor(s.cor), borderRadius: 6, stack: "mat" })),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: { duration: 400 },
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { label: (c) => `${c.dataset.label}: ${(c.parsed.y ?? 0).toLocaleString("pt-BR")}` } },
        },
        scales: {
          x: { stacked: true, grid: { color: grade }, ticks: { color: texto, font: { size: 10 }, maxRotation: 0, autoSkip: true, maxTicksLimit: 14 } },
          y: { stacked: true, beginAtZero: true, grid: { color: grade }, ticks: { color: texto, font: { size: 10 }, callback: (v) => rotuloEixo(Number(v)) } },
        },
      },
    });
    return () => grafico.destroy();
  }, [rotulos, series, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
