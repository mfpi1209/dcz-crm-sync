import { ArcElement, Chart, PieController, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";

Chart.register(ArcElement, PieController, Tooltip);

/** Pizza de leads por origem. A legenda (nome, quantidade e %) fica na tela, com as mesmas cores. */
export function GraficoOrigens({ rotulos, valores, cores, descricao }: { rotulos: string[]; valores: number[]; cores: string[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const total = valores.reduce((a, b) => a + b, 0);
    const g = new Chart(tela.current, {
      type: "pie",
      data: { labels: rotulos, datasets: [{ data: valores, backgroundColor: cores.map(lerCor), borderWidth: 0 }] },
      options: {
        responsive: true,
        plugins: {
          legend: { display: false },
          tooltip: {
            callbacks: {
              label: (c) => ` ${c.parsed} leads (${total > 0 ? ((Number(c.parsed) / total) * 100).toFixed(1) : "0"}%)`,
            },
          },
        },
      },
    });
    return () => g.destroy();
  }, [rotulos, valores, cores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
