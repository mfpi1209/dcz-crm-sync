import { ArcElement, Chart, DoughnutController, Legend, Tooltip } from "chart.js";
import { useEffect, useRef, useState } from "react";

Chart.register(DoughnutController, ArcElement, Tooltip, Legend);

/** Mesmas cores da tela antiga (preenchimento e borda). */
export const CORES = [
  [34, 211, 238],
  [99, 102, 241],
  [168, 85, 247],
  [236, 72, 153],
  [251, 146, 60],
  [34, 197, 94],
  [14, 165, 233],
  [244, 63, 94],
  [132, 204, 22],
  [245, 158, 11],
];
const rgba = (c: number[], a: number) => `rgba(${c[0]}, ${c[1]}, ${c[2]}, ${a})`;
const pct = (v: number, total: number) => ((v / total) * 100).toFixed(1);

/** Tema atual; muda quando a casca troca a classe do <html> (o gráfico se redesenha com as cores novas). */
function useTema(): string {
  const ler = () => (document.documentElement.classList.contains("dark") ? "dark" : "light");
  const [tema, setTema] = useState(ler);
  useEffect(() => {
    const obs = new MutationObserver(() => setTema(ler()));
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
    return () => obs.disconnect();
  }, []);
  return tema;
}

/** Rosca da participação de cada origem, com o percentual na legenda e na dica. */
export function GraficoRosca({ rotulos, valores, descricao }: { rotulos: string[]; valores: number[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const total = valores.reduce((a, b) => a + b, 0);
    const cores = valores.map((_, i) => CORES[i % CORES.length]);
    const texto = getComputedStyle(document.documentElement).getPropertyValue("--grafico-texto").trim() || "#64748b";
    const grafico = new Chart(tela.current, {
      type: "doughnut",
      data: {
        labels: rotulos,
        datasets: [{ data: valores, backgroundColor: cores.map((c) => rgba(c, 0.85)), borderColor: cores.map((c) => rgba(c, 1)), borderWidth: 2, hoverOffset: 8 }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        cutout: "60%",
        plugins: {
          legend: {
            position: "right",
            labels: {
              color: texto,
              font: { size: 12 },
              padding: 16,
              usePointStyle: true,
              pointStyle: "circle",
              generateLabels: (c) => {
                const ds = c.data.datasets[0];
                return (c.data.labels ?? []).map((l, i) => ({
                  text: `${String(l)} (${pct(Number(ds.data[i]), total)}%)`,
                  fillStyle: cores[i] ? rgba(cores[i], 0.85) : undefined,
                  strokeStyle: cores[i] ? rgba(cores[i], 1) : undefined,
                  fontColor: texto,
                  lineWidth: 2,
                  hidden: false,
                  index: i,
                }));
              },
            },
          },
          tooltip: {
            callbacks: { label: (c) => ` ${Number(c.parsed).toLocaleString("pt-BR")} recadastros (${pct(Number(c.parsed), total)}%)` },
          },
        },
      },
    });
    return () => grafico.destroy();
  }, [rotulos, valores, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
