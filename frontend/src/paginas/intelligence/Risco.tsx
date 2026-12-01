import { ArcElement, Chart, DoughnutController, Legend, Tooltip } from "chart.js";
import { useEffect, useRef } from "react";
import { lerCor, useTema } from "../dashboard/Grafico";
import { COR_RISCO, ROTULO_RISCO, n, pct } from "./calculo";

Chart.register(ArcElement, DoughnutController, Legend, Tooltip);

const CHAVES = ["engajado", "atencao", "em_risco", "critico"] as const;

/** Rosca da distribuição de risco. Cores e legenda vêm do tema (legível no claro e no escuro). */
export function GraficoRisco({ resumo }: { resumo: Record<string, number> }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const valores = CHAVES.map((k) => resumo[k] || 0);
    const total = valores.reduce((a, b) => a + b, 0);
    const g = new Chart(tela.current, {
      type: "doughnut",
      data: { labels: CHAVES.map((k) => ROTULO_RISCO[k]), datasets: [{ data: valores, backgroundColor: CHAVES.map((k) => lerCor(COR_RISCO[k])), borderWidth: 0 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        cutout: "65%",
        plugins: {
          legend: { position: "bottom", labels: { color: lerCor("--text-secondary"), padding: 12, usePointStyle: true, pointStyleWidth: 8 } },
          tooltip: { callbacks: { label: (ctx) => ` ${ctx.label}: ${n(ctx.parsed)} (${pct(ctx.parsed, total)}%)` } },
        },
      },
    });
    return () => g.destroy();
  }, [resumo, tema]);
  return <canvas ref={tela} role="img" aria-label="Distribuição de risco de engajamento dos alunos" />;
}
