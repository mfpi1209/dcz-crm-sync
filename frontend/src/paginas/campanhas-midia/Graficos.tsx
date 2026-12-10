/** Gráficos da tela Campanhas (chart.js). Cores lidas das variáveis CSS: redesenham ao trocar o tema. */
import {
  ArcElement, BarController, BarElement, CategoryScale, Chart, DoughnutController, Filler, LinearScale, LineController,
  LineElement, PointElement, Tooltip,
} from "chart.js";
import { useEffect, useRef } from "react";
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

export interface SerieLinha { rotulo: string; dados: number[]; cor: string; destaque?: boolean; tracejada?: boolean }

/** Linhas acumuladas por hora: a série em destaque ganha preenchimento suave; as outras ficam de contexto. */
export function LinhaAcumulada({ rotulos, series, descricao }: { rotulos: string[]; series: SerieLinha[]; descricao: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const g = new Chart(tela.current, {
      type: "line",
      data: {
        labels: rotulos,
        datasets: series.map((s) => {
          const cor = lerCor(s.cor);
          return {
            label: s.rotulo,
            data: s.dados,
            borderColor: cor,
            backgroundColor: comAlfa(cor, 0.12),
            fill: !!s.destaque,
            borderWidth: s.destaque ? 2.5 : 1.5,
            borderDash: s.tracejada ? [4, 4] : [],
            pointRadius: 0,
            pointHoverRadius: 5,
            pointHitRadius: 12,
            tension: 0.25,
            order: s.destaque ? 0 : 1,
          };
        }),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { title: (i) => `Até as ${i[0]?.label ?? ""}`, label: (c) => ` ${c.dataset.label}: ${fmtNum(c.parsed.y)} leads` } },
        },
        scales: eixos(),
      },
    });
    return () => g.destroy();
  }, [rotulos, series, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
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
export function BarrasEmpilhadas({ dias, canais, descricao }: {
  dias: PilhaDia[]; canais: { chave: string; rotulo: string; cor: string }[]; descricao: string;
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
          stack: "entradas",
        })),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            callbacks: {
              label: (i) => ` ${i.dataset.label}: ${fmtNum(Number(i.raw))}`,
              footer: (itens) => `Total: ${fmtNum(itens.reduce((a, i) => a + Number(i.raw), 0))}`,
            },
          },
        },
        scales: { x: { ...ax.x, stacked: true }, y: { ...ax.y, stacked: true } },
      },
    });
    return () => g.destroy();
  }, [dias, canais, tema]);
  return <canvas ref={tela} role="img" aria-label={descricao} />;
}
