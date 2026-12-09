import { useRef } from "react";
import { Cartao } from "../comum";
import { fmt } from "../formato";
import { cor, hexRgba, paleta, useGrafico } from "../grafico";
import { type PontoResumo, type Resumo, dataCurta } from "./tipos";

/**
 * "Alunos devendo" (09/12/2026, escolha do usuário): um quadro por competência, cada um com a
 * própria escala (zoom), do primeiro ao último upload dela. A variação fica escrita no topo,
 * porque as alturas de quadros diferentes não se comparam.
 */
export function QuadrosDevendo({ resumo }: { resumo: Resumo }) {
  const cores = paleta();
  return (
    <Cartao titulo="Alunos devendo" icone="group">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3">
        {resumo.series.map((s, i) => (
          <Quadro key={s.competencia} label={s.label} pontos={s.pontos} corSerie={cores[i % cores.length]} />
        ))}
      </div>
      <p className="text-xs mt-3" style={{ color: "var(--text-muted)" }}>
        Cada quadro tem a própria escala (não começa em zero), para a variação do mês aparecer.
      </p>
    </Cartao>
  );
}

function Quadro({ label, pontos, corSerie }: { label: string; pontos: PontoResumo[]; corSerie: string }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const valores = pontos.map((p) => Number(p.alunos_devendo));
  const primeiro = valores[0] ?? 0;
  const ultimo = valores[valores.length - 1] ?? 0;
  const variacao = primeiro ? ((ultimo - primeiro) / primeiro) * 100 : 0;
  const temVariacao = valores.length > 1;
  const textoVar = `${variacao > 0 ? "+" : variacao < 0 ? "−" : ""}${Math.abs(variacao).toFixed(1).replace(".", ",")}%`;

  useGrafico(
    canvas,
    () => {
      const texto = cor("--grafico-texto");
      const grade = cor("--grafico-grade");
      const lo = Math.min(...valores);
      const hi = Math.max(...valores);
      const folga = Math.max((hi - lo) * 0.35, hi * 0.01, 1);
      return {
        type: "line",
        data: {
          labels: pontos.map((p) => dataCurta(p.data)),
          datasets: [
            {
              label,
              data: valores,
              borderColor: corSerie,
              backgroundColor: corSerie.startsWith("#") ? hexRgba(corSerie, 0.12) : corSerie,
              fill: "start",
              borderWidth: 4,
              pointRadius: 6,
              pointHoverRadius: 8,
              pointBackgroundColor: corSerie,
              pointBorderColor: "#fff",
              pointBorderWidth: 2,
              tension: 0,
            },
          ],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: {
            legend: { display: false },
            tooltip: { callbacks: { label: (ctx) => ` ${fmt(ctx.parsed.y)} alunos` } },
          },
          scales: {
            x: { ticks: { color: texto, font: { size: 11 } }, grid: { display: false } },
            y: {
              min: Math.max(0, Math.floor(lo - folga)),
              max: Math.ceil(hi + folga * 0.4),
              ticks: { color: texto, font: { size: 11 }, maxTicksLimit: 3, callback: (v) => fmt(Math.round(Number(v))) },
              grid: { color: grade },
            },
          },
        },
      };
    },
    [pontos, corSerie],
  );

  return (
    <div className="rounded-lg p-3" role="group" aria-label={label} style={{ background: "var(--bg-elevated)" }}>
      <div className="flex justify-between items-baseline text-xs">
        <span className="flex items-center gap-1.5" style={{ color: "var(--text-secondary)" }}>
          <span className="inline-block w-2.5 h-2.5 rounded-sm" style={{ background: corSerie }} aria-hidden />
          {label}
        </span>
        <span className="font-semibold" style={{ color: variacao < 0 ? "var(--positivo)" : "var(--text-secondary)" }}>
          {temVariacao ? textoVar : "1 upload"}
        </span>
      </div>
      <p className="text-lg font-bold tabular-nums mt-0.5 mb-1">
        {temVariacao ? `${fmt(primeiro)} → ${fmt(ultimo)}` : fmt(ultimo)}
      </p>
      <div className="relative h-28">
        <canvas ref={canvas} aria-label={`Gráfico: alunos devendo, ${label}`} role="img" />
      </div>
    </div>
  );
}
