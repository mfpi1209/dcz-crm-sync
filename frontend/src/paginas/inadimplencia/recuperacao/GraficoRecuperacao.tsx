import { useRef } from "react";
import { Cartao, MensagemCartao } from "../comum";
import { cor, hexRgba, paleta, useGrafico } from "../grafico";
import { type PontoResumo, type Resumo, dataCurta } from "./tipos";

type Campo = "alunos_devendo" | "valor_aberto" | "pct_recuperado_alunos";

/** Mesma ordem de cores dos datasets (paleta() lê o CSS do tema). */
const corDaSerie = (i: number) => {
  const cores = paleta();
  return cores[i % cores.length];
};

/** Linha por competência ao longo das rodadas (eixo X = datas de upload). */
export function GraficoRecuperacao({
  titulo,
  icone,
  resumo,
  campo,
  formatar,
  extra,
}: {
  titulo: string;
  icone: string;
  resumo: Resumo;
  campo: Campo;
  formatar: (v: number) => string;
  /** Linha a mais no tooltip (ex.: média por aluno). */
  extra?: (p: PontoResumo) => string;
}) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const rodadas = resumo.rodadas;
  const temDados = resumo.series.length > 0 && rodadas.length > 0;

  useGrafico(
    canvas,
    () => {
      if (!temDados) return null;
      const texto = cor("--grafico-texto");
      const grade = cor("--grafico-grade");
      const porSerie = resumo.series.map((s) => rodadas.map((r) => s.pontos.find((p) => p.rodada_id === r.id) ?? null));
      return {
        type: "line",
        data: {
          labels: rodadas.map((r) => dataCurta(r.data)),
          datasets: resumo.series.map((s, i) => {
            const c = corDaSerie(i);
            return {
              label: s.label,
              data: porSerie[i].map((p) => (p ? Number(p[campo]) : null)),
              borderColor: c,
              backgroundColor: c.startsWith("#") ? hexRgba(c, 0.08) : c,
              tension: 0.3,
              borderWidth: 2.5,
              pointRadius: 4,
              spanGaps: true,
            };
          }),
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: "index", intersect: false },
          plugins: {
            legend: { display: false },
            tooltip: {
              callbacks: {
                label: (ctx) => ` ${ctx.dataset.label}: ${formatar(ctx.parsed.y)}`,
                afterLabel: (ctx) => {
                  const p = porSerie[ctx.datasetIndex]?.[ctx.dataIndex];
                  return p && extra ? ` ${extra(p)}` : "";
                },
              },
            },
          },
          scales: {
            x: { ticks: { color: texto, font: { size: 11 } }, grid: { color: grade } },
            y: {
              ticks: { color: texto, font: { size: 11 }, callback: (v) => formatar(Number(v)) },
              grid: { color: grade },
              min: 0,
              suggestedMax: campo === "pct_recuperado_alunos" ? 10 : undefined,
            },
          },
        },
      };
    },
    [resumo, campo],
  );

  return (
    <Cartao titulo={titulo} icone={icone}>
      <div className="relative h-72">
        {temDados ? (
          <canvas ref={canvas} aria-label={`Gráfico: ${titulo}`} role="img" />
        ) : (
          <MensagemCartao>Sem rodadas no filtro.</MensagemCartao>
        )}
      </div>
      {temDados && (
        <ul className="flex flex-wrap gap-x-4 gap-y-1 mt-3 text-xs" aria-label={`Legenda: ${titulo}`} style={{ color: "var(--text-secondary)" }}>
          {resumo.series.map((s, i) => (
            <li key={s.competencia} className="flex items-center gap-1.5">
              <span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: corDaSerie(i) }} aria-hidden />
              {s.label}
            </li>
          ))}
        </ul>
      )}
    </Cartao>
  );
}
