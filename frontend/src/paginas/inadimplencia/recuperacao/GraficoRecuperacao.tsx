import { useRef } from "react";
import { Cartao, MensagemCartao } from "../comum";
import { cor, hexRgba, paleta, useGrafico } from "../grafico";
import { type PontoResumo, type Resumo, dataCurta } from "./tipos";

type Campo = "alunos_devendo" | "valor_aberto" | "pct_recuperado_alunos";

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
      const cores = paleta();
      const texto = cor("--grafico-texto");
      const grade = cor("--grafico-grade");
      const porSerie = resumo.series.map((s) => rodadas.map((r) => s.pontos.find((p) => p.rodada_id === r.id) ?? null));
      return {
        type: "line",
        data: {
          labels: rodadas.map((r) => dataCurta(r.data)),
          datasets: resumo.series.map((s, i) => {
            const c = cores[i % cores.length];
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
            legend: { display: true, labels: { color: texto, boxWidth: 12 } },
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
            y: { ticks: { color: texto, font: { size: 11 }, callback: (v) => formatar(Number(v)) }, grid: { color: grade } },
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
    </Cartao>
  );
}
