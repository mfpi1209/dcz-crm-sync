import { BarController, BarElement, CategoryScale, Chart, LinearScale, Tooltip } from "chart.js";
import { useEffect, useRef, useState } from "react";

Chart.register(BarController, BarElement, CategoryScale, LinearScale, Tooltip);

export interface ItemBarra {
  nome: string;
  n: number;
}

const LIMITE = 6;

function lerCor(nome: string): string {
  return getComputedStyle(document.documentElement).getPropertyValue(nome).trim() || "#64748b";
}

/** Muda quando o tema troca (classe no <html>), para redesenhar com as cores novas. */
function useTema(): string {
  const [tema, setTema] = useState(() => document.documentElement.className);
  useEffect(() => {
    const obs = new MutationObserver(() => setTema(document.documentElement.className));
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
    return () => obs.disconnect();
  }, []);
  return tema;
}

/**
 * Barras horizontais (Chart.js) com os maiores itens. O canvas tem nome falado (`aria-label`)
 * e os mesmos dados ficam numa tabela, aberta por "Ver como tabela".
 */
export function GraficoBarras({ titulo, itens, cor }: { titulo: string; itens: ItemBarra[] | undefined; cor: string }) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  const dados = (itens ?? []).slice(0, LIMITE);
  const descricao = dados.length
    ? `${titulo}: ${dados.map((i) => `${i.nome} ${i.n.toLocaleString("pt-BR")}`).join(", ")}`
    : `${titulo}: nenhum item`;

  useEffect(() => {
    if (!tela.current || !dados.length) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-muted");
    const barra = lerCor(cor);
    const grafico = new Chart(tela.current, {
      type: "bar",
      data: {
        labels: dados.map((i) => i.nome),
        datasets: [{ label: titulo, data: dados.map((i) => i.n), backgroundColor: barra, borderRadius: 4, maxBarThickness: 22 }],
      },
      options: {
        indexAxis: "y",
        responsive: true,
        maintainAspectRatio: false,
        animation: { duration: 300 },
        plugins: {
          legend: { display: false },
          tooltip: { callbacks: { label: (c) => `${(c.parsed.x ?? 0).toLocaleString("pt-BR")}` } },
        },
        scales: {
          x: { beginAtZero: true, grid: { color: grade }, ticks: { color: texto, font: { size: 10 }, precision: 0 } },
          y: { grid: { display: false }, ticks: { color: texto, font: { size: 11 } } },
        },
      },
    });
    return () => grafico.destroy();
    // `dados` é derivado de `itens`; refaz só quando os itens, a cor ou o tema mudam.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [itens, titulo, cor, tema]);

  return (
    <section className="cartao p-5 flex flex-col gap-3" aria-label={titulo}>
      <h3 className="text-sm font-bold" style={{ color: "var(--text-primary)" }}>
        {titulo}
      </h3>
      {dados.length ? (
        <>
          <div style={{ height: 40 + dados.length * 30 }}>
            <canvas ref={tela} role="img" aria-label={descricao} />
          </div>
          <details>
            <summary className="text-xs cursor-pointer" style={{ color: "var(--text-muted)" }}>
              Ver como tabela
            </summary>
            <table className="tabela-cartao mt-2">
              <caption className="sr-only">{titulo}</caption>
              <thead>
                <tr>
                  <th scope="col" className="text-left">Item</th>
                  <th scope="col" className="text-right">Quantidade</th>
                </tr>
              </thead>
              <tbody>
                {dados.map((i) => (
                  <tr key={i.nome}>
                    <td>{i.nome}</td>
                    <td className="text-right tabular-nums">{i.n.toLocaleString("pt-BR")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </details>
        </>
      ) : (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Nenhum item.
        </p>
      )}
    </section>
  );
}
