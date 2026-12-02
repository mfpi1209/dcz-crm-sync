import { GraficoLinha } from "../dashboard/Grafico";

/** Um gráfico de linha da Rematrícula (mensal ou diário), com carregando, erro e vazio. */
export function EvolucaoRemat({
  titulo,
  icone,
  rotulos,
  dados,
  serie,
  erro,
  carregando,
  aoClicar,
}: {
  titulo: string;
  icone: string;
  rotulos: string[];
  dados: number[] | undefined;
  serie: string;
  erro: string | null;
  carregando: boolean;
  aoClicar?: (i: number) => void;
}) {
  return (
    <div
      className="rounded-xl p-3 h-[280px] relative"
      style={{ background: "var(--bg-elevated)", border: "1px solid var(--border-subtle)", opacity: carregando && dados ? 0.6 : 1 }}
      aria-label={titulo}
      data-icone={icone}
    >
      {erro ? (
        <p role="alert" className="h-full flex items-center justify-center text-sm text-center" style={{ color: "var(--negativo)" }}>
          Não foi possível carregar: {erro}
        </p>
      ) : !dados ? (
        <p className="h-full flex items-center justify-center text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</p>
      ) : !rotulos.length ? (
        <p className="h-full flex items-center justify-center text-sm" style={{ color: "var(--text-muted)" }}>Sem rematrículas no período.</p>
      ) : (
        <GraficoLinha rotulos={rotulos} series={[{ rotulo: serie, dados, cor: "--grafico-rematricula" }]} descricao={`Gráfico: ${titulo}`} aoClicar={aoClicar} maxRotulos={18} />
      )}
    </div>
  );
}
