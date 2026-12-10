import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import { api } from "../../api";
import { fmtNum, fmtPct, infoOrigem } from "./calculo";
import { BarrasSemanas, type BarraSemana } from "./Graficos";
import type { Funil, Semana } from "./tipos";
import { BarraRanking, Cartao, corTexto2, Erro, EsqueletoAba, Icone, Kpi } from "./ui";

const ROTULO_ETAPA: Record<string, string> = {
  criado: "Lead criado", primeiro_contato: "Primeiro contato", atendimento: "Em atendimento", matricula: "Matrícula",
};
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;

function TabelaSemanas({ itens, testid }: { itens: Semana[]; testid: string }) {
  return (
    <table className="w-full text-sm" data-testid={testid}>
      <thead>
        <tr className="text-xs" style={corTexto2}>
          <th className="text-left font-medium py-1">Semana de entrada</th><th className="text-right font-medium">Leads</th>
          <th className="text-right font-medium">Matrículas</th><th className="text-right font-medium">Conversão</th>
        </tr>
      </thead>
      <tbody>
        {itens.map((s) => (
          <tr key={s.semana} className="border-t" style={{ borderColor: "var(--border)" }}>
            <td className="py-1.5">{s.semana}</td><td className="text-right tabular-nums">{fmtNum(s.leads)}</td>
            <td className="text-right tabular-nums">{fmtNum(s.matriculas)}</td><td className="text-right tabular-nums">{fmtPct(s.taxa)}</td>
          </tr>
        ))}
        {!itens.length && <tr><td colSpan={4} className="py-2 text-xs" style={corTexto2}>Nenhuma semana.</td></tr>}
      </tbody>
    </table>
  );
}

export function AbaFunil() {
  const q = useQuery({ queryKey: ["camp-midia", "funil"], queryFn: () => api<Funil>("/api/campanhas-midia/funil") });
  const d = q.data;
  const motivos = useMemo(() => {
    const soma = new Map<string, number>();
    for (const m of d?.motivos_perda ?? []) soma.set(m.motivo, (soma.get(m.motivo) ?? 0) + m.total);
    return [...soma.entries()].map(([motivo, total]) => ({ motivo, total })).sort((a, b) => b.total - a.total);
  }, [d]);
  const barras = useMemo<BarraSemana[]>(() => (d ? [
    ...d.semanas.maduras.map((s) => ({ rotulo: ddmm(s.semana), taxa: s.taxa, leads: s.leads, matriculas: s.matriculas, provisoria: false })),
    ...d.semanas.maturando.map((s) => ({ rotulo: ddmm(s.semana), taxa: s.taxa, leads: s.leads, matriculas: s.matriculas, provisoria: true })),
  ] : []), [d]);

  if (q.isError) return <Erro e={q.error} />;
  if (!d) return <EsqueletoAba />;

  const por = Object.fromEntries(d.etapas.map((e) => [e.etapa, e]));
  const leads = por.criado?.total ?? 0;
  const matriculas = por.matricula?.total ?? 0;
  const mediana = d.mediana_dias_entre_etapas.criado_para_matricula;
  const totalMotivos = motivos.reduce((a, m) => a + m.total, 0);

  return (
    <div className="flex flex-col gap-4">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo="Leads" icone="group" destaque="var(--grafico-novos)" valor={fmtNum(leads)} testid="funil-leads" sub="últimas 12 semanas, perdidos inclusive" />
        <Kpi rotulo="Matrículas" icone="how_to_reg" destaque="var(--positivo)" valor={fmtNum(matriculas)} testid="funil-matriculas" sub="RGMs distintos" />
        <Kpi rotulo="Conversão" icone="percent" valor={fmtPct(leads ? matriculas / leads : null)} testid="funil-taxa" sub="lead → matrícula" />
        <Kpi rotulo="Tempo até a matrícula" icone="schedule" valor={mediana == null ? "—" : `${fmtNum(mediana, mediana % 1 ? 1 : 0)} dias`} testid="funil-mediana" sub="mediana" />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <Cartao titulo="Funil" icone="filter_alt" className="lg:col-span-3">
          <div className="flex flex-col gap-2">
            {d.etapas.map((e) => {
              const largura = leads ? Math.max((e.total / leads) * 100, e.total ? 3 : 0) : 0;
              return (
                <div key={e.etapa} data-testid={`etapa-${e.etapa}`} className="grid grid-cols-[9rem_1fr_5rem] items-center gap-3 text-sm">
                  <span className="truncate">{ROTULO_ETAPA[e.etapa] ?? e.etapa}</span>
                  {e.disponivel ? (
                    <div className="h-8 rounded-md flex items-center px-2 text-xs font-semibold text-white tabular-nums" style={{ width: `${largura}%`, minWidth: 40, background: e.etapa === "matricula" ? "var(--positivo)" : "var(--grafico-novos)" }}>
                      {fmtNum(e.total)}
                    </div>
                  ) : (
                    <div className="h-8 rounded-md border border-dashed flex items-center gap-1.5 px-2 text-xs" style={{ borderColor: "var(--border)", ...corTexto2 }} title="O CRM não entrega a data desta etapa">
                      <Icone nome="block" tamanho={14} /><span>Indisponível</span>
                    </div>
                  )}
                  <span className="text-right text-xs tabular-nums" style={corTexto2}>
                    {e.disponivel && e.taxa_desde_anterior != null ? <>↓ {fmtPct(e.taxa_desde_anterior)}</> : ""}
                  </span>
                </div>
              );
            })}
            <p className="text-xs pt-1" style={corTexto2}>Primeiro contato e atendimento aparecem quando o CRM passar a entregar essas datas. A taxa da matrícula é sobre a última etapa disponível.</p>
          </div>
        </Cartao>
        <Cartao titulo="Por que perdemos leads" icone="trending_down" className="lg:col-span-2">
          {!motivos.length ? <p className="text-sm" style={corTexto2}>Nenhum lead perdido no período.</p> : (
            <div className="flex flex-col gap-3">
              {motivos.slice(0, 8).map((m) => (
                <BarraRanking key={m.motivo} testid="motivo-linha" rotulo={m.motivo} valor={m.total} max={motivos[0].total} cor="--negativo"
                  extra={<span className="text-xs tabular-nums" style={corTexto2}>{fmtNum(totalMotivos ? (m.total / totalMotivos) * 100 : 0, 0)}%</span>} />
              ))}
              <details className="text-xs">
                <summary className="cursor-pointer" style={corTexto2}>Ver por etapa e origem</summary>
                <table className="w-full mt-2">
                  <tbody>
                    {d.motivos_perda.map((m, i) => (
                      <tr key={i} className="border-t" style={{ borderColor: "var(--border)" }}>
                        <td className="py-1">{m.motivo}</td><td>{m.etapa}</td><td>{infoOrigem(m.origem).rotulo}</td><td className="text-right tabular-nums">{fmtNum(m.total)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </details>
            </div>
          )}
        </Cartao>
      </div>

      <Cartao titulo="Conversão por semana de entrada do lead" icone="bar_chart">
        <div className="flex flex-wrap gap-4 text-xs" style={corTexto2}>
          <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-3 rounded-sm" style={{ background: "var(--grafico-novos)" }} />Semana madura</span>
          <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-3 rounded-sm border" style={{ borderColor: "var(--grafico-novos)", background: "color-mix(in srgb, var(--grafico-novos) 28%, transparent)" }} />Maturando: resultado provisório (fechou há menos de 10 dias)</span>
        </div>
        <div className="h-64"><BarrasSemanas semanas={barras} cor="--grafico-novos" descricao="Conversão de lead em matrícula por semana de entrada" /></div>
        <details className="text-sm">
          <summary className="cursor-pointer text-xs" style={corTexto2}>Tabela detalhada por semana</summary>
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mt-3">
            <div><h4 className="text-xs font-semibold mb-1">Semanas maduras</h4><TabelaSemanas itens={d.semanas.maduras} testid="semanas-maduras" /></div>
            <div><h4 className="text-xs font-semibold mb-1">Ainda maturando</h4><TabelaSemanas itens={d.semanas.maturando} testid="semanas-maturando" /></div>
          </div>
        </details>
      </Cartao>
    </div>
  );
}
