import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { fmtData, fmtNum, fmtPct, infoOrigem } from "./calculo";
import type { Atribuicao, Funil, Semana } from "./tipos";
import { BarraRanking, Cartao, corTexto2, Erro, EsqueletoAba, Icone, type Intervalo, Kpi, qsIntervalo, SEM_INTERVALO, SeletorIntervalo } from "./ui";

const ROTULO_ETAPA: Record<string, string> = {
  criado: "Lead criado", primeiro_contato: "Primeiro contato", atendimento: "Em atendimento", matricula: "Matrícula",
};
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;

interface BarraSemana { rotulo: string; taxa: number | null; leads: number; matriculas: number; provisoria: boolean }

/** Semanas em linhas: a barra é o total de leads (mesma escala para todas) e o trecho verde, os que já se matricularam. Mouseover destaca a linha. */
function SemanasLinhas({ semanas }: { semanas: BarraSemana[] }) {
  const [foco, setFoco] = useState<number | null>(null);
  const maxLeads = Math.max(...semanas.map((s) => s.leads), 1);
  if (!semanas.length) return <p className="text-sm" style={corTexto2}>Nenhuma semana no período.</p>;
  return (
    <div className="flex flex-col gap-1" data-testid="semanas-linhas" onMouseLeave={() => setFoco(null)}>
      {semanas.map((s, i) => {
        const ativo = foco === i;
        const apagado = foco != null && !ativo;
        const alfa = s.provisoria ? 0.45 : 1;
        return (
          <div key={s.rotulo} data-testid="semana-linha" onMouseEnter={() => setFoco(i)} onFocus={() => setFoco(i)} tabIndex={0}
            className="relative grid grid-cols-[4.5rem_1fr_4.5rem] items-center gap-3 text-sm rounded-md px-2 py-2 transition-opacity outline-none"
            style={{ background: ativo ? "var(--surface-variant)" : undefined, opacity: apagado ? 0.55 : 1 }}
            aria-label={`Semana de ${s.rotulo}: ${s.leads} leads, ${s.matriculas} matrículas, conversão ${fmtPct(s.taxa)}`}>
            <span className="tabular-nums" style={s.provisoria ? corTexto2 : undefined}>{s.rotulo}</span>
            <div className="flex items-center gap-3 min-w-0">
              <div className="h-5 rounded-md overflow-hidden flex" style={{ width: `${(s.leads / maxLeads) * 100}%`, minWidth: s.leads ? 6 : 0, background: "var(--grafico-novos)", opacity: alfa }}
                data-testid="semana-barra">
                <div className="h-full" style={{ width: `${s.leads ? (s.matriculas / s.leads) * 100 : 0}%`, minWidth: s.matriculas ? 3 : 0, background: "var(--positivo)", borderRight: s.matriculas ? "2px solid var(--bg-card)" : undefined }}
                  data-testid="semana-barra-matriculas" />
              </div>
              <span className="text-xs tabular-nums whitespace-nowrap" style={corTexto2}>{fmtNum(s.leads)} leads · <b style={{ color: "var(--text-primary)" }}>{fmtNum(s.matriculas)}</b> matrículas</span>
            </div>
            <span className="text-right font-semibold tabular-nums">{fmtPct(s.taxa)}</span>
            {ativo && (
              <div role="tooltip" data-testid="semana-dica" className="absolute z-10 right-24 top-1/2 -translate-y-1/2 rounded-lg px-3 py-2 text-xs shadow-lg pointer-events-none"
                style={{ background: "var(--bg-card)", border: "1px solid var(--border)", color: "var(--text-primary)" }}>
                <div className="font-semibold mb-0.5">Semana de {s.rotulo}{s.provisoria ? " · provisório" : ""}</div>
                <div>{fmtNum(s.leads)} leads · {fmtNum(s.matriculas)} matrículas</div>
                <div>Conversão {fmtPct(s.taxa)}</div>
              </div>
            )}
          </div>
        );
      })}
      <div className="flex flex-wrap gap-4 text-xs pt-2" style={corTexto2}>
        <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-2 rounded-sm" style={{ background: "var(--grafico-novos)" }} />Leads que não se matricularam</span>
        <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-2 rounded-sm" style={{ background: "var(--positivo)" }} />Matrículas (parte dos leads)</span>
        <span>Barras claras: semana maturando (fechou há menos de 10 dias)</span>
        <span>O comprimento da barra é o total de leads da semana; o verde é a fatia que virou matrícula.</span>
      </div>
    </div>
  );
}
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

function QuadroAtribuicao({ a, leads }: { a: Atribuicao; leads: Record<string, number> }) {
  const max = Math.max(...a.por_origem.map((o) => o.matriculas), 1);
  const totalLeads = Object.values(leads).reduce((x, y) => x + y, 0);
  const faixas: [keyof Atribuicao["canais"], string][] = [["1", "1 canal"], ["2", "2 canais"], ["3+", "3 ou mais"], ["sem_origem", "Sem origem registrada"]];
  return (
    <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
      <Cartao titulo="Matrículas por canal que converteu" icone="ads_click" className="lg:col-span-3">
        <p className="text-xs -mt-2" style={corTexto2}>
          Canal que converteu = último canal por onde a pessoa entrou antes de se matricular. {fmtNum(a.total)} matrículas de {fmtNum(totalLeads)} leads gerados no período.
          Leads gerados contam pela origem do lead; a conversão é matrículas ÷ leads da mesma origem.
        </p>
        <table className="w-full text-sm">
          <thead>
            <tr className="text-xs" style={corTexto2}>
              <th className="text-left font-medium py-1">Origem</th>
              <th className="text-right font-medium" title="Leads criados no período com esta origem (a origem do lead)">Leads gerados</th>
              <th className="text-right font-medium">Matrículas</th>
              <th className="text-right font-medium" title="Matrículas ÷ leads gerados da mesma origem">Conversão</th>
              <th className="text-left font-medium pl-4 w-[38%]">% das matrículas</th>
              <th className="text-right font-medium" title="Quantas matrículas teriam ido para este canal se valesse a primeira entrada">Pelo 1º toque</th>
            </tr>
          </thead>
          <tbody>
            {a.por_origem.map((o) => {
              const info = infoOrigem(o.origem);
              return (
                <tr key={o.origem} data-testid="atrib-linha" className="border-t" style={{ borderColor: "var(--border)" }}>
                  <td className="py-2"><span className="flex items-center gap-2"><span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${info.cor})` }} />{info.rotulo}</span></td>
                  <td className="text-right tabular-nums" data-testid="atrib-leads">{leads[o.origem] == null ? "—" : fmtNum(leads[o.origem])}</td>
                  <td className="text-right font-semibold tabular-nums">{fmtNum(o.matriculas)}</td>
                  <td className="text-right tabular-nums" style={corTexto2}>{fmtPct(leads[o.origem] ? o.matriculas / leads[o.origem] : null)}</td>
                  <td className="pl-4">
                    <div className="flex items-center gap-2">
                      <div className="flex-1 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                        <div className="h-full rounded-full" style={{ width: `${(o.matriculas / max) * 100}%`, background: `var(${info.cor})` }} />
                      </div>
                      <span className="tabular-nums w-14 text-right">{fmtPct(o.participacao)}</span>
                    </div>
                  </td>
                  <td className="text-right tabular-nums" style={corTexto2} data-testid="atrib-primeiro">{fmtNum(o.primeiro_toque)}</td>
                </tr>
              );
            })}
            {!a.por_origem.length && <tr><td colSpan={6} className="py-3 text-xs" style={corTexto2}>Nenhuma matrícula no período.</td></tr>}
          </tbody>
        </table>
        <p className="text-xs" style={corTexto2}>
          Cada nova entrada da pessoa (negócio novo no CRM) conta desde 01/10/2026. Uma nova entrada no mesmo negócio passou a ser registrada em 10/12/2026.
        </p>
      </Cartao>
      <Cartao titulo="Por quantos canais a pessoa passou" icone="alt_route" className="lg:col-span-2">
        <div className="flex flex-col gap-3">
          {faixas.map(([k, rotulo]) => (
            <div key={k} className="flex flex-col gap-1">
              <div className="flex justify-between text-sm"><span>{rotulo}</span><span className="font-semibold tabular-nums" data-testid={`atrib-canais-${k}`}>{fmtNum(a.canais[k])}</span></div>
              <div className="h-1.5 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                <div className="h-full rounded-full" style={{ width: `${a.total ? (a.canais[k] / a.total) * 100 : 0}%`, background: k === "sem_origem" ? "var(--canal-pendente)" : "var(--grafico-novos)" }} />
              </div>
            </div>
          ))}
        </div>
        {a.caminhos.length > 0 && (
          <div className="flex flex-col gap-2">
            <h4 className="text-xs font-semibold" style={corTexto2}>Caminhos mais comuns até a matrícula</h4>
            {a.caminhos.map((c) => (
              <div key={c.caminho.join(">")} data-testid="atrib-caminho" className="flex justify-between gap-3 text-sm">
                <span className="truncate" title={c.caminho.map((o) => infoOrigem(o).rotulo).join(" → ")}>{c.caminho.map((o) => infoOrigem(o).rotulo).join(" → ")}</span>
                <span className="font-semibold tabular-nums shrink-0">{fmtNum(c.matriculas)}</span>
              </div>
            ))}
          </div>
        )}
      </Cartao>
    </div>
  );
}

export function AbaFunil() {
  const [datas, setDatas] = useState<Intervalo>(SEM_INTERVALO);
  const q = useQuery({ queryKey: ["camp-midia", "funil", datas.ini, datas.fim], queryFn: () => api<Funil>(`/api/campanhas-midia/funil${qsIntervalo(datas)}`) });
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

  const seletor = (
    <div className="flex flex-wrap items-center justify-between gap-3">
      <SeletorIntervalo valor={datas} aoMudar={setDatas} rotuloPadrao="últimas 12 semanas" />
      {d && <span className="text-xs" style={corTexto2} data-testid="funil-periodo">Leads que entraram de {fmtData(d.desde ?? "")}{d.ate ? ` a ${fmtData(d.ate)}` : " até hoje"}, com as matrículas até hoje</span>}
    </div>
  );
  if (q.isError) return <div className="flex flex-col gap-4">{seletor}<Erro e={q.error} /></div>;
  if (!d) return <div className="flex flex-col gap-4">{seletor}<EsqueletoAba /></div>;

  const por = Object.fromEntries(d.etapas.map((e) => [e.etapa, e]));
  const leads = por.criado?.total ?? 0;
  const matriculas = por.matricula?.total ?? 0;
  const mediana = d.mediana_dias_entre_etapas.criado_para_matricula;
  const totalMotivos = motivos.reduce((a, m) => a + m.total, 0);

  return (
    <div className="flex flex-col gap-4">
      {seletor}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo="Leads" icone="group" destaque="var(--grafico-novos)" valor={fmtNum(leads)} testid="funil-leads" sub="no período escolhido · com perdidos" />
        <Kpi rotulo="Matrículas" icone="how_to_reg" destaque="var(--positivo)" valor={fmtNum(matriculas)} testid="funil-matriculas" sub="RGMs distintos" />
        <Kpi rotulo="Conversão" icone="percent" valor={fmtPct(leads ? matriculas / leads : null)} testid="funil-taxa" sub="lead → matrícula" />
        <Kpi rotulo="Tempo até a matrícula" icone="schedule" valor={mediana == null ? "—" : `${fmtNum(mediana, mediana % 1 ? 1 : 0)} ${mediana === 1 ? "dia" : "dias"}`} testid="funil-mediana" sub="mediana" />
      </div>

      {d.atribuicao && <QuadroAtribuicao a={d.atribuicao} leads={d.leads_por_origem ?? {}} />}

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

      <Cartao titulo="Leads × matrículas de cada semana" icone="bar_chart">
        <p className="text-xs -mt-2" style={corTexto2} data-testid="semanas-explica">
          Uma linha por semana de entrada do lead (a data é a segunda-feira). A barra inteira são os leads que entraram; o trecho verde, quantos deles já se matricularam; à direita, a conversão.
          Passe o mouse para ver os números. Linhas claras são semanas recentes: ainda tem lead se decidindo, então a matrícula vai subir.
        </p>
        <SemanasLinhas semanas={barras} />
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
