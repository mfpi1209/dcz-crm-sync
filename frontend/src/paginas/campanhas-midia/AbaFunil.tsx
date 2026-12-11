import { useQuery } from "@tanstack/react-query";
import { Fragment, useMemo, useState } from "react";
import { api } from "../../api";
import { fmtData, fmtNum, fmtPct, infoOrigem } from "./calculo";
import type { Atribuicao, Funil, Semana } from "./tipos";
import { BarraRanking, Cartao, corTexto2, Erro, EsqueletoAba, type Intervalo, Kpi, qsIntervalo, SEM_INTERVALO, SeletorIntervalo } from "./ui";

const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;
const domingo = (iso: string) => { const d = new Date(`${iso}T12:00:00Z`); d.setUTCDate(d.getUTCDate() + 6); return d.toISOString().slice(0, 10); };

interface BarraSemana { rotulo: string; ate: string; taxa: number | null; leads: number; matriculas: number; provisoria: boolean }

/** Semanas em linhas: a barra é o total de leads (mesma escala para todas) e o trecho verde, os que já se matricularam. Mouseover destaca a linha. */
function SemanasLinhas({ semanas }: { semanas: BarraSemana[] }) {
  const [foco, setFoco] = useState<number | null>(null);
  const maxLeads = Math.max(...semanas.map((s) => s.leads), 1);
  if (!semanas.length) return <p className="text-sm" style={corTexto2}>Nenhuma semana no período.</p>;
  return (
    <div className="flex flex-col gap-1" data-testid="semanas-linhas" onMouseLeave={() => setFoco(null)}>
      <div className="grid grid-cols-[7.5rem_1fr_4.5rem] gap-3 px-2 text-xs font-medium" style={corTexto2}>
        <span>Semana</span><span>Leads que entraram na semana · em verde, os que já se matricularam</span><span className="text-right">Conversão</span>
      </div>
      {semanas.map((s, i) => {
        const ativo = foco === i;
        const apagado = foco != null && !ativo;
        const alfa = s.provisoria ? 0.45 : 1;
        return (
          <div key={s.rotulo} data-testid="semana-linha" onMouseEnter={() => setFoco(i)} onFocus={() => setFoco(i)} tabIndex={0}
            className="relative grid grid-cols-[7.5rem_1fr_4.5rem] items-center gap-3 text-sm rounded-md px-2 py-2 transition-opacity outline-none"
            style={{ background: ativo ? "var(--surface-variant)" : undefined, opacity: apagado ? 0.55 : 1 }}
            aria-label={`Semana de ${s.rotulo} a ${s.ate}: ${s.leads} leads na semana, ${s.matriculas} matrículas, conversão ${fmtPct(s.taxa)}`}>
            <span className="tabular-nums whitespace-nowrap" style={s.provisoria ? corTexto2 : undefined}>{s.rotulo} a {s.ate}</span>
            <div className="flex items-center gap-3 min-w-0">
              <div className="h-5 rounded-md overflow-hidden flex" style={{ width: `${(s.leads / maxLeads) * 100}%`, minWidth: s.leads ? 6 : 0, background: "var(--grafico-novos)", opacity: alfa }}
                data-testid="semana-barra">
                <div className="h-full" style={{ width: `${s.leads ? (s.matriculas / s.leads) * 100 : 0}%`, minWidth: s.matriculas ? 3 : 0, background: "var(--positivo)", borderRight: s.matriculas ? "2px solid var(--bg-card)" : undefined }}
                  data-testid="semana-barra-matriculas" />
              </div>
              <span className="text-xs tabular-nums whitespace-nowrap" style={corTexto2}><b style={{ color: "var(--text-primary)" }}>{fmtNum(s.leads)}</b> leads na semana · {fmtNum(s.matriculas)} matrículas</span>
            </div>
            <span className="text-right font-semibold tabular-nums">{fmtPct(s.taxa)}</span>
            {ativo && (
              <div role="tooltip" data-testid="semana-dica" className="absolute z-10 right-24 top-1/2 -translate-y-1/2 rounded-lg px-3 py-2 text-xs shadow-lg pointer-events-none"
                style={{ background: "var(--bg-card)", border: "1px solid var(--border)", color: "var(--text-primary)" }}>
                <div className="font-semibold mb-0.5">Semana de {s.rotulo} a {s.ate}{s.provisoria ? " · provisório" : ""}</div>
                <div>{fmtNum(s.leads)} leads entraram nesta semana</div>
                <div>{fmtNum(s.matriculas)} deles já se matricularam</div>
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

function QuadroAtribuicao({ a, leads, detalhe = {} }: { a: Atribuicao; leads: Record<string, number>; detalhe?: Record<string, Funil["outras_detalhe"]> }) {
  const outras = detalhe.outras;
  const [abertos, setAbertos] = useState<Set<string>>(new Set());
  const alternar = (o: string) => setAbertos((v) => { const n = new Set(v); if (n.has(o)) n.delete(o); else n.add(o); return n; });
  const max = Math.max(...a.por_origem.map((o) => o.matriculas), 1);
  const totalLeads = Object.values(leads).reduce((x, y) => x + y, 0);
  const faixas: [keyof Atribuicao["canais"], string][] = [["1", "1 canal"], ["2", "2 canais"], ["3+", "3 ou mais"], ["sem_origem", "Sem origem registrada"]];
  return (
    <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
      <Cartao titulo="Matrículas por canal" icone="ads_click" className="lg:col-span-3">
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
                <Fragment key={o.origem}>
                <tr data-testid="atrib-linha" className="border-t" style={{ borderColor: "var(--border)" }}>
                  <td className="py-2">
                    {(detalhe[o.origem]?.length ?? 0) > 0 ? (
                      <button type="button" className="flex items-center gap-2 text-left" onClick={() => alternar(o.origem)}
                        aria-expanded={abertos.has(o.origem)} data-testid={`atrib-abrir-${o.origem}`}
                        title={abertos.has(o.origem) ? "Fechar" : o.origem === "google" ? "Ver por site" : o.origem === "organico" ? "Ver por onde entrou" : "Ver a fonte de cada lead"}>
                        <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${info.cor})` }} />
                        <span className="underline decoration-dotted underline-offset-4">{info.rotulo}</span>
                        <span className="text-xs transition-transform" style={{ ...corTexto2, display: "inline-block", transform: abertos.has(o.origem) ? "rotate(90deg)" : "none" }}>▸</span>
                      </button>
                    ) : (
                      <span className="flex items-center gap-2"><span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${info.cor})` }} />{info.rotulo}</span>
                    )}
                  </td>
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
                {abertos.has(o.origem) && (detalhe[o.origem] ?? []).map((x) => (
                  <tr key={`${x.fonte}|${x.site ?? ""}`} data-testid={`atrib-${o.origem}`} className="text-xs" style={corTexto2}>
                    <td className="py-1 pl-5 truncate max-w-[16rem]" title={x.site ? `${x.fonte} · ${x.site}` : x.fonte}>
                      ↳ <span style={{ color: "var(--text-primary)" }}>{x.fonte}</span>{x.site ? <> · {x.site}</> : null}
                    </td>
                    <td className="text-right tabular-nums">{fmtNum(x.leads)}</td>
                    <td className="text-right tabular-nums">{fmtNum(x.matriculas)}</td>
                    <td className="text-right tabular-nums">{fmtPct(x.leads ? x.matriculas / x.leads : null)}</td>
                    <td colSpan={2} />
                  </tr>
                ))}
                </Fragment>
              );
            })}
            {!a.por_origem.length && <tr><td colSpan={6} className="py-3 text-xs" style={corTexto2}>Nenhuma matrícula no período.</td></tr>}
          </tbody>
        </table>
        <p className="text-xs" style={corTexto2}>
          {((outras?.length ?? 0) > 0 || (detalhe.google?.length ?? 0) > 0 || (detalhe.organico?.length ?? 0) > 0) && <>Clique em Google Ads para ver por site; em Orgânico, por onde a pessoa entrou (indicação de consultor, site do formulário, WhatsApp do site, página ou origem no CRM); em Outras, a fonte real do rastro e o site. As sub-linhas trazem as matrículas desses leads. </>}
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
    ...d.semanas.maduras.map((s) => ({ rotulo: ddmm(s.semana), ate: ddmm(domingo(s.semana)), taxa: s.taxa, leads: s.leads, matriculas: s.matriculas, provisoria: false })),
    ...d.semanas.maturando.map((s) => ({ rotulo: ddmm(s.semana), ate: ddmm(domingo(s.semana)), taxa: s.taxa, leads: s.leads, matriculas: s.matriculas, provisoria: true })),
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

      {d.atribuicao && <QuadroAtribuicao a={d.atribuicao} leads={d.leads_por_origem ?? {}} detalhe={{ outras: d.outras_detalhe, google: d.google_detalhe, organico: d.organico_detalhe }} />}

      <Cartao titulo="Por que perdemos leads" icone="trending_down">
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

      <Cartao titulo="Leads por semana × matrículas" icone="bar_chart">
        <p className="text-xs -mt-2" style={corTexto2} data-testid="semanas-explica">
          Cada barra é UMA semana (segunda a domingo): o tamanho é quantos leads entraram naquela semana, e o trecho verde, quantos desses leads já se matricularam. À direita, a conversão da semana.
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
