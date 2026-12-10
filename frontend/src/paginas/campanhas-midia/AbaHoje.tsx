import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { fmtNum, infoOrigem, ORIGENS_POR_DIA, origensHoje, rankingCursos, resumoHoje } from "./calculo";
import { BarrasEmpilhadas, LinhaAcumulada, Rosca, type PilhaDia, type SerieLinha } from "./Graficos";
import type { Hoje } from "./tipos";
import { BarraRanking, Cartao, corTexto2, Erro, EsqueletoAba, Indisponivel, Kpi, Variacao } from "./ui";

const decimal = (n: number) => n.toLocaleString("pt-BR", { maximumFractionDigits: 1 });
const sinal = (n: number) => `${n > 0 ? "+" : ""}${decimal(n)}`;
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;
const hhmm = (t: number) => new Date(t).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" });

export function AbaHoje() {
  const q = useQuery({ queryKey: ["camp-midia", "hoje"], queryFn: () => api<Hoje>("/api/campanhas-midia/hoje"), refetchInterval: 15 * 60_000 });
  const [todosCursos, setTodosCursos] = useState(false);
  const d = q.data;

  const resumo = useMemo(() => (d ? resumoHoje(d.por_hora) : null), [d]);
  const origens = useMemo(() => (d ? origensHoje(d.por_origem) : []), [d]);
  const cursos = useMemo(() => (d ? rankingCursos(d.por_curso) : []), [d]);
  const series = useMemo<SerieLinha[]>(() => (d ? [
    { rotulo: "Hoje", dados: d.por_hora.hoje ?? [], cor: "--grafico-novos", destaque: true },
    { rotulo: "Ontem", dados: d.por_hora.ontem ?? [], cor: "--grafico-texto" },
    { rotulo: "Há 7 dias", dados: d.por_hora["semana_-1"] ?? [], cor: "--grafico-texto-fraco", tracejada: true },
  ] : []), [d]);
  const rotulos = useMemo(() => series[0]?.dados.map((_, h) => `${h}h`) ?? [], [series]);
  const valoresRosca = useMemo(() => origens.map((o) => o.hoje), [origens]);
  const rotulosRosca = useMemo(() => origens.map((o) => o.rotulo), [origens]);
  const coresRosca = useMemo(() => origens.map((o) => o.cor), [origens]);
  const pilhasDia = useMemo<PilhaDia[]>(() => (d?.por_dia ?? []).map((x) => ({ rotulo: ddmm(x.dia), valores: x.por_origem })), [d]);
  const origensDia = useMemo(() => {
    const presentes = new Set((d?.por_dia ?? []).flatMap((x) => Object.keys(x.por_origem).filter((k) => x.por_origem[k] > 0)));
    const fixas = ORIGENS_POR_DIA.filter((k) => presentes.has(k));
    const extras = [...presentes].filter((k) => !(ORIGENS_POR_DIA as readonly string[]).includes(k)).sort();
    return [...fixas, ...extras].map((k) => ({ chave: k, ...infoOrigem(k) }));
  }, [d]);
  const totalDias = (d?.por_dia ?? []).reduce((a, x) => a + x.total, 0);

  if (q.isError) return <Erro e={q.error} />;
  if (!d || !resumo) return <EsqueletoAba />;

  const hora = Math.max((d.por_hora.hoje?.length ?? 1) - 1, 0);
  const sobe = (resumo.variacaoPct ?? 0) >= 0;
  const maxOrigem = Math.max(...origens.flatMap((o) => [o.hoje, o.ontem ?? 0]), 1);
  const listaCursos = todosCursos ? cursos : cursos.slice(0, 10);
  const maxCurso = Math.max(...cursos.map((c) => c.hoje), 1);
  const maxAtendente = Math.max(...d.recebidos_por_atendente.map((a) => a.recebidos), 1);
  const semTocados = d.recebidos_por_atendente.every((a) => a.tocados == null);

  return (
    <div className="flex flex-col gap-4">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo="Leads hoje" icone="person_add" destaque="var(--grafico-novos)" valor={fmtNum(resumo.hoje)} testid="hoje-total" sub={`acumulado até as ${hora}h`} />
        <Kpi rotulo="Ontem" icone="history" valor={resumo.ontem == null ? "—" : fmtNum(resumo.ontem)} testid="hoje-ontem" sub={`acumulado de ontem até as ${hora}h`} />
        <Kpi
          rotulo="Variação"
          icone={sobe ? "trending_up" : "trending_down"}
          destaque={resumo.variacaoPct == null ? undefined : sobe ? "var(--positivo)" : "var(--negativo)"}
          valor={<Variacao pct={resumo.variacaoPct} testid="hoje-variacao" />}
          sub={resumo.variacaoPct == null ? "sem dados de ontem para comparar" : sobe ? "acima de ontem no mesmo horário" : "abaixo de ontem no mesmo horário"}
        />
        <Kpi rotulo="Diferença" icone="difference" valor={resumo.diferenca == null ? "—" : sinal(resumo.diferenca)} testid="hoje-diferenca" sub="leads a mais ou a menos que ontem" />
      </div>

      <Cartao
        titulo="Leads acumulados por hora"
        icone="show_chart"
        acao={<span className="text-xs" style={corTexto2}>Atualizado às {hhmm(q.dataUpdatedAt)} · a cada 15 min</span>}
      >
        <div className="flex flex-wrap gap-4 text-xs" style={corTexto2}>
          {series.map((s) => (
            <span key={s.rotulo} className="flex items-center gap-1.5">
              <span className="inline-block w-4 h-0.5" style={{ background: `var(${s.cor})`, height: s.destaque ? 3 : 2, borderTop: s.tracejada ? `2px dashed var(${s.cor})` : undefined, ...(s.tracejada ? { background: "transparent" } : {}) }} />
              {s.rotulo}
            </span>
          ))}
        </div>
        <div className="h-72"><LinhaAcumulada rotulos={rotulos} series={series} descricao="Leads acumulados por hora: hoje, ontem e há 7 dias" /></div>
      </Cartao>

      <Cartao
        titulo="Leads por dia (últimos 30 dias)"
        icone="bar_chart"
        acao={<span className="text-xs tabular-nums" style={corTexto2}>{fmtNum(totalDias)} leads · hoje até agora</span>}
      >
        <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs" style={corTexto2} data-testid="hoje-dia-legenda">
          {origensDia.map((o) => (
            <span key={o.chave} className="flex items-center gap-1.5"><span className="inline-block w-2.5 h-2.5 rounded-sm" style={{ background: `var(${o.cor})` }} />{o.rotulo}</span>
          ))}
        </div>
        <div className="h-64" data-testid="hoje-por-dia">
          {pilhasDia.length
            ? <BarrasEmpilhadas dias={pilhasDia} canais={origensDia} descricao="Leads criados por dia nos últimos 30 dias, empilhados por origem" />
            : <p className="text-sm" style={corTexto2}>Sem leads nos últimos 30 dias.</p>}
        </div>
      </Cartao>

      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <Cartao titulo="Origem dos leads de hoje" icone="donut_large" className="lg:col-span-2">
          {!origens.length ? <p className="text-sm" style={corTexto2}>Nenhum lead hoje ainda.</p> : (
            <div className="flex items-center gap-5">
              <div className="w-36 h-36 shrink-0"><Rosca rotulos={rotulosRosca} valores={valoresRosca} cores={coresRosca} descricao="Participação de cada origem nos leads de hoje" /></div>
              <ul className="flex-1 flex flex-col gap-2 min-w-0" data-testid="origens-legenda">
                {origens.map((o) => (
                  <li key={o.chave} className="flex items-center justify-between gap-2 text-sm">
                    <span className="flex items-center gap-2 min-w-0"><span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${o.cor})` }} /><span className="truncate">{o.rotulo}</span></span>
                    <span className="tabular-nums shrink-0" style={corTexto2}>{`${fmtNum(o.hoje)} · ${fmtNum(o.participacao, 1)}%`}</span>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </Cartao>
        <Cartao titulo="Origem: hoje × ontem" icone="compare_arrows" className="lg:col-span-3">
          <div className="flex flex-col gap-3">
            {origens.map((o) => (
              <div key={o.chave} className="grid grid-cols-[8rem_1fr_auto] items-center gap-3 text-sm">
                <span className="truncate" title={o.rotulo}>{o.rotulo}</span>
                <div className="flex flex-col gap-1">
                  <div className="h-2 rounded-full" style={{ width: `${(o.hoje / maxOrigem) * 100}%`, minWidth: o.hoje ? 4 : 0, background: `var(${o.cor})` }} title={`Hoje: ${o.hoje}`} />
                  <div className="h-2 rounded-full" style={{ width: `${((o.ontem ?? 0) / maxOrigem) * 100}%`, minWidth: o.ontem ? 4 : 0, background: "var(--grafico-texto-fraco)", opacity: 0.6 }} title={`Ontem: ${o.ontem == null ? "—" : fmtNum(o.ontem)}`} />
                </div>
                <span className="flex items-center gap-2 tabular-nums"><span className="font-semibold">{fmtNum(o.hoje)}</span><Variacao pct={o.variacaoPct} compacta /></span>
              </div>
            ))}
            <p className="text-xs flex gap-4" style={corTexto2}>
              <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-2 rounded-full" style={{ background: "var(--text-secondary)" }} />Hoje (cor da origem)</span>
              <span className="flex items-center gap-1.5"><span className="inline-block w-3 h-2 rounded-full" style={{ background: "var(--grafico-texto-fraco)", opacity: 0.6 }} />Ontem no mesmo horário</span>
            </p>
          </div>
        </Cartao>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Cartao
          titulo="Cursos mais procurados hoje"
          icone="school"
          acao={cursos.length > 10 && (
            <button type="button" className="text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => setTodosCursos((v) => !v)}>
              {todosCursos ? "Mostrar só os 10 primeiros" : `Ver todos (${cursos.length})`}
            </button>
          )}
        >
          {!cursos.length ? <p className="text-sm" style={corTexto2}>Nenhum lead hoje ainda.</p> : (
            <div className="flex flex-col gap-3">
              {listaCursos.map((c) => (
                <BarraRanking key={c.curso} testid="curso-linha" rotulo={c.curso} valor={c.hoje} max={maxCurso} extra={<Variacao pct={c.variacaoPct} compacta />} />
              ))}
            </div>
          )}
        </Cartao>
        <Cartao titulo="Leads recebidos por atendente" icone="support_agent">
          <div className="flex flex-col gap-3">
            {d.recebidos_por_atendente.map((a) => (
              <BarraRanking key={a.atendente} rotulo={a.atendente} valor={a.recebidos} max={maxAtendente} cor="--grafico-texto"
                extra={a.tocados != null ? <span className="text-xs" style={corTexto2}>{fmtNum(a.tocados)} tocados</span> : undefined} />
            ))}
            {!d.recebidos_por_atendente.length && <p className="text-sm" style={corTexto2}>Nenhum lead hoje ainda.</p>}
          </div>
          <div className="flex flex-wrap gap-2 pt-1">
            {!d.fila.disponivel && <Indisponivel rotulo="Fila agora" motivo={d.fila.motivo} testid="bloco-fila" />}
            {!d.mediana_primeiro_contato.disponivel && <Indisponivel rotulo="Mediana até o 1º contato" motivo={d.mediana_primeiro_contato.motivo} testid="bloco-mediana" />}
            {semTocados && <Indisponivel rotulo="Tocados" motivo="depende do primeiro contato" />}
          </div>
          {d.fila.disponivel && (
            <div data-testid="bloco-fila" className="flex flex-col gap-2">
              <p className="text-xs font-semibold" style={corTexto2}>Fila agora (sem primeiro contato)</p>
              {d.fila.itens.map((i) => (
                <div key={i.atendente} className="flex justify-between text-sm"><span>{i.atendente}</span><span className="tabular-nums">{fmtNum(i.leads)} · espera máx. {Math.round(i.espera_max_s / 60)} min</span></div>
              ))}
            </div>
          )}
          {d.mediana_primeiro_contato.disponivel && (
            <p className="text-sm" data-testid="bloco-mediana">
              Mediana até o 1º contato: {d.mediana_primeiro_contato.hoje_s == null ? "—" : `${Math.round(d.mediana_primeiro_contato.hoje_s / 60)} min`}
            </p>
          )}
        </Cartao>
      </div>
    </div>
  );
}
