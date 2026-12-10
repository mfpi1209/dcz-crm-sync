import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { fmtNum, infoOrigem, ORIGENS_POR_DIA, resumoHoje } from "./calculo";
import { CartoesConversao } from "./Conversao";
import { BarrasEmpilhadas, LinhaAcumulada, Rosca, type PilhaDia, type SerieLinha } from "./Graficos";
import type { Hoje, Midia } from "./tipos";
import { Cartao, corTexto2, Erro, EsqueletoAba, hojeISO, Icone, INICIO_DADOS, Kpi, Segmentos, Variacao } from "./ui";

const antes = (iso: string) => { const d = new Date(`${iso}T12:00:00Z`); d.setUTCDate(d.getUTCDate() - 1); return d.toISOString().slice(0, 10); };
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;
const hhmm = (t: number) => new Date(t).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" });

/** Leads de cada hora a partir da série acumulada. */
const porHora = (a: number[]) => a.map((v, i) => v - (i ? a[i - 1] : 0));

export function AbaHoje() {
  const [diaEscolhido, setDiaEscolhido] = useState("");
  const [modo, setModo] = useState<"acumulado" | "hora">("acumulado");
  const q = useQuery({
    queryKey: ["camp-midia", "hoje", diaEscolhido],
    queryFn: () => api<Hoje>(`/api/campanhas-midia/hoje${diaEscolhido ? `?dia=${diaEscolhido}` : ""}`),
    refetchInterval: diaEscolhido ? false : 15 * 60_000,
  });
  const midia = useQuery({ queryKey: ["camp-midia", "midia", "", ""], queryFn: () => api<Midia>("/api/campanhas-midia/midia") });
  const d = q.data;
  const passado = d?.e_hoje === false;
  const nomeDia = passado && d?.dia ? ddmm(d.dia) : "Hoje";
  const nomeAntes = passado ? "Dia anterior" : "Ontem";

  const resumo = useMemo(() => (d ? resumoHoje(d.por_hora) : null), [d]);
  const matriculas = useMemo(() => (d?.matriculas_por_origem ?? []).filter((m) => m.matriculas > 0)
    .map((m) => ({ ...m, ...infoOrigem(m.origem) })).sort((a, b) => b.matriculas - a.matriculas), [d]);
  const series = useMemo<SerieLinha[]>(() => {
    if (!d) return [];
    const f = modo === "hora" ? porHora : (a: number[]) => a;
    return [
      { rotulo: nomeDia, dados: f(d.por_hora.hoje ?? []), cor: "--grafico-novos", destaque: true },
      { rotulo: nomeAntes, dados: f(d.por_hora.ontem ?? []), cor: "--grafico-texto" },
      { rotulo: "7 dias antes", dados: f(d.por_hora["semana_-1"] ?? []), cor: "--grafico-texto-fraco", tracejada: true },
    ];
  }, [d, modo, nomeDia, nomeAntes]);
  const rotulos = useMemo(() => series[0]?.dados.map((_, h) => `${h}h`) ?? [], [series]);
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
  const ano = d.ano_anterior;
  const totalMat = matriculas.reduce((a, m) => a + m.matriculas, 0) || 1;

  const seletorDia = (
    <div className="flex flex-wrap items-center gap-3 text-sm" data-testid="hoje-seletor">
      <label className="flex items-center gap-2">
        <Icone nome="event" />
        <span style={corTexto2}>Dia</span>
        <input type="date" className="controle text-sm" min={INICIO_DADOS} max={hojeISO()} value={diaEscolhido || d.dia || hojeISO()}
          onChange={(e) => setDiaEscolhido(!e.target.value || e.target.value >= hojeISO() ? "" : e.target.value)} aria-label="Dia" />
      </label>
      {diaEscolhido && (
        <button type="button" className="text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => setDiaEscolhido("")}>Voltar para hoje</button>
      )}
      <span className="text-xs" style={corTexto2}>
        {passado ? `Dia inteiro de ${nomeDia}, comparado com o dia anterior (${ddmm(antes(d.dia!))}).` : "Hoje até agora, comparado com ontem até a mesma hora."}
      </span>
    </div>
  );

  return (
    <div className="flex flex-col gap-4">
      {seletorDia}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo={passado ? `Leads em ${nomeDia}` : "Leads hoje"} icone="person_add" destaque="var(--grafico-novos)" valor={fmtNum(resumo.hoje)} testid="hoje-total" sub={passado ? "o dia inteiro" : `acumulado até as ${hora}h`} />
        <Kpi rotulo={nomeAntes} icone="history" valor={resumo.ontem == null ? "—" : fmtNum(resumo.ontem)} testid="hoje-ontem"
          sub={<span className="flex items-center gap-1.5"><Variacao pct={resumo.variacaoPct} compacta testid="hoje-variacao" /><span>{passado ? "contra o dia inteiro" : `contra ontem até as ${hora}h`}</span></span>} />
        <Kpi rotulo="Leads no mês (D-30)" icone="calendar_month" valor={fmtNum(totalDias)} testid="hoje-mes"
          sub={passado ? `30 dias até ${nomeDia}` : "últimos 30 dias, hoje incluído"} />
        <Kpi rotulo="Ano anterior" icone="event_repeat" testid="hoje-ano-anterior"
          valor={ano?.disponivel ? fmtNum(ano.total) : "—"}
          sub={ano?.disponivel
            ? <span className="flex items-center gap-1.5"><Variacao pct={ano.total ? ((resumo.hoje - ano.total) / ano.total) * 100 : null} compacta /><span>{`${ddmm(ano.dia)}/${ano.dia.slice(0, 4)}${passado ? "" : ` até as ${hora}h`}`}</span></span>
            : (ano?.motivo ?? "sem dados do ano anterior")} />
      </div>

      <Cartao
        titulo={modo === "hora" ? "Leads em cada hora" : "Leads acumulados ao longo do dia"}
        icone="show_chart"
        acao={
          <div className="flex items-center gap-3">
            {!passado && <span className="text-xs" style={corTexto2}>Atualizado às {hhmm(q.dataUpdatedAt)} · a cada 15 min</span>}
            <Segmentos rotulo="Modo do gráfico" valor={modo} aoMudar={setModo} opcoes={[{ valor: "acumulado", rotulo: "Acumulado" }, { valor: "hora", rotulo: "Por hora" }]} />
          </div>
        }
      >
        <p className="text-xs -mt-2" style={corTexto2} data-testid="hoje-grafico-explica">
          {modo === "hora"
            ? "Quantos leads entraram em cada hora do dia. Mostra os horários de pico."
            : `Cada ponto é o total de leads do dia até aquela hora (às 10h, todos os leads de 0h a 10h). Se a linha azul está acima da cinza, ${passado ? "o dia" : "hoje"} está na frente ${passado ? "do dia anterior" : "de ontem"} naquele horário.`}
        </p>
        <div className="flex flex-wrap gap-4 text-xs" style={corTexto2}>
          {series.map((s) => (
            <span key={s.rotulo} className="flex items-center gap-1.5">
              <span className="inline-block w-4 h-0.5" style={{ background: `var(${s.cor})`, height: s.destaque ? 3 : 2, borderTop: s.tracejada ? `2px dashed var(${s.cor})` : undefined, ...(s.tracejada ? { background: "transparent" } : {}) }} />
              {s.rotulo}
            </span>
          ))}
        </div>
        <div className="h-72"><LinhaAcumulada rotulos={rotulos} series={series} descricao={`Leads ${modo === "hora" ? "por hora" : "acumulados por hora"}: ${nomeDia.toLowerCase()}, ${nomeAntes.toLowerCase()} e 7 dias antes`} /></div>
      </Cartao>


      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <Cartao
          className="lg:col-span-3"
          titulo={passado ? `Leads por dia (30 dias até ${nomeDia})` : "Leads por dia (últimos 30 dias)"}
          icone="bar_chart"
          acao={<span className="text-xs tabular-nums" style={corTexto2}>{fmtNum(totalDias)} leads{passado ? "" : " · hoje até agora"}</span>}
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
        <Cartao titulo={passado ? `Matrículas por origem em ${nomeDia}` : "Matrículas por origem hoje"} icone="donut_large" className="lg:col-span-2">
          {!matriculas.length ? <p className="text-sm" style={corTexto2}>{passado ? "Nenhuma matrícula neste dia." : "Nenhuma matrícula hoje ainda."}</p> : (
            <div className="flex items-center gap-5">
              <div className="w-36 h-36 shrink-0"><Rosca rotulos={matriculas.map((m) => m.rotulo)} valores={matriculas.map((m) => m.matriculas)} cores={matriculas.map((m) => m.cor)} descricao="Participação de cada origem nas matrículas do dia" /></div>
              <ul className="flex-1 flex flex-col gap-2 min-w-0" data-testid="matriculas-origem">
                {matriculas.map((m) => (
                  <li key={m.origem} className="flex items-center justify-between gap-2 text-sm">
                    <span className="flex items-center gap-2 min-w-0"><span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${m.cor})` }} /><span className="truncate">{m.rotulo}</span></span>
                    <span className="tabular-nums shrink-0" style={corTexto2}>{`${fmtNum(m.matriculas)} · ${fmtNum((m.matriculas / totalMat) * 100, 1)}%`}</span>
                  </li>
                ))}
              </ul>
            </div>
          )}
          <p className="text-xs" style={corTexto2}>Matrículas feitas no dia, pela origem do último toque antes da matrícula (sem toque, a origem do lead).</p>
        </Cartao>
      </div>

      {midia.data ? <CartoesConversao d={midia.data} /> : midia.isError ? <Erro e={midia.error} /> : null}
    </div>
  );
}
