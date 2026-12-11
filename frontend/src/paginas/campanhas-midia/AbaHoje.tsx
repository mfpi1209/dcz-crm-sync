import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { fmtNum, fmtReais, resumoHoje } from "./calculo";
import { CartoesConversao } from "./Conversao";
import { Evolucao } from "./Evolucao";
import type { Hoje, Midia } from "./tipos";
import { corTexto2, Erro, EsqueletoAba, hojeISO, Icone, INICIO_DADOS, Kpi, Variacao } from "./ui";

const antes = (iso: string) => { const d = new Date(`${iso}T12:00:00Z`); d.setUTCDate(d.getUTCDate() - 1); return d.toISOString().slice(0, 10); };
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;
const hhmm = (t: number) => new Date(t).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" });


export function AbaHoje() {
  const [diaEscolhido, setDiaEscolhido] = useState("");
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
  const totalDias = (d?.por_dia ?? []).reduce((a, x) => a + x.total, 0);

  if (q.isError) return <Erro e={q.error} />;
  if (!d || !resumo) return <EsqueletoAba />;

  const hora = Math.max((d.por_hora.hoje?.length ?? 1) - 1, 0);
  const mes = d.mes_anterior;
  const inv = d.investimento_meta?.disponivel ? d.investimento_meta : null;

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
      <div className={`grid grid-cols-2 ${inv ? "lg:grid-cols-5" : "lg:grid-cols-4"} gap-4`}>
        <Kpi rotulo={passado ? `Leads em ${nomeDia}` : "Leads hoje"} icone="person_add" destaque="var(--grafico-novos)" valor={fmtNum(resumo.hoje)} testid="hoje-total" sub={passado ? "o dia inteiro" : `acumulado até as ${hora}h`} />
        <Kpi rotulo={nomeAntes} icone="history" valor={resumo.ontem == null ? "—" : fmtNum(resumo.ontem)} testid="hoje-ontem"
          sub={<span className="flex items-center gap-1.5"><Variacao pct={resumo.variacaoPct} compacta testid="hoje-variacao" /><span>{passado ? "contra o dia inteiro" : `contra ontem até as ${hora}h`}</span></span>} />
        <Kpi rotulo="Leads no mês (D-30)" icone="calendar_month" valor={fmtNum(totalDias)} testid="hoje-mes"
          sub={passado ? `30 dias até ${nomeDia}` : "últimos 30 dias, hoje incluído"} />
        <Kpi rotulo="Mês anterior" icone="event_repeat" testid="hoje-mes-anterior"
          valor={mes?.disponivel ? fmtNum(mes.total) : "—"}
          sub={mes?.disponivel
            ? <span className="flex items-center gap-1.5"><Variacao pct={mes.total ? ((resumo.hoje - mes.total) / mes.total) * 100 : null} compacta /><span>{`mesmo dia, ${ddmm(mes.dia)}${passado ? "" : ` até as ${hora}h`}`}</span></span>
            : (mes?.motivo ?? "sem dados do mês anterior")} />
        {inv && (
          <Kpi rotulo={passado ? `Investimento Meta em ${nomeDia}` : "Investimento Meta hoje"} icone="payments" destaque="var(--canal-meta)" testid="hoje-investimento"
            valor={fmtReais(inv.gasto, inv.gasto >= 1000)}
            sub={<span className="flex flex-col whitespace-normal" data-testid="hoje-investimento-sub">
              <span className="flex items-center gap-1.5"><Variacao pct={inv.gasto_ontem ? ((inv.gasto - inv.gasto_ontem) / inv.gasto_ontem) * 100 : null} compacta /><span>contra {nomeAntes.toLowerCase()} ({fmtReais(inv.gasto_ontem, inv.gasto_ontem >= 1000)})</span></span>
              <span>{inv.custo_lead != null ? `${fmtReais(inv.custo_lead)} por lead · ${fmtNum(inv.leads_meta)} leads Meta` : "sem lead Meta no CRM ainda"}</span>
            </span>} />
        )}
      </div>

      <Evolucao dias={d.evolucao ?? []} acao={!passado && <span className="text-xs" style={corTexto2}>Atualizado às {hhmm(q.dataUpdatedAt)} · a cada 15 min</span>} />


      {midia.data ? <CartoesConversao d={midia.data} /> : midia.isError ? <Erro e={midia.error} /> : null}
    </div>
  );
}
