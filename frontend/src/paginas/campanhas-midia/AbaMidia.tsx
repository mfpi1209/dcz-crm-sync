import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { CANAIS, DIMENSOES, filtrar, fmtData, fmtNum, fmtPct, fmtReais, rotuloSite, ordenar, tomConversao, totaisCanal, type Canal, type Coluna, type Tom } from "./calculo";
import type { ItemMidia, Midia } from "./tipos";
import { Cartao, corTexto2, Erro, EsqueletoAba, Icone, type Intervalo, Kpi, qsIntervalo, Segmentos, SEM_INTERVALO, SeletorIntervalo } from "./ui";

const TOM: Record<Tom, { rotulo: string; cor: string; icone: string }> = {
  bom: { rotulo: "acima da média", cor: "var(--positivo)", icone: "arrow_upward" },
  medio: { rotulo: "perto da média", cor: "var(--aviso)", icone: "remove" },
  ruim: { rotulo: "abaixo da média", cor: "var(--negativo)", icone: "arrow_downward" },
};
const POR_PAGINA = 15;

function itensDe(d: Midia, canal: Canal, dim: string): ItemMidia[] {
  const bloco = d[CANAIS[canal].chave] as Record<string, unknown>;
  const v = bloco?.[dim];
  return Array.isArray(v) ? (v as ItemMidia[]) : [];
}

function Cabecalho({ rotulo, coluna, atual, desc, aoOrdenar, direita }: {
  rotulo: string; coluna: Coluna; atual: Coluna; desc: boolean; aoOrdenar: (c: Coluna) => void; direita?: boolean;
}) {
  const ativo = atual === coluna;
  return (
    <th className={`font-medium py-2 ${direita ? "text-right" : "text-left"}`} aria-sort={ativo ? (desc ? "descending" : "ascending") : "none"}>
      <button type="button" onClick={() => aoOrdenar(coluna)} className={`inline-flex items-center gap-0.5 ${ativo ? "font-semibold" : ""}`} style={ativo ? { color: "var(--text-primary)" } : corTexto2}>
        {rotulo}
        <Icone nome={ativo ? (desc ? "arrow_downward" : "arrow_upward") : "unfold_more"} tamanho={14} cor={ativo ? "var(--text-primary)" : undefined} />
      </button>
    </th>
  );
}

export function AbaMidia() {
  const [datas, setDatas] = useState<Intervalo>(SEM_INTERVALO);
  const q = useQuery({ queryKey: ["camp-midia", "midia", datas.ini, datas.fim], queryFn: () => api<Midia>(`/api/campanhas-midia/midia${qsIntervalo(datas)}`) });
  const [canal, setCanal] = useState<Canal>("google");
  const [dim, setDim] = useState(DIMENSOES.google[0][0]);
  const [coluna, setColuna] = useState<Coluna>("matriculas");
  const [desc, setDesc] = useState(true);
  const [busca, setBusca] = useState("");
  const [todos, setTodos] = useState(false);
  const d = q.data;

  const totais = useMemo(() => (d ? totaisCanal(itensDe(d, canal, DIMENSOES[canal][0][0])) : null), [d, canal]);
  const linhas = useMemo(() => (d ? ordenar(filtrar(itensDe(d, canal, dim), busca), coluna, desc) : []), [d, canal, dim, busca, coluna, desc]);

  const seletor = <SeletorIntervalo valor={datas} aoMudar={setDatas} rotuloPadrao="últimas 12 semanas" />;
  if (q.isError) return <div className="flex flex-col gap-4">{seletor}<Erro e={q.error} /></div>;
  if (!d || !totais) return <div className="flex flex-col gap-4">{seletor}<EsqueletoAba /></div>;

  const whatsapp = canal === "whatsapp";
  const comSite = dim === "por_campanha" && !whatsapp;
  const inv = canal === "meta" && d.meta.investimento?.disponivel ? d.meta.investimento : null;
  const comGasto = !!inv && ["por_campanha", "por_conjunto", "por_anuncio"].includes(dim);
  const colunas = 5 + (comSite ? 1 : 0) + (comGasto ? 3 : 0);
  const rotuloDim = DIMENSOES[canal].find(([k]) => k === dim)?.[1] ?? "Item";
  const maxLeads = Math.max(...linhas.map((l) => l.maduras.leads), 1);
  const visiveis = todos ? linhas : linhas.slice(0, POR_PAGINA);
  const cor = CANAIS[canal].cor;

  const trocarCanal = (c: Canal) => { setCanal(c); setDim(DIMENSOES[c][0][0]); setBusca(""); setTodos(false); };
  const aoOrdenar = (c: Coluna) => {
    if (c === coluna) setDesc((v) => !v);
    else { setColuna(c); setDesc(c !== "chave"); }
  };

  return (
    <div className="flex flex-col gap-4">
      {seletor}
      {d.periodo && (
        <div data-testid="midia-periodo" className="cartao px-4 py-3 flex flex-wrap items-center gap-x-6 gap-y-1 text-sm">
          <span className="flex items-center gap-2">
            <Icone nome="date_range" />
            {d.periodo.maduras_ini && d.periodo.maduras_fim
              ? <span><strong>Leads que entraram de {fmtData(d.periodo.maduras_ini)} a {fmtData(d.periodo.maduras_fim)}</strong>, com as matrículas até hoje</span>
              : <span><strong>Nenhuma semana madura no período escolhido</strong>: os números abaixo ficam vazios; veja a coluna Maturando</span>}
          </span>
          {d.periodo.maturando_ini && d.periodo.maturando_fim && (
            <span className="flex items-center gap-2" style={corTexto2}>
              <Icone nome="hourglass_top" cor="var(--aviso)" />
              <span>Ainda maturando: entraram de {fmtData(d.periodo.maturando_ini)} a {fmtData(d.periodo.maturando_fim)} (menos de {d.periodo.dias_maturacao} dias desde o fim da semana)</span>
            </span>
          )}
        </div>
      )}

      <div className="flex flex-wrap items-center gap-3">
        <Segmentos rotulo="Canal" valor={canal} aoMudar={trocarCanal}
          opcoes={(Object.keys(CANAIS) as Canal[]).map((c) => ({ valor: c, rotulo: CANAIS[c].rotulo, cor: CANAIS[c].cor }))} />
        <Segmentos rotulo="Dimensão" valor={dim} aoMudar={(v) => { setDim(v); setTodos(false); }}
          opcoes={DIMENSOES[canal].map(([valor, rotulo]) => ({ valor, rotulo }))} />
      </div>

      {whatsapp && (
        <div className="cartao p-3 flex items-start gap-2 text-sm" style={{ borderLeft: `3px solid var(--aviso)` }}>
          <Icone nome="info" cor="var(--aviso)" />
          <span>
            O ref só chega ao lead quando ele vira matrícula, então esta taxa não é a conversão real do canal.
            <span style={corTexto2}> {fmtNum(d.whatsapp_site.conversas_com_ref)} conversas com ref · fonte: {d.whatsapp_site.fonte}</span>
          </span>
        </div>
      )}

      <div className={`grid grid-cols-2 ${inv ? "lg:grid-cols-5" : "lg:grid-cols-4"} gap-4`}>
        <Kpi rotulo="Leads (semanas maduras)" icone="group" destaque={`var(${cor})`} valor={fmtNum(totais.leads)} testid="canal-leads" sub="leads que já tiveram 10 dias" />
        <Kpi rotulo="Matrículas" icone="how_to_reg" destaque="var(--positivo)" valor={fmtNum(totais.matriculas)} testid="canal-matriculas" sub="desses leads" />
        <Kpi rotulo={whatsapp ? "Taxa com ref" : "Conversão média"} icone="percent" valor={fmtPct(totais.taxa)} testid="canal-taxa" sub={whatsapp ? "não é conversão do canal" : "média ponderada do canal"} />
        <Kpi rotulo="Ainda maturando" icone="hourglass_top" destaque="var(--aviso)" valor={fmtNum(totais.maturando)} testid="canal-maturando" sub="leads com menos de 10 dias" />
        {inv && (
          <Kpi rotulo="Investimento no período" icone="payments" destaque={`var(${cor})`} valor={fmtReais(inv.gasto, true)} testid="canal-investimento"
            sub={<span data-testid="canal-custos" className="block whitespace-normal">{fmtReais(inv.custo_lead)} por lead · {fmtReais(inv.custo_matricula)} por matrícula</span>} />
        )}
      </div>

      <Cartao
        titulo={`${CANAIS[canal].rotulo} por ${rotuloDim.toLowerCase()}`}
        icone="leaderboard"
        acao={
          <label className="relative flex items-center">
            <span className="absolute left-2 flex"><Icone nome="search" tamanho={16} /></span>
            <input type="search" className="controle text-sm w-56" style={{ paddingLeft: "2rem" }} placeholder={`Buscar ${rotuloDim.toLowerCase()}`} value={busca} onChange={(e) => { setBusca(e.target.value); setTodos(false); }} aria-label={`Buscar ${rotuloDim.toLowerCase()}`} />
          </label>
        }
      >
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-xs border-b" style={{ borderColor: "var(--border)" }}>
                <Cabecalho rotulo={rotuloDim} coluna="chave" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} />
                {comSite && <th className="font-medium py-2 text-left" style={corTexto2}>Site</th>}
                <Cabecalho rotulo="Leads" coluna="leads" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} />
                <Cabecalho rotulo="Matrículas" coluna="matriculas" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                <Cabecalho rotulo={whatsapp ? "Taxa com ref" : "Conversão"} coluna="taxa" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                <Cabecalho rotulo="Maturando" coluna="maturando" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                {comGasto && <>
                  <Cabecalho rotulo="Gasto" coluna="gasto" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                  <Cabecalho rotulo="Custo/lead" coluna="custo_lead" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                  <Cabecalho rotulo="Custo/matrícula" coluna="custo_matricula" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                </>}
              </tr>
            </thead>
            <tbody>
              {visiveis.map((l) => {
                const tom = whatsapp ? null : tomConversao(l.maduras.taxa, totais.taxa);
                return (
                  <tr key={l.chave} data-testid="ranking-linha" className="border-b last:border-0" style={{ borderColor: "var(--border)" }}>
                    <td className="py-2.5 pr-3 max-w-[18rem] truncate" title={l.nome ? `${l.nome} (id ${l.chave})` : l.chave}>
                      {l.nome ?? l.chave}
                      {l.sem_lead && <span className="ml-1.5 text-xs rounded px-1.5 py-0.5" style={{ background: "var(--surface-variant)", color: "var(--aviso)" }} data-testid="sem-lead">sem lead</span>}
                    </td>
                    {comSite && (
                      <td className="py-2.5 pr-3 whitespace-nowrap" data-testid="campanha-site" title={l.sites && l.sites > 1 ? `Leads em ${l.sites} sites; o mostrado é o de mais leads` : undefined}>
                        {l.site ? rotuloSite(l.site) : "—"}
                        {l.sites && l.sites > 1 ? <span className="text-xs" style={corTexto2}> +{l.sites - 1}</span> : null}
                      </td>
                    )}
                    <td className="py-2.5 pr-3 w-[30%]">
                      <div className="flex items-center gap-2">
                        <div className="flex-1 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                          <div className="h-full rounded-full" style={{ width: `${Math.max((l.maduras.leads / maxLeads) * 100, l.maduras.leads ? 2 : 0)}%`, background: `var(${cor})` }} />
                        </div>
                        <span className="tabular-nums w-12 text-right">{fmtNum(l.maduras.leads)}</span>
                      </div>
                    </td>
                    <td className="py-2.5 text-right font-semibold tabular-nums">{fmtNum(l.maduras.matriculas)}</td>
                    <td className="py-2.5 text-right tabular-nums">
                      <span className="inline-flex items-center justify-end gap-1.5">
                        <span className="font-medium">{fmtPct(l.maduras.taxa)}</span>
                        {tom && (
                          <span className="inline-flex items-center" style={{ color: TOM[tom].cor }} title={TOM[tom].rotulo} aria-label={TOM[tom].rotulo} data-testid="tom-conversao">
                            <Icone nome={TOM[tom].icone} tamanho={16} cor={TOM[tom].cor} />
                          </span>
                        )}
                      </span>
                    </td>
                    <td className="py-2.5 text-right tabular-nums" style={corTexto2}>{l.maturando.leads ? fmtNum(l.maturando.leads) : "—"}</td>
                    {comGasto && <>
                      <td className="py-2.5 pl-3 text-right tabular-nums whitespace-nowrap" data-testid="linha-gasto">{fmtReais(l.investimento?.gasto)}</td>
                      <td className="py-2.5 pl-3 text-right tabular-nums whitespace-nowrap" data-testid="linha-custo-lead">{fmtReais(l.investimento?.custo_lead)}</td>
                      <td className="py-2.5 pl-3 text-right tabular-nums whitespace-nowrap font-semibold" data-testid="linha-custo-matricula">{fmtReais(l.investimento?.custo_matricula)}</td>
                    </>}
                  </tr>
                );
              })}
              {!visiveis.length && <tr><td colSpan={colunas} className="py-6 text-center text-sm" style={corTexto2}>{busca ? "Nada encontrado para essa busca." : "Sem dados nesta dimensão."}</td></tr>}
            </tbody>
          </table>
        </div>
        {linhas.length > POR_PAGINA && (
          <button type="button" className="self-start text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => setTodos((v) => !v)}>
            {todos ? `Mostrar só os ${POR_PAGINA} primeiros` : `Ver todos (${linhas.length})`}
          </button>
        )}
        <p className="text-xs" style={corTexto2}>
          {whatsapp
            ? "Leads, matrículas e taxa das semanas maduras. A taxa fica sem cor porque não mede conversão."
            : "Leads, matrículas e conversão do período indicado no topo (semanas já maduras). Seta ao lado da conversão: ↑ acima da média ponderada do canal, – perto dela, ↓ abaixo."}
          {comGasto && <span data-testid="explica-gasto"> Gasto: tudo o que a Meta cobrou no período (dia a dia, pela API da conta de anúncios). Custo/lead = gasto ÷ leads do período (maduros e maturando). Custo/matrícula = gasto das semanas maduras ÷ matrículas delas. O anúncio liga pelo id; conjunto e campanha, pelo nome. &quot;sem lead&quot; = gastou e não trouxe lead no CRM.{inv?.atualizado_em ? ` Gasto atualizado em ${new Date(inv.atualizado_em).toLocaleString("pt-BR", { dateStyle: "short", timeStyle: "short" })}.` : ""}</span>}
        </p>
      </Cartao>
    </div>
  );
}
