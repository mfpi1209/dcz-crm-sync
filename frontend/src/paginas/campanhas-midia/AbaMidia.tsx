import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { CANAIS, DIMENSOES, filtrar, fmtData, fmtNum, fmtPct, infoOrigem, linhasConversao, rotuloSite, ordenar, tomConversao, totaisCanal, type Canal, type Coluna, type Tom } from "./calculo";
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

type LinhaConversao = ReturnType<typeof linhasConversao>[number];

/** Leads × matrículas × conversão, uma linha por item. A barra mostra a conversão (a mesma escala para todos). */
function TabelaConversao({ linhas, rotulo, testid, corDe, nomeDe }: {
  linhas: LinhaConversao[]; rotulo: string; testid: string; corDe: (chave: string) => string; nomeDe: (chave: string) => string;
}) {
  const maxTaxa = Math.max(...linhas.map((l) => l.taxa ?? 0), 0.0001);
  const tot = linhas.reduce((a, l) => ({ leads: a.leads + l.leads, matriculas: a.matriculas + l.matriculas }), { leads: 0, matriculas: 0 });
  const borda = { borderColor: "var(--border)" };
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm" data-testid={testid}>
        <thead>
          <tr className="text-xs border-b" style={{ ...borda, ...corTexto2 }}>
            <th className="font-medium py-2 text-left">{rotulo}</th>
            <th className="font-medium py-2 text-right">Leads</th>
            <th className="font-medium py-2 text-right">Matrículas</th>
            <th className="font-medium py-2 text-left pl-4 w-[38%]">Conversão</th>
          </tr>
        </thead>
        <tbody>
          {linhas.map((l) => (
            <tr key={l.chave} data-testid={`${testid}-linha`} className="border-b last:border-0" style={borda}>
              <td className="py-2.5 pr-3 max-w-[14rem]">
                <span className="flex items-center gap-2 min-w-0">
                  <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${corDe(l.chave)})` }} />
                  <span className="truncate" title={nomeDe(l.chave)}>{nomeDe(l.chave)}</span>
                </span>
              </td>
              <td className="py-2.5 text-right tabular-nums">{fmtNum(l.leads)}</td>
              <td className="py-2.5 text-right font-semibold tabular-nums">{fmtNum(l.matriculas)}</td>
              <td className="py-2.5 pl-4">
                <div className="flex items-center gap-2">
                  <div className="flex-1 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                    <div className="h-full rounded-full" style={{ width: `${Math.max(((l.taxa ?? 0) / maxTaxa) * 100, l.taxa ? 2 : 0)}%`, background: `var(${corDe(l.chave)})` }} />
                  </div>
                  <span className="tabular-nums w-14 text-right font-medium">{fmtPct(l.taxa)}</span>
                </div>
              </td>
            </tr>
          ))}
          {!linhas.length && <tr><td colSpan={4} className="py-6 text-center text-sm" style={corTexto2}>Sem dados no período.</td></tr>}
        </tbody>
        {linhas.length > 1 && (
          <tfoot>
            <tr className="border-t text-xs" style={{ ...borda, ...corTexto2 }}>
              <td className="py-2">Total</td>
              <td className="py-2 text-right tabular-nums">{fmtNum(tot.leads)}</td>
              <td className="py-2 text-right tabular-nums">{fmtNum(tot.matriculas)}</td>
              <td className="py-2 pl-4 text-right tabular-nums">{fmtPct(tot.leads ? tot.matriculas / tot.leads : null)}</td>
            </tr>
          </tfoot>
        )}
      </table>
    </div>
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
  const conversaoCanais = useMemo(() => linhasConversao(d?.por_canal ?? []), [d]);
  const googleSites = useMemo(() => (d ? linhasConversao(itensDe(d, "google", "por_site")) : []), [d]);
  const linhas = useMemo(() => (d ? ordenar(filtrar(itensDe(d, canal, dim), busca), coluna, desc) : []), [d, canal, dim, busca, coluna, desc]);

  const seletor = <SeletorIntervalo valor={datas} aoMudar={setDatas} rotuloPadrao="últimas 12 semanas" />;
  if (q.isError) return <div className="flex flex-col gap-4">{seletor}<Erro e={q.error} /></div>;
  if (!d || !totais) return <div className="flex flex-col gap-4">{seletor}<EsqueletoAba /></div>;

  const whatsapp = canal === "whatsapp";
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

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Cartao titulo="Conversão por canal" icone="percent">
          <TabelaConversao linhas={conversaoCanais} rotulo="Canal" testid="conversao-canais"
            corDe={(k) => infoOrigem(k).cor} nomeDe={(k) => infoOrigem(k).rotulo} />
          <p className="text-xs" style={corTexto2}>Todos os leads do período no topo, pela origem do CRM. O volume muda muito entre canais; compare pela conversão.</p>
        </Cartao>
        <Cartao titulo="Google Ads por site" icone="language">
          <TabelaConversao linhas={googleSites} rotulo="Site" testid="google-sites"
            corDe={() => "--canal-google"} nomeDe={rotuloSite} />
          <p className="text-xs" style={corTexto2}>Leads do Google Ads separados pelo site do formulário (ou utm_source), no mesmo período.</p>
        </Cartao>
      </div>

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

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo="Leads (semanas maduras)" icone="group" destaque={`var(${cor})`} valor={fmtNum(totais.leads)} testid="canal-leads" sub="leads que já tiveram 10 dias" />
        <Kpi rotulo="Matrículas" icone="how_to_reg" destaque="var(--positivo)" valor={fmtNum(totais.matriculas)} testid="canal-matriculas" sub="desses leads" />
        <Kpi rotulo={whatsapp ? "Taxa com ref" : "Conversão média"} icone="percent" valor={fmtPct(totais.taxa)} testid="canal-taxa" sub={whatsapp ? "não é conversão do canal" : "média ponderada do canal"} />
        <Kpi rotulo="Ainda maturando" icone="hourglass_top" destaque="var(--aviso)" valor={fmtNum(totais.maturando)} testid="canal-maturando" sub="leads com menos de 10 dias" />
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
                <Cabecalho rotulo="Leads" coluna="leads" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} />
                <Cabecalho rotulo="Matrículas" coluna="matriculas" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                <Cabecalho rotulo={whatsapp ? "Taxa com ref" : "Conversão"} coluna="taxa" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
                <Cabecalho rotulo="Maturando" coluna="maturando" atual={coluna} desc={desc} aoOrdenar={aoOrdenar} direita />
              </tr>
            </thead>
            <tbody>
              {visiveis.map((l) => {
                const tom = whatsapp ? null : tomConversao(l.maduras.taxa, totais.taxa);
                return (
                  <tr key={l.chave} data-testid="ranking-linha" className="border-b last:border-0" style={{ borderColor: "var(--border)" }}>
                    <td className="py-2.5 pr-3 max-w-[18rem] truncate" title={l.chave}>{dim === "por_site" ? rotuloSite(l.chave) : l.chave}</td>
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
                          <span className="inline-flex items-center gap-0.5 text-xs" style={{ color: TOM[tom].cor }}>
                            <Icone nome={TOM[tom].icone} tamanho={14} cor={TOM[tom].cor} />{TOM[tom].rotulo}
                          </span>
                        )}
                      </span>
                    </td>
                    <td className="py-2.5 text-right tabular-nums" style={corTexto2}>{l.maturando.leads ? fmtNum(l.maturando.leads) : "—"}</td>
                  </tr>
                );
              })}
              {!visiveis.length && <tr><td colSpan={5} className="py-6 text-center text-sm" style={corTexto2}>{busca ? "Nada encontrado para essa busca." : "Sem dados nesta dimensão."}</td></tr>}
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
            : "Leads, matrículas e conversão do período indicado no topo (semanas já maduras). Cor da conversão: comparada à média ponderada do canal."}
        </p>
      </Cartao>
    </div>
  );
}
