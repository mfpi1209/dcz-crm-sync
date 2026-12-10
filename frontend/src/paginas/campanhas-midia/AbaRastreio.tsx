import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { agruparPorPeriodo, CANAIS_RASTREIO, entradasPorDia, fmtData, fmtDataHora, fmtNum, fmtPct, type Grao, infoOrigem, PERIODOS_RASTREIO, SERIES_ENTRADAS } from "./calculo";
import { BarrasEmpilhadas, type PilhaDia } from "./Graficos";
import type { Rastreio } from "./tipos";
import { Cartao, corTexto2, Erro, EsqueletoAba, Icone, Indisponivel, type Intervalo, Kpi, qsIntervalo, Segmentos, SEM_INTERVALO, SeletorIntervalo } from "./ui";

/**
 * Aba Rastreio: cada formulário enviado nos sites (Supabase campanhas_google, copiado a cada 5 min) e o que
 * aconteceu com a pessoa no CRM, pelo telefone, mais os cliques no WhatsApp dos sites. Filtro campanha × orgânico no servidor (&tipo=).
 */

const borda = { borderColor: "var(--border)" } as const;

function Bolinha({ canal }: { canal: string }) {
  return <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${infoOrigem(canal).cor})` }} />;
}

function Toques({ a, className }: { a: Rastreio["atribuicao"]; className?: string }) {
  const faixas: [keyof Rastreio["atribuicao"]["toques"], string][] = [["1", "1 toque"], ["2", "2 toques"], ["3+", "3 ou mais"], ["sem_rastro", "Sem rastro"]];
  return (
      <Cartao titulo="Quantos toques até a matrícula" icone="alt_route" className={className} testid="rastreio-toques">
        <div className="flex flex-col gap-3">
          {faixas.map(([k, rotulo]) => (
            <div key={k} className="flex flex-col gap-1">
              <div className="flex justify-between text-sm"><span>{rotulo}</span><span className="font-semibold tabular-nums" data-testid={`rastreio-toques-${k}`}>{fmtNum(a.toques[k])}</span></div>
              <div className="h-1.5 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                <div className="h-full rounded-full" style={{ width: `${a.total ? (a.toques[k] / a.total) * 100 : 0}%`, background: k === "sem_rastro" ? "var(--canal-pendente)" : "var(--grafico-novos)" }} />
              </div>
            </div>
          ))}
        </div>
        {a.caminhos.length > 0 && (
          <div className="flex flex-col gap-2">
            <h4 className="text-xs font-semibold" style={corTexto2}>Caminhos mais comuns até a matrícula</h4>
            {a.caminhos.map((c) => {
              const texto = c.caminho.map((o) => infoOrigem(o).rotulo).join(" → ");
              return (
                <div key={c.caminho.join(">")} className="flex justify-between gap-3 text-sm" data-testid="rastreio-caminho">
                  <span className="truncate" title={texto}>{texto}</span>
                  <span className="font-semibold tabular-nums shrink-0">{fmtNum(c.matriculas)}</span>
                </div>
              );
            })}
          </div>
        )}
        <p className="text-xs" style={corTexto2}>
          {fmtNum(a.total)} matrículas no período. Sem rastro: a pessoa não tem formulário nem negócio com origem antes da matrícula.
          Conta todas as matrículas, sem o filtro de campanha/orgânico.
        </p>
      </Cartao>
  );
}

function TabelaSites({ itens, className }: { itens: Rastreio["por_site"]; className?: string }) {
  return (
    <Cartao titulo="Formulários por site" icone="language" testid="rastreio-sites" className={className}>
      <div className="overflow-x-auto">
        <table className="w-full text-sm min-w-[520px]">
          <thead>
            <tr className="text-xs" style={corTexto2}>
              <th className="text-left font-medium py-1">Site</th>
              <th className="text-right font-medium">Entradas</th>
              <th className="text-right font-medium">Pessoas</th>
              <th className="text-right font-medium">Recadastros</th>
              <th className="text-left font-medium pl-4 w-[28%]">Por canal</th>
            </tr>
          </thead>
          <tbody>
            {itens.map((s) => (
              <tr key={s.site} className="border-t" style={borda} data-testid="rastreio-site">
                <td className="py-2 font-medium">{s.site}</td>
                <td className="text-right tabular-nums">{fmtNum(s.entradas)}</td>
                <td className="text-right tabular-nums">{fmtNum(s.pessoas)}</td>
                <td className="text-right tabular-nums">{fmtNum(s.recadastros)}</td>
                <td className="pl-4">
                  <div className="flex h-2 rounded-full overflow-hidden gap-px" style={{ background: "var(--surface-variant)" }}
                    title={CANAIS_RASTREIO.map((c) => `${infoOrigem(c).rotulo}: ${fmtNum(s[c])}`).join(" · ")}>
                    {CANAIS_RASTREIO.map((c) => s[c] > 0 && (
                      <div key={c} style={{ width: `${(s[c] / (s.entradas || 1)) * 100}%`, background: `var(${infoOrigem(c).cor})` }} />
                    ))}
                  </div>
                </td>
              </tr>
            ))}
            {!itens.length && <tr><td colSpan={5} className="py-3 text-xs" style={corTexto2}>Nenhuma entrada no período.</td></tr>}
          </tbody>
        </table>
      </div>
      <p className="text-xs" style={corTexto2}>
        Site = origem do formulário (form-cruzeiro, form-eduit…); sem ela, a conta do Google Ads no utm_source. Cliques no WhatsApp por site estão no quadro acima.
      </p>
    </Cartao>
  );
}

function MiniTabela({ titulo, linhas, testid }: {
  titulo: string; testid: string;
  linhas: { chave: string; rotulo: string; canal?: string; cliques: number; conversaram: number | null }[];
}) {
  const comConversa = linhas.some((l) => l.conversaram != null);
  return (
    <div className="flex flex-col gap-1 min-w-0">
      <h4 className="text-xs font-semibold" style={corTexto2}>{titulo}</h4>
      <table className="w-full text-sm" data-testid={testid}>
        <thead>
          <tr className="text-xs" style={corTexto2}>
            <th className="text-left font-medium py-1" />
            <th className="text-right font-medium">Cliques</th>
            {comConversa && <th className="text-right font-medium">Conversaram</th>}
          </tr>
        </thead>
        <tbody>
          {linhas.map((l) => (
            <tr key={l.chave} className="border-t" style={borda} data-testid={`${testid}-linha`}>
              <td className="py-1.5">
                <span className="flex items-center gap-2 min-w-0">
                  {l.canal && <Bolinha canal={l.canal} />}
                  <span className="truncate max-w-[16rem]" title={l.rotulo}>{l.rotulo}</span>
                </span>
              </td>
              <td className="text-right tabular-nums">{fmtNum(l.cliques)}</td>
              {comConversa && (
                <td className="text-right tabular-nums">
                  {fmtNum(l.conversaram)} <span style={corTexto2}>({l.cliques ? fmtPct((l.conversaram ?? 0) / l.cliques) : "—"})</span>
                </td>
              )}
            </tr>
          ))}
          {!linhas.length && <tr><td colSpan={3} className="py-2 text-xs" style={corTexto2}>Nenhum clique.</td></tr>}
        </tbody>
      </table>
    </div>
  );
}

function Entradas({ d, grao }: { d: Rastreio; grao: Grao }) {
  const c = d.cliques_whatsapp;
  const temCliques = !!c?.disponivel;
  const pilhas = useMemo<PilhaDia[]>(() => agruparPorPeriodo(
    entradasPorDia(d.por_dia, c?.disponivel ? c.por_dia : []), grao,
  ).map((p) => ({ rotulo: p.rotulo, valores: p.valores })), [d, c, grao]);
  const series = SERIES_ENTRADAS.filter((s) => temCliques || s.chave.startsWith("form"));
  const forms = d.kpis.entradas;
  return (
    <Cartao titulo={`Formulários e WhatsApp por ${grao === "mes" ? "mês" : "semana"}`} icone="bar_chart" testid="rastreio-entradas"
      acao={
        <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs" style={corTexto2} data-testid="rastreio-legenda">
          {series.map((s) => <span key={s.chave} className="flex items-center gap-1.5"><span className="inline-block w-2.5 h-2.5 rounded-sm" style={{ background: `var(${s.cor})` }} />{s.rotulo}</span>)}
        </div>
      }>
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <div><div className="text-xs" style={corTexto2}>Formulários</div><div className="text-2xl font-bold tabular-nums">{fmtNum(forms)}</div>
          <div className="text-xs" style={corTexto2}>{fmtNum(d.kpis.rastreadas)} com campanha · {fmtNum(forms - d.kpis.rastreadas)} orgânicos</div></div>
        {c?.disponivel ? (
          <>
            <div><div className="text-xs" style={corTexto2}>Cliques no WhatsApp</div><div className="text-2xl font-bold tabular-nums" data-testid="rastreio-whats-total">{fmtNum(c.total)}</div>
              <div className="text-xs" style={corTexto2}>{fmtNum(c.com_campanha)} com campanha · {fmtNum(c.total - c.com_campanha)} orgânicos</div></div>
            <div><div className="text-xs" style={corTexto2}>Mandaram mensagem</div>
              <div className="text-2xl font-bold tabular-nums" data-testid="rastreio-whats-conversaram">{c.conversaram == null ? "—" : fmtPct(c.pct_conversaram)}</div>
              <div className="text-xs" style={corTexto2}>{c.conversaram == null ? "sem a tabela ref-falou" : `${fmtNum(c.conversaram)} cliques viraram conversa`}</div></div>
            <div><div className="text-xs" style={corTexto2}>Total de entradas</div><div className="text-2xl font-bold tabular-nums" data-testid="rastreio-entradas-total">{fmtNum(forms + c.total)}</div>
              <div className="text-xs" style={corTexto2}>formulários + cliques</div></div>
          </>
        ) : c ? <Indisponivel rotulo="Cliques no WhatsApp" motivo={c.motivo} testid="rastreio-whats-indisponivel" /> : null}
      </div>
      <div style={{ height: Math.max(pilhas.length * 34 + 40, 140) }} data-testid="rastreio-entradas-grafico">
        {pilhas.length
          ? <BarrasEmpilhadas horizontal dias={pilhas} canais={series.map((s) => ({ ...s }))} descricao={`Formulários e cliques no WhatsApp por ${grao === "mes" ? "mês" : "semana"}, campanha × orgânico`} />
          : <p className="text-xs" style={corTexto2}>Nenhuma entrada no período.</p>}
      </div>
      {c?.disponivel && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <MiniTabela titulo="Cliques no WhatsApp por página" testid="rastreio-whats-paginas"
            linhas={c.por_pagina.map((x) => ({ chave: x.pagina, rotulo: x.pagina, cliques: x.cliques, conversaram: x.conversaram }))} />
          <MiniTabela titulo="Cliques no WhatsApp por site" testid="rastreio-whats-sites"
            linhas={c.por_site.map((x) => ({ chave: x.site, rotulo: x.site, cliques: x.cliques, conversaram: x.conversaram }))} />
        </div>
      )}
      <p className="text-xs" style={corTexto2} data-testid="rastreio-whats-nota">
        {grao === "semana" ? "Cada barra é uma semana (a data é a segunda-feira); a primeira e a última podem estar incompletas. Passe o mouse para ver os números. " : "A primeira e a última barra podem ser meses incompletos. "}
        Campanha = tem qualquer rastro (utm, gclid/gbraid, fbclid/fbc). Clique no WhatsApp sem utm nem ref conta como orgânico.
        {c?.disponivel && c.desde ? ` Cliques registrados desde ${fmtData(c.desde.slice(0, 10))}.` : ""}
      </p>
    </Cartao>
  );
}

const TIPOS: { valor: Tipo; rotulo: string }[] = [{ valor: "todos", rotulo: "Todos" }, { valor: "campanha", rotulo: "Só campanha" }, { valor: "organico", rotulo: "Só orgânico" }];
type Tipo = "todos" | "campanha" | "organico";

export function AbaRastreio() {
  const [dias, setDias] = useState(30);
  const [datas, setDatas] = useState<Intervalo>(SEM_INTERVALO);
  const [tipo, setTipo] = useState<Tipo>("todos");
  const [grao, setGrao] = useState<Grao>("semana");
  const escolhido = !!(datas.ini || datas.fim);
  const q = useQuery({
    queryKey: ["camp-midia", "rastreio", dias, datas.ini, datas.fim, tipo],
    queryFn: () => api<Rastreio>(`/api/campanhas-midia/rastreio?dias=${dias}${qsIntervalo(datas, "&")}${tipo === "todos" ? "" : `&tipo=${tipo}`}`),
  });
  const d = q.data;
  const cliques = d?.cliques_whatsapp?.disponivel ? d.cliques_whatsapp : null;

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-3">
        <div className="inline-flex gap-1 p-1 rounded-lg" role="group" aria-label="Período" style={{ background: "var(--surface-variant)" }}>
          {PERIODOS_RASTREIO.map(([n, rotulo]) => (
            <button key={n} type="button" aria-pressed={!escolhido && dias === n} onClick={() => { setDias(n); setDatas(SEM_INTERVALO); }}
              className="px-3 py-1 rounded-md text-xs font-semibold"
              style={!escolhido && dias === n ? { background: "var(--bg-card)", color: "var(--text-primary)" } : corTexto2}>
              {rotulo}
            </button>
          ))}
        </div>
        <SeletorIntervalo valor={datas} aoMudar={setDatas} rotuloPadrao={PERIODOS_RASTREIO.find(([n]) => n === dias)?.[1] ?? "30 dias"} />
        <Segmentos rotulo="Campanha ou orgânico" valor={tipo} aoMudar={setTipo} opcoes={TIPOS} />
        <Segmentos rotulo="Agrupar por" valor={grao} aoMudar={setGrao} opcoes={[{ valor: "semana", rotulo: "Semana" }, { valor: "mes", rotulo: "Mês" }]} />
        {d && (
          <p className="text-xs ml-auto" style={corTexto2} data-testid="rastreio-periodo">
            De {fmtData(d.periodo.ini)} a {fmtData(d.periodo.fim)} · último formulário {fmtDataHora(d.atualizado.ultima_entrada)}
          </p>
        )}
      </div>

      {q.isLoading && <EsqueletoAba />}
      {q.isError && <Erro e={q.error} />}
      {d && (
        <>
          <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
            <Kpi rotulo="Formulários enviados" icone="edit_note" valor={fmtNum(d.kpis.entradas)} sub={`${fmtNum(d.kpis.recadastros)} são recadastros`} testid="rastreio-kpi-entradas" />
            <Kpi rotulo="Cliques no WhatsApp" icone="chat" valor={cliques ? fmtNum(cliques.total) : "—"} sub={cliques ? `${fmtNum(cliques.com_campanha)} com campanha` : "sem dados de cliques"} testid="rastreio-kpi-cliques" destaque="var(--canal-whatsapp)" />
            <Kpi rotulo="Pessoas" icone="person" valor={fmtNum(d.kpis.pessoas)} sub="telefones diferentes nos formulários" testid="rastreio-kpi-pessoas" />
            <Kpi rotulo="Encontradas no CRM" icone="link" valor={fmtPct(d.kpis.pct_no_crm)} sub={`${fmtNum(d.kpis.pessoas_no_crm)} pessoas pelo telefone`} testid="rastreio-kpi-crm" />
            <Kpi rotulo="Matrículas no período" icone="school" valor={fmtNum(d.atribuicao.total)} sub={`${fmtNum(d.atribuicao.passou_site)} passaram por formulário`} testid="rastreio-kpi-matriculas" />
          </div>

          <Entradas d={d} grao={grao} />

          <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
            <TabelaSites itens={d.por_site} className="lg:col-span-3" />
            <Toques a={d.atribuicao} className="lg:col-span-2" />
          </div>

          <p className="text-xs flex items-center gap-1.5" style={corTexto2}>
            <Icone nome="info" tamanho={14} />
            Fonte: formulários na tabela campanhas_google do n8n (uma linha por envio, recadastro incluído), copiada a cada 5 min e ligada ao CRM pelo telefone; cliques no WhatsApp na whatsapp_clique.
            Matrículas: SIAA, desde 01/10/2026.
          </p>
        </>
      )}
    </div>
  );
}
