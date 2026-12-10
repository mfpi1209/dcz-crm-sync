import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { CANAIS_RASTREIO, filtrarPorTexto, fmtData, fmtDataHora, fmtNum, fmtPct, infoOrigem, PERIODOS_RASTREIO } from "./calculo";
import { BarrasEmpilhadas, type PilhaDia } from "./Graficos";
import type { CliquesWhatsapp, Rastreio } from "./tipos";
import { Cartao, corTexto2, Erro, EsqueletoAba, Icone, Indisponivel, type Intervalo, Kpi, qsIntervalo, SEM_INTERVALO, SeletorIntervalo } from "./ui";

/**
 * Aba Rastreio: cada formulário enviado nos sites (Supabase campanhas_google, copiado a cada 5 min) e o que
 * aconteceu com a pessoa no CRM, pelo telefone. Matrícula vai para o último toque antes dela.
 */

const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;
const borda = { borderColor: "var(--border)" } as const;

function Bolinha({ canal }: { canal: string }) {
  return <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${infoOrigem(canal).cor})` }} />;
}

function Legenda() {
  return (
    <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs" style={corTexto2} data-testid="rastreio-legenda">
      {CANAIS_RASTREIO.map((c) => (
        <span key={c} className="flex items-center gap-1.5"><Bolinha canal={c} />{infoOrigem(c).rotulo}</span>
      ))}
    </div>
  );
}

function Atribuicao({ a }: { a: Rastreio["atribuicao"] }) {
  const max = Math.max(...a.por_canal.map((o) => o.ultimo), 1);
  const faixas: [keyof Rastreio["atribuicao"]["toques"], string][] = [["1", "1 toque"], ["2", "2 toques"], ["3+", "3 ou mais"], ["sem_rastro", "Sem rastro"]];
  return (
    <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
      <Cartao titulo="Matrículas pelo último toque" icone="ads_click" className="lg:col-span-3" testid="rastreio-atribuicao">
        <p className="text-xs -mt-2" style={corTexto2}>
          {fmtNum(a.total)} matrículas no período. Cada uma vai para o último canal por onde a pessoa chegou antes de se
          matricular: formulário no site (com ou sem campanha) ou negócio no CRM (WhatsApp, anúncio da Meta).
        </p>
        <table className="w-full text-sm">
          <thead>
            <tr className="text-xs" style={corTexto2}>
              <th className="text-left font-medium py-1">Canal</th>
              <th className="text-right font-medium">Matrículas</th>
              <th className="text-left font-medium pl-4 w-[38%]">% das matrículas</th>
              <th className="text-right font-medium" title="Quantas iriam para este canal se valesse a primeira entrada">Pelo 1º toque</th>
            </tr>
          </thead>
          <tbody>
            {a.por_canal.map((o) => (
              <tr key={o.canal} className="border-t" style={borda} data-testid="rastreio-atrib-linha">
                <td className="py-2"><span className="flex items-center gap-2"><Bolinha canal={o.canal} />{infoOrigem(o.canal).rotulo}</span></td>
                <td className="text-right font-semibold tabular-nums">{fmtNum(o.ultimo)}</td>
                <td className="pl-4">
                  <div className="flex items-center gap-2">
                    <div className="flex-1 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                      <div className="h-full rounded-full" style={{ width: `${(o.ultimo / max) * 100}%`, background: `var(${infoOrigem(o.canal).cor})` }} />
                    </div>
                    <span className="tabular-nums w-14 text-right">{fmtPct(o.participacao)}</span>
                  </div>
                </td>
                <td className="text-right tabular-nums" style={corTexto2}>{fmtNum(o.primeiro)}</td>
              </tr>
            ))}
            {!a.por_canal.length && <tr><td colSpan={4} className="py-3 text-xs" style={corTexto2}>Nenhuma matrícula no período.</td></tr>}
          </tbody>
        </table>
        <p className="text-xs" style={corTexto2}>
          {fmtNum(a.passou_site)} dessas pessoas preencheram formulário em algum site · {fmtNum(a.recadastrou)} voltaram e se cadastraram de novo antes de matricular
          {a.clicou_whatsapp ? ` · ${fmtNum(a.clicou_whatsapp)} clicaram no WhatsApp do site` : ""}.
        </p>
      </Cartao>
      <Cartao titulo="Quantos toques até a matrícula" icone="alt_route" className="lg:col-span-2">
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
        <p className="text-xs" style={corTexto2}>Sem rastro: a pessoa não tem formulário nem negócio com origem antes da matrícula.</p>
      </Cartao>
    </div>
  );
}

function TabelaSites({ itens }: { itens: Rastreio["por_site"] }) {
  return (
    <Cartao titulo="Por site" icone="language" testid="rastreio-sites">
      <div className="overflow-x-auto">
        <table className="w-full text-sm min-w-[720px]">
          <thead>
            <tr className="text-xs" style={corTexto2}>
              <th className="text-left font-medium py-1">Site</th>
              <th className="text-right font-medium">Entradas</th>
              <th className="text-right font-medium">Pessoas</th>
              <th className="text-right font-medium">Recadastros</th>
              <th className="text-left font-medium pl-4 w-[28%]">Por canal</th>
              <th className="text-right font-medium">Com campanha</th>
              <th className="text-right font-medium" title="Matrículas do período cujo último formulário foi neste site">Matrículas</th>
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
                <td className="text-right tabular-nums">{fmtPct(s.pct_rastreadas)}</td>
                <td className="text-right font-semibold tabular-nums">{fmtNum(s.matriculas)}</td>
              </tr>
            ))}
            {!itens.length && <tr><td colSpan={7} className="py-3 text-xs" style={corTexto2}>Nenhuma entrada no período.</td></tr>}
          </tbody>
        </table>
      </div>
      <p className="text-xs" style={corTexto2}>
        Site = origem do formulário (form-cruzeiro, form-eduit…); sem ela, a conta do Google Ads no utm_source. Cliques no botão de WhatsApp estão no quadro próprio.
      </p>
    </Cartao>
  );
}

function TabelaCampanhas({ itens }: { itens: Rastreio["por_campanha"] }) {
  const [busca, setBusca] = useState("");
  const lista = useMemo(() => filtrarPorTexto(itens, busca, (c) => `${c.campanha} ${c.site ?? ""}`), [itens, busca]);
  return (
    <Cartao
      titulo="Por campanha"
      icone="campaign"
      testid="rastreio-campanhas"
      acao={
        <label className="relative">
          <span className="absolute left-2 top-1/2 -translate-y-1/2"><Icone nome="search" tamanho={16} /></span>
          <input className="controle text-sm py-1.5" style={{ paddingLeft: "2rem" }} placeholder="Buscar campanha" value={busca}
            onChange={(e) => setBusca(e.target.value)} aria-label="Buscar campanha" />
        </label>
      }
    >
      <div className="overflow-x-auto max-h-[28rem] overflow-y-auto">
        <table className="w-full text-sm min-w-[720px]">
          <thead className="sticky top-0" style={{ background: "var(--bg-card)" }}>
            <tr className="text-xs" style={corTexto2}>
              <th className="text-left font-medium py-1">Campanha</th>
              <th className="text-left font-medium">Site</th>
              <th className="text-right font-medium">Entradas</th>
              <th className="text-right font-medium">Pessoas</th>
              <th className="text-right font-medium">Recadastros</th>
              <th className="text-right font-medium" title="Matrículas do período em que esta campanha foi o último toque">Matrículas</th>
              <th className="text-right font-medium" title="Matrículas ÷ pessoas que entraram no período">Conversão</th>
            </tr>
          </thead>
          <tbody>
            {lista.map((c) => (
              <tr key={`${c.campanha}|${c.canal ?? ""}`} className="border-t" style={borda} data-testid="rastreio-campanha">
                <td className="py-2">
                  <span className="flex items-center gap-2 min-w-0">
                    {c.canal && <Bolinha canal={c.canal} />}
                    <span className="truncate max-w-[22rem]" title={c.campanha}>{c.campanha}</span>
                  </span>
                </td>
                <td style={corTexto2}>{c.site ?? "—"}</td>
                <td className="text-right tabular-nums">{fmtNum(c.entradas)}</td>
                <td className="text-right tabular-nums">{fmtNum(c.pessoas)}</td>
                <td className="text-right tabular-nums">{fmtNum(c.recadastros)}</td>
                <td className="text-right font-semibold tabular-nums">{fmtNum(c.matriculas)}</td>
                <td className="text-right tabular-nums">{c.pessoas ? fmtPct(c.matriculas / c.pessoas) : "—"}</td>
              </tr>
            ))}
            {!lista.length && <tr><td colSpan={7} className="py-3 text-xs" style={corTexto2}>Nenhuma campanha.</td></tr>}
          </tbody>
        </table>
      </div>
      <p className="text-xs" style={corTexto2}>
        Campanha com 0 entradas e matrícula: a pessoa entrou antes do período (ou pelo WhatsApp/Meta) e se matriculou dentro dele.
      </p>
    </Cartao>
  );
}

function Qualidade({ q, k }: { q: Rastreio["qualidade"]; k: Rastreio["kpis"] }) {
  const itens: { id: string; texto: string; n: number; dica: string }[] = [
    { id: "fora-crm", texto: "Pessoas sem lead no CRM com o mesmo telefone", n: q.pessoas_fora_do_crm, dica: "Telefone digitado diferente, ou lead criado fora do Pipeline Principal." },
    { id: "utm-repetida", texto: "Entradas com UTM repetida (ex.: google_cruzeiroead,google_cruzeiroead)", n: q.utm_repetida, dica: "O site manda o parâmetro duas vezes. O painel corrige, mas vale ajustar no site." },
    { id: "sem-site", texto: "Entradas sem site identificado", n: q.sem_site, dica: q.origem_desde ? `A origem do formulário só vem desde ${fmtData(q.origem_desde.slice(0, 10))}.` : "A origem do formulário ainda não chegou." },
    { id: "google-sem-gclid", texto: "Google pelo utm_source, mas sem gclid", n: q.google_sem_gclid, dica: "Sem gclid não dá para ligar ao clique no Google Ads." },
    { id: "sem-telefone", texto: "Entradas sem telefone válido", n: q.sem_telefone, dica: "Não dá para ligar ao CRM." },
  ];
  return (
    <Cartao titulo="Qualidade do rastreio" icone="rule" testid="rastreio-qualidade">
      <ul className="flex flex-col divide-y" style={borda}>
        {itens.map((i) => (
          <li key={i.id} className="py-2 flex items-start justify-between gap-4" style={borda} data-testid={`rastreio-q-${i.id}`}>
            <span className="flex flex-col">
              <span className="text-sm">{i.texto}</span>
              <span className="text-xs" style={corTexto2}>{i.dica}</span>
            </span>
            <span className="text-sm font-semibold tabular-nums shrink-0" style={{ color: i.n ? "var(--text-primary)" : "var(--positivo)" }}>
              {fmtNum(i.n)}
              {(i.id === "fora-crm" && k.pessoas) ? <span className="font-normal" style={corTexto2}> ({fmtPct(i.n / k.pessoas)})</span> : null}
            </span>
          </li>
        ))}
      </ul>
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

function CliquesWhatsappCartao({ c, canais }: { c: CliquesWhatsapp; canais: { chave: string; rotulo: string; cor: string }[] }) {
  if (!c.disponivel) {
    return (
      <Cartao titulo="Cliques no WhatsApp dos sites" icone="chat" testid="rastreio-whats">
        <Indisponivel rotulo="Cliques" motivo={c.motivo} testid="rastreio-whats-indisponivel" />
      </Cartao>
    );
  }
  const pilhas: PilhaDia[] = c.por_dia.map((p) => ({ rotulo: ddmm(p.dia), valores: { google: p.google, meta: p.meta, outras: p.outras, organico: p.organico } }));
  return (
    <Cartao titulo="Cliques no WhatsApp dos sites" icone="chat" acao={<Legenda />} testid="rastreio-whats">
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <div><div className="text-xs" style={corTexto2}>Cliques no botão</div><div className="text-2xl font-bold tabular-nums" data-testid="rastreio-whats-total">{fmtNum(c.total)}</div></div>
        <div>
          <div className="text-xs" style={corTexto2}>Mandaram mensagem</div>
          <div className="text-2xl font-bold tabular-nums" data-testid="rastreio-whats-conversaram">{c.conversaram == null ? "—" : fmtPct(c.pct_conversaram)}</div>
          <div className="text-xs" style={corTexto2}>{c.conversaram == null ? "sem a tabela ref-falou" : `${fmtNum(c.conversaram)} cliques viraram conversa`}</div>
        </div>
        <div>
          <div className="text-xs" style={corTexto2}>Com campanha</div>
          <div className="text-2xl font-bold tabular-nums" data-testid="rastreio-whats-campanha">{fmtPct(c.pct_com_campanha)}</div>
          <div className="text-xs" style={corTexto2}>{fmtNum(c.com_campanha)} cliques · o resto é orgânico</div>
        </div>
      </div>
      <div className="h-48">
        {pilhas.length
          ? <BarrasEmpilhadas dias={pilhas} canais={canais} descricao="Cliques no WhatsApp por dia, empilhados por canal" />
          : <p className="text-xs" style={corTexto2}>Nenhum clique no período.</p>}
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <MiniTabela titulo="Por campanha" testid="rastreio-whats-campanhas"
          linhas={c.por_campanha.map((x) => ({ chave: `${x.campanha}|${x.canal}`, rotulo: x.campanha, canal: x.canal, cliques: x.cliques, conversaram: x.conversaram }))} />
        <MiniTabela titulo="Por página" testid="rastreio-whats-paginas"
          linhas={c.por_pagina.map((x) => ({ chave: x.pagina, rotulo: x.pagina, cliques: x.cliques, conversaram: x.conversaram }))} />
        <MiniTabela titulo="Por site" testid="rastreio-whats-sites"
          linhas={c.por_site.map((x) => ({ chave: x.site, rotulo: x.site, cliques: x.cliques, conversaram: x.conversaram }))} />
      </div>
      <p className="text-xs" style={corTexto2} data-testid="rastreio-whats-nota">
        {c.desde ? `Cliques registrados desde ${fmtData(c.desde.slice(0, 10))}. ` : ""}
        Canal pela utm do clique (ou a guardada pelo site), gclid/gbraid = Google, fbclid/fbc = Meta.
        {c.ligado_a_matricula
          ? " Cliques de quem conversou entram nas matrículas pelo último toque."
          : " Os cliques ainda não entram nas matrículas: o clique não traz telefone e a tabela ref-falou não guarda o contato."}
      </p>
    </Cartao>
  );
}

export function AbaRastreio() {
  const [dias, setDias] = useState(30);
  const [datas, setDatas] = useState<Intervalo>(SEM_INTERVALO);
  const escolhido = !!(datas.ini || datas.fim);
  const q = useQuery({
    queryKey: ["camp-midia", "rastreio", dias, datas.ini, datas.fim],
    queryFn: () => api<Rastreio>(`/api/campanhas-midia/rastreio?dias=${dias}${qsIntervalo(datas, "&")}`),
  });
  const d = q.data;
  const canais = useMemo(() => CANAIS_RASTREIO.map((c) => ({ chave: c, ...infoOrigem(c) })), []);
  const pilhas = useMemo<PilhaDia[]>(() => (d?.por_dia ?? []).map((p) => ({ rotulo: ddmm(p.dia), valores: { google: p.google, meta: p.meta, outras: p.outras, organico: p.organico } })), [d]);

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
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
        {d && (
          <p className="text-xs ml-auto" style={corTexto2} data-testid="rastreio-periodo">
            Formulários enviados de {fmtData(d.periodo.ini)} a {fmtData(d.periodo.fim)} · último recebido {fmtDataHora(d.atualizado.ultima_entrada)}
          </p>
        )}
      </div>

      {q.isLoading && <EsqueletoAba />}
      {q.isError && <Erro e={q.error} />}
      {d && (
        <>
          <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
            <Kpi rotulo="Formulários enviados" icone="edit_note" valor={fmtNum(d.kpis.entradas)} sub={`${fmtNum(d.kpis.recadastros)} são recadastros`} testid="rastreio-kpi-entradas" />
            <Kpi rotulo="Pessoas" icone="person" valor={fmtNum(d.kpis.pessoas)} sub="telefones diferentes" testid="rastreio-kpi-pessoas" />
            <Kpi rotulo="Com campanha" icone="ads_click" valor={fmtPct(d.kpis.pct_rastreadas)} sub={`${fmtNum(d.kpis.rastreadas)} entradas rastreadas`} testid="rastreio-kpi-rastreadas" destaque="var(--canal-google)" />
            <Kpi rotulo="Encontradas no CRM" icone="link" valor={fmtPct(d.kpis.pct_no_crm)} sub={`${fmtNum(d.kpis.pessoas_no_crm)} pessoas pelo telefone`} testid="rastreio-kpi-crm" />
            <Kpi rotulo="Matrículas no período" icone="school" valor={fmtNum(d.atribuicao.total)} sub={`${fmtNum(d.atribuicao.passou_site)} passaram por formulário`} testid="rastreio-kpi-matriculas" />
          </div>

          <Cartao titulo="Formulários por dia e canal" icone="bar_chart" acao={<Legenda />}>
            <div className="h-64">
              {pilhas.length
                ? <BarrasEmpilhadas dias={pilhas} canais={canais} descricao="Formulários enviados por dia, empilhados por canal" />
                : <p className="text-xs" style={corTexto2}>Nenhuma entrada no período.</p>}
            </div>
          </Cartao>

          {d.cliques_whatsapp && <CliquesWhatsappCartao c={d.cliques_whatsapp} canais={canais} />}

          <Atribuicao a={d.atribuicao} />
          <TabelaSites itens={d.por_site} />
          <TabelaCampanhas itens={d.por_campanha} />
          <Qualidade q={d.qualidade} k={d.kpis} />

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
