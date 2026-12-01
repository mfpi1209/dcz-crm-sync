import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { hojeIso, somarDias } from "../datas";
import { GraficoOrigens } from "./campanhas-meta/GraficoOrigens";
import { type Contagem, type ItemInsight, type Origem, type Parte, type Resposta, type Tom, filtrar, fmtNum, metricas, montar, rotuloOrigem, tipoCampanha, vazio } from "./campanhas-meta/calculo";

/**
 * Campaign Performance (página `meta-campaigns`). Mesmas rotas da tela antiga
 * (templates/partials/_meta_campaigns.html + static/js/meta_campaigns.js):
 * `GET /api/meta/campaigns?from&to`, `/api/google/campaigns?from&to` e `/api/sem-campanha/leads?from&to`.
 * Origem "Todos" chama as três juntas; as outras, só a escolhida. Consulta ao abrir, ao trocar origem
 * ou data, nos atalhos e em "Atualizar". Sem polling. Só leitura.
 */
const ORIGENS: { valor: Origem; rotulo: string }[] = [
  { valor: "ambos", rotulo: "Todos" },
  { valor: "meta", rotulo: "Apenas Meta" },
  { valor: "google", rotulo: "Apenas Google" },
  { valor: "sem-campanha", rotulo: "Sem Campanha" },
];
const COR_TOM: Record<Tom, string> = { ok: "var(--positivo)", aviso: "var(--aviso)", erro: "var(--negativo)", fraco: "var(--text-secondary)" };
const ORIGENS_GRAFICO = [
  { rotulo: "Meta Ads", cor: "--grafico-novos", chave: "meta" as const },
  { rotulo: "Google Ads", cor: "--grafico-4", chave: "google" as const },
  { rotulo: "Sem Campanha", cor: "--grafico-6", chave: "semCampanha" as const },
];

async function ler(url: string): Promise<Parte> {
  try {
    return { dados: await api<Resposta>(url), erro: null };
  } catch (e) {
    return { dados: null, erro: e instanceof Error && e.message ? e.message : "Falha ao carregar" };
  }
}

async function carregar(origem: Origem, de: string, ate: string) {
  const p = new URLSearchParams({ from: de, to: ate }).toString();
  if (origem === "meta") return montar(origem, { meta: await ler(`/api/meta/campaigns?${p}`) });
  if (origem === "google") return montar(origem, { google: await ler(`/api/google/campaigns?${p}`) });
  if (origem === "sem-campanha") return montar(origem, { sem: await ler(`/api/sem-campanha/leads?${p}`) });
  const [meta, google, sem] = await Promise.all([ler(`/api/meta/campaigns?${p}`), ler(`/api/google/campaigns?${p}`), ler(`/api/sem-campanha/leads?${p}`)]);
  return montar(origem, { meta, google, sem });
}

function Cartao({ rotulo, cor, children, sub }: { rotulo: string; cor: string; children: React.ReactNode; sub?: React.ReactNode }) {
  return (
    <div className="cartao p-4" style={{ borderLeft: `4px solid ${cor}` }}>
      <div className="text-[11px] font-bold uppercase" style={{ color: "var(--text-secondary)" }}>{rotulo}</div>
      <div className="text-3xl font-extrabold" data-testid={`card-${rotulo}`}>{children}</div>
      {sub !== undefined && <div className="text-xs mt-1" style={{ color: "var(--text-secondary)" }}>{sub}</div>}
    </div>
  );
}

function ListaBarras({ itens, total, sufixo, rotulo }: { itens?: ItemInsight[]; total: number; sufixo?: (i: ItemInsight) => string; rotulo: string }) {
  return (
    <div>
      <p className="text-[11px] font-bold uppercase mb-2" style={{ color: "var(--text-secondary)" }}>{rotulo}</p>
      {!itens?.length ? (
        <p className="text-xs" style={{ color: "var(--text-secondary)" }}>Sem dados no período.</p>
      ) : (
        <div className="flex flex-col gap-2">
          {(() => {
            const valor = (i: ItemInsight) => i.n ?? i.matriculas ?? 0;
            const max = Math.max(...itens.map(valor), 1);
            return itens.map((i, k) => {
              const n = valor(i);
              return (
                <div key={k}>
                  <div className="flex items-baseline justify-between gap-2 text-xs">
                    <span className="truncate" title={i.nome}>{i.nome}</span>
                    <span className="shrink-0" style={{ color: "var(--text-secondary)" }}>
                      {n}
                      {sufixo ? sufixo(i) : total ? ` · ${((n / total) * 100).toFixed(0)}%` : ""}
                    </span>
                  </div>
                  <div className="w-full h-1 mt-1 rounded-full overflow-hidden" style={{ background: "var(--border)" }}>
                    <div className="h-full rounded-full" style={{ width: `${(n / max) * 100}%`, background: "var(--grafico-4)" }} />
                  </div>
                </div>
              );
            });
          })()}
        </div>
      )}
    </div>
  );
}

function Pizza({ titulo, contagem, comSem }: { titulo: string; contagem: Contagem; comSem: boolean }) {
  // "Sem Campanha" não entra na pizza de Total (não são leads de campanha); em Ganhos e Perdidos entra.
  const itens = ORIGENS_GRAFICO.filter((o) => comSem || o.chave !== "semCampanha");
  const valores = itens.map((o) => contagem[o.chave] || 0);
  const total = valores.reduce((a, b) => a + b, 0);
  return (
    <div className="flex flex-col items-center gap-3">
      <p className="text-xs font-bold uppercase" style={{ color: "var(--text-secondary)" }}>{titulo}</p>
      <div style={{ width: 220, height: 220 }}>
        <GraficoOrigens rotulos={itens.map((o) => o.rotulo)} valores={valores} cores={itens.map((o) => o.cor)} descricao={`${titulo} por origem`} />
      </div>
      <div className="w-full flex flex-col gap-1">
        {itens.map((o, i) => (
          <div key={o.chave} className="flex items-center gap-2 text-xs">
            <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${o.cor})` }} />
            <span className="font-medium">{o.rotulo}</span>
            <span className="ml-auto" style={{ color: "var(--text-secondary)" }}>{total > 0 ? `${valores[i]} (${((valores[i] / total) * 100).toFixed(1)}%)` : "0 (—)"}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

export function CampanhasMeta() {
  const [origem, setOrigem] = useState<Origem>("ambos");
  const [de, setDe] = useState(() => hojeIso());
  const [ate, setAte] = useState(() => hojeIso());
  const [tipo, setTipo] = useState("");
  const [campanha, setCampanha] = useState("");
  const [busca, setBusca] = useState("");
  const [graficosAbertos, setGraficosAbertos] = useState(false);

  const q = useQuery({
    queryKey: ["campanhas-meta", origem, de, ate],
    queryFn: () => carregar(origem, de, ate),
    placeholderData: keepPreviousData,
  });
  const res = q.data ?? vazio();
  const carregando = q.isFetching;

  // Como a tela antiga: a cada carga as listas de formato e campanha são refeitas e voltam para "Todos".
  useEffect(() => {
    setTipo("");
    setCampanha("");
  }, [q.dataUpdatedAt]);

  const tipos = useMemo(() => [...new Set(res.campanhas.map((c) => tipoCampanha(c.utm_campaign)))].filter(Boolean), [res]);
  const nomes = useMemo(() => [...new Set(res.campanhas.map((c) => c.utm_campaign))].filter(Boolean) as string[], [res]);
  const lista = useMemo(() => filtrar(res.campanhas, tipo, campanha, busca), [res, tipo, campanha, busca]);
  const m = useMemo(() => metricas(lista, res.insights), [lista, res.insights]);
  const k = res.insights?.kpis;
  const hoje = hojeIso();

  function atalho(t: "hoje" | "7d" | "mes") {
    setAte(hoje);
    setDe(t === "7d" ? somarDias(hoje, -6) : t === "mes" ? `${hoje.slice(0, 8)}01` : hoje);
  }

  const rotuloCampo = "text-[11px] font-semibold uppercase block mb-1";
  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Rastreamento de leads e conversões por campanha.</p>

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Cartao rotulo="Total Leads" cor="var(--grafico-novos)" sub={m.total ? `criados no período · ${fmtNum(m.novos)} em aberto` : "criados no período"}>{m.total}</Cartao>
        <Cartao rotulo="Leads Ganhos" cor="var(--positivo)" sub="card em Ganho no CRM">
          {m.ganhos} <span className="text-sm font-semibold" style={{ color: "var(--text-secondary)" }}>({m.ganhosPct}%)</span>
        </Cartao>
        <Cartao rotulo="Leads Perdidos" cor="var(--negativo)" sub="card em Perdido no CRM">
          {m.perdidos} <span className="text-sm font-semibold" style={{ color: "var(--text-secondary)" }}>({m.perdidosPct}%)</span>
        </Cartao>
        <Cartao rotulo="Vendas Google" cor="var(--grafico-4)" sub={m.vendas ? m.vendas.sub : "aparece na origem Todos ou Google"}>
          {m.vendas ? m.vendas.matriculas : "—"} <span className="text-sm font-semibold" style={{ color: "var(--text-secondary)" }}>{m.vendas?.conv}</span>
        </Cartao>
      </div>

      <div className="cartao p-4 flex flex-col gap-3">
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 items-end">
          <label className={rotuloCampo} style={{ color: "var(--text-secondary)" }} title="De onde veio o lead: anúncio Meta, anúncio Google ou sem campanha">
            Origem
            <select className="controle w-full mt-1" value={origem} onChange={(e) => setOrigem(e.target.value as Origem)}>
              {ORIGENS.map((o) => <option key={o.valor} value={o.valor}>{o.rotulo}</option>)}
            </select>
          </label>
          <label className={rotuloCampo} style={{ color: "var(--text-secondary)" }} title="Formato do anúncio (vídeo, imagem, carrossel), lido do nome da campanha">
            Formato
            <select className="controle w-full mt-1" value={tipo} onChange={(e) => setTipo(e.target.value)}>
              <option value="">Todos os Tipos</option>
              {tipos.map((t) => <option key={t} value={t}>{t}</option>)}
            </select>
          </label>
          <label className={rotuloCampo} style={{ color: "var(--text-secondary)" }} title="Mostra só uma campanha (o utm_campaign do anúncio)">
            Campanha
            <select className="controle w-full mt-1" value={campanha} onChange={(e) => setCampanha(e.target.value)}>
              <option value="">Todas as Campanhas</option>
              {nomes.map((n) => <option key={n} value={n}>{n}</option>)}
            </select>
          </label>
          <div title="Leads: dia em que o lead foi criado. Vendas: dia da matrícula">
            <span className={rotuloCampo} style={{ color: "var(--text-secondary)" }}>Período</span>
            <div className="flex flex-wrap gap-2 items-center">
              <input type="date" aria-label="De" className="controle" value={de} onChange={(e) => setDe(e.target.value || hoje)} />
              <input type="date" aria-label="Até" className="controle" value={ate} onChange={(e) => setAte(e.target.value || hoje)} />
              {([["hoje", "Hoje"], ["7d", "7 dias"], ["mes", "Mês"]] as const).map(([t, r]) => (
                <button key={t} type="button" className="controle" onClick={() => atalho(t)}>{r}</button>
              ))}
            </div>
          </div>
        </div>
        <div className="flex flex-wrap gap-3 items-center">
          <input className="controle flex-1 min-w-[12rem]" aria-label="Buscar campanhas" placeholder="Buscar campanhas..." value={busca} onChange={(e) => setBusca(e.target.value)} />
          <button type="button" className="controle controle-primario" disabled={carregando} onClick={() => void q.refetch()}>
            {carregando ? "Carregando..." : "Atualizar"}
          </button>
        </div>
        <div className="flex flex-wrap justify-between gap-2 text-sm">
          <p style={{ color: "var(--text-secondary)" }}>Mostrando <span className="font-semibold" data-testid="contagem">{lista.length}</span> campanhas</p>
          <p>Status: <span className="font-semibold" data-testid="status" style={{ color: COR_TOM[res.tom] }}>{q.isPending ? "—" : res.status}</span></p>
        </div>
        {res.erros.map((e) => (
          <p key={e} role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{e}</p>
        ))}
        <details className="text-xs" style={{ color: "var(--text-secondary)" }}>
          <summary className="cursor-pointer font-semibold">Como ler esta página</summary>
          <div className="mt-2 flex flex-col gap-1">
            <p><b>Origem:</b> de onde veio o lead. Meta, Google ou sem campanha (chegou sem UTM).</p>
            <p><b>Formato:</b> vídeo, imagem ou carrossel, lido do nome da campanha.</p>
            <p><b>Campanha:</b> mostra uma campanha só. A busca procura no nome, na fonte e na mídia.</p>
            <p><b>Período:</b> leads contam pelo dia em que foram criados; vendas, pelo dia da matrícula.</p>
            <p><b>Total, Ganhos e Perdidos:</b> pessoas que viraram lead no período e onde o card delas está hoje no CRM. O resto está em aberto.</p>
            <p><b>Lead Google:</b> cada pessoa conta uma vez (cadastro repetido não soma) e só entra quem veio com gclid ou UTM do Google.</p>
            <p><b>Atualização:</b> o status do card vem do espelho do Bwipo, que pode estar alguns minutos ou horas atrás do CRM.</p>
            <p><b>Vendas Google:</b> matrículas do período com gclid, ou seja, que vieram de um clique em anúncio Google.</p>
            <p><b>Por que Ganhos e Vendas não batem:</b> a venda pode ser de um lead criado antes do período, e às vezes a pessoa matricula sem o card ser movido para Ganho. Para venda, vale o número de Vendas Google.</p>
          </div>
        </details>
      </div>

      {k?.matriculas ? (
        <details className="cartao p-4">
          <summary className="cursor-pointer font-semibold text-sm">Vendas Google por campanha, curso e polo</summary>
          <div className="grid grid-cols-1 md:grid-cols-3 gap-6 mt-4">
            <ListaBarras rotulo="Campanhas" itens={res.insights?.top_campanhas} total={0} sufixo={(i) => ` · ${fmtNum(i.conv_pct, 1)}% de ${i.leads} leads`} />
            <ListaBarras rotulo="Cursos" itens={res.insights?.top_cursos} total={k.matriculas} />
            <ListaBarras rotulo="Polos" itens={res.insights?.top_polos} total={k.matriculas} />
          </div>
        </details>
      ) : null}

      {res.comparar && (
        <details className="cartao p-4" onToggle={(e) => setGraficosAbertos((e.currentTarget as HTMLDetailsElement).open)}>
          <summary className="cursor-pointer font-semibold text-sm">
            Comparar origens <span className="font-normal" style={{ color: "var(--text-secondary)" }}>· Meta, Google e sem campanha</span>
          </summary>
          {graficosAbertos && (
            <div className="grid grid-cols-1 md:grid-cols-3 gap-6 mt-4">
              <Pizza titulo="Total de Leads" contagem={res.contagens.total} comSem={false} />
              <Pizza titulo="Leads Ganhos" contagem={res.contagens.ganhos} comSem />
              <Pizza titulo="Leads Perdidos" contagem={res.contagens.perdidos} comSem />
            </div>
          )}
        </details>
      )}

      {lista.length > 0 && !carregando && (
        <details className="cartao p-4">
          <summary className="cursor-pointer font-semibold text-sm">
            Detalhe por campanha <span className="font-normal" style={{ color: "var(--text-secondary)" }}>· {lista.length} campanhas</span>
          </summary>
          <div className="overflow-x-auto mt-3">
            <table className="tabela-cartao w-full text-sm">
              <thead>
                <tr>
                  <th>Nome da Campanha</th>
                  <th>Tipo</th>
                  <th>Total</th>
                  <th>Em aberto</th>
                  <th>Ganhos</th>
                  <th>Perdidos</th>
                  <th title="Vendas com gclid ligadas ao lead da campanha (só Google)">Vendas Google</th>
                  <th title="Google: vendas / leads. Meta e Sem Campanha: ganhos / total">Taxa Conv. (%)</th>
                </tr>
              </thead>
              <tbody>
                {lista.map((c, i) => (
                  <tr key={`${c.utm_campaign}-${i}`}>
                    <td>
                      <div className="font-semibold">{c.utm_campaign || "Sem nome"}</div>
                      <div className="text-xs" style={{ color: "var(--text-secondary)" }}>{rotuloOrigem(c.utm_source)} • {c.utm_medium || ""}</div>
                    </td>
                    <td>{tipoCampanha(c.utm_campaign)}</td>
                    <td className="text-center font-bold">{c.total_funil}</td>
                    <td className="text-center font-bold" style={{ color: "var(--grafico-novos)" }}>{c.novos}</td>
                    <td className="text-center font-bold" style={{ color: "var(--positivo)" }}>{c.ganhos}</td>
                    <td className="text-center font-bold" style={{ color: "var(--negativo)" }}>{c.perdidos}</td>
                    <td className="text-center">{c.has_matriculas ? <b style={{ color: "var(--aviso)" }}>{c.matriculas}</b> : "—"}</td>
                    <td>
                      <div className="flex items-center gap-3">
                        <div className="flex-1 min-w-[5rem]">
                          <div className="text-xs mb-1" style={{ color: "var(--text-secondary)" }}>{c.has_matriculas ? "Lead → venda" : "Ganhos / total"}</div>
                          <div className="w-full h-1.5 rounded-full overflow-hidden" style={{ background: "var(--border)" }}>
                            <div className="h-full rounded-full" style={{ width: `${Math.min(c.conv_pct, 100)}%`, background: c.conv_pct > 5 ? "var(--positivo)" : c.conv_pct > 0 ? "var(--grafico-novos)" : "var(--text-secondary)" }} />
                          </div>
                        </div>
                        <span className="font-semibold min-w-[3.2rem] text-right">{c.conv_pct.toFixed(1)}%</span>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}

      {!carregando && lista.length === 0 && (
        <div className="cartao p-10 text-center">
          <p className="font-semibold">Nenhuma campanha encontrada</p>
          <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Ajuste os filtros ou clique em Atualizar</p>
        </div>
      )}
      {carregando && <p className="text-center py-4" style={{ color: "var(--text-secondary)" }}>Carregando dados...</p>}
    </div>
  );
}
