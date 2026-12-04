import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { hojeIso, somarDias } from "../datas";
import { GraficoMensagens, GraficoTopicos } from "./ia-comercial/Graficos";
import {
  COR_TOPICO,
  type Execucao,
  type Linha,
  PALETA_RESERVA,
  ROTULOS_TOOL,
  SUPABASE_KEY,
  agruparErros,
  brl,
  componentes,
  contarTools,
  contarTopicos,
  custoExecucao,
  inteiro,
  mensagensPorDia,
  paraExecucao,
  tempoRelativo,
  tokensCurto,
  urlMensagens,
} from "./ia-comercial/calculo";

/**
 * IA Comercial (página `ia_comercial`), monitoramento do agente de IA. Como a tela antiga
 * (templates/partials/_ia_comercial.html + static/js/ia_comercial.js), lê direto do Supabase
 * (REST, tabela `mensagens_ia`, chave anônima pública que já ia na página antiga), sem rota do Flask:
 * `GET .../mensagens_ia?select=...&created_at=gte.<ini>T00:00:00&created_at=lte.<fim>T23:59:59.999&order=created_at.desc&limit=500`.
 * Consulta ao abrir, ao trocar atalho ou data e em "Atualizar". Nenhuma atualização automática.
 */

const PRESETS = [
  { dias: 0, rotulo: "Hoje" },
  { dias: 7, rotulo: "7 dias" },
  { dias: 15, rotulo: "15 dias" },
  { dias: 30, rotulo: "30 dias" },
];

async function lerMensagens(ini: string, fim: string, signal?: AbortSignal): Promise<Execucao[]> {
  const r = await fetch(urlMensagens(ini, fim), { signal, headers: { apikey: SUPABASE_KEY, Authorization: `Bearer ${SUPABASE_KEY}` } });
  if (!r.ok) throw new Error(`Não consegui acessar a tabela mensagens_ia (HTTP ${r.status}). A leitura pública foi fechada em 04/12 (tela aposentada); para voltar a usar, leve a leitura para o servidor.`);
  const linhas = (await r.json()) as Linha[];
  return (Array.isArray(linhas) ? linhas : []).map(paraExecucao);
}

const dataBr = (iso: string) => (iso ? iso.split("-").reverse().join("/") : "—");
function quando(iso: string | null | undefined): string {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" });
  } catch {
    return String(iso);
  }
}

export function IaComercial() {
  const [ini, setIni] = useState(() => somarDias(hojeIso(), -6));
  const [fim, setFim] = useState(() => hojeIso());
  const [preset, setPreset] = useState<number | null>(7);
  const [verTodos, setVerTodos] = useState(false);
  const [aberta, setAberta] = useState<Execucao | null>(null);
  const painelErros = useRef<HTMLDivElement>(null);

  const q = useQuery({
    queryKey: ["ia-comercial", ini, fim],
    placeholderData: keepPreviousData,
    queryFn: ({ signal }) => lerMensagens(ini, fim, signal),
  });
  const execs = useMemo(() => (q.isError ? [] : (q.data ?? [])), [q.data, q.isError]);

  function aplicarPreset(dias: number) {
    const hoje = hojeIso();
    setIni(dias === 0 ? hoje : somarDias(hoje, -(dias - 1)));
    setFim(hoje);
    setPreset(dias);
  }

  const kpis = useMemo(() => {
    let tokens = 0;
    let custo = 0;
    let dur = 0;
    let durN = 0;
    let erros = 0;
    for (const e of execs) {
      tokens += Number(e.usage?.total_tokens) || 0;
      custo += custoExecucao(e);
      if (e.totalDurationMs != null && !Number.isNaN(Number(e.totalDurationMs))) {
        dur += Number(e.totalDurationMs);
        durN++;
      }
      if (e.error) erros++;
    }
    const total = execs.length;
    return { total, tokens, custo, media: durN ? dur / durN / 1000 : 0, erros, pct: total ? (erros / total) * 100 : 0 };
  }, [execs]);
  const comps = useMemo(() => componentes(execs), [execs]);
  const totalCusto = comps.reduce((s, c) => s + c.custo, 0);
  const erros = useMemo(() => agruparErros(execs), [execs]);
  const dias = useMemo(() => mensagensPorDia(execs, ini, fim), [execs, ini, fim]);
  const topicos = useMemo(() => contarTopicos(execs), [execs]);
  const totalTopicos = topicos.reduce((s, [, n]) => s + n, 0);
  const corTopico = (label: string, i: number) => COR_TOPICO[label] || PALETA_RESERVA[i % PALETA_RESERVA.length];
  const tools = useMemo(() => contarTools(execs), [execs]);
  const totalTools = tools.reduce((s, [, n]) => s + n, 0);
  const rotulosDias = useMemo(() => dias.map((d) => d.rotulo), [dias]);
  const valoresDias = useMemo(() => dias.map((d) => d.total), [dias]);
  const rotulosTop = useMemo(() => topicos.map(([l]) => l), [topicos]);
  const valoresTop = useMemo(() => topicos.map(([, n]) => n), [topicos]);
  const coresTop = useMemo(() => topicos.map(([l], i) => COR_TOPICO[l] || PALETA_RESERVA[i % PALETA_RESERVA.length]), [topicos]);

  // Fecha o modal com Esc.
  useEffect(() => {
    if (!aberta) return;
    const f = (e: KeyboardEvent) => e.key === "Escape" && setAberta(null);
    document.addEventListener("keydown", f);
    return () => document.removeEventListener("keydown", f);
  }, [aberta]);

  const mute = { color: "var(--text-muted)" };
  const banner = erros.ultimas24h.length;
  const trilha = { background: "var(--surface-variant)" };
  const cartoes: { icone: string; titulo: string; valor: string; sub: string }[] = [
    { icone: "chat", titulo: "Mensagens", valor: inteiro(kpis.total), sub: "" },
    { icone: "bolt", titulo: "Tokens usados", valor: tokensCurto(kpis.tokens), sub: "Total de tokens consumidos" },
    { icone: "attach_money", titulo: "Custo estimado", valor: brl(kpis.custo), sub: "Soma de todos os componentes" },
    { icone: "schedule", titulo: "Tempo médio", valor: `${kpis.media.toFixed(1)}s`, sub: "" },
    { icone: "warning", titulo: "Erros", valor: inteiro(kpis.erros), sub: kpis.total ? `${kpis.pct.toFixed(1)}% do total` : "" },
  ];

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <div className="flex items-center justify-between gap-4 flex-wrap">
        <p className="text-xs uppercase tracking-widest" style={mute}>
          Acompanhe o desempenho do agente em tempo real
        </p>
        <button type="button" className="controle controle-primario" disabled={q.isFetching} onClick={() => void q.refetch()}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>
            refresh
          </span>
          Atualizar
        </button>
      </div>

      {q.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {(q.error as Error).message || "Erro ao buscar dados."}
        </p>
      )}

      <div className="cartao p-5 flex flex-wrap gap-3 items-end">
        <div className="flex items-center gap-1.5 p-1 rounded-lg" style={{ background: "var(--bg-elevated)" }} role="group" aria-label="Período">
          {PRESETS.map((p) => (
            <button key={p.dias} type="button" className={preset === p.dias ? "controle controle-primario" : "controle"} aria-pressed={preset === p.dias} onClick={() => aplicarPreset(p.dias)}>
              {p.rotulo}
            </button>
          ))}
        </div>
        <label className="text-xs font-semibold uppercase tracking-wider flex flex-col gap-1.5" style={mute}>
          Data inicial
          <input
            type="date"
            className="controle w-[150px]"
            value={ini}
            onChange={(e) => {
              setIni(e.target.value);
              setPreset(null);
            }}
          />
        </label>
        <label className="text-xs font-semibold uppercase tracking-wider flex flex-col gap-1.5" style={mute}>
          Data final
          <input
            type="date"
            className="controle w-[150px]"
            value={fim}
            onChange={(e) => {
              setFim(e.target.value);
              setPreset(null);
            }}
          />
        </label>
        <div className="ml-auto text-right">
          <p className="text-[11px] uppercase tracking-wider font-semibold" style={mute} data-ia="periodo">
            {dataBr(ini)} — {dataBr(fim)}
          </p>
          <p className="text-sm font-bold" data-ia="total">
            {inteiro(execs.length)} {execs.length === 1 ? "mensagem" : "mensagens"}
          </p>
        </div>
      </div>

      {banner > 0 && (
        <button
          type="button"
          className="text-left rounded-2xl border px-5 py-4 flex items-center gap-3 hover:opacity-90"
          style={{ borderColor: "var(--negativo)", color: "var(--negativo)", background: "var(--bg-card)" }}
          onClick={() => painelErros.current?.scrollIntoView({ behavior: "smooth", block: "start" })}
          data-ia="banner"
        >
          <span className="material-symbols-outlined" aria-hidden>
            error
          </span>
          <span className="text-sm font-semibold">
            {`Atenção: ${banner} erro${banner === 1 ? "" : "s"} nas últimas 24h.`}
            {erros.dominante ? ` Padrão dominante: "${erros.dominante[0].length > 80 ? erros.dominante[0].slice(0, 80) + "…" : erros.dominante[0]}" (${erros.dominante[1]}× nas últimas 24h).` : ""} Veja detalhes abaixo.
          </span>
        </button>
      )}

      <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-5 gap-4">
        {cartoes.map((c) => (
          <div key={c.titulo} className="cartao p-5" data-kpi={c.titulo}>
            <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wider mb-3" style={mute}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>
                {c.icone}
              </span>
              {c.titulo}
            </div>
            <p className="text-3xl font-black tabular-nums" data-valor>
              {c.valor}
            </p>
            {c.sub && (
              <p className="text-xs mt-1" style={mute}>
                {c.sub}
              </p>
            )}
          </div>
        ))}
      </div>

      <div className="cartao p-6">
        <div className="flex items-center justify-between gap-2 mb-5">
          <h3 className="text-base font-bold flex items-center gap-2">
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--positivo)" }}>
              attach_money
            </span>
            Custo por componente
          </h3>
          <span className="text-xs" style={mute} data-ia="custo-total">
            {brl(totalCusto)} no total
          </span>
        </div>
        <ul className="space-y-4">
          {comps.map((c) => {
            const pct = totalCusto > 0 ? (c.custo / totalCusto) * 100 : 0;
            return (
              <li key={c.chave} data-componente={c.chave}>
                <div className="flex items-center justify-between gap-3 mb-1.5">
                  <div className="flex items-center gap-2 min-w-0">
                    <span className="material-symbols-outlined text-[18px]" aria-hidden style={{ color: `var(${c.cor})` }}>
                      {c.icone}
                    </span>
                    <span className="text-sm font-semibold">{c.rotulo}</span>
                    <span className="text-xs truncate" style={mute}>
                      {c.modelos.length ? c.modelos.map(([m, t]) => `${m} · ${inteiro(t)} tokens`).join(" · ") : "—"}
                    </span>
                  </div>
                  <div className="flex items-center gap-2 shrink-0">
                    <span className="text-sm font-bold tabular-nums">{brl(c.custo)}</span>
                    <span className="text-xs tabular-nums" style={mute}>
                      {pct.toFixed(1)}%
                    </span>
                  </div>
                </div>
                <div className="h-1.5 rounded-full overflow-hidden" style={trilha}>
                  <div className="h-full rounded-full" style={{ width: `${pct.toFixed(2)}%`, background: `var(${c.cor})` }} />
                </div>
              </li>
            );
          })}
        </ul>
      </div>

      <div ref={painelErros} className="cartao p-6">
        <div className="flex items-center justify-between gap-2 mb-5">
          <h3 className="text-base font-bold flex items-center gap-2">
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--negativo)" }}>
              report
            </span>
            Últimos erros
          </h3>
          <span className="text-xs" style={mute} data-ia="erros-total">
            {erros.naJanela.length} no período
          </span>
        </div>
        {erros.naJanela.length === 0 ? (
          <p className="text-center py-10 text-sm" style={mute}>
            Nenhum erro na janela selecionada.
          </p>
        ) : (
          <>
            {erros.grupos.map((g) => (
              <div key={g.impressao} className="rounded-xl border p-4 mb-3" style={{ borderColor: "var(--border)", background: "var(--bg-card)" }} data-grupo-erro>
                <pre className="erro-pre">{g.exemplo.error}</pre>
                <div className="flex items-center justify-between gap-3 mt-3">
                  <p className="text-xs" style={mute}>
                    <span className="font-semibold" style={{ color: "var(--text-primary)" }}>
                      {g.contagem}
                    </span>{" "}
                    ocorrência{g.contagem === 1 ? "" : "s"} · última {tempoRelativo(g.ultima)}
                  </p>
                  <button type="button" className="text-xs font-semibold" style={{ color: "var(--primary)" }} onClick={() => setAberta(g.exemplo)}>
                    Ver execução
                  </button>
                </div>
              </div>
            ))}
            <button type="button" className="text-xs font-semibold flex items-center gap-1 mt-5" style={{ color: "var(--primary)" }} onClick={() => setVerTodos((v) => !v)}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>
                {verTodos ? "remove" : "add"}
              </span>
              {verTodos ? "Ocultar" : `Ver todos os ${erros.naJanela.length} erros`}
            </button>
            {verTodos && (
              <div className="mt-4 space-y-3" data-todos-erros>
                {erros.naJanela.map((e) => (
                  <div key={String(e.id)} className="rounded-xl border p-4" style={{ borderColor: "var(--border)", background: "var(--bg-card)" }}>
                    <div className="flex items-center justify-between gap-3 mb-2">
                      <p className="text-xs" style={mute}>
                        <span className="font-semibold" style={{ color: "var(--text-primary)" }}>
                          {quando(e.timestamp)}
                        </span>
                        {e.userMessage ? (
                          <>
                            {" · "}
                            <span className="italic">
                              {String(e.userMessage).slice(0, 120)}
                              {String(e.userMessage).length > 120 ? "…" : ""}
                            </span>
                          </>
                        ) : null}
                      </p>
                      <button type="button" className="text-xs font-semibold" style={{ color: "var(--primary)" }} onClick={() => setAberta(e)}>
                        Ver execução
                      </button>
                    </div>
                    <pre className="erro-pre">{e.error}</pre>
                  </div>
                ))}
              </div>
            )}
          </>
        )}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="cartao p-6">
          <h3 className="text-base font-bold flex items-center gap-2 mb-5">
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--grafico-total)" }}>
              trending_up
            </span>
            Mensagens por dia
          </h3>
          <div className="h-[260px]">
            <GraficoMensagens rotulos={rotulosDias} valores={valoresDias} descricao="Mensagens por dia no período selecionado" />
          </div>
        </div>
        <div className="cartao p-6">
          <h3 className="text-base font-bold flex items-center gap-2 mb-5">
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--aviso)" }}>
              sell
            </span>
            Tópicos mais pedidos
          </h3>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4 items-center">
            <div className="relative h-[220px]">
              {topicos.length > 0 && <GraficoTopicos rotulos={rotulosTop} valores={valoresTop} cores={coresTop} descricao="Tópicos mais pedidos ao agente" />}
              <div className="absolute inset-0 flex flex-col items-center justify-center pointer-events-none">
                <p className="text-2xl font-black tabular-nums" data-ia="topicos-total">
                  {topicos.length}
                </p>
                <p className="text-[10px] uppercase tracking-widest" style={mute}>
                  tópicos
                </p>
              </div>
            </div>
            <ul className="space-y-2 text-sm" aria-label="Legenda dos tópicos">
              {topicos.length === 0 && (
                <li className="text-sm" style={mute}>
                  Sem tópicos no período.
                </li>
              )}
              {topicos.map(([label, n], i) => {
                const c = corTopico(label, i);
                return (
                  <li key={label} className="flex items-center gap-2" data-topico={label}>
                    <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${c})` }} aria-hidden />
                    <span className="text-xs truncate flex-1">{label}</span>
                    <span className="text-xs font-bold tabular-nums">{inteiro(n)}</span>
                    <span className="text-[10px] font-semibold px-1.5 py-0.5 rounded-full border tabular-nums" style={{ color: `var(${c})`, borderColor: `var(${c})` }}>
                      {totalTopicos > 0 ? Math.round((n / totalTopicos) * 100) : 0}%
                    </span>
                  </li>
                );
              })}
            </ul>
          </div>
        </div>
      </div>

      <div className="cartao p-6">
        <div className="flex items-center justify-between gap-2 mb-5">
          <h3 className="text-base font-bold flex items-center gap-2">
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--grafico-6)" }}>
              build
            </span>
            Tools mais usadas
          </h3>
          <span className="text-xs" style={mute} data-ia="tools-total">
            {inteiro(totalTools)} chamada{totalTools === 1 ? "" : "s"}
          </span>
        </div>
        {totalTools === 0 ? (
          <p className="text-sm text-center py-6" style={mute}>
            Sem tools chamadas no período.
          </p>
        ) : (
          <ol className="space-y-3">
            {tools.map(([raw, n], idx) => {
              const pct = (n / totalTools) * 100;
              const cor = PALETA_RESERVA[idx % PALETA_RESERVA.length];
              return (
                <li key={raw} data-tool={raw}>
                  <div className="flex items-center justify-between gap-3 mb-1.5">
                    <div className="flex items-center gap-2 min-w-0">
                      <span className="text-xs font-bold tabular-nums w-5 text-right" style={mute}>
                        {idx + 1}
                      </span>
                      <span className="text-sm font-semibold truncate">{ROTULOS_TOOL[raw] || raw}</span>
                    </div>
                    <div className="flex items-center gap-2 shrink-0">
                      <span className="text-sm font-bold tabular-nums">{inteiro(n)}</span>
                      <span className="text-xs tabular-nums" style={mute}>
                        {pct.toFixed(1)}%
                      </span>
                    </div>
                  </div>
                  <div className="h-1.5 rounded-full overflow-hidden" style={trilha}>
                    <div className="h-full rounded-full" style={{ width: `${pct.toFixed(2)}%`, background: `var(${cor})` }} />
                  </div>
                </li>
              );
            })}
          </ol>
        )}
      </div>

      {aberta && (
        <div className="fixed inset-0 z-[9999] flex items-center justify-center p-4" style={{ background: "rgba(0,0,0,.5)" }} onClick={() => setAberta(null)}>
          <div role="dialog" aria-modal="true" aria-labelledby="ia-exec-titulo" className="cartao w-full max-w-3xl max-h-[85vh] flex flex-col" onClick={(e) => e.stopPropagation()}>
            <div className="flex items-center justify-between p-5 border-b" style={{ borderColor: "var(--border)" }}>
              <div>
                <h3 id="ia-exec-titulo" className="text-base font-bold">
                  Execução {String(aberta.id)}
                </h3>
                <p className="text-xs mt-0.5" style={mute}>
                  {quando(aberta.timestamp)} · {aberta.model || "—"}
                  {aberta.error ? " · ERRO" : ""}
                </p>
              </div>
              <button type="button" aria-label="Fechar" className="text-2xl leading-none" style={mute} onClick={() => setAberta(null)}>
                &times;
              </button>
            </div>
            <div className="overflow-auto p-5 flex-1">
              <pre className="erro-pre" style={{ maxHeight: "none" }} data-exec-json>
                {JSON.stringify(aberta, null, 2)}
              </pre>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
