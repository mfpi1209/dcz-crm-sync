import { useMutation, useQueries, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { GraficoRisco } from "./intelligence/Risco";
import {
  COR_TIPO,
  CRUZAMENTOS,
  type Cruzamento,
  NIVEL_GRAD,
  NIVEL_POS,
  ROTULO_TIPO,
  TIPOS,
  URL_FILA,
  montarAlertas,
  n,
  pct,
  urlCompare,
  urlCross,
  urlExportCross,
  urlExportSemAva,
  urlLog,
  urlScores,
} from "./intelligence/calculo";

/**
 * Inteligência (página `intelligence`). Mesmas rotas da tela antiga (templates/partials/_intelligence.html +
 * static/js/intelligence.js), só leitura, mais duas ações que gravam: `POST /api/engagement/recalculate` e
 * `POST /api/comm/evaluate`. Ao abrir e em "Atualizar": `GET /api/upload/info`, `/api/snapshots/compare?tipo&periodo`,
 * `/api/snapshots/crossref?tipo_a=matriculados&tipo_b=...` (4 cartões + graduação e pós para os alertas),
 * `/api/engagement/scores?per_page=1[&nivel]`, `/api/comm/log?limit=30&channel=` e `/api/comm/queue?limit=100`.
 * Sem atualização automática. A edição das regras da régua fica na tela de Configurações (não está aqui).
 */

type Dados = Record<string, any>; // eslint-disable-line @typescript-eslint/no-explicit-any
const txt = (v: unknown) => (v == null ? "" : String(v));
const msgErro = (e: unknown) => (e instanceof Error ? e.message : "Erro desconhecido.");

function Erro({ erro, o }: { erro: unknown; o?: string }) {
  return (
    <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
      {o ? `${o}: ` : ""}
      {msgErro(erro)}
    </p>
  );
}

function Secao({ titulo, children, acao }: { titulo: string; children: React.ReactNode; acao?: React.ReactNode }) {
  return (
    <section className="cartao p-5" aria-label={titulo}>
      <div className="flex items-center justify-between gap-3 mb-4 flex-wrap">
        <h3 className="text-sm font-bold">{titulo}</h3>
        {acao}
      </div>
      {children}
    </section>
  );
}

function Cartao({ cor, children }: { cor: string; children: React.ReactNode }) {
  return (
    <div className="rounded-xl p-4" style={{ border: "1px solid var(--border-subtle)", borderLeft: `4px solid ${cor}`, background: "var(--bg-elevated)" }}>
      {children}
    </div>
  );
}

const COR_ALERTA = { high: "var(--negativo)", medium: "var(--aviso)", low: "var(--text-muted)" } as const;
const COR_STATUS: Record<string, string> = {
  enviado: "var(--positivo)",
  pendente: "var(--grafico-9)",
  falha: "var(--negativo)",
  entregue: "var(--grafico-5)",
  lido: "var(--grafico-6)",
  respondido: "var(--primary)",
  cancelado: "var(--text-muted)",
};
const ROTULO_CANAL: Record<string, string> = { email: "E-mail", whatsapp: "WhatsApp", ambos: "Ambos" };

interface AlertaEng {
  tipo: "info" | "warning" | "error";
  texto: string;
}
const COR_ENG = { info: "var(--primary)", warning: "var(--aviso)", error: "var(--negativo)" };

export function Intelligence() {
  const cliente = useQueryClient();
  const [tipo, setTipo] = useState("matriculados");
  const [periodo, setPeriodo] = useState("6m");
  const [detalhes, setDetalhes] = useState(false);
  const [nivel, setNivel] = useState("");
  const [canal, setCanal] = useState("");
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [manual, setManual] = useState<AlertaEng | null>(null);
  const [ocultoEm, setOcultoEm] = useState(0);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);
  const timerLog = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => void (timerLog.current && clearTimeout(timerLog.current)), []);

  const info = useQuery({ queryKey: ["intel", "info"], queryFn: () => api<Dados>("/api/upload/info") });
  const comparar = useQuery({ queryKey: ["intel", "compare", tipo, periodo], queryFn: () => api<Dados>(urlCompare(tipo, periodo)) });

  // Os 4 cartões e os alertas usam a mesma consulta (a antiga repetia 3 delas): 6 no total, não 9.
  const pedidos = [
    ...CRUZAMENTOS.map((c) => ({ b: c.b as string, nivel: "" })),
    { b: "inadimplentes", nivel: NIVEL_GRAD },
    { b: "inadimplentes", nivel: NIVEL_POS },
  ];
  const cruzamentos = useQueries({
    queries: pedidos.map((p) => ({ queryKey: ["intel", "cross", p.b, p.nivel], queryFn: () => api<Cruzamento & { error?: string }>(urlCross(p.b, p.nivel)) })),
  });
  const [qInad, qAva, qSem, , qGrad, qPos] = cruzamentos;

  const scores = useQuery({ queryKey: ["intel", "eng", nivel], queryFn: () => api<Dados>(urlScores(nivel)) });
  const log = useQuery({ queryKey: ["intel", "log", canal], queryFn: () => api<Dados>(urlLog(canal)), gcTime: 0 });
  const fila = useQuery({ queryKey: ["intel", "fila"], queryFn: () => api<Dados>(URL_FILA), gcTime: 0 });

  const atualizar = () => {
    setManual(null);
    void cliente.invalidateQueries({ queryKey: ["intel"] });
  };

  const recalcular = useMutation({
    mutationFn: () => api<Dados>("/api/engagement/recalculate", { method: "POST" }),
    onSuccess: (d) => {
      if (d.error) return setManual({ tipo: "error", texto: `Erro: ${txt(d.error)}` });
      const base = `${n(d.processed)} alunos processados.`;
      setManual(null);
      if (!d.has_ava_snapshot) setManual({ tipo: "warning", texto: `${base} Nenhum snapshot de Acesso AVA encontrado — todos os scores ficam baixos. Faça upload do relatório AVA na aba Atualização.` });
      else if (d.without_ava > 0 && d.with_ava === 0) setManual({ tipo: "warning", texto: `${base} Nenhum aluno teve match com dados AVA (${txt(d.ava_rows_total)} registros AVA, ${txt(d.mat_rows_total)} matriculados). Verifique se o RGM bate entre os arquivos.` });
      else if (d.without_ava > d.with_ava) setManual({ tipo: "info", texto: `${base} ${n(d.with_ava)} com dados AVA, ${n(d.without_ava)} sem match.` });
      else setAviso({ tipo: "sucesso", texto: `${base} ${n(d.with_ava)} com dados AVA.` });
      void cliente.invalidateQueries({ queryKey: ["intel", "eng"] });
    },
    onError: (e) => setManual({ tipo: "error", texto: `Erro: ${msgErro(e)}` }),
  });

  const avaliar = useMutation({
    mutationFn: () => api<Dados>("/api/comm/evaluate", { method: "POST" }),
    onSuccess: (d) => {
      setAviso({ tipo: "sucesso", texto: txt(d.message) || "Avaliação iniciada" });
      // Como a antiga: a avaliação roda em segundo plano; recarrega o log 3 s depois (só o log, não a fila).
      timerLog.current = setTimeout(() => void cliente.invalidateQueries({ queryKey: ["intel", "log"] }), 3000);
    },
    onError: (e) => setManual({ tipo: "error", texto: `Erro: ${msgErro(e)}` }),
  });

  // Visão geral
  const snaps: Dados = info.data?.snapshots ?? {};

  // Comparação
  const d = comparar.data;
  const sa = d?.snap_a;
  const sb = d?.snap_b;

  // Alertas
  const todasFalharam = [qInad, qAva, qSem, qGrad, qPos].every((q) => q.isError);
  const carregandoAlertas = [qInad, qAva, qSem, qGrad, qPos].some((q) => q.isPending);
  const alertas = montarAlertas({ inad: qInad.data, ava: qAva.data, sem: qSem.data, grad: qGrad.data, pos: qPos.data });
  const erroAlertas = cruzamentos.find((q, i) => [0, 1, 2, 4, 5].includes(i) && q.isError)?.error;

  // Engajamento
  const resumo: Record<string, number> = scores.data?.summary ?? {};
  const total = Object.values(resumo).reduce((a, b) => a + b, 0);
  let derivado: AlertaEng | null = null;
  if (scores.data) {
    if (scores.data.has_ava_snapshot === false && total > 0) derivado = { tipo: "warning", texto: "Nenhum snapshot de Acesso AVA encontrado. Faça upload do relatório AVA na aba Atualização e depois clique em Recalcular." };
    else if (total > 0 && !(resumo.engajado || 0) && !(resumo.atencao || 0) && !(resumo.em_risco || 0)) derivado = { tipo: "warning", texto: "Todos os alunos estão como Crítico. Verifique se o snapshot AVA foi carregado e se o RGM bate com os matriculados. Tente Recalcular." };
  }
  const alertaEng = manual ?? (ocultoEm === scores.dataUpdatedAt ? null : derivado);

  // Comunicações
  const fl: Dados[] = fila.data?.queue ?? [];
  const itens: Dados[] = log.data?.log ?? [];

  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Análise de dados, cruzamentos e evolução temporal</p>

      <div className="cartao p-5 flex flex-wrap items-end gap-4">
        <label className="flex flex-col gap-1.5">
          <span className="rotulo">Tipo de Base</span>
          <select className="controle" value={tipo} onChange={(e) => setTipo(e.target.value)}>
            {TIPOS.map((t) => (
              <option key={t} value={t}>{ROTULO_TIPO[t]}</option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1.5">
          <span className="rotulo">Comparar com</span>
          <select className="controle" value={periodo} onChange={(e) => setPeriodo(e.target.value)}>
            <option value="3m">3 meses atrás</option>
            <option value="6m">6 meses atrás</option>
            <option value="1y">1 ano atrás</option>
            <option value="2y">2 anos atrás</option>
          </select>
        </label>
        <button type="button" className="controle controle-primario" onClick={atualizar}>Atualizar</button>
      </div>

      <Secao titulo="Visão Geral dos Snapshots">
        {info.isError ? (
          <Erro erro={info.error} o="Erro ao carregar visão geral" />
        ) : (
          <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
            {TIPOS.map((t) => {
              const s = snaps[t];
              return (
                <Cartao key={t} cor={COR_TIPO[t]}>
                  <p className="rotulo">{ROTULO_TIPO[t]}</p>
                  <p className="text-2xl font-bold tabular-nums">{info.isPending ? "—" : s ? n(s.row_count) : "—"}</p>
                  <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>{info.isPending ? "Carregando..." : s ? txt(s.uploaded_at) : "Nenhum snapshot"}</p>
                </Cartao>
              );
            })}
          </div>
        )}
      </Secao>

      <Secao
        titulo="Comparação Temporal"
        acao={
          <button type="button" className="controle" aria-expanded={detalhes} onClick={() => setDetalhes((v) => !v)}>
            Detalhes
          </button>
        }
      >
        {comparar.isError ? (
          <Erro erro={comparar.error} />
        ) : comparar.isPending || !sa ? (
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>
        ) : (
          <>
            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              <Cartao cor="var(--primary)">
                <p className="rotulo">Snapshot Atual</p>
                <p className="text-xl font-bold tabular-nums">{n(sa.row_count)}</p>
                <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>{txt(sa.uploaded_at)}</p>
              </Cartao>
              <Cartao cor="var(--text-muted)">
                <p className="rotulo">Snapshot Anterior</p>
                <p className="text-xl font-bold tabular-nums">{sb ? n(sb.row_count) : "N/D"}</p>
                <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>{sb ? txt(sb.uploaded_at) : "—"}</p>
              </Cartao>
              <Cartao cor="var(--positivo)">
                <p className="rotulo">Variação</p>
                <p className="text-xl font-bold" style={{ color: d!.delta_total > 0 ? "var(--positivo)" : d!.delta_total < 0 ? "var(--negativo)" : "var(--text-secondary)" }}>
                  {d!.delta_total > 0 ? "+" : ""}
                  {n(d!.delta_total)} <span className="text-sm">({sb && sb.row_count > 0 ? ((sa.row_count - sb.row_count) / sb.row_count * 100).toFixed(1) : "—"}%)</span>
                </p>
                <p className="flex gap-3 mt-2 text-[11px]">
                  <span style={{ color: "var(--positivo)" }}>+{txt(d!.novos)} novos</span>
                  <span style={{ color: "var(--negativo)" }}>-{txt(d!.removidos)} saíram</span>
                  <span style={{ color: "var(--text-muted)" }}>{txt(d!.mantidos)} mantidos</span>
                </p>
              </Cartao>
            </div>
            {detalhes && (
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 mt-4 pt-4" style={{ borderTop: "1px solid var(--border-subtle)" }} data-teste="detalhes">
                {Object.keys(d!.stats_a ?? {})
                  .filter((k) => typeof d!.stats_a[k] === "number")
                  .map((k) => {
                    const va = d!.stats_a[k] as number;
                    const vb = d!.stats_b?.[k];
                    const delta = vb != null ? va - vb : 0;
                    return (
                      <div key={k} className="rounded-lg p-3" style={{ border: "1px solid var(--border-subtle)" }}>
                        <p className="text-[10px] uppercase" style={{ color: "var(--text-muted)" }}>{k.replace(/_/g, " ")}</p>
                        <p className="text-sm font-bold tabular-nums">{n(va)}</p>
                        {vb != null && (
                          <p className="text-[11px]" style={{ color: delta > 0 ? "var(--positivo)" : delta < 0 ? "var(--negativo)" : "var(--text-muted)" }}>
                            {delta > 0 ? "+" : ""}
                            {n(delta)}
                          </p>
                        )}
                      </div>
                    );
                  })}
              </div>
            )}
          </>
        )}
      </Secao>

      <Secao titulo="Cruzamentos entre Bases">
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
          {CRUZAMENTOS.map((c, i) => {
            const q = cruzamentos[i];
            const x = q.data;
            if (q.isError) return <Cartao key={c.b} cor="var(--negativo)"><p className="rotulo">{c.rotulo}</p><Erro erro={q.error} /></Cartao>;
            if (q.isPending) return <Cartao key={c.b} cor="var(--text-muted)"><p className="rotulo">{c.rotulo}</p><p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p></Cartao>;
            if (x?.error || x?.total_a === 0) return <Cartao key={c.b} cor="var(--text-muted)"><p className="rotulo">{c.rotulo}</p><p className="text-sm mt-1" style={{ color: "var(--text-muted)" }}>Sem dados</p></Cartao>;
            const p = pct(x!.em_ambos ?? 0, x!.total_a ?? 0);
            return (
              <Cartao key={c.b} cor={COR_TIPO[c.b]}>
                <p className="rotulo mb-1">{c.rotulo}</p>
                <p className="text-xl font-bold tabular-nums">{n(x!.em_ambos)} <span className="text-sm" style={{ color: "var(--primary)" }}>({p}%)</span></p>
                <div className="w-full rounded-full h-1.5 mt-2" style={{ background: "var(--surface-variant)" }} role="img" aria-label={`${p}% dos matriculados`}>
                  <div className="h-1.5 rounded-full" style={{ width: `${Math.min(Number(p), 100)}%`, background: COR_TIPO[c.b] }} />
                </div>
                <div className="flex justify-between text-[11px] mt-1" style={{ color: "var(--text-muted)" }}>
                  <span>{ROTULO_TIPO.matriculados}: {n(x!.total_a)}</span>
                  <span>{ROTULO_TIPO[c.b]}: {n(x!.total_b)}</span>
                </div>
              </Cartao>
            );
          })}
        </div>
      </Secao>

      <Secao titulo="Alertas e Insights">
        {todasFalharam ? (
          <Erro erro={erroAlertas} />
        ) : carregandoAlertas ? (
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>
        ) : (
          <div className="flex flex-col gap-3">
            {erroAlertas ? <Erro erro={erroAlertas} o="Parte dos alertas não carregou" /> : null}
            {alertas.map((a) => (
              <div key={a.titulo} className="rounded-xl p-4 flex items-start gap-3" style={{ border: `1px solid ${COR_ALERTA[a.nivel]}`, background: "var(--bg-elevated)" }}>
                <div className="flex-1">
                  <p className="text-sm font-semibold">{a.titulo}</p>
                  <p className="text-xs mt-0.5" style={{ color: "var(--text-secondary)" }}>{a.desc}</p>
                </div>
                {a.exportar && (
                  <a className="controle" href={urlExportCross(a.exportar)} target="_blank" rel="noopener noreferrer" title="Exportar CSV" aria-label={`Exportar CSV: ${a.titulo}`}>
                    CSV
                  </a>
                )}
              </div>
            ))}
          </div>
        )}
      </Secao>

      <Secao
        titulo="Engajamento AVA (Blackboard)"
        acao={
          <div className="flex items-center gap-2 flex-wrap">
            <select className="controle" aria-label="Nível" value={nivel} onChange={(e) => setNivel(e.target.value)}>
              <option value="">Consolidado</option>
              <option value="Graduação">Graduação</option>
              <option value="Pós-Graduação">Pós-Graduação</option>
            </select>
            <button type="button" className="controle" disabled={recalcular.isPending} onClick={() => recalcular.mutate()}>
              {recalcular.isPending ? "Recalculando..." : "Recalcular"}
            </button>
            <button type="button" className="controle controle-primario" disabled={avaliar.isPending} onClick={() => avaliar.mutate()}>
              Avaliar Régua
            </button>
          </div>
        }
      >
        {alertaEng && (
          <div role={alertaEng.tipo === "error" ? "alert" : "status"} className="rounded-lg px-4 py-3 text-sm mb-4 flex items-start gap-2" style={{ border: `1px solid ${COR_ENG[alertaEng.tipo]}`, color: COR_ENG[alertaEng.tipo] }}>
            <span className="flex-1">{alertaEng.texto}</span>
            <button type="button" aria-label="Fechar alerta" onClick={() => { setManual(null); setOcultoEm(scores.dataUpdatedAt); }}>×</button>
          </div>
        )}
        {scores.isError ? (
          <Erro erro={scores.error} />
        ) : (
          <>
            <div className="grid grid-cols-2 lg:grid-cols-5 gap-3 mb-5">
              {[
                ["Monitorados", null, "var(--text-muted)"],
                ["Engajados", "engajado", "var(--positivo)"],
                ["Atenção", "atencao", "var(--grafico-4)"],
                ["Em Risco", "em_risco", "var(--grafico-10)"],
                ["Críticos", "critico", "var(--negativo)"],
              ].map(([rot, k, cor]) => {
                const v = k ? resumo[k as string] || 0 : total;
                return (
                  <Cartao key={rot} cor={cor as string}>
                    <p className="rotulo">{rot}</p>
                    <p className="text-2xl font-bold tabular-nums">
                      {scores.isPending ? "—" : n(v)}
                      {k && !scores.isPending && total > 0 && <span className="text-xs ml-1" style={{ color: "var(--text-muted)" }}>({pct(v, total)}%)</span>}
                    </p>
                  </Cartao>
                );
              })}
            </div>
            {!scores.isPending && (
              <div className="cartao p-4 mb-5 max-w-md">
                <p className="rotulo mb-3">Distribuição de Risco</p>
                <div className="relative h-52"><GraficoRisco resumo={resumo} /></div>
              </div>
            )}
            <div className="cartao p-4 flex items-center justify-between gap-3 flex-wrap">
              <div>
                <p className="text-sm"><span className="font-bold" style={{ color: "var(--aviso)" }}>{scores.data?.sem_ava_count != null ? n(scores.data.sem_ava_count) : "—"}</span> alunos sem dados no AVA</p>
                <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>Matriculados que não foram encontrados no relatório de acesso do Blackboard</p>
              </div>
              <a className="controle" href={urlExportSemAva(nivel)} target="_blank" rel="noopener noreferrer">Exportar CSV</a>
            </div>
          </>
        )}
      </Secao>

      <Secao
        titulo="Monitor de Comunicações"
        acao={
          <select className="controle" aria-label="Canal" value={canal} onChange={(e) => setCanal(e.target.value)}>
            <option value="">Todos</option>
            <option value="email">E-mail</option>
            <option value="whatsapp">WhatsApp</option>
            <option value="ambos">Ambos</option>
          </select>
        }
      >
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3 mb-4">
          {[
            ["Total Enviados", "enviado", "var(--grafico-6)"],
            ["Pendentes", "pendente", "var(--grafico-9)"],
            ["Falhas", "falha", "var(--negativo)"],
          ].map(([rot, st, cor]) => (
            <Cartao key={rot} cor={cor}>
              <p className="rotulo">{rot}</p>
              <p className="text-xl font-bold tabular-nums" aria-label={rot}>{fila.isError || fila.isPending ? "—" : n(fl.filter((q) => q.status === st).length)}</p>
            </Cartao>
          ))}
        </div>
        {fila.isError && <Erro erro={fila.error} o="Fila" />}
        {log.isError ? (
          <Erro erro={log.error} />
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="text-[11px] uppercase" style={{ color: "var(--text-muted)" }}>
                  {["Data", "RGM", "Regra", "Canal", "Status", "Preview"].map((h) => (
                    <th key={h} className="pb-2 pr-2 font-semibold">{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {!log.isPending && !itens.length ? (
                  <tr><td colSpan={6} className="py-4 text-center" style={{ color: "var(--text-muted)" }}>Nenhuma comunicação registrada</td></tr>
                ) : (
                  itens.map((i, k) => (
                    <tr key={k} style={{ borderTop: "1px solid var(--border-subtle)" }}>
                      <td className="py-2 pr-2 text-xs" style={{ color: "var(--text-secondary)" }}>{txt(i.sent_at) || "—"}</td>
                      <td className="py-2 pr-2 font-mono text-xs">{txt(i.rgm) || "—"}</td>
                      <td className="py-2 pr-2 text-xs">{txt(i.rule_name) || "—"}</td>
                      <td className="py-2 pr-2 text-xs">{ROTULO_CANAL[i.channel] ?? "E-mail"}</td>
                      <td className="py-2 pr-2">
                        <span className="text-[11px] font-bold px-2 py-0.5 rounded-full" style={{ color: COR_STATUS[i.status] ?? COR_STATUS.pendente, border: `1px solid ${COR_STATUS[i.status] ?? COR_STATUS.pendente}` }}>{txt(i.status)}</span>
                      </td>
                      <td className="py-2 text-xs max-w-xs truncate" style={{ color: "var(--text-secondary)" }}>{txt(i.message_preview).substring(0, 80)}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        )}
      </Secao>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
