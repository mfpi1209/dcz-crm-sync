import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { EtapasDestaque, VisualFunil } from "./dashboard/Funil";
import { origemFunil } from "./dashboard/formato";
import type { Funil as RespFunil } from "./dashboard/tipos";
import { GraficoAtividade } from "./kommo-sync/GraficoAtividade";

/**
 * Sync Comercial (página `kommo_sync`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_kommo_sync.html + static/js/kommo_sync.js). Ao abrir lê o funil
 * (`/api/kommo/funnel-live`), o status, os leads por etapa e as mudanças recentes (`?hours=`).
 * O sync roda no servidor: "Sync Incremental" e "Full Sync" (com confirmação) iniciam a tarefa e a
 * tela lê `GET /api/kommo/task/<id>` a cada 1,5 s só enquanto ela roda (para ao terminar, dar
 * erro ou sair da tela). Não há outra atualização automática.
 */

const INTERVALO_TAREFA_MS = 1500;
const CONFIRMA_FULL =
  "Full Sync baixa TODOS os leads do Kommo e pode levar 30–90+ minutos, deixando o PC mais lento.\n\n" +
  "No dia a dia use Sync Incremental (1–5 min).\n\n" +
  "Deseja continuar com o Full Sync?";
const FINAIS = ["completed", "error", "cancelled"];

interface Resp<T> {
  ok?: boolean;
  error?: string;
  data?: T;
}
interface Entidade {
  entity_type: string;
  last_sync_at?: string | null;
  records_synced?: number;
  status?: string;
}
interface Status {
  leads_count?: number;
  contacts_count?: number;
  entities?: Entidade[];
}
interface Etapa {
  pipeline_name?: string;
  stage_name?: string;
  total?: number;
}
interface Recentes {
  hours?: number;
  leads_updated?: number;
  won_leads?: number;
  updated_by_stage?: { stage_name?: string; total?: number }[];
}
interface Tarefa {
  status?: string;
  progress?: number;
  mode?: string;
  message?: string;
  log?: { time?: string; msg?: string }[];
}

const fmt = (n: unknown) => Number(n || 0).toLocaleString("pt-BR");
const ROTULOS: Record<string, string> = { leads: "Leads", contacts: "Contatos", pipelines: "Pipelines", custom_fields: "Custom Fields" };

function texto(e: unknown, padrao = "Falha na operação"): string {
  return e instanceof Error && e.message ? e.message : padrao;
}
function ts(v?: string | null): string {
  if (!v) return "—";
  const d = new Date(v);
  return Number.isNaN(d.getTime()) ? String(v) : d.toLocaleString("pt-BR");
}

/** Lê a resposta `{ok, data}`; `ok: false` (mesmo com HTTP 200) vira erro. */
async function ler<T>(url: string): Promise<T> {
  const r = await api<Resp<T>>(url);
  if (!r.ok || r.data === undefined) throw new Error(r.error || "Resposta inesperada do servidor");
  return r.data;
}

export function KommoSync() {
  const cliente = useQueryClient();
  const [horas, setHoras] = useState("24");
  const [tarefaId, setTarefaId] = useState<string | null>(null);
  const [iniciando, setIniciando] = useState(false);
  const [cancelada, setCancelada] = useState(false);
  const [erroAcao, setErroAcao] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const forcarFunil = useRef(false);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const funil = useQuery({
    queryKey: ["kommo-sync", "funil"],
    queryFn: async ({ signal }) => {
      const forcar = forcarFunil.current;
      forcarFunil.current = false;
      const r = await api<RespFunil>("/api/kommo/funnel-live" + (forcar ? "?force=1" : ""), { signal });
      if (!r.ok || !r.data) throw new Error(r.error || "Funil indisponível agora. Tente de novo.");
      return r.data;
    },
  });
  const status = useQuery({ queryKey: ["kommo-sync", "status"], queryFn: () => ler<Status>("/api/kommo/status") });
  const etapas = useQuery({ queryKey: ["kommo-sync", "etapas"], queryFn: () => ler<Etapa[]>("/api/kommo/leads-by-stage") });
  const recentes = useQuery({ queryKey: ["kommo-sync", "recentes", horas], queryFn: () => ler<Recentes>(`/api/kommo/recent-changes?hours=${encodeURIComponent(horas)}`) });

  const tarefa = useQuery({
    queryKey: ["kommo-sync", "tarefa", tarefaId],
    queryFn: async () => {
      const r = await api<Resp<Tarefa>>(`/api/kommo/task/${tarefaId}`);
      if (!r.ok || !r.data) throw new Error(r.error || "Erro ao ler status do sync");
      return r.data;
    },
    enabled: !!tarefaId && !cancelada,
    refetchInterval: (q) => (q.state.status === "error" || FINAIS.includes(q.state.data?.status ?? "") ? false : INTERVALO_TAREFA_MS),
    gcTime: 0,
  });
  const t = tarefa.data;
  const terminou = !!t && FINAIS.includes(t.status ?? "");
  const rodando = iniciando || (!!tarefaId && !terminou && !cancelada && !tarefa.isError);

  function recarregar(comFunil: boolean) {
    if (comFunil) void cliente.invalidateQueries({ queryKey: ["kommo-sync", "funil"] });
    void cliente.invalidateQueries({ queryKey: ["kommo-sync", "status"] });
    void cliente.invalidateQueries({ queryKey: ["kommo-sync", "etapas"] });
    void cliente.invalidateQueries({ queryKey: ["kommo-sync", "recentes"] });
  }

  // Termina uma vez por tarefa: recarrega os números (concluído) ou mostra o erro do servidor.
  const tratada = useRef<string | null>(null);
  useEffect(() => {
    if (!tarefaId || !t || !terminou || tratada.current === tarefaId) return;
    tratada.current = tarefaId;
    if (t.status === "completed") {
      setAviso({ tipo: "sucesso", texto: "Sync Comercial concluído" });
      recarregar(true);
    } else {
      setErroAcao(t.message || (t.status === "cancelled" ? "Sync cancelado" : "Sync falhou"));
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [tarefaId, t, terminou]);

  // Erro ao ler a tarefa (ex.: 404 depois de reiniciar o servidor): mostra a mensagem do servidor.
  useEffect(() => {
    if (tarefa.isError) setErroAcao(texto(tarefa.error, "Erro ao ler status do sync"));
  }, [tarefa.isError, tarefa.error]);

  async function iniciar(modo: "delta" | "full") {
    if (modo === "full" && !window.confirm(CONFIRMA_FULL)) return;
    setErroAcao(null);
    setTarefaId(null);
    setCancelada(false);
    setIniciando(true);
    try {
      const d = await api<{ ok?: boolean; error?: string; task_id?: string }>("/api/kommo/sync", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ mode: modo }),
      });
      if (!d.ok || !d.task_id) setErroAcao(d.error || "Resposta inesperada do servidor");
      else setTarefaId(d.task_id);
    } catch (e) {
      setErroAcao(texto(e));
    } finally {
      setIniciando(false);
    }
  }

  const cancelar = useMutation({
    mutationFn: () =>
      api<{ ok?: boolean; error?: string }>("/api/kommo/sync/cancel", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ task_id: tarefaId }) }),
    onSuccess: (d) => {
      if (!d.ok) {
        setErroAcao(d.error || "Erro ao cancelar");
        return;
      }
      setAviso({ tipo: "sucesso", texto: "Sync cancelado." });
      setCancelada(true);
    },
    onError: (e) => setErroAcao(texto(e, "Erro ao cancelar")),
  });

  // Depois de cancelar, a barra "Cancelado." some em 2 s e os botões voltam (como a antiga).
  useEffect(() => {
    if (!cancelada) return;
    const x = setTimeout(() => {
      setTarefaId(null);
      setCancelada(false);
    }, 2000);
    return () => clearTimeout(x);
  }, [cancelada]);

  const erros = [status, etapas, recentes].filter((q) => q.isError).map((q) => texto(q.error));
  const entidades = status.data?.entities ?? [];
  const lista = etapas.data ?? [];
  const totalGeral = lista.reduce((s, d) => s + (d.total || 0), 0);
  const porEtapa = recentes.data?.updated_by_stage ?? [];
  const mute = { color: "var(--text-muted)" };
  const dadosFunil = funil.data;
  const novos = dadosFunil && dadosFunil.new_today !== undefined ? fmt(dadosFunil.new_today) : "—";
  const mostraBarra = (rodando || cancelada) && (!!tarefaId || iniciando);
  const kpis: [string, string, string][] = [
    ["Leads no CRM", status.data ? fmt(status.data.leads_count) : "—", "Total sincronizado"],
    ["Contatos", status.data ? fmt(status.data.contacts_count) : "—", "Total sincronizado"],
    ["Atualizados", recentes.data ? fmt(recentes.data.leads_updated) : "—", recentes.data ? `Leads (últimas ${recentes.data.hours}h)` : "Período selecionado"],
    ["Ganhos", recentes.data ? fmt(recentes.data.won_leads) : "—", recentes.data ? `Ganhos (últimas ${recentes.data.hours}h)` : "Período selecionado"],
  ];

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
        Sincronização de leads e contatos do Kommo CRM
      </p>

      {erros.map((e, i) => (
        <p key={i} role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Falha ao carregar Sync Comercial: {e}
        </p>
      ))}
      {erroAcao && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroAcao}
        </p>
      )}

      <section className="flex flex-col gap-4">
        <div className="flex items-center justify-between">
          <h3 className="text-lg font-bold">Funil de Vendas</h3>
          <div className="flex items-center gap-3">
            <span className="text-[10px] font-mono" style={mute} data-funil="origem">
              {dadosFunil ? origemFunil(dadosFunil) : ""}
            </span>
            <button
              type="button"
              className="controle"
              disabled={funil.isFetching}
              onClick={() => {
                forcarFunil.current = true;
                void funil.refetch();
              }}
            >
              Atualizar Live
            </button>
          </div>
        </div>
        <div className="cartao p-4 flex items-center gap-5">
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest" style={mute}>
              Novos leads hoje
            </p>
            <p className="text-4xl font-black" data-funil="novos">
              {novos}
            </p>
          </div>
          <div className="ml-auto text-right">
            <p className="text-[10px] uppercase tracking-wider" style={mute}>
              Total no funil
            </p>
            <p className="text-2xl font-bold" data-funil="total">
              {dadosFunil ? fmt(dadosFunil.total) : "—"}
            </p>
          </div>
        </div>
        {funil.isError ? (
          <p role="alert" className="py-6 text-center text-sm" style={{ color: "var(--negativo)" }}>
            Falha ao carregar o funil: {texto(funil.error)}
          </p>
        ) : !dadosFunil ? (
          <p className="py-6 text-center text-sm" style={mute} role="status">
            Buscando dados do Kommo...
          </p>
        ) : (
          <>
            <EtapasDestaque etapas={dadosFunil.stages ?? []} />
            <VisualFunil dados={dadosFunil} />
          </>
        )}
      </section>

      <div className="cartao p-5">
        <div className="flex flex-wrap items-center gap-4">
          <button type="button" className="controle controle-primario" disabled={rodando} onClick={() => void iniciar("delta")}>
            Sync Incremental
          </button>
          <button type="button" className="controle" disabled={rodando} onClick={() => void iniciar("full")}>
            Full Sync
          </button>
          <button type="button" className="controle" onClick={() => recarregar(true)}>
            Atualizar
          </button>
          <select className="controle" aria-label="Período das mudanças" value={horas} onChange={(e) => setHoras(e.target.value)}>
            <option value="6">Últimas 6h</option>
            <option value="24">Últimas 24h</option>
            <option value="48">Últimas 48h</option>
            <option value="168">Última semana</option>
          </select>
        </div>
        <p className="text-xs mt-2" style={{ color: "var(--text-secondary)" }}>
          Use <strong>Sync Incremental</strong> no trabalho diário. <strong>Full Sync</strong> só quando precisar repopular tudo (fim de semana / noite). O período só afeta os
          números e o gráfico de atividade abaixo; o funil e o Sync Incremental não o usam.
        </p>
        {mostraBarra && (
          <div className="mt-4" data-progresso>
            <div className="flex items-center justify-between mb-1">
              <span className="text-xs" style={{ color: "var(--text-secondary)" }}>
                {cancelada ? "Cancelado." : t ? `${t.mode === "full" ? "[FULL] " : t.mode === "delta" ? "[INCREMENTAL] " : ""}${t.message || "..."}` : "Iniciando..."}
              </span>
              <div className="flex items-center gap-3">
                <span className="text-xs font-bold">{t?.progress ?? 0}%</span>
                <button type="button" className="text-[11px] px-2 py-0.5 rounded-lg" style={{ color: "var(--negativo)" }} disabled={!tarefaId || cancelada || cancelar.isPending} onClick={() => cancelar.mutate()}>
                  {cancelar.isPending ? "Cancelando..." : "Cancelar"}
                </button>
              </div>
            </div>
            <div className="w-full h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
              <div className="h-full rounded-full" style={{ width: `${t?.progress ?? 0}%`, background: cancelada ? "var(--negativo)" : "var(--primary)" }} />
            </div>
          </div>
        )}
      </div>

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        {kpis.map(([rot, val, sub]) => (
          <div key={rot} className="cartao p-5">
            <p className="text-[10px] font-bold uppercase tracking-wider" style={mute}>
              {rot}
            </p>
            <p className="text-2xl font-bold mt-1" data-kpi={rot}>
              {val}
            </p>
            <p className="text-xs mt-1" style={mute}>
              {sub}
            </p>
          </div>
        ))}
      </div>

      <div className="cartao p-5">
        <h3 className="text-sm font-bold mb-4">Atividade Recente por Etapa</h3>
        {recentes.data && porEtapa.length > 0 ? (
          <div className="relative h-80">
            <GraficoAtividade
              rotulos={porEtapa.map((s) => s.stage_name || "")}
              valores={porEtapa.map((s) => s.total || 0)}
              descricao="Leads atualizados por etapa no período selecionado"
            />
          </div>
        ) : (
          <p className="text-xs" style={mute}>
            {recentes.data ? "Nenhum lead atualizado no período." : "Carregando..."}
          </p>
        )}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="cartao p-5">
          <h3 className="text-sm font-bold mb-4">Status das Entidades</h3>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="text-[10px] uppercase tracking-wider border-b" style={{ ...mute, borderColor: "var(--border)" }}>
                  <th className="pb-2">Entidade</th>
                  <th className="pb-2">Último Sync</th>
                  <th className="pb-2 text-right">Registros</th>
                  <th className="pb-2">Status</th>
                </tr>
              </thead>
              <tbody>
                {status.isPending && (
                  <tr>
                    <td colSpan={4} className="py-4 text-center" style={mute}>
                      Carregando...
                    </td>
                  </tr>
                )}
                {status.data && entidades.length === 0 && (
                  <tr>
                    <td colSpan={4} className="py-4 text-center" style={mute}>
                      Nenhum dado de sync encontrado
                    </td>
                  </tr>
                )}
                {entidades.map((e) => {
                  const st = e.status || "—";
                  const cor = e.status === "success" ? "var(--positivo)" : e.status === "error" ? "var(--negativo)" : "var(--text-muted)";
                  const icone = e.status === "success" ? "●" : e.status === "error" ? "✕" : "○";
                  return (
                    <tr key={e.entity_type} className="border-b" style={{ borderColor: "var(--border)" }}>
                      <td className="py-2 pr-2 font-medium">{ROTULOS[e.entity_type] || e.entity_type}</td>
                      <td className="py-2 pr-2 text-xs" style={mute}>
                        {ts(e.last_sync_at)}
                      </td>
                      <td className="py-2 pr-2 text-right font-bold">{fmt(e.records_synced)}</td>
                      <td className="py-2 text-xs" style={{ color: cor }}>
                        {icone} {st}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
        <div className="cartao p-5">
          <h3 className="text-sm font-bold mb-4">Log da Última Sincronização</h3>
          <div className="max-h-72 overflow-y-auto p-3" data-log>
            {!tarefaId && !iniciando && (
              <p className="text-xs" style={mute}>
                Nenhuma sincronização executada nesta sessão.
              </p>
            )}
            {(iniciando || (tarefaId && !t?.log)) && (
              <p className="text-xs" style={mute}>
                Conectando ao servidor...
              </p>
            )}
            {(t?.log ?? []).map((x, i) => (
              <p key={i} className="text-[11px] font-mono" style={{ color: "var(--text-secondary)" }}>
                <span style={mute}>{x.time}</span> {x.msg}
              </p>
            ))}
          </div>
        </div>
      </div>

      <div className="cartao p-5">
        <h3 className="text-sm font-bold mb-4">Leads por Pipeline / Etapa</h3>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="text-[10px] uppercase tracking-wider border-b" style={{ ...mute, borderColor: "var(--border)" }}>
                <th className="pb-2">Pipeline</th>
                <th className="pb-2">Etapa</th>
                <th className="pb-2 text-right">Leads</th>
                <th className="pb-2 text-right">%</th>
              </tr>
            </thead>
            <tbody>
              {etapas.isPending && (
                <tr>
                  <td colSpan={4} className="py-4 text-center" style={mute}>
                    Carregando...
                  </td>
                </tr>
              )}
              {etapas.data && lista.length === 0 && (
                <tr>
                  <td colSpan={4} className="py-4 text-center" style={mute}>
                    Nenhum dado
                  </td>
                </tr>
              )}
              {lista.map((s, i) => (
                <tr key={i} className="border-b" style={{ borderColor: "var(--border)" }}>
                  <td className="py-2 pr-2 text-xs" style={mute}>
                    {s.pipeline_name}
                  </td>
                  <td className="py-2 pr-2 font-medium">{s.stage_name}</td>
                  <td className="py-2 pr-2 text-right font-bold">{fmt(s.total)}</td>
                  <td className="py-2 text-right text-xs" style={mute}>
                    {totalGeral > 0 ? (((s.total || 0) / totalGeral) * 100).toFixed(1) : "0"}%
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
