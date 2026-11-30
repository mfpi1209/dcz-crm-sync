import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Sync Bwipo (página `bwipo_sync`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_bwipo_sync.html + static/js/bwipo_sync.js). Ao abrir lê status, funil,
 * mudanças recentes (`?hours=`) e depara. O sync roda no servidor: "Sync Incremental" e "Full Sync"
 * (com confirmação) iniciam a tarefa e a tela lê `GET /api/bwipo/task/<id>` a cada 1,5 s só
 * enquanto ela roda (para ao terminar, dar erro ou sair da tela). Só a tela de sync: a
 * `bwipo_comercial` é outra.
 */

const INTERVALO_TAREFA_MS = 1500;
const CONFIRMA_FULL = "Full Sync baixa todos os negócios/contatos do Bwipo e marca o que sumiu. Continuar?";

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
  depara_count?: number;
  web?: string;
  entities?: Entidade[];
}
interface Funil {
  new_today?: number;
  total?: number;
  stages?: { name?: string; pipeline?: string; count?: number; is_won?: boolean; is_lost?: boolean }[];
  by_stage?: { pipeline_name?: string; stage_name?: string; total?: number }[];
}
interface Recentes {
  leads_updated?: number;
}
interface Depara {
  matches?: { kommo_lead_id?: string | number; kommo_name?: string; bwipo_deal_id?: string; bwipo_name?: string; match_type?: string; confidence?: string | number }[];
  kommo?: { id: number; name?: string; rgm?: string }[];
  bwipo?: { id: string; contact_name?: string; title?: string; number?: number | string | null; rgm_norm?: string; stage_name?: string; owner_name?: string }[];
}
interface Tarefa {
  status?: string;
  progress?: number;
  mode?: string;
  message?: string;
  log?: { time?: string; msg?: string }[];
}

const fmt = (n: unknown) => Number(n || 0).toLocaleString("pt-BR");
const ROTULOS: Record<string, string> = { run: "Execução", pipelines: "Pipelines", stages: "Etapas", contacts: "Contatos", deals: "Negócios", users: "Usuários", depara: "Depara" };
const FINAIS = ["completed", "error", "cancelled"];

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

function CartaoDepara({ d, onVincular, vinculando }: { d: Depara; onVincular: (kommo: { id: number; name?: string }, bwipoId: string) => void; vinculando: boolean }) {
  const matches = d.matches ?? [];
  const kommo = d.kommo ?? [];
  const bwipo = d.bwipo ?? [];
  if (!matches.length && !kommo.length && !bwipo.length)
    return (
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Nenhum casamento ainda. Os leads antigos continuam só no Kommo até a migração.
      </p>
    );
  const rot = { color: "var(--text-muted)" };
  return (
    <div>
      {matches.length > 0 && (
        <>
          <p className="text-[10px] uppercase tracking-wider mb-2" style={rot}>
            Casamentos
          </p>
          <table className="w-full text-sm mb-5">
            <thead>
              <tr className="text-[10px] uppercase text-left" style={rot}>
                <th className="pb-2">Kommo ID</th>
                <th className="pb-2">Nome Kommo</th>
                <th className="pb-2">Bwipo ID</th>
                <th className="pb-2">Nome Bwipo</th>
                <th className="pb-2">Chave</th>
              </tr>
            </thead>
            <tbody>
              {matches.map((m, i) => (
                <tr key={i} className="border-b" style={{ borderColor: "var(--border)" }}>
                  <td className="py-1.5 font-mono text-xs">{String(m.kommo_lead_id ?? "")}</td>
                  <td className="py-1.5">{m.kommo_name || "—"}</td>
                  <td className="py-1.5 font-mono text-xs break-all">{m.bwipo_deal_id || "—"}</td>
                  <td className="py-1.5">{m.bwipo_name || "—"}</td>
                  <td className="py-1.5 text-xs" style={rot}>
                    {m.match_type} · {String(m.confidence ?? "")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
      {(kommo.length > 0 || bwipo.length > 0) && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          <div>
            <p className="text-[10px] uppercase tracking-wider mb-2" style={rot}>
              Kommo
            </p>
            {kommo.length ? (
              kommo.map((k) => (
                <div key={k.id} className="border rounded-lg p-3 mb-2" style={{ borderColor: "var(--border)" }}>
                  <p className="font-medium">{k.name || "—"}</p>
                  <p className="text-[11px] font-mono" style={rot}>
                    ID {k.id}
                    {k.rgm ? ` · RGM ${k.rgm}` : ""}
                  </p>
                </div>
              ))
            ) : (
              <p className="text-xs" style={rot}>
                Nada no Kommo.
              </p>
            )}
          </div>
          <div>
            <p className="text-[10px] uppercase tracking-wider mb-2" style={rot}>
              Bwipo
            </p>
            {bwipo.length ? (
              bwipo.map((b) => (
                <div key={b.id} className="border rounded-lg p-3 mb-2" style={{ borderColor: "var(--border)" }}>
                  <p className="font-medium">{b.contact_name || b.title || "—"}</p>
                  <p className="text-[11px] font-mono break-all" style={rot}>
                    ID {b.id}
                    {b.number != null ? ` · #${b.number}` : ""}
                    {b.rgm_norm ? ` · RGM ${b.rgm_norm}` : ""}
                  </p>
                  <p className="text-[11px]" style={rot}>
                    {b.stage_name || ""}
                    {b.owner_name ? ` · ${b.owner_name}` : ""}
                  </p>
                  {kommo.length > 0 && (
                    <button type="button" className="mt-2 text-[11px]" style={{ color: "var(--primary)" }} disabled={vinculando} onClick={() => onVincular(kommo[0], b.id)}>
                      Vincular ao 1º Kommo da busca
                    </button>
                  )}
                </div>
              ))
            ) : (
              <p className="text-xs" style={rot}>
                Nada no Bwipo (ainda não migrado ou fora do espelho).
              </p>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

export function BwipoSync() {
  const cliente = useQueryClient();
  const [horas, setHoras] = useState("24");
  const [busca, setBusca] = useState("");
  const [termo, setTermo] = useState<string | null>(null);
  const [tarefaId, setTarefaId] = useState<string | null>(null);
  const [iniciando, setIniciando] = useState(false);
  const [erroAcao, setErroAcao] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const status = useQuery({ queryKey: ["bwipo-sync", "status"], queryFn: () => ler<Status>("/api/bwipo/status") });
  const funil = useQuery({ queryKey: ["bwipo-sync", "funil"], queryFn: () => ler<Funil>("/api/bwipo/funnel") });
  const recentes = useQuery({ queryKey: ["bwipo-sync", "recentes", horas], queryFn: () => ler<Recentes>(`/api/bwipo/recent-changes?hours=${encodeURIComponent(horas)}`) });
  const depara = useQuery({
    queryKey: ["bwipo-sync", "depara", termo],
    queryFn: () => ler<Depara>(termo === null ? "/api/bwipo/depara" : `/api/bwipo/depara?q=${encodeURIComponent(termo)}`),
  });

  const tarefa = useQuery({
    queryKey: ["bwipo-sync", "tarefa", tarefaId],
    queryFn: async () => {
      const r = await api<Resp<Tarefa>>(`/api/bwipo/task/${tarefaId}`);
      if (!r.ok || !r.data) throw new Error(r.error || "Erro ao ler status do sync");
      return r.data;
    },
    enabled: !!tarefaId,
    refetchInterval: (q) => (q.state.status === "error" || FINAIS.includes(q.state.data?.status ?? "") ? false : INTERVALO_TAREFA_MS),
    gcTime: 0,
  });
  const t = tarefa.data;
  const terminou = !!t && FINAIS.includes(t.status ?? "");
  const rodando = iniciando || (!!tarefaId && !terminou && !tarefa.isError);

  // Termina uma vez por tarefa: recarrega os números (concluído) ou mostra o erro do servidor.
  const tratada = useRef<string | null>(null);
  useEffect(() => {
    if (!tarefaId || !t || !terminou || tratada.current === tarefaId) return;
    tratada.current = tarefaId;
    if (t.status === "completed") {
      setAviso({ tipo: "sucesso", texto: "Sync Bwipo concluído" });
      void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "status"] });
      void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "funil"] });
      void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "recentes"] });
      void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "depara"] });
    } else if (t.status === "error") {
      setErroAcao(t.message || "Sync falhou");
    }
  }, [tarefaId, t, terminou, cliente]);

  async function iniciar(modo: "delta" | "full") {
    if (modo === "full" && !window.confirm(CONFIRMA_FULL)) return;
    setErroAcao(null);
    setTarefaId(null);
    setIniciando(true);
    try {
      const d = await api<{ ok?: boolean; error?: string; task_id?: string }>("/api/bwipo/sync", {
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
      api<unknown>("/api/bwipo/sync/cancel", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ task_id: tarefaId }) }),
    onError: (e) => setErroAcao(texto(e)),
  });
  const vincular = useMutation({
    mutationFn: (v: { id: number; nome: string; bwipo: string }) =>
      api<{ ok?: boolean; error?: string }>("/api/bwipo/depara", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ kommo_lead_id: v.id, bwipo_deal_id: v.bwipo, kommo_name: v.nome }),
      }),
    onSuccess: (d, v) => {
      if (!d.ok) {
        setErroAcao(d.error || "Não foi possível vincular");
        return;
      }
      setErroAcao(null);
      setAviso({ tipo: "sucesso", texto: `Depara gravado: Kommo ${v.id} → Bwipo ${v.bwipo}` });
      // Repete a busca com o que está no campo agora, como a antiga.
      const q = busca.trim();
      if (q === termo) void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "depara"] });
      else setTermo(q);
    },
    onError: (e) => setErroAcao(texto(e, "Não foi possível vincular")),
  });

  function atualizar() {
    void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "status"] });
    void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "funil"] });
    void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "recentes"] });
    void cliente.invalidateQueries({ queryKey: ["bwipo-sync", "depara"] });
  }

  const erros = [status, funil, recentes].filter((q) => q.isError).map((q) => texto(q.error));
  if (depara.isError) erros.push(texto(depara.error));
  let host = "comercialcruzeiro.bwipo.com";
  if (status.data?.web) {
    try {
      host = new URL(status.data.web).host;
    } catch {
      host = status.data.web;
    }
  }
  const stages = funil.data?.stages ?? [];
  const porEtapa = funil.data?.by_stage ?? [];
  const totalGeral = porEtapa.reduce((s, d) => s + (d.total || 0), 0);
  const entidades = status.data?.entities ?? [];
  const mute = { color: "var(--text-muted)" };
  const kpis: [string, string, string][] = [
    ["Negócios no CRM", status.data ? fmt(status.data.leads_count) : "—", "Total sincronizado"],
    ["Contatos", status.data ? fmt(status.data.contacts_count) : "—", "Total sincronizado"],
    ["Atualizados", recentes.data ? fmt(recentes.data.leads_updated) : "—", recentes.data ? `Últimas ${horas}h` : "Período selecionado"],
    ["Depara Kommo", status.data ? fmt(status.data.depara_count) : "—", "Leads casados"],
  ];

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
        Espelho do CRM comercial · <span data-host>{host}</span>
      </p>

      {erros.map((e, i) => (
        <p key={i} role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Falha ao carregar Sync Bwipo: {e}
        </p>
      ))}
      {erroAcao && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroAcao}
        </p>
      )}

      <section>
        <div className="flex items-center justify-between mb-4">
          <h3 className="text-lg font-bold">Funil de Vendas</h3>
          <span className="text-[10px] font-mono" style={mute}>
            {funil.dataUpdatedAt ? new Date(funil.dataUpdatedAt).toLocaleTimeString("pt-BR") : ""}
          </span>
        </div>
        <div className="cartao p-4 flex items-center gap-5 mb-4">
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest" style={mute}>
              Novos negócios hoje
            </p>
            <p className="text-4xl font-black" data-funil="novos">
              {funil.data ? fmt(funil.data.new_today) : "—"}
            </p>
          </div>
          <div className="ml-auto text-right">
            <p className="text-[10px] uppercase tracking-wider" style={mute}>
              Total no funil
            </p>
            <p className="text-2xl font-bold" data-funil="total">
              {funil.data ? fmt(funil.data.total) : "—"}
            </p>
          </div>
        </div>
        <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-4 xl:grid-cols-5 gap-3">
          {funil.isPending && (
            <p className="col-span-full text-center py-8 text-sm" style={mute}>
              Carregando funil…
            </p>
          )}
          {funil.data && stages.length === 0 && (
            <p className="col-span-full text-center py-8 text-sm" style={mute}>
              Rode o primeiro sync para popular o funil.
            </p>
          )}
          {stages.map((s, i) => (
            <div key={i} className="rounded-xl border p-3" style={{ borderColor: s.is_won ? "var(--positivo)" : s.is_lost ? "var(--negativo)" : "var(--border)" }}>
              <p className="text-[10px] uppercase tracking-wider truncate" style={mute} title={s.pipeline}>
                {s.name}
              </p>
              <p className="text-2xl font-black mt-1">{fmt(s.count)}</p>
            </div>
          ))}
        </div>
      </section>

      <div className="cartao p-5">
        <div className="flex flex-wrap items-center gap-4">
          <button type="button" className="controle controle-primario" disabled={rodando} onClick={() => void iniciar("delta")}>
            Sync Incremental
          </button>
          <button type="button" className="controle" disabled={rodando} onClick={() => void iniciar("full")}>
            Full Sync
          </button>
          <button type="button" className="controle" onClick={atualizar}>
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
          Use <strong>Sync Incremental</strong> no trabalho diário. <strong>Full Sync</strong> só quando precisar repopular tudo (fim de semana / noite). Os dois baixam o
          Pipeline Principal (ID, nome, telefone, e-mail, RGM, CPF, data de matrícula, etapa, responsável). Full marca como apagado o que sumiu do CRM.
        </p>
        {(rodando || tarefaId) && (
          <div className="mt-4" data-progresso>
            <div className="flex items-center justify-between mb-1">
              <span className="text-xs" style={{ color: "var(--text-secondary)" }}>
                {t ? `${t.mode === "full" ? "[FULL] " : "[INCREMENTAL] "}${t.message || "…"}` : "Iniciando..."}
              </span>
              <div className="flex items-center gap-3">
                <span className="text-xs font-bold">{t?.progress ?? 0}%</span>
                <button type="button" className="text-[11px] px-2 py-0.5 rounded-lg" style={{ color: "var(--negativo)" }} disabled={!tarefaId || terminou || cancelar.isPending} onClick={() => cancelar.mutate()}>
                  Cancelar
                </button>
              </div>
            </div>
            <div className="w-full h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
              <div className="h-full rounded-full" style={{ width: `${t?.progress ?? 0}%`, background: "var(--primary)" }} />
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
                      Nenhum sync ainda
                    </td>
                  </tr>
                )}
                {entidades.map((r) => {
                  const st = r.status || "pending";
                  return (
                    <tr key={r.entity_type} className="border-b" style={{ borderColor: "var(--border)" }}>
                      <td className="py-2 pr-2 font-medium">{ROTULOS[r.entity_type] || r.entity_type}</td>
                      <td className="py-2 pr-2 text-xs" style={mute}>
                        {ts(r.last_sync_at)}
                      </td>
                      <td className="py-2 pr-2 text-right">{fmt(r.records_synced)}</td>
                      <td className="py-2 text-xs font-semibold uppercase" style={{ color: st === "completed" ? "var(--positivo)" : st === "error" ? "var(--negativo)" : "var(--aviso)" }}>
                        {st}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
        <div className="cartao p-5">
          <h3 className="text-sm font-bold mb-4">Log da última sincronização</h3>
          <div className="max-h-72 overflow-y-auto p-3" data-log>
            {!tarefaId && !iniciando && (
              <p className="text-xs" style={mute}>
                Nenhuma sincronização executada nesta sessão.
              </p>
            )}
            {(iniciando || (tarefaId && !t?.log)) && (
              <p className="text-xs" style={mute}>
                Conectando…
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
        <h3 className="text-sm font-bold mb-4">Negócios por Pipeline / Etapa</h3>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="text-[10px] uppercase tracking-wider border-b" style={{ ...mute, borderColor: "var(--border)" }}>
                <th className="pb-2">Pipeline</th>
                <th className="pb-2">Etapa</th>
                <th className="pb-2 text-right">Negócios</th>
                <th className="pb-2 text-right">%</th>
              </tr>
            </thead>
            <tbody>
              {funil.isPending && (
                <tr>
                  <td colSpan={4} className="py-4 text-center" style={mute}>
                    Carregando...
                  </td>
                </tr>
              )}
              {funil.data && porEtapa.length === 0 && (
                <tr>
                  <td colSpan={4} className="py-4 text-center" style={mute}>
                    Nenhum dado
                  </td>
                </tr>
              )}
              {porEtapa.map((s, i) => (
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

      <div className="cartao p-5">
        <div className="flex flex-wrap items-end justify-between gap-3 mb-4">
          <div>
            <h3 className="text-sm font-bold">Depara Kommo → Bwipo</h3>
            <p className="text-xs mt-1" style={mute}>
              Busca nos dois CRMs. Casa automático por RGM, CPF, telefone, e-mail ou nome. Dá para vincular na mão.
            </p>
          </div>
          <form
            className="flex gap-2"
            onSubmit={(e) => {
              e.preventDefault();
              const q = busca.trim();
              if (q === termo) void depara.refetch();
              else setTermo(q);
            }}
          >
            <input type="search" className="controle w-72" placeholder="Nome, RGM, telefone ou ID Kommo…" value={busca} onChange={(e) => setBusca(e.target.value)} />
            <button type="submit" className="controle">
              Buscar
            </button>
          </form>
        </div>
        {depara.data ? (
          <CartaoDepara d={depara.data} vinculando={vincular.isPending} onVincular={(k, b) => vincular.mutate({ id: k.id, nome: k.name || "", bwipo: b })} />
        ) : (
          <p className="text-xs" style={mute}>
            Rode um sync ou busque um nome para ver o depara.
          </p>
        )}
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
