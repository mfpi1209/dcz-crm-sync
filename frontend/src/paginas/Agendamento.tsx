import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Agendamento (página `schedule`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_schedule.html + loadSchedules/toggleSchedule/deleteSchedule
 * em static/js/config.js). Criar agendamento continua desativado (DataCrazy).
 */

export interface Agendamento {
  id: string;
  job_type: string;
  cron_days: string;
  cron_hour: number;
  cron_minute: number;
  enabled: boolean;
  last_run_at?: string | null;
  next_run?: string | null;
}

interface Lista {
  schedules?: Agendamento[];
}

const DIAS: Record<string, string> = {
  "*": "Todos os dias",
  "0,1,2,3,4": "Seg — Sex",
  "0": "Seg",
  "1": "Ter",
  "2": "Qua",
  "3": "Qui",
  "4": "Sex",
  "5": "Sáb",
  "6": "Dom",
};
const TIPOS: Record<string, string> = { sync_delta: "Sync Delta", sync_full: "Sync Full" };

const CHAVE = ["schedules"] as const;

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function Linha({
  s,
  ocupado,
  onAlternar,
  onExcluir,
}: {
  s: Agendamento;
  ocupado: boolean;
  onAlternar: () => void;
  onExcluir: () => void;
}) {
  const cor =
    s.job_type === "sync_full"
      ? "bg-purple-500/15 text-purple-700 dark:text-purple-300 border-purple-500/30"
      : "bg-blue-500/15 text-blue-700 dark:text-blue-300 border-blue-500/30";
  const hora = `${String(s.cron_hour).padStart(2, "0")}:${String(s.cron_minute).padStart(2, "0")}`;
  return (
    <li className="cartao p-4 flex flex-wrap items-center justify-between gap-3">
      <div className="flex items-center gap-4">
        <span className={`inline-flex text-[11px] font-semibold px-2.5 py-0.5 rounded-full border ${cor}`}>
          {TIPOS[s.job_type] ?? s.job_type}
        </span>
        <div>
          <p className="text-sm font-semibold" style={{ color: "var(--text-primary)" }}>
            {DIAS[s.cron_days] ?? s.cron_days} às {hora}
          </p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {s.last_run_at ? `Última execução: ${s.last_run_at}` : "Nunca executado"}
            {s.next_run ? ` · Próxima: ${s.next_run}` : ""}
          </p>
        </div>
      </div>
      <div className="flex items-center gap-2">
        <span
          className={`inline-flex text-[11px] font-semibold px-2.5 py-0.5 rounded-full border ${
            s.enabled
              ? "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300 border-emerald-500/30"
              : "border-[var(--border)]"
          }`}
          style={s.enabled ? undefined : { color: "var(--text-muted)" }}
        >
          {s.enabled ? "Ativo" : "Inativo"}
        </span>
        <button type="button" className="controle" disabled={ocupado} onClick={onAlternar}>
          {s.enabled ? "Desativar" : "Ativar"}
        </button>
        <button
          type="button"
          className="controle"
          style={{ color: "var(--negativo)" }}
          disabled={ocupado}
          onClick={onExcluir}
        >
          Excluir
        </button>
      </div>
    </li>
  );
}

export function AgendamentoTela() {
  const cliente = useQueryClient();
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const q = useQuery({ queryKey: CHAVE, queryFn: () => api<Lista>("/api/schedules") });

  const alternar = useMutation({
    mutationFn: (s: Agendamento) => api<{ ok?: boolean; error?: string }>(`/api/schedules/${encodeURIComponent(s.id)}/toggle`, { method: "POST" }),
    onSuccess: (d, s) => {
      if (d?.error) {
        setErro(d.error);
        return;
      }
      setErro(null);
      setAviso({ tipo: "sucesso", texto: s.enabled ? "Agendamento desativado." : "Agendamento ativado." });
      void cliente.invalidateQueries({ queryKey: CHAVE });
    },
    onError: (e) => setErro(textoErro(e)),
  });

  const excluir = useMutation({
    mutationFn: (s: Agendamento) => api<{ ok?: boolean; error?: string }>(`/api/schedules/${encodeURIComponent(s.id)}`, { method: "DELETE" }),
    onSuccess: (d) => {
      if (d?.error) {
        setErro(d.error);
        return;
      }
      setErro(null);
      setAviso({ tipo: "sucesso", texto: "Agendamento excluído." });
      void cliente.invalidateQueries({ queryKey: CHAVE });
    },
    onError: (e) => setErro(textoErro(e)),
  });

  function pedirExclusao(s: Agendamento) {
    if (!window.confirm("Excluir este agendamento?")) return;
    setErro(null);
    excluir.mutate(s);
  }

  const lista = q.data?.schedules ?? [];
  const ocupado = alternar.isPending || excluir.isPending;

  return (
    <div className="flex flex-col gap-6 max-w-5xl">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>Configure sincronizações automáticas.</p>

      <section className="cartao p-5" aria-label="Novo agendamento">
        <h2 className="text-sm mb-4">Novo agendamento</h2>
        <div
          className="mb-4 p-3 rounded-lg border border-amber-500/30 bg-amber-500/10 text-xs leading-relaxed"
          style={{ color: "var(--text-secondary)" }}
        >
          Agendamentos DataCrazy (<code>sync_delta</code> / <code>sync_full</code>) foram desativados. Use
          Sync/Delta CRM Comercial (Kommo) para sincronização comercial.
        </div>
        <div className="flex flex-wrap gap-4 items-end opacity-60">
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Tipo</span>
            <select className="controle" disabled defaultValue="disabled">
              <option value="disabled">Desativado (DataCrazy)</option>
            </select>
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Dias</span>
            <select className="controle" disabled defaultValue="*">
              <option value="*">—</option>
            </select>
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Hora</span>
            <input type="number" className="controle w-20" defaultValue={0} min={0} max={23} disabled />
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Minuto</span>
            <input type="number" className="controle w-20" defaultValue={0} min={0} max={59} disabled />
          </label>
          <button type="button" className="controle controle-primario" disabled>
            Salvar
          </button>
        </div>
      </section>

      <section className="cartao overflow-hidden" aria-label="Agendamentos ativos">
        <div className="flex items-center justify-between px-5 pt-5 pb-3">
          <h2 className="text-sm">Agendamentos ativos</h2>
          <button type="button" className="controle" disabled={q.isFetching} onClick={() => q.refetch()}>
            {q.isFetching ? "Atualizando…" : "Atualizar"}
          </button>
        </div>
        <div className="p-4">
          {erro && (
            <p role="alert" className="mb-3 text-sm" style={{ color: "var(--negativo)" }}>
              {erro}
            </p>
          )}
          {q.isPending && (
            <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>
          )}
          {q.isError && (
            <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
              Não foi possível carregar: {textoErro(q.error)}
            </p>
          )}
          {q.data && lista.length === 0 && (
            <p className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhum agendamento configurado.</p>
          )}
          {lista.length > 0 && (
            <ul className="flex flex-col gap-3">
              {lista.map((s) => (
                <Linha
                  key={s.id}
                  s={s}
                  ocupado={ocupado}
                  onAlternar={() => {
                    setErro(null);
                    alternar.mutate(s);
                  }}
                  onExcluir={() => pedirExclusao(s)}
                />
              ))}
            </ul>
          )}
        </div>
      </section>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
