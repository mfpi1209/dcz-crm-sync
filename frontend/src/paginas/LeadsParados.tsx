import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Leads parados (página `leads_parados`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_leads_parados.html + static/js/leads_parados.js). Lista
 * `GET /api/leads-parados?horas=` e distribui os marcados por `POST /api/leads-parados/distribuir`.
 * Quem pode usar é decidido pelo servidor (página `leads_parados`).
 */

export interface LeadParado {
  id: number;
  name: string;
  responsible_user_id: number | null;
  contact_id: number | null;
  consultor: string;
  updated_at: string;
  tempo_parado: string;
  segundos_parado: number;
}
interface Lista {
  leads?: LeadParado[];
  total?: number;
}
interface RespDistribuir {
  ok?: boolean;
  total?: number;
  error?: string;
}

const HORAS = [1, 2, 3, 4, 6, 12, 24];
const URL_KOMMO_LEAD = "https://admamoeduitcombr.kommo.com/leads/detail/";

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

export function tempoMedio(leads: LeadParado[]): string {
  const media = leads.reduce((a, l) => a + (l.segundos_parado || 0), 0) / leads.length;
  const h = Math.floor(media / 3600);
  const m = Math.floor((media % 3600) / 60);
  return h > 0 ? `${h}h ${m}min` : `${m}min`;
}

function corTempo(seg: number): string {
  if (seg >= 7200) return "var(--negativo)";
  if (seg >= 3600) return "#b45309";
  return "var(--text-secondary)";
}

export function LeadsParados() {
  const cliente = useQueryClient();
  const [horas, setHoras] = useState("1");
  const [consultor, setConsultor] = useState("");
  const [marcados, setMarcados] = useState<Set<number>>(new Set());
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erroAcao, setErroAcao] = useState<string | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const q = useQuery({
    queryKey: ["leads-parados", horas],
    queryFn: () => api<Lista>(`/api/leads-parados?horas=${horas}`),
  });

  // A seleção vale só para a lista na tela: nova carga, nova seleção (como na antiga).
  useEffect(() => {
    setMarcados(new Set());
  }, [q.dataUpdatedAt, consultor]);

  const todos = q.data?.leads ?? [];
  const nomes = new Map<number, string>();
  for (const l of todos) {
    if (l.responsible_user_id && l.consultor && l.consultor !== "—") nomes.set(l.responsible_user_id, l.consultor);
  }
  const opcoes = [...nomes.entries()].sort((a, b) => a[1].localeCompare(b[1]));
  const filtro = opcoes.some(([id]) => String(id) === consultor) ? consultor : "";
  const leads = filtro ? todos.filter((l) => String(l.responsible_user_id) === filtro) : todos;

  const distribuir = useMutation({
    mutationFn: (sel: LeadParado[]) =>
      api<RespDistribuir>("/api/leads-parados/distribuir", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          leads: sel.map((l) => ({
            lead_id: l.id,
            contact_id: l.contact_id || null,
            responsible_user_id: l.responsible_user_id || null,
          })),
        }),
      }),
    onSuccess: (d) => {
      setErroAcao(null);
      setAviso({ tipo: "sucesso", texto: `Concluído! (${d.total || 0} leads)` });
      void cliente.invalidateQueries({ queryKey: ["leads-parados"] });
    },
    onError: (e) => setErroAcao(`Erro: ${textoErro(e)}`),
  });

  function aoDistribuir() {
    const sel = leads.filter((l) => marcados.has(l.id));
    if (!sel.length) {
      setErroAcao("Selecione pelo menos um lead para distribuir.");
      return;
    }
    setErroAcao(null);
    distribuir.mutate(sel);
  }

  function alternar(id: number) {
    setMarcados((s) => {
      const n = new Set(s);
      if (n.has(id)) n.delete(id);
      else n.add(id);
      return n;
    });
  }
  const todosMarcados = leads.length > 0 && leads.every((l) => marcados.has(l.id));

  return (
    <div className="flex flex-col gap-5 max-w-7xl">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
          Leads em atendimento sem interação há mais de 1 hora.
        </p>
        <div className="flex flex-wrap items-end gap-3">
          <label className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1">Mín. parado</span>
            <select className="controle" value={horas} onChange={(e) => setHoras(e.target.value)}>
              {HORAS.map((h) => (
                <option key={h} value={h}>
                  {h === 1 ? "1 hora" : `${h} horas`}
                </option>
              ))}
            </select>
          </label>
          <label className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1">Consultor</span>
            <select className="controle min-w-[160px]" value={filtro} onChange={(e) => setConsultor(e.target.value)}>
              <option value="">Todos</option>
              {opcoes.map(([id, nome]) => (
                <option key={id} value={id}>
                  {nome}
                </option>
              ))}
            </select>
          </label>
          {leads.length > 0 && !q.isFetching && (
            <span className="text-xs font-bold" data-total>
              {leads.length} {leads.length === 1 ? "lead parado" : "leads parados"}
            </span>
          )}
          {marcados.size > 0 && (
            <span className="text-xs font-bold" data-selecionados>
              {marcados.size} {marcados.size > 1 ? "selecionados" : "selecionado"}
            </span>
          )}
          <button type="button" className="controle controle-primario" disabled={distribuir.isPending} onClick={aoDistribuir}>
            {distribuir.isPending ? "Distribuindo... aguarde" : "Distribuir"}
          </button>
          <button type="button" className="controle" disabled={q.isFetching} onClick={() => void q.refetch()}>
            Atualizar
          </button>
        </div>
      </div>

      {erroAcao && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroAcao}
        </p>
      )}

      {q.isFetching && (
        <p className="text-center py-12 text-sm cartao" style={{ color: "var(--text-muted)" }}>
          Carregando leads parados...
        </p>
      )}
      {q.isError && !q.isFetching && (
        <p role="alert" className="text-center py-12 text-sm cartao" style={{ color: "var(--negativo)" }}>
          {textoErro(q.error)}
        </p>
      )}
      {q.data && !q.isFetching && leads.length === 0 && (
        <div className="text-center py-12 cartao">
          <p className="text-lg font-semibold">Nenhum lead parado</p>
          <p className="text-sm mt-1" style={{ color: "var(--text-muted)" }}>
            Todos os leads em atendimento foram atualizados no intervalo escolhido.
          </p>
        </div>
      )}
      {q.data && !q.isFetching && leads.length > 0 && (
        <>
          <div className="cartao p-4 flex items-center gap-4" data-media>
            <div>
              <p className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
                Tempo médio parado
              </p>
              <p className="text-xl font-bold tabular-nums">{tempoMedio(leads)}</p>
            </div>
          </div>
          <div className="cartao overflow-hidden">
            <div className="overflow-x-auto">
              <table className="w-full text-sm text-left">
                <thead>
                  <tr className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
                    <th className="px-4 py-3 w-10">
                      <input
                        type="checkbox"
                        aria-label="Marcar todos"
                        checked={todosMarcados}
                        onChange={(e) => setMarcados(e.target.checked ? new Set(leads.map((l) => l.id)) : new Set())}
                      />
                    </th>
                    <th className="px-4 py-3">ID Lead</th>
                    <th className="px-4 py-3">Nome do lead</th>
                    <th className="px-4 py-3">Consultor</th>
                    <th className="px-4 py-3">Última atualização</th>
                    <th className="px-4 py-3">Tempo parado</th>
                  </tr>
                </thead>
                <tbody>
                  {leads.map((l) => (
                    <tr key={l.id} className="border-t" style={{ borderColor: "var(--border)" }}>
                      <td className="px-4 py-3">
                        <input
                          type="checkbox"
                          aria-label={`Marcar lead ${l.id}`}
                          checked={marcados.has(l.id)}
                          onChange={() => alternar(l.id)}
                        />
                      </td>
                      <td className="px-4 py-3 font-mono text-xs">
                        <a href={`${URL_KOMMO_LEAD}${l.id}`} target="_blank" rel="noopener noreferrer" className="underline">
                          {l.id}
                        </a>
                      </td>
                      <td className="px-4 py-3 font-medium">{l.name}</td>
                      <td className="px-4 py-3">{l.consultor}</td>
                      <td className="px-4 py-3 text-xs tabular-nums">{l.updated_at}</td>
                      <td className="px-4 py-3 tabular-nums font-semibold" style={{ color: corTempo(l.segundos_parado) }}>
                        {l.tempo_parado}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </>
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
