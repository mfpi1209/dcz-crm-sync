import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../api";
import { GraficoRosca } from "./recadastros/GraficoRosca";

/**
 * Dashboard de Recadastros (página `recadastros`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_recadastros.html + static/js/recadastros.js): `GET /api/recadastros?from=&to=`
 * ao abrir (hoje a hoje) e a cada "Atualizar". O Flask consulta o webhook do n8n; falha dele vem
 * como `status` ERROR ou TIMEOUT com a mensagem. Só leitura.
 */

interface Origem {
  origem: string;
  total_recadastros: number;
}
interface Periodo {
  from: string;
  to: string;
}

const fmt = (n: number) => n.toLocaleString("pt-BR");

function hojeBrasil(): string {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "America/Sao_Paulo", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date());
}
function dataBR(iso: string): string {
  const [a, m, d] = iso.split("-");
  return `${d}/${m}/${a}`;
}

/** Aceita as formas de resposta do webhook e normaliza origem e total. */
export function normalizar(payload: unknown): Origem[] {
  const p = payload as { data?: unknown; rows?: unknown; result?: unknown; results?: unknown } | null;
  const bruto = [payload, p?.data, p?.rows, p?.result, p?.results].find(Array.isArray) as Record<string, unknown>[] | undefined;
  return (bruto ?? [])
    .map((i) => ({
      origem: String(i?.origem ?? i?.site ?? i?.source ?? "Sem origem"),
      total_recadastros: Number(i?.total_recadastros ?? i?.total ?? i?.count ?? i?.quantidade ?? 0),
    }))
    .filter((i) => i.origem && !Number.isNaN(i.total_recadastros));
}

async function carregar(p: Periodo): Promise<Origem[]> {
  const params = new URLSearchParams();
  if (p.from) params.append("from", p.from);
  if (p.to) params.append("to", p.to);
  const payload = await api<{ status?: string; error?: string; data?: unknown }>(`/api/recadastros?${params.toString()}`);
  if (payload.status === "ERROR" || payload.status === "TIMEOUT") throw new Error(payload.error || "Erro ao consultar webhook");
  return normalizar(payload.data || payload);
}

export function Recadastros() {
  const [de, setDe] = useState(hojeBrasil);
  const [ate, setAte] = useState(hojeBrasil);
  const [enviado, setEnviado] = useState<Periodo>(() => ({ from: hojeBrasil(), to: hojeBrasil() }));
  const q = useQuery({ queryKey: ["recadastros", enviado.from, enviado.to], queryFn: () => carregar(enviado) });

  const dados = useMemo(() => q.data ?? [], [q.data]);
  const total = dados.reduce((a, i) => a + i.total_recadastros, 0);
  const topo = dados.length ? [...dados].sort((a, b) => b.total_recadastros - a.total_recadastros)[0] : null;
  const rotulos = useMemo(() => dados.map((i) => i.origem), [dados]);
  const valores = useMemo(() => dados.map((i) => i.total_recadastros), [dados]);

  function atualizar() {
    const novo = { from: de || hojeBrasil(), to: ate || hojeBrasil() };
    if (novo.from === enviado.from && novo.to === enviado.to) void q.refetch();
    else setEnviado(novo);
  }

  const carregando = q.isFetching;
  const atualizadoEm = q.dataUpdatedAt ? new Date(q.dataUpdatedAt).toLocaleString("pt-BR") : null;

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <span className="text-xs px-3 py-1.5 rounded-full border" style={{ color: "var(--text-muted)", borderColor: "var(--border)" }}>
          {q.isPending ? "Carregando dados..." : atualizadoEm ? `Atualizado em ${atualizadoEm}` : "Sem atualização"}
        </span>
        <div className="flex flex-wrap items-end gap-3">
          <label className="text-xs font-semibold uppercase flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            Data inicial
            <input type="date" className="controle" value={de} onChange={(e) => setDe(e.target.value)} />
          </label>
          <label className="text-xs font-semibold uppercase flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            Data final
            <input type="date" className="controle" value={ate} onChange={(e) => setAte(e.target.value)} />
          </label>
          <button type="button" className="controle controle-primario" disabled={carregando} onClick={atualizar}>
            {carregando ? "Atualizando..." : "Atualizar"}
          </button>
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <div className="cartao p-5">
          <p className="text-[11px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
            Total de Recadastros
          </p>
          <p className="text-4xl font-bold" data-card="total">
            {q.data ? fmt(total) : "..."}
          </p>
          <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
            {`Período: ${dataBR(enviado.from)} até ${dataBR(enviado.to)}`}
          </p>
        </div>
        <div className="cartao p-5">
          <p className="text-[11px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
            Origens Encontradas
          </p>
          <p className="text-4xl font-bold" data-card="origens">
            {q.data ? dados.length : "..."}
          </p>
          <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
            Sites/origens no retorno
          </p>
        </div>
        <div className="cartao p-5">
          <p className="text-[11px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
            Origem com Maior Volume
          </p>
          <p className="text-2xl font-bold truncate" data-card="topo" title={topo?.origem ?? ""}>
            {topo?.origem ?? "—"}
          </p>
          <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
            {topo ? `${fmt(topo.total_recadastros)} recadastros` : "Sem dados"}
          </p>
        </div>
      </div>

      {q.isError && !carregando && (
        <p role="alert" className="text-sm cartao p-4" style={{ color: "var(--negativo)" }}>
          {(q.error as Error).message || "Não foi possível carregar os dados da webhook agora."}
        </p>
      )}
      {q.data && !carregando && dados.length === 0 && (
        <p role="status" className="text-sm cartao p-4" style={{ color: "var(--negativo)" }}>
          Nenhum recadastro encontrado para o período selecionado.
        </p>
      )}

      <div className="cartao overflow-hidden">
        <div className="px-6 py-4 border-b" style={{ borderColor: "var(--border)" }}>
          <h3 className="text-lg font-semibold">Distribuição por Origem</h3>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            Participação percentual de cada origem no total de recadastros
          </p>
        </div>
        <div className="p-6 h-[380px]">
          {carregando && (
            <p className="h-full flex items-center justify-center text-sm" style={{ color: "var(--text-muted)" }}>
              Carregando dados...
            </p>
          )}
          {!carregando && dados.length > 0 && <GraficoRosca rotulos={rotulos} valores={valores} descricao="Distribuição dos recadastros por origem" />}
          {!carregando && dados.length === 0 && (
            <p className="h-full flex items-center justify-center text-sm" style={{ color: "var(--text-muted)" }}>
              Nenhum dado encontrado para o período selecionado.
            </p>
          )}
        </div>
      </div>

      <div className="cartao overflow-hidden">
        <div className="px-6 py-4 border-b" style={{ borderColor: "var(--border)" }}>
          <h3 className="text-lg font-semibold">Detalhamento</h3>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            Distribuição das origens dentro do período selecionado.
          </p>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-sm text-left">
            <thead>
              <tr className="text-[10px] uppercase tracking-wider border-b" style={{ color: "var(--text-muted)", borderColor: "var(--border)" }}>
                <th className="px-6 py-3">Origem</th>
                <th className="px-6 py-3">Total de recadastros</th>
                <th className="px-6 py-3">Participação</th>
              </tr>
            </thead>
            <tbody>
              {dados.map((r, i) => {
                const p = total ? ((r.total_recadastros / total) * 100).toFixed(1) : "0.0";
                return (
                  <tr key={i} className="border-b" style={{ borderColor: "var(--border)" }}>
                    <td className="px-6 py-3 font-mono font-medium truncate">{r.origem}</td>
                    <td className="px-6 py-3 tabular-nums font-medium">{fmt(r.total_recadastros)}</td>
                    <td className="px-6 py-3">
                      <div className="flex items-center gap-3 flex-wrap">
                        <div className="w-36 sm:w-44 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                          <div className="h-full rounded-full" style={{ width: `${Math.max(parseFloat(p), 4)}%`, background: "var(--primary)" }} />
                        </div>
                        <span className="font-semibold tabular-nums">{p}%</span>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        {q.data && dados.length === 0 && (
          <p className="p-8 text-center text-sm border-t" style={{ color: "var(--text-muted)", borderColor: "var(--border)" }}>
            Nenhum dado encontrado para exibir.
          </p>
        )}
      </div>
    </div>
  );
}
