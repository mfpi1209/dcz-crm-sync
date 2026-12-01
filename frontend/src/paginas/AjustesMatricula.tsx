import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";

/**
 * Ajustes de Matrícula (página `ajustes_matricula`). Mesma API e mesmas regras da tela
 * antiga (templates/partials/_ajustes_matricula.html + static/js/ajustes_matricula.js).
 * Só admin revisa (o servidor também exige): quem não é admin vê o detalhe sem os campos.
 */

export interface Ajuste {
  id: number;
  status: string;
  tipo: string;
  user_id?: number;
  agent_name?: string | null;
  nome_aluno?: string | null;
  rgm?: string | null;
  kommo_lead_id?: string | number | null;
  curso?: string | null;
  polo?: string | null;
  data_matricula?: string | null;
  descricao?: string | null;
  resposta_admin?: string | null;
  created_at?: string | null;
  resolved_at?: string | null;
}

interface Lista {
  ajustes?: Ajuste[];
}
interface RespostaSalvar {
  ok?: boolean;
  conflito_aplicado?: boolean;
  aviso?: string;
  error?: string;
}

const TIPOS: Record<string, string> = {
  matricula_nao_computada: "Matrícula não computada",
  dados_incorretos: "Dados incorretos",
  evasao_indevida: "Evasão indevida",
};
const STATUS: Record<string, string> = {
  pendente: "Pendente",
  em_analise: "Em análise",
  aprovado: "Aprovado",
  rejeitado: "Rejeitado",
};
const COR: Record<string, string> = {
  pendente: "bg-amber-500/15 text-amber-700 dark:text-amber-300 border-amber-500/30",
  em_analise: "bg-blue-500/15 text-blue-700 dark:text-blue-300 border-blue-500/30",
  aprovado: "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300 border-emerald-500/30",
  rejeitado: "bg-red-500/15 text-red-700 dark:text-red-300 border-red-500/30",
};

function data(d?: string | null): string {
  if (!d) return "";
  const p = String(d).substring(0, 10).split("-");
  return p.length === 3 ? `${p[2]}/${p[1]}/${p[0]}` : d;
}

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function Campo({ rotulo, valor, mono, largo }: { rotulo: string; valor: string; mono?: boolean; largo?: boolean }) {
  return (
    <div className={largo ? "col-span-2" : undefined}>
      <span style={{ color: "var(--text-muted)" }}>{rotulo}</span>
      <p className={mono ? "font-mono" : undefined} style={{ color: "var(--text-primary)" }}>
        {valor}
      </p>
    </div>
  );
}

function Detalhe({
  a,
  admin,
  salvando,
  erro,
  onFechar,
  onSalvar,
}: {
  a: Ajuste;
  admin: boolean;
  salvando: boolean;
  erro: string | null;
  onFechar: () => void;
  onSalvar: (status: string, resposta: string) => void;
}) {
  const [status, setStatus] = useState(a.status);
  const [resposta, setResposta] = useState(a.resposta_admin ?? "");
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
      onClick={(e) => {
        if (e.target === e.currentTarget) onFechar();
      }}
    >
      <div role="dialog" aria-label="Revisar solicitação" className="cartao p-6 w-full max-w-xl max-h-[90vh] overflow-y-auto">
        <h2 className="text-sm mb-4">Revisar solicitação</h2>
        <div className="grid grid-cols-2 gap-3 text-xs">
          <Campo rotulo="Agente:" valor={a.agent_name || `Agente #${a.user_id}`} />
          <Campo rotulo="Tipo:" valor={TIPOS[a.tipo] ?? a.tipo} />
          <Campo rotulo="Nome do Aluno:" valor={a.nome_aluno || "—"} />
          <Campo rotulo="RGM:" valor={a.rgm || "—"} mono />
          <Campo rotulo="Curso:" valor={a.curso || "—"} />
          <Campo rotulo="Polo:" valor={a.polo || "—"} />
          <Campo rotulo="Data Matrícula:" valor={data(a.data_matricula)} />
          <Campo rotulo="Lead Kommo:" valor={String(a.kommo_lead_id || "—")} mono />
          <Campo rotulo="Justificativa:" valor={a.descricao || "—"} largo />
          <Campo rotulo="Enviada em:" valor={data(a.created_at)} largo />
          {a.resolved_at && <Campo rotulo="Resolvida em:" valor={data(a.resolved_at)} largo />}
        </div>
        {admin && (
          <>
            <hr className="my-4" style={{ borderColor: "var(--border)" }} />
            <div className="flex flex-col gap-3 text-xs">
              <label style={{ color: "var(--text-muted)" }}>
                <span className="block mb-1">Alterar Status</span>
                <select className="controle w-full" value={status} onChange={(e) => setStatus(e.target.value)}>
                  {Object.entries(STATUS).map(([v, r]) => (
                    <option key={v} value={v}>
                      {r}
                    </option>
                  ))}
                </select>
              </label>
              <label style={{ color: "var(--text-muted)" }}>
                <span className="block mb-1">Resposta ao Agente</span>
                <textarea
                  className="controle w-full h-20 resize-none"
                  placeholder="Adicione uma resposta..."
                  value={resposta}
                  onChange={(e) => setResposta(e.target.value)}
                />
              </label>
            </div>
          </>
        )}
        {erro && (
          <p role="alert" className="mt-3 text-sm" style={{ color: "var(--negativo)" }}>
            {erro}
          </p>
        )}
        <div className="flex justify-end gap-2 mt-4">
          <button type="button" className="controle" onClick={onFechar}>
            Fechar
          </button>
          {admin && (
            <button type="button" className="controle controle-primario" disabled={salvando} onClick={() => onSalvar(status, resposta)}>
              {salvando ? "Salvando…" : "Salvar"}
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

export function AjustesMatricula() {
  const cliente = useQueryClient();
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [filtro, setFiltro] = useState("");
  const [abertoId, setAbertoId] = useState<number | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erroSalvar, setErroSalvar] = useState<string | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const q = useQuery({
    queryKey: ["ajustes-matricula", filtro],
    queryFn: () => api<Lista>(`/api/ajustes-matricula${filtro ? `?status=${filtro}` : ""}`),
  });

  const salvar = useMutation({
    mutationFn: (v: { id: number; status: string; resposta: string }) =>
      api<RespostaSalvar>(`/api/ajustes-matricula/${v.id}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ status: v.status, resposta_admin: v.resposta }),
      }),
    onSuccess: (d, v) => {
      if (d?.error) {
        setErroSalvar(d.error);
        return;
      }
      setErroSalvar(null);
      setAbertoId(null);
      let texto = "Solicitação salva.";
      if (v.status === "aprovado" && d.conflito_aplicado) {
        texto = "Aprovado. A venda foi creditada ao consultor (mesma regra de Vendas em Conflito).";
      } else if (v.status === "aprovado" && d.aviso) {
        texto = `Aprovado. ${d.aviso}`;
      }
      setAviso({ tipo: "sucesso", texto });
      void cliente.invalidateQueries({ queryKey: ["ajustes-matricula"] });
    },
    onError: (e) => setErroSalvar(`Erro ao salvar: ${textoErro(e)}`),
  });

  const lista = q.data?.ajustes ?? [];
  const aberto = lista.find((a) => a.id === abertoId) ?? null;
  const contagem = (s: string) => lista.filter((a) => a.status === s).length;

  return (
    <div className="flex flex-col gap-5 max-w-7xl">
      <div className="flex flex-wrap items-center justify-end gap-2">
        <select
          className="controle"
          aria-label="Filtrar por status"
          value={filtro}
          onChange={(e) => setFiltro(e.target.value)}
        >
          <option value="">Todos os status</option>
          {Object.entries(STATUS).map(([v, r]) => (
            <option key={v} value={v}>
              {r}
            </option>
          ))}
        </select>
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-4 gap-3" aria-label="Totais">
        {Object.entries(STATUS).map(([v, r]) => (
          <div key={v} className="cartao p-4">
            <p className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
              {r}
            </p>
            <p className="text-2xl font-black" data-total={v}>
              {contagem(v)}
            </p>
          </div>
        ))}
      </div>

      {q.isPending && (
        <p className="text-xs text-center py-8" style={{ color: "var(--text-muted)" }}>
          Carregando...
        </p>
      )}
      {q.isError && (
        <p role="alert" className="text-xs text-center py-8" style={{ color: "var(--negativo)" }}>
          Erro ao carregar solicitações: {textoErro(q.error)}
        </p>
      )}
      {q.data && lista.length === 0 && (
        <p className="text-xs text-center py-8" style={{ color: "var(--text-muted)" }}>
          Nenhuma solicitação encontrada.
        </p>
      )}
      <ul className="flex flex-col gap-3">
        {lista.map((a) => (
          <li key={a.id}>
            <button
              type="button"
              className="cartao p-4 w-full text-left"
              aria-label={`Abrir solicitação ${a.id}`}
              onClick={() => {
                setErroSalvar(null);
                setAbertoId(a.id);
              }}
            >
              <span className="flex flex-wrap items-center gap-2 mb-2">
                <span className={`px-2 py-0.5 rounded-full text-[10px] font-bold border ${COR[a.status] ?? COR.pendente}`}>
                  {STATUS[a.status] ?? a.status}
                </span>
                <span className="text-[10px]" style={{ color: "var(--text-muted)" }}>
                  {TIPOS[a.tipo] ?? a.tipo}
                </span>
                <span className="text-[10px] ml-auto" style={{ color: "var(--text-muted)" }}>
                  {data(a.created_at)}
                </span>
              </span>
              <span className="flex flex-wrap gap-x-6 gap-y-1 mb-1 text-xs">
                <strong>{a.agent_name || `Agente #${a.user_id}`}</strong>
                <span>Aluno: <strong>{a.nome_aluno || "—"}</strong></span>
                <span>RGM: <span className="font-mono">{a.rgm || "—"}</span></span>
                <span>Lead: <span className="font-mono">{a.kommo_lead_id || "—"}</span></span>
              </span>
              <span className="block text-[10px] line-clamp-2" style={{ color: "var(--text-muted)" }}>
                {a.descricao || ""}
              </span>
              {a.resposta_admin && (
                <span className="block text-[10px] mt-1 text-blue-600 dark:text-blue-300">
                  <strong>Resposta:</strong> {a.resposta_admin}
                </span>
              )}
            </button>
          </li>
        ))}
      </ul>

      {aberto && (
        <Detalhe
          key={aberto.id}
          a={aberto}
          admin={admin}
          salvando={salvar.isPending}
          erro={erroSalvar}
          onFechar={() => setAbertoId(null)}
          onSalvar={(status, resposta) => {
            setErroSalvar(null);
            salvar.mutate({ id: aberto.id, status, resposta });
          }}
        />
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
