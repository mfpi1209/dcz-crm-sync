import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Tracker de Tarefas - TI (página `tracker_tarefas`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_tracker_tarefas.html + static/js/tracker_tarefas.js): lista
 * `GET /api/tracker-tarefas`, cria com `POST`, edita com `PATCH /<id>` e exclui com `DELETE /<id>`
 * (com confirmação). O servidor só aceita admin.
 */

export interface Tarefa {
  id: number;
  data_inicio?: string | null;
  responsavel?: string | null;
  descricao?: string | null;
  mes?: string | null;
  data_final?: string | null;
  status?: string | null;
}
interface Resp {
  ok?: boolean;
  rows?: Tarefa[];
  error?: string;
}
interface Rascunho {
  data_inicio: string;
  responsavel: string;
  descricao: string;
  mes: string;
  data_final: string;
  status: string;
}

const API = "/api/tracker-tarefas";
const STATUS = ["Pendente", "Em andamento", "Concluído"];
const MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"];
const RESPONSAVEIS = ["Gustavo", "Luan", "Raphael", "William"];
const CHAVE = ["tracker-tarefas"] as const;

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function parseData(t: Tarefa) {
  const m = String(t.data_inicio || "").match(/(\d{1,2})\/(\d{1,2})\/(\d{4})/);
  if (!m) return null;
  const d = parseInt(m[1], 10);
  const mo = parseInt(m[2], 10);
  const y = parseInt(m[3], 10);
  if (!mo || !y) return null;
  return { y, mo, d };
}

export function chaveMes(t: Tarefa): { key: string; label: string } | null {
  const mes = String(t.mes || "").trim();
  if (mes) {
    const i = MESES.findIndex((n) => n.localeCompare(mes, "pt-BR", { sensitivity: "accent" }) === 0);
    if (i >= 0) return { key: String(i + 1).padStart(2, "0"), label: MESES[i] };
    return { key: mes.toLowerCase(), label: mes };
  }
  const dt = parseData(t);
  if (dt) return { key: String(dt.mo).padStart(2, "0"), label: MESES[dt.mo - 1] };
  return null;
}

export function ordenar(rows: Tarefa[]): Tarefa[] {
  const k = (t: Tarefa) => {
    const d = parseData(t);
    return d ? d.y * 10000 + d.mo * 100 + d.d : 0;
  };
  return rows.slice().sort((a, b) => k(b) - k(a) || (b.id || 0) - (a.id || 0));
}

function corStatus(s?: string | null): string {
  if (s === "Concluído") return "var(--positivo)";
  if (s === "Em andamento") return "var(--aviso)";
  return "var(--negativo)";
}

function rascunhoDe(t: Tarefa | null): Rascunho {
  return {
    data_inicio: t?.data_inicio || "",
    responsavel: t?.responsavel || "",
    descricao: t?.descricao || "",
    mes: t?.mes || "",
    data_final: t?.data_final || "",
    status: t?.status || "Pendente",
  };
}

function LinhaEdicao({
  inicial,
  ocupado,
  onSalvar,
  onCancelar,
}: {
  inicial: Tarefa | null;
  ocupado: boolean;
  onSalvar: (r: Rascunho) => void;
  onCancelar: () => void;
}) {
  const [r, setR] = useState<Rascunho>(() => rascunhoDe(inicial));
  const set = (k: keyof Rascunho) => (e: { target: { value: string } }) => setR((x) => ({ ...x, [k]: e.target.value }));
  return (
    <tr>
      <td><input className="controle w-full" aria-label="Data início" value={r.data_inicio} onChange={set("data_inicio")} placeholder="DD/MM/AAAA" /></td>
      <td>
        <select className="controle w-full" aria-label="Responsável" value={r.responsavel} onChange={set("responsavel")}>
          <option value=""></option>
          {RESPONSAVEIS.map((n) => <option key={n} value={n}>{n}</option>)}
        </select>
      </td>
      <td><input className="controle w-full" aria-label="Descrição" value={r.descricao} onChange={set("descricao")} placeholder="Descrição" autoFocus /></td>
      <td>
        <select className="controle w-full" aria-label="Mês" value={r.mes} onChange={set("mes")}>
          <option value=""></option>
          {MESES.map((m) => <option key={m} value={m}>{m}</option>)}
        </select>
      </td>
      <td><input className="controle w-full" aria-label="Data final" value={r.data_final} onChange={set("data_final")} placeholder="DD/MM/AAAA" /></td>
      <td>
        <select className="controle w-full" aria-label="Status" value={r.status} onChange={set("status")}>
          {STATUS.map((s) => <option key={s} value={s}>{s}</option>)}
        </select>
      </td>
      <td className="whitespace-nowrap">
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => onSalvar(r)}>Salvar</button>{" "}
        <button type="button" className="controle" disabled={ocupado} onClick={onCancelar}>Cancelar</button>
      </td>
    </tr>
  );
}

export function TrackerTarefas() {
  const cliente = useQueryClient();
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [mes, setMes] = useState("");
  const [resp, setResp] = useState("");
  const [editando, setEditando] = useState<number | null>(null);
  const [novo, setNovo] = useState(false);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const q = useQuery({
    queryKey: CHAVE,
    queryFn: async () => {
      const d = await api<Resp>(API);
      if (d.ok === false) throw new Error(d.error || "Falha ao carregar");
      return ordenar(d.rows ?? []);
    },
  });
  const linhas = useMemo(() => q.data ?? [], [q.data]);

  const meses = useMemo(() => {
    const m = new Map<string, string>();
    linhas.forEach((t) => {
      const k = chaveMes(t);
      if (k) m.set(k.key, k.label);
    });
    return [...m.entries()].sort((a, b) => b[0].localeCompare(a[0]));
  }, [linhas]);
  const responsaveis = useMemo(
    () => [...new Set(linhas.map((t) => t.responsavel).filter((x): x is string => !!x))].sort((a, b) => a.localeCompare(b, "pt-BR")),
    [linhas],
  );
  // Filtro que sumiu da lista recarregada volta para "Todos" (como a antiga).
  const mesAtivo = meses.some(([k]) => k === mes) ? mes : "";
  const respAtivo = responsaveis.includes(resp) ? resp : "";

  const visiveis = linhas.filter((t) => {
    if (mesAtivo) {
      const k = chaveMes(t);
      if (!k || k.key !== mesAtivo) return false;
    }
    if (respAtivo && (t.responsavel || "") !== respAtivo) return false;
    return true;
  });
  const conta = (s: string) => visiveis.filter((t) => t.status === s).length;

  function depois(texto: string) {
    setErro(null);
    setEditando(null);
    setNovo(false);
    setAviso({ tipo: "sucesso", texto });
    void cliente.invalidateQueries({ queryKey: CHAVE });
  }
  async function enviar(metodo: string, url: string, corpo?: Rascunho) {
    const d = await api<Resp>(url, {
      method: metodo,
      headers: { "Content-Type": "application/json" },
      body: corpo ? JSON.stringify(corpo) : undefined,
    });
    if (d?.ok === false) throw new Error(d.error || "Falha na operação");
    return d;
  }

  const salvar = useMutation({
    mutationFn: ({ id, r }: { id: number | null; r: Rascunho }) =>
      id === null ? enviar("POST", API, r) : enviar("PATCH", `${API}/${id}`, r),
    onSuccess: (_d, v) => depois(v.id === null ? "Tarefa criada." : "Tarefa atualizada."),
    onError: (e) => setErro(`Erro ao salvar: ${textoErro(e)}`),
  });
  const excluir = useMutation({
    mutationFn: (id: number) => enviar("DELETE", `${API}/${id}`),
    onSuccess: () => depois("Tarefa excluída."),
    onError: (e) => setErro(`Erro ao excluir: ${textoErro(e)}`),
  });

  function aoSalvar(id: number | null, r: Rascunho) {
    const corpo: Rascunho = {
      data_inicio: r.data_inicio.trim(),
      responsavel: r.responsavel.trim(),
      descricao: r.descricao.trim(),
      mes: r.mes.trim(),
      data_final: r.data_final.trim(),
      status: r.status,
    };
    if (!corpo.descricao) {
      setErro("Informe a descrição.");
      return;
    }
    setErro(null);
    salvar.mutate({ id, r: corpo });
  }
  function aoExcluir(id: number) {
    if (!window.confirm(`Excluir a tarefa #${id}?`)) return;
    setErro(null);
    excluir.mutate(id);
  }

  const ocupado = salvar.isPending || excluir.isPending;
  const erroLista = q.isError ? `Erro ao carregar: ${textoErro(q.error)}` : null;

  return (
    <div className="flex flex-col gap-6 max-w-6xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Organização das tarefas do time de TI. Clique em uma linha para editar.
        </p>
        <div className="flex gap-3">
          {[
            ["Pendentes", "Pendente"],
            ["Em andamento", "Em andamento"],
            ["Concluídas", "Concluído"],
          ].map(([rot, st]) => (
            <div key={st} className="cartao px-4 py-2 min-w-[110px]" data-testid={`total-${st}`}>
              <div className="text-[11px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>{rot}</div>
              <div className="text-xl font-bold" style={{ color: corStatus(st) }}>{q.data ? conta(st) : "—"}</div>
            </div>
          ))}
        </div>
      </div>

      {(erro || erroLista) && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erro ?? erroLista}
        </p>
      )}

      <section className="cartao p-5" aria-label="Tarefas">
        <div className="flex flex-wrap items-end justify-between gap-3 mb-3">
          <div className="flex flex-wrap items-end gap-3">
            <label className="text-xs" style={{ color: "var(--text-muted)" }}>
              <span className="block mb-1 font-semibold uppercase tracking-wider">Mês</span>
              <select className="controle min-w-[160px]" value={mesAtivo} onChange={(e) => setMes(e.target.value)}>
                <option value="">Todos os meses</option>
                {meses.map(([k, lab]) => <option key={k} value={k}>{lab}</option>)}
              </select>
            </label>
            <label className="text-xs" style={{ color: "var(--text-muted)" }}>
              <span className="block mb-1 font-semibold uppercase tracking-wider">Responsável</span>
              <select className="controle min-w-[160px]" value={respAtivo} onChange={(e) => setResp(e.target.value)}>
                <option value="">Todos</option>
                {responsaveis.map((n) => <option key={n} value={n}>{n}</option>)}
              </select>
            </label>
          </div>
          <button
            type="button"
            className="controle controle-primario"
            disabled={!q.data}
            onClick={() => {
              setNovo(true);
              setEditando(null);
            }}
          >
            Nova tarefa
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th>Data início</th>
                <th>Responsável</th>
                <th>Descrição</th>
                <th>Mês</th>
                <th>Data final</th>
                <th>Status</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {q.isPending && <tr><td colSpan={7} className="text-center" style={{ color: "var(--text-muted)" }}>Carregando…</td></tr>}
              {novo && <LinhaEdicao key="novo" inicial={null} ocupado={ocupado} onSalvar={(r) => aoSalvar(null, r)} onCancelar={() => setNovo(false)} />}
              {q.data && visiveis.length === 0 && !novo && (
                <tr><td colSpan={7} className="text-center" style={{ color: "var(--text-muted)" }}>Nenhuma tarefa com esses filtros.</td></tr>
              )}
              {visiveis.map((t) =>
                editando === t.id ? (
                  <LinhaEdicao key={t.id} inicial={t} ocupado={ocupado} onSalvar={(r) => aoSalvar(t.id, r)} onCancelar={() => setEditando(null)} />
                ) : (
                  <tr
                    key={t.id}
                    className="cursor-pointer"
                    title="Clique para editar"
                    onClick={() => {
                      setEditando(t.id);
                      setNovo(false);
                    }}
                  >
                    <td>{t.data_inicio}</td>
                    <td>{t.responsavel}</td>
                    <td className="font-semibold">{t.descricao}</td>
                    <td>{t.mes}</td>
                    <td>{t.data_final}</td>
                    <td>
                      <span className="inline-flex text-xs font-semibold px-3 py-1 rounded-full border border-[var(--border)]" style={{ color: corStatus(t.status) }}>
                        {t.status}
                      </span>
                    </td>
                    <td onClick={(e) => e.stopPropagation()}>
                      <button
                        type="button"
                        className="controle"
                        style={{ color: "var(--negativo)" }}
                        aria-label={`Excluir tarefa ${t.id}`}
                        disabled={ocupado}
                        onClick={() => aoExcluir(t.id)}
                      >
                        Excluir
                      </button>
                    </td>
                  </tr>
                ),
              )}
            </tbody>
          </table>
        </div>
      </section>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
