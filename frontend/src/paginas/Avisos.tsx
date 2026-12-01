import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso as Toastada } from "../fixadas";
import { useMe } from "../me";

/**
 * Avisos (página `avisos`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_avisos.html + static/js/avisos.js). Abas: Não lidos, Todos e, só para
 * admin, Gerenciar (criar, editar e desativar). O servidor também exige admin nas escritas.
 * Marcar como lido atualiza a contagem do sino da barra de cima (mesma query `avisos-nao-lidos`).
 */

export interface AvisoItem {
  id: number;
  titulo: string;
  corpo: string;
  prioridade: string;
  created_at?: string | null;
  autor?: string | null;
  lido?: boolean;
  active?: boolean;
  expires_at?: string | null;
  target_role?: string | null;
  target_user_ids?: number[] | null;
}
interface NaoLidos {
  count?: number;
  avisos?: AvisoItem[];
}
interface Usuario {
  id: number;
  username: string;
  role: string;
}
type Aba = "nao-lidos" | "todos" | "admin";

const COR_PRIO: Record<string, string> = {
  urgente: "bg-red-500/15 text-red-700 dark:text-red-300 border-red-500/30",
  importante: "bg-amber-500/15 text-amber-700 dark:text-amber-300 border-amber-500/30",
  normal: "bg-slate-500/15 text-slate-700 dark:text-slate-300 border-slate-500/30",
};
const BORDA_PRIO: Record<string, string> = {
  urgente: "border-l-red-500",
  importante: "border-l-amber-500",
  normal: "border-l-slate-500",
};

function dataCurta(iso?: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" });
}
function dataHora(iso?: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  return `${d.toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" })} ${d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" })}`;
}
function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function Cartao({ a, onLido, marcando }: { a: AvisoItem; onLido: () => void; marcando: boolean }) {
  return (
    <div className={`cartao p-4 border-l-4 ${BORDA_PRIO[a.prioridade] ?? BORDA_PRIO.normal} ${a.lido ? "opacity-60" : ""}`} data-aviso={a.id}>
      <div className="flex items-start justify-between gap-3">
        <div className="flex-1 min-w-0">
          <div className="flex items-center gap-2 mb-1 flex-wrap">
            <span className={`text-xs font-bold px-2 py-0.5 rounded-full border ${COR_PRIO[a.prioridade] ?? COR_PRIO.normal}`}>{a.prioridade}</span>
            <h4 className="text-sm font-semibold truncate">{a.titulo}</h4>
            {a.lido && <span className="text-[10px] text-emerald-600 ml-2">Lido</span>}
          </div>
          <p className="text-xs whitespace-pre-line mt-1">{a.corpo}</p>
          <p className="text-[10px] mt-2" style={{ color: "var(--text-muted)" }}>
            {dataHora(a.created_at)} — {a.autor || "Sistema"}
          </p>
        </div>
        {!a.lido && (
          <button type="button" className="text-xs whitespace-nowrap" style={{ color: "var(--destaque)" }} disabled={marcando} onClick={onLido}>
            Marcar como lido
          </button>
        )}
      </div>
    </div>
  );
}

function Destinatarios({ a, usuarios }: { a: AvisoItem; usuarios: Usuario[] }) {
  const ids = (a.target_user_ids ?? []).filter(Boolean);
  if (ids.length) {
    const nomes = ids.map((id) => usuarios.find((u) => u.id === id)?.username ?? `#${id}`);
    return (
      <span title={nomes.join(", ")} className="cursor-help underline decoration-dotted">
        {nomes.length} usuário{nomes.length === 1 ? "" : "s"}
      </span>
    );
  }
  if (a.target_role && a.target_role !== "todos") return <span style={{ color: "var(--text-muted)" }}>{a.target_role} (legado)</span>;
  return <span style={{ color: "var(--text-muted)" }}>Todos (legado)</span>;
}

function Gerenciar({ onToast }: { onToast: (t: Toastada) => void }) {
  const cliente = useQueryClient();
  const lista = useQuery({ queryKey: ["avisos-admin"], queryFn: () => api<AvisoItem[]>("/api/avisos/admin") });
  const usuariosQ = useQuery({ queryKey: ["avisos-usuarios"], queryFn: () => api<Usuario[]>("/api/avisos/usuarios"), staleTime: Infinity });
  const usuarios = usuariosQ.data ?? [];
  const [editId, setEditId] = useState<number | null>(null);
  const [titulo, setTitulo] = useState("");
  const [corpo, setCorpo] = useState("");
  const [prioridade, setPrioridade] = useState("normal");
  const [expira, setExpira] = useState("");
  const [escolhidos, setEscolhidos] = useState<number[]>([]);
  const [erro, setErro] = useState<string | null>(null);

  function limpar() {
    setEditId(null);
    setTitulo("");
    setCorpo("");
    setPrioridade("normal");
    setExpira("");
    setEscolhidos([]);
    setErro(null);
  }

  const salvar = useMutation({
    mutationFn: (v: { id: number | null; corpo: Record<string, unknown> }) =>
      api<{ ok?: boolean; error?: string }>(v.id ? `/api/avisos/${v.id}` : "/api/avisos", {
        method: v.id ? "PUT" : "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(v.corpo),
      }),
    onSuccess: (d, v) => {
      if (d?.error) {
        setErro(d.error);
        return;
      }
      onToast({ tipo: "sucesso", texto: v.id ? "Aviso atualizado" : "Aviso enviado" });
      limpar();
      void cliente.invalidateQueries({ queryKey: ["avisos-admin"] });
    },
    onError: (e) => setErro(textoErro(e)),
  });
  const desativar = useMutation({
    mutationFn: (id: number) => api<unknown>(`/api/avisos/${id}`, { method: "DELETE" }),
    onSuccess: () => {
      onToast({ tipo: "sucesso", texto: "Aviso desativado" });
      void cliente.invalidateQueries({ queryKey: ["avisos-admin"] });
    },
    onError: (e) => setErro(textoErro(e)),
  });

  function enviar() {
    if (!titulo.trim() || !corpo.trim()) {
      setErro("Preencha título e corpo do aviso");
      return;
    }
    if (!escolhidos.length) {
      setErro('Selecione pelo menos um destinatário no campo "Usuários específicos"');
      return;
    }
    setErro(null);
    salvar.mutate({
      id: editId,
      corpo: { titulo, corpo, prioridade, target_role: "todos", target_user_ids: escolhidos, expires_at: expira || null },
    });
  }

  function editar(a: AvisoItem) {
    setEditId(a.id);
    setTitulo(a.titulo);
    setCorpo(a.corpo);
    setPrioridade(a.prioridade);
    setExpira(a.expires_at ? a.expires_at.slice(0, 10) : "");
    setEscolhidos(a.target_user_ids ?? []);
    setErro(null);
    window.scrollTo?.({ top: 0, behavior: "smooth" });
  }

  const linhas = lista.data ?? [];
  return (
    <div className="flex flex-col gap-6">
      <div className="cartao p-5">
        <h3 className="text-sm font-bold mb-4">{editId ? "Editar Aviso" : "Novo Aviso"}</h3>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4 mb-4 text-xs">
          <label style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1">Título</span>
            <input className="controle w-full" value={titulo} placeholder="Título do aviso" onChange={(e) => setTitulo(e.target.value)} />
          </label>
          <div className="grid grid-cols-2 gap-3">
            <label style={{ color: "var(--text-muted)" }}>
              <span className="block mb-1">Prioridade</span>
              <select className="controle w-full" value={prioridade} onChange={(e) => setPrioridade(e.target.value)}>
                <option value="normal">Normal</option>
                <option value="importante">Importante</option>
                <option value="urgente">Urgente</option>
              </select>
            </label>
            <label style={{ color: "var(--text-muted)" }}>
              <span className="block mb-1">Expira em</span>
              <input type="date" className="controle w-full" value={expira} onChange={(e) => setExpira(e.target.value)} />
            </label>
          </div>
        </div>
        <div className="mb-4 text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1">Usuários específicos (opcional)</span>
          <div className="flex flex-wrap gap-2 items-center">
            {escolhidos.map((id) => (
              <span key={id} className="inline-flex items-center gap-1 text-xs px-2 py-0.5 rounded-full bg-violet-500/15" style={{ color: "var(--destaque)" }}>
                {usuarios.find((u) => u.id === id)?.username ?? id}
                <button type="button" aria-label={`Remover ${usuarios.find((u) => u.id === id)?.username ?? id}`} onClick={() => setEscolhidos(escolhidos.filter((x) => x !== id))}>
                  ×
                </button>
              </span>
            ))}
            <select
              className="controle"
              aria-label="Adicionar usuário"
              value=""
              onChange={(e) => {
                const id = parseInt(e.target.value);
                if (id) setEscolhidos([...escolhidos, id]);
              }}
            >
              <option value="">+ Adicionar usuário...</option>
              {usuarios
                .filter((u) => !escolhidos.includes(u.id))
                .map((u) => (
                  <option key={u.id} value={u.id}>
                    {u.username} ({u.role})
                  </option>
                ))}
            </select>
          </div>
        </div>
        <label className="block mb-4 text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1">Corpo do aviso</span>
          <textarea className="controle w-full h-24" value={corpo} placeholder="Conteúdo do aviso..." onChange={(e) => setCorpo(e.target.value)} />
        </label>
        {erro && (
          <p role="alert" className="mb-3 text-sm" style={{ color: "var(--negativo)" }}>
            {erro}
          </p>
        )}
        <div className="flex gap-2">
          <button type="button" className="controle controle-primario" disabled={salvar.isPending} onClick={enviar}>
            {salvar.isPending ? "Salvando…" : "Salvar"}
          </button>
          <button type="button" className="controle" onClick={limpar}>
            Cancelar
          </button>
        </div>
      </div>

      <div className="cartao p-5">
        <h3 className="text-sm font-bold mb-4">Avisos cadastrados</h3>
        {lista.isError && (
          <p role="alert" className="text-xs py-4" style={{ color: "var(--negativo)" }}>
            Erro ao carregar avisos: {textoErro(lista.error)}
          </p>
        )}
        <div className="overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead>
              <tr className="border-b" style={{ color: "var(--text-muted)", borderColor: "var(--border)" }}>
                {["Título", "Prioridade", "Destinatários", "Criado", "Expira", "Status", "Ações"].map((h) => (
                  <th key={h} className="py-2 px-3">
                    {h}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {lista.data && linhas.length === 0 && (
                <tr>
                  <td colSpan={7} className="text-center py-4" style={{ color: "var(--text-muted)" }}>
                    Nenhum aviso
                  </td>
                </tr>
              )}
              {linhas.map((a) => (
                <tr key={a.id} className="border-b" style={{ borderColor: "var(--border)" }}>
                  <td className="py-2 px-3 max-w-[200px] truncate">{a.titulo}</td>
                  <td className="py-2 px-3">
                    <span className={`text-[10px] font-bold px-2 py-0.5 rounded-full border ${COR_PRIO[a.prioridade] ?? COR_PRIO.normal}`}>{a.prioridade}</span>
                  </td>
                  <td className="py-2 px-3">
                    <Destinatarios a={a} usuarios={usuarios} />
                  </td>
                  <td className="py-2 px-3">{dataCurta(a.created_at)}</td>
                  <td className="py-2 px-3">{dataCurta(a.expires_at)}</td>
                  <td className="py-2 px-3" style={{ color: a.active ? "var(--positivo)" : "var(--negativo)" }}>
                    {a.active ? "Ativo" : "Inativo"}
                  </td>
                  <td className="py-2 px-3 flex gap-2">
                    <button type="button" aria-label={`Editar aviso ${a.id}`} style={{ color: "var(--destaque)" }} onClick={() => editar(a)}>
                      Editar
                    </button>
                    {a.active && (
                      <button
                        type="button"
                        aria-label={`Desativar aviso ${a.id}`}
                        style={{ color: "var(--negativo)" }}
                        onClick={() => {
                          if (window.confirm("Desativar este aviso?")) desativar.mutate(a.id);
                        }}
                      >
                        Desativar
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

export function Avisos() {
  const cliente = useQueryClient();
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [aba, setAba] = useState<Aba>("nao-lidos");
  const [aviso, setAviso] = useState<Toastada | null>(null);
  const [erroAcao, setErroAcao] = useState<string | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  // Mesma query do sino: uma chamada só para a contagem e a lista.
  const naoLidos = useQuery({
    queryKey: ["avisos-nao-lidos"],
    queryFn: () => api<NaoLidos>("/api/avisos/nao-lidos"),
    refetchInterval: 120000,
    retry: false,
  });
  const todos = useQuery({ queryKey: ["avisos-todos"], queryFn: () => api<AvisoItem[]>("/api/avisos"), enabled: aba === "todos" });

  function depoisDeLer() {
    setErroAcao(null);
    void cliente.invalidateQueries({ queryKey: ["avisos-nao-lidos"] });
    void cliente.invalidateQueries({ queryKey: ["avisos-todos"] });
  }
  const marcar = useMutation({
    mutationFn: (id: number) => api<unknown>(`/api/avisos/${id}/lido`, { method: "POST" }),
    onSuccess: depoisDeLer,
    onError: (e) => setErroAcao(textoErro(e)),
  });
  const marcarTodos = useMutation({
    mutationFn: () => api<unknown>("/api/avisos/marcar-todos-lidos", { method: "POST" }),
    onSuccess: () => {
      depoisDeLer();
      setAviso({ tipo: "sucesso", texto: "Avisos marcados como lidos" });
    },
    onError: (e) => setErroAcao(textoErro(e)),
  });

  const contagem = Number(naoLidos.data?.count) || 0;
  const abas: [Aba, string][] = [["nao-lidos", "Não lidos"], ["todos", "Todos"], ...(admin ? ([["admin", "Gerenciar"]] as [Aba, string][]) : [])];
  const consulta = aba === "nao-lidos" ? naoLidos : todos;

  return (
    <div className="flex flex-col gap-5 max-w-5xl">
      <div className="segmentado" role="group" aria-label="Abas de avisos">
        {abas.map(([v, r]) => (
          <button key={v} type="button" aria-pressed={aba === v} onClick={() => setAba(v)}>
            {r}
            {v === "nao-lidos" && <span className="ml-1 text-xs bg-violet-500 text-white px-1.5 py-0.5 rounded-full" data-badge-aba>{contagem}</span>}
          </button>
        ))}
      </div>

      {erroAcao && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroAcao}
        </p>
      )}

      {aba === "nao-lidos" && (
        <div className="flex items-center justify-between">
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span data-contagem>{contagem}</span> aviso(s) não lido(s)
          </p>
          <button type="button" className="text-xs" style={{ color: "var(--destaque)" }} disabled={marcarTodos.isPending} onClick={() => marcarTodos.mutate()}>
            Marcar todos como lidos
          </button>
        </div>
      )}

      {aba !== "admin" && (
        <>
          {consulta.isPending && (
            <p className="text-xs text-center py-8" style={{ color: "var(--text-muted)" }}>
              Carregando...
            </p>
          )}
          {consulta.isError && (
            <p role="alert" className="text-xs text-center py-8" style={{ color: "var(--negativo)" }}>
              Erro ao carregar avisos: {textoErro(consulta.error)}
            </p>
          )}
          {aba === "nao-lidos" && naoLidos.data && !naoLidos.data.avisos?.length && (
            <p className="cartao p-8 text-center text-sm" style={{ color: "var(--text-muted)" }}>
              Nenhum aviso pendente
            </p>
          )}
          {aba === "todos" && todos.data && todos.data.length === 0 && (
            <p className="cartao p-8 text-center text-sm" style={{ color: "var(--text-muted)" }}>
              Nenhum aviso encontrado
            </p>
          )}
          <div className="flex flex-col gap-3">
            {(aba === "nao-lidos" ? naoLidos.data?.avisos ?? [] : todos.data ?? []).map((a) => (
              <Cartao key={a.id} a={a} marcando={marcar.isPending} onLido={() => marcar.mutate(a.id)} />
            ))}
          </div>
        </>
      )}

      {aba === "admin" && admin && <Gerenciar onToast={setAviso} />}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
