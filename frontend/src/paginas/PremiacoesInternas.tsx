import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { ErroApi, SEM_PERMISSAO, api, navegador } from "../api";
import { Toast } from "../componentes/Toast";
import { hojeIso } from "../datas";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";
import { mesRotulo } from "./AprovacaoPremiacoes";

/**
 * Premiações Internas, lado do gestor (página `premiacoes_internas`). Mesmas rotas da tela antiga
 * (templates/partials/_premiacoes_internas.html + static/js/premiacoes_internas.js):
 * - `GET /api/premiacoes-internas/lotes?mes&setor&status&q` (lista; o gestor comum só vê os dele, o admin vê todos);
 * - `GET .../lotes/<id>`, `POST .../lotes` (criar), `PUT .../lotes/<id>` (editar), `DELETE .../lotes/<id>` (só rascunho);
 * - `POST .../lotes/<id>/enviar` (cria antes, se ainda não existe, e manda com `save_before_submit`);
 * - `GET .../usuarios-disponiveis` (combobox de colaboradores, uma vez por abertura da tela).
 * O Flask valida tudo (campos obrigatórios, estados); a tela só repassa a mensagem. Sem polling.
 */
interface Lote {
  id: number;
  mes_referencia?: string | null;
  setor?: string | null;
  valor_total?: number | string | null;
  status: string;
  updated_at?: string | null;
  created_at?: string | null;
  observacoes_gerais?: string | null;
  decidido_em?: string | null;
  aprovador_nome?: string | null;
  aprovador_justificativa?: string | null;
}
interface ColabServidor {
  app_user_id?: number | null;
  nome?: string;
  email?: string;
  cargo?: string;
  setor?: string;
  valor?: number | string;
  justificativa?: string;
  observacoes?: string;
  is_auto_premiacao?: boolean;
}
interface Evento {
  tipo: string;
  autor_nome?: string;
  created_at?: string;
  justificativa?: string;
}
interface Detalhe {
  lote: Lote;
  colaboradores?: ColabServidor[];
  eventos?: Evento[];
}
interface Usuario {
  id: number;
  username: string;
  email?: string;
  categoria?: string;
}
/** Colaborador em edição: o valor fica como texto para o campo numérico aceitar "1." enquanto se digita. */
interface Colab {
  chave: number;
  app_user_id: number | null;
  nome: string;
  email: string;
  cargo: string;
  setor: string;
  valor: string;
  justificativa: string;
  observacoes: string;
  is_auto_premiacao: boolean;
  novo?: boolean;
}

const SETORES = ["Acadêmico", "Comercial", "TI", "Marketing"];
const EDITAVEIS = ["rascunho", "ajuste_solicitado"];
const STATUS: Record<string, { rotulo: string; cor: string }> = {
  rascunho: { rotulo: "Rascunho", cor: "var(--text-secondary)" },
  aguardando_aprovacao: { rotulo: "Aguardando aprovação", cor: "var(--aviso)" },
  aprovado: { rotulo: "Aprovado", cor: "var(--positivo)" },
  reprovado: { rotulo: "Reprovado", cor: "var(--negativo)" },
  ajuste_solicitado: { rotulo: "Ajuste solicitado", cor: "var(--destaque)" },
};
const EVENTOS: Record<string, string> = {
  criado: "Criado como rascunho",
  editado: "Editado",
  enviado: "Enviado para aprovação",
  reenviado: "Reenviado para aprovação",
  aprovado: "Aprovado",
  reprovado: "Reprovado",
  ajuste_solicitado: "Ajuste solicitado",
};

const dinheiro = (v: unknown) => Number(v || 0).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
const dataHora = (iso?: string | null) => {
  if (!iso) return "";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  return `${d.toLocaleDateString("pt-BR")} ${d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" })}`;
};
const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");
const mesAtual = () => hojeIso().slice(0, 7);

/** Como `api`, mas lê também `detalhes` (a lista de erros de validação do servidor). */
async function chamar<T>(url: string, metodo: string, corpo?: unknown): Promise<T> {
  const r = await fetch(url, {
    method: metodo,
    credentials: "same-origin",
    headers: { Accept: "application/json", ...(corpo !== undefined ? { "Content-Type": "application/json" } : {}) },
    ...(corpo !== undefined ? { body: JSON.stringify(corpo) } : {}),
  });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new ErroApi(401, "Sessão expirada. Entre de novo.");
  }
  if (r.status === 403) throw new ErroApi(403, SEM_PERMISSAO);
  let dados: { error?: string; detalhes?: string[] } & Record<string, unknown> = {};
  try {
    dados = await r.json();
  } catch {
    /* corpo vazio */
  }
  if (!r.ok) throw new ErroApi(r.status, (dados.detalhes || []).join(" ") || dados.error || `Erro ${r.status}`);
  return dados as T;
}

function Selo({ status }: { status: string }) {
  const s = STATUS[status] ?? { rotulo: status, cor: "var(--text-secondary)" };
  return (
    <span className="text-[10px] font-bold px-2 py-0.5 rounded-full uppercase whitespace-nowrap" style={{ color: s.cor, border: `1px solid ${s.cor}` }}>
      {s.rotulo}
    </span>
  );
}

let proximaChave = 1;
const colabVazio = (setor: string): Colab => ({ chave: proximaChave++, app_user_id: null, nome: "", email: "", cargo: "", setor, valor: "0", justificativa: "", observacoes: "", is_auto_premiacao: false, novo: true });
const doServidor = (c: ColabServidor): Colab => ({
  chave: proximaChave++,
  app_user_id: c.app_user_id ?? null,
  nome: c.nome ?? "",
  email: c.email ?? "",
  cargo: c.cargo ?? "",
  setor: c.setor ?? "",
  valor: String(Number(c.valor || 0)),
  justificativa: c.justificativa ?? "",
  observacoes: c.observacoes ?? "",
  is_auto_premiacao: !!c.is_auto_premiacao,
});

const rotulo = "text-[11px] font-semibold uppercase block mb-1";

function Editor({ id, usuarios, aoFechar, aoConcluir }: { id: number | null; usuarios: Usuario[]; aoFechar: () => void; aoConcluir: (texto: string) => void }) {
  const cliente = useQueryClient();
  const me = useMe();
  const [editando, setEditando] = useState<number | null>(id);
  const detalhe = useQuery({
    queryKey: ["premiacao-gestor-lote", id],
    queryFn: () => api<Detalhe>(`/api/premiacoes-internas/lotes/${id}`),
    enabled: id !== null,
    gcTime: 0,
  });
  const [mes, setMes] = useState(mesAtual);
  const [setor, setSetor] = useState("");
  const [obs, setObs] = useState("");
  const [colabs, setColabs] = useState<Colab[]>([]);
  const [erro, setErro] = useState<string | null>(null);
  const [ocupado, setOcupado] = useState(false);

  const lote = detalhe.data?.lote;
  const eventos = detalhe.data?.eventos ?? [];
  const editavel = id === null || (lote ? EDITAVEIS.includes(lote.status) : false);
  const carregado = id === null || !!lote;

  useEffect(() => {
    const d = detalhe.data;
    if (!d) return;
    setMes(d.lote.mes_referencia || "");
    setSetor(d.lote.setor || "");
    setObs(d.lote.observacoes_gerais || "");
    setColabs((d.colaboradores ?? []).map(doServidor));
  }, [detalhe.data]);

  const total = colabs.reduce((a, c) => a + Number(c.valor || 0), 0);
  const achar = (nome: string) => {
    const u = nome.trim().toLowerCase();
    return u ? usuarios.find((x) => (x.username || "").toLowerCase() === u) ?? null : null;
  };
  const mudar = (chave: number, mexe: (c: Colab) => Colab) => setColabs((l) => l.map((c) => (c.chave === chave ? mexe(c) : c)));

  function digitarNome(chave: number, nome: string) {
    const u = achar(nome);
    mudar(chave, (c) => (u ? { ...c, nome, app_user_id: u.id, email: u.email || "", cargo: !c.cargo && u.categoria ? u.categoria : c.cargo } : { ...c, nome, app_user_id: null, email: "" }));
  }

  async function autoPremiacao(chave: number) {
    const lista = await cliente.ensureQueryData({ queryKey: ["premiacoes-usuarios"], queryFn: () => api<{ usuarios?: Usuario[] }>("/api/premiacoes-internas/usuarios-disponiveis").then((d) => d.usuarios ?? []) }).catch(() => usuarios);
    const eu = me.data;
    if (!eu?.user_id) {
      setErro("Não foi possível identificar o gestor logado.");
      return;
    }
    const u = lista.find((x) => x.id === eu.user_id);
    mudar(chave, (c) =>
      u
        ? { ...c, app_user_id: u.id, nome: u.username || "", email: u.email || "", cargo: !c.cargo && u.categoria ? u.categoria : c.cargo }
        : // Caso raro (admin sem linha em app_users): usa o que o /api/me trouxe.
          { ...c, app_user_id: eu.user_id || null, nome: eu.username || "", email: "", cargo: !c.cargo && eu.categoria ? eu.categoria : c.cargo },
    );
  }

  const montar = () => ({
    mes_referencia: mes.trim(),
    setor: setor.trim(),
    observacoes_gerais: obs.trim(),
    colaboradores: colabs.map((c) => ({
      app_user_id: c.app_user_id || null,
      nome: c.nome.trim(),
      email: c.email.trim(),
      cargo: c.cargo.trim(),
      setor: c.setor.trim(),
      valor: Number(c.valor || 0),
      justificativa: c.justificativa.trim(),
      observacoes: c.observacoes.trim(),
      is_auto_premiacao: c.is_auto_premiacao,
    })),
  });

  async function salvar() {
    setErro(null);
    setOcupado(true);
    try {
      await chamar(editando ? `/api/premiacoes-internas/lotes/${editando}` : "/api/premiacoes-internas/lotes", editando ? "PUT" : "POST", montar());
      aoConcluir(editando ? "Rascunho atualizado" : "Rascunho criado");
    } catch (e) {
      setErro(mensagemDe(e));
    } finally {
      setOcupado(false);
    }
  }

  async function enviar() {
    if (!window.confirm("Enviar esta premiação para aprovação? Você não poderá editá-la enquanto estiver aguardando decisão.")) return;
    setErro(null);
    setOcupado(true);
    const corpo = { ...montar(), save_before_submit: true };
    try {
      let alvo = editando;
      if (alvo === null) {
        const c = await chamar<{ id: number }>("/api/premiacoes-internas/lotes", "POST", corpo);
        alvo = c.id;
        setEditando(alvo); // se o envio falhar, o próximo clique não cria outro lote
      }
      await chamar(`/api/premiacoes-internas/lotes/${alvo}/enviar`, "POST", corpo);
      aoConcluir("Premiação enviada para aprovação");
    } catch (e) {
      setErro(mensagemDe(e));
    } finally {
      setOcupado(false);
    }
  }

  const titulo = id === null ? "Nova premiação" : !lote ? "Editar premiação" : editavel ? (lote.status === "ajuste_solicitado" ? "Ajustar premiação" : "Editar rascunho") : "Detalhes da premiação";
  const campo = "controle w-full";
  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-black/60 p-4 overflow-y-auto"
      onClick={(e) => {
        if (e.target === e.currentTarget) aoFechar();
      }}
    >
      <datalist id="pi-users-datalist">
        {usuarios.map((u) => (
          <option key={u.id} value={u.username} label={[u.email, u.categoria].filter(Boolean).join(" · ")} />
        ))}
      </datalist>
      <div role="dialog" aria-label={titulo} className="cartao w-full max-w-4xl max-h-[92vh] flex flex-col overflow-hidden my-auto">
        <div className="flex items-center justify-between gap-3 px-6 py-4" style={{ borderBottom: "1px solid var(--border)" }}>
          <div>
            <h2 className="text-lg font-bold">{titulo}</h2>
            {lote && (
              <p className="text-xs mt-0.5 flex items-center gap-1" style={{ color: "var(--text-secondary)" }}>
                <Selo status={lote.status} /> · {mesRotulo(lote.mes_referencia)} · {lote.setor || ""}
              </p>
            )}
          </div>
          <button type="button" className="controle" aria-label="Fechar" onClick={aoFechar}>×</button>
        </div>
        <div className="px-6 py-5 overflow-y-auto flex-1">
          {detalhe.isPending && id !== null && <p className="text-center py-6" style={{ color: "var(--text-secondary)" }}>Carregando…</p>}
          {detalhe.error && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{mensagemDe(detalhe.error)}</p>}
          {carregado && (
            <>
              {lote && (lote.aprovador_justificativa || lote.aprovador_nome) && (
                <div className="mb-4 p-3 rounded-lg" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>
                  <div className="text-xs font-semibold" style={{ color: "var(--text-secondary)" }}>Feedback do aprovador</div>
                  <div className="text-sm font-medium mt-0.5">{lote.aprovador_nome || "—"} · {dataHora(lote.decidido_em)}</div>
                  <div className="text-xs mt-1 whitespace-pre-wrap" style={{ color: "var(--text-secondary)" }}>{lote.aprovador_justificativa || "(sem justificativa)"}</div>
                </div>
              )}
              {lote && !editavel && (
                <div className="mb-4 p-3 rounded-lg text-sm" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>
                  Este lote está em {STATUS[lote.status]?.rotulo || lote.status} e não pode ser editado.
                </div>
              )}
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 mb-3">
                <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                  Mês de referência *
                  <input type="month" className={`${campo} mt-1`} value={mes} disabled={!editavel} onChange={(e) => setMes(e.target.value)} />
                </label>
                <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                  Setor *
                  <select
                    className={`${campo} mt-1`}
                    value={setor}
                    disabled={!editavel}
                    onChange={(e) => {
                      const v = e.target.value;
                      setSetor(v);
                      // O setor do lote vale para os colaboradores que ainda não têm setor.
                      if (v) setColabs((l) => l.map((c) => (c.setor ? c : { ...c, setor: v })));
                    }}
                  >
                    <option value="">Selecione…</option>
                    {SETORES.map((s) => <option key={s} value={s}>{s}</option>)}
                  </select>
                </label>
              </div>
              <label className={`${rotulo} mb-3`} style={{ color: "var(--text-secondary)" }}>
                Observações gerais
                <textarea className={`${campo} mt-1`} style={{ minHeight: 64 }} placeholder="Contexto geral desta premiação (opcional)" value={obs} disabled={!editavel} onChange={(e) => setObs(e.target.value)} />
              </label>

              <div className="flex items-center justify-between mt-4 mb-2">
                <h3 className="font-semibold">Colaboradores</h3>
                {editavel && (
                  <button type="button" className="controle" onClick={() => setColabs((l) => [...l, colabVazio(setor)])}>Adicionar</button>
                )}
              </div>
              {!colabs.length ? (
                <div className="text-center py-6 rounded-lg text-sm" style={{ background: "var(--bg-elevated)", color: "var(--text-secondary)" }}>
                  Nenhum colaborador adicionado. {editavel ? 'Clique em "Adicionar" para começar.' : ""}
                </div>
              ) : (
                <div className="flex flex-col gap-3">
                  {colabs.map((c, i) => (
                    <div key={c.chave} role="group" aria-label={`Colaborador #${i + 1}`} className="rounded-xl p-4" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                      <div className="flex items-center justify-between mb-2">
                        <div className="text-xs font-semibold" style={{ color: "var(--text-secondary)" }}>Colaborador #{i + 1}</div>
                        {editavel && (
                          <button type="button" className="text-xs underline" style={{ color: "var(--negativo)" }} onClick={() => setColabs((l) => l.filter((x) => x.chave !== c.chave))}>
                            Remover
                          </button>
                        )}
                      </div>
                      <div className="grid grid-cols-1 sm:grid-cols-2 gap-2 mb-2">
                        <div>
                          <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                            Usuário *
                            <input
                              className={`${campo} mt-1`}
                              list="pi-users-datalist"
                              autoComplete="off"
                              autoFocus={c.novo}
                              placeholder="Digite o nome do usuário…"
                              value={c.nome}
                              disabled={!editavel}
                              onChange={(e) => digitarNome(c.chave, e.target.value)}
                            />
                          </label>
                          <div className="text-[11px] mt-1 min-h-[14px]" style={{ color: !c.app_user_id && c.nome ? "var(--aviso)" : "var(--text-secondary)" }}>
                            {c.app_user_id ? c.email || "(sem email cadastrado)" : c.nome ? "Usuário não vinculado — selecione um da lista" : ""}
                          </div>
                        </div>
                        <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                          Cargo *
                          <input className={`${campo} mt-1`} placeholder="Ex: Analista Comercial…" value={c.cargo} disabled={!editavel} onChange={(e) => mudar(c.chave, (x) => ({ ...x, cargo: e.target.value }))} />
                        </label>
                        <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                          Setor
                          <select className={`${campo} mt-1`} value={c.setor} disabled={!editavel} onChange={(e) => mudar(c.chave, (x) => ({ ...x, setor: e.target.value }))}>
                            <option value="">Selecione…</option>
                            {SETORES.map((s) => <option key={s} value={s}>{s}</option>)}
                          </select>
                        </label>
                        <label className={rotulo} style={{ color: "var(--text-secondary)" }}>
                          Valor (R$) *
                          <input type="number" step="0.01" min="0" className={`${campo} mt-1`} value={c.valor} disabled={!editavel} onChange={(e) => mudar(c.chave, (x) => ({ ...x, valor: e.target.value }))} />
                        </label>
                      </div>
                      <label className={`${rotulo} mb-2`} style={{ color: "var(--text-secondary)" }}>
                        Justificativa *
                        <textarea className={`${campo} mt-1`} style={{ minHeight: 64 }} value={c.justificativa} disabled={!editavel} onChange={(e) => mudar(c.chave, (x) => ({ ...x, justificativa: e.target.value }))} />
                      </label>
                      <label className={`${rotulo} mb-2`} style={{ color: "var(--text-secondary)" }}>
                        Observações
                        <textarea className={`${campo} mt-1`} style={{ minHeight: 64 }} value={c.observacoes} disabled={!editavel} onChange={(e) => mudar(c.chave, (x) => ({ ...x, observacoes: e.target.value }))} />
                      </label>
                      <label className="flex items-center gap-2 text-xs" style={{ color: "var(--text-secondary)" }}>
                        <input
                          type="checkbox"
                          checked={c.is_auto_premiacao}
                          disabled={!editavel}
                          onChange={(e) => {
                            const marcado = e.target.checked;
                            mudar(c.chave, (x) => ({ ...x, is_auto_premiacao: marcado }));
                            if (marcado) void autoPremiacao(c.chave);
                          }}
                        />
                        Auto-premiação (este colaborador é o próprio gestor)
                      </label>
                    </div>
                  ))}
                </div>
              )}
              <div className="flex items-center justify-between mt-4 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                <span className="text-sm" style={{ color: "var(--text-secondary)" }}>Valor total do lote</span>
                <span className="text-xl font-bold" style={{ color: "var(--primary)" }} data-testid="total-lote">{dinheiro(total)}</span>
              </div>

              {eventos.length > 0 && (
                <div className="mt-5">
                  <h3 className="font-semibold mb-2">Histórico</h3>
                  {eventos.map((ev, i) => (
                    <div key={i} className="pl-6 pb-4" style={{ borderLeft: "2px solid var(--border)", marginLeft: 6 }}>
                      <div className="text-sm font-semibold">{EVENTOS[ev.tipo] || ev.tipo}</div>
                      <div className="text-xs" style={{ color: "var(--text-secondary)" }}>{ev.autor_nome} · {dataHora(ev.created_at)}</div>
                      {ev.justificativa && <div className="text-xs mt-1 p-2 rounded whitespace-pre-wrap" style={{ background: "var(--bg-elevated)" }}>{ev.justificativa}</div>}
                    </div>
                  ))}
                </div>
              )}
              {erro && <p role="alert" className="text-sm mt-4" style={{ color: "var(--negativo)" }}>{erro}</p>}
            </>
          )}
        </div>
        <div className="flex items-center justify-end gap-2 px-6 py-3" style={{ borderTop: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
          <button type="button" className="controle" onClick={aoFechar}>Cancelar</button>
          {editavel && (
            <>
              <button type="button" className="controle" disabled={ocupado || !carregado} onClick={() => void salvar()}>Salvar rascunho</button>
              <button type="button" className="controle controle-primario" disabled={ocupado || !carregado} onClick={() => void enviar()}>Enviar para aprovação</button>
            </>
          )}
        </div>
      </div>
    </div>
  );
}

export function PremiacoesInternas() {
  const cliente = useQueryClient();
  const [mes, setMes] = useState(mesAtual);
  const [setor, setSetor] = useState("");
  const [status, setStatus] = useState("");
  const [busca, setBusca] = useState("");
  const [q, setQ] = useState("");
  const [aberto, setAberto] = useState<{ id: number | null } | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erroExcluir, setErroExcluir] = useState<string | null>(null);
  useEffect(() => {
    const t = setTimeout(() => setQ(busca.trim()), 350);
    return () => clearTimeout(t);
  }, [busca]);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const params = new URLSearchParams();
  if (mes.trim()) params.set("mes", mes.trim());
  if (setor) params.set("setor", setor);
  if (status) params.set("status", status);
  if (q) params.set("q", q);
  const lista = useQuery({
    queryKey: ["premiacoes-lotes", params.toString()],
    queryFn: () => api<{ lotes?: Lote[] }>(`/api/premiacoes-internas/lotes?${params.toString()}`),
  });
  // Lista de usuários do combobox: uma vez por abertura da tela; se falhar, o combobox fica vazio.
  const usuarios = useQuery({
    queryKey: ["premiacoes-usuarios"],
    queryFn: () => api<{ usuarios?: Usuario[] }>("/api/premiacoes-internas/usuarios-disponiveis").then((d) => d.usuarios ?? []),
    staleTime: Infinity,
  });
  const lotes = lista.data?.lotes ?? [];

  function recarregar() {
    void cliente.invalidateQueries({ queryKey: ["premiacoes-lotes"] });
  }

  async function excluir(id: number) {
    if (!window.confirm("Excluir este rascunho? Esta ação não pode ser desfeita.")) return;
    setErroExcluir(null);
    try {
      await chamar(`/api/premiacoes-internas/lotes/${id}`, "DELETE");
      setAviso({ tipo: "sucesso", texto: "Rascunho excluído" });
      recarregar();
    } catch (e) {
      setErroExcluir(mensagemDe(e));
    }
  }

  const rotuloFiltro = "text-xs font-semibold uppercase";
  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Crie lotes de premiação para os colaboradores da sua equipe e envie para aprovação.</p>
        <button type="button" className="controle controle-primario" onClick={() => setAberto({ id: null })}>Nova premiação</button>
      </div>
      <div className="cartao p-4 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 items-end">
        <label className={rotuloFiltro} style={{ color: "var(--text-secondary)" }}>
          Mês de referência
          <input type="month" className="controle w-full mt-1" value={mes} onChange={(e) => setMes(e.target.value)} />
        </label>
        <label className={rotuloFiltro} style={{ color: "var(--text-secondary)" }}>
          Setor
          <select className="controle w-full mt-1" value={setor} onChange={(e) => setSetor(e.target.value)}>
            <option value="">Todos</option>
            {SETORES.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
        </label>
        <label className={rotuloFiltro} style={{ color: "var(--text-secondary)" }}>
          Status
          <select className="controle w-full mt-1" value={status} onChange={(e) => setStatus(e.target.value)}>
            <option value="">Todos</option>
            {Object.entries(STATUS).map(([v, s]) => <option key={v} value={v}>{s.rotulo}</option>)}
          </select>
        </label>
        <label className={rotuloFiltro} style={{ color: "var(--text-secondary)" }}>
          Buscar
          <input className="controle w-full mt-1" placeholder="Gestor, setor..." value={busca} onChange={(e) => setBusca(e.target.value)} />
        </label>
      </div>
      {erroExcluir && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{erroExcluir}</p>}
      <div className="cartao overflow-hidden">
        <div className="overflow-x-auto">
          <table className="tabela-cartao w-full text-sm">
            <thead>
              <tr>{["Mês", "Setor", "Colaboradores", "Valor total", "Status", "Atualizado em", "Ações"].map((h) => <th key={h}>{h}</th>)}</tr>
            </thead>
            <tbody>
              {lista.isPending && <tr><td colSpan={7} className="text-center py-8" style={{ color: "var(--text-secondary)" }}>Carregando…</td></tr>}
              {lista.error && <tr><td colSpan={7} role="alert" className="text-center py-8" style={{ color: "var(--negativo)" }}>{mensagemDe(lista.error)}</td></tr>}
              {lotes.map((l) => (
                <tr key={l.id}>
                  <td>{mesRotulo(l.mes_referencia)}</td>
                  <td>{l.setor || ""}</td>
                  <td>—</td>
                  <td className="font-semibold">{dinheiro(l.valor_total)}</td>
                  <td><Selo status={l.status} /></td>
                  <td>{dataHora(l.updated_at || l.created_at)}</td>
                  <td className="text-right whitespace-nowrap">
                    <button type="button" className="controle" aria-label={`Abrir lote ${l.id}`} onClick={() => setAberto({ id: l.id })}>Abrir</button>
                    {l.status === "rascunho" && (
                      <button type="button" className="controle ml-1" style={{ color: "var(--negativo)" }} aria-label={`Excluir lote ${l.id}`} onClick={() => void excluir(l.id)}>Excluir</button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {lista.data && !lotes.length && <p className="text-center py-12" style={{ color: "var(--text-secondary)" }}>Nenhuma premiação encontrada com os filtros atuais.</p>}
      </div>
      {aberto && (
        <Editor
          id={aberto.id}
          usuarios={usuarios.data ?? []}
          aoFechar={() => setAberto(null)}
          aoConcluir={(texto) => {
            setAviso({ tipo: "sucesso", texto });
            setAberto(null);
            recarregar();
          }}
        />
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
