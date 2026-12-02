import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Central de Aprovação de Premiações (página `aprovacao_premiacoes`). Mesmas rotas da tela antiga
 * (templates/partials/_aprovacao_premiacoes.html + static/js/aprovacao_premiacoes.js):
 * - `GET /api/premiacoes-internas/aprovacao/pendentes?mes&setor&q&incluir_decididos=1` (fila + KPIs);
 * - `GET /api/premiacoes-internas/aprovacao/lotes/<id>` (detalhe: lote, colaboradores, eventos);
 * - `POST /api/premiacoes-internas/aprovacao/lotes/<id>/decidir` com `{decisao, justificativa}`.
 * Reprovar e pedir ajuste exigem justificativa (aprovar é opcional). Sem polling.
 */
interface Lote {
  id: number;
  mes_referencia?: string | null;
  gestor_nome?: string | null;
  setor?: string | null;
  valor_total?: number | string | null;
  enviado_em?: string | null;
  updated_at?: string | null;
  status: string;
  observacoes_gerais?: string | null;
  decidido_em?: string | null;
  aprovador_nome?: string | null;
  aprovador_justificativa?: string | null;
}
interface Kpis {
  pendentes?: number;
  aprovadas_hoje?: number;
  reprovadas_hoje?: number;
  ajustes_hoje?: number;
  valor_pendente?: number;
}
interface Fila {
  lotes?: Lote[];
  kpis?: Kpis;
}
interface Colab {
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
  colaboradores?: Colab[];
  eventos?: Evento[];
}
type Decisao = "aprovado" | "reprovado" | "ajuste_solicitado";

const SETORES = ["Acadêmico", "Comercial", "TI", "Marketing"];
const STATUS: Record<string, { rotulo: string; cor: string }> = {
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
const DECISAO: Record<Decisao, { titulo: string; dica: string; botao: string; obrigatoria: boolean; msg: string }> = {
  aprovado: { titulo: "Confirmar aprovação", dica: "Comentário (opcional)", botao: "Confirmar aprovação", obrigatoria: false, msg: "Premiação aprovada." },
  reprovado: { titulo: "Justificativa da reprovação *", dica: "Explique por que este lote está sendo reprovado (obrigatório)…", botao: "Confirmar reprovação", obrigatoria: true, msg: "Premiação reprovada." },
  ajuste_solicitado: { titulo: "Justificativa do ajuste *", dica: "Descreva os ajustes solicitados (obrigatório)…", botao: "Solicitar ajustes", obrigatoria: true, msg: "Ajuste solicitado ao gestor." },
};

const dinheiro = (v: unknown) => Number(v || 0).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
const dataHora = (iso?: string | null) => {
  if (!iso) return "";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  return `${d.toLocaleDateString("pt-BR")} ${d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" })}`;
};
const MESES = ["", "Jan", "Fev", "Mar", "Abr", "Mai", "Jun", "Jul", "Ago", "Set", "Out", "Nov", "Dez"];
export function mesRotulo(ref?: string | null): string {
  if (!ref) return "";
  const [a, m] = ref.split("-");
  return MESES[parseInt(m, 10)] ? `${MESES[parseInt(m, 10)]}/${a}` : ref;
}
const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

function Selo({ status }: { status: string }) {
  const s = STATUS[status] ?? { rotulo: status, cor: "var(--aviso)" };
  return (
    <span className="text-[10px] font-bold px-2 py-0.5 rounded-full uppercase whitespace-nowrap" style={{ color: s.cor, border: `1px solid ${s.cor}` }}>
      {s.rotulo}
    </span>
  );
}

function Kpi({ rotulo, valor, sub, cor }: { rotulo: string; valor: string; sub: string; cor: string }) {
  return (
    <div className="cartao p-4" style={{ borderLeft: `4px solid ${cor}` }}>
      <div className="text-[11px] font-bold uppercase" style={{ color: "var(--text-secondary)" }}>{rotulo}</div>
      <div className="text-3xl font-extrabold" data-testid={`kpi-${rotulo}`}>{valor}</div>
      <div className="text-xs mt-1" style={{ color: "var(--text-secondary)" }}>{sub}</div>
    </div>
  );
}

function Campo({ rotulo, valor }: { rotulo: string; valor: string }) {
  return (
    <div className="rounded-xl p-3" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <div className="text-[11px] font-semibold uppercase mb-1" style={{ color: "var(--text-secondary)" }}>{rotulo}</div>
      <div className="text-sm font-semibold">{valor}</div>
    </div>
  );
}

function Revisao({ id, aoFechar, aoDecidir }: { id: number; aoFechar: () => void; aoDecidir: (texto: string) => void }) {
  const detalhe = useQuery({
    queryKey: ["premiacao-lote", id],
    queryFn: () => api<Detalhe>(`/api/premiacoes-internas/aprovacao/lotes/${id}`),
    gcTime: 0,
  });
  const [aba, setAba] = useState<"colab" | "hist">("colab");
  const [decisao, setDecisao] = useState<Decisao | null>(null);
  const [justificativa, setJustificativa] = useState("");
  const [erro, setErro] = useState<string | null>(null);
  const decidir = useMutation({
    mutationFn: (d: { decisao: Decisao; justificativa: string }) =>
      api<{ ok?: boolean }>(`/api/premiacoes-internas/aprovacao/lotes/${id}/decidir`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(d),
      }),
    onSuccess: (_r, d) => aoDecidir(DECISAO[d.decisao].msg),
    onError: (e) => setErro(mensagemDe(e)),
  });

  const lote = detalhe.data?.lote;
  const colabs = detalhe.data?.colaboradores ?? [];
  const eventos = detalhe.data?.eventos ?? [];
  const pendente = lote?.status === "aguardando_aprovacao";
  const total = colabs.reduce((a, c) => a + Number(c.valor || 0), 0);

  function confirmar() {
    if (!decisao) return;
    const j = justificativa.trim();
    if (DECISAO[decisao].obrigatoria && !j) return setErro("Justificativa é obrigatória.");
    setErro(null);
    decidir.mutate({ decisao, justificativa: j });
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
      onClick={(e) => {
        if (e.target === e.currentTarget) aoFechar();
      }}
    >
      <div role="dialog" aria-label="Revisar premiação" className="cartao w-full max-w-3xl max-h-[92vh] flex flex-col overflow-hidden">
        <div className="flex items-center justify-between gap-3 px-6 py-4" style={{ borderBottom: "1px solid var(--border)" }}>
          <div>
            <h2 className="text-lg font-bold">Revisar premiação</h2>
            {lote && (
              <p className="text-xs mt-0.5 flex items-center gap-1" style={{ color: "var(--text-secondary)" }}>
                <Selo status={lote.status} /> · {mesRotulo(lote.mes_referencia)} · {lote.setor || ""}
              </p>
            )}
          </div>
          <button type="button" className="controle" aria-label="Fechar" onClick={aoFechar}>×</button>
        </div>
        <div className="px-6 py-5 overflow-y-auto flex-1">
          {detalhe.isPending && <p className="text-center py-6" style={{ color: "var(--text-secondary)" }}>Carregando…</p>}
          {detalhe.error && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{mensagemDe(detalhe.error)}</p>}
          {lote && (
            <>
              {!pendente && (lote.aprovador_nome || lote.aprovador_justificativa) && (
                <div className="mb-4 p-3 rounded-lg" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>
                  <div className="text-xs font-semibold" style={{ color: "var(--text-secondary)" }}>Decisão registrada</div>
                  <div className="text-sm font-medium mt-0.5 flex items-center gap-1">{lote.aprovador_nome || "—"} · <Selo status={lote.status} /></div>
                  {lote.aprovador_justificativa && <div className="text-xs mt-1 whitespace-pre-wrap">{lote.aprovador_justificativa}</div>}
                </div>
              )}
              <div className="flex gap-2 mb-4" role="tablist">
                {(["colab", "hist"] as const).map((a) => (
                  <button key={a} type="button" role="tab" aria-selected={aba === a} className={aba === a ? "controle controle-primario" : "controle"} onClick={() => setAba(a)}>
                    {a === "colab" ? "Colaboradores" : "Histórico"}
                  </button>
                ))}
              </div>
              {aba === "colab" ? (
                <div>
                  <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 mb-3">
                    <Campo rotulo="Gestor" valor={lote.gestor_nome || ""} />
                    <Campo rotulo="Setor" valor={lote.setor || ""} />
                    <Campo rotulo="Mês" valor={mesRotulo(lote.mes_referencia)} />
                  </div>
                  {lote.observacoes_gerais && (
                    <div className="rounded-xl p-3 mb-3" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                      <div className="text-[11px] font-semibold uppercase mb-1" style={{ color: "var(--text-secondary)" }}>Observações do gestor</div>
                      <div className="text-sm whitespace-pre-wrap">{lote.observacoes_gerais}</div>
                    </div>
                  )}
                  <div className="flex flex-col gap-3">
                    {colabs.map((c, i) => (
                      <div key={i} className="rounded-xl p-3" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                        <div className="flex items-start justify-between gap-3">
                          <div className="min-w-0 flex-1">
                            <div className="flex items-center gap-2 mb-0.5">
                              <span className="font-semibold">{c.nome || ""}</span>
                              {c.is_auto_premiacao && <span className="text-[10px] font-bold uppercase" style={{ color: "var(--destaque)" }}>Auto-premiação</span>}
                            </div>
                            {c.email && <div className="text-[11px]" style={{ color: "var(--text-secondary)" }}>{c.email}</div>}
                            <div className="text-xs" style={{ color: "var(--text-secondary)" }}>{c.cargo || ""} · {c.setor || ""}</div>
                          </div>
                          <div className="text-lg font-bold whitespace-nowrap" style={{ color: "var(--primary)" }}>{dinheiro(c.valor)}</div>
                        </div>
                        {c.justificativa && (
                          <div className="mt-2 text-xs">
                            <div className="text-[11px] font-semibold uppercase" style={{ color: "var(--text-secondary)" }}>Justificativa</div>
                            <div className="whitespace-pre-wrap">{c.justificativa}</div>
                          </div>
                        )}
                        {c.observacoes && (
                          <div className="mt-2 text-xs" style={{ color: "var(--text-secondary)" }}>
                            <div className="text-[11px] font-semibold uppercase">Observações</div>
                            <div className="whitespace-pre-wrap">{c.observacoes}</div>
                          </div>
                        )}
                      </div>
                    ))}
                  </div>
                  <div className="flex items-center justify-between mt-4 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                    <span className="text-sm" style={{ color: "var(--text-secondary)" }}>Valor total do lote</span>
                    <span className="text-xl font-bold" style={{ color: "var(--primary)" }} data-testid="total-lote">{dinheiro(total)}</span>
                  </div>
                </div>
              ) : (
                <div>
                  {eventos.map((ev, i) => (
                    <div key={i} className="pl-6 pb-4" style={{ borderLeft: "2px solid var(--border)", marginLeft: 6 }}>
                      <div className="text-sm font-semibold">{EVENTOS[ev.tipo] || ev.tipo}</div>
                      <div className="text-xs" style={{ color: "var(--text-secondary)" }}>{ev.autor_nome} · {dataHora(ev.created_at)}</div>
                      {ev.justificativa && <div className="text-xs mt-1 p-2 rounded whitespace-pre-wrap" style={{ background: "var(--bg-elevated)" }}>{ev.justificativa}</div>}
                    </div>
                  ))}
                </div>
              )}
              {decisao && (
                <div className="mt-5 p-4 rounded-lg" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>
                  <div className="text-sm font-semibold mb-2">{DECISAO[decisao].titulo}</div>
                  <textarea className="controle w-full" style={{ minHeight: 80 }} aria-label="Justificativa" placeholder={DECISAO[decisao].dica} value={justificativa} onChange={(e) => setJustificativa(e.target.value)} />
                  {erro && <p role="alert" className="text-sm mt-2" style={{ color: "var(--negativo)" }}>{erro}</p>}
                  <div className="flex justify-end gap-2 mt-3">
                    <button type="button" className="controle" onClick={() => { setDecisao(null); setErro(null); }}>Cancelar</button>
                    <button type="button" className="controle controle-primario" disabled={decidir.isPending} onClick={confirmar}>{DECISAO[decisao].botao}</button>
                  </div>
                </div>
              )}
            </>
          )}
        </div>
        {lote && (
          <div className="flex items-center justify-between gap-3 px-6 py-3" style={{ borderTop: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
            <div className="text-xs" style={{ color: "var(--text-secondary)" }}>
              {pendente ? "Escolha uma ação para o lote." : `Este lote já foi decidido em ${dataHora(lote.decidido_em)}.`}
            </div>
            {pendente && (
              <div className="flex gap-2">
                {([["ajuste_solicitado", "Solicitar ajuste"], ["reprovado", "Reprovar"], ["aprovado", "Aprovar"]] as const).map(([d, r]) => (
                  <button key={d} type="button" className="controle" onClick={() => { setDecisao(d); setJustificativa(""); setErro(null); }}>{r}</button>
                ))}
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

export function AprovacaoPremiacoes() {
  const cliente = useQueryClient();
  const [mes, setMes] = useState("");
  const [setor, setSetor] = useState("");
  const [busca, setBusca] = useState("");
  const [q, setQ] = useState("");
  const [incluir, setIncluir] = useState(false);
  const [aberto, setAberto] = useState<number | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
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
  if (mes) params.set("mes", mes);
  if (setor) params.set("setor", setor);
  if (q) params.set("q", q);
  if (incluir) params.set("incluir_decididos", "1");
  const fila = useQuery({
    queryKey: ["premiacoes-fila", params.toString()],
    queryFn: () => api<Fila>(`/api/premiacoes-internas/aprovacao/pendentes?${params.toString()}`),
  });
  const k = fila.data?.kpis ?? {};
  const lotes = fila.data?.lotes ?? [];

  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Analise e decida os lotes de premiação enviados pelos gestores.</p>
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <Kpi rotulo="Pendentes" valor={fila.data ? String(k.pendentes ?? 0) : "—"} sub={`${dinheiro(k.valor_pendente)} em análise`} cor="var(--aviso)" />
        <Kpi rotulo="Aprovadas hoje" valor={fila.data ? String(k.aprovadas_hoje ?? 0) : "—"} sub="liberadas" cor="var(--positivo)" />
        <Kpi rotulo="Reprovadas hoje" valor={fila.data ? String(k.reprovadas_hoje ?? 0) : "—"} sub="negadas" cor="var(--negativo)" />
        <Kpi rotulo="Ajustes solicitados hoje" valor={fila.data ? String(k.ajustes_hoje ?? 0) : "—"} sub="aguardando ajuste" cor="var(--destaque)" />
      </div>
      <div className="cartao p-4 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 items-end">
        <label className="text-xs font-semibold uppercase" style={{ color: "var(--text-secondary)" }}>
          Mês
          <input type="month" className="controle w-full mt-1" value={mes} onChange={(e) => setMes(e.target.value)} />
        </label>
        <label className="text-xs font-semibold uppercase" style={{ color: "var(--text-secondary)" }}>
          Setor
          <select className="controle w-full mt-1" value={setor} onChange={(e) => setSetor(e.target.value)}>
            <option value="">Todos</option>
            {SETORES.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
        </label>
        <label className="text-xs font-semibold uppercase" style={{ color: "var(--text-secondary)" }}>
          Buscar
          <input className="controle w-full mt-1" placeholder="Gestor, setor..." value={busca} onChange={(e) => setBusca(e.target.value)} />
        </label>
        <label className="flex items-center gap-2 py-2 text-sm">
          <input type="checkbox" checked={incluir} onChange={(e) => setIncluir(e.target.checked)} />
          Incluir lotes já decididos
        </label>
      </div>
      <div className="cartao overflow-hidden">
        <div className="overflow-x-auto">
          <table className="tabela-cartao w-full text-sm">
            <thead>
              <tr>{["Mês", "Gestor", "Setor", "Colaboradores", "Valor total", "Enviado em", "Status"].map((h) => <th key={h}>{h}</th>)}</tr>
            </thead>
            <tbody>
              {fila.isPending && <tr><td colSpan={7} className="text-center py-8" style={{ color: "var(--text-secondary)" }}>Carregando…</td></tr>}
              {fila.error && <tr><td colSpan={7} role="alert" className="text-center py-8" style={{ color: "var(--negativo)" }}>{mensagemDe(fila.error)}</td></tr>}
              {lotes.map((l) => (
                <tr key={l.id} className="cursor-pointer" tabIndex={0} aria-label={`Abrir lote ${l.id}`} onClick={() => setAberto(l.id)} onKeyDown={(e) => { if (e.key === "Enter") setAberto(l.id); }}>
                  <td>{mesRotulo(l.mes_referencia)}</td>
                  <td className="font-medium">{l.gestor_nome || ""}</td>
                  <td>{l.setor || ""}</td>
                  <td>—</td>
                  <td className="font-semibold">{dinheiro(l.valor_total)}</td>
                  <td>{dataHora(l.enviado_em || l.updated_at)}</td>
                  <td><Selo status={l.status} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {fila.data && !lotes.length && <p className="text-center py-12" style={{ color: "var(--text-secondary)" }}>Nenhum lote aguardando decisão no momento.</p>}
      </div>
      {aberto !== null && (
        <Revisao
          id={aberto}
          aoFechar={() => setAberto(null)}
          aoDecidir={(texto) => {
            setAviso({ tipo: "sucesso", texto });
            setAberto(null);
            void cliente.invalidateQueries({ queryKey: ["premiacoes-fila"] });
          }}
        />
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
