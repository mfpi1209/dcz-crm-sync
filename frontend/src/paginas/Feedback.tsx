import { useQuery } from "@tanstack/react-query";
import { jsonDoN8n } from "../n8n";
import { type ReactNode, useEffect, useMemo, useState } from "react";
import { hojeIso, somarDias } from "../datas";
import { type BrutoConsultor, classeNota, consultoresValidos, fmtDec, fmtNum, fmtTempo, iniciais } from "./feedback/calculo";
import { GraficoDia, type PontoDia } from "./feedback/GraficoDia";

/**
 * Feedback acadêmico (página `feedback`). Como a tela antiga (templates/partials/_feedback.html +
 * static/js/feedback.js), não usa rota do Flask: o navegador faz `GET` direto no webhook do n8n
 * (`.../webhook/feedback`) com `start`, `end`, `topN=5` e `consultor` (opcional); os exemplos usam
 * `consultor`, `tipo` (positivo|negativo), `start` e `end`. Período máximo de 16 dias. Abre com os
 * últimos 16 dias e uma consulta; depois só consulta no "Buscar", ao abrir um consultor ou ao voltar.
 * A permissão da página vem do menu (/api/me); o webhook em si não tem sessão.
 */
export const FEEDBACK_WEBHOOK = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/feedback";
const MAX_DIAS = 16;

interface Detalhe extends BrutoConsultor {
  feedback_geral?: string;
  feedback_positivo?: string;
  feedback_negativo?: string;
  serie_dia?: PontoDia[];
  metricas?: BrutoConsultor["metricas"] & { feedback_geral?: string; feedback_positivo?: string; feedback_negativo?: string; serie_dia?: PontoDia[]; consultor?: string };
}
interface Resposta {
  global?: {
    total_atendimentos?: number;
    notas_informadas?: number;
    nota_media?: number | null;
    tempo_medio_resposta_min?: number | null;
    tempo_medio_atendimento_min?: number | null;
    serie_dia_global?: PontoDia[];
  };
  consultores?: BrutoConsultor[];
  consultor_detalhe?: Detalhe;
  detalhe?: Detalhe;
  serie_dia?: PontoDia[];
  serie_dia_global?: PontoDia[];
  metricas?: { serie_dia?: PontoDia[] };
}
interface Exemplo {
  titulo?: string;
  feedback_base?: string;
  timestamp?: string;
  nota_atendimento?: number | null;
  explicacao?: string;
  trechos?: string[];
  acoes_recomendadas?: string[];
  conversa?: string;
}
interface RespExemplos {
  exemplos?: Exemplo[];
  total?: number;
}
interface Aplicado {
  ini: string;
  fim: string;
  cons: string;
}

const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

async function pedir<T>(url: string, signal?: AbortSignal): Promise<T> {
  const r = await fetch(url, { method: "GET", mode: "cors", signal });
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return jsonDoN8n(r, {} as T); // sem resultado no período: o n8n responde em branco
}

const COR_NOTA = { alta: "var(--positivo)", media: "var(--aviso)", baixa: "var(--negativo)" } as const;

function Nota({ valor }: { valor: number | null | undefined }) {
  return (
    <span className="text-xs font-bold px-2 py-0.5 rounded-full" style={{ color: COR_NOTA[classeNota(valor)], border: `1px solid ${COR_NOTA[classeNota(valor)]}` }}>
      {valor != null ? fmtDec(valor) : "N/A"}
    </span>
  );
}

/** Texto do n8n: quebras de linha e **negrito**, sempre como texto (nunca HTML). */
function Texto({ texto }: { texto?: string | null }) {
  if (!texto || String(texto).trim() === "" || texto === "Não informado") {
    return <p className="py-3" style={{ color: "var(--text-muted)" }}>Nenhum feedback disponível</p>;
  }
  const linhas = String(texto).split("\n");
  return (
    <p>
      {linhas.map((l, i) => (
        <span key={i}>
          {i > 0 && <br />}
          {l.split(/\*\*(.*?)\*\*/g).map((parte, j): ReactNode => (j % 2 ? <strong key={j}>{parte}</strong> : parte))}
        </span>
      ))}
    </p>
  );
}

function CartaoExemplo({ ex, tipo }: { ex: Exemplo; tipo: string }) {
  const [aberta, setAberta] = useState(false);
  const nota = ex.nota_atendimento != null ? Number(ex.nota_atendimento) : null;
  const cor = nota == null ? "var(--aviso)" : nota >= 8 ? "var(--positivo)" : nota >= 6 ? "var(--aviso)" : "var(--negativo)";
  const rotulo = (t: string) => <div className="text-[13px] font-semibold uppercase mb-2" style={{ color: "var(--text-muted)" }}>{t}</div>;
  return (
    <div className="rounded-xl p-4 mb-3" style={{ border: "1px solid var(--border)", borderLeft: `4px solid ${tipo === "positivo" ? "var(--positivo)" : "var(--negativo)"}`, background: "var(--bg-elevated)" }}>
      <div className="flex items-start justify-between gap-3 mb-2">
        <div>
          <h3 className="font-semibold">{ex.titulo || ex.feedback_base || "Exemplo"}</h3>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>{ex.timestamp ? new Date(ex.timestamp).toLocaleString("pt-BR") : ""}</span>
        </div>
        <span className="text-sm font-bold whitespace-nowrap" style={{ color: cor }}>⭐ {nota != null ? nota.toFixed(1) : "N/A"}</span>
      </div>
      {ex.explicacao && <div className="text-sm mb-3">{ex.explicacao}</div>}
      {!!ex.trechos?.length && (
        <div className="mb-3">
          {rotulo("Trechos da Conversa")}
          {ex.trechos.map((t, i) => <div key={i} className="text-sm italic mb-1">"{t}"</div>)}
        </div>
      )}
      {!!ex.acoes_recomendadas?.length && (
        <div className="mb-3">
          {rotulo("Ações Recomendadas")}
          {ex.acoes_recomendadas.map((a, i) => <div key={i} className="text-sm mb-1">💡 {a}</div>)}
        </div>
      )}
      {ex.conversa && (
        <div>
          <button type="button" className="controle" aria-expanded={aberta} onClick={() => setAberta(!aberta)}>
            {aberta ? "📜 Ocultar conversa" : "📜 Ver conversa completa"}
          </button>
          {aberta && <pre className="mt-2 text-xs whitespace-pre-wrap p-3 rounded-lg" style={{ background: "var(--bg-card)", border: "1px solid var(--border)" }}>{ex.conversa}</pre>}
        </div>
      )}
    </div>
  );
}

function ModalExemplos({ aplicado, tipo, aoFechar }: { aplicado: Aplicado; tipo: "positivo" | "negativo"; aoFechar: () => void }) {
  const url = `${FEEDBACK_WEBHOOK}?consultor=${encodeURIComponent(aplicado.cons)}&tipo=${tipo}&start=${aplicado.ini}&end=${aplicado.fim}`;
  const q = useQuery({ queryKey: ["feedback-exemplos", url], queryFn: ({ signal }) => pedir<RespExemplos>(url, signal), gcTime: 0 });
  const exs = q.data?.exemplos ?? [];
  const total = q.data?.total || exs.length;
  const nome = tipo === "positivo" ? "positivo" : "de melhoria";
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
      onClick={(e) => {
        if (e.target === e.currentTarget) aoFechar();
      }}
    >
      <div role="dialog" aria-label={tipo === "positivo" ? "Exemplos positivos" : "Exemplos de melhoria"} className="cartao w-full max-w-3xl max-h-[90vh] flex flex-col overflow-hidden">
        <div className="flex items-center justify-between gap-3 px-6 py-4" style={{ borderBottom: "1px solid var(--border)" }}>
          <div>
            <h2 className="text-lg font-bold">{tipo === "positivo" ? "👍 Exemplos Positivos" : "👎 Exemplos de Melhoria"}</h2>
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              {q.isPending ? `${aplicado.cons} • Carregando...` : q.error ? aplicado.cons : `${total} exemplo${total !== 1 ? "s" : ""} encontrado${total !== 1 ? "s" : ""}`}
            </p>
          </div>
          <button type="button" className="controle" aria-label="Fechar" onClick={aoFechar}>×</button>
        </div>
        <div className="p-6 overflow-y-auto">
          {q.isPending && <p className="text-center py-10" style={{ color: "var(--text-muted)" }}>Carregando exemplos...</p>}
          {q.error && <p role="alert" className="text-center py-10" style={{ color: "var(--negativo)" }}>Erro: {mensagemDe(q.error)}</p>}
          {q.data && !exs.length && <p className="text-center py-10" style={{ color: "var(--text-muted)" }}>Nenhum exemplo {nome} encontrado.</p>}
          {exs.map((ex, i) => <CartaoExemplo key={i} ex={ex} tipo={tipo} />)}
        </div>
      </div>
    </div>
  );
}

function Kpi({ rotulo, valor, sub, cor }: { rotulo: string; valor: string; sub?: string; cor: string }) {
  return (
    <div className="cartao p-4" style={{ borderLeft: `4px solid ${cor}` }}>
      <p className="text-[10px] font-bold uppercase" style={{ color: "var(--text-secondary)" }}>{rotulo}</p>
      <p className="text-2xl font-bold tabular-nums" data-testid={`kpi-${rotulo}`}>{valor}</p>
      {sub && <p className="text-[10px] mt-1" style={{ color: "var(--text-secondary)" }}>{sub}</p>}
    </div>
  );
}

export function Feedback() {
  const [form, setForm] = useState<Aplicado>(() => {
    const hoje = hojeIso();
    return { ini: somarDias(hoje, -MAX_DIAS), fim: hoje, cons: "" };
  });
  const [aplicado, setAplicado] = useState<Aplicado>(form);
  const [erroForm, setErroForm] = useState<string | null>(null);
  const [exemplos, setExemplos] = useState<"positivo" | "negativo" | null>(null);

  const url = `${FEEDBACK_WEBHOOK}?start=${aplicado.ini}&end=${aplicado.fim}&topN=5${aplicado.cons ? `&consultor=${encodeURIComponent(aplicado.cons)}` : ""}`;
  const q = useQuery({ queryKey: ["feedback", url], queryFn: ({ signal }) => pedir<Resposta>(url, signal) });
  useEffect(() => {
    setExemplos(null);
  }, [url]);

  const dados = q.data;
  const validos = useMemo(() => consultoresValidos(dados?.consultores), [dados]);
  const opcoes = useMemo(() => {
    const l = validos.map((c) => ({ valor: c.nomes_originais[0] ?? c.consultor, rotulo: `${c.consultor} (${c.total_atendimentos})` }));
    // O consultor escolhido continua na lista mesmo se esta resposta não o trouxer.
    if (form.cons && !l.some((o) => o.valor === form.cons)) l.push({ valor: form.cons, rotulo: form.cons });
    return l;
  }, [validos, form.cons]);

  // Detalhe do consultor: igual à antiga (consultor_detalhe > detalhe > item da lista > só o global).
  const detalhe = useMemo(() => {
    if (!dados || !aplicado.cons) return null;
    const cons = aplicado.cons;
    let det: Detalhe | null | undefined = dados.consultor_detalhe || dados.detalhe || null;
    if (!det && dados.consultores) det = dados.consultores.find((c) => c.consultor === cons || ((c as { nomes_originais?: string[] }).nomes_originais ?? []).includes(cons)) as Detalhe | undefined;
    if (!det) return { consultor: cons, ...dados.global } as Detalhe;
    const serie = dados.metricas?.serie_dia || dados.serie_dia;
    return serie ? { ...det, serie_dia: serie } : det;
  }, [dados, aplicado.cons]);
  const mDet = detalhe?.metricas ?? {};
  const serieDet = detalhe ? detalhe.serie_dia || mDet.serie_dia || null : null;
  const serieGlobal = dados?.global?.serie_dia_global || dados?.serie_dia_global || null;

  /** Valida (datas e limite de 16 dias, como a antiga) e consulta; igual ao que já está na tela, consulta de novo. */
  function aplicar(novo: Aplicado) {
    if (!novo.ini || !novo.fim) return setErroForm("Selecione as datas");
    const dias = Math.ceil(Math.abs(new Date(novo.fim).getTime() - new Date(novo.ini).getTime()) / 864e5);
    if (dias > MAX_DIAS) return setErroForm(`Período máximo: ${MAX_DIAS} dias. Você selecionou ${dias} dias.`);
    setErroForm(null);
    setForm(novo);
    if (novo.ini === aplicado.ini && novo.fim === aplicado.fim && novo.cons === aplicado.cons) void q.refetch();
    else setAplicado(novo);
  }
  const buscar = () => aplicar(form);
  const irPara = (cons: string) => aplicar({ ...form, cons });

  const g = dados?.global;
  const comProd = validos.filter((c) => c.nota_produtividade != null);
  const comGeral = validos.filter((c) => c.nota_geral != null);
  const media = (l: { v: number }[]) => (l.length ? l.reduce((s, c) => s + c.v, 0) / l.length : null);
  const mediaProd = media(comProd.map((c) => ({ v: c.nota_produtividade as number })));
  const mediaGeral = media(comGeral.map((c) => ({ v: c.nota_geral as number })));
  const fmtData = (d: string) => new Date(d + "T00:00:00").toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" });

  return (
    <div className="max-w-7xl flex flex-col gap-6">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>Dashboard de atendimentos</p>
      <div className="cartao p-5">
        <div className="text-xs font-bold uppercase mb-3" style={{ color: "var(--text-secondary)" }}>Filtros</div>
        <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-3 items-end">
          <label className="text-[10px] font-bold uppercase" style={{ color: "var(--text-secondary)" }}>
            Data início
            <input type="date" className="controle w-full mt-1" value={form.ini} onChange={(e) => setForm({ ...form, ini: e.target.value })} />
          </label>
          <label className="text-[10px] font-bold uppercase" style={{ color: "var(--text-secondary)" }}>
            Data fim
            <input type="date" className="controle w-full mt-1" value={form.fim} onChange={(e) => setForm({ ...form, fim: e.target.value })} />
          </label>
          <label className="text-[10px] font-bold uppercase min-w-0" style={{ color: "var(--text-secondary)" }}>
            Consultor (opcional)
            <select className="controle w-full mt-1" value={form.cons} onChange={(e) => setForm({ ...form, cons: e.target.value })}>
              <option value="">Todos</option>
              {opcoes.map((o) => <option key={o.valor} value={o.valor}>{o.rotulo}</option>)}
            </select>
          </label>
          <button type="button" className="controle controle-primario" disabled={q.isFetching} onClick={buscar}>
            {q.isFetching ? "Carregando…" : "Buscar"}
          </button>
        </div>
        {erroForm && <p role="alert" className="text-sm mt-3" style={{ color: "var(--negativo)" }}>{erroForm}</p>}
      </div>
      {q.isFetching && <p role="status" className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando dados...</p>}
      {q.error && !q.isFetching && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>Erro: {mensagemDe(q.error)}</p>}
      {g && (
        <>
          <div>
            <div className="flex flex-wrap items-center gap-2 mb-4">
              <h3 className="text-sm font-bold">Visão geral</h3>
              <span className="text-xs font-semibold px-2.5 py-1 rounded-full" style={{ border: "1px solid var(--border)" }} data-testid="periodo">
                {fmtData(aplicado.ini)} - {fmtData(aplicado.fim)}
              </span>
            </div>
            <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-4">
              <Kpi rotulo="Total atendimentos" valor={fmtNum(g.total_atendimentos)} cor="var(--grafico-total)" />
              <Kpi rotulo="Nota atendimento" valor={fmtDec(g.nota_media)} sub={`${fmtNum(g.notas_informadas)} notas informadas`} cor="var(--positivo)" />
              <Kpi rotulo="Nota produtividade" valor={validos.length ? fmtDec(mediaProd) : "--"} sub="vol. + tempo resposta" cor="var(--destaque)" />
              <Kpi rotulo="Nota geral" valor={validos.length ? fmtDec(mediaGeral) : "--"} sub="atendimento + produtiv." cor="var(--negativo)" />
              <Kpi rotulo="T. resposta" valor={fmtTempo(g.tempo_medio_resposta_min)} sub="min:seg" cor="var(--aviso)" />
              <Kpi rotulo="T. atendimento" valor={fmtTempo(g.tempo_medio_atendimento_min)} sub="min:seg" cor="var(--grafico-recompra)" />
            </div>
          </div>
          {aplicado.cons && detalhe ? (
            <>
              <div className="cartao p-5 flex items-center justify-between flex-wrap gap-3">
                <div>
                  <h2 className="text-xl font-bold">{detalhe.consultor || mDet.consultor || aplicado.cons}</h2>
                  <p className="text-sm mt-1" style={{ color: "var(--text-muted)" }}>Feedbacks e métricas detalhadas</p>
                </div>
                <button type="button" className="controle" onClick={() => irPara("")}>Voltar para Todos</button>
              </div>
              <div className="cartao p-5">
                <div className="text-sm font-bold mb-3">Análise geral</div>
                <div className="text-sm leading-relaxed"><Texto texto={detalhe.feedback_geral || mDet.feedback_geral} /></div>
              </div>
              <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
                {([["positivo", "Pontos positivos", "var(--positivo)", detalhe.feedback_positivo || mDet.feedback_positivo], ["negativo", "Pontos de melhoria", "var(--negativo)", detalhe.feedback_negativo || mDet.feedback_negativo]] as const).map(([t, titulo, cor, texto]) => (
                  <div key={t} className="cartao p-5">
                    <div className="flex items-center justify-between mb-4">
                      <span className="text-sm font-bold" style={{ color: cor }}>{titulo}</span>
                      <button type="button" className="controle" onClick={() => setExemplos(t)}>Ver exemplos</button>
                    </div>
                    <div className="text-sm leading-relaxed"><Texto texto={texto} /></div>
                  </div>
                ))}
              </div>
              <div className="cartao p-5">
                <h3 className="text-sm font-bold mb-4">Atendimentos e nota por dia</h3>
                <div className="h-[300px]">
                  {serieDet?.length ? <GraficoDia dados={serieDet} descricao="Gráfico: atendimentos e nota por dia" /> : <p className="text-sm" style={{ color: "var(--text-muted)" }}>Sem série por dia.</p>}
                </div>
              </div>
            </>
          ) : (
            <>
              <div className="cartao p-5">
                <h3 className="text-sm font-bold mb-4">Atendimentos por dia</h3>
                <div className="h-[300px]">
                  {serieGlobal?.length ? <GraficoDia dados={serieGlobal} descricao="Gráfico: atendimentos por dia" /> : <p className="text-sm" style={{ color: "var(--text-muted)" }}>Sem série por dia.</p>}
                </div>
              </div>
              <div className="cartao overflow-hidden">
                <div className="p-5" style={{ borderBottom: "1px solid var(--border)" }}>
                  <h3 className="text-sm font-bold">Ranking de consultores</h3>
                </div>
                <div className="overflow-x-auto">
                  <table className="tabela-cartao w-full text-xs">
                    <thead>
                      <tr>{["#", "Consultor", "Atendimentos", "Nota atendimento", "Nota produtividade", "Nota geral", "Notas inform.", "T. resposta", "T. atendimento", "Ação"].map((h) => <th key={h}>{h}</th>)}</tr>
                    </thead>
                    <tbody>
                      {!validos.length && <tr><td colSpan={10} className="py-12 text-center" style={{ color: "var(--text-muted)" }}>Nenhum consultor encontrado</td></tr>}
                      {validos.map((c, i) => (
                        <tr key={c.consultor}>
                          <td><strong>{i + 1}</strong></td>
                          <td>
                            <span className="inline-flex items-center gap-2">
                              <span className="w-7 h-7 rounded-full inline-flex items-center justify-center text-[10px] font-bold" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>{iniciais(c.consultor)}</span>
                              {c.consultor}
                            </span>
                          </td>
                          <td><strong>{fmtNum(c.total_atendimentos)}</strong></td>
                          <td><Nota valor={c.nota_media} /></td>
                          <td><Nota valor={c.nota_produtividade} /></td>
                          <td><Nota valor={c.nota_geral} /></td>
                          <td>{fmtNum(c.notas_informadas)}</td>
                          <td>{c.tempo_medio_resposta_min != null ? fmtTempo(c.tempo_medio_resposta_min) : "N/A"}</td>
                          <td>{c.tempo_medio_atendimento_min != null ? fmtTempo(c.tempo_medio_atendimento_min) : "N/A"}</td>
                          <td><button type="button" className="controle" aria-label={`Ver detalhes de ${c.consultor}`} onClick={() => irPara(c.nomes_originais[0] ?? c.consultor)}>Ver</button></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </>
          )}
        </>
      )}
      {exemplos && aplicado.cons && <ModalExemplos aplicado={aplicado} tipo={exemplos} aoFechar={() => setExemplos(null)} />}
    </div>
  );
}
