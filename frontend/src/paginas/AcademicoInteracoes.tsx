import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { api, navegador, SEM_PERMISSAO } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Interações Acadêmicas (página `academico_interacoes`). Mesmas rotas da tela antiga
 * (templates/partials/_academico_interacoes.html):
 * - `GET /api/academico-interacoes/resumo[?de&ate]` ao abrir e em Filtrar/Atualizar/Limpar;
 * - `POST .../ligacao` com `{telefone, status}` ("atendido" ou "não atendido");
 * - `GET .../atender-preview?telefone=` e `POST .../atender` com `{telefone, rgm}` (puxar o lead no CRM);
 * - `POST .../claims` com `{telefones}` a cada 8 s, só com a aba visível e a tela aberta (como a antiga); falha é silenciosa.
 * Quem já atendeu sai da lista ao atualizar; quem acabou de ser marcado fica até a próxima carga, para desfazer um clique errado.
 */
const BASE = "/api/academico-interacoes";
export const CLAIMS_INTERVALO_MS = 8000;

interface Claim {
  user_id?: number | null;
  username?: string | null;
  display_name?: string | null;
  claimed_at?: string | null;
}
interface Contato {
  telefone: string;
  rgm?: string | number | null;
  data?: string | null;
  ligacao_feita?: string | null;
  puxado_por?: Claim | null;
}
interface Eu {
  user_id?: number | null;
  username?: string | null;
  display_name?: string | null;
}
interface Resumo {
  total: number;
  interagiram: number;
  nao_interagiram: number;
  contatos?: Contato[];
  me?: Eu;
}
interface Lead {
  crm_url?: string;
  contact?: { phone?: string; name?: string };
  deal?: { title?: string; number?: number | string | null };
}
interface Preview {
  error?: string;
  dashboard_user?: Eu;
  crm_user?: { name?: string; email?: string };
  lead?: Lead;
  claimed_by?: Claim | null;
  can_atender?: boolean;
}
interface RespAtender extends Preview {
  crm_url?: string;
}

const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");
const fmt = (n: number) => n.toLocaleString("pt-BR");

function fmtData(iso?: string | null) {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" });
}
function iniciais(nome?: string | null) {
  const p = String(nome || "").trim().split(/\s+/).filter(Boolean);
  if (!p.length) return "?";
  if (p.length === 1) return p[0].slice(0, 2).toUpperCase();
  return (p[0][0] + p[p.length - 1][0]).toUpperCase();
}
export function telKey(t: unknown) {
  let d = String(t || "").replace(/\D+/g, "");
  if (d.startsWith("55") && d.length >= 12) d = d.slice(2);
  return d;
}
function ehMeu(claim: Claim | null | undefined, eu: Eu) {
  if (!claim) return true;
  if (claim.user_id && eu.user_id && claim.user_id === eu.user_id) return true;
  const a = String(claim.username || "").trim().toLowerCase();
  const b = String(eu.username || "").trim().toLowerCase();
  return !!(a && b && a === b);
}

/** Chamada que devolve também o corpo de erros (o 409 e o preview trazem quem já puxou e a URL do CRM). */
async function chamar<T>(url: string, init?: RequestInit): Promise<{ status: number; ok: boolean; dados: T }> {
  const r = await fetch(url, { ...init, credentials: "same-origin", headers: { Accept: "application/json", ...((init?.headers as Record<string, string>) || {}) } });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new Error("Sessão expirada. Entre de novo.");
  }
  if (r.status === 403) throw new Error(SEM_PERMISSAO);
  let dados = {} as T;
  try {
    dados = (await r.json()) as T;
  } catch {
    /* corpo vazio */
  }
  return { status: r.status, ok: r.ok, dados };
}

function Stat({ rotulo, valor, pct, cor }: { rotulo: string; valor: string; pct?: string; cor?: string }) {
  return (
    <div className="cartao p-4">
      <div className="rotulo">{rotulo}</div>
      <div className="text-3xl font-bold mt-1 tabular-nums" style={cor ? { color: cor } : undefined}>{valor}</div>
      {pct !== undefined && <div className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>{pct}</div>}
    </div>
  );
}

type Fase = "buscando" | "pronto" | "ja_puxado" | "falha";
interface Atendimento {
  telefone: string;
  rgm: string;
  fase: Fase;
  preview: Preview | null;
  atribuindo: boolean;
  erro: string;
  linkCrm: string;
  ocultarConfirmar: boolean;
}

function Linha({ rotulo, children }: { rotulo: string; children: React.ReactNode }) {
  return (
    <div className="flex justify-between gap-3 py-1 text-sm">
      <span style={{ color: "var(--text-muted)" }}>{rotulo}</span>
      <span className="font-bold text-right">{children}</span>
    </div>
  );
}

function ModalAtender({
  at,
  aoFechar,
  aoConfirmar,
}: {
  at: Atendimento;
  aoFechar: () => void;
  aoConfirmar: () => void;
}) {
  const p = at.preview ?? {};
  const dash = p.dashboard_user ?? {};
  const crm = p.crm_user ?? {};
  const lead = p.lead ?? {};
  const contato = lead.contact ?? {};
  const deal = lead.deal ?? {};
  const claimed = p.claimed_by;
  const mostraRgm = at.rgm && at.rgm !== "—";
  let titulo = "Confirmar atendimento";
  let sub = "Checando seu usuário no CRM e o lead deste telefone…";
  let quem = "?";
  let corpo: React.ReactNode = (
    <>
      <Linha rotulo="Telefone"><span className="font-mono">{at.telefone}</span></Linha>
      {mostraRgm && <Linha rotulo="RGM"><span className="font-mono">{at.rgm}</span></Linha>}
      <Linha rotulo="Status">Buscando…</Linha>
    </>
  );
  if (at.fase === "falha") {
    titulo = "Não foi possível puxar";
    sub = "";
    corpo = <Linha rotulo="Telefone"><span className="font-mono">{at.telefone}</span></Linha>;
  } else if (at.fase === "ja_puxado") {
    const dono = claimed?.display_name || claimed?.username || "outro operador";
    quem = iniciais(dono);
    titulo = `Já puxado por ${dono}`;
    sub = "Outra pessoa já puxou este atendimento. Não atribui de novo para evitar conflito.";
    corpo = (
      <>
        <Linha rotulo="Puxado por">{dono}</Linha>
        <Linha rotulo="Telefone"><span className="font-mono">{contato.phone || at.telefone}</span></Linha>
        {mostraRgm && <Linha rotulo="RGM"><span className="font-mono">{at.rgm}</span></Linha>}
      </>
    );
  } else if (at.fase === "pronto") {
    const who = crm.name || dash.display_name || dash.username || "você";
    quem = iniciais(who);
    titulo = `${who}, vai atender?`;
    sub = "O lead será distribuído para você no CRM EduIT (mesmo nome/e-mail da org) e aberto em uma nova aba.";
    corpo = (
      <>
        <Linha rotulo="No painel">{dash.display_name || dash.username || "—"}</Linha>
        <Linha rotulo="No CRM">
          {crm.name || "—"}
          {crm.email && <><br /><span className="text-xs font-medium" style={{ color: "var(--text-muted)" }}>{crm.email}</span></>}
        </Linha>
        <Linha rotulo="Telefone"><span className="font-mono">{contato.phone || at.telefone}</span></Linha>
        {mostraRgm && <Linha rotulo="RGM"><span className="font-mono">{at.rgm}</span></Linha>}
        <Linha rotulo="Lead">
          {deal.title || contato.name || "—"}
          {deal.number != null && ` · #${deal.number}`}
        </Linha>
      </>
    );
  }
  const rotuloConfirmar = at.atribuindo ? "Atribuindo…" : claimed && at.fase === "pronto" ? "Abrir de novo" : "Sim, vou atender";
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-5"
      onClick={(e) => {
        if (e.target === e.currentTarget) aoFechar();
      }}
    >
      <div role="dialog" aria-modal="true" aria-labelledby="ai-atender-titulo" className="cartao w-full max-w-md p-6">
        <div aria-hidden="true" className="mx-auto mb-3 w-14 h-14 rounded-2xl flex items-center justify-center text-xl font-extrabold" style={{ background: "var(--primary)", color: "var(--texto-sobre-cor)" }}>{quem}</div>
        <h2 id="ai-atender-titulo" className="text-lg font-extrabold text-center">{titulo}</h2>
        {sub && <p className="text-sm text-center my-3" style={{ color: "var(--text-secondary)" }}>{sub}</p>}
        <div className="p-3 rounded-xl mb-2" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>{corpo}</div>
        {at.erro && <p role="alert" className="text-xs p-2.5 rounded-lg mb-2" style={{ color: "var(--negativo)", border: "1px solid var(--negativo)" }}>{at.erro}</p>}
        {at.linkCrm && (
          <a href={at.linkCrm} target="_blank" rel="noopener" className="controle controle-primario flex justify-center mt-2" style={{ textDecoration: "none" }}>
            Abrir lead no CRM
          </a>
        )}
        <div className="flex gap-2 mt-4">
          <button type="button" className="controle flex-1" onClick={aoFechar}>Cancelar</button>
          {!at.ocultarConfirmar && (
            <button type="button" className="controle controle-primario flex-1" disabled={at.fase !== "pronto" || at.atribuindo} onClick={aoConfirmar}>
              {rotuloConfirmar}
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

export function AcademicoInteracoes() {
  const [de, setDe] = useState("");
  const [ate, setAte] = useState("");
  const [aplicado, setAplicado] = useState({ de: "", ate: "" });
  const [contatos, setContatos] = useState<Contato[]>([]);
  const [eu, setEu] = useState<Eu>({});
  const [marcados, setMarcados] = useState<Set<string>>(new Set());
  const [busca, setBusca] = useState("");
  const [atrib, setAtrib] = useState("todos");
  const [ocupados, setOcupados] = useState<Set<string>>(new Set());
  const [erroLigacao, setErroLigacao] = useState<string | null>(null);
  const [modal, setModal] = useState<Atendimento | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const modalRef = useRef<Atendimento | null>(null);
  const token = useRef(0);
  modalRef.current = modal;

  const params = new URLSearchParams();
  if (aplicado.de) params.set("de", aplicado.de);
  if (aplicado.ate) params.set("ate", aplicado.ate);
  const qs = params.toString();
  const resumo = useQuery({
    queryKey: ["academico-interacoes", aplicado.de, aplicado.ate],
    queryFn: () => api<Resumo>(`${BASE}/resumo${qs ? `?${qs}` : ""}`),
  });

  // Cada carga nova troca a lista e zera quem estava só "marcado agora".
  useEffect(() => {
    if (!resumo.data) return;
    setContatos(resumo.data.contatos ?? []);
    if (resumo.data.me) setEu(resumo.data.me);
    setMarcados(new Set());
  }, [resumo.dataUpdatedAt]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  // Atualiza "puxado por" a cada 8 s, só com a aba visível. Falha é silenciosa.
  const contatosRef = useRef<Contato[]>([]);
  contatosRef.current = contatos;
  useEffect(() => {
    const id = setInterval(async () => {
      const lista = contatosRef.current;
      if (!lista.length || document.visibilityState !== "visible") return;
      try {
        const d = await api<{ claims?: Record<string, Claim>; me?: Eu }>(`${BASE}/claims`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ telefones: lista.map((c) => c.telefone).filter(Boolean) }),
        });
        if (d.me) setEu(d.me);
        const mapa = d.claims ?? {};
        setContatos((atual) => {
          let mudou = false;
          const novo = atual.map((c) => {
            const cl = mapa[telKey(c.telefone)];
            if (cl && JSON.stringify(c.puxado_por || null) !== JSON.stringify(cl)) {
              mudou = true;
              return { ...c, puxado_por: cl };
            }
            return c;
          });
          return mudou ? novo : atual;
        });
      } catch {
        /* poll silencioso */
      }
    }, CLAIMS_INTERVALO_MS);
    return () => clearInterval(id);
  }, []);

  function carregar(novo: { de: string; ate: string }) {
    if (novo.de === aplicado.de && novo.ate === aplicado.ate) void resumo.refetch();
    else setAplicado(novo);
  }
  function aplicarClaim(telefone: string, claim: Claim | null | undefined) {
    if (!claim) return;
    const k = telKey(telefone);
    setContatos((atual) => atual.map((c) => (telKey(c.telefone) === k ? { ...c, puxado_por: claim } : c)));
  }

  async function marcar(telefone: string, status: "atendido" | "não atendido") {
    setOcupados((o) => new Set(o).add(telefone));
    setErroLigacao(null);
    try {
      await api(`${BASE}/ligacao`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ telefone, status }),
      });
      setContatos((atual) => atual.map((c) => (c.telefone === telefone ? { ...c, ligacao_feita: status } : c)));
      setMarcados((m) => {
        const n = new Set(m);
        if (status === "atendido") n.add(telefone);
        else n.delete(telefone);
        return n;
      });
      setAviso({ tipo: "sucesso", texto: `Ligação registrada: ${status}.` });
    } catch (e) {
      setErroLigacao(`Erro ao registrar ligação: ${mensagemDe(e)}`);
    } finally {
      setOcupados((o) => {
        const n = new Set(o);
        n.delete(telefone);
        return n;
      });
    }
  }

  async function abrirAtender(c: Contato) {
    const telefone = c.telefone;
    const rgm = c.rgm == null ? "" : String(c.rgm);
    const meu = ++token.current;
    setModal({ telefone, rgm, fase: "buscando", preview: null, atribuindo: false, erro: "", linkCrm: "", ocultarConfirmar: false });
    try {
      const { status, ok, dados: d } = await chamar<Preview>(`${BASE}/atender-preview?telefone=${encodeURIComponent(telefone)}`);
      if (token.current !== meu) return;
      if (d.claimed_by) aplicarClaim(telefone, d.claimed_by);
      if (!ok || d.error) {
        setModal((m) => m && { ...m, fase: "falha", erro: d.error || `HTTP ${status}` });
        return;
      }
      if (d.claimed_by && d.can_atender === false) {
        const url = d.lead?.crm_url || "";
        setModal((m) => m && { ...m, fase: "ja_puxado", preview: d, ocultarConfirmar: true, linkCrm: url, erro: url ? "Pode abrir no CRM só para consultar." : "" });
        return;
      }
      setModal((m) => m && { ...m, fase: "pronto", preview: d });
    } catch (e) {
      if (token.current !== meu) return;
      setModal((m) => m && { ...m, fase: "falha", erro: `Falha ao preparar o atendimento: ${mensagemDe(e)}` });
    }
  }

  function fecharAtender() {
    token.current++;
    setModal(null);
  }

  function confirmarAtender() {
    const at = modalRef.current;
    if (!at || !at.telefone || at.atribuindo) return;
    const meu = token.current;
    setModal({ ...at, atribuindo: true, erro: "", linkCrm: "" });
    const urlPreview = at.preview?.lead?.crm_url || "";
    // window.open precisa ser síncrono no clique: depois de um await o navegador bloqueia a aba.
    let aba: Window | null = null;
    try {
      aba = window.open("about:blank", "_blank");
      if (aba) {
        try {
          aba.document.write('<!doctype html><title>CRM</title><p style="font-family:sans-serif;padding:24px">Abrindo o lead no CRM…</p>');
          aba.document.close();
        } catch {
          /* aba sem acesso */
        }
      }
    } catch {
      aba = null;
    }
    const fecharAba = () => {
      try {
        aba?.close();
      } catch {
        /* ignora */
      }
    };
    void (async () => {
      try {
        const { status, ok, dados: d } = await chamar<RespAtender>(`${BASE}/atender`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ telefone: at.telefone, rgm: at.rgm }),
        });
        if (token.current !== meu) return fecharAba();
        if (status === 409 && d.claimed_by) {
          aplicarClaim(at.telefone, d.claimed_by);
          fecharAba();
          const url = d.crm_url || urlPreview;
          setModal((m) => m && { ...m, atribuindo: false, ocultarConfirmar: true, linkCrm: url, erro: d.error || `Este atendimento já foi puxado por ${d.claimed_by?.display_name || d.claimed_by?.username || "outro operador"}` });
          return;
        }
        if (!ok || d.error) throw new Error(d.error || `HTTP ${status}`);
        if (d.claimed_by) aplicarClaim(at.telefone, d.claimed_by);
        const url = d.crm_url || d.lead?.crm_url || urlPreview;
        if (!url) throw new Error("CRM não devolveu a URL do lead.");
        if (aba) {
          try {
            aba.location.replace(url);
            aba.focus();
            fecharAtender();
            return;
          } catch {
            /* sem acesso à aba: cai no link */
          }
        }
        setModal((m) => m && { ...m, atribuindo: false, ocultarConfirmar: true, linkCrm: url, erro: aba ? "Lead atribuído. Clique abaixo para abrir o CRM." : "Lead atribuído. O navegador bloqueou a nova aba — clique abaixo para abrir o CRM." });
      } catch (e) {
        fecharAba();
        if (token.current !== meu) return;
        setModal((m) => m && { ...m, atribuindo: false, erro: mensagemDe(e) });
      }
    })();
  }

  useEffect(() => {
    if (!modal) return;
    const fn = (e: KeyboardEvent) => {
      if (e.key === "Escape") fecharAtender();
    };
    document.addEventListener("keydown", fn);
    return () => document.removeEventListener("keydown", fn);
  }, [modal !== null]); // eslint-disable-line react-hooks/exhaustive-deps

  const d = resumo.data;
  const pendentes = useMemo(() => contatos.filter((c) => c.ligacao_feita !== "atendido" || marcados.has(c.telefone)), [contatos, marcados]);
  const linhas = useMemo(() => {
    const q = busca.replace(/\D/g, "").toLowerCase();
    const qRaw = busca.toLowerCase();
    const rank = (c: Contato) => (!c.puxado_por ? 2 : ehMeu(c.puxado_por, eu) ? 0 : 1);
    return pendentes
      .filter((c) => {
        if (atrib === "sem") return !c.puxado_por;
        if (atrib === "meus") return !!c.puxado_por && ehMeu(c.puxado_por, eu);
        return true;
      })
      .filter((c) => {
        if (!q && !qRaw) return true;
        const tel = (c.telefone || "").toLowerCase();
        return tel.includes(qRaw) || (!!q && tel.replace(/\D/g, "").includes(q)) || String(c.rgm ?? "").includes(qRaw);
      })
      .sort((a, b) => rank(a) - rank(b) || String(b.data || "").localeCompare(String(a.data || "")));
  }, [pendentes, busca, atrib, eu]);

  const atend = contatos.filter((c) => c.ligacao_feita === "atendido").length;
  const naoAtend = contatos.filter((c) => c.ligacao_feita === "não atendido").length;
  const pct = (n: number) => (d && d.total ? `(${((100 * n) / d.total).toFixed(1)}%)` : "");

  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
          Resumo da tabela <span className="font-mono">academico_interacoes</span> — quem interagiu e quem ainda não interagiu.
        </p>
        <div className="flex flex-wrap items-end gap-2">
          <label className="flex flex-col gap-1">
            <span className="rotulo">De</span>
            <input type="date" className="controle" value={de} onChange={(e) => setDe(e.target.value)} />
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">Até</span>
            <input type="date" className="controle" value={ate} onChange={(e) => setAte(e.target.value)} />
          </label>
          <button type="button" className="controle" onClick={() => carregar({ de, ate })} disabled={resumo.isFetching}>Filtrar</button>
          <button type="button" className="controle" aria-label="Limpar filtro de data" onClick={() => { setDe(""); setAte(""); carregar({ de: "", ate: "" }); }} disabled={resumo.isFetching}>Limpar</button>
          <button type="button" className="controle controle-primario" onClick={() => carregar({ de, ate })} disabled={resumo.isFetching}>Atualizar</button>
        </div>
      </div>

      {resumo.error && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>Erro ao carregar: {mensagemDe(resumo.error)}</p>}
      {erroLigacao && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{erroLigacao}</p>}

      <div className="grid gap-3" style={{ gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))" }}>
        <Stat rotulo="Total de registros" valor={d ? fmt(d.total) : "—"} />
        <Stat rotulo="Interagiram" valor={d ? fmt(d.interagiram) : "—"} pct={pct(d?.interagiram ?? 0)} cor="var(--positivo)" />
        <Stat rotulo="Não interagiram" valor={d ? fmt(d.nao_interagiram) : "—"} pct={pct(d?.nao_interagiram ?? 0)} cor="var(--negativo)" />
        <Stat rotulo="Atendidos" valor={d ? fmt(atend) : "—"} cor="var(--positivo)" />
        <Stat rotulo="Não atendidos" valor={d ? fmt(naoAtend) : "—"} cor="var(--negativo)" />
        <Stat rotulo="Falta ligar" valor={d ? fmt(contatos.length - atend) : "—"} cor="var(--aviso)" />
      </div>

      <section className="cartao p-5">
        <h3 className="text-sm font-bold mb-3 flex flex-wrap items-center gap-2">
          Telefones de quem não interagiu
          {d && (
            <span className="text-xs font-semibold" style={{ color: "var(--text-muted)" }}>
              ({linhas.length}{linhas.length !== pendentes.length ? ` de ${pendentes.length}` : ""} telefones)
            </span>
          )}
          <span className="text-[11px] font-medium" style={{ color: "var(--text-muted)" }}>(atendidos saem da lista ao atualizar · puxado por aparece na hora)</span>
        </h3>
        <div className="flex flex-wrap gap-2 mb-3">
          <input className="controle" aria-label="Filtrar por telefone ou RGM" placeholder="Filtrar por telefone ou RGM..." value={busca} onChange={(e) => setBusca(e.target.value)} />
          <select className="controle" aria-label="Filtrar por atribuição" value={atrib} onChange={(e) => setAtrib(e.target.value)}>
            <option value="todos">Todos</option>
            <option value="sem">Sem atribuição</option>
            <option value="meus">Atribuídos a mim</option>
          </select>
        </div>
        {resumo.isFetching ? (
          <p className="text-center py-6 text-sm" style={{ color: "var(--text-secondary)" }}>Carregando dados...</p>
        ) : resumo.error ? (
          <p className="text-center py-6 text-sm" style={{ color: "var(--text-muted)" }}>Falha ao carregar os dados.</p>
        ) : !linhas.length ? (
          <p className="text-center py-6 text-sm" style={{ color: "var(--text-muted)" }}>Nenhum telefone encontrado.</p>
        ) : (
          <div className="overflow-auto" style={{ maxHeight: 520 }}>
            <table className="tabela-cartao w-full">
              <thead>
                <tr>
                  <th scope="col" className="px-3 py-2 text-left">Telefone</th>
                  <th scope="col" className="px-3 py-2 text-left">RGM</th>
                  <th scope="col" className="px-3 py-2 text-left">Data</th>
                  <th scope="col" className="px-3 py-2 text-left">Puxado por</th>
                  <th scope="col" className="px-3 py-2 text-right">Ligação</th>
                </tr>
              </thead>
              <tbody>
                {linhas.map((c) => {
                  const claim = c.puxado_por;
                  const deOutro = !!claim && !ehMeu(claim, eu);
                  const ocupado = ocupados.has(c.telefone);
                  const nomeClaim = claim ? (ehMeu(claim, eu) ? "Você" : claim.display_name || claim.username || "operador") : "";
                  return (
                    <tr key={c.telefone}>
                      <td className="px-3 py-2">
                        <button
                          type="button"
                          className="font-mono text-sm font-semibold"
                          style={{ color: deOutro ? "var(--text-muted)" : "var(--primary)" }}
                          title={deOutro ? `Já puxado por ${nomeClaim}` : "Abrir lead no CRM e atribuir a você"}
                          onClick={() => void abrirAtender(c)}
                        >
                          {c.telefone}
                        </button>
                      </td>
                      <td className="px-3 py-2 font-mono text-sm">{c.rgm ?? "—"}</td>
                      <td className="px-3 py-2 text-sm">{fmtData(c.data)}</td>
                      <td className="px-3 py-2 text-sm">
                        {claim ? <span title={fmtData(claim.claimed_at)} className="font-semibold" style={{ color: "var(--primary)" }}>{nomeClaim}</span> : <span style={{ color: "var(--text-muted)" }}>—</span>}
                      </td>
                      <td className="px-3 py-2">
                        <div className="flex flex-wrap items-center justify-end gap-1.5">
                          {c.ligacao_feita === "atendido" && <span className="text-xs font-bold" style={{ color: "var(--positivo)" }}>Atendido</span>}
                          {c.ligacao_feita === "não atendido" && <span className="text-xs font-bold" style={{ color: "var(--negativo)" }}>Não atendido</span>}
                          <button type="button" className="controle" disabled={ocupado} title="A pessoa atendeu a ligação" aria-label={`Atendeu: ${c.telefone}`} onClick={() => void marcar(c.telefone, "atendido")}>Atendeu</button>
                          <button type="button" className="controle" disabled={ocupado} title="A pessoa não atendeu a ligação" aria-label={`Não atendeu: ${c.telefone}`} onClick={() => void marcar(c.telefone, "não atendido")}>Não atendeu</button>
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>
      {modal && <ModalAtender at={modal} aoFechar={fecharAtender} aoConfirmar={confirmarAtender} />}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
