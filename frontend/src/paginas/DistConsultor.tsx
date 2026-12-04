import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import { hojeIso, somarDias } from "../datas";
import type { Aviso } from "../fixadas";
import {
  type CartaoConsultor,
  type EstadoMatConsultor,
  type Fechada,
  type Linha,
  type MatOrigem,
  type TotalKommo,
  calcularTopo,
  cartoesConsultor,
  consultorKey,
  consultorMatches,
  fechadasDoConsultor,
  filtrar,
  flattenAll,
  fmtNumero,
  leadsPorConsultor,
  leadsPorDiaOrigem,
  leadsPorOrigem,
  mapRows,
  resumir,
  tabelaOrigem,
  tomTaxa,
} from "./dist-consultor/calculo";
import { GraficoConsultores, GraficoDiaOrigem, GraficoOrigens } from "./dist-consultor/Graficos";
import { type FiltroSemOrigem, ModalDetalhe, ModalSemOrigem, ModalTotalKommo } from "./dist-consultor/Modais";

/**
 * Distribuição por consultor (página `dist_consultor`). Mesma lógica da tela antiga
 * (templates/partials/_dist_consultor.html + static/js/dist_consultor.js). Chamadas:
 *
 * - `GET /api/dist-consultor/me` uma vez ao abrir. Admin vê tudo e escolhe o consultor; os demais só veem o
 *   próprio (a tela trava o filtro no nome e o servidor ignora o `consultor` do pedido). Se falhar, vale "não admin
 *   sem nome" (como na antiga, sem filtro no que vem do n8n).
 * - "Atualizar" (e ao abrir, depois do /me): POST direto no webhook do n8n `{start_date, end_date}` (se não vier
 *   2xx, o mesmo endereço por GET) e, só se o webhook respondeu, em paralelo `fechadas-periodo`,
 *   `matriculas-por-origem` e `total-kommo` do período.
 * - Escolher um consultor no filtro: `matriculas-por-origem` daquele consultor (uma vez por consulta).
 * - Só por clique: cartão do consultor (`detalhe-consultor`), "Ver lista" (`sem-origem`), "Atualizar lead"
 *   (`POST /api/comercial-rgm/kommo-sync-lead`, só admin; depois recarrega tudo como o "Atualizar").
 * - Sem atualização automática (a antiga também não tinha).
 */
export const DIST_WEBHOOK_URL = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/distribuicaoporconsultor-origens";
const ACEITA = "application/json, text/plain, */*";
const TEMPO_CONSULTOR_MS = 20000;

const PRESETS = [
  { id: "7d", rotulo: "Últ. 7 dias" },
  { id: "yesterday", rotulo: "Ontem" },
  { id: "30d", rotulo: "Últ. 30 dias" },
  { id: "thismonth", rotulo: "Este mês" },
  { id: "lastmonth", rotulo: "Mês passado" },
] as const;

const iso = (d: Date) => hojeIso(d);

function faixaDoPreset(id: string): { ini: string; fim: string } | null {
  const n = new Date();
  const hoje = iso(n);
  switch (id) {
    case "yesterday": {
      const y = somarDias(hoje, -1);
      return { ini: y, fim: y };
    }
    case "7d":
      return { ini: somarDias(hoje, -6), fim: hoje };
    case "30d":
      return { ini: somarDias(hoje, -29), fim: hoje };
    case "thismonth":
      return { ini: iso(new Date(n.getFullYear(), n.getMonth(), 1)), fim: hoje };
    case "lastmonth":
      return { ini: iso(new Date(n.getFullYear(), n.getMonth() - 1, 1)), fim: iso(new Date(n.getFullYear(), n.getMonth(), 0)) };
    default:
      return null;
  }
}

interface Eu {
  is_admin: boolean;
  consultor_nome: string | null;
}

interface Dados {
  rows: Linha[];
  totalKommo: TotalKommo | null;
  fechadas: Record<string, Fechada>;
  matOrigem: MatOrigem[];
}

type Modal = { tipo: "detalhe"; nome: string; ini: string; fim: string } | { tipo: "sem"; filtro: FiltroSemOrigem; ini: string; fim: string; consultor: string } | { tipo: "total" } | null;

const VAZIO: Dados = { rows: [], totalKommo: null, fechadas: {}, matOrigem: [] };
const mudo = { color: "var(--text-muted)" } as const;

function Medida({ rotulo, valor, id, extra }: { rotulo: string; valor: string; id: string; extra?: ReactNode }) {
  return (
    <>
      <p className="rotulo">{rotulo}</p>
      <p className="text-3xl font-bold tabular-nums" data-teste={id}>{valor}</p>
      {extra}
    </>
  );
}

function Pilula({ tom, children }: { tom: "ok" | "info" | "warn" | "neutral"; children: ReactNode }) {
  if (tom === "info") {
    return (
      <span className="selo" style={{ color: "var(--primary)", background: "color-mix(in srgb, var(--primary) 12%, transparent)" }}>
        {children}
      </span>
    );
  }
  return (
    <span className="selo" data-tom={tom}>
      {children}
    </span>
  );
}

export function DistConsultor() {
  // --- identidade ---
  const meQ = useQuery<Eu>({
    queryKey: ["dist-consultor", "me"],
    staleTime: Infinity,
    queryFn: async () => {
      try {
        const j = await api<{ ok?: boolean; is_admin?: boolean; consultor_nome?: string | null }>("/api/dist-consultor/me");
        if (j?.ok) return { is_admin: !!j.is_admin, consultor_nome: (j.consultor_nome || "").trim() || null };
      } catch {
        /* cai no padrão abaixo */
      }
      return { is_admin: false, consultor_nome: null };
    },
  });
  const eu = meQ.data ?? null;
  const admin = !!eu?.is_admin;
  const aclNome = eu && !eu.is_admin && eu.consultor_nome ? eu.consultor_nome : null;

  // --- período e filtros ---
  const [ini, setIni] = useState(() => somarDias(hojeIso(), -6));
  const [fim, setFim] = useState(() => hojeIso());
  const [preset, setPreset] = useState<string>("7d");
  const [filtroC, setFiltroC] = useState("");
  const [filtroO, setFiltroO] = useState("");

  // --- dados ---
  const [dados, setDados] = useState<Dados | null>(null);
  const [matConsultor, setMatConsultor] = useState<Record<string, EstadoMatConsultor>>({});
  const [carregando, setCarregando] = useState(false);
  const [alerta, setAlerta] = useState<{ tipo: "erro" | "aviso"; texto: string } | null>(null);
  const [bruto, setBruto] = useState<string | null>(null);
  const [ultima, setUltima] = useState("Aguardando carregamento");
  const [modal, setModal] = useState<Modal>(null);

  // --- "Atualizar lead" (só admin) ---
  const [painelLead, setPainelLead] = useState(false);
  const [leadId, setLeadId] = useState("");
  const [leadRgm, setLeadRgm] = useState("");
  const [msgLead, setMsgLead] = useState<{ tipo: "erro" | "info"; texto: string } | null>(null);
  const [escolha, setEscolha] = useState<number[]>([]);
  const [sincronizando, setSincronizando] = useState(false);
  const [aviso, setAviso] = useState<Aviso | null>(null);

  // Valores de agora para as funções assíncronas (a antiga lia os campos na hora).
  const vivo = useRef({ ini, fim, aclNome });
  vivo.current = { ini, fim, aclNome };
  const montada = useRef(true);
  const rodada = useRef(0);
  const geracao = useRef(0);
  const pedidos = useRef(new Set<string>());
  const dadosRef = useRef<Dados | null>(null);
  dadosRef.current = dados;
  const ctrls = useRef(new Set<AbortController>());
  const sincRef = useRef(false);

  useEffect(() => {
    montada.current = true;
    const abertos = ctrls.current;
    return () => {
      montada.current = false;
      abertos.forEach((c) => c.abort());
    };
  }, []);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 5000);
    return () => clearTimeout(t);
  }, [aviso]);

  // ── Atualizar ───────────────────────────────────────────────────────────

  async function consultar() {
    const minha = ++rodada.current;
    const atual = () => montada.current && minha === rodada.current;
    let de = vivo.current.ini.trim();
    let ate = vivo.current.fim.trim();
    if (!de || !ate) {
      const hoje = hojeIso();
      ate = ate || hoje;
      de = de || somarDias(hoje, -6);
    }
    setCarregando(true);
    setAlerta(null);
    setBruto(null);
    try {
      let r = await fetch(DIST_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: ACEITA },
        body: JSON.stringify({ start_date: de, end_date: ate }),
      });
      if (!r.ok) {
        r = await fetch(`${DIST_WEBHOOK_URL}?start_date=${encodeURIComponent(de)}&end_date=${encodeURIComponent(ate)}`, { method: "GET", headers: { Accept: ACEITA } });
      }
      if (!r.ok) throw new Error(`Falha ao consultar webhook: ${r.status} ${r.statusText}`);
      const texto = await r.text();
      let payload: unknown;
      try {
        payload = texto.trim() ? JSON.parse(texto) : []; // em branco = sem dados no período (o n8n não manda [])
      } catch {
        payload = texto;
      }
      const rows = mapRows(flattenAll(payload), vivo.current.aclNome);

      // Os três números do Python vêm em paralelo; um erro aqui só vai para o console.
      const qs = `start_date=${encodeURIComponent(de)}&end_date=${encodeURIComponent(ate)}`;
      let totalKommo: TotalKommo | null = null;
      const fechadas: Record<string, Fechada> = {};
      let matOrigem: MatOrigem[] = [];
      try {
        const [fr, mr, tr] = await Promise.all([
          fetch("/api/dist-consultor/fechadas-periodo?" + qs),
          fetch("/api/dist-consultor/matriculas-por-origem?" + qs),
          fetch("/api/dist-consultor/total-kommo?" + qs),
        ]);
        if (tr.ok) {
          const tj = await tr.json();
          if (tj.ok) totalKommo = tj as TotalKommo;
        }
        if (fr.ok) {
          const fj = await fr.json();
          if (fj.ok && Array.isArray(fj.data)) {
            for (const it of fj.data as { consultor: string; do_periodo?: number; fora_periodo?: number; total?: number }[]) {
              fechadas[it.consultor] = { do_periodo: it.do_periodo || 0, fora_periodo: it.fora_periodo || 0, total: it.total || 0 };
            }
          }
        }
        if (mr.ok) {
          const mj = await mr.json();
          if (mj.ok && Array.isArray(mj.data)) matOrigem = mj.data as MatOrigem[];
        }
      } catch (fe) {
        console.warn("Erro ao buscar fechadas/matriculas-por-origem:", fe);
      }
      if (!atual()) return;

      geracao.current++;
      pedidos.current = new Set();
      setMatConsultor({});
      setDados({ rows, totalKommo, fechadas, matOrigem });
      setUltima("Última atualização: " + new Date().toLocaleString("pt-BR"));
      if (rows.length === 0) {
        setAlerta({ tipo: "aviso", texto: "A webhook respondeu, mas o dashboard não encontrou linhas no formato esperado. Verifique o retorno bruto abaixo." });
        setBruto(texto.slice(0, 3000));
      }
      const cons = [...new Set(rows.filter((x) => !x.semConsultor).map((x) => x.consultor))].sort();
      const orig = [...new Set(rows.map((x) => x.origem))].sort();
      setFiltroC((v) => (cons.includes(v) ? v : ""));
      setFiltroO((v) => (orig.includes(v) ? v : ""));
    } catch (err) {
      if (!atual()) return;
      setAlerta({ tipo: "erro", texto: (err as Error)?.message || "Erro ao carregar os dados." });
      // Como na antiga: o que veio do Python antes continua; só as linhas do n8n zeram.
      setDados((d) => ({ ...(d ?? VAZIO), rows: [] }));
      setFiltroC("");
      setFiltroO("");
    } finally {
      if (atual()) setCarregando(false);
    }
  }

  // Abre: espera o /me (com ou sem sucesso) e consulta uma vez.
  const jaAbriu = useRef(false);
  useEffect(() => {
    if (!meQ.isSuccess || jaAbriu.current) return;
    jaAbriu.current = true;
    void consultar();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [meQ.isSuccess]);

  // ── valores derivados ───────────────────────────────────────────────────

  const rows = dados?.rows ?? [];
  const consultores = useMemo(() => [...new Set(rows.filter((r) => !r.semConsultor).map((r) => r.consultor))].sort(), [rows]);
  const origens = useMemo(() => [...new Set(rows.map((r) => r.origem))].sort(), [rows]);
  const nomeTravado = aclNome ? consultores.find((c) => consultorMatches(c, aclNome)) || aclNome : null;
  const cf = nomeTravado ?? filtroC;
  const of = filtroO;

  const todas = useMemo(() => filtrar(rows, cf, of, false), [rows, cf, of]);
  const doGrafico = useMemo(() => filtrar(rows, cf, of, true), [rows, cf, of]);
  const resumo = useMemo(() => resumir(todas, doGrafico), [todas, doGrafico]);
  const topo = calcularTopo({ todas, doGrafico, cf, of, totalKommo: dados?.totalKommo ?? null, fechadas: dados?.fechadas ?? {}, matOrigem: dados?.matOrigem ?? [], ini, fim });

  const porConsultor = useMemo(() => leadsPorConsultor(doGrafico), [doGrafico]);
  const porOrigem = useMemo(() => leadsPorOrigem(doGrafico), [doGrafico]);
  const porDia = useMemo(() => leadsPorDiaOrigem(doGrafico, porOrigem), [doGrafico, porOrigem]);
  const rotConsultores = useMemo(() => porConsultor.map((d) => d.consultor), [porConsultor]);
  const valConsultores = useMemo(() => porConsultor.map((d) => d.total), [porConsultor]);
  const rotOrigens = useMemo(() => porOrigem.map((d) => d.origem), [porOrigem]);
  const valOrigens = useMemo(() => porOrigem.map((d) => d.total), [porOrigem]);

  const tabela = tabelaOrigem({
    filtradas: todas,
    cf,
    of,
    matOrigem: dados?.matOrigem ?? [],
    matConsultor: cf ? matConsultor[consultorKey(cf)] : undefined,
  });
  const cartoes: CartaoConsultor[] = dados ? cartoesConsultor({ rows, cf, of, fechadas: dados.fechadas }) : [];

  // ── matrículas por origem do consultor escolhido ────────────────────────

  async function buscarMatConsultor(nome: string, chave: string) {
    const minhaGeracao = geracao.current;
    setMatConsultor((m) => ({ ...m, [chave]: { estado: "carregando" } }));
    const { ini: de, fim: ate } = vivo.current;
    const qs = `start_date=${encodeURIComponent(de.trim())}&end_date=${encodeURIComponent(ate.trim())}&consultor=${encodeURIComponent(nome)}&_ts=${Date.now()}`;
    const ctrl = new AbortController();
    ctrls.current.add(ctrl);
    let estouro = false;
    const timer = setTimeout(() => {
      estouro = true;
      ctrl.abort();
    }, TEMPO_CONSULTOR_MS);
    let novo: EstadoMatConsultor;
    try {
      const r = await fetch("/api/dist-consultor/matriculas-por-origem?" + qs, { cache: "no-store", signal: ctrl.signal });
      if (!r.ok) throw new Error("HTTP " + r.status);
      const j = (await r.json()) as { ok?: boolean; data?: MatOrigem[]; error?: string };
      if (j.ok && Array.isArray(j.data)) {
        const fp = fechadasDoConsultor(dadosRef.current?.fechadas ?? {}, nome);
        const esperado = fp ? fp.total || 0 : null;
        const recebido = j.data.reduce((a, m) => a + (m.total || 0), 0);
        if (esperado !== null && recebido > esperado && !consultorMatches(nome, "Kamily")) {
          console.warn("Ignorando matrículas por origem agregadas para consultor:", nome, recebido, esperado);
          novo = { estado: "erro", erro: "A resposta trouxe mais matrículas do que o total do consultor e foi ignorada." };
        } else novo = { estado: "ok", dados: j.data };
      } else throw new Error(j.error || "Resposta inválida");
    } catch (err) {
      console.warn("Erro ao buscar matrículas por origem do consultor:", err);
      novo = { estado: "erro", erro: estouro ? "Tempo esgotado ao buscar dados do consultor" : (err as Error).message || String(err) };
    } finally {
      clearTimeout(timer);
      ctrls.current.delete(ctrl);
    }
    if (!montada.current || minhaGeracao !== geracao.current) return;
    setMatConsultor((m) => ({ ...m, [chave]: novo }));
  }

  useEffect(() => {
    if (!dados || !cf) return;
    const chave = consultorKey(cf);
    if (pedidos.current.has(chave)) return;
    pedidos.current.add(chave);
    void buscarMatConsultor(cf, chave);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dados, cf]);

  // ── Atualizar lead (admin) ──────────────────────────────────────────────

  async function atualizarLead(forcado?: number) {
    if (sincRef.current) return;
    setEscolha([]);
    const corpo: { lead_id?: number; rgm?: string } = {};
    if (forcado == null) {
      const idVal = leadId.trim();
      const rgmVal = leadRgm.trim().replace(/\D/g, "");
      if (idVal) {
        const n = parseInt(idVal, 10);
        if (!Number.isFinite(n)) {
          setMsgLead({ tipo: "erro", texto: "ID do lead inválido." });
          return;
        }
        corpo.lead_id = n;
      } else if (rgmVal.length === 8) {
        corpo.rgm = rgmVal;
      } else {
        setMsgLead({ tipo: "erro", texto: "Informe o ID do lead ou um RGM com 8 dígitos." });
        return;
      }
    } else {
      corpo.lead_id = forcado;
      setLeadId(String(forcado));
      setLeadRgm("");
    }
    sincRef.current = true;
    setSincronizando(true);
    setMsgLead({ tipo: "info", texto: "Buscando lead no Kommo e atualizando a base..." });
    try {
      const resp = await fetch("/api/comercial-rgm/kommo-sync-lead", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(corpo),
      });
      const data = (await resp.json()) as { ok?: boolean; error?: string; lead_ids?: number[]; lead_id?: number | string; rgm?: string; pipeline?: string; status?: string };
      if (resp.status === 409 && data.lead_ids && data.lead_ids.length) {
        setMsgLead({ tipo: "erro", texto: data.error || "Vários leads encontrados. Escolha o ID correto:" });
        setEscolha(data.lead_ids.map(Number));
        return;
      }
      if (!data.ok) {
        setMsgLead({ tipo: "erro", texto: data.error || "Erro ao atualizar lead." });
        return;
      }
      setMsgLead(null);
      setAviso({
        tipo: "sucesso",
        texto: `OK — Lead #${data.lead_id} · RGM: ${data.rgm || "—"}${data.pipeline ? " · " + data.pipeline : ""}${data.status ? " · " + data.status : ""}. Recarregando dashboard...`,
      });
      await consultar();
    } catch (err) {
      setMsgLead({ tipo: "erro", texto: "Erro: " + ((err as Error).message || String(err)) });
    } finally {
      sincRef.current = false;
      if (montada.current) setSincronizando(false);
    }
  }

  function alternarPainel() {
    setPainelLead((v) => !v);
    setMsgLead(null);
    setEscolha([]);
  }

  function escolherPreset(id: string) {
    const f = faixaDoPreset(id);
    if (f) {
      setIni(f.ini);
      setFim(f.fim);
    }
    setPreset(id);
  }

  // ── tela ────────────────────────────────────────────────────────────────

  const zero = !dados;
  const t = topo;
  const leadsCartao = (
    <>
      <Medida rotulo="Total de leads" valor={zero ? "0" : t.leads} id="m-leads" />
    </>
  );

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Dados consumidos da webhook do n8n por período, consultor e origem.</p>
        <p className="text-xs" style={mudo} data-teste="ultima">{ultima}</p>
      </div>

      <section className="cartao p-4 flex flex-col gap-3" aria-label="Filtros">
        <div className="segmentado self-start flex-wrap h-auto" role="group" aria-label="Atalhos de período">
          {PRESETS.map((p) => (
            <button key={p.id} type="button" aria-pressed={preset === p.id} onClick={() => escolherPreset(p.id)}>
              {p.rotulo}
            </button>
          ))}
        </div>
        <div className="flex flex-wrap items-end gap-3">
          <label className="flex flex-col gap-1">
            <span className="rotulo">De</span>
            <input
              type="date"
              className="controle"
              value={ini}
              onChange={(e) => {
                setIni(e.target.value);
                setPreset("custom");
              }}
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">Até</span>
            <input
              type="date"
              className="controle"
              value={fim}
              onChange={(e) => {
                setFim(e.target.value);
                setPreset("custom");
              }}
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">Consultor</span>
            <select
              className="controle min-w-[180px]"
              value={cf}
              disabled={!!aclNome}
              title={aclNome ? "Você só pode visualizar seus próprios dados." : undefined}
              onChange={(e) => setFiltroC(e.target.value)}
            >
              {nomeTravado ? (
                <option value={nomeTravado}>{nomeTravado}</option>
              ) : (
                <>
                  <option value="">Todos</option>
                  {consultores.map((c) => (
                    <option key={c} value={c}>{c}</option>
                  ))}
                </>
              )}
            </select>
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">Origem</span>
            <select className="controle min-w-[180px]" value={of} onChange={(e) => setFiltroO(e.target.value)}>
              <option value="">Todas</option>
              {origens.map((o) => (
                <option key={o} value={o}>{o}</option>
              ))}
            </select>
          </label>
          <button type="button" className="controle controle-primario" disabled={carregando} onClick={() => void consultar()}>
            <span className="material-symbols-outlined" style={{ fontSize: 18 }} aria-hidden>refresh</span>
            {carregando ? "Carregando..." : "Atualizar"}
          </button>
          {admin && (
            <button type="button" className="controle" aria-expanded={painelLead} onClick={alternarPainel}>
              <span className="material-symbols-outlined" style={{ fontSize: 18 }} aria-hidden>search</span>
              Atualizar lead
            </button>
          )}
        </div>
      </section>

      {admin && painelLead && (
        <section className="cartao p-5 flex flex-col gap-3" aria-label="Atualizar lead na base Kommo">
          <div className="flex items-center justify-between gap-3">
            <h3 className="text-sm">Atualizar lead na base Kommo</h3>
            <button type="button" className="botao-texto" onClick={alternarPainel}>Fechar</button>
          </div>
          <p className="text-xs" style={mudo}>
            Busca um lead específico na API do Kommo, atualiza a base local e recarrega este dashboard. Informe o ID do lead ou o RGM.
          </p>
          <div className="flex flex-wrap items-end gap-3">
            <label className="flex flex-col gap-1">
              <span className="rotulo">ID do lead</span>
              <input type="text" inputMode="numeric" className="controle font-normal min-w-[150px]" placeholder="Ex: 21097655" value={leadId} onChange={(e) => setLeadId(e.target.value)} />
            </label>
            <span className="text-xs pb-2" style={mudo}>ou</span>
            <label className="flex flex-col gap-1">
              <span className="rotulo">RGM</span>
              <input type="text" className="controle font-normal min-w-[150px]" placeholder="Ex: 48825573" maxLength={12} value={leadRgm} onChange={(e) => setLeadRgm(e.target.value)} />
            </label>
            <button type="button" className="controle controle-primario" disabled={sincronizando} onClick={() => void atualizarLead()}>
              {sincronizando ? "Atualizando..." : "Buscar e atualizar"}
            </button>
          </div>
          {msgLead && (
            <div className="caixa-aviso" data-tom={msgLead.tipo === "erro" ? "bad" : undefined} role={msgLead.tipo === "erro" ? "alert" : "status"}>
              {msgLead.texto}
            </div>
          )}
          {escolha.length > 0 && (
            <div className="flex flex-wrap gap-2">
              {escolha.map((id) => (
                <button key={id} type="button" className="controle" disabled={sincronizando} onClick={() => void atualizarLead(id)}>
                  Lead #{id}
                </button>
              ))}
            </div>
          )}
        </section>
      )}

      {alerta && (
        <div className="caixa-aviso" data-tom={alerta.tipo === "erro" ? "bad" : "warn"} role={alerta.tipo === "erro" ? "alert" : "status"}>
          {alerta.texto}
        </div>
      )}
      {bruto !== null && (
        <section className="cartao p-5" aria-label="Prévia do retorno da webhook">
          <h3 className="text-sm mb-3">Prévia do retorno da webhook</h3>
          <pre className="text-xs whitespace-pre-wrap break-all" data-teste="bruto">{bruto}</pre>
        </section>
      )}

      <div className="grid grid-cols-2 lg:grid-cols-3 gap-4">
        {t.leadsClicavel && !zero ? (
          <button type="button" className="cartao p-5 text-left" title="Clique para ver detalhes (distribuídos × só Kommo)" onClick={() => setModal({ tipo: "total" })}>
            {leadsCartao}
          </button>
        ) : (
          <div className="cartao p-5">{leadsCartao}</div>
        )}
        <div className="cartao p-5"><Medida rotulo="Consultores" valor={zero ? "0" : t.consultores} id="m-consultores" /></div>
        <div className="cartao p-5"><Medida rotulo="Origens" valor={zero ? "0" : t.origens} id="m-origens" /></div>
        <div className="cartao p-5"><Medida rotulo="Média por dia" valor={zero ? "0" : t.media} id="m-media" /></div>
        <div className="cartao p-5">
          <Medida
            rotulo="Matrículas no período"
            valor={zero ? "0" : t.matriculas}
            id="m-matriculas"
            extra={
              t.doPeriodo !== null && t.foraPeriodo !== null ? (
                <p className="mt-2 flex flex-wrap gap-3 text-[11px] font-bold" data-teste="m-quebra">
                  <span style={{ color: "var(--positivo)" }}>{fmtNumero(t.doPeriodo)} no período</span>
                  <span style={{ color: "var(--aviso)" }}>{fmtNumero(t.foraPeriodo)} lead antigo</span>
                </p>
              ) : undefined
            }
          />
        </div>
        <div className="cartao p-5"><Medida rotulo="Taxa de conversão" valor={zero ? "0%" : t.taxa} id="m-taxa" /></div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <section className="cartao p-5" aria-label="Leads por consultor">
          <h3 className="text-sm mb-3">Leads por consultor</h3>
          <div className="h-72">
            <GraficoConsultores rotulos={rotConsultores} valores={valConsultores} descricao="Leads por consultor" />
          </div>
        </section>
        <section className="cartao p-5" aria-label="Distribuição por origem">
          <h3 className="text-sm mb-3">Distribuição por origem</h3>
          <div className="h-72">
            <GraficoOrigens rotulos={rotOrigens} valores={valOrigens} descricao="Distribuição dos leads por origem" />
          </div>
        </section>
      </div>

      {resumo.hasDias && (
        <section className="cartao p-5" aria-label="Leads por dia e origem">
          <h3 className="text-sm mb-3">Leads por dia e origem</h3>
          <div className="h-72">
            <GraficoDiaOrigem dias={porDia.dias} series={porDia.series} descricao="Leads por dia, empilhados por origem" />
          </div>
        </section>
      )}

      <section className="cartao p-5" aria-label="Leads por origem">
        <h3 className="text-sm mb-1">Leads por origem</h3>
        <p className="text-[11px] mb-4 leading-relaxed" style={mudo}>
          <strong>Leads da semana</strong> = webhook n8n no período · <strong>Matrículas semana</strong> = fechamentos de leads recebidos no período · <strong>Conversão</strong> = % de leads do período que viraram matrícula ·{" "}
          <strong>Lead antigo</strong> = matrículas de leads recebidos antes do período · <strong>Total</strong> = matrículas semana + lead antigo ·{" "}
          <span className="font-semibold" style={{ color: "var(--destaque)" }}>Sem origem preenchida</span> = lead no Kommo sem valor de origem no n8n nem no campo Origem (clique em Ver lista)
        </p>
        <div className="overflow-x-auto">
          <table className="tabela-cartao" aria-label="Tabela de leads por origem">
            <thead>
              <tr>
                <th className="text-left">Origem</th>
                <th className="text-right">Leads da semana</th>
                <th className="text-right">Matrículas semana</th>
                <th className="text-right">Conversão</th>
                <th className="text-right">Lead antigo</th>
                <th className="text-right">Total</th>
              </tr>
            </thead>
            <tbody>
              {tabela.tipo === "carregando" && (
                <tr><td colSpan={6} className="text-center py-6" style={mudo}>Carregando matrículas por origem (consultor)...</td></tr>
              )}
              {tabela.tipo === "erro" && (
                <tr><td colSpan={6} className="text-center py-6" role="alert" style={{ color: "var(--negativo)" }}>Erro ao carregar matrículas por origem: {tabela.msg}</td></tr>
              )}
              {tabela.tipo === "vazio" && (
                <tr><td colSpan={6} className="text-center py-6" style={mudo}>Sem dados</td></tr>
              )}
              {tabela.tipo === "linhas" &&
                tabela.linhas.map((d) => {
                  const semOrigem = d.origem === "Sem origem preenchida";
                  const semLead = d.origem === "Sem lead no Kommo";
                  const cor = semOrigem ? "var(--destaque)" : "var(--negativo)";
                  return (
                    <tr key={d.origem} style={semOrigem || semLead ? { background: "color-mix(in srgb, var(--destaque) 6%, transparent)" } : undefined}>
                      <td>
                        {semOrigem || semLead ? (
                          <div className="flex items-center gap-2 flex-wrap">
                            <span className="font-semibold" style={{ color: cor }}>{d.origem}</span>
                            <button
                              type="button"
                              className="text-[11px] font-semibold px-2 py-0.5 rounded-md"
                              style={{ border: `1px solid ${cor}`, color: cor }}
                              aria-label={`Ver lista: ${d.origem}`}
                              onClick={() => setModal({ tipo: "sem", filtro: semOrigem ? "sem_origem" : "sem_lead", ini, fim, consultor: cf.trim() })}
                            >
                              Ver lista
                            </button>
                          </div>
                        ) : (
                          <span className="font-semibold">{d.origem}</span>
                        )}
                      </td>
                      <td className="text-right tabular-nums">{fmtNumero(d.leads)}</td>
                      <td className="text-right tabular-nums font-bold" style={{ color: d.doPeriodo > 0 ? "var(--primary)" : "var(--text-muted)" }}>{fmtNumero(d.doPeriodo)}</td>
                      <td className="text-right">{d.taxa > 0 ? <Pilula tom={tomTaxa(d.taxa)}>{d.taxa.toFixed(2)}%</Pilula> : <span style={mudo}>—</span>}</td>
                      <td className="text-right tabular-nums font-bold" style={{ color: d.foraPeriodo > 0 ? "var(--aviso)" : "var(--text-muted)" }}>{fmtNumero(d.foraPeriodo)}</td>
                      <td className="text-right tabular-nums font-bold" style={d.vendas > 0 ? undefined : mudo}>{fmtNumero(d.vendas)}</td>
                    </tr>
                  );
                })}
            </tbody>
          </table>
        </div>
      </section>

      <section className="cartao p-5" aria-label="Matrículas no período por consultor">
        <h3 className="text-sm mb-1">Matrículas no período por consultor</h3>
        <p className="text-[11px] mb-4" style={mudo}>
          Fonte: Dashboard Comercial · <strong style={{ color: "var(--positivo)" }}>Desta semana</strong> = distribuídos/recebidos neste período ·{" "}
          <strong style={{ color: "var(--aviso)" }}>Lead antigo</strong> = recebidos antes do período ou sem vínculo no Kommo
        </p>
        {cartoes.length === 0 ? (
          <p className="text-sm" style={mudo}>Sem dados de matrículas no período.</p>
        ) : (
          <>
            {of && (
              <p className="caixa-aviso text-[11px] mb-3">
                Filtrado por origem <strong>{of}</strong> — valores baseados nas conversões do webhook.
              </p>
            )}
            <div className="grid gap-3" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(220px, 1fr))" }}>
              {cartoes.map((c) => {
                const pctDo = c.total > 0 ? ((c.doPeriodo / c.total) * 100).toFixed(0) : 0;
                const pctFora = c.total > 0 ? ((c.foraPeriodo / c.total) * 100).toFixed(0) : 0;
                return (
                  <button
                    key={c.nome}
                    type="button"
                    className="cartao-agente p-4 text-left"
                    aria-label={`Detalhe de ${c.nome}`}
                    onClick={() => setModal({ tipo: "detalhe", nome: c.nome, ini, fim })}
                  >
                    <span className="block text-[13px] font-bold mb-2">{c.nome}</span>
                    <span className="block text-3xl font-extrabold mb-2" data-teste="cartao-total">{c.total}</span>
                    <span className="flex h-1.5 rounded overflow-hidden mb-2" aria-hidden>
                      <span style={{ width: `${pctDo}%`, background: "var(--positivo)" }} />
                      <span style={{ width: `${pctFora}%`, background: "var(--aviso)" }} />
                    </span>
                    <span className="flex gap-3 text-[11px]">
                      {c.doPeriodo > 0 && <span className="font-semibold" style={{ color: "var(--positivo)" }}>{c.doPeriodo} desta semana</span>}
                      {c.foraPeriodo > 0 && <span className="font-semibold" style={{ color: "var(--aviso)" }}>{c.foraPeriodo} lead antigo</span>}
                    </span>
                  </button>
                );
              })}
            </div>
          </>
        )}
      </section>

      {modal?.tipo === "detalhe" && <ModalDetalhe nome={modal.nome} ini={modal.ini} fim={modal.fim} onFechar={() => setModal(null)} />}
      {modal?.tipo === "sem" && <ModalSemOrigem filtro={modal.filtro} ini={modal.ini} fim={modal.fim} consultor={modal.consultor} onFechar={() => setModal(null)} />}
      {modal?.tipo === "total" && dados?.totalKommo && <ModalTotalKommo total={dados.totalKommo} onFechar={() => setModal(null)} />}

      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
