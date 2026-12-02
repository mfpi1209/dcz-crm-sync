import { useEffect, useRef, useState } from "react";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * QR Codes (página `clicks`). Mesma consulta da tela antiga (templates/partials/_clicks.html +
 * static/js/clicks.js): o navegador faz um POST direto no webhook do n8n (Short.io), sem rota do Flask,
 * com `{"start_date": "YYYY-MM-DD", "end_date": "YYYY-MM-DD"}`. A resposta vira a tabela de cliques por
 * dia e campanha, filtrada no navegador. Só consulta; não grava nada. Sem atualização periódica.
 */
export const CLICKS_WEBHOOK_URL = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/clicks_shortio";

type Linha = Record<string, unknown>;
type Estado = "aguardando" | "consultando" | "ok" | "erro";

const MESES_ABR = ["JAN", "FEV", "MAR", "ABR", "MAI", "JUN", "JUL", "AGO", "SET", "OUT", "NOV", "DEZ"];
const pad = (n: number) => String(n).padStart(2, "0");
const iso = (a: number, m: number, d: number) => `${a}-${pad(m + 1)}-${pad(d)}`;
const hojeIso = () => {
  const h = new Date();
  return iso(h.getFullYear(), h.getMonth(), h.getDate());
};
const dataBR = (s: string) => {
  const [a, m, d] = s.split("-");
  return `${d}/${m}/${a}`;
};
const dataDoClique = (v: unknown) => {
  if (!v) return "-";
  const base = String(v).slice(0, 10);
  const [a, m, d] = base.split("-");
  return a && m && d ? `${d}/${m}/${a}` : String(v);
};
const numero = (v: unknown) => Number(v || 0).toLocaleString("pt-BR");
const texto = (v: unknown) => (v == null ? "" : String(v));
const campanhaDe = (r: Linha) => texto(r.campanha || r.campaign || "Sem campanha");
const cliquesDe = (r: Linha) => r.total_cliques ?? r.total ?? r.cliques;

function normalizar(d: unknown): Linha[] {
  if (Array.isArray(d)) return d as Linha[];
  if (d && typeof d === "object") {
    const o = d as Record<string, unknown>;
    for (const k of ["data", "result", "rows"]) if (Array.isArray(o[k])) return o[k] as Linha[];
  }
  return [];
}

const ROTULO_ESTADO: Record<Estado, string> = { aguardando: "Aguardando", consultando: "Consultando...", ok: "Concluído", erro: "Erro" };
const COR_ESTADO: Record<Estado, string> = { aguardando: "var(--text-muted)", consultando: "var(--aviso)", ok: "var(--positivo)", erro: "var(--negativo)" };

export function Clicks() {
  const [sel, setSel] = useState<{ ini: string | null; fim: string | null }>({ ini: null, fim: null });
  const [periodo, setPeriodo] = useState({ ini: "", fim: "" });
  const [aberto, setAberto] = useState(false);
  const [estado, setEstado] = useState<Estado>("aguardando");
  const [erro, setErro] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [linhas, setLinhas] = useState<Linha[] | null>(null);
  const [filtro, setFiltro] = useState("");
  const abortar = useRef<AbortController | null>(null);

  useEffect(() => () => abortar.current?.abort(), []);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  async function consultar() {
    if (!periodo.ini || !periodo.fim) {
      setErro("Selecione o período no calendário.");
      return;
    }
    if (periodo.ini > periodo.fim) {
      setErro("A data inicial não pode ser maior que a data final.");
      return;
    }
    abortar.current?.abort();
    const ctrl = new AbortController();
    abortar.current = ctrl;
    setErro(null);
    setEstado("consultando");
    setLinhas(null);
    setFiltro("");
    try {
      const r = await fetch(CLICKS_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ start_date: periodo.ini, end_date: periodo.fim }),
        signal: ctrl.signal,
      });
      const json = (r.headers.get("content-type") || "").includes("application/json");
      const d: unknown = json ? await r.json() : await r.text();
      if (!r.ok) throw new Error(typeof d === "string" ? d : JSON.stringify(d));
      setLinhas(typeof d === "string" ? [] : normalizar(d));
      setEstado("ok");
      setAviso({ tipo: "sucesso", texto: "Consulta enviada com sucesso." });
    } catch (e) {
      if (ctrl.signal.aborted) return;
      setErro(`Erro ao enviar para a webhook: ${e instanceof Error ? e.message : String(e)}`);
      setEstado("erro");
    }
  }

  const campanhas = linhas ? [...new Set(linhas.map(campanhaDe))].sort() : [];
  const visiveis = linhas ? (filtro ? linhas.filter((r) => campanhaDe(r) === filtro) : linhas) : [];
  const totalCliques = visiveis.reduce((s, r) => s + Number(cliquesDe(r) ?? 0), 0);
  const consultando = estado === "consultando";

  return (
    <div className="max-w-5xl flex flex-col gap-6">
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <section className="cartao p-6 lg:col-span-2">
          <p className="text-sm mb-6" style={{ color: "var(--text-secondary)" }}>Selecione o período e envie os parâmetros para a webhook do n8n.</p>
          <p className="rotulo mb-2">1. Período da consulta</p>
          <button type="button" className="controle w-full flex items-center gap-3 text-left" style={{ padding: "0.9rem 1.1rem" }} onClick={() => setAberto(true)}>
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--primary)" }}>calendar_month</span>
            <span className="flex flex-col">
              <span className="text-sm font-semibold">
                {periodo.ini && periodo.fim ? `${dataBR(periodo.ini)} → ${dataBR(periodo.fim)}` : periodo.ini ? `${dataBR(periodo.ini)} → ...` : "Selecione o período"}
              </span>
              <span className="text-[11px]" style={{ color: "var(--text-muted)" }}>Clique para abrir o calendário</span>
            </span>
          </button>
          <button type="button" className="controle controle-primario w-full mt-4 flex items-center justify-center gap-2" disabled={consultando} onClick={consultar}>
            <span className="material-symbols-outlined text-base" aria-hidden>{consultando ? "progress_activity" : "search"}</span>
            {consultando ? "CONSULTANDO..." : "CONSULTAR"}
          </button>
          {erro && (
            <p role="alert" className="text-sm mt-4" style={{ color: "var(--negativo)" }}>{erro}</p>
          )}
          <p className="text-xs text-center mt-4" style={{ color: "var(--text-muted)" }}>
            Payload: <strong>{'{"start_date": "YYYY-MM-DD", "end_date": "YYYY-MM-DD"}'}</strong>
          </p>
        </section>

        <section className="cartao p-6 self-start" aria-label="Resumo da consulta">
          <div className="flex items-center justify-between mb-4">
            <h3 className="text-base">Resumo da consulta</h3>
            <span className="text-[10px] font-bold px-2 py-0.5 rounded" style={{ color: COR_ESTADO[estado], border: `1px solid ${COR_ESTADO[estado]}` }}>{ROTULO_ESTADO[estado]}</span>
          </div>
          <Resumo rotulo="Total de registros" valor={numero(linhas ? visiveis.length : 0)} />
          <Resumo rotulo="Total de cliques" valor={numero(linhas ? totalCliques : 0)} cor="var(--primary)" />
          <Resumo rotulo="Campanhas únicas" valor={numero(linhas ? new Set(visiveis.map(campanhaDe)).size : 0)} cor="var(--positivo)" />
        </section>
      </div>

      {linhas && (
        <section className="cartao p-6" aria-label="Resultado da consulta">
          <div className="flex items-center justify-between flex-wrap gap-3 mb-4">
            <div>
              <h3 className="text-base">Resultado da consulta</h3>
              <p className="text-xs" style={{ color: "var(--text-muted)" }}>Resumo dos cliques por campanha no período selecionado</p>
            </div>
            <label className="flex items-center gap-2 text-xs">
              <span className="rotulo">Filtrar:</span>
              <select className="controle" value={filtro} onChange={(e) => setFiltro(e.target.value)} aria-label="Filtrar por campanha">
                <option value="">Todas as campanhas</option>
                {campanhas.map((c) => (
                  <option key={c} value={c}>{c}</option>
                ))}
              </select>
            </label>
          </div>
          <div className="overflow-x-auto">
            <table className="tabela-cartao" aria-label="Cliques por dia e campanha">
              <thead>
                <tr>
                  <th className="text-left">Dia</th>
                  <th className="text-left">Campanha</th>
                  <th className="text-left">Total de cliques</th>
                </tr>
              </thead>
              <tbody>
                {visiveis.map((r, i) => (
                  <tr key={i}>
                    <td>{dataDoClique(r.dia || r.date || r.created_at)}</td>
                    <td>{campanhaDe(r)}</td>
                    <td className="font-bold">{numero(cliquesDe(r))}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {!visiveis.length && (
            <p className="py-8 text-center text-sm" style={{ color: "var(--text-muted)" }}>Nenhum dado encontrado para o período selecionado.</p>
          )}
        </section>
      )}

      {aberto && (
        <Calendario
          sel={sel}
          aoCancelar={() => setAberto(false)}
          aoAplicar={(s, incluirHoje) => {
            const t = hojeIso();
            let ini = s.ini;
            let fim = s.fim;
            if (incluirHoje && !fim) fim = t;
            if (incluirHoje && !ini) ini = t;
            setSel(s);
            setPeriodo((p) => ({ ini: ini || p.ini, fim: fim || p.fim }));
            setAberto(false);
          }}
        />
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}

function Resumo({ rotulo, valor, cor }: { rotulo: string; valor: string; cor?: string }) {
  return (
    <div className="rounded-lg p-3 mb-2.5" style={{ background: "var(--surface-variant)" }}>
      <p className="rotulo">{rotulo}</p>
      <p className="text-lg font-bold tabular-nums" style={cor ? { color: cor } : undefined}>{valor}</p>
    </div>
  );
}

type Sel = { ini: string | null; fim: string | null };

function Calendario({ sel, aoCancelar, aoAplicar }: { sel: Sel; aoCancelar: () => void; aoAplicar: (s: Sel, incluirHoje: boolean) => void }) {
  const [rascunho, setRascunho] = useState<Sel>(sel);
  const [incluirHoje, setIncluirHoje] = useState(true);
  const hoje = new Date();
  const visao = (s: string | null) => {
    if (s) {
      const [a, m] = s.split("-");
      return { ano: parseInt(a, 10), mes: parseInt(m, 10) - 1 };
    }
    return { ano: hoje.getFullYear(), mes: hoje.getMonth() };
  };
  const [vIni, setVIni] = useState(() => visao(sel.ini));
  const [vFim, setVFim] = useState(() => visao(sel.fim));

  useEffect(() => {
    const tecla = (e: KeyboardEvent) => e.key === "Escape" && aoCancelar();
    window.addEventListener("keydown", tecla);
    return () => window.removeEventListener("keydown", tecla);
  }, [aoCancelar]);

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      style={{ background: "rgba(0,0,0,0.6)" }}
      onClick={(e) => e.target === e.currentTarget && aoCancelar()}
    >
      <div role="dialog" aria-modal="true" aria-label="Selecionar período" className="cartao p-6 w-full max-w-[600px]">
        <label className="flex items-center gap-2 text-sm mb-4">
          <input type="checkbox" checked={incluirHoje} onChange={(e) => setIncluirHoje(e.target.checked)} />
          Incluir hoje
        </label>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <Mes titulo="Data de início" visao={vIni} aoMudar={setVIni} marcado={rascunho.ini} aoEscolher={(d) => setRascunho((r) => ({ ...r, ini: d }))} />
          <Mes titulo="Data de término" visao={vFim} aoMudar={setVFim} marcado={rascunho.fim} aoEscolher={(d) => setRascunho((r) => ({ ...r, fim: d }))} />
        </div>
        <div className="flex justify-end gap-2 mt-4">
          <button type="button" className="controle" onClick={aoCancelar}>Cancelar</button>
          <button type="button" className="controle controle-primario" onClick={() => aoAplicar(rascunho, incluirHoje)}>Aplicar</button>
        </div>
      </div>
    </div>
  );
}

function Mes({
  titulo,
  visao,
  aoMudar,
  marcado,
  aoEscolher,
}: {
  titulo: string;
  visao: { ano: number; mes: number };
  aoMudar: (v: { ano: number; mes: number }) => void;
  marcado: string | null;
  aoEscolher: (d: string) => void;
}) {
  const hoje = hojeIso();
  const primeiro = new Date(visao.ano, visao.mes, 1).getDay();
  const dias = new Date(visao.ano, visao.mes + 1, 0).getDate();
  const navegar = (dir: number) => {
    let mes = visao.mes + dir;
    let ano = visao.ano;
    if (mes < 0) {
      mes = 11;
      ano--;
    }
    if (mes > 11) {
      mes = 0;
      ano++;
    }
    aoMudar({ ano, mes });
  };
  return (
    <div role="group" aria-label={titulo}>
      <p className="rotulo mb-2">{titulo}</p>
      <div className="flex items-center justify-between mb-2">
        <button type="button" className="botao-icone" aria-label={`${titulo}: mês anterior`} onClick={() => navegar(-1)}>
          <span className="material-symbols-outlined text-sm" aria-hidden>chevron_left</span>
        </button>
        <span className="text-xs font-bold">{`${MESES_ABR[visao.mes]}. DE ${visao.ano}`}</span>
        <button type="button" className="botao-icone" aria-label={`${titulo}: próximo mês`} onClick={() => navegar(1)}>
          <span className="material-symbols-outlined text-sm" aria-hidden>chevron_right</span>
        </button>
      </div>
      <div className="grid grid-cols-7 text-center text-[10px] font-bold mb-1" style={{ color: "var(--text-muted)" }} aria-hidden>
        {["D", "S", "T", "Q", "Q", "S", "S"].map((l, i) => (
          <span key={i}>{l}</span>
        ))}
      </div>
      <div className="grid grid-cols-7 text-center gap-0.5">
        {Array.from({ length: primeiro }, (_, i) => (
          <span key={`v${i}`} />
        ))}
        {Array.from({ length: dias }, (_, i) => {
          const d = i + 1;
          const s = iso(visao.ano, visao.mes, d);
          const escolhido = marcado === s;
          return (
            <button
              key={s}
              type="button"
              aria-label={dataBR(s)}
              aria-pressed={escolhido}
              className="py-1.5 rounded-md text-xs"
              style={
                escolhido
                  ? { background: "var(--primary)", color: "var(--texto-sobre-cor)", fontWeight: 700 }
                  : s === hoje
                    ? { background: "var(--primary-light)", color: "var(--primary)", fontWeight: 700 }
                    : { color: "var(--text-secondary)" }
              }
              onClick={() => aoEscolher(s)}
            >
              {d}
            </button>
          );
        })}
      </div>
    </div>
  );
}
