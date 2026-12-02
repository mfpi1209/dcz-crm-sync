import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";

/**
 * Leads · Promotores (página `leads_promotores`). Como na tela antiga
 * (templates/partials/_leads_promotores.html + static/js/leads_promotores.js), o navegador
 * chama direto o webhook do n8n (`POST`, corpo `{start_date, end_date}`); não passa pelo Flask.
 * Consulta ao abrir (do dia 1 do mês até hoje, hora de Brasília) e a cada "Buscar".
 * O filtro de promotor é local (sem nova chamada).
 */

export const URL_WEBHOOK = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/count_promotores";

interface Linha {
  consultor?: string;
  promotor?: string;
  total_leads?: number | string;
  recadastro_sim?: number | string;
  recadastro_nao?: number | string;
}
interface Periodo {
  inicio: string;
  fim: string;
}

const nomeDe = (l: Linha) => l.consultor || l.promotor || "Sem promotor";
const num = (v: unknown) => Number(v || 0);
const fmt = (n: number) => n.toLocaleString("pt-BR");

/** Data de hoje em Brasília (AAAA-MM-DD). */
function hojeBrasil(): string {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "America/Sao_Paulo", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date());
}

function dataBR(iso: string): string {
  const [a, m, d] = iso.split("-");
  return `${d}/${m}/${a}`;
}

/** Aceita as formas de resposta que o n8n costuma devolver. */
export function normalizar(r: unknown): Linha[] {
  if (Array.isArray(r)) {
    if (r.length > 0 && r[0] && typeof r[0] === "object" && "json" in r[0]) return r.map((i) => (i as { json: Linha }).json);
    return r as Linha[];
  }
  const o = r as { data?: unknown; result?: unknown; rows?: unknown } | null;
  for (const k of [o?.data, o?.result, o?.rows]) if (Array.isArray(k)) return k as Linha[];
  return [];
}

async function consultar(p: Periodo): Promise<Linha[]> {
  const resp = await fetch(URL_WEBHOOK, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ start_date: p.inicio, end_date: p.fim }),
  });
  const texto = await resp.text();
  if (!resp.ok) throw new Error(`Erro HTTP ${resp.status}\n\nResposta:\n${texto}`);
  let dados: unknown;
  try {
    dados = JSON.parse(texto);
  } catch {
    throw new Error(`O webhook respondeu, mas não retornou JSON válido.\n\nResposta recebida:\n${texto}`);
  }
  return normalizar(dados);
}

const BADGE: Record<string, string> = {
  idle: "bg-slate-500/15 text-slate-700 dark:text-slate-300",
  loading: "bg-amber-500/15 text-amber-700 dark:text-amber-300",
  ok: "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300",
  err: "bg-red-500/15 text-red-700 dark:text-red-300",
};

export function LeadsPromotores() {
  const [inicio, setInicio] = useState(() => `${hojeBrasil().slice(0, 7)}-01`);
  const [fim, setFim] = useState(hojeBrasil);
  const [enviado, setEnviado] = useState<Periodo>(() => ({ inicio: `${hojeBrasil().slice(0, 7)}-01`, fim: hojeBrasil() }));
  const [aviso, setAviso] = useState<{ texto: string; badge: string } | null>(null);
  const [filtro, setFiltro] = useState("");

  const q = useQuery({ queryKey: ["leads-promotores", enviado.inicio, enviado.fim], queryFn: () => consultar(enviado) });
  const dados = useMemo(() => (q.data ?? []).filter((l) => l && typeof l === "object"), [q.data]);
  const nomes = useMemo(() => [...new Set(dados.map(nomeDe))].sort(), [dados]);
  const filtroAtivo = nomes.includes(filtro) ? filtro : "";
  const vistos = filtroAtivo ? dados.filter((l) => nomeDe(l) === filtroAtivo) : dados;
  const soma = (k: keyof Linha) => vistos.reduce((a, l) => a + num(l[k]), 0);

  function buscar() {
    if (!inicio || !fim) {
      setAviso({ texto: "Selecione a data inicial e a data final.", badge: "Parâmetros incompletos" });
      return;
    }
    if (inicio > fim) {
      setAviso({ texto: "A data inicial não pode ser maior que a data final.", badge: "Período inválido" });
      return;
    }
    setAviso(null);
    if (inicio === enviado.inicio && fim === enviado.fim) void q.refetch();
    else setEnviado({ inicio, fim });
  }

  const carregando = q.isFetching;
  let badge = { texto: "Aguardando", tipo: "idle" };
  if (aviso) badge = { texto: aviso.badge, tipo: "err" };
  else if (carregando) badge = { texto: "Consultando...", tipo: "loading" };
  else if (q.isError) badge = { texto: "Erro", tipo: "err" };
  else if (q.data) badge = q.data.length ? { texto: "OK", tipo: "ok" } : { texto: "Sem dados", tipo: "idle" };

  const periodo = `${dataBR(enviado.inicio)} a ${dataBR(enviado.fim)}`;
  let sub = "Selecione um período e clique em Buscar.";
  if (!aviso && !carregando && q.isError) sub = "Falha na consulta. Verifique o período e tente novamente.";
  else if (!aviso && !carregando && q.data) sub = q.data.length ? `Período: ${periodo} · ${q.data.length} promotor(es).` : `Período: ${periodo} · Nenhum registro encontrado.`;

  const mensagem = aviso ? { texto: aviso.texto, cor: "var(--aviso)" } : !carregando && q.isError ? { texto: (q.error as Error).message || "Falha ao consultar o webhook.", cor: "var(--negativo)" } : null;

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="cartao p-5">
        <p className="text-sm mb-4" style={{ color: "var(--text-secondary)" }}>
          Consulta de leads por promotor, separados por recadastro.
        </p>
        <div className="flex flex-wrap gap-3 items-end">
          <label className="text-[10px] uppercase font-bold flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            Data inicial
            <input type="date" className="controle" value={inicio} onChange={(e) => setInicio(e.target.value)} />
          </label>
          <label className="text-[10px] uppercase font-bold flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            Data final
            <input type="date" className="controle" value={fim} onChange={(e) => setFim(e.target.value)} />
          </label>
          <button type="button" className="controle controle-primario" disabled={carregando} onClick={buscar}>
            {carregando ? "Consultando..." : "Buscar"}
          </button>
          <div className="ml-auto flex flex-col gap-1">
            <span className="text-[10px] uppercase font-bold" style={{ color: "var(--text-muted)" }}>
              Status
            </span>
            <span data-badge className={`text-[10px] px-2.5 py-1 rounded-full font-bold ${BADGE[badge.tipo]}`}>
              {badge.texto}
            </span>
          </div>
        </div>
        {mensagem && (
          <p role="alert" className="mt-4 text-sm whitespace-pre-wrap" style={{ color: mensagem.cor }}>
            {mensagem.texto}
          </p>
        )}
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        {[
          ["Total de Leads", "total_leads", "total"],
          ["Recadastro Sim", "recadastro_sim", "positivo"],
          ["Recadastro Não", "recadastro_nao", "negativo"],
        ].map(([rotulo, chave, cor]) => (
          <div key={chave} className="cartao p-4">
            <p className="text-[10px] uppercase font-bold tracking-wider" style={{ color: "var(--text-muted)" }}>
              {rotulo}
            </p>
            <p className="text-3xl font-extrabold mt-1" data-total={chave} style={{ color: cor === "total" ? undefined : `var(--${cor})` }}>
              {carregando ? "0" : fmt(soma(chave as keyof Linha))}
            </p>
          </div>
        ))}
      </div>

      <div className="cartao p-5">
        <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
          <div>
            <h3 className="text-sm font-bold">Resultado por promotor</h3>
            <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
              {sub}
            </p>
          </div>
          <label className="flex items-center gap-2 text-[10px] uppercase font-bold" style={{ color: "var(--text-muted)" }}>
            Filtrar:
            <select className="controle" value={filtroAtivo} onChange={(e) => setFiltro(e.target.value)}>
              <option value="">Todos os promotores</option>
              {nomes.map((n) => (
                <option key={n} value={n}>
                  {n}
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-sm text-left">
            <thead>
              <tr className="text-[10px] uppercase tracking-wider border-b" style={{ color: "var(--text-muted)", borderColor: "var(--border)" }}>
                <th className="py-2 px-3">Promotor</th>
                <th className="py-2 px-3">Total Leads</th>
                <th className="py-2 px-3">Recadastro Sim</th>
                <th className="py-2 px-3">Recadastro Não</th>
              </tr>
            </thead>
            <tbody>
              {!carregando &&
                vistos.map((l, i) => (
                  <tr key={i} className="border-b" style={{ borderColor: "var(--border)" }}>
                    <td className="py-2 px-3">{nomeDe(l)}</td>
                    <td className="py-2 px-3 tabular-nums font-semibold">{fmt(num(l.total_leads))}</td>
                    <td className="py-2 px-3 tabular-nums font-semibold" style={{ color: "var(--positivo)" }}>
                      {fmt(num(l.recadastro_sim))}
                    </td>
                    <td className="py-2 px-3 tabular-nums font-semibold" style={{ color: "var(--negativo)" }}>
                      {fmt(num(l.recadastro_nao))}
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
          {!carregando && vistos.length === 0 && (
            <p className="py-8 text-center text-sm" style={{ color: "var(--text-muted)" }}>
              Nenhum dado encontrado para o período selecionado.
            </p>
          )}
        </div>
      </div>
    </div>
  );
}
