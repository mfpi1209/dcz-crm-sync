import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";

/**
 * Ativações Acadêmicas (página `ativacoes`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_ativacoes.html + static/js/ativacoes.js): lê
 * `GET /api/ativacoes/dados?data_inicio=&data_fim=` para o período e, em seguida, para o
 * período anterior (mesmo tamanho). Só leitura. Quem pode usar é decidido pelo servidor.
 */

interface Ativacao {
  dia: string;
  total: number;
}
interface Retorno {
  retorno: string;
  quantidade: number;
}
interface Dados {
  ativacoes: Ativacao[];
  retornos: Retorno[];
}
interface Resultado {
  atual: Dados;
  anterior: Dados;
}

const DIA_MS = 86400000;
const fmt = (n: number) => new Intl.NumberFormat("pt-BR").format(n);
const fmtData = (d: Date) => d.toISOString().substring(0, 10);

/** O n8n devolve o payload em formatos diferentes (objeto, lista, dentro de `json`). */
export function extrair(data: unknown): Dados {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const t = (v: any) => (v && (v.payload || (v.json && v.json.payload))) || null;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  let p: any = null;
  if (data && typeof data === "object" && !Array.isArray(data)) {
    p = t(data) || data;
  } else if (Array.isArray(data) && data.length) {
    p = t(data[0]) || data[0];
  }
  const ativacoes: Ativacao[] = Array.isArray(p?.ativacoes_por_dia)
    ? p.ativacoes_por_dia.map((a: { dia: unknown; total: unknown }) => ({ dia: String(a.dia), total: Number(a.total) || 0 }))
    : [];
  const retornos: Retorno[] = Array.isArray(p?.retornos_por_status)
    ? p.retornos_por_status.map((r: { retorno?: unknown; quantidade: unknown }) => ({
        retorno: String(r.retorno || ""),
        quantidade: Number(r.quantidade) || 0,
      }))
    : [];
  return { ativacoes, retornos };
}

async function buscar(ini: string, fim: string): Promise<Dados> {
  return extrair(await api<unknown>(`/api/ativacoes/dados?data_inicio=${ini}&data_fim=${fim}`));
}

export const totalAtivacoes = (d: Dados) => d.ativacoes.reduce((s, a) => s + a.total, 0);
export const totalRetornos = (d: Dados) =>
  d.retornos.filter((r) => r.retorno.toLowerCase() !== "sem resposta").reduce((s, r) => s + r.quantidade, 0);

export function pct(atual: number, anterior: number): number {
  if (anterior === 0) return atual > 0 ? 100 : 0;
  return Math.round(((atual - anterior) / anterior) * 100);
}

async function carregar(ini: string, fim: string): Promise<Resultado> {
  const atual = await buscar(ini, fim);
  const d0 = new Date(ini).getTime();
  const d1 = new Date(fim).getTime();
  const dias = Math.ceil(Math.abs(d1 - d0) / DIA_MS);
  const fimAnt = new Date(d0 - DIA_MS);
  const iniAnt = new Date(fimAnt.getTime() - (dias - 1) * DIA_MS);
  let anterior: Dados = { ativacoes: [], retornos: [] };
  try {
    anterior = await buscar(fmtData(iniAnt), fmtData(fimAnt));
  } catch {
    // como na antiga: falha no período anterior não derruba a tela
  }
  return { atual, anterior };
}

function Selo({ valor }: { valor: number }) {
  const cor = valor > 0 ? "var(--positivo)" : valor < 0 ? "var(--negativo)" : "var(--text-muted)";
  return (
    <span className="inline-flex text-xs font-semibold px-2 py-0.5 rounded-full border border-[var(--border)]" style={{ color: cor }}>
      {valor > 0 ? "+" : ""}
      {valor}%
    </span>
  );
}

function Kpi({ titulo, valor, anterior, nota, id }: { titulo: string; valor: number | null; anterior: number | null; nota?: string; id: string }) {
  const p = valor === null || anterior === null ? null : pct(valor, anterior);
  return (
    <section className="cartao p-5 flex flex-col gap-2" aria-label={titulo} data-testid={id}>
      <div className="flex items-center justify-between">
        <h2 className="text-sm">{titulo}</h2>
        <span aria-hidden="true" className="text-sm" style={{ color: p && p > 0 ? "var(--positivo)" : p && p < 0 ? "var(--negativo)" : "var(--text-muted)" }}>
          {p === null ? "" : p > 0 ? "▲" : p < 0 ? "▼" : "—"}
        </span>
      </div>
      <p className="text-3xl font-extrabold" style={{ color: "var(--primary)" }}>{valor === null ? "—" : fmt(valor)}</p>
      <p className="text-xs flex items-center gap-2" style={{ color: "var(--text-muted)" }}>
        Período anterior: <b style={{ color: "var(--text-primary)" }}>{anterior === null ? "—" : fmt(anterior)}</b>
        {p !== null && <Selo valor={p} />}
      </p>
      {nota && <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>{nota}</p>}
    </section>
  );
}

function Comparativo({ titulo, atual, anterior }: { titulo: string; atual: number | null; anterior: number | null }) {
  const p = atual === null || anterior === null ? null : pct(atual, anterior);
  return (
    <div className="rounded-xl border border-[var(--border)] p-5 text-center flex flex-col gap-3">
      <h3 className="text-xs uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>{titulo}</h3>
      <div className="flex items-center justify-center gap-8">
        <div>
          <p className="text-3xl font-bold" style={{ color: "var(--primary)" }}>{atual === null ? "—" : fmt(atual)}</p>
          <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>Atual</p>
        </div>
        <span aria-hidden="true" className="text-2xl" style={{ color: "var(--text-muted)" }}>→</span>
        <div>
          <p className="text-3xl font-bold" style={{ color: "var(--text-secondary)" }}>{anterior === null ? "—" : fmt(anterior)}</p>
          <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>Anterior</p>
        </div>
      </div>
      <div className="flex justify-center">{p === null ? "—" : <Selo valor={p} />}</div>
    </div>
  );
}

export function Ativacoes() {
  const hoje = new Date();
  const [ini, setIni] = useState(() => fmtData(hoje));
  const [fim, setFim] = useState(() => fmtData(new Date(hoje.getTime() + DIA_MS)));
  const [aplicado, setAplicado] = useState<{ ini: string; fim: string } | null>({ ini, fim });
  const [erroForm, setErroForm] = useState<string | null>(null);

  const q = useQuery({
    queryKey: ["ativacoes", aplicado?.ini, aplicado?.fim],
    queryFn: () => carregar(aplicado!.ini, aplicado!.fim),
    enabled: !!aplicado,
  });

  function atualizar() {
    if (!ini || !fim) {
      setErroForm("Selecione o período.");
      return;
    }
    setErroForm(null);
    if (aplicado && aplicado.ini === ini && aplicado.fim === fim) void q.refetch();
    else setAplicado({ ini, fim });
  }

  const r = q.data;
  const totA = r ? totalAtivacoes(r.atual) : null;
  const totAPrev = r ? totalAtivacoes(r.anterior) : null;
  const totR = r ? totalRetornos(r.atual) : null;
  const totRPrev = r ? totalRetornos(r.anterior) : null;
  const erro = erroForm ?? (q.isError ? `Erro ao buscar dados: ${q.error instanceof Error ? q.error.message : "falha"}` : null);

  return (
    <div className="flex flex-col gap-6 max-w-6xl">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>Ativações por dia e Retornos por status</p>
        <div className="flex flex-wrap items-end gap-3">
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1 font-semibold uppercase tracking-wider">Início</span>
            <input type="date" className="controle" value={ini} onChange={(e) => setIni(e.target.value)} />
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1 font-semibold uppercase tracking-wider">Fim</span>
            <input type="date" className="controle" value={fim} onChange={(e) => setFim(e.target.value)} />
          </label>
          <button type="button" className="controle controle-primario" disabled={q.isFetching} onClick={atualizar}>
            Atualizar
          </button>
        </div>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        <Kpi id="kpi-ativ" titulo="Total de Ativações" valor={totA} anterior={totAPrev} />
        <Kpi id="kpi-ret" titulo="Total de Retornos" valor={totR} anterior={totRPrev} nota={'* Excluindo "sem resposta"'} />
      </div>

      {q.isFetching && <p className="text-sm text-center" style={{ color: "var(--text-muted)" }}>Buscando dados...</p>}
      {erro && (
        <p role="alert" className="text-sm text-center" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}
      {r && aplicado && !q.isFetching && (
        <p className="text-xs text-center" style={{ color: "var(--text-muted)" }}>
          Período: {aplicado.ini} a {aplicado.fim} · Atualizado em {new Date(q.dataUpdatedAt).toLocaleString("pt-BR")}
        </p>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <section className="cartao overflow-hidden" aria-label="Ativações por dia">
          <h2 className="text-sm px-5 pt-5 pb-3">Ativações por dia</h2>
          <div className="overflow-auto max-h-[420px]">
            <table className="tabela-cartao">
              <thead>
                <tr>
                  <th className="text-left">Dia</th>
                  <th className="text-right">Total</th>
                </tr>
              </thead>
              <tbody>
                {!r && <tr><td colSpan={2} className="text-center" style={{ color: "var(--text-muted)" }}>Selecione o período e clique em Atualizar</td></tr>}
                {r && r.atual.ativacoes.length === 0 && <tr><td colSpan={2} className="text-center" style={{ color: "var(--text-muted)" }}>Sem dados disponíveis</td></tr>}
                {r?.atual.ativacoes.map((a) => (
                  <tr key={a.dia}>
                    <td>{a.dia}</td>
                    <td className="text-right font-semibold">{fmt(a.total)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="cartao overflow-hidden" aria-label="Retornos por status">
          <h2 className="text-sm px-5 pt-5 pb-3">Retornos por status</h2>
          <div className="overflow-auto max-h-[420px]">
            <table className="tabela-cartao">
              <thead>
                <tr>
                  <th className="text-left">Retorno</th>
                  <th className="text-right">Quantidade</th>
                </tr>
              </thead>
              <tbody>
                {!r && <tr><td colSpan={2} className="text-center" style={{ color: "var(--text-muted)" }}>Selecione o período e clique em Atualizar</td></tr>}
                {r && r.atual.retornos.length === 0 && <tr><td colSpan={2} className="text-center" style={{ color: "var(--text-muted)" }}>Sem dados disponíveis</td></tr>}
                {r?.atual.retornos.map((x, i) => (
                  <tr key={`${x.retorno}-${i}`}>
                    <td className="font-medium" style={{ color: "var(--primary)" }}>{x.retorno.toUpperCase()}</td>
                    <td className="text-right font-semibold">{fmt(x.quantidade)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>

      <section className="cartao overflow-hidden" aria-label="Comparativo de períodos">
        <h2 className="text-sm px-5 pt-5 pb-3">Comparativo de Períodos</h2>
        <div className="p-5 grid grid-cols-1 md:grid-cols-2 gap-6">
          <Comparativo titulo="Ativações" atual={totA} anterior={totAPrev} />
          <Comparativo titulo={'Retornos (sem "sem resposta")'} atual={totR} anterior={totRPrev} />
        </div>
      </section>
    </div>
  );
}
