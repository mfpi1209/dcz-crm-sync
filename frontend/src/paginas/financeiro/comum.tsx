import {
  BarController, BarElement, CategoryScale, Chart, Legend, LinearScale, LineController, LineElement, PointElement, Tooltip,
} from "chart.js";
import { type FormEvent, type ReactNode, useEffect, useRef } from "react";
import { api, apiResposta } from "../../api";
import { useTema } from "../dashboard/Grafico";

/**
 * Peças comuns das telas do financeiro (etapas 1 a 6). Regra das três telas: nenhuma fórmula
 * aqui. Os números vêm prontos do servidor (financeiro/metricas.py, painel.py, simulador.py);
 * a tela só formata. Nulo é desconhecido e aparece como "indisponível", nunca como zero.
 */

Chart.register(LineController, LineElement, PointElement, BarController, BarElement, CategoryScale, LinearScale, Tooltip, Legend);

export const B = "/api/financeiro";
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Livre = Record<string, any>;

/** GET/POST com a regra das rotas do financeiro: {ok: false, error} também é erro. */
export async function req<T = Livre>(caminho: string, corpo?: unknown, metodo?: string, sinal?: AbortSignal): Promise<T> {
  const init: RequestInit = corpo === undefined
    ? { method: metodo || "GET" }
    : corpo instanceof FormData
      ? { method: metodo || "POST", body: corpo }
      : { method: metodo || "POST", body: JSON.stringify(corpo), headers: { "Content-Type": "application/json" } };
  if (sinal) init.signal = sinal;
  const j = await api<Livre>(caminho, init);
  if (j && j.ok === false) throw new Error(j.error || "Falha na operação");
  return j as T;
}

/** Baixa um CSV (rota GET ou POST) com o nome que o servidor mandar. */
export async function baixar(caminho: string, corpo?: unknown, nomePadrao = "financeiro.csv") {
  const r = await apiResposta(caminho, corpo === undefined ? undefined
    : { method: "POST", body: JSON.stringify(corpo), headers: { "Content-Type": "application/json" } });
  const nome = /filename="?([^";]+)"?/.exec(r.headers.get("Content-Disposition") || "")?.[1] || nomePadrao;
  const url = URL.createObjectURL(await r.blob());
  const a = document.createElement("a");
  a.href = url;
  a.download = nome;
  a.click();
  URL.revokeObjectURL(url);
}

export const nulo = (v: unknown) => v === null || v === undefined || v === "";

const BRL = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });
/** Valor em centavos (inteiro) das rotas das etapas 1 a 4. */
export const centavos = (c: unknown) => (nulo(c) ? "desconhecido" : BRL.format(Number(c) / 100));
/** Valor em reais (texto decimal) das métricas e do simulador. */
/** Centavos → número em reais para eixo de gráfico (nulo continua nulo: a linha falha, não cai a zero). */
export const emReais = (c: unknown): number | null => (nulo(c) ? null : Number(c) / 100);
/** Valor de uma métrica do motor para gráfico (sem conta: só lê o valor). */
export const valorDe = (m: Livre | null | undefined): number | null => (m && !nulo(m.valor) ? Number(m.valor) : null);
export const reais = (v: unknown) => (nulo(v) ? "indisponível" : BRL.format(Number(v)));
export const numero = (v: unknown, casas = 2) =>
  nulo(v) ? "indisponível" : Number(v).toLocaleString("pt-BR", { maximumFractionDigits: casas });
export const mes = (v: unknown) => (nulo(v) ? "indisponível" : `M${v}`);

/** Valor de uma métrica do motor ({valor, unidade, status, motivo, cobertura}). */
export function valorMetrica(m: Livre | null | undefined): string {
  if (!m || nulo(m.valor)) {
    if (m?.status === "nao_atingiu") return "não atingiu";
    if (m?.status === "nao_alcancado") return "não alcançado";
    if (m?.status === "indeterminado") return "indeterminado";
    return "indisponível";
  }
  switch (m.unidade) {
    case "BRL": return reais(m.valor);
    case "percentual": return `${numero(m.valor)}%`;
    case "mes": return mes(m.valor);
    case "quantidade": return numero(m.valor);
    default: return numero(m.valor, 4);
  }
}

/** Selo genérico do front novo (classe .selo). */
export function Selo({ tom, children, titulo }: { tom: "ok" | "warn" | "bad" | "neutral"; children: ReactNode; titulo?: string }) {
  return <span className="selo" data-tom={tom} title={titulo}>{children}</span>;
}

export const NOMES_METRICA: Record<string, string> = {
  cac_midia: "CAC de mídia", custo_midia_por_matricula_total: "Custo de mídia por matrícula (total)", cac_completo: "CAC operacional completo",
  receita_reconhecida_por_matricula: "Receita reconhecida por matrícula (comissão reportada)", ltv_bruto_realizado: "LTV realizado bruto (caixa)",
  ltv_contribuicao_realizado: "LTV de contribuição (caixa)", ltv_cac: "LTV/CAC", margem_contribuicao: "Margem de contribuição",
  resultado_apos_aquisicao: "Resultado após aquisição", permanencia_academica_atual: "Permanência acadêmica (na data de corte)",
  meses_pagos_medio: "Meses pagos por matrícula", evasao_sem_pagamento: "Evasão sem pagamento", nunca_pagaram: "Nunca pagaram",
  inadimplencia: "Inadimplência", custo_midia_por_matricula: "Custo de mídia por matrícula",
  payback_contribuicao_caixa: "Payback de contribuição (caixa)", payback_bruto_caixa: "Payback bruto (caixa)",
};
/** Nome em português do indicador (chave técnica → rótulo). */
export const nomeMetrica = (k: string) => NOMES_METRICA[k] || String(k).replace(/_/g, " ");

/** Natureza do número: realizado, estimativa, projeção, indisponível ou premissa manual. */
export type Natureza = "realizado" | "reportado" | "estimativa" | "projecao" | "indisponivel" | "manual";
const NATUREZAS: Record<Natureza, [string, string, "ok" | "warn" | "bad" | "neutral"]> = {
  realizado: ["✓", "realizado", "ok"],
  reportado: ["▤", "reportado", "neutral"],
  estimativa: ["◐", "estimativa", "warn"],
  projecao: ["◆", "projeção", "neutral"],
  indisponivel: ["⊘", "indisponível", "neutral"],
  manual: ["✎", "premissa manual", "neutral"],
};
export function SeloNatureza({ natureza, titulo }: { natureza: Natureza; titulo?: string }) {
  const [icone, texto, tom] = NATUREZAS[natureza] || NATUREZAS.indisponivel;
  return (
    <span className="selo" data-tom={tom} title={titulo || texto}
      style={natureza === "projecao" ? { color: "var(--primary)" } : natureza === "manual" ? { borderStyle: "dashed", borderWidth: 1 } : undefined}>
      <span aria-hidden>{icone}</span> {texto}
    </span>
  );
}

/** Legenda única dos selos (revisão 10/12/2026): o que cada natureza de valor quer dizer. */
export const SIGNIFICADO_NATUREZA: Record<Natureza, string> = {
  realizado: "caixa conferido ou fato comprovado",
  reportado: "informado pela instituição no relatório, ainda não é caixa",
  estimativa: "calculado com premissa (ex.: a instituição paga o que reporta)",
  projecao: "futuro simulado a partir de premissas",
  indisponivel: "falta dado: nunca é tratado como zero",
  manual: "premissa digitada por você",
};
export function LegendaNaturezas({ so }: { so?: Natureza[] }) {
  const lista = so || (["realizado", "reportado", "estimativa", "projecao", "indisponivel"] as Natureza[]);
  return (
    <details className="text-xs" style={{ color: "var(--text-muted)" }}>
      <summary className="cursor-pointer inline-flex flex-wrap items-center gap-2">Como ler os valores: {lista.map((x) => <SeloNatureza key={x} natureza={x} />)}</summary>
      <ul className="mt-2 grid gap-1 sm:grid-cols-2">{lista.map((x) => <li key={x}><SeloNatureza natureza={x} /> {SIGNIFICADO_NATUREZA[x]}</li>)}</ul>
    </details>
  );
}

/** Natureza de uma métrica: indisponível sem valor (exceto "não alcançado", que é resultado calculado). */
export function naturezaDe(m: Livre | null | undefined): Natureza {
  if (!m || (nulo(m.valor) && m.status !== "nao_alcancado")) return "indisponivel";
  if (m.natureza) return m.natureza as Natureza;
  return m.cobertura === "validado" ? "realizado" : "estimativa";
}

export function Cartao({ titulo, nota, children, acoes }: { titulo?: ReactNode; nota?: ReactNode; children: ReactNode; acoes?: ReactNode }) {
  return (
    <section className="cartao p-5 flex flex-col gap-3">
      {(titulo || acoes) && (
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div>
            {titulo && <h2 className="text-base font-semibold">{titulo}</h2>}
            {nota && <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>{nota}</p>}
          </div>
          {acoes}
        </div>
      )}
      {children}
    </section>
  );
}

export function Aviso({ tom = "warn", children }: { tom?: "ok" | "warn" | "bad"; children: ReactNode }) {
  return <div className="caixa-aviso" data-tom={tom} role={tom === "bad" ? "alert" : "status"}>{children}</div>;
}

export const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha ao carregar");

/** Tabela simples: colunas [título, célula]. Vazia mostra o texto de vazio (nunca linha de zeros). */
export function Tabela<T>({ colunas, linhas, vazio = "Nada por aqui.", chave }: {
  colunas: [string, (l: T, i: number) => ReactNode][];
  linhas: T[];
  vazio?: string;
  chave?: (l: T, i: number) => string | number;
}) {
  if (!linhas.length) return <p className="text-sm" style={{ color: "var(--text-muted)" }}>{vazio}</p>;
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao w-full text-sm">
        <thead><tr>{colunas.map(([t], i) => <th key={i} className="text-left">{t}</th>)}</tr></thead>
        <tbody>
          {linhas.map((l, i) => (
            <tr key={chave ? chave(l, i) : i}>{colunas.map(([, f], j) => <td key={j} className="align-top">{f(l, i)}</td>)}</tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** Campo de formulário: [nome, rótulo, tipo ou lista de opções [valor, texto], extras]. */
export type CampoForm = {
  nome: string;
  rotulo: string;
  tipo?: string;
  opcoes?: [string, string][];
  obrigatorio?: boolean;
  dica?: string;
  padrao?: string;
  passo?: string;
  /** Título de grupo: aparece em linha própria antes do primeiro campo do grupo. */
  secao?: string;
  /** Explicação curta embaixo do campo. */
  ajuda?: string;
};

/** Formulário em grade; entrega os valores preenchidos (texto vazio sai do objeto). */
export function Formulario({ campos, botao, aoEnviar, ocupado, extra, comArquivo }: {
  campos: CampoForm[];
  botao: string;
  aoEnviar: (dados: Record<string, string>, form: HTMLFormElement) => void | Promise<void>;
  ocupado?: boolean;
  extra?: ReactNode;
  comArquivo?: boolean;
}) {
  async function enviar(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const f = e.currentTarget;
    const dados: Record<string, string> = {};
    new FormData(f).forEach((v, k) => {
      if (typeof v === "string" && v.trim() !== "") dados[k] = v.trim();
    });
    await aoEnviar(dados, f);
  }
  return (
    <form onSubmit={enviar} className={`grid gap-3 ${campos.some((c) => c.ajuda) ? "items-start" : "items-end"}`} style={{ gridTemplateColumns: "repeat(auto-fill, minmax(180px, 1fr))" }}
      encType={comArquivo ? "multipart/form-data" : undefined}>
      {campos.map((c, i) => [
        c.secao && c.secao !== campos[i - 1]?.secao ? (
          <h4 key={`s-${c.nome}`} className="text-sm font-semibold pt-2"
            style={{ gridColumn: "1 / -1", borderTop: i ? "1px solid rgba(127,127,127,.25)" : undefined }}>
            {c.secao}
          </h4>
        ) : null,
        <label key={c.nome} className="flex flex-col gap-1">
          <span className="rotulo">{c.rotulo}</span>
          {c.opcoes ? (
            <select name={c.nome} className="controle" defaultValue={c.padrao}>
              {c.opcoes.map(([v, t]) => <option key={v} value={v}>{t}</option>)}
            </select>
          ) : (
            <input name={c.nome} className="controle" type={c.tipo || "text"} required={c.obrigatorio} placeholder={c.dica}
              defaultValue={c.padrao} step={c.passo} />
          )}
          {c.ajuda && <span className="text-xs" style={{ color: "var(--text-muted)" }}>{c.ajuda}</span>}
        </label>,
      ])}
      <div className="flex gap-2 flex-wrap self-end">
        <button type="submit" className="controle controle-primario" disabled={ocupado}>{botao}</button>
        {extra}
      </div>
    </form>
  );
}

/** Abas no estilo do front novo (botões que quebram linha, como na Captação: são até 9 abas). */
export function Abas<K extends string>({ abas, atual, aoTrocar, rotulo }: {
  abas: [K, string][];
  atual: K;
  aoTrocar: (k: K) => void;
  rotulo: string;
}) {
  return (
    <div className="flex flex-wrap gap-2" role="tablist" aria-label={rotulo}>
      {abas.map(([k, t]) => (
        <button key={k} type="button" role="tab" aria-selected={atual === k} onClick={() => aoTrocar(k)}
          className={atual === k ? "controle controle-primario" : "controle"}>
          {t}
        </button>
      ))}
    </div>
  );
}

/** Cartão de indicador com selo de natureza; clicável quando há detalhe. */
export function Kpi({ titulo, valor, natureza, nota, aoClicar, negativo }: {
  titulo: string;
  valor: string;
  natureza: Natureza;
  nota?: string;
  aoClicar?: () => void;
  negativo?: boolean;
}) {
  const conteudo = (
    <>
      <p className="rotulo mb-1">{titulo}</p>
      <p className="text-xl font-headline font-extrabold tabular-nums" style={negativo ? { color: "var(--negativo)" } : undefined}>{valor}</p>
      <div className="mt-1"><SeloNatureza natureza={natureza} /></div>
      {nota && <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>{nota}</p>}
    </>
  );
  return aoClicar ? (
    <button type="button" className="cartao p-4 text-left hover:opacity-90" onClick={aoClicar} aria-label={`${titulo}: ${valor} (ver detalhe)`}>{conteudo}</button>
  ) : (
    <div className="cartao p-4" role="group" aria-label={titulo}>{conteudo}</div>
  );
}

export const negativo = (v: unknown) => !nulo(v) && Number(v) < 0;
export function ValorSinal({ v, texto }: { v: unknown; texto: string }) {
  return <span className="tabular-nums" style={negativo(v) ? { color: "var(--negativo)" } : undefined}>{texto}</span>;
}

/** Detalhe de uma métrica: numerador, denominador, cobertura e versão do motor. */
export function DetalheMetrica({ titulo, m, aoFechar }: { titulo: string; m: Livre; aoFechar: () => void }) {
  const unidade = m.unidade === "BRL" && !nulo(m.numerador) && Number.isInteger(Number(m.numerador)) ? "(centavos)" : "";
  const linhas: [string, ReactNode][] = [
    ["Valor", <>{valorMetrica(m)} <SeloNatureza natureza={naturezaDe(m)} /></>],
    ["Unidade", m.unidade ?? "—"],
    ["Numerador", nulo(m.numerador) ? "—" : `${m.numerador} ${unidade}`],
    ["Denominador", nulo(m.denominador) ? "—" : String(m.denominador)],
    ["Status / cobertura", `${m.status ?? "—"} · ${m.cobertura ?? "—"}`],
    ["Motivo", m.motivo || "—"],
    ...(m.observacao ? [["Observação", m.observacao] as [string, ReactNode]] : []),
    ["Versão do motor", m.motor_versao || "—"],
  ];
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center p-4" style={{ background: "rgba(0,0,0,.45)" }} onClick={aoFechar}>
      <div role="dialog" aria-modal="true" aria-label={titulo} className="cartao p-5 w-full max-w-md" onClick={(e) => e.stopPropagation()}>
        <div className="flex items-center justify-between mb-3">
          <h3 className="font-semibold">{titulo}</h3>
          <button type="button" className="controle" onClick={aoFechar}>Fechar</button>
        </div>
        <dl className="text-sm flex flex-col gap-2">
          {linhas.map(([k, v]) => (
            <div key={k}><dt className="rotulo">{k}</dt><dd className="font-medium">{v}</dd></div>
          ))}
        </dl>
      </div>
    </div>
  );
}

/** Cores dos gráficos: as variáveis do tema (no máximo 3 séries por gráfico). */
const CORES = ["--grafico-novos", "--grafico-regresso", "--grafico-rematricula"];
const lerCor = (n: string) => getComputedStyle(document.documentElement).getPropertyValue(n).trim() || "#64748b";

export interface SerieFin {
  rotulo: string;
  dados: (number | null)[];
  tracejada?: boolean;
}

/** Linha ou barra com legenda e dica; valores nulos ficam como falha na linha (não viram zero). */
export function GraficoFin({ tipo = "line", rotulos, series, formato = "brl", descricao, altura = 260 }: {
  tipo?: "line" | "bar";
  rotulos: string[];
  series: SerieFin[];
  formato?: "brl" | "numero";
  descricao: string;
  altura?: number;
}) {
  const tela = useRef<HTMLCanvasElement>(null);
  const tema = useTema();
  useEffect(() => {
    if (!tela.current) return;
    const grade = lerCor("--grafico-grade");
    const texto = lerCor("--text-muted");
    const fmt = (v: number) => (formato === "brl" ? BRL.format(v) : v.toLocaleString("pt-BR"));
    const g = new Chart(tela.current, {
      type: tipo,
      data: {
        labels: rotulos,
        datasets: series.slice(0, 3).map((s, i) => {
          const cor = lerCor(CORES[i]);
          return {
            label: s.rotulo, data: s.dados, borderColor: cor, backgroundColor: cor, borderWidth: 2, pointRadius: 3,
            borderDash: s.tracejada ? [5, 4] : undefined, spanGaps: false, borderRadius: tipo === "bar" ? 4 : undefined,
          };
        }),
      },
      options: {
        responsive: true, maintainAspectRatio: false, animation: { duration: 300 },
        interaction: { mode: "index", intersect: false },
        plugins: {
          legend: { display: series.length > 1, labels: { color: texto, boxWidth: 12 } },
          tooltip: { callbacks: { label: (c) => `${c.dataset.label}: ${c.parsed.y === null ? "indisponível" : fmt(Number(c.parsed.y))}` } },
        },
        scales: {
          x: { grid: { color: grade }, ticks: { color: texto, font: { size: 10 } } },
          y: { grid: { color: grade }, ticks: { color: texto, font: { size: 10 }, callback: (v) => fmt(Number(v)) } },
        },
      },
    });
    return () => g.destroy();
  }, [tipo, rotulos, series, formato, tema]);
  if (!series.some((x) => x.dados.some((v) => !nulo(v)))) return (
    <p className="text-sm py-6 text-center" role="status" style={{ color: "var(--text-muted)" }}>
      Sem dados para este gráfico no período (valores desconhecidos não são desenhados como zero).
    </p>
  );
  return (
    <div style={{ height: altura }}>
      <canvas ref={tela} role="img" aria-label={descricao} />
    </div>
  );
}

/** Pede o motivo que vai para a auditoria (obrigatório nas ações que alteram dados). */
export function pedirMotivo(texto = "Motivo (fica na auditoria):"): string | null {
  const m = window.prompt(texto);
  return m && m.trim() ? m.trim() : null;
}

/** Envio padrão de um formulário: chama, avisa e recarrega. */
export function useEnvio(aviso: (t: string, tom?: "ok" | "bad" | "warn") => void) {
  return async (fn: () => Promise<unknown>, ok?: string) => {
    try {
      await fn();
      if (ok) aviso(ok, "ok");
      return true;
    } catch (e) {
      aviso(textoErro(e), "bad");
      return false;
    }
  };
}

/** Bloco recolhível "Como usar" (tutorial da página e da aba aberta; textos em ./tutoriais). */
export function ComoUsar({ pagina, aba, nomeAba }: { pagina: import("./tutoriais").Pagina; aba: string; nomeAba?: string }) {
  const t = pagina.abas[aba];
  return (
    <details className="cartao" style={{ padding: "12px 16px" }}>
      <summary className="cursor-pointer font-semibold text-sm">Como usar{nomeAba ? ` — ${nomeAba}` : " esta página"}</summary>
      <div className="mt-3 flex flex-col gap-3 text-sm">
        <p style={{ color: "var(--text-muted)" }}>{pagina.intro}</p>
        {t && (
          <>
            <p><b>Para que serve:</b> {t.serve}</p>
            <div>
              <b>Passo a passo</b>
              <ol className="list-decimal pl-5 mt-1 flex flex-col gap-1">{t.passos.map((p) => <li key={p}>{p}</li>)}</ol>
            </div>
            {t.atencao && t.atencao.length > 0 && (
              <div>
                <b>Atenção</b>
                <ul className="list-disc pl-5 mt-1 flex flex-col gap-1">{t.atencao.map((p) => <li key={p}>{p}</li>)}</ul>
              </div>
            )}
          </>
        )}
        {pagina.rotina && (
          <details>
            <summary className="cursor-pointer font-semibold">Rotina recomendada da página</summary>
            <ol className="list-decimal pl-5 mt-1 flex flex-col gap-1">{pagina.rotina.map((p) => <li key={p}>{p}</li>)}</ol>
          </details>
        )}
      </div>
    </details>
  );
}
