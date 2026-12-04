import { useEffect, useRef, useState } from "react";
import { jsonDoN8n } from "../n8n";

/**
 * Dashboard de Atendimentos, IA vs Salesbot (página `comercial_dashboard`). Mesma lógica da tela antiga
 * (templates/partials/_comercial_dashboard.html): ao abrir, período de 1 mês até hoje e uma consulta; o navegador faz
 * um POST direto no webhook do n8n com `{dataInicio, dataFim}`, sem rota do Flask. A resposta é filtrada por
 * `data_matricula` e somada por canal. Só consulta; sem atualização periódica.
 */
export const COMERCIAL_WEBHOOK_URL = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/dahsab2";

type Item = Record<string, unknown>;
interface Canal {
  atendimentos: number;
  inscricoes: number;
  matriculas: number;
  taxaInscricao: number;
  taxaMatricula: number;
  taxaTotal: number;
}
export interface Resultado {
  ia: Canal;
  salesbot: Canal;
  total: { atendimentos: number; inscricoes: number; matriculas: number; taxaConversao: number };
}

const pad = (n: number) => String(n).padStart(2, "0");
const fmt = (d: Date) => `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
const num = (n: number) => new Intl.NumberFormat("pt-BR").format(n || 0);
const pct = (n: number) => `${(n || 0).toFixed(1)}%`;

function periodoInicial() {
  const hoje = new Date();
  const antes = new Date();
  antes.setMonth(antes.getMonth() - 1);
  return { ini: fmt(antes), fim: fmt(hoje) };
}

const razao = (a: number, b: number) => (b > 0 ? (a / b) * 100 : 0);

export function processar(bruto: unknown, ini: string, fim: string): Resultado {
  const itens = (Array.isArray(bruto) ? bruto : [bruto]) as Item[];
  const de = ini ? new Date(`${ini}T00:00:00`) : null;
  const ate = fim ? new Date(`${fim}T23:59:59`) : null;
  const filtrados = itens.filter((it) => {
    if (it && it.data_matricula && (de || ate)) {
      const dm = new Date(String(it.data_matricula));
      if (de && dm < de) return false;
      if (ate && dm > ate) return false;
    }
    return true;
  });
  const vazio = () => ({ atendimentos: 0, inscricoes: 0, matriculas: 0 });
  const ia = vazio();
  const sb = vazio();
  for (const it of filtrados) {
    if (!it) continue;
    const teste = String(it.teste_AB || it.teste_ab || "").toUpperCase().trim();
    const canal = String(it.canal || "").toUpperCase().trim();
    const isIA = teste === "IA" || canal === "IA";
    const isSB = teste === "SALESBOT" || canal === "SALESBOT" || canal.includes("SALES");
    const alvo = isIA ? ia : isSB ? sb : null;
    if (!alvo) continue;
    alvo.atendimentos += Number(it.total) || 0;
    alvo.inscricoes += Number(it.inscritos) || 0;
    if (it.id_lead !== undefined || it.RGM !== undefined) alvo.matriculas += 1;
  }
  const completa = (c: ReturnType<typeof vazio>): Canal => ({
    ...c,
    taxaInscricao: razao(c.inscricoes, c.atendimentos),
    taxaMatricula: razao(c.matriculas, c.inscricoes),
    taxaTotal: razao(c.matriculas, c.atendimentos),
  });
  const total = {
    atendimentos: ia.atendimentos + sb.atendimentos,
    inscricoes: ia.inscricoes + sb.inscricoes,
    matriculas: ia.matriculas + sb.matriculas,
  };
  return { ia: completa(ia), salesbot: completa(sb), total: { ...total, taxaConversao: razao(total.matriculas, total.atendimentos) } };
}

function CartaoCanal({ titulo, cor, c }: { titulo: string; cor: string; c: Canal }) {
  return (
    <section className="cartao p-6" style={{ borderLeft: `4px solid ${cor}` }} aria-label={titulo}>
      <h3 className="text-lg mb-6">{titulo}</h3>
      <p className="rotulo mb-1">Total de Atendimentos</p>
      <p className="text-4xl font-bold mb-5" style={{ color: cor }} data-teste="atendimentos">{num(c.atendimentos)}</p>
      <div className="grid grid-cols-2 gap-4 mb-5">
        <Medida rotulo="Inscrições" valor={num(c.inscricoes)} />
        <Medida rotulo="Taxa At. → Insc." valor={pct(c.taxaInscricao)} />
        <Medida rotulo="Matrículas" valor={num(c.matriculas)} />
        <Medida rotulo="Taxa In. → Mat." valor={pct(c.taxaMatricula)} />
      </div>
      <hr style={{ borderColor: "var(--border)" }} className="my-4" />
      <p className="text-[11px] mb-1" style={{ color: "var(--text-muted)" }}>Taxa Total (At. → Conv.)</p>
      <p className="text-2xl font-bold" style={{ color: cor }}>{pct(c.taxaTotal)}</p>
    </section>
  );
}

function Medida({ rotulo, valor }: { rotulo: string; valor: string }) {
  return (
    <div>
      <p className="text-[11px] mb-1" style={{ color: "var(--text-muted)" }}>{rotulo}</p>
      <p className="text-xl font-semibold">{valor}</p>
    </div>
  );
}

export function ComercialDashboard() {
  const [periodo, setPeriodo] = useState(periodoInicial);
  const [dados, setDados] = useState<Resultado>(() => processar([], "", ""));
  const [carregando, setCarregando] = useState(false);
  const [erro, setErro] = useState<string | null>(null);
  const abortar = useRef<AbortController | null>(null);

  async function consultar(ini: string, fim: string) {
    if (!ini || !fim) {
      setErro("Por favor, selecione as datas de início e fim.");
      return;
    }
    abortar.current?.abort();
    const ctrl = new AbortController();
    abortar.current = ctrl;
    setErro(null);
    setCarregando(true);
    try {
      const r = await fetch(COMERCIAL_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ dataInicio: ini, dataFim: fim }),
        signal: ctrl.signal,
      });
      if (!r.ok) throw new Error(`Erro HTTP: ${r.status}`);
      setDados(processar(await jsonDoN8n<unknown>(r, []), ini, fim)); // em branco = sem dados no período
    } catch {
      if (ctrl.signal.aborted) return;
      setErro("Erro ao carregar dados. Por favor, tente novamente.");
    } finally {
      if (!ctrl.signal.aborted) setCarregando(false);
    }
  }

  useEffect(() => {
    void consultar(periodo.ini, periodo.fim);
    return () => abortar.current?.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return (
    <div className="max-w-7xl flex flex-col gap-6">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Análise comparativa: IA vs Salesbot</p>
      {erro && <p role="alert" className="cartao p-4 text-sm" style={{ borderLeft: "4px solid var(--negativo)", color: "var(--negativo)" }}>{erro}</p>}
      <form
        className="cartao p-5 flex flex-wrap items-end gap-4"
        onSubmit={(e) => {
          e.preventDefault();
          void consultar(periodo.ini, periodo.fim);
        }}
      >
        <label className="flex-1 min-w-[200px] flex flex-col gap-1">
          <span className="rotulo">Data Início</span>
          <input type="date" className="controle" value={periodo.ini} onChange={(e) => setPeriodo({ ...periodo, ini: e.target.value })} />
        </label>
        <label className="flex-1 min-w-[200px] flex flex-col gap-1">
          <span className="rotulo">Data Fim</span>
          <input type="date" className="controle" value={periodo.fim} onChange={(e) => setPeriodo({ ...periodo, fim: e.target.value })} />
        </label>
        <button type="submit" className="controle controle-primario flex items-center gap-2" disabled={carregando}>
          <span className="material-symbols-outlined text-base" aria-hidden>{carregando ? "progress_activity" : "refresh"}</span>
          Atualizar Dados
        </button>
      </form>
      {carregando && <p role="status" className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando dados...</p>}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <CartaoCanal titulo="Inteligência Artificial" cor="var(--primary)" c={dados.ia} />
        <CartaoCanal titulo="Salesbot" cor="var(--info, #3b82f6)" c={dados.salesbot} />
        <section className="cartao p-6" style={{ borderLeft: "4px solid var(--text-muted)" }} aria-label="Total Geral">
          <h3 className="text-lg mb-6">Total Geral</h3>
          <p className="rotulo mb-1">Total de Atendimentos</p>
          <p className="text-4xl font-bold mb-5" data-teste="atendimentos">{num(dados.total.atendimentos)}</p>
          <div className="grid grid-cols-2 gap-4 mb-5">
            <Medida rotulo="Total de Inscrições" valor={num(dados.total.inscricoes)} />
            <Medida rotulo="Total de Matrículas" valor={num(dados.total.matriculas)} />
          </div>
          <div className="p-4 rounded-xl" style={{ background: "var(--bg-elevated)" }}>
            <p className="rotulo mb-2">Taxa de Conversão Geral</p>
            <p className="text-3xl font-bold">{pct(dados.total.taxaConversao)}</p>
          </div>
        </section>
      </div>
    </div>
  );
}
