import type { ReactNode } from "react";
import { useSearchParams } from "react-router-dom";
import type { Job } from "../tipos";
import { FORMA_CURTA, NOME_MOTOR, TRATATIVA } from "./formato";
import { type Acompanhamento, GRUPOS_RESULTADO, grupoDoResultado } from "./prova";
import { terminado } from "./TabelaJobs";

/** Situação do job (o mesmo do segmentado da Fila; lá vai ao servidor, na Visão geral filtra no navegador). */
export const FILTROS_FILA = [
  { valor: "", nome: "Todas" },
  { valor: "na_fila,executando", nome: "Em andamento" },
  { valor: "manual", nome: "Processo manual" },
  { valor: "falhou,revisao", nome: "Falhas e revisão" },
  { valor: "sucesso", nome: "Inscritos" },
  { valor: "arquivados", nome: "Arquivados" },
] as const;

export const FILTROS_TRATATIVA = [
  { valor: "", nome: "Todas" },
  { valor: "pendente", nome: "Pendentes" },
  { valor: "em_analise", nome: TRATATIVA.em_analise.rotulo },
  { valor: "revisado", nome: TRATATIVA.revisado.rotulo },
  { valor: "resolvido", nome: TRATATIVA.resolvido.rotulo },
] as const;

export const FILTROS_PERIODO = [
  { valor: "", nome: "Todo o período" },
  { valor: "hoje", nome: "Hoje" },
  { valor: "7d", nome: "Últimos 7 dias" },
  { valor: "30d", nome: "Últimos 30 dias" },
] as const;

export const FILTROS_RESULTADO = [{ valor: "", nome: "Todos" }, ...GRUPOS_RESULTADO.map(({ valor, nome }) => ({ valor, nome }))];

export interface FiltrosFila { tratativa: string; resultado: string; forma: string; polo: string; periodo: string; motor: string }

/** Parâmetros da URL que os filtros usam (a busca é "q"). */
export const CHAVES_FILTRO = ["tratativa", "resultado", "forma", "polo", "periodo", "motor"] as const;

/** Forma de ingresso como aparece na tabela ("Vestibular Múltipla Escolha" → "Múltipla Escolha"). */
export const formaDoJob = (j: Job): string => {
  const f = j.resumo?.forma ?? "";
  return FORMA_CURTA[f] || f;
};

/** Polo como aparece na tabela: o usado no pedido, senão o pedido pelo crm1. */
export const poloDoJob = (j: Job): string => j.resultado?.polo || j.resumo?.polo || "";

function inicioDoPeriodo(periodo: string, agora: Date): number | null {
  if (periodo === "hoje") return new Date(agora.getFullYear(), agora.getMonth(), agora.getDate()).getTime();
  if (periodo === "7d") return agora.getTime() - 7 * 86_400_000;
  if (periodo === "30d") return agora.getTime() - 30 * 86_400_000;
  return null;
}

/** Filtros do navegador: tratativa (pendente = terminada sem marcação), resultado (prova/matrícula), forma, polo, período (recebida) e motor. */
export function passaNosFiltros(j: Job, f: Partial<FiltrosFila>, agora = new Date(), acomp: Acompanhamento = { porJob: {}, ok: false }): boolean {
  if (f.resultado && grupoDoResultado(j, acomp) !== f.resultado) return false;
  if (f.tratativa) {
    const estado = j.tratativa?.estado && j.tratativa.estado !== "pendente" ? j.tratativa.estado : "";
    if (f.tratativa === "pendente" ? estado !== "" || !terminado(j) : estado !== f.tratativa) return false;
  }
  if (f.forma && formaDoJob(j) !== f.forma) return false;
  if (f.polo && poloDoJob(j) !== f.polo) return false;
  if (f.motor && (j.engine ?? "") !== f.motor) return false;
  const desde = inicioDoPeriodo(f.periodo ?? "", agora);
  if (desde !== null) {
    const t = Date.parse(j.criadoEm ?? "");
    if (!Number.isFinite(t) || t < desde) return false;
  }
  return true;
}

const digitos = (v: string) => v.replace(/\D/g, "");
const sem = (v: string) => v.normalize("NFD").replace(/\p{Diacritic}/gu, "").toLowerCase();

/** Busca no navegador: nome, CPF (mascarado ou só dígitos) ou nº SIAA. */
export function combina(j: Job, busca: string): boolean {
  const q = busca.trim();
  if (!q) return true;
  const nome = sem(j.resumo?.primeiroNome ?? "");
  const cpf = j.resumo?.cpf ?? "";
  const siaa = String(j.resultado?.inscricaoSIAA ?? j.resultado?.numeroInscricao ?? "");
  const d = digitos(q);
  return (
    nome.includes(sem(q)) ||
    cpf.toLowerCase().includes(q.toLowerCase()) ||
    siaa.toLowerCase().includes(q.toLowerCase()) ||
    (d.length > 0 && (digitos(cpf).includes(d) || digitos(siaa).includes(d)))
  );
}

/** Filtros e busca lidos da URL (dá para compartilhar o link), com mudar e limpar. */
export function useFiltrosDaUrl() {
  const [params, setParams] = useSearchParams();
  const filtros = Object.fromEntries(CHAVES_FILTRO.map((k) => [k, params.get(k) ?? ""])) as unknown as FiltrosFila;
  const busca = params.get("q") ?? "";
  const status = params.get("status") ?? "";

  function mudar(chave: "status" | "q" | keyof FiltrosFila, valor: string) {
    const novo = new URLSearchParams(params);
    if (valor) novo.set(chave, valor);
    else novo.delete(chave);
    setParams(novo, { replace: chave === "q" });
  }

  /** Tira filtros e busca; `tambem` tira outras chaves junto (ex.: "status" na Visão geral). */
  function limpar(tambem: string[] = []) {
    const novo = new URLSearchParams(params);
    for (const k of [...CHAVES_FILTRO, "q", ...tambem]) novo.delete(k);
    setParams(novo);
  }

  return { params, filtros, busca, status, mudar, limpar, algum: Object.values(filtros).some(Boolean) || !!busca };
}

/** Opções distintas de um campo dos jobs, em ordem alfabética; mantém a escolhida mesmo se sumiu da lista. */
function opcoesDe(jobs: Job[], campo: (j: Job) => string, escolhida: string, todas: string) {
  const v = [...new Set(jobs.map(campo).filter(Boolean))].sort((a, b) => a.localeCompare(b, "pt-BR"));
  if (escolhida && !v.includes(escolhida)) v.push(escolhida);
  return [{ valor: "", nome: todas }, ...v.map((x) => ({ valor: x, nome: x }))];
}

/** Barra de filtros da Fila e da Visão geral. `jobs` alimenta as opções de forma e polo. */
export function BarraFiltros({
  jobs,
  filtros,
  mudar,
  limpar,
  algum,
  total,
  carregando,
  antes,
  sufixoTotal = "",
}: {
  jobs: Job[];
  filtros: FiltrosFila;
  mudar: (chave: keyof FiltrosFila, valor: string) => void;
  limpar: () => void;
  algum: boolean;
  total: number;
  carregando: boolean;
  antes?: ReactNode;
  sufixoTotal?: string;
}) {
  return (
    <div role="group" aria-label="Mais filtros" className="flex items-end gap-2 flex-wrap">
      {antes}
      <Seletor rotulo="Resultado" valor={filtros.resultado} onMudar={(v) => mudar("resultado", v)} opcoes={FILTROS_RESULTADO} />
      <Seletor rotulo="Tratativa" valor={filtros.tratativa} onMudar={(v) => mudar("tratativa", v)} opcoes={FILTROS_TRATATIVA} />
      <Seletor rotulo="Forma de ingresso" valor={filtros.forma} onMudar={(v) => mudar("forma", v)} opcoes={opcoesDe(jobs, formaDoJob, filtros.forma, "Todas")} />
      <Seletor rotulo="Polo" valor={filtros.polo} onMudar={(v) => mudar("polo", v)} opcoes={opcoesDe(jobs, poloDoJob, filtros.polo, "Todos")} />
      <Seletor rotulo="Período" valor={filtros.periodo} onMudar={(v) => mudar("periodo", v)} opcoes={FILTROS_PERIODO} />
      <Seletor
        rotulo="Motor"
        valor={filtros.motor}
        onMudar={(v) => mudar("motor", v)}
        opcoes={[{ valor: "", nome: "Todos" }, ...Object.entries(NOME_MOTOR).map(([valor, nome]) => ({ valor, nome }))]}
      />
      {algum && (
        <button type="button" className="controle" onClick={limpar}>
          Limpar filtros
        </button>
      )}
      {!carregando && (
        <span className="text-sm ml-auto" style={{ color: "var(--text-secondary)" }} aria-live="polite">
          {total === 1 ? "1 inscrição" : `${total} inscrições`}
          {sufixoTotal}
        </span>
      )}
    </div>
  );
}

export function Seletor({ rotulo, valor, opcoes, onMudar }: { rotulo: string; valor: string; opcoes: readonly { valor: string; nome: string }[]; onMudar: (v: string) => void }) {
  return (
    <label className="flex flex-col gap-0.5 text-xs font-semibold" style={{ color: "var(--text-muted)" }}>
      {rotulo}
      <select className="controle !py-1 !text-sm max-w-[16rem]" value={valor} onChange={(e) => onMudar(e.target.value)} style={{ fontWeight: 400 }}>
        {opcoes.map((o) => (
          <option key={o.valor || "todas"} value={o.valor}>
            {o.nome}
          </option>
        ))}
      </select>
    </label>
  );
}
