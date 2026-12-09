import { useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";
import { chamar } from "../api";
import { chaves } from "../chaves";
import type { Job, RespostaFila } from "../tipos";
import { useAcoesJob } from "../ui/AcoesJob";
import { FORMA_CURTA, NOME_MOTOR, TRATATIVA, textoErro } from "../ui/formato";
import { useAdmin } from "../ui/papel";
import { type Acompanhamento, GRUPOS_RESULTADO, grupoDoResultado, useAcompanhamento } from "../ui/prova";
import { TabelaJobs, terminado } from "../ui/TabelaJobs";
import { usarAviso } from "../ui/usarAviso";
import { Retorno } from "./Retorno";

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

export interface FiltrosFila { tratativa: string; resultado: string; forma: string; periodo: string; motor: string }

export const FILTROS_RESULTADO = [{ valor: "", nome: "Todos" }, ...GRUPOS_RESULTADO.map(({ valor, nome }) => ({ valor, nome }))];

/** Forma de ingresso como aparece na tabela ("Vestibular Múltipla Escolha" → "Múltipla Escolha"). */
export const formaDoJob = (j: Job): string => {
  const f = j.resumo?.forma ?? "";
  return FORMA_CURTA[f] || f;
};

function inicioDoPeriodo(periodo: string, agora: Date): number | null {
  if (periodo === "hoje") return new Date(agora.getFullYear(), agora.getMonth(), agora.getDate()).getTime();
  if (periodo === "7d") return agora.getTime() - 7 * 86_400_000;
  if (periodo === "30d") return agora.getTime() - 30 * 86_400_000;
  return null;
}

/** Filtros do navegador: tratativa (pendente = terminada sem marcação), resultado (prova/matrícula), forma, período (recebida) e motor. */
export function passaNosFiltros(j: Job, f: FiltrosFila, agora = new Date(), acomp: Acompanhamento = { porJob: {}, ok: false }): boolean {
  if (f.resultado && grupoDoResultado(j, acomp) !== f.resultado) return false;
  if (f.tratativa) {
    const estado = j.tratativa?.estado && j.tratativa.estado !== "pendente" ? j.tratativa.estado : "";
    if (f.tratativa === "pendente" ? estado !== "" || !terminado(j) : estado !== f.tratativa) return false;
  }
  if (f.forma && formaDoJob(j) !== f.forma) return false;
  if (f.motor && (j.engine ?? "") !== f.motor) return false;
  const desde = inicioDoPeriodo(f.periodo, agora);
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

export function Fila() {
  const admin = useAdmin();
  const { mostrar, toast } = usarAviso();
  const { acoes, confirmacao } = useAcoesJob(mostrar);
  const acomp = useAcompanhamento();
  const [params, setParams] = useSearchParams();
  const status = params.get("status") ?? "";
  const busca = params.get("q") ?? "";
  const filtros: FiltrosFila = {
    tratativa: params.get("tratativa") ?? "",
    resultado: params.get("resultado") ?? "",
    forma: params.get("forma") ?? "",
    periodo: params.get("periodo") ?? "",
    motor: params.get("motor") ?? "",
  };
  const algumFiltro = Object.values(filtros).some(Boolean) || !!busca;

  function limparFiltros() {
    const novo = new URLSearchParams(params);
    for (const k of ["tratativa", "resultado", "forma", "periodo", "motor", "q"]) novo.delete(k);
    setParams(novo);
  }

  function mudarParam(chave: "status" | "q" | keyof FiltrosFila, valor: string) {
    const novo = new URLSearchParams(params);
    if (valor) novo.set(chave, valor);
    else novo.delete(chave);
    setParams(novo, { replace: chave === "q" });
  }

  const lista = useQuery({
    queryKey: chaves.fila(status),
    queryFn: () => chamar<RespostaFila>(`orq/fila?limite=300${status === "arquivados" ? "&arquivados=1" : status ? `&status=${encodeURIComponent(status)}` : ""}`),
    refetchInterval: 10_000,
  });

  const todos = lista.data?.ok ? lista.data.jobs : [];
  const formas = [...new Set(todos.map(formaDoJob).filter(Boolean))].sort((a, b) => a.localeCompare(b, "pt-BR"));
  if (filtros.forma && !formas.includes(filtros.forma)) formas.push(filtros.forma);
  const jobs = todos.filter((j) => combina(j, busca) && passaNosFiltros(j, filtros, new Date(), acomp));
  const erro = lista.error ? textoErro(lista.error) : lista.data && !lista.data.ok ? "Não consegui ler a fila." : null;

  return (
    <div className="flex flex-col gap-6">
      <section className="cartao p-5 flex flex-col gap-3" aria-label="Fila de inscrições">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Fila de inscrições</h3>
          <div className="flex items-center gap-2 flex-wrap">
            <div role="group" aria-label="Filtrar a fila" className="insa-seg flex-wrap">
              {FILTROS_FILA.map((f) => (
                <button
                  key={f.valor}
                  type="button"
                  className="insa-seg-item"
                  aria-pressed={f.valor === status}
                  onClick={() => mudarParam("status", f.valor)}
                >
                  {f.nome}
                </button>
              ))}
            </div>
            <input
              type="search"
              aria-label="Buscar por nome, CPF ou nº SIAA"
              placeholder="Buscar por nome, CPF ou nº SIAA"
              value={busca}
              onChange={(e) => mudarParam("q", e.target.value)}
              className="controle w-64"
              style={{ fontWeight: 400 }}
            />
          </div>
        </div>
        <div role="group" aria-label="Mais filtros" className="flex items-end gap-2 flex-wrap">
          <Seletor rotulo="Resultado" valor={filtros.resultado} onMudar={(v) => mudarParam("resultado", v)} opcoes={FILTROS_RESULTADO} />
          <Seletor rotulo="Tratativa" valor={filtros.tratativa} onMudar={(v) => mudarParam("tratativa", v)} opcoes={FILTROS_TRATATIVA} />
          <Seletor
            rotulo="Forma de ingresso"
            valor={filtros.forma}
            onMudar={(v) => mudarParam("forma", v)}
            opcoes={[{ valor: "", nome: "Todas" }, ...formas.map((f) => ({ valor: f, nome: f }))]}
          />
          <Seletor rotulo="Período" valor={filtros.periodo} onMudar={(v) => mudarParam("periodo", v)} opcoes={FILTROS_PERIODO} />
          <Seletor
            rotulo="Motor"
            valor={filtros.motor}
            onMudar={(v) => mudarParam("motor", v)}
            opcoes={[{ valor: "", nome: "Todos" }, ...Object.entries(NOME_MOTOR).map(([valor, nome]) => ({ valor, nome }))]}
          />
          {algumFiltro && (
            <button type="button" className="controle" onClick={limparFiltros}>
              Limpar filtros
            </button>
          )}
          {!lista.isPending && (
            <span className="text-sm ml-auto" style={{ color: "var(--text-secondary)" }} aria-live="polite">
              {jobs.length === 1 ? "1 inscrição" : `${jobs.length} inscrições`}
            </span>
          )}
        </div>
        <TabelaJobs
          key={`${status}|${busca}|${Object.values(filtros).join("|")}`}
          jobs={jobs}
          acomp={acomp}
          carregando={lista.isPending}
          erro={erro}
          vazio={algumFiltro ? "Nenhuma inscrição bate com a busca e os filtros." : undefined}
          acoes={acoes}
        />
      </section>

      <Retorno admin={admin} onAviso={mostrar} />

      {confirmacao}
      {toast}
    </div>
  );
}

function Seletor({ rotulo, valor, opcoes, onMudar }: { rotulo: string; valor: string; opcoes: readonly { valor: string; nome: string }[]; onMudar: (v: string) => void }) {
  return (
    <label className="flex flex-col gap-0.5 text-xs font-semibold" style={{ color: "var(--text-muted)" }}>
      {rotulo}
      <select className="controle !py-1 !text-sm" value={valor} onChange={(e) => onMudar(e.target.value)} style={{ fontWeight: 400 }}>
        {opcoes.map((o) => (
          <option key={o.valor || "todas"} value={o.valor}>
            {o.nome}
          </option>
        ))}
      </select>
    </label>
  );
}
