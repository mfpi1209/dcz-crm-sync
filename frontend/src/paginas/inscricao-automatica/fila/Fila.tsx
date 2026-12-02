import { useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";
import { chamar } from "../api";
import { chaves } from "../chaves";
import type { Job, RespostaFila } from "../tipos";
import { useAcoesJob } from "../ui/AcoesJob";
import { textoErro } from "../ui/formato";
import { useAdmin } from "../ui/papel";
import { useAcompanhamento } from "../ui/prova";
import { TabelaJobs } from "../ui/TabelaJobs";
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

  function mudarParam(chave: "status" | "q", valor: string) {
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

  const jobs = (lista.data?.ok ? lista.data.jobs : []).filter((j) => combina(j, busca));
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
        <TabelaJobs
          key={`${status}|${busca}`}
          jobs={jobs}
          acomp={acomp}
          carregando={lista.isPending}
          erro={erro}
          vazio={busca ? "Nenhuma inscrição bate com a busca." : undefined}
          acoes={acoes}
        />
      </section>

      <Retorno admin={admin} onAviso={mostrar} />

      {confirmacao}
      {toast}
    </div>
  );
}
