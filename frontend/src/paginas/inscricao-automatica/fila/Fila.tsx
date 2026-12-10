import { useQuery } from "@tanstack/react-query";
import { chamar } from "../api";
import { chaves } from "../chaves";
import type { RespostaFila } from "../tipos";
import { useAcoesJob } from "../ui/AcoesJob";
import { BarraFiltros, combina, FILTROS_FILA, passaNosFiltros, useFiltrosDaUrl } from "../ui/FiltrosJobs";
import { textoErro } from "../ui/formato";
import { useAdmin } from "../ui/papel";
import { useAcompanhamento } from "../ui/prova";
import { TabelaJobs } from "../ui/TabelaJobs";
import { usarAviso } from "../ui/usarAviso";
import { Retorno } from "./Retorno";

export {
  combina,
  CHAVES_FILTRO,
  FILTROS_FILA,
  FILTROS_PERIODO,
  FILTROS_RESULTADO,
  FILTROS_TRATATIVA,
  type FiltrosFila,
  formaDoJob,
  passaNosFiltros,
  poloDoJob,
} from "../ui/FiltrosJobs";

export function Fila() {
  const admin = useAdmin();
  const { mostrar, toast } = usarAviso();
  const { acoes, confirmacao } = useAcoesJob(mostrar);
  const acomp = useAcompanhamento();
  const { filtros, busca, status, mudar, limpar, algum } = useFiltrosDaUrl();

  const lista = useQuery({
    queryKey: chaves.fila(status),
    queryFn: () => chamar<RespostaFila>(`orq/fila?limite=300${status === "arquivados" ? "&arquivados=1" : status ? `&status=${encodeURIComponent(status)}` : ""}`),
    refetchInterval: 10_000,
  });

  const todos = lista.data?.ok ? lista.data.jobs : [];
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
                  onClick={() => mudar("status", f.valor)}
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
              onChange={(e) => mudar("q", e.target.value)}
              className="controle w-64"
              style={{ fontWeight: 400 }}
            />
          </div>
        </div>
        <BarraFiltros jobs={todos} filtros={filtros} mudar={mudar} limpar={() => limpar()} algum={algum} total={jobs.length} carregando={lista.isPending} />
        <TabelaJobs
          key={`${status}|${busca}|${Object.values(filtros).join("|")}`}
          jobs={jobs}
          acomp={acomp}
          carregando={lista.isPending}
          erro={erro}
          vazio={algum ? "Nenhuma inscrição bate com a busca e os filtros." : undefined}
          acoes={acoes}
        />
      </section>

      <Retorno admin={admin} onAviso={mostrar} />

      {confirmacao}
      {toast}
    </div>
  );
}
