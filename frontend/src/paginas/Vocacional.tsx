import { useCallback, useEffect, useRef, useState } from "react";
import { apiResposta } from "../api";
import { type Dados, type Campanha, type Evento, type Lead, type Sessao, precisaRecarregar } from "./vocacional/calculo";
import { type Filtros, PaginaCanal, PaginaCursos, PaginaFunil, PaginaLeads, PaginaQuiz, PaginaStatus, PaginaTrafego } from "./vocacional/Paginas";
import { type PeriodoEscolhido, SeletorPeriodo, periodoInicial } from "./vocacional/Periodo";

/**
 * Vocacional (página `vocacional`). Desde 03/12/2026 lê pelo servidor (`routes/vocacional.py`): o navegador não tem
 * mais chave do Supabase, e a chave do quiz (secreta) fica só no .env.
 * - ao abrir, lê `sessoes`, `eventos`, `leads` (quiz; `created_at >= início do período` quando o período tem início)
 *   e `campanhas` (`campanhas_meta`, todas as linhas), em páginas de 1000 linhas por `GET /api/vocacional/pagina`;
 * - as três do quiz numa fila e as campanhas noutra, em paralelo: no máximo 2 threads do servidor por vez (são só 4);
 * - trocar de aba ou de filtro não busca de novo; trocar o período só busca de novo se o início ficar mais antigo
 *   do que o já carregado (ou virar "Tudo");
 * - "Atualizar" refaz as leituras. Não grava nada. Sem atualização periódica.
 */
export const TAMANHO_PAGINA = 1000;
export type TabelaVocacional = "sessoes" | "eventos" | "leads" | "campanhas";

/** Endereço de uma página de leitura no servidor. */
export const urlLeitura = (tabela: TabelaVocacional, desde: Date | null, offset: number) => {
  const q = new URLSearchParams({ tabela, offset: String(offset) });
  if (desde && tabela !== "campanhas") q.set("desde", desde.toISOString());
  return `/api/vocacional/pagina?${q.toString()}`;
};

async function lerTabela<T>(tabela: TabelaVocacional, desde: Date | null, sinal: AbortSignal): Promise<T[]> {
  const todas: T[] = [];
  let offset = 0;
  for (;;) {
    const r = await apiResposta(urlLeitura(tabela, desde, offset), { signal: sinal });
    const pagina: unknown = await r.json();
    if (!Array.isArray(pagina)) throw new Error(`Erro ao buscar ${tabela}: resposta inesperada`);
    todas.push(...(pagina as T[]));
    if (pagina.length < TAMANHO_PAGINA) break;
    offset += TAMANHO_PAGINA;
  }
  return todas;
}

async function carregarDados(inicio: Date | null, sinal: AbortSignal): Promise<Dados> {
  const quiz = async () => {
    const sessoes = await lerTabela<Sessao>("sessoes", inicio, sinal);
    const eventos = await lerTabela<Evento>("eventos", inicio, sinal);
    const leads = await lerTabela<Lead>("leads", inicio, sinal);
    return { sessoes, eventos, leads };
  };
  const [q, campanhas] = await Promise.all([quiz(), lerTabela<Campanha>("campanhas", null, sinal)]);
  return { ...q, campanhas };
}

const ABAS = [
  { id: "funil", rotulo: "Visão geral do funil" },
  { id: "trafego", rotulo: "Análise de tráfego" },
  { id: "quiz", rotulo: "Comportamento no quiz" },
  { id: "leads", rotulo: "Conversão de leads" },
  { id: "cursos", rotulo: "Interesse em cursos" },
  { id: "canal", rotulo: "Funil por canal" },
  { id: "status", rotulo: "Status comercial" },
] as const;
type AbaId = (typeof ABAS)[number]["id"];

const PAGINAS = { funil: PaginaFunil, trafego: PaginaTrafego, quiz: PaginaQuiz, leads: PaginaLeads, cursos: PaginaCursos, canal: PaginaCanal, status: PaginaStatus };

export function Vocacional() {
  const [aba, setAba] = useState<AbaId>("funil");
  const [periodo, setPeriodo] = useState<PeriodoEscolhido>(() => periodoInicial());
  const [filtros, setFiltros] = useState<Filtros>({ fonte: "", campanha: "", categoria: "" });
  const [dados, setDados] = useState<Dados | null>(null);
  // Desde quando os dados carregados valem: null = tudo; undefined = ainda não carregou.
  const [desde, setDesde] = useState<Date | null | undefined>(undefined);
  const [carregando, setCarregando] = useState(true);
  const [erro, setErro] = useState<string | null>(null);
  const ctrl = useRef<AbortController | null>(null);
  const rodada = useRef(0);

  const carregar = useCallback((inicio: Date | null) => {
    ctrl.current?.abort();
    const c = new AbortController();
    ctrl.current = c;
    const minha = ++rodada.current;
    setCarregando(true);
    setErro(null);
    carregarDados(inicio, c.signal).then(
      (d) => {
        if (minha !== rodada.current) return;
        setDados(d);
        setDesde(inicio);
        setCarregando(false);
      },
      (e: unknown) => {
        if (minha !== rodada.current || c.signal.aborted) return;
        setErro(e instanceof Error ? e.message : String(e));
        setCarregando(false);
      },
    );
  }, []);

  useEffect(() => {
    carregar(periodo.faixa.inicio);
    return () => {
      rodada.current++;
      ctrl.current?.abort();
    };
    // Só ao abrir: as demais leituras saem por clique (Aplicar, Atualizar).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  function aplicar(p: PeriodoEscolhido) {
    setPeriodo(p);
    if (precisaRecarregar(p.faixa.inicio, desde)) carregar(p.faixa.inicio);
  }

  const Pagina = PAGINAS[aba];

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="max-w-full overflow-x-auto">
          <div className="segmentado" role="group" aria-label="Visões do Vocacional">
            {ABAS.map((a) => (
              <button key={a.id} type="button" aria-pressed={aba === a.id} onClick={() => setAba(a.id)} className="whitespace-nowrap">
                {a.rotulo}
              </button>
            ))}
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <SeletorPeriodo periodo={periodo} desativado={!dados} aoAplicar={aplicar} />
          <button type="button" className="controle" disabled={carregando} onClick={() => carregar(periodo.faixa.inicio)}>
            <span className="material-symbols-outlined" style={{ fontSize: 18 }} aria-hidden>refresh</span>
            {carregando ? "Carregando…" : "Atualizar"}
          </button>
        </div>
      </div>
      {erro && (
        <div className="caixa-aviso" data-tom="bad" role="alert">
          <p className="font-semibold">Erro ao carregar dados</p>
          <p>{erro}</p>
        </div>
      )}
      {!dados && carregando && (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando…
        </p>
      )}
      {dados && <Pagina dados={dados} faixa={periodo.faixa} filtros={filtros} aoFiltrar={(f) => setFiltros((x) => ({ ...x, ...f }))} />}
    </div>
  );
}
