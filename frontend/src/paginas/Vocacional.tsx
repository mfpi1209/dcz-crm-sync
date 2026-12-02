import { useCallback, useEffect, useRef, useState } from "react";
import { type Dados, type Campanha, type Evento, type Lead, type Sessao, precisaRecarregar } from "./vocacional/calculo";
import { type Filtros, PaginaCanal, PaginaCursos, PaginaFunil, PaginaLeads, PaginaQuiz, PaginaStatus, PaginaTrafego } from "./vocacional/Paginas";
import { type PeriodoEscolhido, SeletorPeriodo, periodoInicial } from "./vocacional/Periodo";

/**
 * Vocacional (página `vocacional`). Mesmo fluxo da tela antiga (templates/partials/_vocacional.html): não passa pelo Flask,
 * lê direto de dois projetos do Supabase com a chave pública (publishable, a mesma que ia no HTML da tela antiga; só lê):
 * - ao abrir, quatro leituras em paralelo, em páginas de 1000 linhas (`select=*&limit=1000&offset=N&order=...`):
 *   `vocacional_sessions`, `vocacional_events` e `vocacional_leads` (projeto do quiz; `created_at >= início do período`
 *   quando o período tem início) e `campanhas_meta` (projeto de campanhas; todas as linhas, ordem `data_criacao`);
 * - trocar de aba ou de filtro não busca de novo; trocar o período só busca de novo se o início ficar mais antigo
 *   do que o já carregado (ou virar "Tudo");
 * - "Atualizar" refaz as quatro leituras (na antiga, entrar de novo na tela). Não grava nada. Sem atualização periódica.
 */
export const VOC_URL_QUIZ = "https://rpasqowtwtwnxsbaexsb.supabase.co";
// Chave pública (publishable, equivalente à anon: só leitura). Sem `service_role`.
const VOC_CHAVE_QUIZ = "sb_publishable_v6thTQCJOfhSVT84xrvMtA_sK-Ob9sm";
export const VOC_URL_CAMPANHAS = "https://vtlbndvcgajcoajhcnnx.supabase.co";
const VOC_CHAVE_CAMPANHAS = "sb_publishable_sW0h7aqgrjiwqGqKpawm4g_FuMi5xU_";
const TAMANHO_PAGINA = 1000;

/** Endereço de uma página de leitura, igual ao da antiga. */
export const urlLeitura = (base: string, tabela: string, filtro: string, ordem: string, offset: number) =>
  `${base}/rest/v1/${tabela}?select=${encodeURIComponent("*")}${filtro}&limit=${TAMANHO_PAGINA}&offset=${offset}&order=${ordem}`;

async function lerTabela<T>(base: string, chave: string, tabela: string, filtro: string, ordem: string, sinal: AbortSignal): Promise<T[]> {
  const todas: T[] = [];
  let offset = 0;
  for (;;) {
    const r = await fetch(urlLeitura(base, tabela, filtro, ordem, offset), { headers: { apikey: chave, Authorization: `Bearer ${chave}` }, signal: sinal });
    if (!r.ok) throw new Error(`Erro ao buscar ${tabela}: ${r.status}`);
    const pagina: unknown = await r.json();
    if (!Array.isArray(pagina)) throw new Error(`Erro ao buscar ${tabela}: resposta inesperada`);
    todas.push(...(pagina as T[]));
    if (pagina.length < TAMANHO_PAGINA) break;
    offset += TAMANHO_PAGINA;
  }
  return todas;
}

async function carregarDados(inicio: Date | null, sinal: AbortSignal): Promise<Dados> {
  const filtro = inicio ? `&created_at=gte.${encodeURIComponent(inicio.toISOString())}` : "";
  const [sessoes, eventos, leads, campanhas] = await Promise.all([
    lerTabela<Sessao>(VOC_URL_QUIZ, VOC_CHAVE_QUIZ, "vocacional_sessions", filtro, "created_at.asc", sinal),
    lerTabela<Evento>(VOC_URL_QUIZ, VOC_CHAVE_QUIZ, "vocacional_events", filtro, "created_at.asc", sinal),
    lerTabela<Lead>(VOC_URL_QUIZ, VOC_CHAVE_QUIZ, "vocacional_leads", filtro, "created_at.asc", sinal),
    lerTabela<Campanha>(VOC_URL_CAMPANHAS, VOC_CHAVE_CAMPANHAS, "campanhas_meta", "", "data_criacao.asc", sinal),
  ]);
  return { sessoes, eventos, leads, campanhas };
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
