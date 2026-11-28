import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api, SEM_PERMISSAO } from "../api";
import { useMe } from "../me";
import { AgendaEditor } from "./conexao-siaa/AgendaEditor";
import { API, Caixa, Dica, escrever, mensagem } from "./conexao-siaa/comum";
import { Diagnostico } from "./conexao-siaa/Diagnostico";
import { ha } from "./conexao-siaa/formato";
import { Historico } from "./conexao-siaa/Historico";
import { Incidentes } from "./conexao-siaa/Incidentes";
import { Renovacao } from "./conexao-siaa/Renovacao";
import { AgendaResumo, ForaDaAgenda, Modulos, PausaManual, Worker } from "./conexao-siaa/Resumo";
import type {
  Execucao,
  Incidentes as DadosIncidentes,
  ItemHistorico,
  Pagina,
  StatusConexao,
  StatusRenovacao,
} from "./conexao-siaa/tipos";

/**
 * Conexão SIAA (página `conexao_siaa`, só admin). Mesmas rotas e regras da tela antiga
 * (templates/partials/_conexao_siaa.html + static/js/conexao_siaa.js); routes/conexao_siaa.py não muda.
 *
 * Só lê o que o keepalive registrou; o polling (30 s, parado com a aba escondida e ao sair da
 * tela) nunca escreve. Escritas (pausa, agenda, renovação) só por clique, com o confirm() da antiga.
 */

/** Mesmo intervalo da antiga (CS_POLL_MS). */
export const POLL_MS = 30000;

const CHAVE = "conexao-siaa";

export function ConexaoSiaa() {
  const me = useMe();
  if (me.isPending) {
    return <p className="py-16 text-center text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</p>;
  }
  // Só admin (o servidor também confere): o modo comum não chama nenhuma rota desta tela.
  if (me.data?.role !== "admin") {
    return (
      <div className="max-w-xl">
        <Caixa tom="bad" papel="alert">
          {SEM_PERMISSAO}
        </Caixa>
      </div>
    );
  }
  return <Painel />;
}

function usePaginado<T>(chave: unknown[], url: (antes: string | null) => string) {
  return useInfiniteQuery({
    queryKey: chave,
    queryFn: ({ pageParam, signal }) => api<Pagina<T>>(url(pageParam), { signal }),
    initialPageParam: null as string | null,
    getNextPageParam: (ultima) => ultima.proximo_antes || undefined,
    // Quem clicou em "Carregar mais" está lendo eventos antigos: o polling deixa a lista quieta.
    refetchInterval: (q) => (q.state.data && q.state.data.pages.length > 1 ? false : POLL_MS),
  });
}

/**
 * Bolinha + "Atualizado há…": o único texto que anda de 1 em 1 s (o csRenderFresh da antiga).
 * Fica isolado para o relógio não re-renderizar as tabelas da tela.
 */
function Frescor({ okEm, erro }: { okEm: number; erro: boolean }) {
  const [agora, setAgora] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setAgora(Date.now()), 1000);
    return () => clearInterval(t);
  }, []);
  let texto: string;
  if (!okEm) texto = erro ? "Sem leitura" : "Carregando…";
  else texto = (erro ? "Falha na última leitura. Última boa: " : "Atualizado ") + ha(new Date(okEm).toISOString(), agora);
  const cor = erro ? "var(--danger)" : okEm ? "var(--positivo)" : "var(--text-muted)";
  return (
    <>
      <span className="w-2 h-2 rounded-full" style={{ background: cor }} aria-hidden />
      <span>{texto}</span>
    </>
  );
}

function Painel() {
  const cliente = useQueryClient();
  // Os demais "há …" usam a hora da renderização: andam a cada releitura (polling), como na antiga.
  const agora = Date.now();

  const statusQ = useQuery({
    queryKey: [CHAVE, "status"],
    queryFn: ({ signal }) => api<StatusConexao>(`${API}/status`, { signal }),
    refetchInterval: POLL_MS,
  });
  const incQ = useQuery({
    queryKey: [CHAVE, "incidentes"],
    queryFn: ({ signal }) => api<DadosIncidentes>(`${API}/incidentes`, { signal }),
    refetchInterval: POLL_MS,
  });
  const renovQ = useQuery({
    queryKey: [CHAVE, "renovacao-status"],
    queryFn: ({ signal }) => api<StatusRenovacao>(`${API}/renovacao/status`, { signal }),
    refetchInterval: POLL_MS,
  });

  const [hModulo, setHModulo] = useState("");
  const [hLimite, setHLimite] = useState("50");
  const chaveHist = [CHAVE, "historico", hModulo, hLimite];
  const histQ = usePaginado<ItemHistorico>(chaveHist, (antes) => {
    const q = new URLSearchParams();
    if (hModulo) q.set("modulo", hModulo);
    q.set("limite", hLimite);
    if (antes) q.set("antes", antes);
    return `${API}/historico?${q.toString()}`;
  });

  const [eLimite, setELimite] = useState("25");
  const chaveExec = [CHAVE, "execucoes", eLimite];
  const execQ = usePaginado<Execucao>(chaveExec, (antes) => {
    const q = new URLSearchParams();
    q.set("limite", eLimite);
    if (antes) q.set("antes", antes);
    return `${API}/renovacao/execucoes?${q.toString()}`;
  });

  // Recargas pedidas pela tela: só as consultas desta tela, cada uma pela chave exata.
  // resetQueries volta a lista à 1ª página (como o "Recarregar" da antiga).
  const recarregarExecucoes = () => cliente.resetQueries({ queryKey: chaveExec, exact: true });
  const recarregarRenovacao = () => Promise.all([renovQ.refetch(), recarregarExecucoes()]);
  const recarregarStatus = async () => (await statusQ.refetch()).data;

  function atualizar() {
    void statusQ.refetch();
    void incQ.refetch();
    void cliente.resetQueries({ queryKey: chaveHist, exact: true });
    void recarregarRenovacao();
  }

  // ── Pausa manual ──
  const [motivo, setMotivo] = useState("");
  const [msgPausa, setMsgPausa] = useState("");
  const [pausando, setPausando] = useState(false);
  async function alternarPausa(ativar: boolean) {
    const st = statusQ.data;
    if (!st || pausando) return;
    const p = st.pausa_manual || ({} as StatusConexao["pausa_manual"]);
    const m = ativar ? motivo.trim() : "";
    if (m.length > 200) {
      setMsgPausa("Motivo: no máximo 200 caracteres.");
      return;
    }
    const texto = ativar
      ? "Ativar a pausa manual? As verificações periódicas do SIAA serão suspensas até você desativar."
      : "Desativar a pausa manual? O keepalive faz uma verificação imediata e retoma o ritmo normal.";
    if (!window.confirm(texto)) return;
    setPausando(true);
    const r = await escrever("POST", "/pausa-manual", { ativa: ativar, motivo: m, versao: p.versao });
    setPausando(false);
    if (r.status === 409) setMsgPausa("Outra pessoa alterou a pausa manual. Os dados foram recarregados; confira e tente de novo.");
    else if (r.status !== 200 || !r.dados || !r.dados.ok) setMsgPausa(r.erro || "Não foi possível alterar a pausa manual.");
    else {
      setMsgPausa("");
      setMotivo("");
    }
    await statusQ.refetch();
  }

  const st = statusQ.data;
  const hist = histQ.data?.pages.flatMap((p) => p.itens) ?? [];
  const execs = execQ.data?.pages.flatMap((p) => p.itens) ?? [];

  return (
    <div className="flex flex-col gap-4 max-w-7xl">
      <section className="flex flex-wrap items-center justify-between gap-3" aria-label="Leitura">
        <Dica className="max-w-[70ch]">
          Estado da sessão do SIAA como o keepalive a registrou. Esta página só lê o que já foi registrado: não dispara consulta ao SIAA.
        </Dica>
        <div className="flex items-center gap-2 text-xs ml-auto" style={{ color: "var(--text-muted)" }}>
          <Frescor okEm={statusQ.dataUpdatedAt} erro={statusQ.isError} />
          <button type="button" className="controle" title="Reler o estado registrado" onClick={atualizar}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>
              refresh
            </span>
            Atualizar
          </button>
        </div>
      </section>

      {statusQ.error && (
        <Caixa tom="bad" papel="alert">
          {mensagem(statusQ.error, "Não foi possível ler o status.")}
        </Caixa>
      )}

      {st ? (
        <>
          <Modulos st={st} agora={agora} />
          <div className="grid gap-4 grid-cols-1 xl:grid-cols-3">
            <Worker st={st} agora={agora} />
            <AgendaResumo st={st} agora={agora} />
            <PausaManual st={st} motivo={motivo} onMotivo={setMotivo} onAlternar={alternarPausa} msg={msgPausa} enviando={pausando} />
          </div>
        </>
      ) : (
        !statusQ.error && <div className="cartao p-5 py-7 text-center text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</div>
      )}

      <Incidentes d={incQ.data} erro={incQ.error ? mensagem(incQ.error, "Não foi possível ler os incidentes.") : null} agora={agora} />

      <Renovacao
        s={renovQ.data}
        erro={renovQ.error ? mensagem(renovQ.error, "Não foi possível ler a renovação automática.") : null}
        agora={agora}
        onRecarregar={recarregarRenovacao}
        execucoes={{
          itens: execs,
          temMais: !!execQ.hasNextPage,
          carregando: execQ.isPending,
          carregandoMais: execQ.isFetchingNextPage,
          erro: execQ.error && !execQ.data ? mensagem(execQ.error, "Não foi possível ler as renovações.") : null,
          limite: eLimite,
          onLimite: setELimite,
          onMais: () => void execQ.fetchNextPage(),
        }}
      />

      {st && <ForaDaAgenda st={st} />}
      {st && <AgendaEditor agendaAtual={st.agenda} recarregarStatus={recarregarStatus} />}

      <Diagnostico />

      <Historico
        h={{
          itens: hist,
          temMais: !!histQ.hasNextPage,
          carregando: histQ.isPending,
          carregandoMais: histQ.isFetchingNextPage,
          erro: histQ.error && !histQ.data ? mensagem(histQ.error, "Não foi possível ler o histórico.") : null,
          modulo: hModulo,
          limite: hLimite,
          onModulo: setHModulo,
          onLimite: setHLimite,
          onMais: () => void histQ.fetchNextPage(),
        }}
      />
    </div>
  );
}
