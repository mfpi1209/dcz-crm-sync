import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  acompanhar,
  type Conversa,
  type ConversaAberta,
  ErroIA,
  type Eu,
  type Execucao,
  ia,
  type Mensagem as Msg,
} from "./cliente";
import { Mensagem, type MensagemTela } from "./Mensagem";

/** Grupo cronológico da lista de conversas. Exportado para teste. */
export function grupoDaData(iso: string, agora = new Date()): string {
  const d = new Date(iso);
  const dia = (x: Date) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
  const dias = Math.round((dia(agora) - dia(d)) / 86400000);
  if (dias <= 0) return "Hoje";
  if (dias === 1) return "Ontem";
  if (dias < 7) return "Últimos 7 dias";
  if (dias < 30) return "Últimos 30 dias";
  return "Mais antigas";
}

const ORDEM_GRUPOS = ["Hoje", "Ontem", "Últimos 7 dias", "Últimos 30 dias", "Mais antigas"];

function ListaConversas({
  ativa,
  aoAbrir,
  aoNova,
  busca,
  setBusca,
}: {
  ativa: number | null;
  aoAbrir: (id: number) => void;
  aoNova: () => void;
  busca: string;
  setBusca: (s: string) => void;
}) {
  const qc = useQueryClient();
  const [buscaAtiva, setBuscaAtiva] = useState(busca);
  useEffect(() => {
    const t = setTimeout(() => setBuscaAtiva(busca), 300);
    return () => clearTimeout(t);
  }, [busca]);
  const q = useQuery({
    queryKey: ["ia-conversas", buscaAtiva],
    queryFn: ({ signal }) =>
      ia<{ conversas: Conversa[] }>(`/api/conversas?busca=${encodeURIComponent(buscaAtiva)}`, { signal }),
  });
  const [editando, setEditando] = useState<number | null>(null);
  const [titulo, setTitulo] = useState("");
  const [erro, setErro] = useState<string | null>(null);

  const grupos = useMemo(() => {
    const g: Record<string, Conversa[]> = {};
    for (const c of q.data?.conversas ?? []) (g[grupoDaData(c.atualizada_em)] ||= []).push(c);
    return ORDEM_GRUPOS.filter((n) => g[n]?.length).map((n) => [n, g[n]] as const);
  }, [q.data]);

  async function renomear(id: number) {
    const t = titulo.trim();
    setEditando(null);
    if (!t) return;
    try {
      await ia(`/api/conversas/${id}`, { method: "PATCH", corpo: { titulo: t } });
      qc.invalidateQueries({ queryKey: ["ia-conversas"] });
    } catch (e) {
      setErro((e as Error).message);
    }
  }

  async function excluir(c: Conversa) {
    if (!window.confirm(`Excluir a conversa "${c.titulo}"? Ela some do seu histórico.`)) return;
    try {
      await ia(`/api/conversas/${c.id}`, { method: "DELETE" });
      qc.invalidateQueries({ queryKey: ["ia-conversas"] });
      if (ativa === c.id) aoNova();
    } catch (e) {
      setErro((e as Error).message);
    }
  }

  return (
    <div className="flex flex-col gap-3 h-full min-h-0">
      <button type="button" className="controle controle-primario justify-center" onClick={aoNova}>
        <span className="material-symbols-outlined text-[18px]" aria-hidden>add</span>
        Nova conversa
      </button>
      <label className="intervalo w-full">
        <span className="material-symbols-outlined text-[18px] mr-1" aria-hidden>search</span>
        <input
          className="w-full"
          placeholder="Pesquisar no histórico"
          aria-label="Pesquisar no histórico"
          value={busca}
          onChange={(e) => setBusca(e.target.value)}
        />
      </label>
      {erro && <p role="alert" className="text-xs" style={{ color: "var(--negativo)" }}>{erro}</p>}
      <nav className="flex-1 min-h-0 overflow-y-auto pr-1" aria-label="Conversas">
        {q.isPending && <p className="text-xs" style={{ color: "var(--text-muted)" }}>Carregando…</p>}
        {q.isError && <p className="text-xs" style={{ color: "var(--negativo)" }}>{(q.error as Error).message}</p>}
        {q.data && !q.data.conversas.length && (
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {buscaAtiva ? "Nada encontrado." : "Nenhuma conversa ainda."}
          </p>
        )}
        {grupos.map(([nome, itens]) => (
          <div key={nome} className="mb-3">
            <p className="rotulo mb-1 px-1">{nome}</p>
            <ul className="flex flex-col gap-0.5">
              {itens.map((c) => (
                <li key={c.id} className={`conversa-item ${ativa === c.id ? "ativa" : ""}`}>
                  {editando === c.id ? (
                    <input
                      autoFocus
                      className="conversa-renomear"
                      aria-label="Novo título"
                      value={titulo}
                      maxLength={200}
                      onChange={(e) => setTitulo(e.target.value)}
                      onBlur={() => renomear(c.id)}
                      onKeyDown={(e) => {
                        if (e.key === "Enter") renomear(c.id);
                        if (e.key === "Escape") setEditando(null);
                      }}
                    />
                  ) : (
                    <button type="button" className="conversa-titulo" onClick={() => aoAbrir(c.id)} aria-current={ativa === c.id}>
                      {c.titulo}
                    </button>
                  )}
                  <span className="conversa-acoes">
                    <button
                      type="button"
                      className="botao-icone !w-7 !h-7"
                      aria-label={`Renomear ${c.titulo}`}
                      onClick={() => {
                        setEditando(c.id);
                        setTitulo(c.titulo);
                      }}
                    >
                      <span className="material-symbols-outlined text-[16px]">edit</span>
                    </button>
                    <button type="button" className="botao-icone !w-7 !h-7" aria-label={`Excluir ${c.titulo}`} onClick={() => excluir(c)}>
                      <span className="material-symbols-outlined text-[16px]">delete</span>
                    </button>
                  </span>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </nav>
    </div>
  );
}

const ROTULO_EVENTO = (t: string) => t;

export function Chat({ eu }: { eu: Eu }) {
  const qc = useQueryClient();
  const [ativa, setAtiva] = useState<number | null>(null);
  const [mensagens, setMensagens] = useState<MensagemTela[]>([]);
  const [texto, setTexto] = useState("");
  const [erro, setErro] = useState<string | null>(null);
  const [carregando, setCarregando] = useState(false);
  const [gaveta, setGaveta] = useState(false);
  const [busca, setBusca] = useState("");
  const execucao = useRef<{ run: string; ctrl: AbortController } | null>(null);
  const fim = useRef<HTMLDivElement>(null);
  const [gerando, setGerando] = useState(false);

  const atualizar = useCallback((id: number, mud: (m: MensagemTela) => MensagemTela) => {
    setMensagens((ms) => ms.map((m) => (m.id === id ? mud(m) : m)));
  }, []);

  useEffect(() => {
    fim.current?.scrollIntoView?.({ block: "end" });
  }, [mensagens]);

  useEffect(() => () => execucao.current?.ctrl.abort(), []);

  const seguir = useCallback(
    async function seguir(runId: string, msgId: number, conversaId: number, retomadas = 0): Promise<void> {
      execucao.current?.ctrl.abort();
      const ctrl = new AbortController();
      execucao.current = { run: runId, ctrl };
      setGerando(true);
      try {
        await acompanhar(
          runId,
          (ev) => {
            const d = ev.dados as Record<string, unknown>;
            if (ev.tipo === "delta") atualizar(msgId, (m) => ({ ...m, status: "gerando", conteudo: m.conteudo + String(d.t ?? "") }));
            else if (ev.tipo === "status") atualizar(msgId, (m) => ({ ...m, andamento: ROTULO_EVENTO(String(d.t ?? "")) }));
            else if (ev.tipo === "fontes") atualizar(msgId, (m) => ({ ...m, fontes: (d.fontes as Msg["fontes"]) || m.fontes }));
            else if (ev.tipo === "acoes") atualizar(msgId, (m) => ({ ...m, acoes: (d.acoes as Msg["acoes"]) || m.acoes }));
            else if (ev.tipo === "erro" || ev.tipo === "cancelada")
              atualizar(msgId, (m) => ({
                ...m,
                status: ev.tipo === "erro" ? "erro" : "cancelada",
                erro: String(d.erro ?? ""),
              }));
          },
          ctrl.signal,
        );
      } catch (e) {
        atualizar(msgId, (m) => ({ ...m, status: "erro", erro: (e as Error).message }));
      } finally {
        if (execucao.current?.run === runId) {
          execucao.current = null;
          setGerando(false);
          // a versão final (ids, fontes, ações, avaliação) vem do banco
          if (!ctrl.signal.aborted) {
            try {
              const c = await ia<ConversaAberta>(`/api/conversas/${conversaId}`);
              const alvo = c.mensagens.find((m) => m.id === msgId);
              const aindaGerando = !!alvo?.run_id && (alvo.status === "gerando" || alvo.status === "fila");
              if (aindaGerando && retomadas < 3 && ativaRef.current === conversaId && !execucao.current) {
                // A escuta acabou antes da resposta (rede ou fila de eventos): volta a escutar.
                // O stream é repetido do começo, então o texto parcial é zerado antes.
                atualizar(msgId, (m) => ({ ...m, status: "gerando", conteudo: "", erro: null }));
                void seguir(alvo.run_id!, msgId, conversaId, retomadas + 1);
              } else {
                setMensagens((ms) => (ms.length && ms[0] && ativaRef.current === conversaId ? c.mensagens : ms));
              }
            } catch {
              /* mantém o que já está na tela */
            }
            qc.invalidateQueries({ queryKey: ["ia-conversas"] });
          }
        }
      }
    },
    [atualizar, qc],
  );

  const ativaRef = useRef<number | null>(null);
  ativaRef.current = ativa;

  async function abrir(id: number) {
    execucao.current?.ctrl.abort();
    setGerando(false);
    setGaveta(false);
    setAtiva(id);
    setErro(null);
    setCarregando(true);
    try {
      const c = await ia<ConversaAberta>(`/api/conversas/${id}`);
      setMensagens(c.mensagens);
      const pendente = [...c.mensagens].reverse().find((m) => m.papel === "assistant" && (m.status === "gerando" || m.status === "fila"));
      if (pendente?.run_id) void seguir(pendente.run_id, pendente.id, id);
    } catch (e) {
      setErro((e as Error).message);
      setMensagens([]);
    } finally {
      setCarregando(false);
    }
  }

  function nova() {
    execucao.current?.ctrl.abort();
    setGerando(false);
    setAtiva(null);
    setMensagens([]);
    setErro(null);
    setGaveta(false);
  }

  async function enviar(pergunta: string) {
    const p = pergunta.trim();
    if (!p || gerando) return;
    setErro(null);
    let conversaId = ativa;
    try {
      if (conversaId === null) {
        const c = await ia<Conversa>("/api/conversas", { method: "POST", corpo: {} });
        conversaId = c.id;
        setAtiva(c.id);
        ativaRef.current = c.id;
      }
      const run = await ia<Execucao>(`/api/conversas/${conversaId}/mensagens`, { method: "POST", corpo: { texto: p } });
      setTexto("");
      const agora = new Date().toISOString();
      const base = { erro: null, run_id: null, criada_em: agora, oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null };
      setMensagens((ms) => [
        ...ms,
        { ...base, id: run.mensagem_usuario_id, papel: "user", status: "ok", conteudo: p },
        { ...base, id: run.mensagem_id, papel: "assistant", status: "fila", conteudo: "", run_id: run.run_id, andamento: "Na fila" },
      ]);
      qc.invalidateQueries({ queryKey: ["ia-conversas"] });
      void seguir(run.run_id, run.mensagem_id, conversaId);
    } catch (e) {
      const ei = e as ErroIA;
      setErro(ei.message);
      if (conversaId !== null) qc.invalidateQueries({ queryKey: ["ia-conversas"] });
    }
  }

  async function cancelar() {
    const ex = execucao.current;
    if (!ex) return;
    try {
      await ia(`/api/execucoes/${ex.run}/cancelar`, { method: "POST" });
    } catch (e) {
      setErro((e as Error).message);
    }
  }

  async function tentarDeNovo(m: MensagemTela) {
    if (ativa === null || gerando) return;
    setErro(null);
    try {
      const run = await ia<Execucao>(`/api/mensagens/${m.id}/tentar-de-novo`, { method: "POST" });
      const base = { erro: null, criada_em: new Date().toISOString(), oculta: false, fontes: [], acoes: [], sem_fundamento: false, avaliacao: null };
      setMensagens((ms) => [
        ...ms,
        { ...base, id: run.mensagem_id, papel: "assistant", status: "fila", conteudo: "", run_id: run.run_id, andamento: "Na fila" },
      ]);
      void seguir(run.run_id, run.mensagem_id, ativa);
    } catch (e) {
      setErro((e as Error).message);
    }
  }

  async function avaliar(m: MensagemTela, nota: 1 | -1) {
    let comentario = "";
    if (nota === -1) comentario = window.prompt("O que faltou ou estava errado? (opcional)") ?? "";
    try {
      await ia(`/api/mensagens/${m.id}/avaliacao`, { method: "POST", corpo: { nota, comentario } });
      atualizar(m.id, (x) => ({ ...x, avaliacao: nota }));
    } catch (e) {
      setErro((e as Error).message);
    }
  }

  const ultimaUsuario = [...mensagens].reverse().find((m) => m.papel === "user");

  return (
    <div className="chat-casca">
      <aside className={`chat-lista ${gaveta ? "aberta" : ""}`} aria-label="Histórico de conversas">
        <ListaConversas ativa={ativa} aoAbrir={abrir} aoNova={nova} busca={busca} setBusca={setBusca} />
      </aside>
      {gaveta && <button type="button" className="chat-fundo" aria-label="Fechar histórico" onClick={() => setGaveta(false)} />}
      <section className="chat-principal" aria-label="Conversa">
        <div className="flex items-center gap-2 lg:hidden mb-2">
          <button type="button" className="controle" onClick={() => setGaveta(true)}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>history</span>
            Conversas
          </button>
          <button type="button" className="controle" onClick={nova}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>add</span>
            Nova
          </button>
        </div>
        <div className="chat-mensagens" aria-live="polite">
          {carregando && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando a conversa…</p>}
          {!carregando && mensagens.length === 0 && (
            <div className="max-w-xl mx-auto text-center py-8">
              <span className="avatar-ia !w-12 !h-12 mx-auto" aria-hidden>
                <span className="material-symbols-outlined">smart_toy</span>
              </span>
              <p className="font-headline font-bold text-lg mt-3">Olá, {eu.usuario.nome.split(" ")[0]}! Como posso ajudar?</p>
              <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
                Respondo com os dados do painel, do CRM e da base de conhecimento que você pode ver.
                Não envio mensagens a clientes: sugiro o texto para você copiar.
              </p>
              <div className="grid sm:grid-cols-2 gap-2 mt-5">
                {eu.sugestoes.map((s) => (
                  <button key={s} type="button" className="sugestao" onClick={() => enviar(s)}>
                    {s}
                  </button>
                ))}
              </div>
            </div>
          )}
          <div className="flex flex-col gap-5">
            {mensagens.map((m) => (
              <Mensagem
                key={m.id}
                m={m}
                aoTentarDeNovo={m.id === mensagens[mensagens.length - 1]?.id && ultimaUsuario ? tentarDeNovo : undefined}
                aoAvaliar={avaliar}
              />
            ))}
          </div>
          <div ref={fim} />
        </div>
        {erro && (
          <p role="alert" className="erro-ia mb-2">
            <span className="material-symbols-outlined text-[18px]" aria-hidden>error</span>
            {erro}
          </p>
        )}
        <form
          className="chat-entrada"
          onSubmit={(e) => {
            e.preventDefault();
            void enviar(texto);
          }}
        >
          <textarea
            aria-label="Sua pergunta"
            placeholder="Pergunte sobre suas vendas, metas, cursos, preços ou processos…"
            value={texto}
            maxLength={8000}
            rows={Math.min(6, Math.max(1, texto.split("\n").length))}
            onChange={(e) => setTexto(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.shiftKey) {
                e.preventDefault();
                void enviar(texto);
              }
            }}
          />
          {gerando ? (
            <button type="button" className="controle" onClick={cancelar} aria-label="Parar a resposta">
              <span className="material-symbols-outlined text-[18px]" aria-hidden>stop_circle</span>
              Parar
            </button>
          ) : (
            <button type="submit" className="controle controle-primario" disabled={!texto.trim()} aria-label="Enviar">
              <span className="material-symbols-outlined text-[18px]" aria-hidden>send</span>
            </button>
          )}
        </form>
        <p className="text-[11px] mt-1 text-center" style={{ color: "var(--text-muted)" }}>
          O assistente pode errar. Confira números importantes no painel. Alterações no CRM sempre pedem sua confirmação.
        </p>
      </section>
    </div>
  );
}
