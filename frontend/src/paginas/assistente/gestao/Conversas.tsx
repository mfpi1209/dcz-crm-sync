import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { AnexosMensagem } from "../Anexos";
import { type AnexoPublico, ia, type Mensagem } from "../cliente";
import { linkSeguro, Markdown } from "../Markdown";
import { AvisoErro, Carregando, confirmar, dataHora, num, periodoDoMes, qs, Secao, Selo, SeletorPeriodo, Tabela, useNomeUsuario, Vazio, type Periodo } from "./comum";

/**
 * Aba Conversas (supervisão). Admin vê todas; coordenador, as da própria equipe. Abrir uma conversa
 * fica registrado na auditoria. Resposta cujo dado o supervisor não pode ver chega oculta.
 */

export interface ItemConversa {
  id: number;
  user_id: number;
  titulo: string;
  mensagens: number;
  atualizada_em: string;
  excluida: boolean;
}

export interface ConversaSupervisao {
  id: number;
  user_id: number;
  titulo: string;
  excluida: boolean;
  mensagens: Mensagem[];
}

interface Filtros extends Periodo {
  usuario: string;
  busca: string;
}

export function Conversas({ admin }: { admin: boolean }) {
  const [rascunho, setRascunho] = useState<Filtros>(() => ({ ...periodoDoMes(), usuario: "", busca: "" }));
  const [filtros, setFiltros] = useState<Filtros>(rascunho);
  const [aberta, setAberta] = useState<number | null>(null);
  const nome = useNomeUsuario(admin);

  const q = useQuery({
    queryKey: ["ia-supervisao", "conversas", filtros],
    queryFn: () =>
      ia<{ conversas: ItemConversa[]; escopo: string }>(
        `/api/supervisao/conversas${qs({ usuario: filtros.usuario, de: filtros.de, ate: filtros.ate, busca: filtros.busca.trim() })}`,
      ),
  });

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <form
        className="flex flex-wrap gap-2 items-end"
        aria-label="Filtros das conversas"
        onSubmit={(e) => {
          e.preventDefault();
          setFiltros({ ...rascunho });
        }}
      >
        <SeletorPeriodo valor={rascunho} onChange={(p) => setRascunho({ ...rascunho, ...p })} />
        <input
          className="controle font-normal w-32"
          placeholder="Id do usuário"
          aria-label="Id do usuário"
          inputMode="numeric"
          value={rascunho.usuario}
          onChange={(e) => setRascunho({ ...rascunho, usuario: e.target.value.replace(/\D/g, "") })}
        />
        <input
          className="controle font-normal w-56 max-w-full"
          placeholder="Buscar no título ou nas mensagens"
          aria-label="Buscar"
          maxLength={200}
          value={rascunho.busca}
          onChange={(e) => setRascunho({ ...rascunho, busca: e.target.value })}
        />
        <button type="submit" className="controle controle-primario">
          <span className="material-symbols-outlined text-[18px]" aria-hidden>search</span>
          Buscar
        </button>
      </form>

      {aberta !== null && (
        <DetalheConversa
          id={aberta}
          admin={admin}
          nome={nome}
          aoFechar={() => setAberta(null)}
        />
      )}

      <Secao titulo="Conversas" icone="forum" acoes={q.data ? <span className="text-xs" style={{ color: "var(--text-muted)" }}>Escopo: {q.data.escopo === "total" ? "todas" : "sua equipe"}</span> : null}>
        {q.isPending && <div className="px-5"><Carregando /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !q.data.conversas.length && <Vazio texto="Nenhuma conversa no período." />}
        {q.data && q.data.conversas.length > 0 && (
          <Tabela rotulo="Conversas" alturaMax="520px">
            <thead>
              <tr>
                <th className="text-left">Conversa</th>
                <th className="text-left">Usuário</th>
                <th className="text-right">Mensagens</th>
                <th className="text-left">Atualizada</th>
              </tr>
            </thead>
            <tbody>
              {q.data.conversas.map((c) => (
                <tr key={c.id}>
                  <td className="min-w-[200px]">
                    <button type="button" className="text-left hover:underline font-medium" style={{ color: "var(--primary)" }} onClick={() => setAberta(c.id)}>
                      {c.titulo || `Conversa #${c.id}`}
                    </button>{" "}
                    {c.excluida && <Selo>Excluída pelo usuário</Selo>}
                  </td>
                  <td className="whitespace-nowrap">{nome(c.user_id)}</td>
                  <td className="text-right tabular-nums">{num(c.mensagens)}</td>
                  <td className="whitespace-nowrap">{dataHora(c.atualizada_em)}</td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
    </div>
  );
}

function DetalheConversa({ id, admin, nome, aoFechar }: { id: number; admin: boolean; nome: (id: number) => string; aoFechar: () => void }) {
  const qc = useQueryClient();
  const q = useQuery({
    queryKey: ["ia-supervisao", "conversa", id],
    queryFn: () => ia<ConversaSupervisao>(`/api/supervisao/conversas/${id}`),
    staleTime: Infinity, // cada abertura vira um registro na auditoria; não recarrega sozinho
  });
  const excluir = useMutation({
    mutationFn: () => ia(`/api/admin/conversas/${id}`, { method: "DELETE" }),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ["ia-supervisao", "conversas"] });
      qc.removeQueries({ queryKey: ["ia-supervisao", "conversa", id] });
      aoFechar();
    },
  });
  // Só admin apaga anexo antes do prazo. A conversa não é relida (cada leitura vai para a auditoria):
  // o anexo vira "expirado" no que já está na tela.
  const apagarAnexo = useMutation({
    mutationFn: (a: AnexoPublico) => ia(`/api/supervisao/anexos/${encodeURIComponent(a.id)}`, { method: "DELETE" }),
    onSuccess: (_r, a) => {
      qc.setQueryData<ConversaSupervisao>(["ia-supervisao", "conversa", id], (d) =>
        d
          ? {
              ...d,
              mensagens: d.mensagens.map((m) =>
                m.anexos?.some((x) => x.id === a.id) ? { ...m, anexos: m.anexos.map((x) => (x.id === a.id ? { ...x, expirado: true } : x)) } : m,
              ),
            }
          : d,
      );
    },
  });
  const aoApagarAnexo = admin
    ? (a: AnexoPublico) => {
        if (confirmar(`Apagar o anexo "${a.nome}" agora? O arquivo e o texto lido dele somem e não dá para desfazer; fica registrado na auditoria.`))
          apagarAnexo.mutate(a);
      }
    : undefined;

  return (
    <section className="cartao p-5 flex flex-col gap-4" aria-label="Conversa aberta">
      <div className="flex flex-wrap items-start gap-2">
        <div className="mr-auto min-w-0">
          <h3 className="text-base font-semibold break-words">{q.data?.titulo || `Conversa #${id}`}</h3>
          {q.data && (
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              De {nome(q.data.user_id)} · {q.data.mensagens.length} mensagem(ns)
              {q.data.excluida ? " · excluída pelo usuário" : ""} · a visualização fica na auditoria
            </p>
          )}
        </div>
        {admin && (
          <button
            type="button"
            className="botao-texto"
            style={{ color: "var(--negativo)" }}
            disabled={excluir.isPending}
            onClick={() => {
              if (confirmar("Excluir esta conversa definitivamente? Não dá para desfazer; fica registrado na auditoria.")) excluir.mutate();
            }}
          >
            <span className="material-symbols-outlined text-[18px]" aria-hidden>delete_forever</span>
            Excluir definitivamente
          </button>
        )}
        <button type="button" className="botao-icone" aria-label="Fechar conversa" onClick={aoFechar}>
          <span className="material-symbols-outlined" aria-hidden>close</span>
        </button>
      </div>
      {excluir.isError && <AvisoErro erro={excluir.error} />}
      {apagarAnexo.isError && <AvisoErro erro={apagarAnexo.error} />}
      {q.isPending && <Carregando />}
      {q.isError && <AvisoErro erro={q.error} />}
      {q.data && (
        <ol className="flex flex-col gap-3">
          {q.data.mensagens.map((m) => (
            <MensagemSupervisao key={m.id} m={m} aoApagarAnexo={aoApagarAnexo} />
          ))}
        </ol>
      )}
    </section>
  );
}

const STATUS_MSG: Record<string, string> = {
  ok: "",
  gerando: "Gerando",
  erro: "Erro",
  cancelada: "Cancelada",
  fila: "Na fila",
};

function MensagemSupervisao({ m, aoApagarAnexo }: { m: Mensagem; aoApagarAnexo?: (a: AnexoPublico) => void }) {
  const usuario = m.papel === "user";
  return (
    <li
      className="rounded-xl p-3 border text-sm flex flex-col gap-2"
      style={{ borderColor: "var(--border-subtle)", background: usuario ? "var(--primary-light)" : "var(--bg-elevated)" }}
      aria-label={usuario ? "Mensagem do usuário" : "Resposta do assistente"}
    >
      <div className="flex flex-wrap items-center gap-2 text-xs" style={{ color: "var(--text-muted)" }}>
        <span className="font-semibold" style={{ color: "var(--text-secondary)" }}>{usuario ? "Usuário" : "Assistente"}</span>
        <span>{dataHora(m.criada_em)}</span>
        {STATUS_MSG[m.status] && <Selo cor={m.status === "erro" ? "negativo" : "neutro"}>{STATUS_MSG[m.status]}</Selo>}
        {m.sem_fundamento && <Selo cor="aviso">Sem fundamento</Selo>}
        {m.avaliacao === 1 && <Selo cor="positivo">Avaliação positiva</Selo>}
        {m.avaliacao === -1 && <Selo cor="negativo">Avaliação negativa</Selo>}
      </div>

      {m.oculta ? (
        <p className="italic flex items-center gap-1" style={{ color: "var(--text-muted)" }}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>visibility_off</span>
          Conteúdo oculto: permissão revogada
        </p>
      ) : usuario ? (
        <div className="whitespace-pre-wrap break-words">{m.conteudo}</div>
      ) : (
        <div className="min-w-0 break-words">
          <Markdown texto={m.conteudo} />
        </div>
      )}

      {usuario && m.anexos && m.anexos.length > 0 && <AnexosMensagem anexos={m.anexos} aoApagar={aoApagarAnexo} />}

      {m.erro && <p style={{ color: "var(--negativo)" }}>Erro: {m.erro}</p>}

      {!usuario && m.fontes?.length > 0 && (
        <div className="text-xs">
          <span className="rotulo">Fontes: </span>
          {m.fontes.map((f, i) => (
            <span key={i} className="mr-2">
              {f.link && linkSeguro(f.link) ? (
                <a href={linkSeguro(f.link) ?? undefined} target="_blank" rel="noreferrer noopener" className="underline" style={{ color: "var(--primary)" }}>
                  {f.titulo}
                </a>
              ) : (
                f.titulo
              )}
              {f.versao ? ` (v${f.versao})` : ""}
            </span>
          ))}
        </div>
      )}

      {!usuario && m.ferramentas && m.ferramentas.length > 0 && (
        <div className="text-xs flex flex-wrap gap-1 items-center">
          <span className="rotulo mr-1">Ferramentas:</span>
          {m.ferramentas.map((f, i) => (
            <Selo key={i} cor={f.status === "ok" || f.status === "proposta" ? "positivo" : "negativo"}>
              {f.nome} · {f.status} · {num(f.ms)} ms
            </Selo>
          ))}
        </div>
      )}

      {!usuario && (m.modelo || m.latencia_ms || m.tokens_entrada || m.tokens_saida) ? (
        <p className="text-[11px]" style={{ color: "var(--text-muted)" }}>
          {m.modelo ? `Modelo ${m.modelo}` : "Modelo —"} · {num(m.tokens_entrada)} tokens de entrada · {num(m.tokens_saida)} de saída
          {m.latencia_ms ? ` · ${num(m.latencia_ms)} ms` : ""}
        </p>
      ) : null}
    </li>
  );
}

