import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { ia } from "../cliente";
import { AvisoErro, Carregando, dataHora, Selo, useNomeUsuario, Vazio, type CorSelo } from "./comum";

/** Aba Lacunas: perguntas que a base não respondeu bem. Resolver (com o documento), ignorar ou reabrir. */

export interface Lacuna {
  id: number;
  user_id: number;
  conversation_id: number | null;
  question: string;
  reason: "sem_fundamento" | "avaliacao_negativa" | "busca_vazia";
  detail: string;
  status: StatusLacuna;
  created_at: string;
  resolved_doc_id: number | null;
}

type StatusLacuna = "aberta" | "resolvida" | "ignorada";

const ESTADOS: { v: StatusLacuna; t: string }[] = [
  { v: "aberta", t: "Abertas" },
  { v: "resolvida", t: "Resolvidas" },
  { v: "ignorada", t: "Ignoradas" },
];

const MOTIVO: Record<string, { t: string; cor: CorSelo }> = {
  sem_fundamento: { t: "Sem fundamento", cor: "aviso" },
  avaliacao_negativa: { t: "Avaliação negativa", cor: "negativo" },
  busca_vazia: { t: "Busca sem resultado", cor: "primario" },
};

export function Lacunas({ admin }: { admin: boolean }) {
  const qc = useQueryClient();
  const [status, setStatus] = useState<StatusLacuna>("aberta");
  const [resolvendo, setResolvendo] = useState<number | null>(null);
  const [docId, setDocId] = useState("");
  const nome = useNomeUsuario(admin);

  const q = useQuery({
    queryKey: ["ia-supervisao", "lacunas", status],
    queryFn: () => ia<{ lacunas: Lacuna[] }>(`/api/supervisao/lacunas?status=${status}`),
  });
  const mudar = useMutation({
    mutationFn: ({ id, corpo }: { id: number; corpo: { status: StatusLacuna; doc_id: number | null } }) =>
      ia(`/api/supervisao/lacunas/${id}`, { method: "PATCH", corpo }),
    onSuccess: () => {
      setResolvendo(null);
      setDocId("");
      void qc.invalidateQueries({ queryKey: ["ia-supervisao", "lacunas"] });
    },
  });

  return (
    <div className="flex flex-col gap-4 max-w-5xl">
      <div className="segmentado self-start" role="group" aria-label="Situação das lacunas">
        {ESTADOS.map((e) => (
          <button key={e.v} type="button" aria-pressed={status === e.v} onClick={() => setStatus(e.v)}>
            {e.t}
          </button>
        ))}
      </div>
      {mudar.isError && <AvisoErro erro={mudar.error} />}
      {q.isPending && <Carregando />}
      {q.isError && <AvisoErro erro={q.error} />}
      {q.data && !q.data.lacunas.length && <Vazio texto="Nenhuma lacuna aqui." />}
      {q.data && q.data.lacunas.length > 0 && (
        <ul className="flex flex-col gap-3" aria-label="Lacunas">
          {q.data.lacunas.map((l) => {
            const m = MOTIVO[l.reason] ?? { t: l.reason, cor: "neutro" as CorSelo };
            return (
              <li key={l.id} className="cartao p-4 flex flex-col gap-2">
                <div className="flex flex-wrap items-center gap-2 text-xs" style={{ color: "var(--text-muted)" }}>
                  <Selo cor={m.cor}>{m.t}</Selo>
                  <span>{dataHora(l.created_at)}</span>
                  <span>· {nome(l.user_id)}</span>
                  {l.conversation_id && <span>· conversa #{l.conversation_id}</span>}
                  {l.resolved_doc_id && <span>· documento #{l.resolved_doc_id}</span>}
                </div>
                <p className="text-sm font-medium whitespace-pre-wrap break-words">{l.question}</p>
                {l.detail && <p className="text-xs" style={{ color: "var(--text-secondary)" }}>{l.detail}</p>}
                <div className="flex flex-wrap gap-2 items-center">
                  {l.status === "aberta" ? (
                    <>
                      <button type="button" className="botao-texto" disabled={mudar.isPending} onClick={() => setResolvendo((r) => (r === l.id ? null : l.id))}>
                        <span className="material-symbols-outlined text-[18px]" aria-hidden>task_alt</span>
                        Resolver
                      </button>
                      <button type="button" className="botao-texto" disabled={mudar.isPending} onClick={() => mudar.mutate({ id: l.id, corpo: { status: "ignorada", doc_id: null } })}>
                        <span className="material-symbols-outlined text-[18px]" aria-hidden>block</span>
                        Ignorar
                      </button>
                    </>
                  ) : (
                    <button type="button" className="botao-texto" disabled={mudar.isPending} onClick={() => mudar.mutate({ id: l.id, corpo: { status: "aberta", doc_id: null } })}>
                      <span className="material-symbols-outlined text-[18px]" aria-hidden>undo</span>
                      Reabrir
                    </button>
                  )}
                </div>
                {resolvendo === l.id && (
                  <form
                    className="flex flex-wrap gap-2 items-center"
                    aria-label="Resolver lacuna"
                    onSubmit={(e) => {
                      e.preventDefault();
                      mudar.mutate({ id: l.id, corpo: { status: "resolvida", doc_id: docId ? Number(docId) : null } });
                    }}
                  >
                    <input
                      className="controle font-normal w-56"
                      placeholder="Id do documento (opcional)"
                      aria-label="Id do documento que responde"
                      inputMode="numeric"
                      value={docId}
                      onChange={(e) => setDocId(e.target.value.replace(/\D/g, ""))}
                    />
                    <button type="submit" className="controle controle-primario" disabled={mudar.isPending}>
                      Confirmar
                    </button>
                  </form>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}
