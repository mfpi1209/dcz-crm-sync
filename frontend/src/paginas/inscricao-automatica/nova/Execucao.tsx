import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef } from "react";
import { ErroApi } from "../../../api";
import { chamar } from "../api";
import { RAIZ } from "../chaves";
import { Alerta } from "../ui/Alerta";
import { hora, linkSeguro } from "../ui/formatoNova";
import type { Execucao as Job, Resultado as Res, Verificacao } from "./tipos";
import { rotuloEtapa, TIPO_LINK } from "./rotulos";

export const INTERVALO_JOB_MS = 2500;

export interface ValidacaoFeita {
  titulo: string;
  checks: Verificacao[];
}

interface Props {
  /** Execução a acompanhar (id do serviço), ou nada quando só há uma validação. */
  id: string | null;
  validacao: ValidacaoFeita | null;
  /** Chamado uma vez quando a execução termina (ou some do serviço). */
  onFim: (job: Job | null) => void;
}

function Linha({ k, v }: { k: string; v: string }) {
  return (
    <>
      <dt style={{ color: "var(--text-muted)" }}>{k}</dt>
      <dd className="m-0 break-words" style={{ color: "var(--text-primary)" }}>
        {v}
      </dd>
    </>
  );
}

export function ResultadoInscricao({ r }: { r: Res }) {
  const link = linkSeguro(r.linkAluno);
  const linhas: [string, string | null | undefined][] = [
    ["Resultado", r.ok ? (r.status === "ENSAIO_OK_ATE_PEDIDO" ? "Ensaio OK (parou antes do pedido)" : "Inscrição feita e com nº SIAA") : r.status],
    ["Motor", r.motor ? `${r.motor}${r.fallbackDe ? ` (fallback: HTTP falhou com ${r.fallbackDe.status})` : ""}` : null],
    ["Tentativas", r.tentativas && r.tentativas.length > 1 ? r.tentativas.map((t) => `${t.motor}: ${t.tipo} (${t.status})`).join(" → ") : null],
    ["Pedido", r.orderId],
    ["Nº inscrição (tela)", r.numeroInscricao],
    ["Link da prova", r.linkProva],
    ["Nº no lead (VTEX)", r.siaa],
    ["Polo gravado", r.polo_gravado],
    ["Cupom", r.cupom],
    ["Afiliado", r.afiliado === undefined ? null : r.afiliado ? "indicado (BeeViral)" : r.afiliadoErro ? `falhou: ${r.afiliadoErro}` : "não sorteado"],
    ["Trava pós-pedido", r.item ? `item ${r.item} · operador ${r.operador ? "sim" : "NÃO"}` : null],
    ["Erro", r.erro],
    ["Tempo", r.s != null ? `${r.s}s` : null],
  ];
  return (
    <div className="flex flex-col gap-2">
      <Alerta tom={r.ok ? "ok" : "erro"}>
        <strong>{r.ok ? "Concluído" : "Terminou com problema"}</strong>
      </Alerta>
      <dl className="grid gap-x-3 gap-y-1 text-[13px] m-0" style={{ gridTemplateColumns: "max-content minmax(0, 1fr)" }}>
        {linhas
          .filter((l): l is [string, string] => l[1] != null && l[1] !== "")
          .map(([k, v]) => (
            <Linha key={k} k={k} v={v} />
          ))}
        {link && (
          <>
            <dt style={{ color: "var(--text-muted)" }}>{TIPO_LINK[r.linkTipo ?? ""] ?? "Link para o aluno"}</dt>
            <dd className="m-0 break-all">
              <a href={link} target="_blank" rel="noopener noreferrer" className="underline" style={{ color: "var(--primary)" }}>
                {link}
              </a>
            </dd>
          </>
        )}
      </dl>
    </div>
  );
}

/** Painel "Execução": checagens da validação, etapas do motor, resultado e eventos. */
export function Execucao({ id, validacao, onFim }: Props) {
  const consulta = useQuery({
    queryKey: [RAIZ, "nova", "job", id],
    queryFn: () => chamar<Job>(`inscricoes/${id}`),
    enabled: !!id,
    retry: false,
    refetchInterval: (q) => (q.state.data?.status === "concluido" || q.state.error ? false : INTERVALO_JOB_MS),
  });
  const j = consulta.data;
  const naoAchou = consulta.error instanceof ErroApi && consulta.error.status === 404;
  const terminou = j?.status === "concluido";

  const avisou = useRef<string | null>(null);
  useEffect(() => {
    if (!id || avisou.current === id) return;
    if (terminou) {
      avisou.current = id;
      onFim(j ?? null);
    } else if (naoAchou) {
      avisou.current = id;
      onFim(null);
    }
  }, [id, terminou, naoAchou, j, onFim]);

  if (!id && !validacao) return null;

  const etapas = j?.etapas ?? [];
  const eventos = j?.eventos ?? [];
  const titulo = id
    ? j
      ? `${String(j.modo ?? "").toUpperCase()} · motor ${j.motor ?? "http"} · ${j.nome ?? ""} · ${j.forma ? `${j.forma} · ` : ""}${j.curso ?? ""} · ${j.polo ?? ""}${j.cupom ? ` · cupom ${j.cupom}` : ""}`
      : "Carregando…"
    : (validacao?.titulo ?? "");

  return (
    <section className="cartao p-5 flex flex-col gap-3" aria-label="Execução" aria-live="polite">
      <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>
        Execução
      </h3>
      <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
        {titulo}
      </p>

      {!id && validacao && (
        <ul className="list-none p-0 m-0" aria-label="Verificações">
          {validacao.checks.map((c) => (
            <li key={c.nome} className="py-1.5 text-[13px]" style={{ borderBottom: "1px solid var(--border-subtle)" }}>
              <strong style={{ color: c.ok ? "var(--insa-ok)" : "var(--insa-err)" }}>
                {c.ok ? "✓" : "✗"} {c.nome}
              </strong>
              {c.detalhe && (
                <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>
                  {c.detalhe}
                </small>
              )}
            </li>
          ))}
        </ul>
      )}

      {naoAchou && <Alerta tom="erro">Execução não encontrada (o serviço pode ter reiniciado).</Alerta>}
      {id && consulta.error && !naoAchou && (
        <Alerta tom="atencao">Não consegui consultar a execução agora ({consulta.error.message}). Tento de novo sozinho.</Alerta>
      )}

      {etapas.length > 0 && (
        <ol className="list-none p-0 m-0 flex flex-col gap-1" aria-label="Etapas">
          {etapas.map((s, i) => {
            const ultimo = i === etapas.length - 1 && j?.status === "executando";
            const cor = s.status == null ? (ultimo ? "var(--primary)" : "var(--text-secondary)") : s.status < 400 ? "var(--text-primary)" : "var(--insa-err)";
            const marca = s.status == null ? (ultimo ? "…" : "○") : s.status < 400 ? "✓" : "✗";
            return (
              <li key={`${s.nome}-${i}`} className="text-[13px]" style={{ color: cor, fontWeight: ultimo ? 600 : 400 }}>
                <span aria-hidden className="inline-block w-5">
                  {marca}
                </span>
                {rotuloEtapa(s.nome)}
                {s.status ? ` · ${s.status}` : ultimo ? " …" : ""}
              </li>
            );
          })}
        </ol>
      )}

      {terminou && j?.resultado && <ResultadoInscricao r={j.resultado} />}

      {eventos.length > 0 && (
        <details>
          <summary className="cursor-pointer text-[13px] font-semibold" style={{ color: "var(--text-secondary)" }}>
            Eventos do motor
          </summary>
          <ul className="list-none p-0 mt-2 m-0">
            {eventos.slice(-80).map((e, i) => (
              <li key={i} className="grid gap-2 py-1.5 text-[13px]" style={{ gridTemplateColumns: "90px minmax(0, 1fr)", borderBottom: "1px solid var(--border-subtle)", color: "var(--text-primary)" }}>
                <time className="text-xs" style={{ color: "var(--text-muted)" }}>
                  {hora(e.em)}
                </time>
                <div>{e.texto}</div>
              </li>
            ))}
          </ul>
        </details>
      )}
    </section>
  );
}
