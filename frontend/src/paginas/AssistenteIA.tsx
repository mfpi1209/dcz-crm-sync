import { useQuery } from "@tanstack/react-query";
import { lazy, Suspense, useState } from "react";
import { Chat } from "./assistente/Chat";
import { type Eu, ErroIA, ia } from "./assistente/cliente";
import { retornoMcp } from "./assistente/retornoMcp";

// A gestão (admin/coordenador) carrega só quando aberta.
const Gestao = lazy(() => import("./assistente/gestao/Gestao").then((m) => ({ default: m.Gestao })));

/**
 * Assistente IA (página `assistente_ia`, 30/11/2026). Tela nova, só no front novo.
 * O chat fala com o serviço do assistente (`/ai`, processo separado) com um token curto
 * emitido pelo painel. Quem vê o quê é decidido no serviço; aqui só escondemos o que não cabe.
 */
export function AssistenteIA() {
  const q = useQuery({
    queryKey: ["ia-eu"],
    queryFn: ({ signal }) => ia<Eu>("/api/eu", { signal }),
    staleTime: 60_000,
  });
  const [aba, setAba] = useState<"conversa" | "gestao">(() => (retornoMcp() ? "gestao" : "conversa"));

  if (q.isPending) {
    return <p className="py-16 text-center text-sm" style={{ color: "var(--text-muted)" }}>Abrindo o assistente…</p>;
  }
  if (q.isError || !q.data) {
    const e = (q.error as ErroIA | null) ?? new ErroIA(502, "O assistente não respondeu.");
    return (
      <div className="cartao p-6 max-w-xl" role="alert">
        <p className="font-headline font-bold">Assistente indisponível</p>
        <p className="text-sm mt-1" style={{ color: "var(--text-secondary)" }}>{e.message}</p>
        <button type="button" className="controle mt-4" onClick={() => q.refetch()}>
          Tentar de novo
        </button>
      </div>
    );
  }
  const eu = q.data;
  const gestao = eu.pode.configurar || eu.pode.supervisionar || eu.pode.gerir_conhecimento;
  return (
    <div className="flex flex-col gap-3 h-full min-h-0">
      <div className="flex flex-wrap items-center gap-2">
        {gestao && (
          <div className="segmentado" role="tablist" aria-label="Área do assistente">
            <button type="button" role="tab" aria-pressed={aba === "conversa"} aria-selected={aba === "conversa"} onClick={() => setAba("conversa")}>
              Conversas
            </button>
            <button type="button" role="tab" aria-pressed={aba === "gestao"} aria-selected={aba === "gestao"} onClick={() => setAba("gestao")}>
              Gestão
            </button>
          </div>
        )}
        {!eu.assistente.ligado && (
          <span className="text-xs font-semibold" style={{ color: "var(--aviso)" }}>
            O assistente está desativado na Configuração{eu.pode.configurar ? " (Gestão → Geral)" : ""}.
          </span>
        )}
        {eu.assistente.ligado && !eu.assistente.modelo_definido && (
          <span className="text-xs font-semibold" style={{ color: "var(--aviso)" }}>Falta escolher o modelo na Configuração.</span>
        )}
      </div>
      {aba === "conversa" || !gestao ? (
        <Chat eu={eu} />
      ) : (
        <Suspense fallback={<p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</p>}>
          <Gestao pode={eu.pode} />
        </Suspense>
      )}
    </div>
  );
}
