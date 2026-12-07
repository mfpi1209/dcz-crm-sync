import { useQuery } from "@tanstack/react-query";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Avaliação Comercial (página `simulador_comercial`; até 07/12 "Simulador comercial"). O simulador é
 * um app próprio (serviço Treinamento); como na tela antiga (`_simulador_comercial.html`), o painel só
 * o mostra num iframe, direto na Avaliação 03 (simulador de atendimento). Endereços vêm do servidor
 * (`GET /api/simulador/url`), lidos uma vez.
 * Resultados (só com a permissão `simulador_comercial_supervisor`) abre /simulador/resultados, a
 * central do supervisor servida pelo painel, sem pedir senha. Abrir em nova aba abre a avaliação.
 */
export function Simulador() {
  const dados = useQuery({
    queryKey: ["simulador-url"],
    queryFn: () => api<{ url: string; avaliacao?: string; resultados?: boolean }>("/api/simulador/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const avaliacao = dados.data?.avaliacao ?? "";

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-1">
        <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
          Comercial · Avaliação Comercial
        </p>
        {avaliacao && (
          <div className="flex items-center gap-1 shrink-0">
            {dados.data?.resultados && (
              <a
                href="/simulador/resultados"
                target="_blank"
                rel="noopener"
                className="botao-texto"
                title="Central de resultados das avaliações"
              >
                Resultados
              </a>
            )}
            <a href={avaliacao} target="_blank" rel="noopener" className="botao-texto" title="Abrir a avaliação numa aba própria">
              Abrir em nova aba
            </a>
          </div>
        )}
      </div>
      <div className="flex-1 min-h-0">
        {dados.isPending && (
          <p role="status" className="p-6 text-sm" style={{ color: "var(--text-muted)" }}>
            Carregando…
          </p>
        )}
        {dados.isError && (
          <p role="alert" className="m-6 text-sm" style={{ color: "var(--negativo)" }}>
            {dados.error.message}
          </p>
        )}
        {dados.data && <FerramentaIframe titulo="Avaliação Comercial" url={avaliacao} />}
      </div>
    </div>
  );
}
