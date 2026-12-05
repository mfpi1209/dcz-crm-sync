import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Simulador comercial (página `simulador_comercial`), 04/12/2026. O simulador é um app próprio
 * (serviço Treinamento); como na tela antiga (`_simulador_comercial.html`), o painel só o mostra num
 * iframe. O endereço vem do servidor (`GET /api/simulador/url`, variável SIMULADOR_URL), lido uma vez.
 * Mesmos atalhos da antiga: Resultados (central do supervisor, pede a senha dele), Abrir em nova aba
 * e Início (recarrega o simulador do começo).
 */
export function Simulador() {
  const [versao, setVersao] = useState(0);
  const url = useQuery({
    queryKey: ["simulador-url"],
    queryFn: () => api<{ url: string }>("/api/simulador/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const base = url.data?.url ?? "";

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-1">
        <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
          Comercial · Simulador comercial
        </p>
        {base && (
          <div className="flex items-center gap-1 shrink-0">
            <a
              href={`${base}/supervisor.html`}
              target="_blank"
              rel="noopener"
              className="botao-texto"
              title="Central de resultados (pede a senha do supervisor)"
            >
              Resultados
            </a>
            <a href={`${base}/`} target="_blank" rel="noopener" className="botao-texto" title="Abrir o simulador numa aba própria">
              Abrir em nova aba
            </a>
            <button type="button" onClick={() => setVersao((v) => v + 1)} className="botao-texto" title="Voltar ao início das avaliações">
              Início
            </button>
          </div>
        )}
      </div>
      <div className="flex-1 min-h-0">
        {url.isPending && (
          <p role="status" className="p-6 text-sm" style={{ color: "var(--text-muted)" }}>
            Carregando…
          </p>
        )}
        {url.isError && (
          <p role="alert" className="m-6 text-sm" style={{ color: "var(--negativo)" }}>
            {url.error.message}
          </p>
        )}
        {url.data && <FerramentaIframe key={versao} titulo="Simulador comercial" url={base ? `${base}/` : ""} />}
      </div>
    </div>
  );
}
