import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Avaliação Acadêmica (página `simulador_academico`). O simulador é um app próprio (serviço do repo
 * treinamento_acad); o painel só o mostra num iframe, lendo o endereço de `GET /api/simulador/academico/url`.
 * Resultados (só com a permissão `simulador_academico_supervisor`) abre /simulador/academico/resultados,
 * a central do supervisor servida pelo painel, sem pedir senha.
 * A tela segue o tema claro/escuro do painel: o tema entra no endereço na abertura (trocar não recarrega o
 * treino) e cada troca é avisada ao simulador por postMessage ({tipo:"tema", tema}).
 */

/** Tema do painel ("claro" | "escuro"), acompanhando a classe do <html>. */
function useTemaPainel(): "claro" | "escuro" {
  const ler = (): "claro" | "escuro" => (document.documentElement.classList.contains("dark") ? "escuro" : "claro");
  const [tema, setTema] = useState(ler);
  useEffect(() => {
    const obs = new MutationObserver(() => setTema(ler()));
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
    return () => obs.disconnect();
  }, []);
  return tema;
}

/** Acrescenta `tema=` ao endereço. */
export function comTema(url: string, tema: "claro" | "escuro"): string {
  if (!url) return url;
  return url + (url.includes("?") ? "&" : "?") + "tema=" + tema;
}

export function SimuladorAcademico() {
  const dados = useQuery({
    queryKey: ["simulador-academico-url"],
    queryFn: () => api<{ url: string; avaliacao?: string; resultados?: boolean }>("/api/simulador/academico/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const base = dados.data?.avaliacao ?? "";
  const tema = useTemaPainel();
  const temaInicial = useRef(tema);
  const avaliacao = useMemo(() => comTema(base, temaInicial.current), [base]);
  const quadro = useRef<HTMLIFrameElement>(null);
  const avisarTema = () => {
    if (!base) return;
    try {
      quadro.current?.contentWindow?.postMessage({ tipo: "tema", tema }, new URL(base).origin);
    } catch {
      /* endereço inválido: o tema fica o da abertura */
    }
  };
  useEffect(avisarTema, [tema]); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-1">
        <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
          Acadêmico · Avaliação Acadêmica
        </p>
        {avaliacao && (
          <div className="flex items-center gap-1 shrink-0">
            {dados.data?.resultados && (
              <a
                href="/simulador/academico/resultados"
                target="_blank"
                rel="noopener"
                className="botao-texto"
                title="Central de resultados da avaliação"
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
        {dados.data && <FerramentaIframe titulo="Avaliação Acadêmica" url={avaliacao} iframeRef={quadro} onCarregar={avisarTema} />}
      </div>
    </div>
  );
}
