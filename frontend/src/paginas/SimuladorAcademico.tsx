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
  // Resultados abrem nesta mesma aba, em cima do treino: os dois ficam montados (o treino em andamento
  // não se perde) e só um aparece. A central é servida pelo próprio painel, então a origem é a daqui.
  const quadroRes = useRef<HTMLIFrameElement>(null);
  const [vista, setVista] = useState<"treino" | "resultados">("treino");
  const [resKey, setResKey] = useState(0); // recarrega os resultados a cada vez que se abre
  const [resAberto, setResAberto] = useState(false);
  const urlResultados = `/simulador/academico/resultados?tema=${temaInicial.current}`;
  const abrirResultados = () => {
    setResKey((k) => k + 1);
    setResAberto(true);
    setVista("resultados");
  };
  const avisarTema = () => {
    try {
      quadroRes.current?.contentWindow?.postMessage({ tipo: "tema", tema }, window.location.origin);
    } catch {
      /* sem quadro de resultados */
    }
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
            {vista === "resultados" ? (
              <button type="button" className="botao-texto" onClick={() => setVista("treino")} title="Voltar ao treino (ele continua de onde estava)">
                Voltar ao simulador
              </button>
            ) : (
              <>
                {dados.data?.resultados && (
                  <button type="button" className="botao-texto" onClick={abrirResultados} title="Central de resultados da avaliação">
                    Resultados
                  </button>
                )}
                <a href={avaliacao} target="_blank" rel="noopener" className="botao-texto" title="Abrir a avaliação numa aba própria">
                  Abrir em nova aba
                </a>
              </>
            )}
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
        {dados.data && (
          <div className="h-full" style={{ display: vista === "treino" ? "block" : "none" }}>
            <FerramentaIframe titulo="Avaliação Acadêmica" url={avaliacao} iframeRef={quadro} onCarregar={avisarTema} />
          </div>
        )}
        {resAberto && (
          <div className="h-full" style={{ display: vista === "resultados" ? "block" : "none" }}>
            <FerramentaIframe
              key={resKey}
              titulo="Resultados da Avaliação Acadêmica"
              url={urlResultados}
              iframeRef={quadroRes}
              onCarregar={avisarTema}
            />
          </div>
        )}
      </div>
    </div>
  );
}
