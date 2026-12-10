import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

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

/** Acrescenta `tema=` ao endereço (a Avaliação Acadêmica segue o tema do painel). */
export function comTema(url: string, tema: "claro" | "escuro"): string {
  if (!url) return url;
  return url + (url.includes("?") ? "&" : "?") + "tema=" + tema;
}

/**
 * Avaliação Comercial (página `simulador_comercial`; até 07/12 "Simulador comercial"). O simulador é
 * um app próprio (serviço Treinamento); como na tela antiga (`_simulador_comercial.html`), o painel só
 * o mostra num iframe, direto na Avaliação 03 (simulador de atendimento). Endereços vêm do servidor
 * (`GET /api/simulador/url`), lidos uma vez.
 * Resultados (só com a permissão `simulador_comercial_supervisor`) abre /simulador/resultados, a
 * central do supervisor servida pelo painel, sem pedir senha. Abrir em nova aba abre a avaliação.
 */
type Area = "comercial" | "academico";

const AREAS = {
  comercial: { rotulo: "Comercial · Avaliação Comercial", titulo: "Avaliação Comercial", rota: "/api/simulador/url", chave: "simulador-url", resultados: "/simulador/resultados" },
  academico: { rotulo: "Acadêmico · Avaliação Acadêmica", titulo: "Avaliação Acadêmica", rota: "/api/simulador/academico/url", chave: "simulador-academico-url", resultados: "/simulador/academico/resultados" },
} as const;

export function Simulador({ area = "comercial" }: { area?: Area } = {}) {
  const a = AREAS[area];
  const dados = useQuery({
    queryKey: [a.chave],
    queryFn: () => api<{ url: string; avaliacao?: string; resultados?: boolean }>(a.rota),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const base = dados.data?.avaliacao ?? "";
  // A acadêmica segue o tema do painel: o tema entra no endereço só na abertura (trocar não recarrega
  // o treino) e, depois, cada troca é avisada por postMessage ({tipo:"tema", tema}).
  const tema = useTemaPainel();
  const temaInicial = useRef(tema);
  const avaliacao = useMemo(() => (area === "academico" ? comTema(base, temaInicial.current) : base), [area, base]);
  const quadro = useRef<HTMLIFrameElement>(null);
  const avisarTema = () => {
    if (area !== "academico" || !base) return;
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
          {a.rotulo}
        </p>
        {avaliacao && (
          <div className="flex items-center gap-1 shrink-0">
            {dados.data?.resultados && (
              <a
                href={a.resultados}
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
        {dados.data && <FerramentaIframe titulo={a.titulo} url={avaliacao} iframeRef={quadro} onCarregar={avisarTema} />}
      </div>
    </div>
  );
}

/** 08/12: Avaliação Acadêmica (página `simulador_academico`), mesma tela, outra página do serviço. */
export function SimuladorAcademico() {
  return <Simulador area="academico" />;
}
