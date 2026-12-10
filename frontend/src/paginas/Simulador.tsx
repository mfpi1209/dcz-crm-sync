import { useQuery } from "@tanstack/react-query";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Avaliação Comercial (página `simulador_comercial`; até 07/12 "Simulador comercial").
 * 10/12: mostra o portal "Academia de Polos" combinado com o GPT, servido pelo próprio painel em
 * /simulador/academia (cópia do site publicado): cartões Trilha comercial (abre dentro do portal) e
 * Simulações completas (AV03, em outra aba); "Supervisão" no topo para quem tem a permissão
 * `simulador_comercial_supervisor`. Endereço vem do servidor (`GET /api/simulador/url`), lido uma vez.
 */
export function Simulador() {
  const dados = useQuery({
    queryKey: ["simulador-url"],
    queryFn: () => api<{ url: string; academia?: string }>("/api/simulador/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const academia = dados.data?.academia ?? "";

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-1">
        <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
          Comercial · Avaliação Comercial
        </p>
        {academia && (
          <a href={academia} target="_blank" rel="noopener" className="botao-texto shrink-0" title="Abrir a Academia de Polos numa aba própria">
            Abrir em nova aba
          </a>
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
        {dados.data && <FerramentaIframe titulo="Academia de Polos" url={academia} />}
      </div>
    </div>
  );
}
