import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Avaliação Comercial (página `simulador_comercial`; até 07/12 "Simulador comercial"). Tudo roda no
 * serviço Treinamento; o painel só mostra num iframe. Endereços vêm do servidor (`GET /api/simulador/url`),
 * lidos uma vez.
 * 10/12: três abas, como o portal "Academia de Polos" combinado com o GPT:
 *  - Trilha comercial: a trilha de 5 dias (`/trilha/` do serviço), com o nome do login já preenchido;
 *  - Simulações completas: a Avaliação 03 (simulador de atendimento);
 *  - Supervisão (só com a permissão `simulador_comercial_supervisor`): a central do supervisor servida
 *    pelo painel em /simulador/resultados, sem senha, com o progresso da trilha e os resultados.
 * A aba escolhida fica guardada no navegador. "Abrir em nova aba" abre a aba atual.
 */
type Aba = "trilha" | "avaliacao" | "supervisao";
const CHAVE_ABA = "avaliacao_comercial_aba";
const ROTULOS: Record<Aba, string> = {
  trilha: "Trilha comercial",
  avaliacao: "Simulações completas",
  supervisao: "Supervisão",
};

function abaGuardada(): Aba {
  try {
    const v = localStorage.getItem(CHAVE_ABA);
    if (v === "trilha" || v === "avaliacao" || v === "supervisao") return v;
  } catch {
    /* sem armazenamento: usa o padrão */
  }
  return "trilha";
}

export function Simulador() {
  const dados = useQuery({
    queryKey: ["simulador-url"],
    queryFn: () =>
      api<{ url: string; avaliacao?: string; trilha?: string; resultados?: boolean }>("/api/simulador/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });
  const [escolhida, setEscolhida] = useState<Aba>(abaGuardada);

  const enderecos: Record<Aba, string> = {
    trilha: dados.data?.trilha ?? "",
    avaliacao: dados.data?.avaliacao ?? "",
    supervisao: dados.data?.resultados && dados.data?.url ? "/simulador/resultados" : "",
  };
  const abas = (Object.keys(ROTULOS) as Aba[]).filter((a) => a !== "supervisao" || dados.data?.resultados);
  // Aba guardada que a pessoa não pode ver (ex.: perdeu a permissão de Supervisão) volta para a trilha.
  const aba: Aba = abas.includes(escolhida) ? escolhida : "trilha";
  const url = enderecos[aba];

  function trocar(a: Aba) {
    setEscolhida(a);
    try {
      localStorage.setItem(CHAVE_ABA, a);
    } catch {
      /* sem armazenamento: só não lembra */
    }
  }

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex flex-wrap items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-2">
        <div className="flex flex-wrap items-center gap-3">
          <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
            Comercial · Avaliação Comercial
          </p>
          {dados.data?.url && (
            <div className="flex gap-2" role="tablist" aria-label="Partes da Avaliação Comercial">
              {abas.map((a) => (
                <button
                  key={a}
                  type="button"
                  role="tab"
                  aria-selected={aba === a}
                  className={aba === a ? "controle controle-primario" : "controle"}
                  onClick={() => trocar(a)}
                >
                  {ROTULOS[a]}
                </button>
              ))}
            </div>
          )}
        </div>
        {url && (
          <a href={url} target="_blank" rel="noopener" className="botao-texto shrink-0" title="Abrir esta parte numa aba própria">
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
        {dados.data && <FerramentaIframe key={aba} titulo={ROTULOS[aba]} url={url} />}
      </div>
    </div>
  );
}
