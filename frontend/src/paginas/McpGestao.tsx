import { useQuery } from "@tanstack/react-query";
import { type EuMcp, mcp } from "./mcp/cliente";
import { textoErro } from "./mcp/comum";
import { Gestao } from "./mcp/gestao/Gestao";

/**
 * Gerenciamento MCP (página `mcp_gestao`, 08/12/2026): só admin, com MCP_ENABLED=1.
 * Fala direto com o serviço `mcp_service/` com o token curto emitido pelo painel (/api/mcp/sessao).
 * O serviço confere em cada rota que a pessoa é admin; esconder aqui não é a proteção.
 */
export function McpGestao() {
  const eu = useQuery({ queryKey: ["mcp-eu", "eu"], queryFn: () => mcp<EuMcp>("/eu"), staleTime: 60_000 });

  if (eu.isPending) return <p className="py-16 text-center text-sm" style={{ color: "var(--text-muted)" }}>Abrindo o gerenciamento…</p>;
  if (eu.isError) {
    return (
      <div className="cartao p-6 max-w-xl" role="alert">
        <p className="font-headline font-bold">MCP indisponível</p>
        <p className="text-sm mt-1" style={{ color: "var(--text-secondary)" }}>{textoErro(eu.error)}</p>
        <button type="button" className="controle mt-4" onClick={() => eu.refetch()}>
          Tentar de novo
        </button>
      </div>
    );
  }
  if (!eu.data.admin) {
    return (
      <div className="cartao p-5 text-sm max-w-xl" role="alert">
        O Gerenciamento MCP é só para administradores do painel.
      </div>
    );
  }
  return (
    <div className="flex flex-col gap-3 min-w-0">
      {!eu.data.servico_ativo && (
        <div className="cartao p-4 text-sm flex items-center gap-2" role="status" style={{ color: "var(--aviso)" }}>
          <span className="material-symbols-outlined text-[20px]" aria-hidden>power_off</span>
          O acesso externo está desligado (desligamento emergencial ou MCP_SERVICE_ENABLED no serviço). Veja Monitoramento e saúde.
        </div>
      )}
      <Gestao eu={eu.data} />
    </div>
  );
}
