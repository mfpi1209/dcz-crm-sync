import { useQuery, useQueryClient } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { mcp } from "../cliente";
import { AvisoErro, Carregando, num, Secao, Selo, useConfirmacao } from "../comum";

/**
 * Aba Monitoramento e saúde: dependências do serviço e latência. Atualiza a cada 15 s.
 * O desligamento emergencial para na hora todas as chamadas e logins (Redis + banco); religar também
 * pede a confirmação reforçada.
 */
export interface RespostaSaude {
  configuracao_faltando: string[];
  servico_flag: boolean;
  servico_ativo: boolean;
  banco?: string;
  redis?: string;
  emergencia?: boolean;
  painel?: string;
  conhecimento?: string;
  latencia_24h?: { chamadas: number; p50: number | null; p95: number | null };
}

const CHAVE = ["mcp-admin", "saude"];

function Cartao({ titulo, ok, children }: { titulo: string; ok: boolean | undefined; children?: ReactNode }) {
  return (
    <div className="cartao p-4 flex flex-col gap-1" role="group" aria-label={titulo}>
      <div className="flex items-center justify-between gap-2">
        <p className="rotulo">{titulo}</p>
        {ok === undefined ? <Selo>Sem dados</Selo> : ok ? <Selo cor="positivo">OK</Selo> : <Selo cor="negativo">Falha</Selo>}
      </div>
      <div className="text-sm" style={{ color: "var(--text-secondary)" }}>{children}</div>
    </div>
  );
}

export function Saude() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useQuery({ queryKey: CHAVE, queryFn: () => mcp<RespostaSaude>("/saude"), refetchInterval: 15_000 });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const s = q.data;
  const lat = s.latencia_24h;

  function emergencia(ativo: boolean) {
    c.pedir({
      titulo: ativo ? "Religar o acesso externo" : "Desligar o acesso externo agora",
      texto: ativo
        ? "Os clientes externos voltam a poder entrar e chamar ferramentas (cada um com as permissões de sempre)."
        : "Todas as chamadas e logins do MCP param na hora, para todos os usuários e clientes. As conexões não são apagadas: voltam a funcionar quando religar.",
      acao: ativo ? "Religar" : "Desligar agora",
      exige: "frase",
      perigo: !ativo,
      executar: (confirmacao) => mcp<{ servico_ativo: boolean }>("/emergencia", { method: "POST", corpo: { ativo, confirmacao } }),
      sucesso: (r) => ((r as { servico_ativo?: boolean }).servico_ativo ? "Acesso externo religado." : "Acesso externo desligado."),
      depois: () => {
        void qc.invalidateQueries({ queryKey: CHAVE });
        void qc.invalidateQueries({ queryKey: ["mcp-eu"] });
        void qc.invalidateQueries({ queryKey: ["mcp-admin", "painel"] });
      },
    });
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Atualiza a cada 15 segundos{q.isFetching ? " · atualizando…" : ""}.
      </p>
      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        <Cartao titulo="Serviço" ok={s.servico_ativo && !s.configuracao_faltando.length}>
          <p>{s.servico_ativo ? "Ligado" : s.emergencia ? "Desligado (emergência)" : s.servico_flag ? "Desligado" : "Desligado (MCP_SERVICE_ENABLED)"}</p>
          {s.configuracao_faltando.length > 0 && (
            <ul className="list-disc ml-5 text-xs" style={{ color: "var(--aviso)" }} aria-label="Configuração faltando">
              {s.configuracao_faltando.map((f) => (
                <li key={f}>{f}</li>
              ))}
            </ul>
          )}
        </Cartao>
        <Cartao titulo="Banco" ok={s.banco === undefined ? undefined : s.banco === "ok"}>
          {s.banco ?? "—"}
        </Cartao>
        <Cartao titulo="Redis" ok={s.redis === undefined ? undefined : s.redis === "ok"}>
          {s.redis ?? "—"}
        </Cartao>
        <Cartao titulo="Painel" ok={s.painel === undefined ? undefined : s.painel === "ok"}>
          {s.painel ?? "—"}
        </Cartao>
        <Cartao titulo="Base de conhecimento" ok={s.conhecimento === undefined ? undefined : s.conhecimento === "configurado"}>
          {s.conhecimento ?? "—"}
        </Cartao>
        <Cartao titulo="Chamadas (24 h)" ok={lat ? true : undefined}>
          {lat ? (
            <>
              <p>{num(lat.chamadas)} chamada(s)</p>
              <p className="text-xs">
                Mediana {lat.p50 != null ? `${num(Math.round(lat.p50))} ms` : "—"} · 95% até {lat.p95 != null ? `${num(Math.round(lat.p95))} ms` : "—"}
              </p>
            </>
          ) : (
            "—"
          )}
        </Cartao>
      </div>
      <Secao titulo="Desligamento emergencial" icone="power_settings_new">
        <div className="px-5 pb-5 flex flex-col gap-3">
          <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
            {s.servico_ativo
              ? "Use se suspeitar de vazamento ou uso indevido: tudo para na hora e fica na auditoria."
              : "O acesso externo está desligado agora."}
          </p>
          {s.servico_ativo ? (
            <button
              type="button"
              className="controle self-start"
              style={{ background: "var(--negativo)", borderColor: "var(--negativo)", color: "#fff" }}
              onClick={() => emergencia(false)}
            >
              Desligar o acesso externo…
            </button>
          ) : (
            <button type="button" className="controle controle-primario self-start" onClick={() => emergencia(true)}>
              Religar o acesso externo…
            </button>
          )}
          {!s.servico_flag && (
            <p className="text-xs" style={{ color: "var(--aviso)" }}>
              MCP_SERVICE_ENABLED está desligado no serviço: religar aqui não basta.
            </p>
          )}
        </div>
      </Secao>
    </div>
  );
}
