import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { ia } from "../cliente";
import { AvisoErro, Carregando, dataHora, JsonDetalhe, periodoDoMes, qs, Secao, SeletorPeriodo, Tabela, Vazio, type Periodo } from "./comum";

/** Aba Auditoria: tudo o que foi feito no assistente (lista fechada de ações do audit.py). */

export const ACOES: Record<string, string> = {
  consulta: "Consulta",
  acesso_negado: "Acesso negado",
  acao_proposta: "Ação proposta",
  acao_confirmada: "Ação confirmada",
  acao_executada: "Ação executada",
  acao_falhou: "Ação falhou",
  acao_cancelada: "Ação cancelada",
  config_alterada: "Configuração alterada",
  permissao_alterada: "Permissão alterada",
  integracao_alterada: "Integração alterada",
  ferramenta_alterada: "Ferramenta alterada",
  ferramenta_bloqueada: "Ferramenta bloqueada",
  catalogo_atualizado: "Catálogo atualizado",
  conhecimento_alterado: "Conhecimento alterado",
  supervisao_visualizacao: "Supervisão: conversa aberta",
  conversa_excluida: "Conversa excluída",
  limite_alterado: "Limite alterado",
  limite_atingido: "Limite atingido",
  preco_alterado: "Tarifa alterada",
  lacuna_alterada: "Lacuna alterada",
};

export interface EventoAuditoria {
  id: number;
  at: string;
  actor_id: number | null;
  actor_name: string;
  action: string;
  target_type: string | null;
  target_id: string | null;
  details: Record<string, unknown> | null;
  ip: string | null;
}

interface Filtros extends Periodo {
  acao: string;
  ator: string;
}

const POR_PAGINA = 100;

export function Auditoria() {
  const [rascunho, setRascunho] = useState<Filtros>(() => ({ ...periodoDoMes(), acao: "", ator: "" }));
  const [filtros, setFiltros] = useState<Filtros>(rascunho);
  const [pagina, setPagina] = useState(1);

  const q = useQuery({
    queryKey: ["ia-admin", "auditoria", filtros, pagina],
    queryFn: () =>
      ia<{ eventos: EventoAuditoria[]; pagina: number }>(
        `/api/admin/auditoria${qs({ acao: filtros.acao, ator: filtros.ator, de: filtros.de, ate: filtros.ate, pagina })}`,
      ),
  });

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <form
        className="flex flex-wrap gap-2 items-end"
        aria-label="Filtros da auditoria"
        onSubmit={(e) => {
          e.preventDefault();
          setPagina(1);
          setFiltros({ ...rascunho });
        }}
      >
        <select className="controle font-normal" aria-label="Ação" value={rascunho.acao} onChange={(e) => setRascunho({ ...rascunho, acao: e.target.value })}>
          <option value="">Todas as ações</option>
          {Object.entries(ACOES)
            .sort((a, b) => a[1].localeCompare(b[1], "pt-BR"))
            .map(([v, t]) => (
              <option key={v} value={v}>{t}</option>
            ))}
        </select>
        <input
          className="controle font-normal w-32"
          placeholder="Id de quem fez"
          aria-label="Id de quem fez"
          inputMode="numeric"
          value={rascunho.ator}
          onChange={(e) => setRascunho({ ...rascunho, ator: e.target.value.replace(/\D/g, "") })}
        />
        <SeletorPeriodo valor={rascunho} onChange={(p) => setRascunho({ ...rascunho, ...p })} />
        <button type="submit" className="controle controle-primario">
          Filtrar
        </button>
      </form>

      <Secao titulo="Eventos" icone="policy">
        {q.isPending && <div className="px-5"><Carregando /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !q.data.eventos.length && <Vazio texto="Nenhum evento com esses filtros." />}
        {q.data && q.data.eventos.length > 0 && (
          <Tabela rotulo="Eventos de auditoria" alturaMax="640px">
            <thead>
              <tr>
                <th className="text-left">Quando</th>
                <th className="text-left">Quem</th>
                <th className="text-left">Ação</th>
                <th className="text-left">Alvo</th>
                <th className="text-left">Detalhes</th>
              </tr>
            </thead>
            <tbody>
              {q.data.eventos.map((e) => (
                <tr key={e.id} className="align-top">
                  <td className="whitespace-nowrap">{dataHora(e.at)}</td>
                  <td className="whitespace-nowrap">
                    {e.actor_name || "—"}
                    {e.actor_id !== null ? <span style={{ color: "var(--text-muted)" }}> #{e.actor_id}</span> : null}
                    {e.ip && <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{e.ip}</div>}
                  </td>
                  <td className="whitespace-nowrap">{ACOES[e.action] ?? e.action}</td>
                  <td className="whitespace-nowrap">
                    {e.target_type ?? "—"}
                    {e.target_id ? ` ${e.target_id}` : ""}
                  </td>
                  <td>
                    {e.details && Object.keys(e.details).length ? <JsonDetalhe valor={e.details} /> : <span style={{ color: "var(--text-muted)" }}>—</span>}
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
        <div className="flex items-center justify-between gap-2 px-5 py-3 text-xs" style={{ color: "var(--text-muted)", borderTop: "1px solid var(--border-subtle)" }}>
          <span>Página {pagina}</span>
          <div className="flex gap-2">
            <button type="button" className="controle" aria-label="Página anterior" disabled={q.isFetching || pagina <= 1} onClick={() => setPagina((p) => p - 1)}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>chevron_left</span>
            </button>
            <button
              type="button"
              className="controle"
              aria-label="Próxima página"
              disabled={q.isFetching || (q.data?.eventos.length ?? 0) < POR_PAGINA}
              onClick={() => setPagina((p) => p + 1)}
            >
              <span className="material-symbols-outlined text-[18px]" aria-hidden>chevron_right</span>
            </button>
          </div>
        </div>
      </Secao>
    </div>
  );
}
