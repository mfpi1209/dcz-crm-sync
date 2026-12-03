import { useQuery } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { ia } from "../cliente";
import { AvisoErro, Carregando, dataHora, num, Secao, Selo, Tabela, Vazio } from "./comum";

/** Aba Saúde: estado do serviço e das dependências. Atualiza sozinha a cada 15 s. */

type Ok = { ok: true; ms?: number } | { ok: false; erro?: string };

export interface RespostaSaude {
  servico: { ligado: boolean; faltando: string[] };
  redis?: Ok;
  banco?: (Ok & { pool?: number; pgvector?: boolean }) | { ok: false; erro?: string };
  execucoes_24h?: { latencia_media_ms: number; total: number; erros: number; taxa_erro: number };
  mcps?: { id: number; name: string; active: boolean; last_status: string | null; last_error: string | null; last_latency_ms: number | null; last_check_at: string | null }[];
  indexacao?: { aguardando: number; indexando: number; erro: number };
  ocupacao?: Record<string, number> | null;
  openai?: Ok | null;
  painel?: { ok: boolean; status?: number; erro?: string };
  /** Anexos do chat ainda guardados (sem os já apagados). */
  anexos?: { quantidade: number; mb: number; vencendo_7d: number };
}

const ROTULO_OCUPACAO: Record<string, string> = {
  "gen:global": "Gerações em andamento",
  sess: "Sessões",
  mcp: "Chamadas MCP",
  painel: "Chamadas ao painel",
  "painel:pesada": "Consultas pesadas ao painel",
  idx: "Indexações",
  fila_geracao: "Fila de geração",
  fila_indexacao: "Fila de indexação",
};

function Estado({ ok }: { ok: boolean | undefined }) {
  if (ok === undefined) return <Selo>Sem dados</Selo>;
  return ok ? <Selo cor="positivo">OK</Selo> : <Selo cor="negativo">Falha</Selo>;
}

function CartaoSaude({ titulo, ok, children }: { titulo: string; ok: boolean | undefined; children?: ReactNode }) {
  return (
    <div className="cartao p-4 flex flex-col gap-1" role="group" aria-label={titulo}>
      <div className="flex items-center justify-between gap-2">
        <p className="rotulo">{titulo}</p>
        <Estado ok={ok} />
      </div>
      <div className="text-sm" style={{ color: "var(--text-secondary)" }}>{children}</div>
    </div>
  );
}

function detalheOk(x: Ok | null | undefined): string {
  if (!x) return "—";
  if (x.ok) return x.ms !== undefined ? `${x.ms} ms` : "Respondendo";
  return x.erro || "Sem resposta";
}

export function Saude() {
  const q = useQuery({
    queryKey: ["ia-admin", "saude"],
    queryFn: () => ia<RespostaSaude>("/api/admin/saude"),
    refetchInterval: 15_000,
  });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const s = q.data;
  const banco = s.banco as (Ok & { pool?: number; pgvector?: boolean }) | undefined;
  const ex = s.execucoes_24h;

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Atualiza a cada 15 segundos{q.isFetching ? " · atualizando…" : ""}.
      </p>
      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        <CartaoSaude titulo="Serviço" ok={s.servico.ligado && !s.servico.faltando.length}>
          <p>{s.servico.ligado ? "Ligado" : "Desligado (AI_SERVICE_ENABLED)"}</p>
          {s.servico.faltando.length > 0 && (
            <ul className="list-disc ml-5 text-xs" style={{ color: "var(--aviso)" }} aria-label="Variáveis faltando">
              {s.servico.faltando.map((f) => (
                <li key={f}>{f}</li>
              ))}
            </ul>
          )}
        </CartaoSaude>
        <CartaoSaude titulo="OpenAI" ok={s.openai?.ok}>
          {detalheOk(s.openai)}
        </CartaoSaude>
        <CartaoSaude titulo="Redis" ok={s.redis?.ok}>
          {detalheOk(s.redis)}
        </CartaoSaude>
        <CartaoSaude titulo="Banco" ok={banco?.ok}>
          <p>{detalheOk(banco)}</p>
          {banco?.ok && (
            <p className="text-xs">
              Conexões no pool: {banco.pool ?? "—"} · pgvector: {banco.pgvector ? "sim" : "não (busca por texto)"}
            </p>
          )}
        </CartaoSaude>
        <CartaoSaude titulo="Painel" ok={s.painel?.ok}>
          {s.painel ? (s.painel.ok ? `HTTP ${s.painel.status ?? 200}` : s.painel.erro || `HTTP ${s.painel.status}`) : "—"}
        </CartaoSaude>
        <CartaoSaude titulo="Execuções (24 h)" ok={ex ? ex.taxa_erro < 10 : undefined}>
          {ex ? (
            <>
              <p>
                {num(ex.total)} resposta(s) · {num(ex.erros)} erro(s) · taxa de erro {ex.taxa_erro.toLocaleString("pt-BR")}%
              </p>
              <p className="text-xs">Latência média: {num(ex.latencia_media_ms)} ms</p>
            </>
          ) : (
            "—"
          )}
        </CartaoSaude>
        <div className="cartao p-4 flex flex-col gap-1" role="group" aria-label="Anexos guardados">
          <p className="rotulo">Anexos guardados</p>
          <div className="text-sm" style={{ color: "var(--text-secondary)" }}>
            {s.anexos ? (
              <>
                <p>
                  Anexos: {num(s.anexos.quantidade)} ({s.anexos.mb.toLocaleString("pt-BR")} MB)
                </p>
                <p className="text-xs">{num(s.anexos.vencendo_7d)} vencem nos próximos 7 dias</p>
              </>
            ) : (
              "—"
            )}
          </div>
        </div>
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <Secao titulo="Ocupação" icone="hourglass_top">
          {s.ocupacao ? (
            <dl className="grid grid-cols-2 gap-x-6 gap-y-1 px-5 pb-4 text-sm">
              {Object.entries(s.ocupacao).map(([k, v]) => (
                <div key={k} className="flex justify-between gap-2 col-span-2 sm:col-span-1">
                  <dt style={{ color: "var(--text-secondary)" }}>{ROTULO_OCUPACAO[k] ?? k}</dt>
                  <dd className="tabular-nums font-semibold">{num(v)}</dd>
                </div>
              ))}
            </dl>
          ) : (
            <Vazio texto="Ocupação indisponível (Redis)." />
          )}
        </Secao>
        <Secao titulo="Indexação da base" icone="manage_search">
          {s.indexacao ? (
            <dl className="grid grid-cols-3 gap-3 px-5 pb-4 text-sm">
              <div>
                <dt className="rotulo">Aguardando</dt>
                <dd className="text-lg font-bold tabular-nums">{num(s.indexacao.aguardando)}</dd>
              </div>
              <div>
                <dt className="rotulo">Indexando</dt>
                <dd className="text-lg font-bold tabular-nums">{num(s.indexacao.indexando)}</dd>
              </div>
              <div>
                <dt className="rotulo">Com erro</dt>
                <dd className="text-lg font-bold tabular-nums" style={s.indexacao.erro ? { color: "var(--negativo)" } : undefined}>
                  {num(s.indexacao.erro)}
                </dd>
              </div>
            </dl>
          ) : (
            <Vazio texto="Sem dados (banco indisponível)." />
          )}
        </Secao>
      </div>

      <Secao titulo="Integrações MCP" icone="hub">
        {!s.mcps?.length ? (
          <Vazio texto="Nenhuma integração cadastrada." />
        ) : (
          <Tabela rotulo="Situação das integrações">
            <thead>
              <tr>
                <th className="text-left">Integração</th>
                <th className="text-left">Situação</th>
                <th className="text-left">Último teste</th>
                <th className="text-right">Latência</th>
                <th className="text-left">Erro</th>
              </tr>
            </thead>
            <tbody>
              {s.mcps.map((m) => (
                <tr key={m.id}>
                  <td className="whitespace-nowrap">
                    {m.name} {!m.active && <Selo>Inativa</Selo>}
                  </td>
                  <td>{m.last_status ? m.last_status === "ok" ? <Selo cor="positivo">OK</Selo> : <Selo cor="negativo">Falha</Selo> : <Selo>Nunca testada</Selo>}</td>
                  <td className="whitespace-nowrap">{dataHora(m.last_check_at)}</td>
                  <td className="text-right tabular-nums">{m.last_latency_ms != null ? `${num(m.last_latency_ms)} ms` : "—"}</td>
                  <td className="text-xs break-words" style={{ color: "var(--negativo)" }}>{m.last_error ?? ""}</td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
    </div>
  );
}
