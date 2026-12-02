import { useQuery } from "@tanstack/react-query";
import { api } from "../api";

/**
 * Kommo Dispatcher (página `kommo_dispatcher`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_kommo_dispatcher.html + static/js/kommo_dispatcher.js): lê
 * `GET /api/kommo-dispatcher/stats` ao abrir e a cada 10 s enquanto a tela está aberta.
 * Só leitura.
 */

const INTERVALO_MS = 10000;

interface Despacho {
  ts?: string;
  event?: string;
  lead?: string | number;
  uid?: string | number;
  type?: string;
  http?: number;
  result?: string;
}
interface Mensagem {
  sent_at?: string;
  chat_id?: string | number;
  chat_label?: string;
  sender_name?: string;
  sender_type?: string;
  direction?: string;
  message_type?: string;
  text?: string;
}
interface ChatAtivo {
  chat_id?: string | number;
  label?: string;
  msg_count?: number;
  last_at?: string;
}
export interface Stats {
  error?: string;
  active_chats?: number;
  synced_chats?: number;
  pending_sync_chats?: number;
  total_messages?: number;
  by_type?: { voice?: number };
  n8n?: { pending?: number; total_enqueued?: number; sent_ok?: number; failed?: number; webhook_url?: string; recent?: Despacho[] };
  token?: { is_expired?: boolean; seconds_until_expiry?: number; token_preview?: string };
  rate_limit?: { requests_last_minute?: number; max_rpm?: number };
  polling_tiers?: { hot?: number; warm?: number; cold?: number; frozen?: number };
  recent_messages?: Mensagem[];
  top_chats?: ChatAtivo[];
}

const fmt = (n: number | null | undefined) => (n == null ? "—" : Number(n).toLocaleString("pt-BR"));

function hora(ts?: string): string {
  if (!ts) return "—";
  const d = new Date(ts);
  if (isNaN(d.getTime())) return ts;
  return d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

export function tempoToken(seg: number): string {
  if (seg <= 0) return "—";
  const h = Math.floor(seg / 3600);
  const m = Math.floor((seg % 3600) / 60);
  return h > 0 ? `${h}h ${m}m` : `${m}m`;
}

function Kpi({ rotulo, valor, cor }: { rotulo: string; valor: string; cor: string }) {
  return (
    <div className="cartao p-4">
      <p className="text-[10px] font-bold uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>{rotulo}</p>
      <p className="text-xl font-bold mt-1" style={{ color: cor }}>{valor}</p>
    </div>
  );
}

function Par({ rotulo, valor, cor, titulo }: { rotulo: string; valor: string; cor?: string; titulo?: string }) {
  return (
    <div className="flex justify-between gap-3 text-xs">
      <span style={{ color: "var(--text-muted)" }}>{rotulo}</span>
      <span className="font-mono truncate max-w-[180px]" title={titulo} style={{ color: cor ?? "var(--text-primary)" }}>{valor}</span>
    </div>
  );
}

function Vazio({ colunas, texto }: { colunas: number; texto: string }) {
  return (
    <tr>
      <td colSpan={colunas} className="text-center" style={{ color: "var(--text-muted)" }}>{texto}</td>
    </tr>
  );
}

export function KommoDispatcher() {
  const q = useQuery({
    queryKey: ["kommo-dispatcher-stats"],
    queryFn: async () => {
      const d = await api<Stats>("/api/kommo-dispatcher/stats");
      if (d.error) throw new Error(d.error);
      return d;
    },
    refetchInterval: INTERVALO_MS,
  });

  const d = q.data;
  const n8n = d?.n8n ?? {};
  const tok = d?.token ?? {};
  const rl = d?.rate_limit ?? {};
  const tiers = d?.polling_tiers ?? {};
  const rpm = rl.requests_last_minute || 0;
  const max = rl.max_rpm || 420;
  const pctRate = Math.min((rpm / max) * 100, 100);
  const expirado = !!tok.is_expired;
  const despachos = (n8n.recent ?? []).slice(0, 30);
  const mensagens = (d?.recent_messages ?? []).slice(0, 30);
  const chats = (d?.top_chats ?? []).slice(0, 20);

  // Como na antiga: com erro, o selo vira "Offline" com o motivo e a tela guarda o último que veio.
  let selo = "Carregando";
  let corSelo = "var(--text-muted)";
  if (q.isError) {
    selo = q.error instanceof Error && q.error.message ? q.error.message : "Offline";
    corSelo = "var(--negativo)";
  } else if (d) {
    selo = "Online";
    corSelo = "var(--positivo)";
  }

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>Monitoramento de mensagens, fila n8n e rate limit</p>
        <div className="flex items-center gap-3">
          {d && !q.isError && (
            <span className="text-[11px]" style={{ color: "var(--text-muted)" }}>
              {new Date(q.dataUpdatedAt).toLocaleTimeString("pt-BR")} | auto-refresh 10s
            </span>
          )}
          <span
            role={q.isError ? "alert" : "status"}
            className="text-xs px-2.5 py-1 rounded-full border border-[var(--border)] font-semibold"
            style={{ color: corSelo }}
          >
            {selo}
          </span>
        </div>
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-8 gap-3">
        <Kpi rotulo="Chats Monit." valor={fmt(d?.active_chats)} cor="#0891b2" />
        <Kpi rotulo="Chats Sync" valor={fmt(d?.synced_chats)} cor="#2563eb" />
        <Kpi rotulo="Aguard. Sync" valor={fmt(d?.pending_sync_chats)} cor="var(--aviso)" />
        <Kpi rotulo="Msgs Capt." valor={fmt(d?.total_messages)} cor="var(--positivo)" />
        <Kpi rotulo="Enviadas N8N" valor={fmt(n8n.sent_ok)} cor="var(--positivo)" />
        <Kpi rotulo="Falhas N8N" valor={fmt(n8n.failed)} cor="var(--negativo)" />
        <Kpi rotulo="Na Fila" valor={fmt(n8n.pending)} cor="var(--destaque)" />
        <Kpi rotulo="Áudios" valor={d ? fmt(d.by_type?.voice || 0) : "—"} cor="var(--destaque)" />
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
        <section className="cartao p-5 flex flex-col gap-2" aria-label="Fila n8n">
          <h2 className="text-xs uppercase tracking-wider mb-1">Fila n8n</h2>
          <Par rotulo="Pendentes na fila" valor={fmt(n8n.pending)} />
          <Par rotulo="Total enfileiradas" valor={fmt(n8n.total_enqueued)} />
          <Par rotulo="Enviadas com sucesso" valor={fmt(n8n.sent_ok)} cor="var(--positivo)" />
          <Par rotulo="Falhas" valor={fmt(n8n.failed)} cor="var(--negativo)" />
          <Par rotulo="Webhook" valor={n8n.webhook_url || "—"} titulo={n8n.webhook_url || ""} />
        </section>

        <section className="cartao p-5 flex flex-col gap-2" aria-label="Token Amojo">
          <h2 className="text-xs uppercase tracking-wider mb-1">Token Amojo</h2>
          <Par rotulo="Status" valor={d ? (expirado ? "EXPIRADO" : "ATIVO") : "—"} cor={expirado ? "var(--negativo)" : "var(--positivo)"} />
          <Par rotulo="Expira em" valor={tempoToken(tok.seconds_until_expiry || 0)} />
          <Par rotulo="Token" valor={tok.token_preview || "—"} />
        </section>

        <section className="cartao p-5 flex flex-col gap-2" aria-label="Rate limit Kommo">
          <h2 className="text-xs uppercase tracking-wider mb-1">Rate Limit Kommo</h2>
          <div className="w-full h-3 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
            <div
              data-testid="barra-rate"
              className="h-3 rounded-full"
              style={{ width: `${pctRate}%`, background: pctRate > 85 ? "var(--negativo)" : pctRate > 60 ? "var(--aviso)" : "var(--positivo)" }}
            />
          </div>
          <Par rotulo="Requisições/min" valor={d ? `${rpm} / ${max} rpm` : "— / —"} />
        </section>

        <section className="cartao p-5 flex flex-col gap-2" aria-label="Polling por camada">
          <h2 className="text-xs uppercase tracking-wider mb-1">Polling por Camada</h2>
          <Par rotulo="HOT (< 30 min)" valor={fmt(tiers.hot)} cor="var(--negativo)" />
          <Par rotulo="WARM (< 6h)" valor={fmt(tiers.warm)} cor="var(--aviso)" />
          <Par rotulo="COLD (< 48h)" valor={fmt(tiers.cold)} cor="#2563eb" />
          <Par rotulo="FROZEN (> 48h)" valor={fmt(tiers.frozen)} />
        </section>
      </div>

      <section className="cartao p-5" aria-label="Últimos dispatches n8n">
        <h2 className="text-xs uppercase tracking-wider mb-3">Últimos Dispatches n8n</h2>
        <div className="overflow-auto max-h-[260px]">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th>Hora</th>
                <th>Evento</th>
                <th>Lead</th>
                <th>Tipo</th>
                <th>HTTP</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {!d && <Vazio colunas={6} texto="Carregando..." />}
              {d && despachos.length === 0 && <Vazio colunas={6} texto="Nenhum dispatch recente" />}
              {despachos.map((x, i) => {
                const corHttp = x.http && x.http >= 200 && x.http < 300 ? "var(--positivo)" : x.http && x.http >= 400 ? "var(--negativo)" : "var(--text-muted)";
                const corRes = x.result === "ok" || x.result === "sent" ? "var(--positivo)" : x.result === "failed" || x.result === "error" ? "var(--negativo)" : "var(--text-muted)";
                return (
                  <tr key={i}>
                    <td className="font-mono">{hora(x.ts)}</td>
                    <td>{x.event || "—"}</td>
                    <td className="font-mono">{x.lead || x.uid || "—"}</td>
                    <td>{x.type || "—"}</td>
                    <td className="font-mono" style={{ color: corHttp }}>{x.http || "—"}</td>
                    <td style={{ color: corRes }}>{x.result || "—"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <section className="cartao p-5" aria-label="Mensagens recentes">
          <h2 className="text-xs uppercase tracking-wider mb-3">Mensagens Recentes</h2>
          <div className="overflow-auto max-h-[300px]">
            <table className="tabela-cartao text-left">
              <thead>
                <tr>
                  <th>Hora</th>
                  <th>Chat</th>
                  <th>Remetente</th>
                  <th>Dir</th>
                  <th>Tipo</th>
                  <th>Mensagem</th>
                </tr>
              </thead>
              <tbody>
                {!d && <Vazio colunas={6} texto="Carregando..." />}
                {d && mensagens.length === 0 && <Vazio colunas={6} texto="Nenhuma mensagem recente" />}
                {mensagens.map((m, i) => {
                  const texto = m.text ?? "";
                  return (
                    <tr key={i}>
                      <td className="font-mono text-[11px]">{hora(m.sent_at)}</td>
                      <td className="truncate max-w-[100px]" title={String(m.chat_label || m.chat_id || "")}>{m.chat_label || m.chat_id || "—"}</td>
                      <td className="truncate max-w-[80px]">{m.sender_name || m.sender_type || "—"}</td>
                      <td>
                        {m.direction === "outgoing" ? (
                          <span title="Saída" style={{ color: "#2563eb" }}>↑</span>
                        ) : (
                          <span title="Entrada" style={{ color: "var(--positivo)" }}>↓</span>
                        )}
                      </td>
                      <td style={{ color: m.message_type === "voice" ? "var(--destaque)" : m.message_type === "picture" ? "var(--aviso)" : "var(--text-muted)" }}>
                        {m.message_type || "—"}
                      </td>
                      <td className="truncate max-w-[200px]" title={texto}>{texto.length > 50 ? `${texto.substring(0, 50)}…` : texto || "—"}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </section>

        <section className="cartao p-5" aria-label="Chats mais ativos">
          <h2 className="text-xs uppercase tracking-wider mb-3">Chats Mais Ativos</h2>
          <div className="overflow-auto max-h-[300px]">
            <table className="tabela-cartao text-left">
              <thead>
                <tr>
                  <th>Chat</th>
                  <th>Mensagens</th>
                  <th>Última msg</th>
                </tr>
              </thead>
              <tbody>
                {!d && <Vazio colunas={3} texto="Carregando..." />}
                {d && chats.length === 0 && <Vazio colunas={3} texto="Nenhum chat ativo" />}
                {chats.map((c, i) => (
                  <tr key={i}>
                    <td className="truncate max-w-[200px]" title={String(c.label || c.chat_id || "")}>{c.label || c.chat_id}</td>
                    <td className="font-mono font-bold" style={{ color: "#0891b2" }}>{fmt(c.msg_count)}</td>
                    <td className="font-mono text-[11px]">{hora(c.last_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </div>
  );
}
