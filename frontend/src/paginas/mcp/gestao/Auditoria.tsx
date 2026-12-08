import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { mcp } from "../cliente";
import { AvisoErro, Campo, Carregando, dataHora, JsonDetalhe, num, qs, Secao, Selo, Tabela, useNomeUsuario, useUsuariosMcp, Vazio } from "../comum";

/**
 * Aba Auditoria: tudo o que passou pelo MCP (chamadas, logins, permissões, configurações, confirmações).
 * Parâmetros já mascarados pelo serviço; o conteúdo pessoal devolvido nunca é guardado. 100 por página.
 */
interface Registro {
  id: number;
  ts: string;
  evento: string;
  user_id: number | null;
  ator_id: number | null;
  client_id: string | null;
  plataforma: string | null;
  session_id: string | null;
  ferramenta: string | null;
  parametros: unknown;
  escopo: string | null;
  status: string;
  motivo: string | null;
  duracao_ms: number | null;
  resultado_meta: unknown;
  ip: string | null;
}

const EVENTOS: Record<string, string> = {
  ferramenta: "Chamada de ferramenta",
  login: "Login",
  token: "Token",
  sessao: "Sessão",
  cliente: "Cliente",
  permissao: "Permissão",
  config: "Configuração",
  credencial: "Credencial",
  confirmacao: "Confirmação",
};

const POR_PAGINA = 100;

function corStatus(s: string): "positivo" | "negativo" | "aviso" | "neutro" {
  if (s === "ok" || s === "executada" || s === "emitido" || s === "renovado") return "positivo";
  if (s === "erro" || s === "falhou") return "negativo";
  if (s.startsWith("negad") || s === "pendente") return "aviso";
  return "neutro";
}

export function Auditoria() {
  const usuarios = useUsuariosMcp();
  const nome = useNomeUsuario();
  const [evento, setEvento] = useState("");
  const [uid, setUid] = useState("");
  const [ferramenta, setFerramenta] = useState("");
  const [status, setStatus] = useState("");
  const [pagina, setPagina] = useState(1);
  const filtros = { evento, user_id: uid, ferramenta: ferramenta.trim(), status: status.trim(), pagina };
  const q = useQuery({
    queryKey: ["mcp-admin", "auditoria", filtros],
    queryFn: () => mcp<{ registros: Registro[]; pagina: number }>(`/auditoria${qs(filtros)}`),
    placeholderData: keepPreviousData,
  });
  const mudar = (f: (v: string) => void) => (v: string) => {
    f(v);
    setPagina(1);
  };
  const registros = q.data?.registros ?? [];

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <Secao titulo="Auditoria" icone="policy">
        <div className="px-5 pb-3 flex flex-wrap items-end gap-3">
          <Campo rotulo="Evento">
            <select className="controle font-normal" value={evento} onChange={(e) => mudar(setEvento)(e.target.value)}>
              <option value="">Todos</option>
              {Object.entries(EVENTOS).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </Campo>
          <Campo rotulo="Usuário">
            <select className="controle font-normal max-w-xs" value={uid} onChange={(e) => mudar(setUid)(e.target.value)}>
              <option value="">Todos</option>
              {(usuarios.data?.usuarios ?? []).map((u) => (
                <option key={u.id} value={u.id}>
                  {u.username} (#{u.id})
                </option>
              ))}
            </select>
          </Campo>
          <Campo rotulo="Ferramenta">
            <input className="controle font-normal w-48" value={ferramenta} onChange={(e) => mudar(setFerramenta)(e.target.value)} placeholder="nome exato" />
          </Campo>
          <Campo rotulo="Status">
            <input className="controle font-normal w-36" list="mcp-auditoria-status" value={status} onChange={(e) => mudar(setStatus)(e.target.value)} />
          </Campo>
          <datalist id="mcp-auditoria-status">
            {["ok", "negado", "erro", "pendente", "executada", "falhou", "cancelada", "revogada"].map((s) => (
              <option key={s} value={s} />
            ))}
          </datalist>
        </div>
        {q.isPending && <div className="px-5"><Carregando /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !registros.length && <Vazio texto="Nenhum registro com esses filtros." />}
        {registros.length > 0 && (
          <Tabela rotulo="Registros de auditoria" alturaMax="65vh">
            <thead>
              <tr>
                <th className="text-left">Quando</th>
                <th className="text-left">Evento</th>
                <th className="text-left">Usuário</th>
                <th className="text-left">Cliente</th>
                <th className="text-left">Ferramenta</th>
                <th className="text-left">Status</th>
                <th className="text-left">Motivo</th>
                <th className="text-right">Duração</th>
                <th className="text-left">Detalhes</th>
              </tr>
            </thead>
            <tbody>
              {registros.map((r) => (
                <tr key={r.id}>
                  <td className="whitespace-nowrap">{dataHora(r.ts)}</td>
                  <td>{EVENTOS[r.evento] ?? r.evento}</td>
                  <td className="whitespace-nowrap">
                    {r.user_id != null ? nome(r.user_id) : "—"}
                    {r.ator_id != null && r.ator_id !== r.user_id && (
                      <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>por {nome(r.ator_id)}</div>
                    )}
                  </td>
                  <td className="text-xs break-all">{r.plataforma ?? r.client_id ?? "—"}</td>
                  <td className="text-xs break-all">{r.ferramenta ?? "—"}</td>
                  <td>
                    <Selo cor={corStatus(r.status)}>{r.status}</Selo>
                  </td>
                  <td className="text-xs break-words max-w-[260px]">{r.motivo ?? ""}</td>
                  <td className="text-right tabular-nums">{r.duracao_ms != null ? `${num(r.duracao_ms)} ms` : "—"}</td>
                  <td>
                    <JsonDetalhe
                      valor={{ escopo: r.escopo, parametros: r.parametros, resultado: r.resultado_meta, ip: r.ip, sessao: r.session_id, cliente: r.client_id }}
                      rotulo="ver"
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
        <div className="px-5 py-3 flex items-center gap-2 text-sm">
          <button type="button" className="controle" disabled={pagina <= 1 || q.isFetching} onClick={() => setPagina((p) => Math.max(1, p - 1))}>
            Anterior
          </button>
          <span aria-live="polite">Página {pagina}</span>
          <button type="button" className="controle" disabled={registros.length < POR_PAGINA || q.isFetching} onClick={() => setPagina((p) => p + 1)}>
            Próxima
          </button>
        </div>
      </Secao>
    </div>
  );
}
