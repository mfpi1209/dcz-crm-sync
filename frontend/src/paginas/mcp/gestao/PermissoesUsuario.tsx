import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { type Efetivas, mcp } from "../cliente";
import {
  amplia,
  AvisoErro,
  Campo,
  Carregando,
  NIVEIS,
  ROTULO_ACAO,
  ROTULO_NIVEL,
  ROTULO_PERFIL,
  Secao,
  SeloRisco,
  Tabela,
  useConfirmacao,
  useUsuariosMcp,
} from "../comum";

/**
 * Aba Permissões individuais: nível por recurso e ferramenta liberada/negada para uma pessoa.
 * A personalização vence o perfil, mas não passa do teto do perfil nem da leitura (o serviço corta).
 */
export function PermissoesUsuario() {
  const usuarios = useUsuariosMcp();
  const [filtro, setFiltro] = useState("");
  const [uid, setUid] = useState<number | null>(null);
  const lista = useMemo(() => {
    const f = filtro.trim().toLowerCase();
    return (usuarios.data?.usuarios ?? []).filter((u) => !f || u.username.toLowerCase().includes(f) || String(u.id) === f);
  }, [usuarios.data, filtro]);
  const escolhido = usuarios.data?.usuarios.find((u) => u.id === uid) ?? null;

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <Secao titulo="Personalização por usuário" icone="person">
        <div className="px-5 pb-5 flex flex-col gap-4">
          {usuarios.isPending && <Carregando texto="Carregando usuários…" />}
          {usuarios.isError && <AvisoErro erro={usuarios.error} />}
          {usuarios.data && (
            <div className="flex flex-wrap gap-2 items-end">
              <Campo rotulo="Buscar usuário">
                <input className="controle font-normal w-48" value={filtro} onChange={(e) => setFiltro(e.target.value)} placeholder="nome ou id" />
              </Campo>
              <Campo rotulo="Usuário">
                <select className="controle font-normal max-w-full" value={uid ?? ""} onChange={(e) => setUid(e.target.value ? Number(e.target.value) : null)}>
                  <option value="">Escolha…</option>
                  {lista.map((u) => (
                    <option key={u.id} value={u.id}>
                      {u.username} (#{u.id}){u.liberado ? "" : " · bloqueado"}
                    </option>
                  ))}
                </select>
              </Campo>
            </div>
          )}
          {escolhido && <Editor key={escolhido.id} userId={escolhido.id} nome={escolhido.username} liberado={escolhido.liberado} />}
        </div>
      </Secao>
    </div>
  );
}

function Editor({ userId, nome, liberado }: { userId: number; nome: string; liberado: boolean }) {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const chave = ["mcp-admin", "permissoes-usuario", userId];
  const q = useQuery({ queryKey: chave, queryFn: () => mcp<Efetivas>(`/permissoes/usuario/${userId}`) });
  const atualizar = () => void qc.invalidateQueries({ queryKey: chave });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const ef = q.data;
  const pers = ef.personalizado ?? {};
  const ferrs = ef.ferramentas_personalizadas ?? {};

  function nivel(recurso: string, acao: "leitura" | "escrita", valor: string) {
    const n = valor || null;
    const atual = ef.recursos[recurso]?.[acao];
    c.enviar(
      {
        titulo: `Permissão individual de ${nome}`,
        texto: `${ef.recursos[recurso]?.rotulo ?? recurso} · ${ROTULO_ACAO[acao]}: ${n ? `“${ROTULO_NIVEL[n]}”` : "volta a seguir o perfil"} (hoje vale “${ROTULO_NIVEL[atual] ?? atual}”).`,
        acao: "Salvar",
        executar: (confirmacao) => mcp("/permissoes/usuario", { method: "PUT", corpo: { user_id: userId, recurso, acao, nivel: n, confirmacao } }),
        sucesso: "Permissão salva.",
        depois: atualizar,
      },
      n === null || amplia(n, atual),
    );
  }

  function ferramenta(tool: string, valor: string) {
    const allowed = valor === "" ? null : false;
    c.enviar(
      {
        titulo: `Ferramenta ${tool} para ${nome}`,
        texto:
          allowed === null
            ? "Volta a seguir o catálogo (ligada ou desligada para todos)."
            : "“Negar” desliga a ferramenta só para esta pessoa, na hora.",
        acao: "Salvar",
        executar: (confirmacao) => mcp("/ferramentas/usuario", { method: "PUT", corpo: { user_id: userId, tool, allowed, confirmacao } }),
        sucesso: "Ferramenta salva.",
        depois: atualizar,
      },
      allowed !== false,
    );
  }

  return (
    <div className="flex flex-col gap-4 border-t pt-4" style={{ borderColor: "var(--border-subtle)" }} aria-label={`Permissões de ${nome}`}>
      {c.dialogo}
      <div>
        <h3 className="text-sm font-semibold">
          {nome} (#{userId})
        </h3>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Perfil {ROTULO_PERFIL[ef.usuario.perfil] ?? ef.usuario.perfil}
          {ef.usuario.equipes_que_gerencia.length ? ` · gerencia ${ef.usuario.equipes_que_gerencia.join(", ")}` : ""}
          {liberado ? "" : " · ainda não liberado para o MCP"}
        </p>
      </div>
      {c.mensagens}
      <Tabela rotulo={`Recursos de ${nome}`}>
        <thead>
          <tr>
            <th className="text-left">Recurso</th>
            {(["leitura", "escrita"] as const).map((a) => (
              <th key={a} className="text-left">
                {ROTULO_ACAO[a]}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {Object.entries(ef.recursos).map(([rec, info]) => (
            <tr key={rec}>
              <td>{info.rotulo}</td>
              {(["leitura", "escrita"] as const).map((a) => (
                <td key={a} className="whitespace-nowrap">
                  <select
                    className="controle font-normal"
                    aria-label={`${info.rotulo} (${ROTULO_ACAO[a].toLowerCase()}) para ${nome}`}
                    value={pers[`${rec}|${a}`] ?? ""}
                    disabled={c.ocupado}
                    onChange={(e) => nivel(rec, a, e.target.value)}
                  >
                    <option value="">Segue o perfil</option>
                    {NIVEIS.map((n) => (
                      <option key={n} value={n}>
                        {ROTULO_NIVEL[n]}
                      </option>
                    ))}
                  </select>
                  <span className="text-[11px] ml-1" style={{ color: "var(--text-muted)" }}>
                    vale {ROTULO_NIVEL[info[a]] ?? info[a]}
                  </span>
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </Tabela>
      <div>
        <h4 className="rotulo mb-1">Ferramentas (personalização individual)</h4>
        <p className="text-xs mb-2" style={{ color: "var(--text-muted)" }}>
          A personalização só restringe: ferramenta desligada no catálogo continua desligada para todos.
        </p>
        <Tabela rotulo={`Ferramentas de ${nome}`}>
          <thead>
            <tr>
              <th className="text-left">Ferramenta</th>
              <th className="text-left">Risco</th>
              <th className="text-left">Acesso</th>
            </tr>
          </thead>
          <tbody>
            {ef.ferramentas.map((f) => {
              const v = ferrs[f.nome];
              return (
                <tr key={f.nome}>
                  <td>
                    <div className="font-medium">{f.titulo}</div>
                    <div className="text-[11px] break-all" style={{ color: "var(--text-muted)" }}>
                      {f.nome} · {ROTULO_ACAO[f.acao] ?? f.acao}
                    </div>
                  </td>
                  <td>
                    <SeloRisco risco={f.risco} />
                  </td>
                  <td>
                    <select
                      className="controle font-normal"
                      aria-label={`Acesso a ${f.nome} para ${nome}`}
                      value={v === false ? "negar" : ""}
                      disabled={c.ocupado}
                      onChange={(e) => ferramenta(f.nome, e.target.value)}
                    >
                      <option value="">Segue o catálogo</option>
                      <option value="negar">Negar</option>
                    </select>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </Tabela>
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          “Negar” vale na hora. “Segue o catálogo” tira a restrição e pede a confirmação reforçada.
        </p>
      </div>
    </div>
  );
}
