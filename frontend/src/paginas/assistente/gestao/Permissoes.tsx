import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { ia } from "../cliente";
import { todasFerramentas } from "./Integracoes";
import { AvisoErro, AvisoOk, Caixa, Campo, Carregando, ENTRADA, ROTULO_PERFIL, Secao, Tabela, useUsuariosPainel, Vazio } from "./comum";

/** Aba Permissões: matriz por perfil e personalização por usuário. */

export interface RespostaPermissoes {
  recursos: Record<string, { rotulo: string; tipo: string }>;
  niveis: string[];
  perfis: string[];
  padrao: Record<string, Record<string, string>>;
  teto: Record<string, string>;
  matriz: { perfil: string; recurso: string; nivel: string }[];
  usuarios: { user_id: number; recurso: string; nivel: string }[];
  perfis_usuario: { user_id: number; perfil: string }[];
  equipes_usuario: { user_id: number; equipe: string }[];
  ferramentas_usuario: { user_id: number; tool_key: string; allowed: boolean }[];
}

export const ROTULO_NIVEL: Record<string, string> = {
  bloqueado: "Bloqueado",
  proprio: "Próprio",
  equipe: "Equipe",
  total: "Total",
};

const ROTULO_TIPO: Record<string, string> = {
  pessoal: "dado pessoal",
  catalogo: "catálogo",
  sistema: "sistema",
};

const CHAVE = ["ia-admin", "permissoes"];

export function Permissoes() {
  const qc = useQueryClient();
  const q = useQuery({ queryKey: CHAVE, queryFn: () => ia<RespostaPermissoes>("/api/admin/permissoes") });
  const mudar = useMutation({
    mutationFn: (corpo: { perfil: string; recurso: string; nivel: string }) => ia("/api/admin/permissoes/perfil", { method: "PUT", corpo }),
    onSuccess: () => qc.invalidateQueries({ queryKey: CHAVE }),
  });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const p = q.data;
  const matriz = new Map(p.matriz.map((m) => [`${m.perfil}:${m.recurso}`, m.nivel]));

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <Secao titulo="Matriz por perfil" icone="table_chart">
        {mudar.isError && <div className="px-5 pb-2"><AvisoErro erro={mudar.error} /></div>}
        <Tabela rotulo="Matriz de permissões por perfil">
          <thead>
            <tr>
              <th className="text-left">Recurso</th>
              {p.perfis.map((perfil) => (
                <th key={perfil} className="text-left">{ROTULO_PERFIL[perfil] ?? perfil}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {Object.entries(p.recursos).map(([rec, info]) => (
              <tr key={rec}>
                <td className="min-w-[200px]">
                  <div className="font-medium">{info.rotulo}</div>
                  <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{ROTULO_TIPO[info.tipo] ?? info.tipo}</div>
                </td>
                {p.perfis.map((perfil) => {
                  const custom = matriz.get(`${perfil}:${rec}`);
                  const valor = custom ?? p.padrao[perfil]?.[rec] ?? "bloqueado";
                  return (
                    <td key={perfil} className="whitespace-nowrap">
                      <select
                        className="controle font-normal"
                        aria-label={`${info.rotulo} — ${ROTULO_PERFIL[perfil] ?? perfil}`}
                        value={valor}
                        disabled={mudar.isPending}
                        onChange={(e) => mudar.mutate({ perfil, recurso: rec, nivel: e.target.value })}
                      >
                        {p.niveis.map((n) => (
                          <option key={n} value={n}>{ROTULO_NIVEL[n] ?? n}</option>
                        ))}
                      </select>
                      {!custom && <span className="text-[11px] ml-1" style={{ color: "var(--text-muted)" }}>padrão</span>}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </Tabela>
        <p className="text-xs px-5 py-3" style={{ color: "var(--text-muted)" }}>
          Teto em dado pessoal: {Object.entries(p.teto).map(([perfil, n]) => `${ROTULO_PERFIL[perfil] ?? perfil} até “${ROTULO_NIVEL[n] ?? n}”`).join(" · ")}.
          A personalização não amplia a hierarquia: consultor nunca passa de “Próprio” e coordenador de “Equipe”. “Equipe” sem equipe
          cadastrada vira “Próprio”. Configurar o assistente é sempre só do admin.
        </p>
      </Secao>

      <PorUsuario p={p} />
    </div>
  );
}

function PorUsuario({ p }: { p: RespostaPermissoes }) {
  const usuarios = useUsuariosPainel(true);
  const [filtro, setFiltro] = useState("");
  const [uid, setUid] = useState<number | null>(null);

  const lista = useMemo(() => {
    const f = filtro.trim().toLowerCase();
    return (usuarios.data?.itens ?? []).filter((u) => !f || u.username.toLowerCase().includes(f) || String(u.id) === f);
  }, [usuarios.data, filtro]);

  const escolhido = usuarios.data?.itens.find((u) => u.id === uid) ?? null;

  return (
    <Secao titulo="Personalização por usuário" icone="person">
      <div className="px-5 pb-5 flex flex-col gap-4">
        {usuarios.isPending && <Carregando texto="Carregando usuários do painel…" />}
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
                    {u.username} (#{u.id}) · {u.role}
                    {u.categoria ? ` · ${u.categoria}` : ""}
                  </option>
                ))}
              </select>
            </Campo>
          </div>
        )}
        {escolhido && <EditorUsuario key={escolhido.id} userId={escolhido.id} nome={escolhido.username} roleAdmin={escolhido.role === "admin"} p={p} />}
      </div>
    </Secao>
  );
}

function EditorUsuario({ userId, nome, roleAdmin, p }: { userId: number; nome: string; roleAdmin: boolean; p: RespostaPermissoes }) {
  const qc = useQueryClient();
  const atualizar = () => qc.invalidateQueries({ queryKey: CHAVE });
  const [ok, setOk] = useState<string | null>(null);

  const perfilAtual = p.perfis_usuario.find((x) => x.user_id === userId)?.perfil ?? "";
  const equipesAtuais = p.equipes_usuario.filter((x) => x.user_id === userId).map((x) => x.equipe);
  const niveis = new Map(p.usuarios.filter((x) => x.user_id === userId).map((x) => [x.recurso, x.nivel]));
  const ferrs = new Map(p.ferramentas_usuario.filter((x) => x.user_id === userId).map((x) => [x.tool_key, x.allowed]));

  const equipes = useQuery({
    queryKey: ["ia-admin", "painel", "equipes"],
    queryFn: () => ia<{ itens: { nome: string; membros: number }[] }>("/api/admin/painel/equipes"),
    staleTime: 5 * 60_000,
  });
  const ferramentas = useQuery({ queryKey: ["ia-admin", "todas-ferramentas"], queryFn: todasFerramentas, staleTime: 60_000 });

  const [marcadas, setMarcadas] = useState<string[]>(equipesAtuais);
  useEffect(() => setMarcadas(equipesAtuais), [equipesAtuais.join("|")]); // eslint-disable-line react-hooks/exhaustive-deps

  const perfil = useMutation({
    mutationFn: (v: string) => ia<{ ok: boolean; aviso?: string }>(`/api/admin/usuarios/${userId}/perfil`, { method: "PUT", corpo: { perfil: v || null } }),
    onSuccess: (r, v) => {
      setOk(v === "admin" && r.aviso ? r.aviso : "Perfil salvo.");
      void atualizar();
    },
  });
  const salvarEquipes = useMutation({
    mutationFn: () => ia(`/api/admin/usuarios/${userId}/equipes`, { method: "PUT", corpo: { equipes: marcadas } }),
    onSuccess: () => {
      setOk("Equipes salvas.");
      void atualizar();
    },
  });
  const recurso = useMutation({
    mutationFn: (c: { recurso: string; nivel: string | null }) => ia("/api/admin/permissoes/usuario", { method: "PUT", corpo: { user_id: userId, ...c } }),
    onSuccess: () => {
      setOk("Permissão salva.");
      void atualizar();
    },
  });
  const ferramenta = useMutation({
    mutationFn: (c: { tool_key: string; allowed: boolean | null }) => ia(`/api/admin/usuarios/${userId}/ferramentas`, { method: "PUT", corpo: c }),
    onSuccess: () => {
      setOk("Ferramenta salva.");
      void atualizar();
    },
  });
  const erro = perfil.error || salvarEquipes.error || recurso.error || ferramenta.error;

  const nomesEquipes = Array.from(new Set([...(equipes.data?.itens.map((e) => e.nome) ?? []), ...equipesAtuais])).sort();

  return (
    <div className="flex flex-col gap-4 border-t pt-4" style={{ borderColor: "var(--border-subtle)" }} aria-label={`Permissões de ${nome}`}>
      <h3 className="text-sm font-semibold">{nome} (#{userId})</h3>
      <AvisoOk texto={ok} />
      {erro && <AvisoErro erro={erro} />}

      <Campo rotulo="Perfil no assistente" ajuda={roleAdmin ? "Admin no painel." : "Perfil admin no assistente só vale para quem é admin no painel."}>
        <select
          className={`${ENTRADA} sm:max-w-xs`}
          value={perfilAtual}
          disabled={perfil.isPending}
          onChange={(e) => {
            setOk(null);
            perfil.mutate(e.target.value);
          }}
        >
          <option value="">Automático (pelo cadastro do painel)</option>
          {p.perfis.map((x) => (
            <option key={x} value={x}>{ROTULO_PERFIL[x] ?? x}</option>
          ))}
        </select>
      </Campo>

      <fieldset className="flex flex-col gap-2">
        <legend className="rotulo mb-1">Equipes que coordena</legend>
        {equipes.isError && <AvisoErro erro={equipes.error} />}
        {equipes.isPending && <Carregando texto="Carregando equipes…" />}
        <div className="flex flex-wrap gap-3">
          {nomesEquipes.map((e) => (
            <Caixa key={e} marcado={marcadas.includes(e)} onChange={(v) => setMarcadas((m) => (v ? [...m, e] : m.filter((x) => x !== e)))}>
              {e}
            </Caixa>
          ))}
          {!equipes.isPending && !nomesEquipes.length && <span className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhuma equipe no painel.</span>}
        </div>
        <button
          type="button"
          className="controle self-start"
          disabled={salvarEquipes.isPending}
          onClick={() => {
            setOk(null);
            salvarEquipes.mutate();
          }}
        >
          Salvar equipes
        </button>
      </fieldset>

      <div>
        <h4 className="rotulo mb-1">Recursos (personalização individual)</h4>
        <Tabela rotulo={`Recursos de ${nome}`}>
          <thead>
            <tr>
              <th className="text-left">Recurso</th>
              <th className="text-left">Nível</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(p.recursos).map(([rec, info]) => (
              <tr key={rec}>
                <td>{info.rotulo}</td>
                <td>
                  <select
                    className="controle font-normal"
                    aria-label={`${info.rotulo} para ${nome}`}
                    value={niveis.get(rec) ?? ""}
                    disabled={recurso.isPending}
                    onChange={(e) => {
                      setOk(null);
                      recurso.mutate({ recurso: rec, nivel: e.target.value || null });
                    }}
                  >
                    <option value="">Segue o perfil</option>
                    {p.niveis.map((n) => (
                      <option key={n} value={n}>{ROTULO_NIVEL[n] ?? n}</option>
                    ))}
                  </select>
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      </div>

      <div>
        <h4 className="rotulo mb-1">Ferramentas MCP (personalização individual)</h4>
        {ferramentas.isPending && <Carregando texto="Carregando ferramentas…" />}
        {ferramentas.isError && <AvisoErro erro={ferramentas.error} />}
        {ferramentas.data && !ferramentas.data.length && <Vazio texto="Nenhuma ferramenta cadastrada." />}
        {ferramentas.data && ferramentas.data.length > 0 && (
          <Tabela rotulo={`Ferramentas de ${nome}`}>
            <thead>
              <tr>
                <th className="text-left">Ferramenta</th>
                <th className="text-left">Acesso</th>
              </tr>
            </thead>
            <tbody>
              {ferramentas.data.map((f) => {
                const v = ferrs.get(f.tool_key);
                return (
                  <tr key={f.tool_key}>
                    <td>
                      <div className="font-medium break-all">{f.title || f.name}</div>
                      <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                        {f.integracao}
                        {f.bloqueio ? " · bloqueada" : f.enabled ? "" : " · desligada"}
                      </div>
                    </td>
                    <td>
                      <select
                        className="controle font-normal"
                        aria-label={`Acesso a ${f.name} para ${nome}`}
                        value={v === undefined ? "" : v ? "permitir" : "negar"}
                        disabled={ferramenta.isPending}
                        onChange={(e) => {
                          setOk(null);
                          const x = e.target.value;
                          ferramenta.mutate({ tool_key: f.tool_key, allowed: x === "" ? null : x === "permitir" });
                        }}
                      >
                        <option value="">Segue o perfil</option>
                        <option value="permitir">Permitir</option>
                        <option value="negar">Negar</option>
                      </select>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </Tabela>
        )}
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          “Permitir” não libera ferramenta bloqueada nem desligada.
        </p>
      </div>
    </div>
  );
}
