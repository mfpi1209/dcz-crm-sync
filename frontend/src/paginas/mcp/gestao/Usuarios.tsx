import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { Janela } from "../../configuracoes/Janela";
import { mcp } from "../cliente";
import {
  AvisoErro,
  Caixa,
  Campo,
  Carregando,
  CHAVE_USUARIOS,
  ENTRADA,
  num,
  ROTULO_PERFIL,
  Secao,
  Selo,
  Tabela,
  useConfirmacao,
  type UsuarioMcp,
  useUsuariosMcp,
  Vazio,
} from "../comum";

/**
 * Aba Usuários e acessos: liberação individual (sem linha = bloqueado), perfil no MCP, automação,
 * equipes que a pessoa gerencia e revogar todas as conexões dela.
 */
export function Usuarios() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useUsuariosMcp();
  const [filtro, setFiltro] = useState("");
  const [soLiberados, setSoLiberados] = useState(false);
  const [editando, setEditando] = useState<number | null>(null);

  const lista = useMemo(() => {
    const f = filtro.trim().toLowerCase();
    return (q.data?.usuarios ?? []).filter(
      (u) => (!soLiberados || u.liberado) && (!f || u.username.toLowerCase().includes(f) || String(u.id) === f || u.categoria.toLowerCase().includes(f)),
    );
  }, [q.data, filtro, soLiberados]);
  const escolhido = q.data?.usuarios.find((u) => u.id === editando) ?? null;

  function revogarTudo(u: UsuarioMcp) {
    c.pedir({
      titulo: `Revogar as conexões de ${u.username}`,
      texto: `As ${num(u.conexoes_ativas)} conexão(ões) ativa(s) caem na hora, em todos os clientes. O acesso continua liberado: a pessoa pode conectar de novo.`,
      acao: "Revogar todas",
      perigo: true,
      executar: () => mcp<{ revogadas: number }>(`/usuarios/${u.id}/revogar-tudo`, { method: "POST" }),
      sucesso: (r) => `${num((r as { revogadas?: number }).revogadas)} conexão(ões) revogada(s).`,
      depois: () => void qc.invalidateQueries({ queryKey: CHAVE_USUARIOS }),
    });
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <Secao titulo="Usuários do painel" icone="group">
        <div className="px-5 pb-3 flex flex-wrap items-end gap-3">
          <Campo rotulo="Buscar">
            <input className="controle font-normal w-56" value={filtro} onChange={(e) => setFiltro(e.target.value)} placeholder="nome, id ou categoria" />
          </Campo>
          <Caixa marcado={soLiberados} onChange={setSoLiberados}>
            Só liberados
          </Caixa>
          <p className="text-xs ml-auto" style={{ color: "var(--text-muted)" }}>
            Ninguém tem acesso até ser liberado aqui. Perfil admin e automação exigem admin no painel.
          </p>
        </div>
        {q.isPending && <div className="px-5"><Carregando texto="Carregando usuários…" /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !lista.length && <Vazio texto="Nenhum usuário encontrado." />}
        {lista.length > 0 && (
          <Tabela rotulo="Usuários e acessos ao MCP" alturaMax="70vh">
            <thead>
              <tr>
                <th className="text-left">Usuário</th>
                <th className="text-left">Perfil no MCP</th>
                <th className="text-left">Acesso</th>
                <th className="text-left">Equipes que gerencia</th>
                <th className="text-right">Conexões</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {lista.map((u) => (
                <tr key={u.id}>
                  <td>
                    <div className="font-medium break-all">{u.username}</div>
                    <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                      #{u.id} · {u.role}
                      {u.categoria ? ` · ${u.categoria}` : ""}
                    </div>
                  </td>
                  <td>
                    {ROTULO_PERFIL[u.perfil ?? u.perfil_deduzido] ?? u.perfil ?? u.perfil_deduzido}
                    {!u.perfil && <span className="text-[11px] ml-1" style={{ color: "var(--text-muted)" }}>automático</span>}
                  </td>
                  <td className="whitespace-nowrap">
                    {u.liberado ? <Selo cor="positivo">Liberado</Selo> : <Selo>Bloqueado</Selo>} {u.automacao && <Selo cor="destaque">Automação</Selo>}
                  </td>
                  <td className="text-xs">{u.equipes.join(", ") || "—"}</td>
                  <td className="text-right tabular-nums">{num(u.conexoes_ativas)}</td>
                  <td className="text-right whitespace-nowrap">
                    <button type="button" className="controle" aria-label={`Editar ${u.username}`} onClick={() => (c.limpar(), setEditando(u.id))}>
                      Editar
                    </button>{" "}
                    {u.conexoes_ativas > 0 && (
                      <button type="button" className="controle" aria-label={`Revogar conexões de ${u.username}`} onClick={() => revogarTudo(u)}>
                        Revogar conexões
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
      {escolhido && <EditorAcesso key={escolhido.id} u={escolhido} onFechar={() => setEditando(null)} />}
    </div>
  );
}

function EditorAcesso({ u, onFechar }: { u: UsuarioMcp; onFechar: () => void }) {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const [liberado, setLiberado] = useState(u.liberado);
  const [perfil, setPerfil] = useState(u.perfil ?? "");
  const [automacao, setAutomacao] = useState(u.automacao);
  const [observacao, setObservacao] = useState(u.observacao);
  const [marcadas, setMarcadas] = useState<string[]>(u.equipes);
  const equipes = useQuery({
    queryKey: ["mcp-admin", "equipes"],
    queryFn: () => mcp<{ equipes: { nome: string; membros: number }[] }>("/equipes"),
    staleTime: 5 * 60_000,
  });
  const adminNoPainel = u.role === "admin";
  const atualizar = () => void qc.invalidateQueries({ queryKey: CHAVE_USUARIOS });

  function salvarAcesso() {
    const p = perfil || null;
    // Mesma regra do serviço: liberar, ligar automação ou trocar o perfil amplia acesso.
    const precisa = (liberado && !u.liberado) || (automacao && !u.automacao) || (p !== null && p !== u.perfil);
    c.enviar(
      {
        titulo: `Salvar o acesso de ${u.username}`,
        texto: (
          <ul className="list-disc ml-5">
            <li>Acesso: {liberado ? "liberado" : "bloqueado (as conexões dele caem na hora)"}</li>
            <li>Perfil: {p ? ROTULO_PERFIL[p] : `automático (${ROTULO_PERFIL[u.perfil_deduzido] ?? u.perfil_deduzido})`}</li>
            <li>Automação (n8n): {automacao ? "sim" : "não"}</li>
          </ul>
        ),
        acao: "Salvar acesso",
        executar: (confirmacao) =>
          mcp(`/usuarios/${u.id}/acesso`, { method: "PUT", corpo: { enabled: liberado, perfil: p, automacao, observacao, confirmacao } }),
        sucesso: "Acesso salvo.",
        depois: atualizar,
      },
      precisa,
    );
  }

  function salvarEquipes() {
    const novas = marcadas.filter((e) => !u.equipes.includes(e));
    c.enviar(
      {
        titulo: `Equipes que ${u.username} gerencia`,
        texto: `Com "Equipe" no perfil, a pessoa passa a ver os dados de: ${novas.join(", ")}.`,
        acao: "Salvar equipes",
        executar: (confirmacao) => mcp(`/usuarios/${u.id}/equipes`, { method: "PUT", corpo: { equipes: marcadas, confirmacao } }),
        sucesso: "Equipes salvas.",
        depois: atualizar,
      },
      novas.length > 0,
    );
  }

  const nomesEquipes = Array.from(new Set([...(equipes.data?.equipes.map((e) => e.nome) ?? []), ...u.equipes])).sort();

  return (
    <Janela
      titulo={`Acesso de ${u.username}`}
      onFechar={onFechar}
      rodape={
        <button type="button" className="controle" onClick={onFechar}>
          Fechar
        </button>
      }
    >
      <div className="flex flex-col gap-4">
        {c.dialogo}
        {c.mensagens}
        <fieldset className="flex flex-col gap-3">
          <legend className="rotulo mb-1">Acesso ao MCP</legend>
          <Caixa marcado={liberado} onChange={setLiberado}>
            Liberado para conectar clientes externos
          </Caixa>
          <Campo rotulo="Perfil no MCP" ajuda={adminNoPainel ? "Admin no painel." : "Perfil admin só para quem é admin no painel."}>
            <select className={`${ENTRADA} sm:max-w-xs`} value={perfil} onChange={(e) => setPerfil(e.target.value)}>
              <option value="">Automático ({ROTULO_PERFIL[u.perfil_deduzido] ?? u.perfil_deduzido})</option>
              <option value="admin" disabled={!adminNoPainel}>
                Admin
              </option>
              <option value="gestao">Gestão</option>
              <option value="consultor">Consultor</option>
            </select>
          </Campo>
          <Caixa marcado={automacao} onChange={setAutomacao} desligado={!adminNoPainel && !automacao}>
            Automação (credencial para n8n; só admin da equipe de TI)
          </Caixa>
          <Campo rotulo="Observação">
            <input className={ENTRADA} maxLength={300} value={observacao} onChange={(e) => setObservacao(e.target.value)} />
          </Campo>
          <button type="button" className="controle controle-primario self-start" disabled={c.ocupado} onClick={salvarAcesso}>
            Salvar acesso
          </button>
        </fieldset>

        <fieldset className="flex flex-col gap-2 border-t pt-4" style={{ borderColor: "var(--border-subtle)" }}>
          <legend className="rotulo mb-1">Equipes que gerencia (perfil Gestão)</legend>
          {equipes.isPending && <Carregando texto="Carregando equipes…" />}
          {equipes.isError && <AvisoErro erro={equipes.error} />}
          <div className="flex flex-wrap gap-3">
            {nomesEquipes.map((e) => (
              <Caixa key={e} marcado={marcadas.includes(e)} onChange={(v) => setMarcadas((m) => (v ? [...m, e] : m.filter((x) => x !== e)))}>
                {e}
              </Caixa>
            ))}
            {!equipes.isPending && !nomesEquipes.length && (
              <span className="text-sm" style={{ color: "var(--text-muted)" }}>
                Nenhuma equipe na Premiação.
              </span>
            )}
          </div>
          <button type="button" className="controle self-start" disabled={c.ocupado} onClick={salvarEquipes}>
            Salvar equipes
          </button>
        </fieldset>
      </div>
    </Janela>
  );
}
