import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { type Conexao, mcp } from "../cliente";
import {
  AREA,
  AvisoErro,
  Caixa,
  Campo,
  Carregando,
  dataHora,
  ENTRADA,
  ESTILO_AREA,
  qs,
  Secao,
  Selo,
  Tabela,
  TextoCopiavel,
  useConfirmacao,
  useFerramentasMcp,
  useNomeUsuario,
  useUsuariosMcp,
  Vazio,
} from "../comum";

/**
 * Aba Sessões e credenciais: conexões (login OAuth e automação) com revogar, e as credenciais de
 * automação (n8n). A credencial nova aparece UMA vez, na hora em que é criada; o serviço só guarda o hash.
 */
export function Sessoes() {
  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <ListaSessoes />
      <Credenciais />
    </div>
  );
}

function ListaSessoes() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const usuarios = useUsuariosMcp();
  const nome = useNomeUsuario();
  const [ativas, setAtivas] = useState(true);
  const [uid, setUid] = useState("");
  const chave = ["mcp-admin", "sessoes", ativas, uid];
  const q = useQuery({
    queryKey: chave,
    queryFn: () => mcp<{ sessoes: Conexao[] }>(`/sessoes${qs({ ativas: ativas ? "true" : "false", user_id: uid })}`),
  });

  function revogar(s: Conexao) {
    c.pedir({
      titulo: `Revogar a conexão de ${nome(s.user_id)}`,
      texto: `${s.cliente} (${s.plataforma}) perde o acesso na hora.`,
      acao: "Revogar",
      perigo: true,
      executar: () => mcp(`/sessoes/${encodeURIComponent(s.id)}/revogar`, { method: "POST" }),
      sucesso: "Conexão revogada.",
      depois: () => void qc.invalidateQueries({ queryKey: ["mcp-admin", "sessoes"] }),
    });
  }

  return (
    <Secao titulo="Sessões (conexões)" icone="devices">
      <div className="px-5 pb-3 flex flex-wrap items-end gap-3">
        {c.dialogo}
        <Campo rotulo="Usuário">
          <select className="controle font-normal max-w-xs" value={uid} onChange={(e) => setUid(e.target.value)}>
            <option value="">Todos</option>
            {(usuarios.data?.usuarios ?? []).map((u) => (
              <option key={u.id} value={u.id}>
                {u.username} (#{u.id})
              </option>
            ))}
          </select>
        </Campo>
        <Caixa marcado={ativas} onChange={setAtivas}>
          Só ativas
        </Caixa>
      </div>
      <div className="px-5 flex flex-col gap-2">{c.mensagens}</div>
      {q.isPending && <div className="px-5"><Carregando /></div>}
      {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
      {q.data && !q.data.sessoes.length && <Vazio texto={ativas ? "Nenhuma conexão ativa." : "Nenhuma conexão."} />}
      {q.data && q.data.sessoes.length > 0 && (
        <Tabela rotulo="Sessões do MCP" alturaMax="60vh">
          <thead>
            <tr>
              <th className="text-left">Usuário</th>
              <th className="text-left">Cliente</th>
              <th className="text-left">Tipo</th>
              <th className="text-left">Escopos</th>
              <th className="text-left">Criada</th>
              <th className="text-left">Último uso</th>
              <th className="text-left">Vence</th>
              <th className="text-left">Situação</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {q.data.sessoes.map((s) => {
              const ativa = !s.revogada_em && (!s.expira_em || new Date(s.expira_em).getTime() > Date.now());
              return (
                <tr key={s.id}>
                  <td className="whitespace-nowrap">{nome(s.user_id)}</td>
                  <td>
                    <div className="font-medium break-all">{s.cliente}</div>
                    <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{s.plataforma}</div>
                  </td>
                  <td>{s.tipo === "automacao" ? "Automação" : "OAuth"}</td>
                  <td className="text-xs">{(s.escopos ?? []).join(", ")}</td>
                  <td className="whitespace-nowrap">{dataHora(s.criado_em)}</td>
                  <td className="whitespace-nowrap">
                    {dataHora(s.ultimo_uso_em)}
                    {s.ultimo_ip && <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{s.ultimo_ip}</div>}
                  </td>
                  <td className="whitespace-nowrap">{dataHora(s.expira_em)}</td>
                  <td>
                    {s.revogada_em ? <Selo titulo={s.motivo_revogacao ?? undefined}>Revogada</Selo> : ativa ? <Selo cor="positivo">Ativa</Selo> : <Selo>Vencida</Selo>}
                  </td>
                  <td className="text-right">
                    {ativa && (
                      <button type="button" className="controle" aria-label={`Revogar sessão ${s.id}`} onClick={() => revogar(s)}>
                        Revogar
                      </button>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </Tabela>
      )}
    </Secao>
  );
}

interface Credencial {
  id: string;
  nome: string;
  prefixo: string;
  owner_user_id: number;
  ferramentas: string[];
  ips: string[];
  criado_em: string | null;
  expira_em: string | null;
  revogada_em: string | null;
  ultimo_uso_em: string | null;
  session_id: string;
}

interface Criada {
  id: string;
  credencial: string;
  expira_em: string;
  aviso: string;
}

function Credenciais() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const nome = useNomeUsuario();
  const chave = ["mcp-admin", "credenciais"];
  const q = useQuery({ queryKey: chave, queryFn: () => mcp<{ credenciais: Credencial[]; pode_criar: boolean }>("/credenciais") });
  const ferramentas = useFerramentasMcp();
  const [nomeCred, setNomeCred] = useState("");
  const [marcadas, setMarcadas] = useState<string[]>([]);
  const [ips, setIps] = useState("");
  const [dias, setDias] = useState(90);
  // A credencial em texto só existe aqui, na memória desta tela, até "Já copiei".
  const [criada, setCriada] = useState<Criada | null>(null);
  const atualizar = () => void qc.invalidateQueries({ queryKey: chave });

  function criar() {
    const listaIps = ips
      .split(/[\s,;]+/)
      .map((x) => x.trim())
      .filter(Boolean);
    c.pedir({
      titulo: "Criar credencial de automação",
      texto: `“${nomeCred.trim()}” com ${marcadas.length} ferramenta(s), válida por ${dias} dia(s)${listaIps.length ? `, só dos IPs ${listaIps.join(", ")}` : ", de qualquer IP"}. A credencial aparece uma única vez.`,
      acao: "Criar credencial",
      exige: "frase",
      executar: (confirmacao) =>
        mcp<Criada>("/credenciais", { method: "POST", corpo: { nome: nomeCred.trim(), ferramentas: marcadas, ips: listaIps, dias, confirmacao } }),
      depois: (r) => {
        setCriada(r as Criada);
        setNomeCred("");
        setMarcadas([]);
        setIps("");
        atualizar();
      },
    });
  }

  function revogar(x: Credencial) {
    c.pedir({
      titulo: `Revogar a credencial “${x.nome}”`,
      texto: "A automação que usa esta credencial para de funcionar na hora. Não dá para desfazer: crie outra se precisar.",
      acao: "Revogar",
      perigo: true,
      executar: () => mcp(`/credenciais/${encodeURIComponent(x.id)}/revogar`, { method: "POST" }),
      sucesso: "Credencial revogada.",
      depois: atualizar,
    });
  }

  const podeCriar = !!q.data?.pode_criar;
  const valido = nomeCred.trim().length >= 3 && marcadas.length > 0 && dias >= 1 && dias <= 365;

  return (
    <Secao titulo="Credenciais de automação (n8n)" icone="key">
      <div className="px-5 pb-3 flex flex-col gap-3">
        {c.dialogo}
        {c.mensagens}
        {criada && (
          <div className="cartao p-4 flex flex-col gap-2" role="alert" style={{ borderColor: "var(--aviso)" }} aria-label="Credencial criada">
            <p className="text-sm font-semibold flex items-center gap-1" style={{ color: "var(--aviso)" }}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>warning</span>
              {criada.aviso || "Copie agora: a credencial não aparece de novo."}
            </p>
            <TextoCopiavel rotulo="Credencial" texto={criada.credencial} />
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              Vence em {dataHora(criada.expira_em)}. Guarde no cofre de senhas do n8n (Bearer Auth); não mande por chat nem e-mail.
            </p>
            <button type="button" className="controle self-start" onClick={() => setCriada(null)}>
              Já copiei, esconder
            </button>
          </div>
        )}
      </div>
      {q.isPending && <div className="px-5"><Carregando /></div>}
      {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
      {q.data && !q.data.credenciais.length && <Vazio texto="Nenhuma credencial." />}
      {q.data && q.data.credenciais.length > 0 && (
        <Tabela rotulo="Credenciais de automação">
          <thead>
            <tr>
              <th className="text-left">Nome</th>
              <th className="text-left">Dono</th>
              <th className="text-left">Ferramentas</th>
              <th className="text-left">IPs</th>
              <th className="text-left">Último uso</th>
              <th className="text-left">Vence</th>
              <th className="text-left">Situação</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {q.data.credenciais.map((x) => (
              <tr key={x.id}>
                <td>
                  <div className="font-medium">{x.nome}</div>
                  <div className="text-[11px] font-mono" style={{ color: "var(--text-muted)" }}>{x.prefixo}…</div>
                </td>
                <td className="whitespace-nowrap">{nome(x.owner_user_id)}</td>
                <td className="text-xs">{x.ferramentas.join(", ")}</td>
                <td className="text-xs">{x.ips.length ? x.ips.join(", ") : "qualquer"}</td>
                <td className="whitespace-nowrap">{dataHora(x.ultimo_uso_em)}</td>
                <td className="whitespace-nowrap">{dataHora(x.expira_em)}</td>
                <td>{x.revogada_em ? <Selo>Revogada</Selo> : <Selo cor="positivo">Ativa</Selo>}</td>
                <td className="text-right">
                  {!x.revogada_em && (
                    <button type="button" className="controle" aria-label={`Revogar credencial ${x.nome}`} onClick={() => revogar(x)}>
                      Revogar
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
      <div className="px-5 py-4 flex flex-col gap-3 border-t" style={{ borderColor: "var(--border-subtle)" }}>
        <h3 className="text-sm font-semibold">Nova credencial</h3>
        {q.data && !podeCriar ? (
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            Só um ADMIN da equipe de TI, liberado para automação em Usuários e acessos, cria credenciais.
          </p>
        ) : (
          <>
            <div className="grid gap-3 sm:grid-cols-[1fr_140px]">
              <Campo rotulo="Nome (para reconhecer depois)">
                <input className={ENTRADA} value={nomeCred} maxLength={120} onChange={(e) => setNomeCred(e.target.value)} placeholder="ex.: n8n relatório diário" />
              </Campo>
              <Campo rotulo="Validade (dias)">
                <input className={ENTRADA} type="number" min={1} max={365} value={dias} onChange={(e) => setDias(Number(e.target.value) || 0)} />
              </Campo>
            </div>
            <Campo rotulo="IPs ou faixas permitidos (opcional, um por linha)">
              <textarea className={AREA} style={ESTILO_AREA} rows={2} value={ips} onChange={(e) => setIps(e.target.value)} placeholder={"203.0.113.10\n198.51.100.0/24"} />
            </Campo>
            <fieldset className="flex flex-col gap-1">
              <legend className="rotulo mb-1">Ferramentas que a credencial pode usar</legend>
              {ferramentas.isPending && <Carregando texto="Carregando ferramentas…" />}
              {ferramentas.isError && <AvisoErro erro={ferramentas.error} />}
              <div className="grid gap-1 sm:grid-cols-2 lg:grid-cols-3">
                {(ferramentas.data?.ferramentas ?? []).map((f) => (
                  <Caixa key={f.nome} marcado={marcadas.includes(f.nome)} onChange={(v) => setMarcadas((m) => (v ? [...m, f.nome] : m.filter((x) => x !== f.nome)))}>
                    <span className="break-all">{f.nome}</span>
                    {f.acao === "escrita" && <span className="text-[11px] ml-1" style={{ color: "var(--aviso)" }}>escrita</span>}
                  </Caixa>
                ))}
              </div>
            </fieldset>
            <button type="button" className="controle controle-primario self-start" disabled={!valido || c.ocupado} onClick={criar}>
              Criar credencial…
            </button>
          </>
        )}
      </div>
    </Secao>
  );
}
