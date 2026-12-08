import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { CartaoAcao, pedidosDaAcao } from "./mcp/CartaoAcao";
import { type AcaoMcp, type Conexao, type Efetivas, type EuMcp, mcp } from "./mcp/cliente";
import {
  AvisoErro,
  Carregando,
  dataHora,
  RISCO,
  ROTULO_NIVEL,
  ROTULO_PERFIL,
  Secao,
  Selo,
  Tabela,
  TextoCopiavel,
  textoErro,
  useConfirmacao,
  Vazio,
  acaoDaUrl,
} from "./mcp/comum";

/**
 * Minhas conexões MCP (página `mcp_conexoes`, 08/12/2026): qualquer usuário logado, com MCP_ENABLED=1.
 * Mostra o endereço do MCP e como configurar cada cliente (ChatGPT, Claude, Gemini…), as conexões
 * da pessoa (com revogar), as ações que esperam a confirmação dela e o que ela pode ver pelo MCP.
 * Quem decide tudo é o serviço `mcp_service/`; a tela só mostra e pede.
 */

interface Instrucoes {
  mcp_url: string;
  plataformas: { id: string; nome: string; passos: string[] }[];
}

const CHAVE = ["mcp-eu"];

export function McpConexoes() {
  const eu = useQuery({ queryKey: [...CHAVE, "eu"], queryFn: () => mcp<EuMcp>("/eu"), staleTime: 60_000 });

  if (eu.isPending) return <p className="py-16 text-center text-sm" style={{ color: "var(--text-muted)" }}>Abrindo suas conexões…</p>;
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
  const u = eu.data;
  return (
    <div className="flex flex-col gap-4 max-w-6xl min-w-0">
      {!u.acesso && (
        <div className="cartao p-4 flex items-start gap-2 text-sm" role="alert" style={{ color: "var(--aviso)" }}>
          <span className="material-symbols-outlined text-[20px]" aria-hidden>lock</span>
          <div>
            <p className="font-semibold">Seu usuário ainda não está liberado para o MCP.</p>
            <p style={{ color: "var(--text-secondary)" }}>
              Um administrador do painel precisa liberar o seu acesso em Gerenciamento MCP → Usuários e acessos. Até lá, os clientes externos
              (ChatGPT, Claude, Gemini…) não conseguem se conectar com o seu login.
            </p>
          </div>
        </div>
      )}
      {!u.servico_ativo && (
        <div className="cartao p-4 text-sm flex items-center gap-2" role="status" style={{ color: "var(--aviso)" }}>
          <span className="material-symbols-outlined text-[20px]" aria-hidden>power_off</span>
          O acesso externo ao painel está desligado no momento. As conexões voltam a funcionar quando um administrador religar.
        </div>
      )}
      <Instrucoes urlPadrao={u.mcp_url} />
      <MinhasAcoes />
      <MinhasConexoes />
      <MinhasPermissoes perfil={u.perfil} />
    </div>
  );
}

function Instrucoes({ urlPadrao }: { urlPadrao: string }) {
  const q = useQuery({ queryKey: [...CHAVE, "instrucoes"], queryFn: () => mcp<Instrucoes>("/instrucoes"), staleTime: 5 * 60_000 });
  const [escolhida, setEscolhida] = useState<string | null>(null);
  const url = q.data?.mcp_url || urlPadrao;
  const plataformas = q.data?.plataformas ?? [];
  const atual = plataformas.find((p) => p.id === escolhida) ?? plataformas[0];
  return (
    <Secao titulo="Como conectar" icone="link">
      <div className="px-5 pb-5 flex flex-col gap-4">
        {url && <TextoCopiavel rotulo="Endereço do MCP" texto={url} />}
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Ao conectar, o cliente abre o login do painel: entre com o seu usuário e a sua senha do painel. A senha nunca é enviada ao cliente
          externo, e você pode revogar a conexão aqui a qualquer momento.
        </p>
        {q.isPending && <Carregando texto="Carregando as instruções…" />}
        {q.isError && <AvisoErro erro={q.error} />}
        {plataformas.length > 0 && atual && (
          <>
            <nav className="overflow-x-auto max-w-full pb-1" aria-label="Plataformas">
              <div className="segmentado">
                {plataformas.map((p) => (
                  <button key={p.id} type="button" aria-pressed={p.id === atual.id} onClick={() => setEscolhida(p.id)} className="whitespace-nowrap">
                    {p.nome}
                  </button>
                ))}
              </div>
            </nav>
            <ol className="list-decimal ml-5 text-sm flex flex-col gap-1" aria-label={`Passos para ${atual.nome}`}>
              {atual.passos.map((passo, i) => (
                <li key={i} className="break-words">
                  {passo}
                </li>
              ))}
            </ol>
          </>
        )}
      </div>
    </Secao>
  );
}

function MinhasAcoes() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useQuery({
    queryKey: [...CHAVE, "acoes"],
    queryFn: () => mcp<{ acoes: AcaoMcp[] }>("/minhas/acoes"),
    refetchInterval: 30_000,
  });
  const [linkada] = useState(acaoDaUrl);
  const [todas, setTodas] = useState(false);
  const atualizar = () => void qc.invalidateQueries({ queryKey: [...CHAVE, "acoes"] });
  const rodar = (caminho: string, corpo: unknown) => mcp(caminho, { method: "POST", corpo });

  const lista = q.data?.acoes ?? [];
  const pendentes = lista.filter((a) => a.status === "pendente");
  const daUrl = linkada ? lista.find((a) => a.id === linkada) : undefined;
  const visiveis = (todas ? lista : pendentes).filter((a) => a.id !== daUrl?.id);
  const ordenadas = daUrl ? [daUrl, ...visiveis] : visiveis;

  return (
    <Secao
      titulo="Ações aguardando sua confirmação"
      icone="task_alt"
      acoes={
        <label className="text-xs inline-flex items-center gap-1 cursor-pointer">
          <input type="checkbox" checked={todas} onChange={(e) => setTodas(e.target.checked)} />
          Mostrar também as já finalizadas
        </label>
      }
    >
      <div className="px-5 pb-5 flex flex-col gap-3">
        {c.dialogo}
        {c.mensagens}
        {q.isPending && <Carregando />}
        {q.isError && <AvisoErro erro={q.error} />}
        {linkada && q.data && !daUrl && (
          <p className="text-sm" role="status" style={{ color: "var(--aviso)" }}>
            A ação do link não está entre as suas (ou já saiu da lista). Pedidos de privilégio são confirmados por um administrador em
            Gerenciamento MCP.
          </p>
        )}
        {q.data && !ordenadas.length && <Vazio texto={todas ? "Nenhuma ação pedida pelos seus clientes externos." : "Nenhuma ação pendente."} />}
        {ordenadas.map((a) => {
          const p = pedidosDaAcao(a, "/minhas/acoes", rodar, atualizar);
          // Pedido de privilégio: quem pediu só acompanha (e pode cancelar); um administrador confirma na gestão.
          const privilegio = a.so_admin_confirma === true;
          return (
            <CartaoAcao
              key={a.id}
              acao={a}
              destaque={a.id === daUrl?.id}
              aviso={privilegio ? "Pedido de privilégio: um administrador confirma em Gerenciamento MCP." : undefined}
              onConfirmar={privilegio ? undefined : () => c.pedir(p.confirmar)}
              onCancelar={() => c.pedir(p.cancelar)}
            />
          );
        })}
      </div>
    </Secao>
  );
}

function MinhasConexoes() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useQuery({ queryKey: [...CHAVE, "conexoes"], queryFn: () => mcp<{ conexoes: Conexao[] }>("/minhas/conexoes") });
  const [todas, setTodas] = useState(false);
  const agora = Date.now();
  const ativa = (x: Conexao) => !x.revogada_em && (!x.expira_em || new Date(x.expira_em).getTime() > agora);
  const lista = (q.data?.conexoes ?? []).filter((x) => todas || ativa(x));

  function revogar(x: Conexao) {
    c.pedir({
      titulo: `Revogar a conexão com ${x.cliente}`,
      texto: "O cliente externo perde o acesso na hora. Para voltar a usar, conecte de novo pelo cliente.",
      acao: "Revogar",
      perigo: true,
      executar: () => mcp(`/minhas/conexoes/${encodeURIComponent(x.id)}/revogar`, { method: "POST" }),
      sucesso: "Conexão revogada.",
      depois: () => void qc.invalidateQueries({ queryKey: [...CHAVE, "conexoes"] }),
    });
  }

  return (
    <Secao
      titulo="Minhas conexões"
      icone="devices"
      acoes={
        <label className="text-xs inline-flex items-center gap-1 cursor-pointer">
          <input type="checkbox" checked={todas} onChange={(e) => setTodas(e.target.checked)} />
          Mostrar revogadas e vencidas
        </label>
      }
    >
      <div className="px-5 pb-2 flex flex-col gap-2">
        {c.dialogo}
        {c.mensagens}
        {q.isPending && <Carregando />}
        {q.isError && <AvisoErro erro={q.error} />}
      </div>
      {q.data && !lista.length && <Vazio texto={todas ? "Nenhuma conexão ainda." : "Nenhuma conexão ativa."} />}
      {lista.length > 0 && (
        <Tabela rotulo="Minhas conexões">
          <thead>
            <tr>
              <th className="text-left">Cliente</th>
              <th className="text-left">Tipo</th>
              <th className="text-left">Permissões</th>
              <th className="text-left">Criada</th>
              <th className="text-left">Último uso</th>
              <th className="text-left">Vence</th>
              <th className="text-left">Situação</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {lista.map((x) => (
              <tr key={x.id}>
                <td>
                  <div className="font-medium break-all">{x.cliente}</div>
                  <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{x.plataforma}</div>
                </td>
                <td>{x.tipo === "automacao" ? "Automação" : "Login (OAuth)"}</td>
                <td className="text-xs">{(x.escopos ?? []).map((e) => (e.endsWith("escrita") ? "escrita" : e.endsWith("leitura") ? "leitura" : e)).join(", ")}</td>
                <td className="whitespace-nowrap">{dataHora(x.criado_em)}</td>
                <td className="whitespace-nowrap">{dataHora(x.ultimo_uso_em)}</td>
                <td className="whitespace-nowrap">{dataHora(x.expira_em)}</td>
                <td>
                  {x.revogada_em ? (
                    <Selo titulo={x.motivo_revogacao ?? undefined}>Revogada</Selo>
                  ) : ativa(x) ? (
                    <Selo cor="positivo">Ativa</Selo>
                  ) : (
                    <Selo>Vencida</Selo>
                  )}
                </td>
                <td className="text-right">
                  {ativa(x) && (
                    <button type="button" className="controle" aria-label={`Revogar ${x.cliente}`} onClick={() => revogar(x)}>
                      Revogar
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
    </Secao>
  );
}

function MinhasPermissoes({ perfil }: { perfil: string }) {
  const q = useQuery({ queryKey: [...CHAVE, "permissoes"], queryFn: () => mcp<Efetivas>("/minhas/permissoes") });
  return (
    <Secao titulo="O que você pode ver e fazer pelo MCP" icone="admin_panel_settings">
      <div className="px-5 pb-2 text-xs" style={{ color: "var(--text-muted)" }}>
        Perfil no MCP: <b>{ROTULO_PERFIL[perfil] ?? perfil}</b>. Nunca mais do que você vê no próprio painel; cada chamada é conferida de novo
        no servidor.
      </div>
      {q.isPending && <div className="px-5"><Carregando /></div>}
      {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
      {q.data && (
        <Tabela rotulo="Minhas permissões no MCP">
          <thead>
            <tr>
              <th className="text-left">Informação</th>
              <th className="text-left">Leitura</th>
              <th className="text-left">Escrita</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(q.data.recursos).map(([r, x]) => (
              <tr key={r}>
                <td>{x.rotulo}</td>
                <td>{ROTULO_NIVEL[x.leitura] ?? x.leitura}</td>
                <td>{ROTULO_NIVEL[x.escrita] ?? x.escrita}</td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
      {q.data && q.data.ferramentas.some((f) => f.acao === "escrita") && (
        <p className="text-xs px-5 py-3" style={{ color: "var(--text-muted)" }}>
          Ações que mudam dados ({q.data.ferramentas.filter((f) => f.acao === "escrita").map((f) => `${f.titulo} (${RISCO[f.risco]?.rotulo ?? f.risco})`).join(", ")}) só rodam se
          o administrador ligar e, conforme o risco, depois da sua confirmação nesta tela.
        </p>
      )}
    </Secao>
  );
}
