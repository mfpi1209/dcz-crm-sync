import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { CartaoAcao, pedidosDaAcao } from "../CartaoAcao";
import { type AcaoMcp, mcp } from "../cliente";
import { AvisoErro, Campo, Carregando, qs, Secao, STATUS_ACAO, useConfirmacao, useNomeUsuario, Vazio } from "../comum";

/**
 * Aba Ações e confirmações: tudo o que os clientes externos pediram e que precisa de confirmação.
 * Aqui o admin confirma (com o código) só os pedidos de privilégio; os demais são confirmados pelo
 * próprio solicitante em Minhas conexões MCP. Se a mudança é para o próprio solicitante, outro admin confirma.
 */
export function Acoes({ euId, acaoLink }: { euId: number; acaoLink: string | null }) {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const nome = useNomeUsuario();
  const [status, setStatus] = useState(acaoLink ? "" : "pendente");
  const chave = ["mcp-admin", "acoes", status];
  const q = useQuery({
    queryKey: chave,
    queryFn: () => mcp<{ acoes: AcaoMcp[] }>(`/acoes${qs({ status })}`),
    refetchInterval: 30_000,
  });
  const atualizar = () => void qc.invalidateQueries({ queryKey: ["mcp-admin", "acoes"] });
  const rodar = (caminho: string, corpo: unknown) => mcp(caminho, { method: "POST", corpo });

  const lista = q.data?.acoes ?? [];
  const daUrl = acaoLink ? lista.find((a) => a.id === acaoLink) : undefined;
  const ordenadas = daUrl ? [daUrl, ...lista.filter((a) => a.id !== daUrl.id)] : lista;

  return (
    <div className="flex flex-col gap-4 max-w-5xl">
      {c.dialogo}
      {c.mensagens}
      <Secao titulo="Ações pedidas pelos clientes externos" icone="task_alt">
        <div className="px-5 pb-5 flex flex-col gap-3">
          <div className="flex flex-wrap items-end gap-3">
            <Campo rotulo="Situação">
              <select className="controle font-normal" value={status} onChange={(e) => setStatus(e.target.value)}>
                <option value="">Todas</option>
                {Object.entries(STATUS_ACAO).map(([k, v]) => (
                  <option key={k} value={k}>
                    {v.rotulo}
                  </option>
                ))}
              </select>
            </Campo>
            <p className="text-xs max-w-xl" style={{ color: "var(--text-muted)" }}>
              Nada é executado antes da confirmação. Privilégio: só um administrador confirma, digitando o código; se a mudança é para quem pediu,
              outro administrador. Sensível e destrutiva: o próprio solicitante confirma em Minhas conexões MCP.
            </p>
          </div>
          {q.isPending && <Carregando />}
          {q.isError && <AvisoErro erro={q.error} />}
          {acaoLink && q.data && !daUrl && (
            <p className="text-sm" role="status" style={{ color: "var(--aviso)" }}>
              A ação do link não aparece nesta lista (troque a situação para “Todas”).
            </p>
          )}
          {q.data && !ordenadas.length && <Vazio texto={status === "pendente" ? "Nenhuma ação pendente." : "Nenhuma ação."} />}
          {ordenadas.map((a) => {
            const p = pedidosDaAcao(a, "/acoes", rodar, atualizar);
            const doAdmin = a.so_admin_confirma;
            const proprio = a.exige_outro_admin && a.user_id === euId;
            return (
              <CartaoAcao
                key={a.id}
                acao={a}
                solicitante={nome(a.user_id)}
                destaque={a.id === daUrl?.id}
                aviso={
                  !doAdmin
                    ? "Quem confirma é o próprio solicitante, em Minhas conexões MCP."
                    : proprio
                      ? "A mudança é para você: outro administrador precisa confirmar."
                      : undefined
                }
                onConfirmar={doAdmin && !proprio ? () => c.pedir(p.confirmar) : undefined}
                onCancelar={doAdmin ? () => c.pedir(p.cancelar) : undefined}
              />
            );
          })}
        </div>
      </Secao>
    </div>
  );
}
