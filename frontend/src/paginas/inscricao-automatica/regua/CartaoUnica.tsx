import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Selo } from "../Selo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";
import { chavesRegua, NOME_MENSAGEM } from "./dados";
import type { Regua, RespostaRegua } from "./tipos";

interface Pedido {
  titulo: string;
  texto: string;
  acao: string;
  perigo?: boolean;
  rota: string;
  corpo: unknown;
  aviso: string;
}

/**
 * "Automação da régua no CRM Bwipo": a régua inteira como uma automação só, com uma rota por tag.
 * Juntar e ligar/desligar são ações de admin, sempre com confirmação; quem opera só vê o estado.
 */
export function CartaoUnica({ regua, onAviso }: { regua: Regua; onAviso: (texto: string) => void }) {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const u = regua.unica ?? null;

  // serviço antigo (sem o campo) ou nada a mostrar: a tela segue como antes
  if (!u && !regua.podeUnificar) return null;

  const rodar = (p: Pedido) => async () => {
    const r = await chamarBruto<{ regua?: Regua }>(p.rota, { method: "POST", corpo: p.corpo });
    if (!r.ok) return erroDe(r);
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    else void cliente.invalidateQueries({ queryKey: chavesRegua.regua });
    onAviso(p.aviso);
  };

  function juntar() {
    setPedido({
      titulo: "Juntar a régua numa automação só?",
      texto:
        "Cria uma automação no CRM Bwipo com um caminho para cada tag. Todas as mensagens começam desligadas. As automações antigas ficam como estão (desligadas), para você apagar depois.",
      acao: "Juntar numa automação só",
      rota: "orq/regua/unificar",
      corpo: {},
      aviso: "Régua juntada numa automação só. Todas as mensagens começam desligadas.",
    });
  }

  function converter() {
    setPedido({
      titulo: "Converter a régua para gatilho + condição?",
      texto:
        "A automação no CRM Bwipo passa a ter um gatilho só (a tag da régua) e um nó Condição com uma regra por mensagem, do estágio mais adiantado para o primeiro. Cada mensagem continua ligada ou desligada como está.",
      acao: "Converter",
      rota: "orq/regua/unificar",
      corpo: {},
      aviso: "Régua convertida para gatilho + condição.",
    });
  }

  function alternar(ativa: boolean) {
    setPedido({
      titulo: ativa ? "Ligar a régua?" : "Desligar a régua?",
      texto: ativa
        ? "Liga a automação da régua no CRM Bwipo. Enviam só as mensagens que estão ligadas, cada uma com a sua chave."
        : "Para todas as mensagens de uma vez. Cada mensagem também tem a sua chave, que continua como está.",
      acao: ativa ? "Ligar a régua" : "Desligar a régua",
      perigo: ativa,
      rota: "orq/regua/unica/estado",
      corpo: { ativa },
      aviso: ativa ? "Régua ligada." : "Régua desligada.",
    });
  }

  return (
    <section aria-label="Automação da régua no CRM Bwipo" className="flex flex-col gap-2 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <h4 className="text-[11px] font-bold uppercase tracking-[0.08em]" style={{ color: "var(--text-secondary)" }}>Automação da régua no CRM Bwipo</h4>
      {u ? (
        <>
          <div className="flex items-center gap-2 flex-wrap text-sm">
            <b>{u.nome ?? "Régua da inscrição"}</b>
            {u.ativa === null ? (
              <Selo tom="neutro">Sem leitura do CRM Bwipo</Selo>
            ) : (
              <Selo tom={u.ativa ? "ok" : "atencao"} ponto>{u.ativa ? "Ligada" : "Desligada"}</Selo>
            )}
            <span data-testid="unica-contagem" className="text-xs" style={{ color: "var(--text-muted)" }}>{`${u.ligadas} de ${u.rotas.length} mensagens ligadas`}</span>
            {admin && u.ativa !== null && (
              <button type="button" className={u.ativa ? "controle" : "controle controle-primario"} onClick={() => alternar(!u.ativa)}>
                {u.ativa ? "Desligar a régua" : "Ligar a régua"}
              </button>
            )}
          </div>
          {u.formato === "condicao" && u.gatilho?.tagName && (
            <p className="text-xs m-0" data-testid="unica-gatilho" style={{ color: "var(--text-secondary)" }}>
              {`Gatilho: tag "${u.gatilho.tagName}" (o serviço coloca a cada mensagem). Condições, nesta ordem: `}
              {(regua.ordemMensagens ?? u.rotas.map((x) => x.chave)).map((k) => NOME_MENSAGEM[k] ?? k).join(" → ")}
              {". Senão, nada."}
            </p>
          )}
          {u.formato === "tagRoutes" && (
            <div className="flex items-center gap-2 flex-wrap text-xs" style={{ color: "var(--text-secondary)" }}>
              <span>Formato antigo (um caminho por tag). O novo usa uma tag de gatilho e um nó Condição.</span>
              {admin && (
                <button type="button" className="controle" onClick={converter}>Converter para gatilho + condição</button>
              )}
            </div>
          )}
          <small className="text-xs" style={{ color: "var(--text-muted)" }}>
            Desligar a régua para o envio de todas as mensagens de uma vez. Cada mensagem também tem a sua chave.
          </small>
        </>
      ) : (
        <div className="flex items-center gap-2 flex-wrap text-sm">
          <span>Hoje cada mensagem é uma automação separada no CRM Bwipo.</span>
          {admin && (
            <button type="button" className="controle controle-primario" onClick={juntar}>Juntar numa automação só</button>
          )}
        </div>
      )}
      {pedido && (
        <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} perigo={pedido.perigo} onConfirmar={rodar(pedido)} onCancelar={() => setPedido(null)} />
      )}
    </section>
  );
}
