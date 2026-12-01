import { useMutation, useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import { chaves } from "../chaves";
import type { Aviso } from "../../../fixadas";
import type { Job } from "../tipos";
import { postar } from "./chamarOk";
import { Confirmar } from "./Confirmar";
import { textoErro } from "./formato";
import { useAdmin } from "./papel";
import type { AcaoJob } from "./TabelaJobs";

interface Pedido { acao: AcaoJob; job: Job; motivo?: string }

function textosDoPedido({ acao, job }: Pedido) {
  const id = job.id;
  if (acao === "devolver") {
    return {
      titulo: `Devolver ${id} ao CRM Bwipo?`,
      texto: "O resultado desta inscrição é enviado ao negócio no CRM Bwipo (campos, nota, tag e etapa, conforme a configuração do retorno). Se já foi devolvido antes, nada é reenviado.",
      acao: "Devolver ao CRM Bwipo",
      perigo: false,
      alertaTexto: false,
    };
  }
  if (acao === "ignorarBloqueio") {
    const b = job.bloqueio;
    return {
      titulo: "Reprocessar ignorando o pedido da loja?",
      texto: `Use só se você conferiu no SIAA que não existe inscrição de ${b?.forma ?? "esta forma"} em ${b?.ciclo ?? "este ciclo"} para este candidato. O pedido ${b?.orderId ?? ""} da loja será ignorado nesta tentativa; as outras travas continuam valendo.`,
      acao: "Reprocessar ignorando o pedido",
      perigo: true,
      alertaTexto: false,
    };
  }
  const revisao = acao === "reprocessar" && job.status === "revisao";
  return {
    titulo: acao === "cancelar" ? `Cancelar ${id}?` : `Inscrever ${job.resumo?.primeiroNome || ""} de novo?`,
    texto:
      acao === "cancelar"
        ? "A inscrição sai da fila e não será feita automaticamente."
        : revisao
          ? "Esta inscrição pode já ter gerado pedido na VTEX. Confira no SIAA antes: inscrever de novo pode duplicar a inscrição do candidato."
          : "A inscrição volta para o fim da fila e roda com a configuração atual.",
    acao: acao === "cancelar" ? "Cancelar inscrição" : revisao ? "Já conferi, inscrever de novo" : "Inscrever de novo",
    perigo: revisao || acao === "cancelar",
    alertaTexto: revisao,
  };
}

/**
 * Ações de uma inscrição (reprocessar, cancelar, devolver, ignorar bloqueio) com confirmação,
 * mutação, aviso e invalidação, para a Fila e a Visão geral. `confirmacao` é o modal a renderizar.
 */
export function useAcoesJob(mostrar: (tipo: Aviso["tipo"], texto: string) => void): {
  acoes: { admin: boolean; onAcao: (a: AcaoJob, j: Job) => void };
  confirmacao: ReactNode;
} {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const executar = useMutation({
    mutationFn: ({ acao, job, motivo }: Pedido): Promise<{ jaDevolvido?: boolean }> => {
      if (acao === "ignorarBloqueio") return postar(`orq/fila/${job.id}/reprocessar-ignorando-bloqueio`, motivo ? { motivo } : {});
      if (acao === "devolver") return postar<{ jaDevolvido?: boolean }>(`orq/crm1/retorno/devolver/${job.id}`);
      return postar(`orq/fila/${job.id}/${acao}${acao === "reprocessar" && job.status === "revisao" ? "?force=true" : ""}`);
    },
    onSuccess: (r, { acao, job }) => {
      setPedido(null);
      const id = job.id;
      mostrar(
        "sucesso",
        acao === "cancelar"
          ? `${id} cancelada.`
          : acao === "reprocessar" || acao === "ignorarBloqueio"
            ? `${id} voltou para a fila.`
            : r.jaDevolvido
              ? `${id} já tinha sido devolvido ao CRM Bwipo (nada a fazer).`
              : `${id} enviado para devolução ao CRM Bwipo.`,
      );
      // Só o que a ação mexe: a fila (e o resumo da visão geral); devolver mexe no retorno.
      void cliente.invalidateQueries({ queryKey: chaves.filaRaiz });
      if (acao === "devolver") void cliente.invalidateQueries({ queryKey: chaves.retorno });
      else void cliente.invalidateQueries({ queryKey: chaves.saude });
    },
  });
  const t = pedido ? textosDoPedido(pedido) : null;

  return {
    acoes: { admin, onAcao: (acao, job) => { executar.reset(); setPedido({ acao, job }); } },
    confirmacao:
      pedido && t ? (
        <Confirmar
          titulo={t.titulo}
          texto={t.texto}
          acao={t.acao}
          perigo={t.perigo}
          alertaTexto={t.alertaTexto}
          campoMotivo={pedido.acao === "ignorarBloqueio" ? "Motivo (opcional)" : undefined}
          ocupado={executar.isPending}
          erro={executar.error ? textoErro(executar.error) : null}
          onConfirmar={(motivo) => executar.mutate({ ...pedido, motivo })}
          onCancelar={() => setPedido(null)}
        />
      ) : null,
  };
}
