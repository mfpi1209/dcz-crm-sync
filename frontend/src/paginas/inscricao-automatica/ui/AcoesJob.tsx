import { useMutation, useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import { chaves } from "../chaves";
import type { Aviso } from "../../../fixadas";
import type { EstadoTratativa, Job } from "../tipos";
import { postar } from "./chamarOk";
import { Confirmar } from "./Confirmar";
import { TRATATIVA, textoErro } from "./formato";
import { useAdmin } from "./papel";
import { type AcaoJob, pedidoDaLoja } from "./TabelaJobs";

interface Pedido { acao: AcaoJob; job: Job; motivo?: string; estado?: EstadoTratativa | "" }

const OPCOES_TRATATIVA: { valor: EstadoTratativa | ""; nome: string; ajuda: string }[] = [
  { valor: "em_analise", nome: "Em análise", ajuda: "alguém está olhando" },
  { valor: "revisado", nome: "Revisado", ajuda: "conferido, falta concluir" },
  { valor: "resolvido", nome: "Resolvido", ajuda: "nada mais a fazer" },
  { valor: "", nome: "Pendente", ajuda: "tira a marcação" },
];

/** Estado sugerido ao abrir: o atual, ou "Resolvido". */
const estadoInicial = (j: Job): EstadoTratativa | "" =>
  j.tratativa && j.tratativa.estado !== "pendente" ? j.tratativa.estado : "resolvido";

function textosDoPedido({ acao, job }: Pedido) {
  const id = job.id;
  if (acao === "tratar") {
    return {
      titulo: `Tratativa de ${id}`,
      texto: "Marca para a equipe como esta inscrição está sendo tratada. Não mexe na loja, no SIAA nem no CRM Bwipo. Se a inscrição rodar de novo, volta a pendente.",
      acao: "Salvar tratativa",
      perigo: false,
      alertaTexto: false,
    };
  }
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
  if (acao === "naoVinculou") {
    return {
      titulo: "Marcar como não vinculado ao SIAA?",
      texto: `Use só se você conferiu no SIAA que a inscrição do pedido ${pedidoDaLoja(job)} não existe. Isso libera reescrever a inscrição na loja, no mesmo job.`,
      acao: "Marcar como não vinculado",
      perigo: true,
      alertaTexto: false,
    };
  }
  if (acao === "desfazerNaoVinculou") {
    return {
      titulo: "Desfazer a marcação de não vinculado?",
      texto: `${id} volta a valer como vinculada ao SIAA e "Reescrever na loja" deixa de estar disponível.`,
      acao: "Desfazer marcação",
      perigo: false,
      alertaTexto: false,
    };
  }
  if (acao === "reescrever") {
    return {
      titulo: "Reescrever a inscrição na loja?",
      texto: `O mesmo job roda de novo, ignorando só o pedido ${pedidoDaLoja(job)} que não vinculou. A tentativa atual fica no histórico.`,
      acao: "Reescrever na loja",
      perigo: true,
      alertaTexto: false,
    };
  }
  if (acao === "arquivar" || acao === "desarquivar") {
    return {
      titulo: acao === "arquivar" ? `Arquivar ${id}?` : `Desarquivar ${id}?`,
      texto: acao === "arquivar" ? "Ele sai da lista; dá para ver e desarquivar em Arquivados." : "Ele volta para a lista da Fila.",
      acao: acao === "arquivar" ? "Arquivar" : "Desarquivar",
      perigo: false,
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
    mutationFn: ({ acao, job, motivo, estado }: Pedido): Promise<{ jaDevolvido?: boolean }> => {
      if (acao === "tratar") return postar(`orq/fila/${job.id}/tratativa`, { estado: estado ?? "", ...(motivo ? { nota: motivo } : {}) });
      if (acao === "ignorarBloqueio") return postar(`orq/fila/${job.id}/reprocessar-ignorando-bloqueio`, motivo ? { motivo } : {});
      if (acao === "naoVinculou") return postar(`orq/fila/${job.id}/nao-vinculou`, motivo ? { motivo } : {});
      if (acao === "desfazerNaoVinculou") return postar(`orq/fila/${job.id}/nao-vinculou`, { desfazer: true });
      if (acao === "reescrever") return postar(`orq/fila/${job.id}/reescrever`, motivo ? { motivo } : {});
      if (acao === "arquivar" || acao === "desarquivar") return postar(`orq/fila/${job.id}/arquivar`, acao === "desarquivar" ? { desfazer: true } : {});
      if (acao === "devolver") return postar<{ jaDevolvido?: boolean }>(`orq/crm1/retorno/devolver/${job.id}`);
      return postar(`orq/fila/${job.id}/${acao}${acao === "reprocessar" && job.status === "revisao" ? "?force=true" : ""}`);
    },
    onSuccess: (r, { acao, job, estado }) => {
      setPedido(null);
      const id = job.id;
      mostrar(
        "sucesso",
        acao === "tratar"
          ? estado ? `${id} marcada como ${TRATATIVA[estado]?.rotulo ?? estado}.` : `${id} voltou a pendente.`
          : acao === "cancelar"
          ? `${id} cancelada.`
          : acao === "naoVinculou"
            ? `${id} marcada como não vinculada ao SIAA. Reescrever na loja liberado.`
            : acao === "desfazerNaoVinculou"
              ? `Marcação de ${id} desfeita.`
              : acao === "reescrever"
                ? `${id} voltou para a fila para reescrever na loja.`
                : acao === "arquivar"
                  ? `${id} arquivada.`
                  : acao === "desarquivar"
                    ? `${id} desarquivada.`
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
    acoes: { admin, onAcao: (acao, job) => { executar.reset(); setPedido({ acao, job, ...(acao === "tratar" ? { estado: estadoInicial(job) } : {}) }); } },
    confirmacao:
      pedido && t ? (
        <Confirmar
          titulo={t.titulo}
          texto={t.texto}
          acao={t.acao}
          perigo={t.perigo}
          alertaTexto={t.alertaTexto}
          campoMotivo={pedido.acao === "tratar" ? "Nota (opcional)" : ["ignorarBloqueio", "naoVinculou", "reescrever"].includes(pedido.acao) ? "Motivo (opcional)" : undefined}
          extra={
            pedido.acao === "tratar" ? (
              <fieldset className="flex flex-col gap-1.5">
                <legend className="text-xs font-semibold mb-1" style={{ color: "var(--text-secondary)" }}>Situação da tratativa</legend>
                {OPCOES_TRATATIVA.map((o) => (
                  <label key={o.valor || "pendente"} className="flex items-center gap-2 text-sm cursor-pointer" style={{ color: "var(--text-primary)" }}>
                    <input
                      type="radio"
                      name="tratativa"
                      value={o.valor}
                      checked={(pedido.estado ?? "") === o.valor}
                      disabled={executar.isPending}
                      onChange={() => setPedido({ ...pedido, estado: o.valor })}
                    />
                    <span className="font-semibold">{o.nome}</span>
                    <span className="text-xs" style={{ color: "var(--text-muted)" }}>{o.ajuda}</span>
                  </label>
                ))}
              </fieldset>
            ) : undefined
          }
          ocupado={executar.isPending}
          erro={executar.error ? textoErro(executar.error) : null}
          onConfirmar={(motivo) => executar.mutate({ ...pedido, motivo })}
          onCancelar={() => setPedido(null)}
        />
      ) : null,
  };
}
