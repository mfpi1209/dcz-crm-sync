import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useSearchParams } from "react-router-dom";
import { chamar } from "../api";
import { chaves } from "../chaves";
import type { Job, RespostaFila } from "../tipos";
import { postar } from "../ui/chamarOk";
import { Confirmar } from "../ui/Confirmar";
import { textoErro } from "../ui/formato";
import { useAdmin } from "../ui/papel";
import { useAcompanhamento } from "../ui/prova";
import { type AcaoJob, TabelaJobs } from "../ui/TabelaJobs";
import { usarAviso } from "../ui/usarAviso";
import { Retorno } from "./Retorno";

export const FILTROS_FILA = [
  { valor: "", nome: "Todas" },
  { valor: "na_fila,executando", nome: "Em andamento" },
  { valor: "manual", nome: "Processo manual" },
  { valor: "falhou,revisao", nome: "Falhas e revisão" },
  { valor: "sucesso", nome: "Inscritos" },
] as const;

const digitos = (v: string) => v.replace(/\D/g, "");
const sem = (v: string) => v.normalize("NFD").replace(/\p{Diacritic}/gu, "").toLowerCase();

/** Busca no navegador: nome, CPF (mascarado ou só dígitos) ou nº SIAA. */
export function combina(j: Job, busca: string): boolean {
  const q = busca.trim();
  if (!q) return true;
  const nome = sem(j.resumo?.primeiroNome ?? "");
  const cpf = j.resumo?.cpf ?? "";
  const siaa = String(j.resultado?.inscricaoSIAA ?? j.resultado?.numeroInscricao ?? "");
  const d = digitos(q);
  return (
    nome.includes(sem(q)) ||
    cpf.toLowerCase().includes(q.toLowerCase()) ||
    siaa.toLowerCase().includes(q.toLowerCase()) ||
    (d.length > 0 && (digitos(cpf).includes(d) || digitos(siaa).includes(d)))
  );
}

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

export function Fila() {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const { mostrar, toast } = usarAviso();
  const acomp = useAcompanhamento();
  const [params, setParams] = useSearchParams();
  const status = params.get("status") ?? "";
  const busca = params.get("q") ?? "";
  const [pedido, setPedido] = useState<Pedido | null>(null);

  function mudarParam(chave: "status" | "q", valor: string) {
    const novo = new URLSearchParams(params);
    if (valor) novo.set(chave, valor);
    else novo.delete(chave);
    setParams(novo, { replace: chave === "q" });
  }

  const lista = useQuery({
    queryKey: chaves.fila(status),
    queryFn: () => chamar<RespostaFila>(`orq/fila?limite=300${status ? `&status=${encodeURIComponent(status)}` : ""}`),
    refetchInterval: 10_000,
  });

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

  const jobs = (lista.data?.ok ? lista.data.jobs : []).filter((j) => combina(j, busca));
  const erro = lista.error ? textoErro(lista.error) : lista.data && !lista.data.ok ? "Não consegui ler a fila." : null;
  const t = pedido ? textosDoPedido(pedido) : null;

  return (
    <div className="flex flex-col gap-6">
      <section className="cartao p-5 flex flex-col gap-3" aria-label="Fila de inscrições">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Fila de inscrições</h3>
          <div className="flex items-center gap-2 flex-wrap">
            <div role="group" aria-label="Filtrar a fila" className="insa-seg flex-wrap">
              {FILTROS_FILA.map((f) => (
                <button
                  key={f.valor}
                  type="button"
                  className="insa-seg-item"
                  aria-pressed={f.valor === status}
                  onClick={() => mudarParam("status", f.valor)}
                >
                  {f.nome}
                </button>
              ))}
            </div>
            <input
              type="search"
              aria-label="Buscar por nome, CPF ou nº SIAA"
              placeholder="Buscar por nome, CPF ou nº SIAA"
              value={busca}
              onChange={(e) => mudarParam("q", e.target.value)}
              className="controle w-64"
              style={{ fontWeight: 400 }}
            />
          </div>
        </div>
        <TabelaJobs
          jobs={jobs}
          acomp={acomp}
          carregando={lista.isPending}
          erro={erro}
          vazio={busca ? "Nenhuma inscrição bate com a busca." : undefined}
          acoes={{ admin, onAcao: (acao, job) => { executar.reset(); setPedido({ acao, job }); } }}
        />
      </section>

      <Retorno admin={admin} onAviso={mostrar} />

      {pedido && t && (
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
      )}
      {toast}
    </div>
  );
}
