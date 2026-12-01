import { useMutation, useQueryClient } from "@tanstack/react-query";
import { type CSSProperties, useState } from "react";
import type { Automacao } from "../api";
import { chaves } from "../chaves";
import { Confirmar } from "../ui/Confirmar";
import { quando, textoErro } from "../ui/formato";
import { postar } from "../ui/chamarOk";

type Dados = Automacao["automacao"];

/** Estado da automação (Ligada/Desligada, motivo, fusíveis) e o botão de ligar/desligar, só para admin. */
export function Disjuntor({
  a,
  admin,
  onAviso,
}: {
  a: Dados;
  admin: boolean;
  onAviso: (tipo: "erro" | "sucesso", texto: string) => void;
}) {
  const cliente = useQueryClient();
  const [aberto, setAberto] = useState(false);
  const ligada = !!a.ligada;
  const limite = a.politica?.falhasSeguidas || 3;
  const falhas = a.falhasSeguidas || 0;
  const queimados = Math.min(falhas, limite);
  const j = (a.janela ?? {}) as { taxa?: number; amostras?: number };
  const quem = a.por === "automatico" ? ", pelo desligamento automático" : a.por ? `, por ${a.por}` : "";
  const texto = ligada
    ? `Inscrevendo automaticamente desde ${quando(a.desde)}`
    : `${a.motivo || "Desligada"}. Os leads seguem pelo processo manual desde ${quando(a.desde)}${quem}.`;

  const alternar = useMutation({
    mutationFn: (motivo: string) =>
      postar(ligada ? "orq/automacao/desligar" : "orq/automacao/ligar", ligada && motivo ? { motivo } : {}),
    onSuccess: () => {
      setAberto(false);
      onAviso("sucesso", ligada ? "Automação desligada: os leads seguem pelo processo manual." : "Automação religada.");
      // O estado da automação, a fila e o resumo da fila mudam com a chave.
      void cliente.invalidateQueries({ queryKey: chaves.automacao });
      void cliente.invalidateQueries({ queryKey: chaves.saude });
      void cliente.invalidateQueries({ queryKey: chaves.filaRaiz });
    },
  });

  return (
    <section
      className="cartao insa-disjuntor p-5 flex flex-col gap-3"
      aria-label="Estado da inscrição automática"
      style={
        {
          "--disj-cor": ligada ? "var(--insa-ok)" : "var(--insa-err)",
          "--disj-fundo": ligada ? "var(--insa-ok-bg)" : "var(--insa-err-bg)",
        } as CSSProperties
      }
    >
      <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Inscrição automática</h3>
      <div className="grid gap-4 items-center md:grid-cols-[auto_minmax(0,1fr)_auto]">
        <div className="flex items-center gap-2">
          <span aria-hidden className="insa-bolinha-viva" data-viva={ligada} />
          <strong className="text-xl font-headline font-extrabold" style={{ color: ligada ? "var(--text-primary)" : "var(--insa-err)" }}>
            {ligada ? "Ligada" : "Desligada"}
          </strong>
        </div>
        <div className="min-w-0">
          <p className="text-sm" style={{ color: "var(--text-primary)" }}>{texto}</p>
          <div className="mt-2" title="Falhas finais seguidas contra o limite do desligamento automático">
            <div className="flex gap-1" aria-hidden>
              {Array.from({ length: limite }, (_, i) => (
                <i
                  key={i}
                  className="block w-6 h-2 rounded-full"
                  data-queimado={i < queimados}
                  style={{ background: i < queimados ? "var(--insa-err)" : "var(--insa-neutral-bg)" }}
                />
              ))}
            </div>
            <small style={{ color: "var(--text-muted)" }}>
              {`${falhas} de ${limite} falhas seguidas; ${Math.round((j.taxa || 0) * 100)}% de falha nas últimas ${j.amostras || 0}`}
            </small>
          </div>
        </div>
        <div>
          {admin ? (
            <button
              type="button"
              className={`controle ${ligada ? "" : "controle-primario"}`}
              style={ligada ? { color: "var(--insa-err)", borderColor: "var(--insa-err)" } : undefined}
              onClick={() => {
                alternar.reset();
                setAberto(true);
              }}
            >
              {ligada ? "Desligar automação" : "Religar automação"}
            </button>
          ) : (
            <small style={{ color: "var(--text-muted)" }}>Ligar e desligar é de quem administra.</small>
          )}
        </div>
      </div>
      {aberto && (
        <Confirmar
          titulo={ligada ? "Desligar a inscrição automática?" : "Religar a inscrição automática?"}
          texto={
            ligada
              ? "A fila para, os leads que ainda não começaram voltam para o processo manual e a regra no CRM Bwipo é desativada. Inscrições em andamento terminam normalmente."
              : "A regra no CRM Bwipo é reativada e a fila volta a inscrever automaticamente. Os contadores de falha começam do zero."
          }
          acao={ligada ? "Desligar" : "Religar"}
          perigo={ligada}
          campoMotivo={ligada ? "Motivo (aparece no aviso aos gestores)" : undefined}
          ocupado={alternar.isPending}
          erro={alternar.error ? textoErro(alternar.error) : null}
          onConfirmar={(m) => alternar.mutate(m)}
          onCancelar={() => setAberto(false)}
        />
      )}
    </section>
  );
}
