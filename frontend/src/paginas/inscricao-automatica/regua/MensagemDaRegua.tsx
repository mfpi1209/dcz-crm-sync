import { useQuery } from "@tanstack/react-query";
import { chamarBruto, erroDe } from "../bruto";
import { chavesRegua } from "./dados";
import { EscolherMensagem } from "./EscolherMensagem";
import type { MensagemEnvio, MensagemPronta, ModeloMeta } from "./tipos";

/** Modelos da Meta e mensagens prontas do CRM (mesma leitura em toda a Régua). */
export function useMensagensDoCrm(ligado: boolean) {
  return useQuery({
    queryKey: [...chavesRegua.modelos, "e-prontas"],
    enabled: ligado,
    staleTime: 60_000,
    queryFn: async () => {
      const r = await chamarBruto<{ modelos?: ModeloMeta[]; prontas?: MensagemPronta[]; prontasErro?: string }>("orq/regua/modelos");
      if (!r.ok) throw new Error(erroDe(r));
      return { modelos: r.modelos ?? [], prontas: r.prontas, prontasErro: r.prontasErro };
    },
  });
}

/** Escolhe a mensagem de uma linha do envio: modelo da Meta ou mensagem pronta do CRM. */
export function MensagemDaRegua({ nome, m, dados, carregando, onTrocar }: { nome: string; m: MensagemEnvio; dados?: { modelos: ModeloMeta[]; prontas?: MensagemPronta[] }; carregando: boolean; onTrocar: (patch: Record<string, unknown>, pronta: boolean) => void }) {
  const modelos = dados?.modelos ?? [];
  return (
    <div className="flex flex-col gap-1 mt-2">
      <EscolherMensagem
        rotulo={nome}
        modelos={modelos}
        prontas={dados?.prontas}
        carregando={carregando}
        passo={{ modelo: m.modelo ?? "", pronta: m.pronta, previa: (m.pronta ? m.prontaTexto : m.previa) ?? "" }}
        barrar={(aba, botao) => (m.botao && (aba !== "meta" || !botao) ? "esta mensagem precisa do botão com o link" : "")}
        onEscolher={(x) => {
          if (x.pronta) return onTrocar({ pronta: x.pronta, prontaTexto: x.previa }, true);
          const t = modelos.find((y) => y.nome === x.modelo);
          onTrocar({ pronta: "", prontaTexto: "", modelo: x.modelo, idioma: t?.idioma || "pt_BR", previa: x.previa, cabecalho: t?.cabecalho ?? "", botaoTexto: t?.botaoTexto ?? "", variaveis: [] }, false);
        }}
      />
      {m.pronta && (
        <span className="text-xs" style={{ color: "var(--text-secondary)" }}>
          {m.modelo ? `Passou das 24 h, ou sem o nome do aluno: sai o modelo da Meta ${m.modelo}.` : "Passou das 24 h, não sai nada: esta mensagem não tem modelo da Meta."} Com o envio "Pelo CRM", o CRM continua mandando o modelo da Meta.
          <button type="button" className="controle ml-2" onClick={() => onTrocar({ pronta: "", prontaTexto: "" }, false)}>Voltar ao modelo da Meta</button>
        </span>
      )}
    </div>
  );
}
