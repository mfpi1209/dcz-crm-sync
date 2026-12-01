import { Bloco, CfCheck, CfTexto, Grade } from "./campos";

/** Seção: leitura do boletim do ENEM por IA (o candidato manda o boletim no WhatsApp). */
export function SecaoBoletim() {
  return (
    <div className="flex flex-col gap-4">
      <Bloco
        titulo="Boletim do ENEM (leitura por IA)"
        descricao="Quando chega uma inscrição ENEM sem notas, a IA lê o boletim que o candidato mandou no WhatsApp, confere nome e notas, grava no card e inscreve com nota. Sem boletim legível, o card volta ao atendente."
      >
        <Grade>
          <CfCheck rotulo="Ler o boletim do ENEM automaticamente" caminho="enem.boletim.ativo" ajuda="Desmarcado, a inscrição ENEM sem notas segue o caminho de hoje." />
          <CfTexto rotulo="Procurar anexos dos últimos" caminho="enem.boletim.dias" tipo="num" min={1} max={30} sufixo="dias" ajuda="De 1 a 30 dias de conversa no WhatsApp." />
          <CfTexto rotulo="Ler até" caminho="enem.boletim.maxAnexos" tipo="num" min={1} max={10} sufixo="anexos" ajuda="De 1 a 10. Começa pelo mais recente." />
          <CfTexto rotulo="Anos do ENEM aceitos (atual e anteriores)" caminho="enem.boletim.anosAceitos" tipo="num" min={1} max={10} ajuda="2 aceita o boletim do ano atual e o do ano anterior." />
          <CfTexto rotulo="Modelo da IA" caminho="enem.boletim.modelo" ajuda="O padrão é o Claude Opus 5.5; troque só se decidir por custo." placeholder="claude-opus-5-5" largo />
        </Grade>
      </Bloco>
    </div>
  );
}
