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
          <CfTexto rotulo="Anos do ENEM aceitos (atual e anteriores)" caminho="enem.boletim.anosAceitos" tipo="num" min={1} max={15} ajuda="5 aceita o boletim do ano atual e dos 4 anteriores." />
          <CfTexto rotulo="Modelo da IA" caminho="enem.boletim.modelo" ajuda="O padrão é o Claude Opus 5.5; troque só se decidir por custo." placeholder="claude-opus-5-5" largo />
        </Grade>
      </Bloco>
      <Bloco
        titulo="Campos do card no CRM Bwipo"
        descricao="Nome de cada campo do negócio onde as notas lidas são gravadas (como está cadastrado no CRM Bwipo). Vazio: não grava aquela informação. Confira os nomes antes de ligar a leitura."
      >
        <Grade>
          <CfTexto rotulo="Ano do ENEM" caminho="enem.boletim.campos.ano" placeholder="ano_enem" />
          <CfTexto rotulo="Linguagens" caminho="enem.boletim.campos.linguagens" placeholder="nota_enem_linguagens" />
          <CfTexto rotulo="Ciências humanas" caminho="enem.boletim.campos.humanas" placeholder="nota_enem_humanas" />
          <CfTexto rotulo="Ciências da natureza" caminho="enem.boletim.campos.natureza" placeholder="nota_enem_natureza" />
          <CfTexto rotulo="Matemática" caminho="enem.boletim.campos.matematica" placeholder="nota_enem_matematica" />
          <CfTexto rotulo="Redação" caminho="enem.boletim.campos.redacao" placeholder="nota_enem_redacao" />
          <CfTexto rotulo="Média" caminho="enem.boletim.campos.media" placeholder="media_enem" />
        </Grade>
      </Bloco>
    </div>
  );
}
