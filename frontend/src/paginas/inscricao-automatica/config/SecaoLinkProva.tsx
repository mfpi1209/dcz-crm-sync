import { Selo } from "../Selo";
import { Alerta } from "../ui/Alerta";
import { Bloco, CfCheck, CfEtapa, CfTexto, Grade, SubTitulo } from "./campos";
import { useCfg } from "./contexto";

/** Seção 3: link da prova e link curto (short.io). Só existe quando o serviço já traz `prova` e `shortio` (versão com o #33). */
export function SecaoLinkProva() {
  const { cfg } = useCfg();
  const shortio = cfg.shortio as Record<string, unknown> | undefined;
  const tem = !!(cfg.prova && shortio && "excluiDias" in shortio);
  if (!tem) {
    return <Alerta tom="info">O serviço de inscrição ainda não tem a configuração do link da prova. Ela aparece aqui quando ele for atualizado.</Alerta>;
  }
  return (
    <div className="flex flex-col gap-4">
      <Bloco
        titulo="Link da prova"
        descricao="O link que o aluno recebe abre o nosso serviço, que pede à loja um acesso novo à prova (vale 30 min). Se a loja não responder, tenta de novo; se todas falharem, o aluno vê uma página de erro e o negócio pode voltar ao CRM Bwipo para alguém reenviar o link."
      >
        <Grade>
          <CfTexto rotulo="Tentativas na loja" caminho="prova.tentativas" tipo="num" min={1} max={3} ajuda="De 1 a 3, antes de mostrar a página de erro." />
          <CfTexto rotulo="Pausa entre tentativas" caminho="prova.intervaloMs" tipo="seg" min={0} max={30} sufixo="segundos" />
          <CfCheck rotulo="Avisar no CRM Bwipo se todas falharem" caminho="prova.fallbackCrm1" ajuda="Uma vez por inscrição: cliques repetidos não repetem." />
          <CfTexto rotulo="Tag no CRM Bwipo ao falhar" caminho="prova.tagFalha" tipo="txtcru" placeholder="vazio = nenhuma" />
          <CfEtapa rotulo="Etapa no CRM Bwipo ao falhar" caminho="prova.etapaFalha" ajuda="Não pode ser a etapa que dispara a automação." />
        </Grade>
      </Bloco>
      <Bloco
        titulo="Link curto (short.io)"
        selos={
          <Selo tom="neutro" title="Links antigos não mudam. Para apagá-los de vez, use o script scripts/shortio-apagar.js do serviço (ensaio por padrão).">
            Links antigos: script do servidor
          </Selo>
        }
      >
        <SubTitulo>Vida útil dos links novos</SubTitulo>
        <Grade>
          <CfTexto rotulo="Expira em" caminho="shortio.vidaDias" tipo="num" min={0} max={365} sufixo="dias" ajuda="0 = não expira. Expirado, para de abrir a prova, mas continua contando na conta do short.io." />
          <CfTexto rotulo="Apagado de vez em" caminho="shortio.excluiDias" tipo="num" min={0} max={730} sufixo="dias" ajuda={'0 = nunca. De 7 em diante (mínimo do short.io); não pode ser menor que "Expira em". Vale para os links criados depois de salvar.'} />
          <CfTexto rotulo="Endereço para link expirado" caminho="shortio.urlExpirada" inputType="url" placeholder="https://… (vazio = página do short.io)" largo />
        </Grade>
      </Bloco>
    </div>
  );
}
