import { AvisoDescontinuado } from "./descontinuadas/AvisoDescontinuado";

/** Atualização CRM Acadêmico (`pipeline`): só o aviso de descontinuado, igual a templates/partials/_pipeline.html. */
export function Pipeline() {
  return (
    <AvisoDescontinuado
      titulo="Atualização CRM Acadêmico"
      subtitulo="DataCrazy foi descontinuado nesta tela; espaço reservado para o novo CRM."
      icone="construction"
      texto="As operações de saneamento, pipeline e atualização no CRM acadêmico (DataCrazy) foram desativadas. Upload Acadêmico e dashboards continuam funcionando normalmente."
    />
  );
}
