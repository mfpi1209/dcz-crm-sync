import { AvisoDescontinuado } from "./descontinuadas/AvisoDescontinuado";

/** Sync Comercial ainda está no painel atual (/#kommo_sync); trocar para /app/ quando migrar. */
const LINK_SYNC_COMERCIAL = "/#kommo_sync";

/** Sync/Delta CRM Acadêmico (`sync`): aviso de descontinuado, igual a templates/partials/_sync.html. */
export function Sync() {
  return (
    <AvisoDescontinuado
      titulo="Sync/Delta CRM Acadêmico"
      subtitulo="Sync DataCrazy desativado. Use Sync/Delta CRM Comercial (Kommo) para o comercial."
      icone="cloud_off"
      texto="A sincronização automática e manual com o CRM acadêmico (DataCrazy) não está mais disponível."
    >
      <a href={LINK_SYNC_COMERCIAL} className="controle controle-primario mt-4 inline-flex">
        <span className="material-symbols-outlined text-[18px]" aria-hidden>cloud_sync</span>
        Ir para Sync/Delta CRM Comercial
      </a>
    </AvisoDescontinuado>
  );
}
