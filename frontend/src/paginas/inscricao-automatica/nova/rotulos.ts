export const TIPO_LINK: Record<string, string> = {
  prova: "Link da prova",
  pagamento: "Link de pagamento",
  documentos: "Envio de documentos",
};

const ROTULOS_ETAPA: Record<string, string> = {
  "1_sessions": "Sessão da loja",
  "2c_getprices": "Preços",
  "2d_campaigns": "Campanha",
  "3_lead_post": "Lead criado",
  "4_lead_patch_polo": "Lead: polo",
  "5_profile_initial": "Perfil",
  "8b_client": "Cadastro do cliente (CL)",
  "8b_clientupdate": "Cadastro do cliente (update)",
  "10_profile_cpf": "Perfil: CPF",
  "10c_clientupdate": "Cadastro do cliente (CPF/nascimento)",
  "11_preferences": "Preferências",
  "12_postal": "Endereço (CEP)",
};

export function rotuloEtapa(n: string): string {
  return (
    ROTULOS_ETAPA[n] ??
    (/^8_setprices/.test(n) ? "Preço da inscrição (setprices)" : String(n).replace(/^\d+[a-z]?_/, "").replace(/_/g, " "))
  );
}
