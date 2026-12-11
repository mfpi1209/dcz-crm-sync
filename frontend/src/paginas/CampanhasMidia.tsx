import { useState } from "react";
import { useMe } from "../me";
import { AbaAtendimento } from "./campanhas-midia/AbaAtendimento";
import { AbaConferencia } from "./campanhas-midia/AbaConferencia";
import { AbaFunil } from "./campanhas-midia/AbaFunil";
import { AbaHoje } from "./campanhas-midia/AbaHoje";
import { AbaMidia } from "./campanhas-midia/AbaMidia";
import { AbaRastreio } from "./campanhas-midia/AbaRastreio";
import { Icone } from "./campanhas-midia/ui";

/**
 * Campanhas (página `campanhas_midia`): abas Dashboard (rota /hoje), Detalhamento (/funil) e Campanhas (/midia) sobre `leads_midia` (banco google_ads).
 * Rotas: GET /api/campanhas-midia/{hoje,funil,midia,rastreio} e /aceite?data=AAAA-MM-DD (aba Conferência, só admin).
 * O Dashboard consulta de novo a cada 15 min; as outras abas só ao abrir. Só leitura.
 * Bloco com `disponivel: false` mostra "Indisponível: <motivo>", nunca um zero inventado.
 */

const ABAS = [
  { nome: "Dashboard", icone: "dashboard" },
  { nome: "Detalhamento", icone: "filter_alt" },
  { nome: "Campanhas", icone: "campaign" },
  { nome: "Rastreio", icone: "route" },
  { nome: "Cursos e atendentes", icone: "support_agent" },
  { nome: "Conferência", icone: "fact_check" },
] as const;
type Aba = (typeof ABAS)[number]["nome"];

export function CampanhasMidia() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [aba, setAba] = useState<Aba>("Dashboard");
  const abas = ABAS.filter((a) => a.nome !== "Conferência" || admin);
  return (
    <div className="w-full flex flex-col gap-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div role="tablist" aria-label="Seções de Campanhas" className="inline-flex gap-1 p-1 rounded-xl" style={{ background: "var(--surface-variant)" }}>
          {abas.map((a) => {
            const ativa = a.nome === aba;
            return (
              <button
                key={a.nome}
                type="button"
                role="tab"
                aria-selected={ativa}
                onClick={() => setAba(a.nome)}
                className="flex items-center gap-2 px-4 py-2 rounded-lg text-sm font-semibold transition-colors"
                style={ativa ? { background: "var(--bg-card)", color: "var(--text-primary)", boxShadow: "0 1px 3px rgba(0,0,0,.1)" } : { color: "var(--text-secondary)" }}
              >
                <Icone nome={a.icone} tamanho={18} cor={ativa ? "var(--grafico-novos)" : undefined} />
                {a.nome}
              </button>
            );
          })}
        </div>
        <p className="text-xs" style={{ color: "var(--text-secondary)" }}>Leads do CRM comercial por negócio · Google Ads, Meta Ads e WhatsApp do site</p>
      </div>
      <div role="tabpanel" aria-label={aba}>
        {aba === "Dashboard" && <AbaHoje />}
        {aba === "Detalhamento" && <AbaFunil />}
        {aba === "Campanhas" && <AbaMidia />}
        {aba === "Rastreio" && <AbaRastreio />}
        {aba === "Cursos e atendentes" && <AbaAtendimento />}
        {aba === "Conferência" && admin && <AbaConferencia />}
      </div>
    </div>
  );
}
