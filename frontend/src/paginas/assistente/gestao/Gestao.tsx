import { useState } from "react";
import { retornoMcp } from "../retornoMcp";
import { Auditoria } from "./Auditoria";
import { Conhecimento } from "./Conhecimento";
import { Consumo } from "./Consumo";
import { Conversas } from "./Conversas";
import { Geral } from "./Geral";
import { Indicadores } from "./Indicadores";
import { Integracoes } from "./Integracoes";
import { Lacunas } from "./Lacunas";
import { Permissoes } from "./Permissoes";
import { Saude } from "./Saude";

/**
 * Gestão do Assistente IA. Cada aba só aparece para quem pode usá-la; o backend confere de novo
 * em cada rota (a tela esconder não é a proteção).
 * - configurar (admin): todas as abas;
 * - supervisionar (coordenador): Conversas e Lacunas da própria equipe;
 * - gerir_conhecimento (coordenador): Base de conhecimento das próprias equipes.
 */
export interface PodeGestao {
  configurar: boolean;
  supervisionar: boolean;
  gerir_conhecimento: boolean;
}

type IdAba =
  | "geral"
  | "integracoes"
  | "conhecimento"
  | "permissoes"
  | "consumo"
  | "indicadores"
  | "conversas"
  | "lacunas"
  | "auditoria"
  | "saude";

const ABAS: { id: IdAba; rotulo: string; icone: string; ve: (p: PodeGestao) => boolean }[] = [
  { id: "geral", rotulo: "Geral", icone: "tune", ve: (p) => p.configurar },
  { id: "integracoes", rotulo: "Integrações MCP", icone: "hub", ve: (p) => p.configurar },
  { id: "conhecimento", rotulo: "Base de conhecimento", icone: "menu_book", ve: (p) => p.configurar || p.gerir_conhecimento },
  { id: "permissoes", rotulo: "Permissões", icone: "admin_panel_settings", ve: (p) => p.configurar },
  { id: "consumo", rotulo: "Consumo", icone: "payments", ve: (p) => p.configurar },
  { id: "indicadores", rotulo: "Indicadores", icone: "monitoring", ve: (p) => p.configurar },
  { id: "conversas", rotulo: "Conversas", icone: "forum", ve: (p) => p.configurar || p.supervisionar },
  { id: "lacunas", rotulo: "Lacunas", icone: "help_center", ve: (p) => p.configurar || p.supervisionar },
  { id: "auditoria", rotulo: "Auditoria", icone: "policy", ve: (p) => p.configurar },
  { id: "saude", rotulo: "Saúde", icone: "ecg_heart", ve: (p) => p.configurar },
];

export function Gestao({ pode }: { pode: PodeGestao }) {
  const visiveis = ABAS.filter((a) => a.ve(pode));
  const [escolhida, setEscolhida] = useState<IdAba | null>(() => (retornoMcp() ? "integracoes" : null));
  const atual = visiveis.find((a) => a.id === escolhida) ?? visiveis[0];

  if (!atual) {
    return (
      <div className="cartao p-5 text-sm" role="alert">
        Você não tem acesso à gestão do assistente.
      </div>
    );
  }

  const admin = pode.configurar;

  return (
    <div className="flex flex-col gap-4 min-w-0">
      <nav className="overflow-x-auto max-w-full pb-1" aria-label="Abas da gestão">
        <div className="segmentado">
          {visiveis.map((a) => (
            <button key={a.id} type="button" aria-pressed={a.id === atual.id} onClick={() => setEscolhida(a.id)} className="inline-flex items-center gap-1 whitespace-nowrap">
              <span className="material-symbols-outlined text-[16px]" aria-hidden>
                {a.icone}
              </span>
              {a.rotulo}
            </button>
          ))}
        </div>
      </nav>

      <div className="min-w-0">
        {atual.id === "geral" && <Geral />}
        {atual.id === "integracoes" && <Integracoes />}
        {atual.id === "conhecimento" && <Conhecimento />}
        {atual.id === "permissoes" && <Permissoes />}
        {atual.id === "consumo" && <Consumo />}
        {atual.id === "indicadores" && <Indicadores />}
        {atual.id === "conversas" && <Conversas admin={admin} />}
        {atual.id === "lacunas" && <Lacunas admin={admin} />}
        {atual.id === "auditoria" && <Auditoria />}
        {atual.id === "saude" && <Saude />}
      </div>
    </div>
  );
}
