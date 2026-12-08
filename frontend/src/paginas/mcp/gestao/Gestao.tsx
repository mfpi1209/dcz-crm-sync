import { useState } from "react";
import type { EuMcp } from "../cliente";
import { acaoDaUrl } from "../comum";
import { Acoes } from "./Acoes";
import { Auditoria } from "./Auditoria";
import { Clientes } from "./Clientes";
import { Conhecimento } from "./Conhecimento";
import { Ferramentas } from "./Ferramentas";
import { Painel } from "./Painel";
import { PermissoesPerfil } from "./PermissoesPerfil";
import { PermissoesUsuario } from "./PermissoesUsuario";
import { Privacidade } from "./Privacidade";
import { Saude } from "./Saude";
import { Sessoes } from "./Sessoes";
import { Usuarios } from "./Usuarios";

/** Abas do Gerenciamento MCP (todas só para admin; o serviço confere de novo em cada rota). */
type IdAba =
  | "painel"
  | "usuarios"
  | "perfis"
  | "individuais"
  | "ferramentas"
  | "acoes"
  | "clientes"
  | "sessoes"
  | "privacidade"
  | "conhecimento"
  | "auditoria"
  | "saude";

const ABAS: { id: IdAba; rotulo: string; icone: string }[] = [
  { id: "painel", rotulo: "Dashboard", icone: "space_dashboard" },
  { id: "usuarios", rotulo: "Usuários e acessos", icone: "group" },
  { id: "perfis", rotulo: "Permissões por perfil", icone: "table_chart" },
  { id: "individuais", rotulo: "Permissões individuais", icone: "person" },
  { id: "ferramentas", rotulo: "Catálogo de ferramentas", icone: "construction" },
  { id: "acoes", rotulo: "Ações e confirmações", icone: "task_alt" },
  { id: "clientes", rotulo: "Conexões externas", icone: "hub" },
  { id: "sessoes", rotulo: "Sessões e credenciais", icone: "key" },
  { id: "privacidade", rotulo: "Privacidade e mascaramento", icone: "visibility_off" },
  { id: "conhecimento", rotulo: "Base de conhecimento", icone: "menu_book" },
  { id: "auditoria", rotulo: "Auditoria", icone: "policy" },
  { id: "saude", rotulo: "Monitoramento e saúde", icone: "ecg_heart" },
];

export function Gestao({ eu }: { eu: EuMcp }) {
  const [acaoLink] = useState(acaoDaUrl);
  const [aba, setAba] = useState<IdAba>(acaoLink ? "acoes" : "painel");

  return (
    <div className="flex flex-col gap-4 min-w-0">
      <nav className="overflow-x-auto max-w-full pb-1" aria-label="Abas do gerenciamento MCP">
        <div className="segmentado">
          {ABAS.map((a) => (
            <button key={a.id} type="button" aria-pressed={a.id === aba} onClick={() => setAba(a.id)} className="inline-flex items-center gap-1 whitespace-nowrap">
              <span className="material-symbols-outlined text-[16px]" aria-hidden>
                {a.icone}
              </span>
              {a.rotulo}
            </button>
          ))}
        </div>
      </nav>

      <div className="min-w-0">
        {aba === "painel" && <Painel />}
        {aba === "usuarios" && <Usuarios />}
        {aba === "perfis" && <PermissoesPerfil />}
        {aba === "individuais" && <PermissoesUsuario />}
        {aba === "ferramentas" && <Ferramentas />}
        {aba === "acoes" && <Acoes euId={eu.id} acaoLink={acaoLink} />}
        {aba === "clientes" && <Clientes />}
        {aba === "sessoes" && <Sessoes />}
        {aba === "privacidade" && <Privacidade />}
        {aba === "conhecimento" && <Conhecimento />}
        {aba === "auditoria" && <Auditoria />}
        {aba === "saude" && <Saude />}
      </div>
    </div>
  );
}
