import { useMutation } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { useMe } from "../me";

/**
 * Leads em Inscrição Automática (página `leads_inscricao`). Mesmas regras da tela antiga
 * (templates/partials/_leads_inscricao.html + static/js/leads_inscricao.js): o navegador
 * chama direto o webhook do n8n e lista os leads do consultor escolhido. Não passa pelo Flask.
 */

export const URL_WEBHOOK = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/leads_inscricao_automatica";
export const URL_KOMMO_LEAD = "https://admamoeduitcombr.kommo.com/leads/detail/";

// Mesma lista fixa da tela antiga.
export const CONSULTORES = [
  { id: "8239958", nome: "Fran" },
  { id: "8240189", nome: "Juliana" },
  { id: "8240438", nome: "Claudia" },
  { id: "10329248", nome: "Andreina" },
  { id: "10729260", nome: "Jessica" },
  { id: "12158628", nome: "Hugo" },
  { id: "11741316", nome: "Bruno" },
  { id: "12908868", nome: "Diogo" },
  { id: "13018348", nome: "Kamilly" },
  { id: "13018360", nome: "Thais" },
  { id: "14205944", nome: "Thaina" },
  { id: "12209212", nome: "Gabriela" },
  { id: "14482884", nome: "Sabrina" },
  { id: "14464488", nome: "Tamires" },
];
const ORDENADOS = [...CONSULTORES].sort((a, b) => a.nome.localeCompare(b.nome, "pt-BR"));

interface Resultado {
  consultor_nome: string;
  consultor_status: string;
  qtd_leads: number;
  lead_ids: (string | number)[];
  total_bruto: number | null;
}

async function consultarWebhook(id: string): Promise<Resultado> {
  const nome = CONSULTORES.find((c) => c.id === id)?.nome ?? "";
  const resp = await fetch(URL_WEBHOOK, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ origem: "painel_eduit", consultor_nome: nome, responsible_user_id: Number(id) }),
  });
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
  const json = await resp.json();
  const p = Array.isArray(json) ? json[0] || {} : json || {};
  const filtro = p.filtro || {};
  return {
    consultor_nome: filtro.consultor_nome_resolvido || filtro.responsible_user || nome || "",
    consultor_status: filtro.consultor_status_resolvido || "ATIVO",
    qtd_leads: p.qtd_leads_do_consultor != null ? Number(p.qtd_leads_do_consultor) : 0,
    lead_ids: Array.isArray(p.lead_ids_do_consultor) ? p.lead_ids_do_consultor : [],
    total_bruto: p.total_leads_bruto != null ? Number(p.total_leads_bruto) : null,
  };
}

export function LeadsInscricao() {
  const me = useMe();
  const kid = me.data?.kommo_user_id != null ? String(me.data.kommo_user_id) : "";
  const [consultor, setConsultor] = useState("");
  const [aviso, setAviso] = useState<{ texto: string; tipo: "info" | "warn" | "error" } | null>(null);
  const [resultado, setResultado] = useState<Resultado | null>(null);

  // Pré-seleciona o consultor do usuário logado (sem listar sozinho), como a antiga.
  useEffect(() => {
    if (kid && CONSULTORES.some((c) => c.id === kid)) setConsultor(kid);
  }, [kid]);

  const listar = useMutation({
    mutationFn: consultarWebhook,
    onSuccess: (d) => {
      if (!d.qtd_leads || !d.lead_ids.length) {
        setAviso({ texto: "Nenhum lead encontrado para você neste momento.", tipo: "info" });
        return;
      }
      setAviso(null);
      setResultado(d);
    },
    onError: () => setAviso({ texto: "Ocorreu um erro ao listar os leads. Tente de novo.", tipo: "error" }),
  });

  function aoListar() {
    if (!consultor) {
      setAviso({ texto: "Por favor, selecione seu nome antes de listar os leads.", tipo: "warn" });
      setResultado(null);
      return;
    }
    setAviso({ texto: "Consultando webhook...", tipo: "info" });
    setResultado(null);
    listar.mutate(consultor);
  }

  function atualizar() {
    listar.reset();
    setAviso(null);
    setResultado(null);
    setConsultor(kid && CONSULTORES.some((c) => c.id === kid) ? kid : "");
  }

  const cor = aviso?.tipo === "error" ? "var(--negativo)" : "var(--text-secondary)";

  return (
    <div className="flex flex-col gap-5 max-w-5xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
          Selecione seu nome para listar os leads que estão atualmente em inscrição automática.
        </p>
        <button type="button" className="controle" onClick={atualizar}>
          Atualizar lista
        </button>
      </div>

      <div className="cartao p-5">
        <div className="flex flex-wrap items-end gap-4">
          <label className="text-xs flex-1 min-w-[200px]" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1">Selecione seu nome</span>
            <select className="controle w-full md:max-w-sm" value={consultor} onChange={(e) => setConsultor(e.target.value)}>
              <option value="">— Selecione —</option>
              {ORDENADOS.map((c) => (
                <option key={c.id} value={c.id}>
                  {c.nome}
                </option>
              ))}
            </select>
          </label>
          <button type="button" className="controle controle-primario" disabled={listar.isPending} onClick={aoListar}>
            {listar.isPending ? "Carregando..." : "Listar leads"}
          </button>
        </div>
        {aviso && (
          <p role={aviso.tipo === "error" ? "alert" : "status"} className="mt-4 text-sm" style={{ color: cor }}>
            {aviso.texto}
          </p>
        )}
      </div>

      {resultado && (
        <div className="cartao overflow-hidden">
          <div className="px-5 py-3 flex items-center justify-between gap-3">
            <h2 className="text-sm">Leads do consultor</h2>
            {resultado.total_bruto != null && (
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                Total bruto: {resultado.total_bruto}
              </span>
            )}
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="text-[10px] uppercase tracking-wider text-left" style={{ color: "var(--text-muted)" }}>
                  <th className="px-5 py-2">Consultor</th>
                  <th className="px-5 py-2">Status</th>
                  <th className="px-5 py-2">Qtd. leads</th>
                  <th className="px-5 py-2">ID(s) do lead</th>
                </tr>
              </thead>
              <tbody>
                <tr className="align-top">
                  <td className="px-5 py-3 font-medium">{resultado.consultor_nome}</td>
                  <td className="px-5 py-3">{resultado.consultor_status}</td>
                  <td className="px-5 py-3 font-bold">{resultado.qtd_leads}</td>
                  <td className="px-5 py-3">
                    <div className="flex flex-wrap gap-2 max-w-2xl">
                      {resultado.lead_ids.map((id) => (
                        <a
                          key={String(id)}
                          href={`${URL_KOMMO_LEAD}${encodeURIComponent(String(id))}`}
                          target="_blank"
                          rel="noopener noreferrer"
                          title={`Abrir lead ${id} no Kommo`}
                          className="font-mono text-xs underline"
                        >
                          {String(id)}
                        </a>
                      ))}
                    </div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}
