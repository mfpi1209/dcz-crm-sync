import { useEffect, useRef, useState, type FormEvent } from "react";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Cadastro de Leads (página `cadastro_leads`). Mesmo fluxo da tela antiga (templates/partials/_cadastro_leads.html):
 * - os consultores vêm do Supabase (tabela `distribuicao_comercial`, chave anônima pública, a mesma da tela antiga);
 * - o envio é um POST direto no webhook do n8n com `{nome, celular, radioGroup1, tipo}`.
 * Não passa por rota do Flask. Sem atualização periódica.
 */
export const SUPABASE_URL = "https://vtlbndvcgajcoajhcnnx.supabase.co";
// Chave anônima (role "anon"), igual à que já é servida ao navegador pela tela antiga.
const SUPABASE_ANON_KEY =
  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InZ0bGJuZHZjZ2FqY29hamhjbm54Iiwicm9sZSI6ImFub24iLCJpYXQiOjE3NDg0NTQ1NDcsImV4cCI6MjA2NDAzMDU0N30.1k35n2ZHU0NoVv0tFFum6148BBrmA_j0nVPDUwELrGg";
export const CONSULTORES_URL = `${SUPABASE_URL}/rest/v1/distribuicao_comercial?select=id_lead,nome&order=nome.asc`;
export const CADASTRO_WEBHOOK_URL = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/e56c6bc5-0bd0-4f42-82c5-5f5741534ff4";

interface Consultor {
  id: string;
  nome: string;
}
type Estado = "carregando" | "ok" | "erro";

const ORIGENS = [
  { valor: "Presencial/Telefone", rotulo: "Presencial / Telefone" },
  { valor: "Indicação", rotulo: "Indicação" },
];

export function CadastroLeads() {
  const [consultores, setConsultores] = useState<Consultor[]>([]);
  const [estado, setEstado] = useState<Estado>("carregando");
  const [nome, setNome] = useState("");
  const [celular, setCelular] = useState("");
  const [consultor, setConsultor] = useState("");
  const [origem, setOrigem] = useState("");
  const [erro, setErro] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [enviando, setEnviando] = useState(false);
  const abortar = useRef<AbortController | null>(null);

  useEffect(() => {
    const ctrl = new AbortController();
    abortar.current = ctrl;
    (async () => {
      try {
        const r = await fetch(CONSULTORES_URL, {
          headers: { apikey: SUPABASE_ANON_KEY, Authorization: `Bearer ${SUPABASE_ANON_KEY}` },
          signal: ctrl.signal,
        });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const dados: unknown = await r.json();
        const vistos = new Set<string>();
        const lista: Consultor[] = [];
        for (const linha of Array.isArray(dados) ? dados : []) {
          const l = linha as { id_lead?: unknown; nome?: unknown } | null;
          if (!l || !l.nome || l.id_lead === null || l.id_lead === undefined) continue;
          const id = String(l.id_lead);
          if (vistos.has(id)) continue;
          vistos.add(id);
          lista.push({ id, nome: String(l.nome) });
        }
        setConsultores(lista);
        setEstado("ok");
      } catch {
        if (!ctrl.signal.aborted) setEstado("erro");
      }
    })();
    return () => ctrl.abort();
  }, []);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  async function enviar(ev: FormEvent) {
    ev.preventDefault();
    const n = nome.trim();
    const c = celular.trim();
    if (!n) return setErro("Informe o nome completo do lead.");
    if (!c) return setErro("Informe o celular.");
    if (!consultor) return setErro("Selecione o seu nome.");
    if (!origem) return setErro("Selecione o tipo de origem.");
    setErro(null);
    setEnviando(true);
    try {
      const r = await fetch(CADASTRO_WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ nome: n, celular: c, radioGroup1: origem, tipo: consultor }),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      setAviso({ tipo: "sucesso", texto: "Lead cadastrado com sucesso!" });
      setNome("");
      setCelular("");
      setConsultor("");
      setOrigem("");
    } catch {
      setErro("Erro ao enviar. Tente novamente.");
    } finally {
      setEnviando(false);
    }
  }

  return (
    <div className="max-w-md mx-auto">
      <section className="cartao p-6">
        <h2 className="text-xl mb-6 text-center">Cadastro de Lead</h2>
        <form onSubmit={enviar} noValidate className="flex flex-col gap-4">
          <label className="flex flex-col gap-1">
            <span className="rotulo">Nome Completo do Lead</span>
            <input className="controle" type="text" placeholder="Ex: Maria Oliveira" autoComplete="off" value={nome} onChange={(e) => setNome(e.target.value)} />
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">Celular</span>
            <input className="controle" type="tel" placeholder="(00) 00000-0000" autoComplete="off" value={celular} onChange={(e) => setCelular(e.target.value)} />
          </label>
          <label className="flex flex-col gap-1">
            <span className="rotulo">O Seu Nome</span>
            <select className="controle" value={consultor} onChange={(e) => setConsultor(e.target.value)} disabled={estado !== "ok"}>
              <option value="">
                {estado === "carregando" ? "Carregando nomes..." : estado === "erro" ? "Erro ao carregar — recarregue a página" : "Selecione..."}
              </option>
              {consultores.map((c) => (
                <option key={c.id} value={c.id}>{c.nome}</option>
              ))}
            </select>
          </label>
          <fieldset className="flex flex-col gap-2">
            <legend className="rotulo mb-1">Tipo de Origem:</legend>
            {ORIGENS.map((o) => (
              <label key={o.valor} className="flex items-center gap-2 text-sm">
                <input type="radio" name="origem" value={o.valor} checked={origem === o.valor} onChange={() => setOrigem(o.valor)} />
                {o.rotulo}
              </label>
            ))}
          </fieldset>
          <button type="submit" className="controle controle-primario w-full" disabled={enviando}>
            {enviando ? "ENVIANDO..." : "CADASTRAR LEAD"}
          </button>
          {erro && (
            <p role="alert" className="text-sm text-center" style={{ color: "var(--negativo)" }}>{erro}</p>
          )}
        </form>
      </section>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
