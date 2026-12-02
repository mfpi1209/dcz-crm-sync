import { useEffect, useRef, useState, type FormEvent } from "react";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";

/**
 * Captação Externa (página `captacao`). Mesmo fluxo da tela antiga (templates/partials/_captacao.html + static/js/captacao.js):
 * - ao abrir, uma consulta por tabela de cursos no Supabase (`cursos_salesbot_nome` e `cursos_salesbot_pos_nome`,
 *   `select=content&order=content.asc`, chave anônima pública que já ia na página antiga). Se falhar, o curso é livre;
 * - ao finalizar, o mesmo corpo vai em paralelo para `POST /api/captacao/lead` (Flask) e para o webhook do n8n
 *   `leads_captacao_externa`. Basta uma das duas dar certo. Sem polling.
 */
export const CAP_SUPABASE_URL = "https://fcwuhwedretyomtrbgzb.supabase.co";
const CAP_SUPABASE_KEY =
  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6ImZjd3Vod2VkcmV0eW9tdHJiZ3piIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NTA3OTI0NTAsImV4cCI6MjA2NjM2ODQ1MH0.IbDvSLmrg_ihyCZMhpDDeA6-solYN-2RhcY8PCHzc6I";
export const CAP_WEBHOOK_URL = "https://n8n-new-n8n.ca31ey.easypanel.host/webhook/leads_captacao_externa";
export const CAP_LEAD_URL = "/api/captacao/lead";
export const urlCursos = (tabela: string) => `${CAP_SUPABASE_URL}/rest/v1/${tabela}?select=content&order=content.asc`;

type Modo = "promotor" | "candidato";
type Nivel = "" | "Graduação" | "Pós-Graduação";

const INGRESSOS = [
  { valor: "Vestibular", rotulo: "Vestibular" },
  { valor: "ENEM", rotulo: "Nota do ENEM" },
  { valor: "Segunda Graduação", rotulo: "2ª Graduação" },
  { valor: "Transferência", rotulo: "Transferência" },
];

async function carregarTabela(tabela: string, sinal: AbortSignal): Promise<string[]> {
  try {
    const r = await fetch(urlCursos(tabela), {
      headers: { apikey: CAP_SUPABASE_KEY, Authorization: `Bearer ${CAP_SUPABASE_KEY}` },
      signal: sinal,
    });
    if (!r.ok) return [];
    const dados: unknown = await r.json();
    if (!Array.isArray(dados)) return [];
    const nomes = dados.map((c) => (c as { content?: unknown } | null)?.content).filter((c): c is string => typeof c === "string" && c !== "");
    return [...new Set(nomes)].sort();
  } catch {
    return [];
  }
}

/** (11) 91234-5678, no máximo 11 dígitos. */
export function formatarContato(bruto: string) {
  const v = bruto.replace(/\D/g, "").slice(0, 11);
  if (v.length === 0) return "";
  if (v.length <= 2) return `(${v}`;
  if (v.length <= 6) return `(${v.slice(0, 2)}) ${v.slice(2)}`;
  if (v.length <= 10) return `(${v.slice(0, 2)}) ${v.slice(2, 6)}-${v.slice(6)}`;
  return `(${v.slice(0, 2)}) ${v.slice(2, 7)}-${v.slice(7)}`;
}

interface Recente {
  nome: string;
  curso: string;
}

function ResumoItem({ rotulo, valor, destaque }: { rotulo: string; valor: string; destaque?: boolean }) {
  return (
    <div className="p-2.5 rounded-lg" style={{ background: "var(--bg-elevated)" }}>
      <div className="rotulo">{rotulo}</div>
      <div className="text-sm font-semibold mt-0.5" style={destaque ? { color: "var(--primary)" } : undefined}>{valor}</div>
    </div>
  );
}

export function Captacao() {
  const me = useMe();
  const usuario = (me.data?.username ?? "").trim();
  const [modo, setModo] = useState<Modo>("promotor");
  const [nome, setNome] = useState("");
  const [contato, setContato] = useState("");
  const [email, setEmail] = useState("");
  const [ensinoMedio, setEnsinoMedio] = useState<"sim" | "nao" | null>(null);
  const [anoEM, setAnoEM] = useState("");
  const [nivel, setNivel] = useState<Nivel>("");
  const [curso, setCurso] = useState("");
  const [grau, setGrau] = useState("");
  const [modalidade, setModalidade] = useState("");
  const [ingresso, setIngresso] = useState("");
  const [cursos, setCursos] = useState<{ grad: string[]; pos: string[] }>({ grad: [], pos: [] });
  const [lista, setLista] = useState(false);
  const [recentes, setRecentes] = useState<Recente[]>([]);
  const [erro, setErro] = useState<string | null>(null);
  const [enviando, setEnviando] = useState(false);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const campoCurso = useRef<HTMLInputElement>(null);

  useEffect(() => {
    const ctrl = new AbortController();
    Promise.all([carregarTabela("cursos_salesbot_nome", ctrl.signal), carregarTabela("cursos_salesbot_pos_nome", ctrl.signal)]).then(([grad, pos]) => {
      if (!ctrl.signal.aborted) setCursos({ grad, pos });
    });
    return () => ctrl.abort();
  }, []);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const pos = nivel === "Pós-Graduação";
  const ingressoFinal = pos ? "Pós-Graduação" : ingresso || "---";
  const candidato = modo === "candidato";

  function trocarNivel(n: Nivel) {
    setNivel(n);
    setModalidade("");
    setCurso("");
    setIngresso("");
    setLista(true);
    campoCurso.current?.focus();
  }

  function limpar() {
    setNome("");
    setContato("");
    setEmail("");
    setEnsinoMedio(null);
    setAnoEM("");
    setNivel("");
    setCurso("");
    setGrau("");
    setModalidade("");
    setIngresso("");
    setLista(false);
  }

  function opcoesCursos() {
    const base = pos ? cursos.pos : cursos.grad;
    const q = curso.toLowerCase().trim();
    return (q ? base.filter((c) => c.toLowerCase().includes(q)) : base).slice(0, 15);
  }

  async function enviar(ev: FormEvent) {
    ev.preventDefault();
    if (ensinoMedio === null) return setErro("Selecione se a pessoa está no ensino médio.");
    if (ensinoMedio === "sim" && !anoEM.trim()) return setErro("Selecione em qual ano do ensino médio a pessoa está.");
    setErro(null);
    setEnviando(true);
    const lead = {
      nome,
      contato,
      email,
      nivel: nivel || "---",
      curso: curso || "---",
      grau: grau || "---",
      modalidade: modalidade || "---",
      ingresso: ingressoFinal,
      tipo: modo,
      usuario_logado: usuario || "---",
      promotor: modo === "promotor" ? usuario || "---" : "---",
      ensino_medio: ensinoMedio === "sim",
      ano_em: ensinoMedio === "sim" ? Number(anoEM.trim()) : null,
      hora: new Date().toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" }),
    };
    const pedido = (url: string) =>
      fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(lead) });
    const [flask, n8n] = await Promise.allSettled([pedido(CAP_LEAD_URL), pedido(CAP_WEBHOOK_URL)]);
    const okFlask = flask.status === "fulfilled" && flask.value.ok;
    const okN8n = n8n.status === "fulfilled" && n8n.value.ok;
    if (!okFlask && !okN8n) {
      let detalhe = "";
      if (flask.status === "fulfilled") {
        try {
          const corpo = (await flask.value.json()) as { error?: string };
          if (corpo?.error) detalhe = ` (${corpo.error})`;
        } catch {
          /* sem corpo JSON */
        }
      }
      setErro(`Não foi possível salvar o cadastro. Tente novamente.${detalhe}`);
      setEnviando(false);
      return;
    }
    setRecentes((r) => [{ nome: lead.nome, curso: lead.curso }, ...r]);
    setAviso({ tipo: "sucesso", texto: candidato ? "Cadastro recebido! Em breve entraremos em contato." : "Lead cadastrado! Os dados foram enviados." });
    limpar();
    setEnviando(false);
  }

  const botaoNivel = (n: Exclude<Nivel, "">) => (
    <button type="button" aria-pressed={nivel === n} className={nivel === n ? "controle controle-primario" : "controle"} onClick={() => trocarNivel(n)}>
      {n}
    </button>
  );
  const opcoes = lista ? opcoesCursos() : [];
  const semLista = (pos ? cursos.pos : cursos.grad).length === 0;

  return (
    <div className="max-w-5xl mx-auto flex flex-col gap-5">
      <div role="tablist" aria-label="Modo de captação" className="inline-flex gap-2 self-start">
        {(["promotor", "candidato"] as const).map((m) => (
          <button key={m} type="button" role="tab" aria-selected={modo === m} className={modo === m ? "controle controle-primario" : "controle"} onClick={() => setModo(m)}>
            {m === "promotor" ? "Promotor" : "Candidato"}
          </button>
        ))}
      </div>
      <div className={candidato ? "max-w-3xl w-full mx-auto" : "grid grid-cols-1 lg:grid-cols-3 gap-6"}>
        <form onSubmit={enviar} className={`cartao p-6 flex flex-col gap-6 ${candidato ? "" : "lg:col-span-2"}`}>
          <div>
            <h2 className="text-2xl font-bold">{candidato ? "Bem-vindo(a)!" : "Novo Cadastro"}</h2>
            <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
              {candidato
                ? "Preencha seus dados para conhecer nossos cursos. Entraremos em contato em breve."
                : "Preencha os dados abaixo para registrar o lead captado externamente."}
            </p>
          </div>

          <fieldset className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <legend className="rotulo mb-2">1. Dados de Identificação</legend>
            <label className="flex flex-col gap-1 sm:col-span-2">
              <span className="rotulo">Nome Completo *</span>
              <input className="controle" required placeholder="Ex: Maria Oliveira Silva" value={nome} onChange={(e) => setNome(e.target.value)} />
            </label>
            <label className="flex flex-col gap-1">
              <span className="rotulo">Contato (Celular/WhatsApp) *</span>
              <input className="controle" type="tel" required maxLength={15} inputMode="numeric" placeholder="(00) 00000-0000" value={contato} onChange={(e) => setContato(formatarContato(e.target.value))} />
            </label>
            <label className="flex flex-col gap-1">
              <span className="rotulo">E-mail</span>
              <input className="controle" type="email" placeholder="exemplo@email.com" value={email} onChange={(e) => setEmail(e.target.value)} />
            </label>
          </fieldset>

          <fieldset className="flex flex-col gap-3">
            <legend className="rotulo mb-2">2. Está no ensino médio?</legend>
            <div className="grid grid-cols-2 gap-3">
              <button type="button" aria-pressed={ensinoMedio === "nao"} className={ensinoMedio === "nao" ? "controle controle-primario" : "controle"} onClick={() => { setEnsinoMedio("nao"); setAnoEM(""); }}>Não</button>
              <button type="button" aria-pressed={ensinoMedio === "sim"} className={ensinoMedio === "sim" ? "controle controle-primario" : "controle"} onClick={() => setEnsinoMedio("sim")}>Sim</button>
            </div>
            {ensinoMedio === "sim" && (
              <label className="flex flex-col gap-1">
                <span className="rotulo">Ano do ensino médio *</span>
                <select className="controle" value={anoEM} onChange={(e) => setAnoEM(e.target.value)}>
                  <option value="">Selecione o ano</option>
                  <option value="1">1º ano</option>
                  <option value="2">2º ano</option>
                  <option value="3">3º ano</option>
                </select>
              </label>
            )}
          </fieldset>

          <fieldset className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <legend className="rotulo mb-2">3. Interesse Acadêmico</legend>
            <div className="sm:col-span-2 flex flex-col gap-1">
              <span className="rotulo">Nível</span>
              <div className="grid grid-cols-2 gap-3">
                {botaoNivel("Graduação")}
                {botaoNivel("Pós-Graduação")}
              </div>
            </div>
            <div className="sm:col-span-2 flex flex-col gap-1 relative">
              <label htmlFor="cap-curso" className="rotulo">Curso Desejado</label>
              <input
                id="cap-curso"
                ref={campoCurso}
                className="controle"
                autoComplete="off"
                placeholder={pos ? "Digite o nome do curso de pós-graduação..." : "Digite para buscar o curso..."}
                value={curso}
                onChange={(e) => { setCurso(e.target.value); setLista(true); }}
                onFocus={() => { if (nivel) setLista(true); }}
                onBlur={() => setTimeout(() => setLista(false), 200)}
              />
              {lista && (
                <div role="listbox" aria-label="Cursos" className="cartao absolute left-0 right-0 top-full z-20 mt-1 max-h-52 overflow-y-auto">
                  {semLista ? (
                    <div className="px-3 py-2 text-xs" style={{ color: "var(--text-muted)" }}>
                      {pos ? "Lista de pós-graduação ainda não disponível. Você pode digitar livremente." : "Lista de cursos ainda não carregada. Você pode digitar livremente."}
                    </div>
                  ) : opcoes.length === 0 ? (
                    <div className="px-3 py-2 text-xs" style={{ color: "var(--text-muted)" }}>Nenhum curso encontrado</div>
                  ) : (
                    opcoes.map((c) => (
                      <div
                        key={c}
                        role="option"
                        aria-selected={c === curso}
                        className="px-3 py-2 text-sm cursor-pointer"
                        onMouseDown={() => { setCurso(c); setLista(false); }}
                      >
                        {c}
                      </div>
                    ))
                  )}
                </div>
              )}
            </div>
            {!pos && (
              <label className="flex flex-col gap-1">
                <span className="rotulo">Grau</span>
                <select className="controle" value={grau} onChange={(e) => setGrau(e.target.value)}>
                  <option value="">Selecione o grau</option>
                  <option>Bacharelado</option>
                  <option>Licenciatura</option>
                  <option>Tecnólogo</option>
                </select>
              </label>
            )}
            <div className="flex flex-col gap-1">
              <span className="rotulo">Modalidade</span>
              <div className="grid grid-cols-2 gap-2">
                <button type="button" aria-pressed={modalidade === "EAD"} className={modalidade === "EAD" ? "controle controle-primario" : "controle"} onClick={() => setModalidade("EAD")}>EAD</button>
                {!pos && (
                  <button type="button" aria-pressed={modalidade === "Semi"} className={modalidade === "Semi" ? "controle controle-primario" : "controle"} onClick={() => setModalidade("Semi")}>Semipresencial</button>
                )}
              </div>
            </div>
            {!pos && (
              <div className="sm:col-span-2 flex flex-col gap-1" role="radiogroup" aria-label="Forma de Ingresso">
                <span className="rotulo">Forma de Ingresso</span>
                <div className="flex flex-wrap gap-3">
                  {INGRESSOS.map((i) => (
                    <label key={i.valor} className="flex items-center gap-2 text-sm">
                      <input type="radio" name="cap-ingresso" value={i.valor} checked={ingresso === i.valor} onChange={() => setIngresso(i.valor)} />
                      {i.rotulo}
                    </label>
                  ))}
                </div>
              </div>
            )}
          </fieldset>

          {erro && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{erro}</p>}
          <div className="flex flex-wrap gap-3">
            <button type="submit" className="controle controle-primario flex-1" disabled={enviando}>
              {enviando ? "ENVIANDO..." : candidato ? "QUERO SABER MAIS!" : "FINALIZAR CADASTRO"}
            </button>
            <button type="button" className="controle" onClick={() => { limpar(); setErro(null); }}>LIMPAR</button>
          </div>
          <p className="text-xs text-center" style={{ color: "var(--text-muted)" }}>Campos marcados com * são de preenchimento obrigatório.</p>
        </form>

        {!candidato && (
          <aside className="flex flex-col gap-4">
            <section className="cartao p-5 flex flex-col gap-2.5" aria-label="Resumo do Lead">
              <div className="flex items-center justify-between font-bold">
                Resumo do Lead
                <span className="rotulo">Rascunho</span>
              </div>
              <ResumoItem rotulo="Lead" valor={nome || "---"} />
              <ResumoItem rotulo="Nível" valor={nivel || "---"} />
              <ResumoItem rotulo="Curso de Interesse" valor={curso || "---"} destaque />
              <div className="grid grid-cols-2 gap-2.5">
                <ResumoItem rotulo="Grau" valor={grau || "---"} />
                <ResumoItem rotulo="Ingresso" valor={ingressoFinal} />
              </div>
            </section>
            <a
              className="cartao p-4 flex flex-col"
              href={usuario ? `https://descubra.cruzeiroead.com.br/?utm_source=${encodeURIComponent(usuario)}` : "https://descubra.cruzeiroead.com.br/"}
              target="_blank"
              rel="noopener noreferrer"
            >
              <span className="text-sm font-bold">Fazer Vocacional</span>
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>Descubra o curso ideal em 2 minutos</span>
            </a>
            <section className="cartao p-5" aria-label="Cadastrados recentemente">
              <div className="text-sm font-bold mb-3">Cadastrados Recentemente</div>
              {recentes.length === 0 ? (
                <p className="text-xs italic text-center" style={{ color: "var(--text-muted)" }}>Nenhum registro nesta sessão</p>
              ) : (
                <ul className="flex flex-col gap-2">
                  {recentes.map((r, i) => (
                    <li key={i} className="flex items-center gap-2 p-2 rounded-lg" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)" }}>
                      <span aria-hidden="true" className="inline-flex w-8 h-8 rounded-md items-center justify-center text-xs font-bold" style={{ background: "var(--primary-light)", color: "var(--primary)" }}>
                        {r.nome.substring(0, 2).toUpperCase()}
                      </span>
                      <div>
                        <div className="text-xs font-bold">{r.nome}</div>
                        <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{r.curso}</div>
                      </div>
                    </li>
                  ))}
                </ul>
              )}
            </section>
          </aside>
        )}
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
