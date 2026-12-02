import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type FormEvent, type ReactNode, useEffect, useRef, useState } from "react";
import { ErroApi, api, navegador } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { item } from "../menu";
import { NOMES_TELAS_NOVAS } from "../telas";
import { COR_STATUS, type Chamado } from "./chamados-ti/base";
import {
  type Brief,
  type DefSpec,
  ROTULO_CATEGORIA_MKT,
  SETORES,
  SPECS,
  URGENCIAS,
  alternarOpcao,
  aparar,
  campoVisivel,
  comTexto,
} from "./solicitacoes-ti/briefing";

/**
 * Abrir chamado (página `solicitacoes_ti`). Mesmas regras da tela antiga
 * (templates/partials/_solicitacoes_ti.html + static/js/solicitacoes_ti.js).
 *
 * Ao abrir: `GET /api/solicitacoes_ti/config` e `GET /api/solicitacoes_ti/meus?limit=8` (os recentes).
 * Sem atualização periódica (a antiga não tinha). Só grava ao clicar em Enviar:
 * `POST /api/solicitacoes_ti/submit` com JSON (não há anexo). Depois do envio relê só os recentes.
 *
 * Quem pode abrir é o servidor que decide (403 com a mensagem dele). Como na antiga, a tela
 * não esconde o formulário por conta própria: a recusa aparece na tela ao enviar.
 */

interface Config {
  default_solicitante?: string;
  categorias_por_departamento?: Record<string, string[]>;
  bandeiras?: string[];
  briefing_opcoes?: Record<string, Record<string, [string, string][]>>;
}
interface Recentes {
  items?: Chamado[];
  total?: number;
}
interface RespostaEnvio {
  ok?: boolean;
  status?: string;
  message?: string;
  ticket?: { protocolo?: string };
}

const CHAVE_CONFIG = ["solicitacoes-ti", "config"] as const;
const CHAVE_RECENTES = ["solicitacoes-ti", "recentes"] as const;

const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

const TOM_URGENCIA: Record<string, "neutral" | "warn" | "bad"> = { Baixa: "neutral", Média: "neutral", Alta: "warn", Crítica: "bad" };

function dataHora(iso?: string | null): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString("pt-BR", { dateStyle: "short", timeStyle: "short" });
}

function Campo({ rotulo, obrigatorio, className = "", children }: { rotulo: string; obrigatorio?: boolean; className?: string; children: ReactNode }) {
  return (
    <label className={`flex flex-col gap-1.5 ${className}`}>
      <span className="rotulo">
        {rotulo}
        {obrigatorio && " *"}
      </span>
      {children}
    </label>
  );
}

function Especificacoes({
  categoria,
  brief,
  opcoes,
  onBrief,
}: {
  categoria: string;
  brief: Brief;
  opcoes: Record<string, [string, string][]>;
  onBrief: (b: Brief) => void;
}) {
  const defs = SPECS[categoria];
  if (!defs) return null;
  const campos = defs.filter((d) => campoVisivel(d, brief));
  const texto = (d: DefSpec) => (typeof brief[d.key] === "string" ? (brief[d.key] as string) : "");
  return (
    <div className="sti-especificacoes md:col-span-2" data-testid="especificacoes">
      <p className="text-xs font-bold" style={{ color: "var(--primary)" }}>
        Especificações · {categoria}
      </p>
      {campos.map((d) => {
        if (d.tipo === "text") {
          return (
            <Campo key={d.key} rotulo={d.rotulo}>
              <input className="controle w-full" type="text" maxLength={2000} placeholder={d.ph || ""} value={texto(d)} onChange={(e) => onBrief(comTexto(brief, d.key, e.target.value))} />
            </Campo>
          );
        }
        if (d.tipo === "area") {
          return (
            <Campo key={d.key} rotulo={d.rotulo}>
              <textarea className="controle blog-textarea w-full" rows={3} maxLength={2000} placeholder={d.ph || ""} value={texto(d)} onChange={(e) => onBrief(comTexto(brief, d.key, e.target.value))} />
            </Campo>
          );
        }
        if (d.tipo === "bool") {
          return (
            <div key={d.key} className="flex flex-col gap-1.5" role="group" aria-label={d.rotulo}>
              <span className="rotulo">{d.rotulo}</span>
              <div className="flex flex-wrap gap-2">
                <button type="button" className="sti-opcao" aria-pressed={brief[d.key] === true} onClick={() => onBrief(alternarOpcao(brief, d, true))}>
                  {d.sim || "Sim"}
                </button>
                <button type="button" className="sti-opcao" aria-pressed={brief[d.key] === false} onClick={() => onBrief(alternarOpcao(brief, d, false))}>
                  {d.nao || "Não"}
                </button>
              </div>
            </div>
          );
        }
        const lista = opcoes[d.opts || ""] || [];
        const marcada = (id: string) => (d.tipo === "multi" ? Array.isArray(brief[d.key]) && (brief[d.key] as string[]).includes(id) : brief[d.key] === id);
        return (
          <div key={d.key} className="flex flex-col gap-1.5" role="group" aria-label={d.rotulo}>
            <span className="rotulo">{d.rotulo}</span>
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
              {lista.map(([id, txt]) => (
                <button key={id} type="button" className="sti-opcao" aria-pressed={marcada(id)} onClick={() => onBrief(alternarOpcao(brief, d, id))}>
                  {txt}
                </button>
              ))}
            </div>
          </div>
        );
      })}
    </div>
  );
}

export function SolicitacoesTi() {
  const cliente = useQueryClient();
  const [depto, setDepto] = useState<"TI" | "Marketing">("TI");
  const [solicitante, setSolicitante] = useState("");
  const [setor, setSetor] = useState("");
  const [bandeira, setBandeira] = useState("");
  const [publico, setPublico] = useState("");
  const [categoria, setCategoria] = useState("");
  const [urgencia, setUrgencia] = useState("Média");
  const [titulo, setTitulo] = useState("");
  const [descricao, setDescricao] = useState("");
  const [observacoes, setObservacoes] = useState("");
  const [temTel, setTemTel] = useState(false);
  const [telefone, setTelefone] = useState("");
  const [brief, setBrief] = useState<Brief>({});
  const [erro, setErro] = useState<string | null>(null);
  const [enviando, setEnviando] = useState(false);
  const [protocolo, setProtocolo] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const emEnvio = useRef(false);
  const campoTitulo = useRef<HTMLInputElement>(null);
  const marketing = depto === "Marketing";

  const config = useQuery({ queryKey: CHAVE_CONFIG, queryFn: () => api<Config>("/api/solicitacoes_ti/config", { cache: "no-store" }) });
  const recentes = useQuery({ queryKey: CHAVE_RECENTES, queryFn: () => api<Recentes>("/api/solicitacoes_ti/meus?limit=8", { cache: "no-store" }) });

  // Nome padrão do solicitante: só se o campo ainda está vazio, como na antiga.
  const padrao = config.data?.default_solicitante;
  useEffect(() => {
    if (padrao) setSolicitante((s) => s || padrao);
  }, [padrao]);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const categorias = config.data?.categorias_por_departamento?.[depto] ?? [];
  const bandeiras = config.data?.bandeiras ?? [];
  const opcoes = config.data?.briefing_opcoes?.[categoria] ?? {};
  const meus = item("meus_chamados_ti", NOMES_TELAS_NOVAS).href;
  const itens = recentes.data?.items ?? [];

  // Trocar o departamento (mesmo clicando no que já está marcado) zera a categoria e o briefing.
  function escolherDepto(d: "TI" | "Marketing") {
    setDepto(d);
    setCategoria("");
    setBrief({});
    setErro(null);
  }
  function escolherCategoria(c: string) {
    setCategoria(c);
    setBrief({});
  }
  function escolherTelefone(v: boolean) {
    setTemTel(v);
    if (!v) setTelefone("");
  }
  function novoChamado() {
    setTitulo("");
    setDescricao("");
    setObservacoes("");
    setPublico("");
    setTelefone("");
    setBandeira("");
    setTemTel(false);
    setBrief({});
    setErro(null);
    setProtocolo(null);
    setTimeout(() => campoTitulo.current?.focus(), 0);
  }

  async function enviar(e: FormEvent) {
    e.preventDefault();
    if (emEnvio.current) return;
    setErro(null);
    const sol = solicitante.trim();
    const set = setor.trim();
    const cat = categoria.trim();
    const tit = titulo.trim();
    const desc = descricao.trim();
    const obs = marketing ? "" : observacoes.trim();
    if (!sol || !set || !cat || !tit || !desc) {
      setErro("Preencha todos os campos obrigatórios (marcados com *).");
      return;
    }
    const corpo: Record<string, unknown> = { departamento: depto, solicitante: sol, setor: set, categoria: cat, urgencia, titulo: tit, descricao: desc, observacoes: obs };
    if (marketing) {
      const b: Brief = aparar(brief);
      if (bandeira.trim()) b.bandeira = bandeira.trim();
      if (publico.trim()) b.publico_alvo = publico.trim();
      b.tem_telefone = temTel;
      if (temTel && telefone.trim()) b.telefone_contato = telefone.trim();
      if (!b.bandeira || !b.publico_alvo) {
        setErro("Preencha bandeira / empresa e público-alvo.");
        return;
      }
      corpo.briefing = b;
    }

    emEnvio.current = true;
    setEnviando(true);
    try {
      let r: Response;
      try {
        r = await fetch("/api/solicitacoes_ti/submit", {
          method: "POST",
          credentials: "same-origin",
          headers: { Accept: "application/json", "Content-Type": "application/json" },
          body: JSON.stringify(corpo),
        });
      } catch {
        setErro("Falha de rede ao enviar. Tente novamente.");
        return;
      }
      if (r.status === 401) {
        navegador.irPara("/login");
        throw new ErroApi(401, "Sessão expirada. Entre de novo.");
      }
      const dados: RespostaEnvio = await r.json().catch(() => ({}));
      if (!r.ok || dados.status === "error" || dados.ok === false) {
        setErro(dados.message || `Erro HTTP ${r.status}.`);
        return;
      }
      const prot = dados.ticket?.protocolo || "";
      await cliente.refetchQueries({ queryKey: CHAVE_RECENTES, exact: true });
      setProtocolo(prot);
      setAviso({ tipo: "sucesso", texto: `Chamado ${prot} enviado!`.replace("  ", " ") });
    } catch (ex) {
      if (ex instanceof ErroApi) setErro(ex.message);
      else setErro("Falha de rede ao enviar. Tente novamente.");
    } finally {
      emEnvio.current = false;
      setEnviando(false);
    }
  }

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          TI ou Marketing · acompanhe o status em Meus chamados
        </p>
        <a href={meus} className="controle">
          Meus chamados
        </a>
      </div>

      {config.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Não foi possível carregar as opções do formulário: {textoErro(config.error)}
        </p>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
        <section className="lg:col-span-8 cartao p-5 md:p-6" aria-label="Abertura de chamado">
          {protocolo !== null ? (
            <div className="py-8 text-center max-w-lg mx-auto flex flex-col items-center gap-3" role="status">
              <span className="material-symbols-outlined text-[40px]" style={{ color: "var(--positivo)" }} aria-hidden>
                check_circle
              </span>
              <h3 className="text-lg font-bold">Chamado enviado com sucesso!</h3>
              <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
                Sua solicitação foi registrada. Acompanhe o andamento em{" "}
                <a href={meus} className="underline font-semibold" style={{ color: "var(--primary)" }}>
                  Meus chamados
                </a>
                .
              </p>
              {protocolo && (
                <p className="text-xs font-mono" style={{ color: "var(--text-muted)" }}>
                  Protocolo: {protocolo}
                </p>
              )}
              <button type="button" className="controle controle-primario" onClick={novoChamado}>
                Abrir novo chamado
              </button>
            </div>
          ) : (
            <form className="grid grid-cols-1 md:grid-cols-2 gap-5" onSubmit={enviar} aria-label="Formulário do chamado">
              <p className="md:col-span-2 text-sm" style={{ color: "var(--text-secondary)" }}>
                {marketing ? "Preencha os dados abaixo para enviar sua solicitação ao setor de Marketing." : "Preencha os dados abaixo para enviar sua solicitação ao setor de TI."}
              </p>

              <div className="md:col-span-2 flex flex-col gap-1.5" role="group" aria-label="Departamento">
                <span className="rotulo">Para qual departamento? *</span>
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                  <button type="button" className="sti-depto" aria-pressed={!marketing} onClick={() => escolherDepto("TI")}>
                    <span className="text-sm font-bold">TI</span>
                    <span className="text-[11px]">Erros, processos e ideias de sistema</span>
                  </button>
                  <button type="button" className="sti-depto" aria-pressed={marketing} onClick={() => escolherDepto("Marketing")}>
                    <span className="text-sm font-bold">Marketing</span>
                    <span className="text-[11px]">Briefing de design: peças, vídeo, e-book, brinde</span>
                  </button>
                </div>
              </div>

              {erro && (
                <div role="alert" className="caixa-aviso md:col-span-2" data-tom="bad">
                  <span className="font-bold">Atenção:</span> {erro}
                </div>
              )}

              <Campo rotulo="Nome completo" obrigatorio>
                <input className="controle w-full" type="text" required maxLength={120} placeholder="Ex: João Silva" value={solicitante} onChange={(e) => setSolicitante(e.target.value)} />
              </Campo>
              <Campo rotulo="Setor solicitante" obrigatorio>
                <select className="controle w-full" required value={setor} onChange={(e) => setSetor(e.target.value)}>
                  <option value="">Selecione o setor…</option>
                  {SETORES.map((s) => (
                    <option key={s} value={s}>
                      {s}
                    </option>
                  ))}
                </select>
              </Campo>

              {marketing && (
                <>
                  <Campo rotulo="Bandeira / empresa" obrigatorio>
                    <select className="controle w-full" value={bandeira} onChange={(e) => setBandeira(e.target.value)}>
                      <option value="">Selecione sua bandeira…</option>
                      {bandeiras.map((b) => (
                        <option key={b} value={b}>
                          {b}
                        </option>
                      ))}
                    </select>
                  </Campo>
                  <Campo rotulo="Público-alvo" obrigatorio>
                    <input className="controle w-full" type="text" maxLength={2000} placeholder="Informe o público-alvo" value={publico} onChange={(e) => setPublico(e.target.value)} />
                  </Campo>
                </>
              )}

              <Campo rotulo={marketing ? "Formato da peça (especificação técnica)" : "Tipo de requisição"} obrigatorio>
                <select className="controle w-full" required value={categoria} onChange={(e) => escolherCategoria(e.target.value)}>
                  <option value="">{marketing ? "Selecione o formato da peça" : "Selecione a categoria técnica…"}</option>
                  {categorias.map((c) => (
                    <option key={c} value={c}>
                      {marketing ? ROTULO_CATEGORIA_MKT[c] || c : c}
                    </option>
                  ))}
                </select>
              </Campo>

              <div className="flex flex-col gap-1.5" role="group" aria-label="Prioridade estimada">
                <span className="rotulo">Prioridade estimada *</span>
                <div className="segmentado w-full">
                  {URGENCIAS.map((u) => (
                    <button key={u} type="button" className="flex-1" aria-pressed={urgencia === u} onClick={() => setUrgencia(u)}>
                      {u}
                    </button>
                  ))}
                </div>
              </div>

              <Campo rotulo="Título resumido / assunto" obrigatorio className="md:col-span-2">
                <input
                  ref={campoTitulo}
                  className="controle w-full"
                  type="text"
                  required
                  maxLength={200}
                  placeholder={marketing ? "Digite o título resumido ou assunto" : "Ex: Não consigo conectar na VPN corporativa"}
                  value={titulo}
                  onChange={(e) => setTitulo(e.target.value)}
                />
              </Campo>
              <Campo rotulo={marketing ? "Informações obrigatórias / detalhes" : "Descrição detalhada"} obrigatorio className="md:col-span-2">
                <textarea
                  className="controle blog-textarea w-full"
                  required
                  rows={marketing ? 3 : 5}
                  maxLength={4000}
                  placeholder={marketing ? "Descreva as informações obrigatórias e detalhes da solicitação..." : "Descreva detalhadamente sua solicitação…"}
                  value={descricao}
                  onChange={(e) => setDescricao(e.target.value)}
                />
              </Campo>

              {marketing && (
                <>
                  <div className="md:col-span-2 sti-especificacoes">
                    <div className="flex flex-wrap items-center justify-between gap-2" role="group" aria-label="Telefone de contato na peça">
                      <span className="text-xs font-bold">Telefone de contato na peça?</span>
                      <div className="flex gap-2">
                        <button type="button" className="sti-opcao" aria-pressed={!temTel} onClick={() => escolherTelefone(false)}>
                          Não se aplica
                        </button>
                        <button type="button" className="sti-opcao" aria-pressed={temTel} onClick={() => escolherTelefone(true)}>
                          Sim, deve conter
                        </button>
                      </div>
                    </div>
                    {temTel && (
                      <input
                        className="controle w-full"
                        type="text"
                        maxLength={120}
                        aria-label="Telefone de contato"
                        placeholder="Ex: 0800 123 4567 ou (11) 99999-9999"
                        value={telefone}
                        onChange={(e) => setTelefone(e.target.value)}
                      />
                    )}
                  </div>
                  <Especificacoes categoria={categoria} brief={brief} opcoes={opcoes} onBrief={setBrief} />
                </>
              )}

              {!marketing && (
                <Campo rotulo="Observações extras / patrimônio (opcional)" className="md:col-span-2">
                  <input
                    className="controle w-full"
                    type="text"
                    maxLength={300}
                    placeholder="Ex: Patrimônio nº 8574-A ou RAMAL 415"
                    value={observacoes}
                    onChange={(e) => setObservacoes(e.target.value)}
                  />
                </Campo>
              )}

              <div className="md:col-span-2 flex flex-col sm:flex-row items-center justify-between gap-3 pt-4 border-t" style={{ borderColor: "var(--border)" }}>
                <p className="text-xs italic" style={{ color: "var(--text-muted)" }}>
                  {marketing ? "O briefing fica registrado e o time de Marketing recebe um aviso." : "O chamado fica registrado no sistema para o TI acompanhar."}
                </p>
                <div className="flex items-center gap-3">
                  {enviando && (
                    <span role="status" className="text-xs font-mono" style={{ color: "var(--text-muted)" }}>
                      Gravando chamado…
                    </span>
                  )}
                  <button type="submit" className="controle controle-primario" disabled={enviando}>
                    {marketing ? "Enviar solicitação" : "Enviar chamado de TI"}
                  </button>
                </div>
              </div>
            </form>
          )}
        </section>

        <aside className="lg:col-span-4 flex flex-col gap-6">
          <div className="cartao p-5 flex flex-col gap-3">
            <div className="flex items-center justify-between pb-3 border-b" style={{ borderColor: "var(--border)" }}>
              <h3 className="text-sm font-bold">Meus recentes</h3>
              <span className="selo" data-tom="neutral" data-testid="total-recentes">
                {recentes.data ? (recentes.data.total ?? itens.length) : 0}
              </span>
            </div>
            {recentes.isPending && (
              <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                Carregando...
              </p>
            )}
            {recentes.isError && (
              <p role="alert" className="text-xs" style={{ color: "var(--negativo)" }}>
                Não foi possível carregar seus chamados recentes: {textoErro(recentes.error)}
              </p>
            )}
            {recentes.data && itens.length === 0 && (
              <p className="text-xs text-center py-6" style={{ color: "var(--text-muted)" }}>
                Você ainda não abriu nenhum chamado.
              </p>
            )}
            {itens.length > 0 && (
              <ul className="flex flex-col gap-2.5 max-h-96 overflow-y-auto pr-1">
                {itens.map((t) => (
                  <li key={t.id}>
                    <a href={meus} className="sti-recente" aria-label={`Chamado ${t.protocolo}`}>
                      <span className="flex flex-wrap items-center justify-between gap-2">
                        <span className="font-mono text-[10px] font-bold px-2 py-0.5 rounded" style={{ background: "var(--bg-elevated)" }}>
                          {t.protocolo}
                        </span>
                        <span className="selo" data-tom="neutral">
                          {t.departamento || "TI"}
                        </span>
                        <span className="selo" style={{ color: COR_STATUS[t.status] }}>
                          {t.status || "Novo Ticket"}
                        </span>
                      </span>
                      <span className="font-bold text-xs truncate">{t.titulo || "—"}</span>
                      <span className="flex items-center justify-between gap-2 text-[10px]" style={{ color: "var(--text-muted)" }}>
                        <span className="truncate font-medium">
                          {t.solicitante || "—"}
                          {t.setor ? ` (${t.setor})` : ""}
                        </span>
                        <span className="selo" data-tom={TOM_URGENCIA[t.urgencia || "Média"] || "neutral"}>
                          {t.urgencia || "Média"}
                        </span>
                      </span>
                      <span className="text-[10px] font-mono" style={{ color: "var(--text-muted)" }}>
                        {dataHora(t.created_at)}
                      </span>
                    </a>
                  </li>
                ))}
              </ul>
            )}
            <a href={meus} className="text-center text-[11px] font-bold py-1" style={{ color: "var(--primary)" }}>
              Ver todos os meus chamados
            </a>
          </div>

          <div className="cartao p-5 flex flex-col gap-3 text-xs" style={{ color: "var(--text-secondary)" }}>
            <h3 className="text-sm font-bold" style={{ color: "var(--text-primary)" }}>
              Como funciona
            </h3>
            <ul className="flex flex-col gap-2 leading-relaxed list-disc pl-5">
              <li>O chamado é gravado no sistema e o time do departamento escolhido (TI ou Marketing) recebe um aviso.</li>
              <li>
                Em <strong>Marketing</strong> o formulário é o briefing de design da referência: nome, bandeira, público, formato da peça, título, detalhes e telefone na peça, mais as especificações do formato escolhido.
              </li>
              <li>
                Cada envio gera um protocolo (ex: <code className="font-mono">CH-00042</code>).
              </li>
              <li>
                Status: <strong>Novo ticket</strong>, <strong>A fazer</strong>, <strong>Em produção</strong>, <strong>Pausado</strong> e <strong>Concluído</strong>.
              </li>
              <li>
                Use prioridade <strong>Crítica</strong> só quando algo está bloqueando seu trabalho.
              </li>
            </ul>
          </div>
        </aside>
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
