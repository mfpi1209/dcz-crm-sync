import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useState } from "react";
import { api } from "../api";
import { item } from "../menu";
import { NOMES_TELAS_NOVAS } from "../telas";

/**
 * Meus chamados (página `meus_chamados_ti`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_meus_chamados_ti.html + static/js/meus_chamados_ti.js). Só leitura:
 * o servidor devolve só os chamados do próprio usuário (ou os que a fila dele pode ver).
 */

export interface Chamado {
  id: number;
  protocolo: string;
  departamento?: string | null;
  titulo: string;
  status: string;
  urgencia?: string | null;
  created_at?: string | null;
  setor?: string;
  categoria?: string;
  responsavel_nome?: string;
  prazo_desejado?: string | null;
  descricao?: string;
  observacoes?: string;
  briefing?: Record<string, unknown> | null;
}
interface Evento {
  id?: number;
  status_novo?: string;
  autor_nome?: string;
  nota?: string;
  created_at?: string | null;
}
interface Lista {
  items?: Chamado[];
  kpis?: Record<string, number>;
}
interface Detalhe {
  ticket?: Chamado;
  eventos?: Evento[];
  message?: string;
}

const KPIS: { status: string; rotulo: string; cor: string }[] = [
  { status: "Novo Ticket", rotulo: "Novo ticket", cor: "#60a5fa" },
  { status: "A Fazer", rotulo: "A fazer", cor: "#34d399" },
  { status: "Em Produção", rotulo: "Em produção", cor: "#a78bfa" },
  { status: "Pausado", rotulo: "Pausado", cor: "#fb923c" },
  { status: "Concluído", rotulo: "Concluídos", cor: "#2dd4bf" },
];
const COR_STATUS: Record<string, string> = {
  "Novo Ticket": "#60a5fa",
  "A Fazer": "#34d399",
  "Em Produção": "#a78bfa",
  Pausado: "#fb923c",
  Concluído: "#2dd4bf",
};
const ABAS = [
  { valor: "abertos", rotulo: "Abertos" },
  { valor: "", rotulo: "Todos" },
  { valor: "Concluído", rotulo: "Concluídos" },
];

const ROTULOS_BRIEFING: Record<string, string> = {
  bandeira: "Bandeira / Empresa",
  publico_alvo: "Público-alvo",
  assunto_tema: "Assunto / Tema principal",
  objetivo_peca: "Objetivo da peça",
  tem_telefone: "Telefone na peça",
  telefone_contato: "Telefone de contato",
  outras_informacoes: "Outras informações",
  formatos: "Formato / aplicação",
  dimensao_especifica: "Dimensão específica",
  observacoes: "Observações",
  tem_material_bruto: "Material bruto disponível",
  materiais_disponiveis: "Materiais disponíveis",
  material_outro: "Outros materiais",
  link_material_bruto: "Link do material bruto",
  tem_roteiro: "Roteiro pronto",
  link_roteiro: "Link do roteiro",
  ideia_roteiro: "Conceito / ideia do vídeo",
  formato_video: "Formato do vídeo",
  formato_video_outro: "Formato do vídeo (outro)",
  duracao_estimada: "Duração estimada",
  o_que_sera_desenvolvido: "O que será desenvolvido",
  quantidade_telas: "Quantidade de telas",
  quais_telas: "Quais telas",
  referencias_links: "Referências / links",
  tema_titulo: "Tema / título",
  tem_texto: "Tem texto",
  link_conteudo_textual: "Link dos textos",
  conceito_texto: "Conceito do e-book",
  quantidade_paginas: "Quantidade de páginas",
  formato_entrega: "Formato de entrega",
  formato_entrega_outro: "Formato de entrega (outro)",
  qual_brinde: "Qual será o brinde",
  quantidade: "Quantidade",
  link_referencia: "Fornecedor / referência",
  tipo_personalizado: "Formato / material",
  especificacoes_tecnicas: "Especificações técnicas",
};
const VALORES_BRIEFING: Record<string, string> = {
  feed: "Feed (1:1 / 4:5)",
  stories: "Stories (9:16)",
  banner: "Banner Digital",
  email: "E-mail Marketing",
  videos: "Vídeos / Clipes",
  fotos: "Fotos em alta",
  audios: "Áudios / Locuções",
  logo: "Logo vetorial",
  outros: "Outros arquivos",
  vertical: "Vertical (9:16)",
  horizontal: "Horizontal (16:9)",
  quadrado: "Quadrado (1:1)",
  outro: "Outro",
  pdf: "PDF Interativo",
  digital: "Digital Web / Flipbook",
  impressao: "Fechamento para Gráfica",
};

export function formatarData(iso?: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString("pt-BR", { dateStyle: "short", timeStyle: "short" });
}

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function Selo({ texto, cor }: { texto: string; cor?: string }) {
  return (
    <span
      className="inline-flex text-[10px] font-bold px-2 py-0.5 rounded-full border border-[var(--border)]"
      style={cor ? { color: cor } : { color: "var(--text-secondary)" }}
    >
      {texto}
    </span>
  );
}

export function Briefing({ brief, categoria }: { brief?: Record<string, unknown> | null; categoria?: string }) {
  if (!brief || typeof brief !== "object") return null;
  const linhas = Object.keys(ROTULOS_BRIEFING)
    .filter((k) => brief[k] !== undefined && brief[k] !== "")
    .map((k) => {
      const bruto = brief[k];
      let valor: string;
      if (typeof bruto === "boolean") valor = bruto ? "Sim" : "Não";
      else if (Array.isArray(bruto)) valor = bruto.map((v) => VALORES_BRIEFING[String(v)] ?? String(v)).join(", ");
      else valor = VALORES_BRIEFING[String(bruto)] ?? String(bruto);
      return { k, valor };
    })
    .filter((l) => l.valor.trim());
  if (!linhas.length) return null;
  return (
    <div className="rounded-xl border p-4 flex flex-col gap-3" style={{ borderColor: "var(--border)", background: "var(--bg-elevated)" }}>
      <p className="text-[11px] font-bold uppercase tracking-wider" style={{ color: "var(--primary)" }}>
        {categoria ? `Briefing · ${categoria}` : "Briefing"}
      </p>
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        {linhas.map((l) => (
          <div key={l.k} className="flex flex-col gap-0.5">
            <span className="text-[10px] uppercase font-bold tracking-wider" style={{ color: "var(--text-muted)" }}>
              {ROTULOS_BRIEFING[l.k]}
            </span>
            <span className="text-sm break-words whitespace-pre-line">{l.valor}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

function Rotulo({ rotulo, children }: { rotulo: string; children: ReactNode }) {
  return (
    <p>
      <span className="text-xs uppercase font-bold" style={{ color: "var(--text-muted)" }}>
        {rotulo}
      </span>
      <br />
      <span className="whitespace-pre-line">{children}</span>
    </p>
  );
}

function Modal({ id, onFechar }: { id: number; onFechar: () => void }) {
  const q = useQuery({
    queryKey: ["meus-chamados-ti", "detalhe", id],
    queryFn: () => api<Detalhe>(`/api/solicitacoes_ti/meus/${id}`),
  });
  useEffect(() => {
    const f = (e: KeyboardEvent) => {
      if (e.key === "Escape") onFechar();
    };
    document.addEventListener("keydown", f);
    return () => document.removeEventListener("keydown", f);
  }, [onFechar]);

  const t = q.data?.ticket;
  const depto = t?.departamento || "TI";
  const marketing = depto === "Marketing";
  return (
    <div
      className="fixed inset-0 z-[80] flex items-start justify-center p-4 overflow-y-auto bg-black/55"
      onClick={(e) => {
        if (e.target === e.currentTarget) onFechar();
      }}
    >
      <div role="dialog" aria-label="Chamado" className="cartao w-full max-w-2xl my-auto">
        <div className="flex items-start justify-between gap-3 px-5 py-4 border-b" style={{ borderColor: "var(--border)" }}>
          <div className="min-w-0">
            <p className="font-mono text-xs font-bold" style={{ color: "var(--primary)" }}>
              {t?.protocolo ?? ""}
            </p>
            <h2 className="text-lg font-bold mt-1 break-words">{t?.titulo ?? ""}</h2>
          </div>
          <button type="button" className="controle" aria-label="Fechar" onClick={onFechar}>
            Fechar
          </button>
        </div>
        <div className="px-5 py-4 flex flex-col gap-4 text-sm">
          {q.isPending && <p style={{ color: "var(--text-muted)" }}>Carregando...</p>}
          {q.isError && (
            <p role="alert" style={{ color: "var(--negativo)" }}>
              {textoErro(q.error)}
            </p>
          )}
          {q.data && !t && (
            <p role="alert" style={{ color: "var(--negativo)" }}>
              {q.data.message || "Não foi possível abrir o chamado."}
            </p>
          )}
          {t && (
            <>
              <div className="flex flex-wrap gap-2">
                <Selo texto={depto} />
                <Selo texto={t.status} cor={COR_STATUS[t.status]} />
                <Selo texto={t.urgencia || ""} />
              </div>
              <Rotulo rotulo="Setor">{t.setor}</Rotulo>
              <Rotulo rotulo="Responsável">{t.responsavel_nome ? t.responsavel_nome : "Aguardando alguém assumir"}</Rotulo>
              <Rotulo rotulo={marketing ? "Formato da peça" : "Categoria"}>{t.categoria}</Rotulo>
              {t.prazo_desejado && <Rotulo rotulo="Prazo desejado">{t.prazo_desejado}</Rotulo>}
              <Rotulo rotulo={marketing ? "Informações obrigatórias" : "Descrição"}>{t.descricao}</Rotulo>
              {t.observacoes && <Rotulo rotulo="Observações">{t.observacoes}</Rotulo>}
              {marketing && <Briefing brief={t.briefing} categoria={t.categoria} />}
              <div>
                <p className="text-xs uppercase font-bold mb-2" style={{ color: "var(--text-muted)" }}>
                  Andamento
                </p>
                {!q.data?.eventos?.length ? (
                  <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                    Sem histórico ainda.
                  </p>
                ) : (
                  <ol className="flex flex-col gap-2 border-l pl-4" style={{ borderColor: "var(--border)" }}>
                    {q.data.eventos.map((ev, i) => (
                      <li key={ev.id ?? i}>
                        <p className="text-xs font-semibold">
                          {ev.status_novo || ""}
                          <span className="font-normal" style={{ color: "var(--text-muted)" }}>
                            {" "}
                            · {ev.autor_nome || ""}
                          </span>
                        </p>
                        <p className="text-[11px] font-mono" style={{ color: "var(--text-muted)" }}>
                          {formatarData(ev.created_at)}
                        </p>
                        {ev.nota && (
                          <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>
                            {ev.nota}
                          </p>
                        )}
                      </li>
                    ))}
                  </ol>
                )}
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}

export function MeusChamadosTi() {
  const [status, setStatus] = useState("abertos");
  const [depto, setDepto] = useState("");
  const [busca, setBusca] = useState("");
  const [buscaAtiva, setBuscaAtiva] = useState("");
  const [aberto, setAberto] = useState<number | null>(null);
  // Mesma espera de 250 ms da tela antiga ao digitar na busca.
  useEffect(() => {
    const t = setTimeout(() => setBuscaAtiva(busca.trim()), 250);
    return () => clearTimeout(t);
  }, [busca]);

  const q = useQuery({
    queryKey: ["meus-chamados-ti", status, buscaAtiva, depto],
    queryFn: () => {
      const p = new URLSearchParams();
      if (status) p.set("status", status);
      if (buscaAtiva) p.set("q", buscaAtiva);
      if (depto) p.set("departamento", depto);
      p.set("limit", "80");
      return api<Lista>(`/api/solicitacoes_ti/meus?${p.toString()}`);
    },
  });
  const itens = q.data?.items ?? [];

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-xs uppercase tracking-widest" style={{ color: "var(--text-muted)" }}>
          Acompanhe suas solicitações de TI e Marketing
        </p>
        <a href={item("solicitacoes_ti", NOMES_TELAS_NOVAS).href} className="controle controle-primario">
          Abrir novo chamado
        </a>
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-3 xl:grid-cols-5 gap-3">
        {KPIS.map((k) => (
          <div key={k.status} className="cartao p-4">
            <p className="text-[10px] font-bold uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
              {k.rotulo}
            </p>
            <p className="text-2xl font-black mt-1" style={{ color: k.cor }} data-kpi={k.status}>
              {q.data?.kpis?.[k.status] || 0}
            </p>
          </div>
        ))}
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <div className="flex gap-1 p-1 rounded-xl" style={{ background: "var(--bg-elevated)" }} role="group" aria-label="Situação">
          {ABAS.map((a) => (
            <button
              key={a.rotulo}
              type="button"
              className="px-3 py-1.5 text-[11px] font-bold rounded-lg"
              aria-pressed={status === a.valor}
              style={status === a.valor ? { background: "var(--bg-card)", color: "var(--text-primary)" } : { color: "var(--text-secondary)" }}
              onClick={() => setStatus(a.valor)}
            >
              {a.rotulo}
            </button>
          ))}
        </div>
        <select className="controle" aria-label="Departamento" value={depto} onChange={(e) => setDepto(e.target.value)}>
          <option value="">Todos os departamentos</option>
          <option value="TI">TI</option>
          <option value="Marketing">Marketing</option>
        </select>
        <input
          type="search"
          className="controle flex-1 min-w-[180px]"
          placeholder="Buscar protocolo ou título…"
          aria-label="Buscar"
          value={busca}
          onChange={(e) => setBusca(e.target.value)}
        />
      </div>

      {q.isPending && (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando...
        </p>
      )}
      {q.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Não foi possível carregar: {textoErro(q.error)}
        </p>
      )}
      {q.data && itens.length === 0 && (
        <div className="cartao p-10 text-center text-sm" style={{ color: "var(--text-muted)" }}>
          Nenhum chamado neste filtro.
        </div>
      )}
      <ul className="flex flex-col gap-2.5">
        {itens.map((t) => (
          <li key={t.id}>
            <button
              type="button"
              className="cartao w-full text-left px-4 py-3 flex flex-wrap items-center gap-3"
              aria-label={`Abrir chamado ${t.protocolo}`}
              onClick={() => setAberto(t.id)}
            >
              <span className="font-mono text-[11px] font-bold px-2 py-0.5 rounded" style={{ background: "var(--bg-elevated)" }}>
                {t.protocolo}
              </span>
              <Selo texto={t.departamento || "TI"} />
              <span className="flex-1 min-w-[140px] font-semibold text-sm truncate">{t.titulo}</span>
              <Selo texto={t.status} cor={COR_STATUS[t.status]} />
              <Selo texto={t.urgencia || ""} />
              <span className="text-[11px] font-mono" style={{ color: "var(--text-muted)" }}>
                {formatarData(t.created_at)}
              </span>
            </button>
          </li>
        ))}
      </ul>
      {aberto != null && <Modal id={aberto} onFechar={() => setAberto(null)} />}
    </div>
  );
}
