import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { baixar, ia } from "../cliente";
import {
  AREA,
  AvisoErro,
  AvisoOk,
  Caixa,
  Campo,
  Carregando,
  confirmar,
  data,
  dataHora,
  ENTRADA,
  ESTILO_AREA,
  PERFIS,
  ROTULO_PERFIL,
  Secao,
  Selo,
  Tabela,
  textoErro,
  Vazio,
  type CorSelo,
} from "./comum";

/**
 * Base de conhecimento. Admin gerencia tudo; coordenador só documentos das próprias equipes,
 * visíveis só para as próprias equipes (o servidor recusa com 403 o que passar disso).
 */

export interface Visibilidade {
  kind: "todos" | "perfil" | "equipe" | "usuario";
  value: string;
}

export interface Doc {
  id: number;
  title: string;
  description: string;
  category: string;
  source_type: string;
  source_ref: string | null;
  original_name: string | null;
  mime: string | null;
  size_bytes: number | null;
  author_id: number | null;
  author_name: string | null;
  owner_team: string | null;
  version: number;
  status: Status;
  index_error: string | null;
  indexed_version: number | null;
  publish_requested: boolean;
  valid_until: string | null;
  created_at: string | null;
  updated_at: string | null;
  published_at: string | null;
  visibilidade?: Visibilidade[];
}

interface DocDetalhe extends Doc {
  versoes: { version: number; content_hash: string; created_by: number | null; created_at: string; chars: number; arquivo: boolean }[];
  trechos: number;
  previa: string | null;
}

export interface Gestao {
  total: boolean;
  equipes: string[];
}

export interface RespostaDocs {
  docs: Doc[];
  categorias: string[];
  gestao: Gestao;
}

type Status = "rascunho" | "aguardando_indexacao" | "indexando" | "publicado" | "inativo" | "erro";

const STATUS: Record<Status, { t: string; cor: CorSelo }> = {
  rascunho: { t: "Rascunho", cor: "neutro" },
  aguardando_indexacao: { t: "Aguardando indexação", cor: "aviso" },
  indexando: { t: "Indexando", cor: "primario" },
  publicado: { t: "Publicado", cor: "positivo" },
  inativo: { t: "Inativo", cor: "neutro" },
  erro: { t: "Erro", cor: "negativo" },
};

const EM_ANDAMENTO = new Set<string>(["aguardando_indexacao", "indexando"]);

const ROTULO_FONTE: Record<string, string> = {
  texto: "Texto",
  markdown: "Markdown",
  link: "Link",
  pdf: "PDF",
  docx: "Word",
  planilha: "Planilha",
  txt: "TXT",
  dados: "Dados",
};

const CHAVE_DOCS = ["ia-conhecimento", "docs"];

function SeloStatus({ s }: { s: string }) {
  const x = STATUS[s as Status] ?? { t: s, cor: "neutro" as CorSelo };
  return <Selo cor={x.cor}>{x.t}</Selo>;
}

function descreverVisibilidade(v: Visibilidade): string {
  if (v.kind === "todos") return "Todos";
  if (v.kind === "perfil") return `Perfil: ${ROTULO_PERFIL[v.value] ?? v.value}`;
  if (v.kind === "equipe") return `Equipe: ${v.value}`;
  return `Usuário #${v.value}`;
}

export function Conhecimento() {
  const q = useQuery({
    queryKey: CHAVE_DOCS,
    queryFn: () => ia<RespostaDocs>("/api/conhecimento/docs"),
    refetchInterval: (query) => (query.state.data?.docs.some((d) => EM_ANDAMENTO.has(d.status)) ? 5000 : false),
  });
  const [novo, setNovo] = useState(false);
  const [aberto, setAberto] = useState<number | null>(null);

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const { docs, categorias, gestao } = q.data;

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <div className="flex flex-wrap items-center gap-2">
        <p className="text-sm mr-auto" style={{ color: "var(--text-muted)" }}>
          {gestao.total
            ? "Documentos que o assistente consulta. Só o que está publicado entra nas respostas."
            : `Você gerencia os documentos das equipes: ${gestao.equipes.join(", ")}.`}
        </p>
        {!novo && (
          <button type="button" className="controle controle-primario" onClick={() => setNovo(true)}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>note_add</span>
            Novo documento
          </button>
        )}
      </div>

      {novo && <FormNovoDoc gestao={gestao} categorias={categorias} aoFechar={() => setNovo(false)} />}
      {aberto !== null && <DetalheDoc id={aberto} gestao={gestao} categorias={categorias} aoFechar={() => setAberto(null)} />}

      <Secao titulo="Documentos" icone="menu_book">
        {!docs.length ? (
          <Vazio texto="Nenhum documento cadastrado." />
        ) : (
          <Tabela rotulo="Documentos da base">
            <thead>
              <tr>
                <th className="text-left">Título</th>
                <th className="text-left">Categoria</th>
                <th className="text-left">Fonte</th>
                <th className="text-left">Situação</th>
                <th className="text-right">Versão</th>
                <th className="text-left">Equipe</th>
                <th className="text-left">Validade</th>
                <th className="text-left">Atualizado</th>
              </tr>
            </thead>
            <tbody>
              {docs.map((d) => (
                <tr key={d.id} className="align-top">
                  <td className="min-w-[200px]">
                    <button type="button" className="font-medium text-left hover:underline" style={{ color: "var(--primary)" }} onClick={() => setAberto(d.id)}>
                      {d.title}
                    </button>
                    {d.index_error && (
                      <div className="text-[11px]" style={{ color: "var(--negativo)" }}>
                        {d.index_error}
                      </div>
                    )}
                  </td>
                  <td>{d.category}</td>
                  <td>{ROTULO_FONTE[d.source_type] ?? d.source_type}</td>
                  <td>
                    <SeloStatus s={d.status} />
                  </td>
                  <td className="text-right tabular-nums">{d.version}</td>
                  <td>{d.owner_team ?? "—"}</td>
                  <td className="whitespace-nowrap">{data(d.valid_until)}</td>
                  <td className="whitespace-nowrap">{dataHora(d.updated_at)}</td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
    </div>
  );
}

// ── visibilidade ─────────────────────────────────────────────────────────
export function EditorVisibilidade({ valor, onChange, gestao }: { valor: Visibilidade[]; onChange: (v: Visibilidade[]) => void; gestao: Gestao }) {
  const [equipe, setEquipe] = useState("");
  const [usuario, setUsuario] = useState("");
  const tem = (kind: string, value: string) => valor.some((v) => v.kind === kind && v.value === value);
  const alternar = (kind: Visibilidade["kind"], value: string, sim: boolean) =>
    onChange(sim ? [...valor.filter((v) => !(v.kind === kind && v.value === value)), { kind, value }] : valor.filter((v) => !(v.kind === kind && v.value === value)));

  if (!gestao.total) {
    return (
      <fieldset className="flex flex-col gap-1">
        <legend className="rotulo mb-1">Quem pode ver</legend>
        <div className="flex flex-wrap gap-3">
          {gestao.equipes.map((e) => (
            <Caixa key={e} marcado={tem("equipe", e)} onChange={(s) => alternar("equipe", e, s)}>
              Equipe {e}
            </Caixa>
          ))}
        </div>
        <span className="text-xs" style={{ color: "var(--text-muted)" }}>
          Coordenador só libera o conteúdo para as próprias equipes.
        </span>
      </fieldset>
    );
  }

  const outros = valor.filter((v) => v.kind === "equipe" || v.kind === "usuario");
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className="rotulo mb-1">Quem pode ver</legend>
      <div className="flex flex-wrap gap-3">
        <Caixa marcado={tem("todos", "")} onChange={(s) => alternar("todos", "", s)}>
          Todos
        </Caixa>
        {PERFIS.map((p) => (
          <Caixa key={p} marcado={tem("perfil", p)} onChange={(s) => alternar("perfil", p, s)}>
            Perfil {ROTULO_PERFIL[p]}
          </Caixa>
        ))}
      </div>
      <div className="flex flex-wrap gap-2 items-center">
        <input className="controle font-normal w-44" placeholder="Equipe" aria-label="Equipe que pode ver" value={equipe} onChange={(e) => setEquipe(e.target.value)} />
        <button
          type="button"
          className="controle"
          disabled={!equipe.trim()}
          onClick={() => {
            alternar("equipe", equipe.trim(), true);
            setEquipe("");
          }}
        >
          Adicionar equipe
        </button>
        <input className="controle font-normal w-32" placeholder="Id do usuário" inputMode="numeric" aria-label="Usuário que pode ver" value={usuario} onChange={(e) => setUsuario(e.target.value.replace(/\D/g, ""))} />
        <button
          type="button"
          className="controle"
          disabled={!usuario}
          onClick={() => {
            alternar("usuario", usuario, true);
            setUsuario("");
          }}
        >
          Adicionar usuário
        </button>
      </div>
      {outros.length > 0 && (
        <div className="flex flex-wrap gap-1">
          {outros.map((v) => (
            <span key={`${v.kind}:${v.value}`} className="inline-flex items-center gap-1 text-xs px-2 py-0.5 rounded-full border" style={{ borderColor: "var(--border)" }}>
              {descreverVisibilidade(v)}
              <button type="button" aria-label={`Remover ${descreverVisibilidade(v)}`} onClick={() => alternar(v.kind, v.value, false)}>
                <span className="material-symbols-outlined text-[14px]" aria-hidden>close</span>
              </button>
            </span>
          ))}
        </div>
      )}
      {!valor.length && (
        <span className="text-xs" style={{ color: "var(--aviso)" }}>
          Sem ninguém marcado, o documento não pode ser publicado.
        </span>
      )}
    </fieldset>
  );
}

function CampoEquipe({ gestao, valor, onChange }: { gestao: Gestao; valor: string; onChange: (v: string) => void }) {
  if (gestao.total) {
    return (
      <Campo rotulo="Equipe responsável" ajuda="Opcional para admin.">
        <input className={ENTRADA} maxLength={120} value={valor} onChange={(e) => onChange(e.target.value)} />
      </Campo>
    );
  }
  return (
    <Campo rotulo="Equipe responsável" ajuda="Obrigatório: uma das suas equipes.">
      <select className={ENTRADA} required value={valor} onChange={(e) => onChange(e.target.value)}>
        <option value="">Escolha…</option>
        {gestao.equipes.map((e) => (
          <option key={e} value={e}>{e}</option>
        ))}
      </select>
    </Campo>
  );
}

// ── conteúdo (novo documento e nova versão) ──────────────────────────────
type TipoConteudo = "texto" | "markdown" | "link" | "arquivo";

interface Conteudo {
  tipo: TipoConteudo;
  texto: string;
  link: string;
  arquivo: File | null;
}

/** Acrescenta ao FormData o que o `_conteudo` do servidor espera. */
function anexarConteudo(fd: FormData, c: Conteudo) {
  if (c.tipo === "link") {
    fd.set("tipo", "link");
    fd.set("link", c.link.trim());
  } else if (c.tipo === "arquivo") {
    // O servidor descobre o tipo pelo nome do arquivo; "texto" só passa na validação.
    fd.set("tipo", "texto");
    if (c.arquivo) fd.set("arquivo", c.arquivo);
  } else {
    fd.set("tipo", c.tipo);
    fd.set("texto", c.texto);
  }
}

function EditorConteudo({ valor, onChange, soLink = false }: { valor: Conteudo; onChange: (c: Conteudo) => void; soLink?: boolean }) {
  const tipos: [TipoConteudo, string][] = soLink
    ? [["link", "Link"]]
    : [
        ["texto", "Texto"],
        ["markdown", "Markdown"],
        ["link", "Link"],
        ["arquivo", "Arquivo"],
      ];
  return (
    <div className="flex flex-col gap-3">
      <div className="segmentado self-start max-w-full overflow-x-auto" role="group" aria-label="Tipo de conteúdo">
        {tipos.map(([v, t]) => (
          <button key={v} type="button" aria-pressed={valor.tipo === v} onClick={() => onChange({ ...valor, tipo: v })}>
            {t}
          </button>
        ))}
      </div>
      {(valor.tipo === "texto" || valor.tipo === "markdown") && (
        <Campo rotulo="Conteúdo">
          <textarea className={AREA} style={ESTILO_AREA} rows={8} value={valor.texto} onChange={(e) => onChange({ ...valor, texto: e.target.value })} />
        </Campo>
      )}
      {valor.tipo === "link" && (
        <Campo rotulo="Link" ajuda="O servidor baixa a página e guarda o texto.">
          <input className={ENTRADA} type="url" value={valor.link} onChange={(e) => onChange({ ...valor, link: e.target.value })} />
        </Campo>
      )}
      {valor.tipo === "arquivo" && (
        <Campo rotulo="Arquivo" ajuda="PDF, Word, planilha, TXT ou Markdown.">
          <input type="file" className="text-sm" onChange={(e) => onChange({ ...valor, arquivo: e.target.files?.[0] ?? null })} />
        </Campo>
      )}
    </div>
  );
}

// ── novo documento ───────────────────────────────────────────────────────
function FormNovoDoc({ gestao, categorias, aoFechar }: { gestao: Gestao; categorias: string[]; aoFechar: () => void }) {
  const qc = useQueryClient();
  const [titulo, setTitulo] = useState("");
  const [descricao, setDescricao] = useState("");
  const [categoria, setCategoria] = useState("Geral");
  const [equipe, setEquipe] = useState(gestao.total ? "" : gestao.equipes.length === 1 ? gestao.equipes[0] : "");
  const [validade, setValidade] = useState("");
  const [vis, setVis] = useState<Visibilidade[]>(() =>
    gestao.total ? [] : gestao.equipes.length === 1 ? [{ kind: "equipe", value: gestao.equipes[0] }] : [],
  );
  const [conteudo, setConteudo] = useState<Conteudo>({ tipo: "texto", texto: "", link: "", arquivo: null });
  const [erroLocal, setErroLocal] = useState<string | null>(null);

  const criar = useMutation({
    mutationFn: (fd: FormData) => ia<Doc>("/api/conhecimento/docs", { method: "POST", corpo: fd }),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: CHAVE_DOCS });
      aoFechar();
    },
  });

  function enviar(e: React.FormEvent) {
    e.preventDefault();
    setErroLocal(null);
    if (!gestao.total) {
      if (!equipe || !gestao.equipes.includes(equipe)) return setErroLocal("Escolha uma das suas equipes como responsável.");
      if (vis.some((v) => v.kind !== "equipe" || !gestao.equipes.includes(v.value)))
        return setErroLocal("Coordenador só pode liberar o conteúdo para as próprias equipes.");
    }
    if (conteudo.tipo === "arquivo" && !conteudo.arquivo) return setErroLocal("Escolha o arquivo.");
    if (conteudo.tipo === "link" && !conteudo.link.trim()) return setErroLocal("Informe o link.");
    if ((conteudo.tipo === "texto" || conteudo.tipo === "markdown") && !conteudo.texto.trim()) return setErroLocal("Escreva o conteúdo.");
    const fd = new FormData();
    fd.set("titulo", titulo.trim());
    fd.set("descricao", descricao);
    fd.set("categoria", categoria.trim() || "Geral");
    if (equipe.trim()) fd.set("equipe_responsavel", equipe.trim());
    if (validade) fd.set("validade", validade);
    fd.set("visibilidade", JSON.stringify(vis));
    anexarConteudo(fd, conteudo);
    criar.mutate(fd);
  }

  return (
    <form className="cartao p-5 flex flex-col gap-4" aria-label="Novo documento" onSubmit={enviar}>
      <h3 className="text-sm font-semibold">Novo documento</h3>
      <div className="grid gap-4 md:grid-cols-2">
        <Campo rotulo="Título">
          <input className={ENTRADA} required maxLength={200} value={titulo} onChange={(e) => setTitulo(e.target.value)} />
        </Campo>
        <Campo rotulo="Categoria">
          <input className={ENTRADA} list="ia-categorias" maxLength={80} value={categoria} onChange={(e) => setCategoria(e.target.value)} />
        </Campo>
        <datalist id="ia-categorias">
          {categorias.map((c) => (
            <option key={c} value={c} />
          ))}
        </datalist>
        <Campo rotulo="Descrição" className="md:col-span-2">
          <input className={ENTRADA} maxLength={2000} value={descricao} onChange={(e) => setDescricao(e.target.value)} />
        </Campo>
        <CampoEquipe gestao={gestao} valor={equipe} onChange={setEquipe} />
        <Campo rotulo="Válido até" ajuda="Opcional.">
          <input className={ENTRADA} type="date" value={validade} onChange={(e) => setValidade(e.target.value)} />
        </Campo>
      </div>
      <EditorVisibilidade valor={vis} onChange={setVis} gestao={gestao} />
      <EditorConteudo valor={conteudo} onChange={setConteudo} />
      {erroLocal && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroLocal}
        </p>
      )}
      {criar.isError && <AvisoErro erro={criar.error} />}
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        O documento é criado como rascunho. Publique no detalhe para o assistente usar.
      </p>
      <div className="flex flex-wrap gap-2">
        <button type="submit" className="controle controle-primario" disabled={criar.isPending}>
          {criar.isPending ? "Enviando…" : "Criar documento"}
        </button>
        <button type="button" className="controle" onClick={aoFechar}>
          Cancelar
        </button>
      </div>
    </form>
  );
}

// ── detalhe ──────────────────────────────────────────────────────────────
async function baixarOriginal(doc: DocDetalhe, versao: number) {
  const blob = await baixar(`/api/conhecimento/docs/${doc.id}/original?versao=${versao}`);
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = doc.original_name || `documento-${doc.id}-v${versao}.txt`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function DetalheDoc({ id, gestao, categorias, aoFechar }: { id: number; gestao: Gestao; categorias: string[]; aoFechar: () => void }) {
  const qc = useQueryClient();
  const chave = ["ia-conhecimento", "doc", id];
  const q = useQuery({
    queryKey: chave,
    queryFn: () => ia<DocDetalhe>(`/api/conhecimento/docs/${id}`),
    refetchInterval: (query) => (query.state.data && EM_ANDAMENTO.has(query.state.data.status) ? 5000 : false),
  });
  const [modo, setModo] = useState<"ver" | "versao" | "editar">("ver");
  const [ok, setOk] = useState<string | null>(null);
  const [erroBaixar, setErroBaixar] = useState<string | null>(null);

  const atualizar = () => {
    void qc.invalidateQueries({ queryKey: chave });
    void qc.invalidateQueries({ queryKey: CHAVE_DOCS });
  };

  const acao = useMutation({
    mutationFn: (a: "publicar" | "despublicar" | "reindexar") => ia<Doc>(`/api/conhecimento/docs/${id}/${a}`, { method: "POST" }),
    onMutate: () => setOk(null),
    onSuccess: (_d, a) => {
      setOk(a === "publicar" ? "Publicação pedida." : a === "despublicar" ? "Documento despublicado." : "Reindexação pedida.");
      atualizar();
    },
  });
  const excluir = useMutation({
    mutationFn: () => ia(`/api/conhecimento/docs/${id}`, { method: "DELETE" }),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: CHAVE_DOCS });
      aoFechar();
    },
  });

  if (q.isPending) return <div className="cartao p-5"><Carregando /></div>;
  if (q.isError)
    return (
      <div className="flex flex-col gap-2">
        <AvisoErro erro={q.error} />
        <button type="button" className="controle self-start" onClick={aoFechar}>Fechar</button>
      </div>
    );
  const d = q.data;

  return (
    <section className="cartao p-5 flex flex-col gap-4" aria-label={`Documento ${d.title}`}>
      <div className="flex flex-wrap items-start gap-2">
        <div className="mr-auto min-w-0">
          <h3 className="text-base font-semibold break-words">{d.title}</h3>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {d.category} · {ROTULO_FONTE[d.source_type] ?? d.source_type} · versão {d.version}
            {d.indexed_version ? ` (indexada: ${d.indexed_version})` : ""} · {d.trechos} trecho(s) · por {d.author_name || "—"}
          </p>
        </div>
        <SeloStatus s={d.status} />
        <button type="button" className="botao-icone" aria-label="Fechar documento" onClick={aoFechar}>
          <span className="material-symbols-outlined" aria-hidden>close</span>
        </button>
      </div>
      {d.description && <p className="text-sm">{d.description}</p>}
      {d.index_error && <p className="text-sm" style={{ color: "var(--negativo)" }}>Erro na indexação: {d.index_error}</p>}
      <div className="text-sm flex flex-wrap gap-x-6 gap-y-1">
        <span>Equipe: {d.owner_team ?? "—"}</span>
        <span>Válido até: {data(d.valid_until)}</span>
        <span>Publicado em: {dataHora(d.published_at)}</span>
        {d.source_ref && <span className="break-all">Fonte: {d.source_ref}</span>}
      </div>
      <div className="flex flex-wrap gap-1 items-center text-sm">
        <span className="rotulo mr-1">Quem pode ver:</span>
        {d.visibilidade?.length ? d.visibilidade.map((v) => <Selo key={`${v.kind}:${v.value}`}>{descreverVisibilidade(v)}</Selo>) : <Selo cor="aviso">Ninguém</Selo>}
      </div>

      <div className="flex flex-wrap gap-2">
        <button type="button" className="botao-texto" disabled={acao.isPending} onClick={() => acao.mutate("publicar")}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>publish</span>
          Publicar
        </button>
        <button
          type="button"
          className="botao-texto"
          disabled={acao.isPending}
          onClick={() => {
            if (confirmar("Despublicar este documento? O assistente deixa de usá-lo nas respostas.")) acao.mutate("despublicar");
          }}
        >
          <span className="material-symbols-outlined text-[18px]" aria-hidden>unpublished</span>
          Despublicar
        </button>
        <button type="button" className="botao-texto" disabled={acao.isPending} onClick={() => acao.mutate("reindexar")}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>refresh</span>
          Reindexar
        </button>
        <button type="button" className="botao-texto" aria-pressed={modo === "versao"} onClick={() => setModo((m) => (m === "versao" ? "ver" : "versao"))}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>upload_file</span>
          Nova versão
        </button>
        <button type="button" className="botao-texto" aria-pressed={modo === "editar"} onClick={() => setModo((m) => (m === "editar" ? "ver" : "editar"))}>
          <span className="material-symbols-outlined text-[18px]" aria-hidden>edit</span>
          Editar metadados
        </button>
        <button
          type="button"
          className="botao-texto"
          style={{ color: "var(--negativo)" }}
          disabled={excluir.isPending}
          onClick={() => {
            if (confirmar(`Excluir "${d.title}"? Ele sai da base e das respostas.`)) excluir.mutate();
          }}
        >
          <span className="material-symbols-outlined text-[18px]" aria-hidden>delete</span>
          Excluir
        </button>
      </div>
      <AvisoOk texto={ok} />
      {acao.isError && <AvisoErro erro={acao.error} />}
      {excluir.isError && <AvisoErro erro={excluir.error} />}

      {modo === "versao" && (
        <FormNovaVersao
          doc={d}
          aoFechar={(msg) => {
            setModo("ver");
            setOk(msg);
            atualizar();
          }}
        />
      )}
      {modo === "editar" && (
        <FormMetadados
          doc={d}
          gestao={gestao}
          categorias={categorias}
          aoFechar={(msg) => {
            setModo("ver");
            setOk(msg);
            atualizar();
          }}
        />
      )}

      <div>
        <h4 className="rotulo mb-1">Prévia (versão {d.version})</h4>
        <pre className="text-xs whitespace-pre-wrap break-words max-h-64 overflow-auto p-3 rounded-lg" style={{ background: "var(--bg-elevated)" }}>
          {d.previa || "(vazio)"}
        </pre>
      </div>

      <div>
        <h4 className="rotulo mb-1">Versões</h4>
        {erroBaixar && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{erroBaixar}</p>}
        <Tabela rotulo="Versões do documento">
          <thead>
            <tr>
              <th className="text-left">Versão</th>
              <th className="text-left">Criada em</th>
              <th className="text-right">Caracteres</th>
              <th className="text-left">Original</th>
            </tr>
          </thead>
          <tbody>
            {d.versoes.map((v) => (
              <tr key={v.version}>
                <td>{v.version}</td>
                <td className="whitespace-nowrap">{dataHora(v.created_at)}</td>
                <td className="text-right tabular-nums">{v.chars?.toLocaleString("pt-BR")}</td>
                <td>
                  <button
                    type="button"
                    className="text-xs underline"
                    style={{ color: "var(--primary)" }}
                    onClick={() => {
                      setErroBaixar(null);
                      baixarOriginal(d, v.version).catch((e) => setErroBaixar(textoErro(e)));
                    }}
                  >
                    {v.arquivo ? "Baixar arquivo" : "Baixar texto"}
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      </div>
    </section>
  );
}

function FormNovaVersao({ doc, aoFechar }: { doc: DocDetalhe; aoFechar: (msg: string) => void }) {
  const ehLink = doc.source_type === "link";
  const [c, setC] = useState<Conteudo>({ tipo: ehLink ? "link" : "arquivo", texto: "", link: doc.source_ref ?? "", arquivo: null });
  const m = useMutation({
    mutationFn: (fd: FormData) =>
      ia<{ ok: boolean; versao: number; sem_mudanca?: boolean }>(`/api/conhecimento/docs/${doc.id}/versao`, { method: "POST", corpo: fd }),
    onSuccess: (r) => aoFechar(r.sem_mudanca ? "Conteúdo igual ao atual: nenhuma versão nova." : `Versão ${r.versao} criada.`),
  });
  return (
    <form
      className="flex flex-col gap-3 p-4 rounded-xl border"
      style={{ borderColor: "var(--border)" }}
      aria-label="Nova versão"
      onSubmit={(e) => {
        e.preventDefault();
        const fd = new FormData();
        anexarConteudo(fd, c);
        m.mutate(fd);
      }}
    >
      <EditorConteudo valor={c} onChange={setC} soLink={ehLink} />
      {m.isError && <AvisoErro erro={m.error} />}
      <button type="submit" className="controle controle-primario self-start" disabled={m.isPending}>
        {m.isPending ? "Enviando…" : "Enviar nova versão"}
      </button>
    </form>
  );
}

function FormMetadados({ doc, gestao, categorias, aoFechar }: { doc: DocDetalhe; gestao: Gestao; categorias: string[]; aoFechar: (msg: string) => void }) {
  const [titulo, setTitulo] = useState(doc.title);
  const [descricao, setDescricao] = useState(doc.description);
  const [categoria, setCategoria] = useState(doc.category);
  const [equipe, setEquipe] = useState(doc.owner_team ?? "");
  const [validade, setValidade] = useState(doc.valid_until ?? "");
  const [vis, setVis] = useState<Visibilidade[]>(doc.visibilidade ?? []);
  const [erroLocal, setErroLocal] = useState<string | null>(null);
  const m = useMutation({
    mutationFn: (corpo: Record<string, unknown>) => ia<Doc>(`/api/conhecimento/docs/${doc.id}`, { method: "PATCH", corpo }),
    onSuccess: () => aoFechar("Metadados salvos."),
  });
  return (
    <form
      className="flex flex-col gap-3 p-4 rounded-xl border"
      style={{ borderColor: "var(--border)" }}
      aria-label="Editar metadados"
      onSubmit={(e) => {
        e.preventDefault();
        setErroLocal(null);
        if (!gestao.total && (!equipe || !gestao.equipes.includes(equipe))) return setErroLocal("Escolha uma das suas equipes como responsável.");
        m.mutate({
          titulo: titulo.trim(),
          descricao,
          categoria: categoria.trim() || "Geral",
          equipe_responsavel: equipe.trim(),
          validade,
          visibilidade: vis,
        });
      }}
    >
      <div className="grid gap-3 md:grid-cols-2">
        <Campo rotulo="Título">
          <input className={ENTRADA} required maxLength={200} value={titulo} onChange={(e) => setTitulo(e.target.value)} />
        </Campo>
        <Campo rotulo="Categoria">
          <input className={ENTRADA} list="ia-categorias-edicao" maxLength={80} value={categoria} onChange={(e) => setCategoria(e.target.value)} />
        </Campo>
        <datalist id="ia-categorias-edicao">
          {categorias.map((c) => (
            <option key={c} value={c} />
          ))}
        </datalist>
        <Campo rotulo="Descrição" className="md:col-span-2">
          <input className={ENTRADA} maxLength={2000} value={descricao} onChange={(e) => setDescricao(e.target.value)} />
        </Campo>
        <CampoEquipe gestao={gestao} valor={equipe} onChange={setEquipe} />
        <Campo rotulo="Válido até" ajuda="Vazio = sem validade.">
          <input className={ENTRADA} type="date" value={validade} onChange={(e) => setValidade(e.target.value)} />
        </Campo>
      </div>
      <EditorVisibilidade valor={vis} onChange={setVis} gestao={gestao} />
      {erroLocal && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{erroLocal}</p>}
      {m.isError && <AvisoErro erro={m.error} />}
      <button type="submit" className="controle controle-primario self-start" disabled={m.isPending}>
        {m.isPending ? "Salvando…" : "Salvar metadados"}
      </button>
    </form>
  );
}
