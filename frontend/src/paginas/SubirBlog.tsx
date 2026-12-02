import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState, type ReactNode } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { EditorBlog, type EditorHandle } from "./subir-blog/EditorBlog";
import {
  CHAVE_AUTOSAVE,
  CHAVE_RASCUNHOS,
  contarPalavras,
  dataParaInput,
  ehImagemPrevisivel,
  fmtQuando,
  foiMexido,
  hoje,
  lerAutosave,
  lerRascunhos,
  partesLocais,
  slugify,
  tempoAutomatico,
  urlDiretaDaImagem,
  type Foto,
} from "./subir-blog/regras";

/**
 * Subir Blog (página `subir_blog`). Mesmas rotas, corpos, confirmações e mensagens da tela antiga
 * (templates/partials/_subir_blog.html): o post vai direto para a tabela `blog_posts` do site
 * público (Supabase) pelo servidor, e os programados ficam no Postgres do painel até a hora.
 * Quem pode e as regras do post (categoria, tags, data, imagem) são do servidor (routes/blog_posts.py).
 *
 * Lê só ao abrir a tela e depois de gravar (lista de publicados e de programados). Tudo que grava
 * só sai por clique; sem atualização periódica.
 */

interface PostLista {
  id: string;
  title: string;
  category: string;
  date: string;
  read_time: string;
  image: string;
  is_featured: boolean;
}
interface Agendado {
  id: number;
  title: string;
  category: string;
  image: string;
  scheduled_at: string | null;
}
interface RespostaPosts {
  ok?: boolean;
  error?: string;
  categorias?: string[];
  posts?: PostLista[];
}
interface RespostaAgendados {
  ok?: boolean;
  error?: string;
  posts?: Agendado[];
}
/** Post completo vindo do servidor (publicado ou programado) para o formulário. */
interface PostCompleto {
  id: string | number;
  title?: string;
  summary?: string;
  content?: string;
  category?: string;
  tags?: string[];
  date?: string;
  read_time?: string;
  image?: string;
  is_featured?: boolean;
  author_name?: string;
  author_role?: string;
  scheduled_at?: string | null;
}
interface Resposta {
  ok?: boolean;
  error?: string;
  id?: string | number;
  is_featured?: boolean;
  scheduled_at?: string;
  url?: string;
  post?: PostCompleto;
}

interface Edicao {
  id: string | null;
  sid: number | null;
  destaque: boolean;
}
const SEM_EDICAO: Edicao = { id: null, sid: null, destaque: false };

interface Mensagem {
  tipo: "info" | "erro";
  texto: string;
}
interface ModalAgenda {
  data: string;
  hora: string;
  erro: string;
  enviando: boolean;
}

const JSON_HEADERS = { "Content-Type": "application/json" };
const texto = (e: unknown) => (e instanceof Error ? e.message : String(e));

/** Resposta 200 com `error` no corpo também é falha (como o `data.error` da antiga). */
function conferir<T extends Resposta>(r: T): T {
  if (r.error) throw new Error(r.error);
  return r;
}

function Miniatura({ src }: { src: string }) {
  const [falhou, setFalhou] = useState(false);
  if (!src || falhou) return null;
  return <img className="blog-miniatura" src={src} alt="" loading="lazy" onError={() => setFalhou(true)} />;
}

function Painel({
  titulo,
  icone,
  contagem,
  corIcone,
  children,
}: {
  titulo: string;
  icone: string;
  contagem: string;
  corIcone: string;
  children: ReactNode;
}) {
  const [fechado, setFechado] = useState(false);
  return (
    <section className="cartao overflow-hidden">
      <button
        type="button"
        className="blog-painel-cab"
        aria-expanded={!fechado}
        onClick={() => setFechado((f) => !f)}
      >
        <span className="material-symbols-outlined" style={{ fontSize: 18, color: corIcone }} aria-hidden>{icone}</span>
        {titulo}
        <span className="text-xs font-semibold" style={{ color: "var(--text-muted)" }}>{contagem}</span>
        <span className="material-symbols-outlined ml-auto" aria-hidden>{fechado ? "chevron_right" : "expand_more"}</span>
      </button>
      {!fechado && <div className="blog-painel-corpo">{children}</div>}
    </section>
  );
}

function Vazio({ children }: { children: ReactNode }) {
  return <p className="px-4 py-5 text-center text-sm" style={{ color: "var(--text-muted)" }}>{children}</p>;
}

function Item({
  imagem,
  titulo,
  meta,
  selo,
  nomeEditar,
  nomeApagar,
  aoEditar,
  aoApagar,
  ocupado,
}: {
  imagem: string;
  titulo: string;
  meta: string;
  selo?: boolean;
  nomeEditar: string;
  nomeApagar: string;
  aoEditar: () => void;
  aoApagar: () => void;
  ocupado: boolean;
}) {
  return (
    <div className="blog-item">
      <Miniatura src={imagem} />
      <div className="min-w-0 flex-1">
        <div className="blog-item-titulo">
          {selo && (
            <span className="selo" data-tom="warn">
              <span className="material-symbols-outlined" style={{ fontSize: 11 }} aria-hidden>star</span>Destaque
            </span>
          )}{" "}
          {titulo}
        </div>
        <div className="blog-item-meta">{meta}</div>
      </div>
      <div className="flex gap-1 shrink-0">
        <button type="button" className="blog-icone" title={nomeEditar} aria-label={nomeEditar} disabled={ocupado} onClick={aoEditar}>
          <span className="material-symbols-outlined" aria-hidden>edit</span>
        </button>
        <button type="button" className="blog-icone blog-icone-perigo" title={nomeApagar} aria-label={nomeApagar} disabled={ocupado} onClick={aoApagar}>
          <span className="material-symbols-outlined" aria-hidden>delete</span>
        </button>
      </div>
    </div>
  );
}

export function SubirBlog() {
  const cliente = useQueryClient();
  const postsQ = useQuery({
    queryKey: ["subir-blog", "posts"],
    queryFn: async () => conferir(await api<RespostaPosts>("/api/blog/posts")),
  });
  const agendadosQ = useQuery({
    queryKey: ["subir-blog", "agendados"],
    queryFn: async () => conferir(await api<RespostaAgendados>("/api/blog/scheduled")),
  });

  // As categorias vêm da lista de publicados e só entram uma vez (a antiga: `if (!_categorias.length ...)`).
  const [catsGuardadas, setCatsGuardadas] = useState<string[]>([]);
  const categorias = catsGuardadas.length ? catsGuardadas : (postsQ.data?.categorias ?? []);
  useEffect(() => {
    if (!catsGuardadas.length && postsQ.data?.categorias?.length) setCatsGuardadas(postsQ.data.categorias);
  }, [postsQ.data, catsGuardadas.length]);

  // --- campos do formulário ---
  const [titulo, setTitulo] = useState("");
  const [resumo, setResumo] = useState("");
  // null = ainda não escolhida: vale a primeira da lista (o <select> da antiga). O Limpar não mexe nela.
  const [categoria, setCategoria] = useState<string | null>(null);
  const [tags, setTags] = useState<string[]>([]);
  const [tempo, setTempo] = useState({ valor: "", tocado: false });
  const [imagem, setImagem] = useState("");
  const [previa, setPrevia] = useState<string | null>(null);
  const [autor, setAutor] = useState("");
  const [funcao, setFuncao] = useState("");
  const [palavras, setPalavras] = useState(0);
  const [slugFixo, setSlugFixo] = useState<string | null>(null);
  // --- o que está sendo editado ---
  const [edicao, setEdicao] = useState<Edicao>(SEM_EDICAO);
  const [dataPost, setDataPost] = useState("");
  const [agendado, setAgendado] = useState("");
  const [rascunhoId, setRascunhoId] = useState<string | null>(null);
  // --- avisos e janelas ---
  const [msg, setMsg] = useState<Mensagem | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [gravando, setGravando] = useState(false);
  const [apagando, setApagando] = useState(false);
  const [subindo, setSubindo] = useState(false);
  const [arrastando, setArrastando] = useState(false);
  const [modalAgenda, setModalAgenda] = useState<ModalAgenda | null>(null);
  const [rascunhos, setRascunhos] = useState<Foto[] | null>(null);
  const [bannerAuto, setBannerAuto] = useState(false);

  const editor = useRef<EditorHandle>(null);
  const raiz = useRef<HTMLDivElement>(null);
  const zona = useRef<HTMLDivElement>(null);
  const arquivo = useRef<HTMLInputElement>(null);
  const timerAuto = useRef<ReturnType<typeof setTimeout> | null>(null);

  const categoriaAtual = categoria ?? categorias[0] ?? "";
  const tagsOrdenadas = categorias.filter((c) => tags.includes(c));
  const tempoMostrado = tempo.tocado ? tempo.valor : tempoAutomatico(palavras);
  const slug = slugFixo ?? (slugify(titulo) || "slug aparecerá aqui");
  const editando = !!(edicao.id || edicao.sid);

  // Espelho do que vale agora, para o autosave (que roda depois de um tempo) e as respostas que chegam depois.
  const vivo = { titulo, resumo, categoriaAtual, tagsOrdenadas, tempoMostrado, imagem, autor, funcao, edicao, rascunhoId, categorias };
  const ref = useRef(vivo);
  ref.current = vivo;

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  // --- mensagens: erro e andamento na tela, sucesso no aviso flutuante ---
  const sucesso = (t: string) => {
    setMsg(null);
    setAviso({ tipo: "sucesso", texto: t });
  };
  const falha = (t: string) => setMsg({ tipo: "erro", texto: t });
  const andamento = (t: string) => setMsg({ tipo: "info", texto: t });
  const alertaRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    alertaRef.current?.scrollIntoView?.({ behavior: "smooth", block: "nearest" });
  }, [msg]);
  const paraOTopo = () => {
    try {
      window.scrollTo?.({ top: 0, behavior: "smooth" });
    } catch {
      /* sem rolagem */
    }
  };

  // --- rascunho automático (neste navegador) ---
  function fotoAgora(sobre: Partial<Foto> = {}): Foto {
    const v = ref.current;
    return {
      title: v.titulo,
      summary: v.resumo,
      content: editor.current?.htmlBruto() ?? "",
      category: v.categoriaAtual,
      tags: v.tagsOrdenadas,
      read_time: v.tempoMostrado,
      image: v.imagem,
      author_name: v.autor,
      author_role: v.funcao,
      editingId: v.edicao.id,
      editingSid: v.edicao.sid,
      draftId: v.rascunhoId,
      featured: v.edicao.destaque,
      at: Date.now(),
      ...sobre,
    };
  }
  function escreverAutosave(sobre: Partial<Foto> = {}) {
    const foto = fotoAgora(sobre);
    try {
      if (!foiMexido(foto)) localStorage.removeItem(CHAVE_AUTOSAVE);
      else localStorage.setItem(CHAVE_AUTOSAVE, JSON.stringify(foto));
    } catch {
      /* navegador sem espaço ou armazenamento bloqueado */
    }
  }
  function agendarAutosave() {
    if (timerAuto.current) clearTimeout(timerAuto.current);
    timerAuto.current = setTimeout(() => {
      timerAuto.current = null;
      escreverAutosave();
    }, 800);
  }
  function limparAutosave() {
    if (timerAuto.current) clearTimeout(timerAuto.current);
    timerAuto.current = null;
    try {
      localStorage.removeItem(CHAVE_AUTOSAVE);
    } catch {
      /* ignora */
    }
  }
  const agendarRef = useRef(agendarAutosave);
  agendarRef.current = agendarAutosave;
  const escreverRef = useRef(escreverAutosave);
  escreverRef.current = escreverAutosave;

  useEffect(() => {
    // Oferece o rascunho do navegador, se houver (a antiga fazia na primeira abertura).
    const foto = lerAutosave();
    if (foto && foiMexido(foto)) setBannerAuto(true);
    return () => {
      // Saiu da tela com um salvamento pendente: grava agora em vez de perder.
      if (timerAuto.current) {
        clearTimeout(timerAuto.current);
        timerAuto.current = null;
        escreverRef.current();
      }
    };
  }, []);

  function largarRascunhoAtual() {
    if (!rascunhoId) return;
    const id = rascunhoId;
    try {
      localStorage.setItem(CHAVE_RASCUNHOS, JSON.stringify(lerRascunhos().filter((d) => d.draftId !== id)));
    } catch {
      /* ignora */
    }
    setRascunhoId(null);
  }

  // --- o formulário ---
  function contar() {
    setPalavras(contarPalavras(editor.current?.texto() ?? ""));
  }

  /** Regra do `sbImageInput`: link do Google Imagens vira o link direto; prévia só para link de imagem https. */
  function mudarImagem(valor: string, anterior: string | null) {
    const direta = urlDiretaDaImagem(valor);
    setImagem(direta !== valor.trim() ? direta : valor);
    if (ehImagemPrevisivel(direta)) setPrevia(direta);
    else if (!direta) setPrevia(null);
    else setPrevia(anterior);
  }

  function limpar() {
    setTitulo("");
    setResumo("");
    setImagem("");
    setAutor("");
    setFuncao("");
    editor.current?.definir("", false);
    setTempo({ valor: "", tocado: false });
    setPrevia(null);
    setAgendado("");
    setDataPost("");
    setRascunhoId(null);
    setTags([]);
    setSlugFixo(null);
    setPalavras(0);
    setMsg(null);
    setBannerAuto(false);
    setEdicao(SEM_EDICAO);
    limparAutosave();
  }

  function preencher(p: PostCompleto) {
    setTitulo(p.title || "");
    setResumo(p.summary || "");
    editor.current?.definir(p.content || "", true);
    const c = p.category || categorias[0];
    setCategoria(c && categorias.includes(c) ? c : "");
    setDataPost(dataParaInput(p.date) || (p.scheduled_at || "").slice(0, 10));
    setAgendado((p.scheduled_at || "").slice(0, 16));
    setTempo({ valor: p.read_time || "", tocado: true });
    mudarImagem(p.image || "", null);
    setAutor(p.author_name || "");
    setFuncao(p.author_role || "");
    setTags(categorias.filter((t) => (p.tags || []).includes(t)));
    setSlugFixo(null);
    contar();
  }

  function aplicarFoto(s: Foto) {
    setTitulo(s.title || "");
    setResumo(s.summary || "");
    editor.current?.definir(s.content || "", false);
    if (s.category && categorias.includes(s.category)) setCategoria(s.category);
    setTempo({ valor: s.read_time || "", tocado: !!s.read_time });
    mudarImagem(s.image || "", null);
    setAutor(s.author_name || "");
    setFuncao(s.author_role || "");
    setTags(categorias.filter((t) => (s.tags || []).includes(t)));
    setSlugFixo(null);
    contar();
  }

  function recarregar(...quais: ("posts" | "agendados")[]) {
    for (const q of quais) void cliente.invalidateQueries({ queryKey: ["subir-blog", q], exact: true });
  }

  function montarPayload() {
    const imagemDireta = urlDiretaDaImagem(imagem);
    setImagem(imagemDireta);
    return {
      title: titulo,
      summary: resumo,
      content: editor.current?.htmlRecolhido() ?? "",
      category: categoriaAtual,
      tags: tagsOrdenadas,
      date: edicao.id && dataPost ? dataPost : hoje(),
      read_time: tempoMostrado,
      image: imagemDireta,
      is_featured: edicao.id || edicao.sid ? edicao.destaque : false,
      author_name: autor,
      author_role: funcao,
    };
  }

  async function publicar() {
    if (gravando) return;
    const { id: editandoId, sid } = edicao;
    setGravando(true);
    try {
      const payload = montarPayload();
      let init: RequestInit;
      let url: string;
      if (sid) {
        url = `/api/blog/scheduled/${sid}/publish`;
        init = { method: "POST", headers: JSON_HEADERS, body: JSON.stringify(payload) };
      } else if (editandoId) {
        url = `/api/blog/posts/${encodeURIComponent(editandoId)}`;
        init = { method: "PUT", headers: JSON_HEADERS, body: JSON.stringify(payload) };
      } else {
        url = "/api/blog/posts";
        init = { method: "POST", headers: JSON_HEADERS, body: JSON.stringify(payload) };
      }
      const data = conferir(await api<Resposta>(url, init));
      if (sid) sucesso(`Post publicado! Slug: ${data.id}`);
      else sucesso(`${editandoId ? "Post atualizado: " : "Post publicado! Slug: "}${data.id}${data.is_featured ? " (destaque)" : ""}`);
      largarRascunhoAtual();
      limpar();
      recarregar("posts", "agendados");
    } catch (e) {
      falha(`Erro ao ${editandoId && !sid ? "salvar" : "publicar"}: ${texto(e)}`);
    } finally {
      setGravando(false);
    }
  }

  function abrirAgenda() {
    const p =
      agendado.length >= 16
        ? { data: agendado.slice(0, 10), hora: agendado.slice(11, 16) }
        : (() => {
            const l = partesLocais(new Date(Date.now() + 60 * 60 * 1000));
            return { data: l.data, hora: l.hora };
          })();
    setModalAgenda({ ...p, erro: "", enviando: false });
  }

  async function confirmarAgenda() {
    if (!modalAgenda || modalAgenda.enviando) return;
    const sid = edicao.sid;
    const { data: dia, hora } = modalAgenda;
    if (!dia || !hora) {
      setModalAgenda({ ...modalAgenda, erro: "Escolha a data e a hora." });
      return;
    }
    const quando = `${dia}T${hora}`;
    if (new Date(quando) <= new Date()) {
      setModalAgenda({ ...modalAgenda, erro: "O horário precisa ser no futuro." });
      return;
    }
    setModalAgenda({ ...modalAgenda, enviando: true, erro: "" });
    try {
      const payload = { ...montarPayload(), date: dia, scheduled_at: quando };
      const data = conferir(
        await api<Resposta>(sid ? `/api/blog/scheduled/${sid}` : "/api/blog/scheduled", {
          method: sid ? "PUT" : "POST",
          headers: JSON_HEADERS,
          body: JSON.stringify(payload),
        }),
      );
      setModalAgenda(null);
      sucesso(`${sid ? "Agendamento atualizado. Publica em " : "Post programado para "}${data.scheduled_at || quando}`);
      largarRascunhoAtual();
      limpar();
      recarregar("agendados", "posts");
    } catch (e) {
      setModalAgenda((m) => (m ? { ...m, enviando: false, erro: texto(e) } : m));
    }
  }

  async function editar(id: string) {
    andamento("Carregando post...");
    try {
      const data = conferir(await api<Resposta>(`/api/blog/posts/${encodeURIComponent(id)}`));
      const p = data.post!;
      limpar();
      preencher(p);
      setSlugFixo(`${p.id} (não muda)`);
      setEdicao({ id: String(p.id), sid: null, destaque: !!p.is_featured });
      setMsg(null);
      paraOTopo();
    } catch (e) {
      falha(`Erro ao carregar post: ${texto(e)}`);
    }
  }

  async function apagar(id: string) {
    if (!window.confirm(`Apagar o post "${id}"?\n\nEssa ação não pode ser desfeita.`)) return;
    setApagando(true);
    try {
      conferir(await api<Resposta>(`/api/blog/posts/${encodeURIComponent(id)}`, { method: "DELETE" }));
      if (ref.current.edicao.id === id) limpar();
      sucesso(`Post apagado: ${id}`);
      recarregar("posts", "agendados");
    } catch (e) {
      falha(`Erro ao apagar: ${texto(e)}`);
    } finally {
      setApagando(false);
    }
  }

  async function editarAgendado(sid: number) {
    andamento("Carregando post programado...");
    try {
      const data = conferir(await api<Resposta>(`/api/blog/scheduled/${sid}`));
      const p = data.post!;
      limpar();
      preencher(p);
      setEdicao({ id: null, sid: Number(p.id), destaque: !!p.is_featured });
      setMsg(null);
      paraOTopo();
    } catch (e) {
      falha(`Erro ao carregar programado: ${texto(e)}`);
    }
  }

  async function apagarAgendado(sid: number) {
    if (!window.confirm(`Apagar o post programado #${sid}?\n\nEssa ação não pode ser desfeita.`)) return;
    setApagando(true);
    try {
      conferir(await api<Resposta>(`/api/blog/scheduled/${sid}`, { method: "DELETE" }));
      if (ref.current.edicao.sid === sid) limpar();
      sucesso("Post programado apagado.");
      recarregar("agendados");
    } catch (e) {
      falha(`Erro ao apagar programado: ${texto(e)}`);
    } finally {
      setApagando(false);
    }
  }

  // --- capa: envio do arquivo ---
  async function subir(file: File | undefined) {
    if (!file || subindo) return;
    setSubindo(true);
    try {
      const fd = new FormData();
      fd.append("file", file);
      const data = conferir(await api<Resposta>("/api/blog/upload-image", { method: "POST", body: fd }));
      setImagem(data.url ?? "");
      setPrevia(data.url ?? null);
    } catch (e) {
      falha(`Erro no upload: ${texto(e)}`);
    } finally {
      setSubindo(false);
      if (arquivo.current) arquivo.current.value = "";
    }
  }
  const subirRef = useRef(subir);
  subirRef.current = subir;

  // Soltar uma imagem em qualquer ponto da tela envia a capa (e não deixa o navegador abrir o arquivo).
  useEffect(() => {
    const sobre = (e: DragEvent) => {
      e.preventDefault();
      if (zona.current && e.target instanceof Node && zona.current.contains(e.target)) setArrastando(true);
    };
    const saiu = (e: DragEvent) => {
      if (zona.current && e.target === zona.current) setArrastando(false);
    };
    const soltou = (e: DragEvent) => {
      e.preventDefault();
      setArrastando(false);
      if (!raiz.current || !(e.target instanceof Node) || !raiz.current.contains(e.target)) return;
      const f = e.dataTransfer?.files?.[0];
      if (f && f.type && f.type.startsWith("image/")) void subirRef.current(f);
    };
    document.addEventListener("dragover", sobre);
    document.addEventListener("dragleave", saiu);
    document.addEventListener("drop", soltou);
    return () => {
      document.removeEventListener("dragover", sobre);
      document.removeEventListener("dragleave", saiu);
      document.removeEventListener("drop", soltou);
    };
  }, []);

  // --- rascunhos salvos neste navegador ---
  function salvarRascunho() {
    const foto = fotoAgora();
    if (!foiMexido(foto)) {
      falha("Nada para salvar no rascunho.");
      return;
    }
    const id = rascunhoId || `d${Date.now()}`;
    setRascunhoId(id);
    foto.draftId = id;
    foto.label = (foto.title || "Sem título").slice(0, 80);
    let lista = lerRascunhos().filter((d) => d.draftId !== id);
    lista.unshift(foto);
    lista = lista.slice(0, 20);
    try {
      localStorage.setItem(CHAVE_RASCUNHOS, JSON.stringify(lista));
    } catch {
      /* ignora */
    }
    escreverAutosave({ draftId: id, label: undefined });
    sucesso("Rascunho salvo neste navegador.");
  }

  function retomarRascunho(id: string) {
    const d = lerRascunhos().find((x) => x.draftId === id);
    if (!d) return;
    limpar();
    setRascunhoId(id);
    aplicarFoto(d);
    const editandoD = !!(d.editingId || d.editingSid);
    if (editandoD) setEdicao({ id: d.editingId || null, sid: d.editingSid || null, destaque: !!d.featured });
    setRascunhos(null);
    escreverAutosave({
      title: d.title || "",
      summary: d.summary || "",
      category: d.category && categorias.includes(d.category) ? d.category : ref.current.categoriaAtual,
      tags: categorias.filter((t) => (d.tags || []).includes(t)),
      read_time: d.read_time || "",
      image: d.image || "",
      author_name: d.author_name || "",
      author_role: d.author_role || "",
      editingId: editandoD ? d.editingId || null : null,
      editingSid: editandoD ? d.editingSid || null : null,
      draftId: id,
      featured: editandoD ? !!d.featured : false,
    });
    sucesso("Rascunho retomado.");
  }

  function apagarRascunho(id: string) {
    try {
      localStorage.setItem(CHAVE_RASCUNHOS, JSON.stringify(lerRascunhos().filter((d) => d.draftId !== id)));
    } catch {
      /* ignora */
    }
    if (rascunhoId === id) setRascunhoId(null);
    setRascunhos(lerRascunhos());
  }

  function retomarAutosave() {
    const s = lerAutosave();
    setBannerAuto(false);
    if (!s) return;
    aplicarFoto(s);
    setRascunhoId(s.draftId || null);
    const editandoS = !!(s.editingId || s.editingSid);
    if (editandoS) setEdicao({ id: s.editingId || null, sid: s.editingSid || null, destaque: !!s.featured });
    escreverAutosave({
      title: s.title || "",
      summary: s.summary || "",
      category: s.category && categorias.includes(s.category) ? s.category : ref.current.categoriaAtual,
      tags: categorias.filter((t) => (s.tags || []).includes(t)),
      read_time: s.read_time || "",
      image: s.image || "",
      author_name: s.author_name || "",
      author_role: s.author_role || "",
      draftId: s.draftId || null,
      ...(editandoS
        ? { editingId: s.editingId || null, editingSid: s.editingSid || null, featured: !!s.featured }
        : { editingId: ref.current.edicao.id, editingSid: ref.current.edicao.sid, featured: ref.current.edicao.destaque }),
    });
    sucesso("Rascunho retomado.");
  }

  const ocupado = gravando || apagando;
  const publicados = postsQ.data?.posts ?? [];
  const programados = agendadosQ.data?.posts ?? [];

  return (
    <div ref={raiz} className="flex flex-col gap-4 max-w-7xl">
      <p className="text-sm max-w-2xl -mb-1" style={{ color: "var(--text-muted)" }}>
        Publica um post na tabela <code>blog_posts</code> — o site monta a página sozinho.
      </p>

      <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_380px] items-start">
        <section className="cartao p-5 flex flex-col gap-4" aria-label="Formulário do post">
          <h2 className="text-base font-bold flex items-center gap-2">
            <span className="material-symbols-outlined" style={{ fontSize: 18, color: "var(--primary)" }} aria-hidden>edit_note</span>
            {editando ? "Editar post" : "Novo post"}
          </h2>

          {editando && (
            <div className="caixa-aviso flex items-center gap-2" data-tom="warn">
              <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>edit</span>
              <span>
                Editando: <code>{edicao.sid ? `programado #${edicao.sid}` : edicao.id}</code>
              </span>
              <button type="button" className="controle ml-auto" onClick={limpar}>Cancelar edição</button>
            </div>
          )}
          {msg && (
            <div
              ref={alertaRef}
              className="caixa-aviso"
              data-tom={msg.tipo === "erro" ? "bad" : undefined}
              role={msg.tipo === "erro" ? "alert" : "status"}
            >
              {msg.texto}
            </div>
          )}
          {bannerAuto && (
            <div className="caixa-aviso flex items-center gap-2 flex-wrap">
              <span className="material-symbols-outlined" style={{ fontSize: 16, color: "var(--primary)" }} aria-hidden>draft</span>
              <span>Tem um rascunho deste navegador que não foi publicado.</span>
              <span className="ml-auto flex gap-2">
                <button type="button" className="controle controle-primario" onClick={retomarAutosave}>Retomar</button>
                <button
                  type="button"
                  className="controle"
                  onClick={() => {
                    limparAutosave();
                    setBannerAuto(false);
                  }}
                >
                  Descartar
                </button>
              </span>
            </div>
          )}

          <label className="flex flex-col gap-1">
            <span className="rotulo">Título *</span>
            <input
              className="controle w-full"
              type="text"
              maxLength={200}
              placeholder="Ex.: Como escolher uma graduação em 2026?"
              value={titulo}
              onChange={(e) => {
                setTitulo(e.target.value);
                setSlugFixo(null);
                agendarAutosave();
              }}
            />
            <span className="blog-slug" data-testid="slug">{slug}</span>
          </label>

          <label className="flex flex-col gap-1">
            <span className="rotulo">Resumo *</span>
            <textarea
              className="controle blog-textarea w-full"
              rows={2}
              maxLength={400}
              placeholder="1 a 3 frases, texto puro"
              value={resumo}
              onChange={(e) => {
                setResumo(e.target.value);
                agendarAutosave();
              }}
            />
          </label>

          <div className="flex flex-col gap-1">
            <span className="rotulo" id="rotulo-conteudo">Conteúdo *</span>
            <EditorBlog ref={editor} aoContar={contar} aoAutosave={agendarAutosave} aoErro={falha} />
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>{palavras} palavras</span>
          </div>

          <label className="flex flex-col gap-1">
            <span className="rotulo">Categoria principal *</span>
            <select
              className="controle w-full"
              value={categoriaAtual}
              onChange={(e) => {
                setCategoria(e.target.value);
                agendarAutosave();
              }}
            >
              {!categorias.includes(categoriaAtual) && <option value="" hidden />}
              {categorias.map((c) => (
                <option key={c} value={c}>{c}</option>
              ))}
            </select>
          </label>

          <div className="flex flex-col gap-1">
            <span className="rotulo">Aparece nas categorias (tags) *</span>
            <div className="flex flex-wrap gap-2">
              {categorias.map((c) => (
                <button
                  key={c}
                  type="button"
                  className="blog-tag"
                  aria-pressed={tags.includes(c)}
                  onClick={() => setTags((t) => (t.includes(c) ? t.filter((x) => x !== c) : [...t, c]))}
                >
                  {c}
                </button>
              ))}
            </div>
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>Clique para ligar ou desligar. A categoria principal não trava a tag.</span>
          </div>

          <label className="flex flex-col gap-1">
            <span className="rotulo">Tempo de leitura</span>
            <input
              className="controle w-full"
              type="text"
              placeholder="Calculado automaticamente"
              value={tempoMostrado}
              onChange={(e) => {
                setTempo({ valor: e.target.value, tocado: true });
                agendarAutosave();
              }}
            />
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>Automático (~200 palavras/min). Edite se quiser.</span>
          </label>

          <div className="flex flex-col gap-1">
            <span className="rotulo">Imagem de capa</span>
            <div
              ref={zona}
              className="blog-zona"
              data-arrastando={arrastando}
              role="button"
              tabIndex={0}
              aria-label="Enviar imagem de capa"
              onClick={() => !subindo && arquivo.current?.click()}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  if (!subindo) arquivo.current?.click();
                }
              }}
            >
              {subindo ? (
                <span>Enviando imagem...</span>
              ) : (
                <>
                  <strong style={{ color: "var(--text-primary)" }}>Clique ou arraste a imagem</strong>
                  <span>jpg, png, webp ou gif — sobe para o Storage e gera a URL pública</span>
                </>
              )}
            </div>
            <input
              ref={arquivo}
              type="file"
              accept=".jpg,.jpeg,.png,.webp,.gif"
              hidden
              aria-label="Arquivo da capa"
              onChange={(e) => void subir(e.target.files?.[0])}
            />
            {previa && <img className="blog-previa" src={previa} alt="Capa" />}
            <input
              className="controle w-full"
              type="url"
              aria-label="Endereço da imagem de capa"
              placeholder="https://... (opcional — pode publicar e colocar a capa depois)"
              value={imagem}
              onChange={(e) => {
                mudarImagem(e.target.value, previa);
                agendarAutosave();
              }}
            />
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>
              A capa é opcional. Dá para publicar ou agendar sem imagem e adicionar depois, editando o post.
            </span>
          </div>

          <div className="grid gap-4 sm:grid-cols-2">
            <label className="flex flex-col gap-1">
              <span className="rotulo">Autor (opcional)</span>
              <input
                className="controle w-full"
                type="text"
                placeholder="Eduit"
                value={autor}
                onChange={(e) => {
                  setAutor(e.target.value);
                  agendarAutosave();
                }}
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="rotulo">Função do autor (opcional)</span>
              <input
                className="controle w-full"
                type="text"
                placeholder="Blog Eduit"
                value={funcao}
                onChange={(e) => {
                  setFuncao(e.target.value);
                  agendarAutosave();
                }}
              />
            </label>
          </div>

          <div className="flex flex-wrap justify-end gap-2">
            <button type="button" className="controle" onClick={salvarRascunho}>
              <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>save</span> Salvar rascunho
            </button>
            <button type="button" className="controle" onClick={() => setRascunhos(lerRascunhos())}>
              <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>draft</span> Rascunhos
            </button>
            <button type="button" className="controle" onClick={limpar}>
              <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>ink_eraser</span> Limpar
            </button>
            {!(edicao.id && !edicao.sid) && (
              <button type="button" className="controle" disabled={ocupado} onClick={abrirAgenda}>
                <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>{edicao.sid ? "save" : "schedule"}</span>{" "}
                {edicao.sid ? "Salvar agendamento" : "Agendar"}
              </button>
            )}
            <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => void publicar()}>
              {gravando ? (
                edicao.id && !edicao.sid ? "Salvando..." : "Publicando..."
              ) : (
                <>
                  <span className="material-symbols-outlined" style={{ fontSize: 16 }} aria-hidden>{edicao.id && !edicao.sid ? "save" : "publish"}</span>{" "}
                  {edicao.id && !edicao.sid ? "Salvar alterações" : "Publicar agora"}
                </>
              )}
            </button>
          </div>
        </section>

        <aside className="flex flex-col gap-4">
          <Painel
            titulo="Posts programados"
            icone="schedule"
            corIcone="var(--aviso)"
            contagem={agendadosQ.data ? `(${programados.length})` : ""}
          >
            {agendadosQ.isPending ? (
              <Vazio>Carregando...</Vazio>
            ) : agendadosQ.isError ? (
              <Vazio>Falha ao carregar: {texto(agendadosQ.error)}</Vazio>
            ) : !programados.length ? (
              <Vazio>Nenhum post programado.</Vazio>
            ) : (
              programados.map((p) => (
                <Item
                  key={p.id}
                  imagem={p.image}
                  titulo={p.title}
                  meta={`${p.category} · ${fmtQuando(p.scheduled_at)}`}
                  nomeEditar="Editar programado"
                  nomeApagar="Apagar programado"
                  ocupado={apagando}
                  aoEditar={() => void editarAgendado(p.id)}
                  aoApagar={() => void apagarAgendado(p.id)}
                />
              ))
            )}
          </Painel>
          <Painel
            titulo="Posts publicados"
            icone="article"
            corIcone="var(--primary)"
            contagem={postsQ.data ? `(${publicados.length})` : ""}
          >
            {postsQ.isPending ? (
              <Vazio>Carregando...</Vazio>
            ) : postsQ.isError ? (
              <Vazio>Falha ao carregar: {texto(postsQ.error)}</Vazio>
            ) : !publicados.length ? (
              <Vazio>Nenhum post ainda.</Vazio>
            ) : (
              publicados.map((p) => (
                <Item
                  key={p.id}
                  imagem={p.image}
                  titulo={p.title}
                  selo={p.is_featured}
                  meta={`${p.category} · ${p.date} · ${p.read_time || ""}`}
                  nomeEditar="Editar post"
                  nomeApagar="Apagar post"
                  ocupado={apagando}
                  aoEditar={() => void editar(p.id)}
                  aoApagar={() => void apagar(p.id)}
                />
              ))
            )}
          </Painel>
        </aside>
      </div>

      {rascunhos && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
          onClick={(e) => {
            if (e.target === e.currentTarget) setRascunhos(null);
          }}
        >
          <div role="dialog" aria-label="Rascunhos" className="cartao w-full max-w-lg p-5 flex flex-col gap-3">
            <h3 className="text-base font-bold">Rascunhos</h3>
            <p className="text-sm" style={{ color: "var(--text-muted)" }}>Salvos só neste navegador. Servem para retomar se a tela desligar.</p>
            <div className="max-h-80 overflow-y-auto">
              {!rascunhos.length ? (
                <Vazio>Nenhum rascunho salvo.</Vazio>
              ) : (
                rascunhos.map((d) => (
                  <div className="blog-item" key={d.draftId ?? d.at}>
                    <div className="min-w-0 flex-1">
                      <div className="blog-item-titulo">{d.label || d.title || "Sem título"}</div>
                      <div className="blog-item-meta">{d.at ? new Date(d.at).toLocaleString("pt-BR") : ""}</div>
                    </div>
                    <div className="flex gap-1 shrink-0">
                      <button type="button" className="blog-icone" title="Retomar rascunho" aria-label="Retomar rascunho" onClick={() => d.draftId && retomarRascunho(d.draftId)}>
                        <span className="material-symbols-outlined" aria-hidden>edit</span>
                      </button>
                      <button type="button" className="blog-icone blog-icone-perigo" title="Apagar rascunho" aria-label="Apagar rascunho" onClick={() => d.draftId && apagarRascunho(d.draftId)}>
                        <span className="material-symbols-outlined" aria-hidden>delete</span>
                      </button>
                    </div>
                  </div>
                ))
              )}
            </div>
            <div className="flex justify-end">
              <button type="button" className="controle" onClick={() => setRascunhos(null)}>Fechar</button>
            </div>
          </div>
        </div>
      )}

      {modalAgenda && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
          onClick={(e) => {
            if (e.target === e.currentTarget) setModalAgenda(null);
          }}
        >
          <div role="dialog" aria-label="Quando publicar?" className="cartao w-full max-w-md p-5 flex flex-col gap-3">
            <h3 className="text-base font-bold">Quando publicar?</h3>
            <p className="text-sm" style={{ color: "var(--text-muted)" }}>Escolha a data e a hora em que o post entra no site.</p>
            <div className="grid grid-cols-2 gap-3">
              <label className="flex flex-col gap-1">
                <span className="rotulo">Data de publicação</span>
                <input className="controle w-full" type="date" value={modalAgenda.data} onChange={(e) => setModalAgenda({ ...modalAgenda, data: e.target.value })} />
              </label>
              <label className="flex flex-col gap-1">
                <span className="rotulo">Hora</span>
                <input className="controle w-full" type="time" value={modalAgenda.hora} onChange={(e) => setModalAgenda({ ...modalAgenda, hora: e.target.value })} />
              </label>
            </div>
            {modalAgenda.erro && (
              <div className="caixa-aviso" data-tom="bad" role="alert">{modalAgenda.erro}</div>
            )}
            <div className="flex justify-end gap-2">
              <button type="button" className="controle" onClick={() => setModalAgenda(null)}>Cancelar</button>
              <button type="button" className="controle controle-primario" disabled={modalAgenda.enviando} onClick={() => void confirmarAgenda()}>
                {modalAgenda.enviando ? "Salvando..." : edicao.sid ? "Salvar agendamento" : "Agendar publicação"}
              </button>
            </div>
          </div>
        </div>
      )}

      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
