/**
 * Regras puras do Subir Blog, copiadas da tela antiga (templates/partials/_subir_blog.html).
 *
 * Nada aqui usa `innerHTML`: o HTML do editor entra por `nosDeHtml` (DOMParser, que não executa
 * nada, mais uma limpeza de scripts e atributos `on*`) e sai por `htmlDe` (serializador próprio,
 * com o mesmo escape do navegador).
 */

export const MESES: Record<string, string> = {
  Jan: "01", Fev: "02", Mar: "03", Abr: "04", Mai: "05", Jun: "06",
  Jul: "07", Ago: "08", Set: "09", Out: "10", Nov: "11", Dez: "12",
};

export const CHAVE_AUTOSAVE = "sb_blog_autosave_v1";
export const CHAVE_RASCUNHOS = "sb_blog_drafts_v1";

export function slugify(s: string): string {
  return String(s || "")
    .normalize("NFKD")
    .replace(/[̀-ͯ]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

/** "26 Ago 2026" -> "2026-08-26" (vazio se não for nesse formato). */
export function dataParaInput(d: string | null | undefined): string {
  const m = String(d || "").match(/^(\d{2}) (\w{3}) (\d{4})$/);
  return m ? `${m[3]}-${MESES[m[2]] || "01"}-${m[1]}` : "";
}

/** Link de resultado do Google Imagens não é arquivo: a foto está em `imgurl`. */
export function urlDiretaDaImagem(raw: string): string {
  const value = String(raw || "").trim();
  try {
    const u = new URL(value);
    if (u.hostname.indexOf("google.") !== -1 && u.pathname.replace(/\/$/, "") === "/imgres") {
      const inner = u.searchParams.get("imgurl") || "";
      if (inner.indexOf("https://") === 0) return inner;
    }
  } catch {
    /* campo ainda incompleto */
  }
  return value;
}

export const ehImagemPrevisivel = (direta: string) => /^https:\/\/.+\.(jpe?g|png|webp|gif)(\.|$|\?)/i.test(direta);

export function limparHref(href: string): string {
  href = String(href || "").trim();
  if (!href || href === "#" || /^javascript:/i.test(href)) return "";
  try {
    const u = new URL(href, window.location.origin);
    const host = u.hostname.toLowerCase();
    if (host.indexOf("google.") !== -1 && (u.pathname === "/url" || u.pathname.indexOf("/url") === 0)) {
      const q = u.searchParams.get("q") || u.searchParams.get("url") || "";
      if (q && q !== href) return limparHref(q);
    }
    if (u.protocol === "http:" || u.protocol === "https:") return u.href;
    if (u.protocol === "mailto:") return href;
  } catch {
    /* href relativo ou lixo */
  }
  return "";
}

export function fmtQuando(iso: string | null | undefined): string {
  if (!iso) return "";
  const m = String(iso).match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})/);
  return m ? `${m[3]}/${m[2]}/${m[1]} ${m[4]}:${m[5]}` : iso;
}

const pad = (n: number) => String(n).padStart(2, "0");
export const hoje = () => {
  const n = new Date();
  return `${n.getFullYear()}-${pad(n.getMonth() + 1)}-${pad(n.getDate())}`;
};
export function partesLocais(d: Date) {
  return {
    data: `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`,
    hora: `${pad(d.getHours())}:${pad(d.getMinutes())}`,
  };
}

/** Tempo de leitura automático (~200 palavras por minuto), igual ao `sbUpdateReadTime`. */
export function tempoAutomatico(palavras: number): string {
  return palavras ? `${Math.max(1, Math.round(palavras / 200))} min de leitura` : "";
}

export const contarPalavras = (texto: string) => texto.split(/\s+/).filter(Boolean).length;

// ---------------------------------------------------------------------------------------------
// HTML <-> DOM sem innerHTML
// ---------------------------------------------------------------------------------------------

const REMOVER = "script, style, iframe, object, embed, link, meta, base, frame, frameset, applet, noscript, template";
const ATRIBUTOS_URL = ["href", "src", "xlink:href", "action", "formaction", "srcdoc", "data"];

function limparPerigos(raiz: ParentNode) {
  raiz.querySelectorAll(REMOVER).forEach((n) => n.remove());
  raiz.querySelectorAll("*").forEach((el) => {
    for (const nome of el.getAttributeNames()) {
      if (nome.toLowerCase().startsWith("on")) {
        el.removeAttribute(nome);
        continue;
      }
      if (ATRIBUTOS_URL.includes(nome.toLowerCase())) {
        const v = (el.getAttribute(nome) || "").replace(/[\u0000- ]+/g, "").toLowerCase();
        if (/^(javascript|vbscript|data:text\/html)/.test(v)) el.removeAttribute(nome);
      }
    }
  });
}

/**
 * Converte um texto HTML em nós do documento atual. O texto é lido num documento inerte
 * (nada executa), perde scripts, estilos embutidos e atributos `on*`, e só então os nós
 * são trazidos para a página.
 */
export function nosDeHtml(html: string): Node[] {
  const doc = new DOMParser().parseFromString(`<!doctype html><body>${html || ""}`, "text/html");
  limparPerigos(doc.body);
  return [...doc.body.childNodes].map((n) => document.importNode(n, true));
}

/** Equivalente a `el.innerHTML = html`, sem usar innerHTML. */
export function definirHtml(el: Element, html: string) {
  el.replaceChildren(...nosDeHtml(html));
}

const VAZIOS = new Set(["area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"]);
const escBasico = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const escTexto = (s: string) => escBasico(s.replace(/ /g, "\u0000")).replace(/\u0000/g, "&nbsp;");
const escAttr = (s: string) => s.replace(/&/g, "&amp;").replace(/ /g, "&nbsp;").replace(/"/g, "&quot;");

/** HTML de um nó (como `outerHTML`; texto sai escapado). */
export function serializarNo(n: Node): string {
  if (n.nodeType === 3) return escTexto(n.textContent || "");
  if (n.nodeType === 8) return `<!--${n.textContent || ""}-->`;
  if (n.nodeType !== 1) return "";
  const el = n as Element;
  const tag = el.localName;
  const attrs = el
    .getAttributeNames()
    .map((a) => ` ${a}="${escAttr(el.getAttribute(a) || "")}"`)
    .join("");
  if (VAZIOS.has(tag)) return `<${tag}${attrs}>`;
  return `<${tag}${attrs}>${htmlDe(el)}</${tag}>`;
}

/** Equivalente a ler `el.innerHTML`, sem usar innerHTML. */
export function htmlDe(el: Node): string {
  return [...el.childNodes].map(serializarNo).join("");
}

/** Texto como o usuário vê (`innerText`); sem layout (jsdom), uma aproximação com quebras entre blocos. */
export function textoVisivel(el: HTMLElement): string {
  const it = (el as HTMLElement & { innerText?: string }).innerText;
  if (typeof it === "string") return it;
  const BLOCOS = new Set(["P", "DIV", "LI", "UL", "OL", "H1", "H2", "H3", "BLOCKQUOTE", "BR"]);
  let out = "";
  const anda = (n: Node) => {
    if (n.nodeType === 3) out += n.textContent || "";
    else if (n.nodeType === 1) {
      const e = n as Element;
      const bloco = BLOCOS.has(e.tagName);
      if (bloco && out && !out.endsWith("\n")) out += "\n";
      e.childNodes.forEach(anda);
      if (bloco && !out.endsWith("\n")) out += "\n";
    }
  };
  el.childNodes.forEach(anda);
  return out;
}

/** Texto de um trecho de HTML (rascunhos guardados): sem layout, como o `innerText` de um nó solto. */
export function textoDeHtml(html: string): string {
  const doc = new DOMParser().parseFromString(`<!doctype html><body>${html || ""}`, "text/html");
  return (doc.body.textContent || "").replace(/​/g, "").trim();
}

// ---------------------------------------------------------------------------------------------
// Limpezas do conteúdo do editor
// ---------------------------------------------------------------------------------------------

function blocoVazio(el: Node | null | undefined): boolean {
  if (!el || el.nodeType !== 1) return false;
  const e = el as Element;
  if (e.tagName !== "P" && e.tagName !== "DIV") return false;
  if (e.querySelector("img, ul, ol, h1, h2, h3, blockquote, li, table")) return false;
  return !(e.textContent || "").replace(/[​ \s]/g, "");
}

/** Junta parágrafos vazios em sequência (colar do Word/Docs) numa quebra só. */
export function recolherBranco(html: string): string {
  const box = document.createElement("div");
  box.replaceChildren(...nosDeHtml(html || ""));
  box.querySelectorAll("p, div").forEach((el) => {
    const dentro = htmlDe(el);
    const juntado = dentro.replace(/(?:<br\s*\/?>\s*){3,}/gi, "<br><br>");
    if (juntado !== dentro) definirHtml(el, juntado);
  });
  let node = box.firstChild;
  while (node) {
    const next: ChildNode | null = node.nextSibling;
    if (blocoVazio(node) && blocoVazio(next)) (node as ChildNode).remove();
    node = next;
  }
  while (blocoVazio(box.firstElementChild)) box.firstElementChild!.remove();
  while (blocoVazio(box.lastElementChild)) box.lastElementChild!.remove();
  return htmlDe(box);
}

/** Colar: só as marcas permitidas, sem imagens, estilos nem scripts. */
export function sanitizarColagem(html: string): string {
  const permitidas = new Set(["P", "DIV", "BR", "B", "STRONG", "I", "EM", "U", "H1", "H2", "H3", "UL", "OL", "LI", "BLOCKQUOTE", "A", "SPAN"]);
  const doc = new DOMParser().parseFromString(String(html || ""), "text/html");
  const limpa = (node: Node): Node | null => {
    if (node.nodeType === 3) return document.createTextNode(node.textContent || "");
    if (node.nodeType !== 1) return null;
    const el = node as Element;
    const tag = el.tagName;
    if (tag === "SCRIPT" || tag === "STYLE" || tag === "META" || tag === "LINK" || tag === "IMG") return null;
    const frag = document.createDocumentFragment();
    [...el.childNodes].forEach((ch) => {
      const c = limpa(ch);
      if (c) frag.appendChild(c);
    });
    if (!permitidas.has(tag)) return frag;
    if (tag === "A") {
      const href = limparHref(el.getAttribute("href") || "");
      if (!href) return frag;
      const a = document.createElement("a");
      a.setAttribute("href", href);
      a.appendChild(frag);
      return a;
    }
    if (tag === "SPAN") {
      const size = el.getAttribute("data-sb-size") || "";
      if (!/^\d+$/.test(size)) return frag;
      const span = document.createElement("span");
      span.setAttribute("data-sb-size", size);
      span.style.fontSize = `${size}px`;
      span.appendChild(frag);
      return span;
    }
    const novo = document.createElement(tag.toLowerCase());
    novo.appendChild(frag);
    return novo;
  };
  const out = document.createElement("div");
  [...doc.body.childNodes].forEach((ch) => {
    const c = limpa(ch);
    if (c) out.appendChild(c);
  });
  return htmlDe(out);
}

/** Texto puro colado vira uma `<div>` por linha (só &, < e > são escapados, como na antiga). */
export function textoParaHtml(text: string): string {
  return String(text || "")
    .replace(/\r\n/g, "\n")
    .split("\n")
    .map((line) => `<div>${escBasico(line) || "<br>"}</div>`)
    .join("");
}

// ---------------------------------------------------------------------------------------------
// Rascunhos (localStorage deste navegador; mesmo formato da tela antiga)
// ---------------------------------------------------------------------------------------------

export interface Foto {
  title: string;
  summary: string;
  content: string;
  category: string;
  tags: string[];
  read_time: string;
  image: string;
  author_name: string;
  author_role: string;
  editingId: string | null;
  editingSid: number | null;
  draftId: string | null;
  featured: boolean;
  at: number;
  label?: string;
}

export function foiMexido(s: Partial<Foto>): boolean {
  return !!(
    (s.title || "").trim() ||
    (s.summary || "").trim() ||
    textoDeHtml(s.content || "") ||
    (s.image || "").trim() ||
    (s.author_name || "").trim() ||
    (s.author_role || "").trim() ||
    (s.tags && s.tags.length)
  );
}

export function lerRascunhos(): Foto[] {
  try {
    const list = JSON.parse(localStorage.getItem(CHAVE_RASCUNHOS) || "[]");
    return Array.isArray(list) ? (list as Foto[]) : [];
  } catch {
    return [];
  }
}

export function lerAutosave(): Foto | null {
  try {
    return JSON.parse(localStorage.getItem(CHAVE_AUTOSAVE) || "null") as Foto | null;
  } catch {
    return null;
  }
}
