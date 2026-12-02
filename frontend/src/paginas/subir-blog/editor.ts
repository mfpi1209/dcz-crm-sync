import { definirHtml, htmlDe, limparHref, recolherBranco, sanitizarColagem, serializarNo, textoParaHtml } from "./regras";

/**
 * Editor de texto do post: porta fiel do editor da tela antiga (`_subir_blog.html`): histórico
 * próprio de desfazer/refazer, listas, citação, títulos, link, tamanho da fonte (A− / A+) e
 * colar limpo. Trabalha direto no DOM de um `contenteditable`, fora do React.
 */

const HIST_MAX = 200;
const PASSOS_FONTE = [12, 14, 16, 18, 22, 28, 36];

export interface CallbacksEditor {
  /** O texto mudou: refaz contagem de palavras e tempo de leitura. */
  contar: () => void;
  /** Pede o salvamento automático do rascunho (espera 800 ms). */
  autosave: () => void;
  /** Qual botão da barra está ligado agora (chaves `cmd:x` e `bloco:x`). */
  barra: (ligados: ReadonlySet<string>) => void;
  /** Aviso de erro da própria barra (link inválido). */
  erro: (texto: string) => void;
}

interface Foto {
  html: string;
  caret: number;
}

const temTexto = (el: Node) => !!(el.textContent || "").replace(/​/g, "").trim();
const vazioBr = (el: Element) => definirHtml(el, "<br>");
const ehBloco = (n: Node | null | undefined, ...tags: string[]) => !!n && n.nodeType === 1 && tags.includes((n as Element).tagName);
const elementoDe = (node: Node | null): Element | null => (node ? (node.nodeType === 1 ? (node as Element) : node.parentElement) : null);

export function criarEditor(ed: HTMLElement, cb: CallbacksEditor) {
  let hist: Foto[] = [];
  let histAt = -1;
  let histLock = false;
  let histTypingAt = 0;
  let histNavAt = 0;
  let histNavDir = "";
  let listaEnterAt = 0;

  const sel = () => window.getSelection();

  function caretOffset(): number {
    const s = sel();
    if (!s || !s.rangeCount || !s.anchorNode || !ed.contains(s.anchorNode)) return 0;
    const pre = s.getRangeAt(0).cloneRange();
    pre.selectNodeContents(ed);
    pre.setEnd(s.getRangeAt(0).startContainer, s.getRangeAt(0).startOffset);
    return pre.toString().length;
  }

  function setCaretOffset(offset: number) {
    const s = sel();
    if (!s) return;
    const walker = document.createTreeWalker(ed, NodeFilter.SHOW_TEXT);
    let resto = Math.max(0, offset || 0);
    let node = walker.nextNode();
    while (node) {
      const len = (node.textContent || "").length;
      if (resto <= len) {
        const r = document.createRange();
        r.setStart(node, resto);
        r.collapse(true);
        s.removeAllRanges();
        s.addRange(r);
        return;
      }
      resto -= len;
      node = walker.nextNode();
    }
    const r = document.createRange();
    r.selectNodeContents(ed);
    r.collapse(false);
    s.removeAllRanges();
    s.addRange(r);
  }

  function pushHist(force: boolean) {
    if (histLock) return;
    const snap: Foto = { html: htmlDe(ed), caret: caretOffset() };
    const now = Date.now();
    if (!force && histAt >= 0 && hist[histAt] && now - histTypingAt < 600) {
      hist[histAt] = snap;
      histTypingAt = now;
      return;
    }
    if (histAt >= 0 && hist[histAt] && hist[histAt].html === snap.html) {
      hist[histAt].caret = snap.caret;
      if (force) histTypingAt = 0;
      return;
    }
    hist = hist.slice(0, histAt + 1);
    hist.push(snap);
    if (hist.length > HIST_MAX) hist.shift();
    histAt = hist.length - 1;
    histTypingAt = force ? 0 : now;
  }

  function aplicarHist(snap: Foto) {
    histLock = true;
    definirHtml(ed, snap.html);
    ed.focus();
    try {
      setCaretOffset(snap.caret || 0);
    } catch {
      /* caret fora do texto */
    }
    histLock = false;
    cb.contar();
    sincronizar();
  }

  function resetHist() {
    hist = [{ html: htmlDe(ed), caret: 0 }];
    histAt = 0;
    histTypingAt = 0;
  }

  function navegaHist(dir: string) {
    const now = Date.now();
    if (histNavDir === dir && now - histNavAt < 40) return false;
    histNavAt = now;
    histNavDir = dir;
    return true;
  }

  function desfazer() {
    if (!navegaHist("u")) return;
    if (histAt <= 0) return;
    histAt -= 1;
    aplicarHist(hist[histAt]);
    cb.autosave();
  }

  function refazer() {
    if (!navegaHist("r")) return;
    if (histAt >= hist.length - 1) return;
    histAt += 1;
    aplicarHist(hist[histAt]);
    cb.autosave();
  }

  // --- fonte -------------------------------------------------------------------------------

  function fonteMaisProxima(px: number) {
    let melhor = 16;
    let dist = 1e9;
    PASSOS_FONTE.forEach((s) => {
      const d = Math.abs(s - px);
      if (d < dist) {
        dist = d;
        melhor = s;
      }
    });
    return melhor;
  }

  function passoFonte(dir: number) {
    const s = sel();
    if (!s || !s.rangeCount) return;
    const salvo = s.getRangeAt(0).cloneRange();
    ed.focus();
    s.removeAllRanges();
    s.addRange(salvo);
    const range = s.getRangeAt(0);
    const node = range.startContainer;
    const el = node.nodeType === 1 ? (node as Element) : node.parentElement;
    const computed = parseFloat(window.getComputedStyle(el || ed).fontSize) || 16;
    const cur = fonteMaisProxima(computed);
    let idx = PASSOS_FONTE.indexOf(cur);
    if (idx < 0) idx = PASSOS_FONTE.indexOf(16);
    const next = PASSOS_FONTE[Math.max(0, Math.min(PASSOS_FONTE.length - 1, idx + dir))];
    if (next === cur) return;
    const pinta = (span: HTMLElement) => {
      span.setAttribute("data-sb-size", String(next));
      span.style.fontSize = `${next}px`;
    };
    const desembrulha = (n: Element) => {
      const parent = n.parentNode!;
      while (n.firstChild) parent.insertBefore(n.firstChild, n);
      parent.removeChild(n);
    };
    pushHist(true);
    const startEl = range.startContainer.nodeType === 1 ? (range.startContainer as Element) : range.startContainer.parentElement;
    const host = startEl && startEl.closest ? (startEl.closest("[data-sb-size]") as HTMLElement | null) : null;
    if (!range.collapsed && host && ed.contains(host)) {
      const selecionado = range.toString().replace(/​/g, "");
      const tudo = (host.textContent || "").replace(/​/g, "");
      if (selecionado && selecionado === tudo) {
        pinta(host);
        [...host.querySelectorAll("[data-sb-size]")].forEach(desembrulha);
        const r = document.createRange();
        r.selectNodeContents(host);
        s.removeAllRanges();
        s.addRange(r);
        pushHist(true);
        cb.contar();
        cb.autosave();
        return;
      }
    }
    if (range.collapsed) {
      const h = el && el.closest ? (el.closest("[data-sb-size]") as HTMLElement | null) : null;
      const soMarca = h && !(h.textContent || "").replace(/​/g, "").trim();
      if (h && soMarca) {
        pinta(h);
      } else {
        const span = document.createElement("span");
        pinta(span);
        span.appendChild(document.createTextNode("​"));
        range.insertNode(span);
        const r = document.createRange();
        r.setStart(span.firstChild!, 1);
        r.collapse(true);
        s.removeAllRanges();
        s.addRange(r);
      }
    } else {
      const span = document.createElement("span");
      pinta(span);
      const frag = range.extractContents();
      const tmp = document.createElement("div");
      tmp.appendChild(frag);
      tmp.querySelectorAll("[data-sb-size]").forEach(desembrulha);
      while (tmp.firstChild) span.appendChild(tmp.firstChild);
      range.insertNode(span);
      const r = document.createRange();
      r.selectNodeContents(span);
      s.removeAllRanges();
      s.addRange(r);
    }
    pushHist(true);
    cb.contar();
    cb.autosave();
  }

  // --- barra -------------------------------------------------------------------------------

  const CMDS = ["bold", "italic", "underline", "insertUnorderedList", "insertOrderedList", "createLink"];
  const BLOCOS = ["h1", "h2", "blockquote"];

  function sincronizar() {
    const s = sel();
    const dentro = !!(s && s.anchorNode && ed.contains(s.anchorNode));
    const ligados = new Set<string>();
    if (dentro && s && s.anchorNode) {
      const node = s.anchorNode;
      const base = node.nodeType === 1 ? (node as Element) : node.parentElement;
      for (const cmd of CMDS) {
        try {
          if (cmd === "createLink") {
            if (base && base.closest && base.closest("a")) ligados.add(`cmd:${cmd}`);
          } else if (document.queryCommandState(cmd)) ligados.add(`cmd:${cmd}`);
        } catch {
          /* comando sem suporte */
        }
      }
      for (const bloco of BLOCOS) {
        try {
          const v = String(document.queryCommandValue("formatBlock") || "").toLowerCase().replace(/[<>]/g, "");
          const tag = base && base.closest ? base.closest("h1, h2, h3, blockquote") : null;
          if (v === bloco || (tag && tag.tagName.toLowerCase() === bloco)) ligados.add(`bloco:${bloco}`);
        } catch {
          /* comando sem suporte */
        }
      }
    }
    cb.barra(ligados);
  }

  // --- listas ------------------------------------------------------------------------------

  function liPedacos(li: Element): string[] {
    const nodes = [...li.childNodes];
    const temQuebra = nodes.some((n) => ehBloco(n, "DIV", "P", "BR"));
    if (!temQuebra) return [htmlDe(li)];
    const pedacos: string[] = [];
    let buf = "";
    const solta = () => {
      if (buf.trim()) pedacos.push(buf);
      buf = "";
    };
    nodes.forEach((n) => {
      if (ehBloco(n, "DIV", "P", "BR")) {
        solta();
        if ((n as Element).tagName !== "BR") pedacos.push(htmlDe(n));
      } else {
        buf += serializarNo(n);
      }
    });
    solta();
    return pedacos.length ? pedacos : [""];
  }

  function normalizaLista(list: Element) {
    [...list.querySelectorAll(":scope > li")].forEach((li) => {
      const pedacos = liPedacos(li);
      if (pedacos.length <= 1) return;
      const frag = document.createDocumentFragment();
      pedacos.forEach((html) => {
        const item = document.createElement("li");
        definirHtml(item, html.trim() || "<br>");
        frag.appendChild(item);
      });
      li.replaceWith(frag);
    });
  }

  function blocoDoCaret(): Node | null {
    const s = sel();
    let node = s ? s.anchorNode : null;
    if (!node || !ed.contains(node) || node === ed) return null;
    while (node.parentNode && node.parentNode !== ed) node = node.parentNode;
    return node;
  }

  function blocosParaLista(): Node[] {
    const range = sel()!.getRangeAt(0);
    if (range.collapsed) {
      const bloco = blocoDoCaret();
      return bloco ? [bloco] : [];
    }
    return [...ed.childNodes].filter((child) => {
      if (child.nodeType === 3 && !(child.textContent || "").trim()) return false;
      try {
        return range.intersectsNode(child);
      } catch {
        return false;
      }
    });
  }

  function caretNaLinhaDoItem(li: Element): boolean {
    const s = sel();
    if (!s || !s.rangeCount || !s.anchorNode || !li.contains(s.anchorNode)) return false;
    const caret = s.getRangeAt(0);
    const antes = document.createRange();
    antes.selectNodeContents(li);
    antes.setEnd(caret.startContainer, caret.startOffset);
    const sonda = document.createElement("div");
    sonda.appendChild(antes.cloneContents());
    return !sonda.querySelector("br, div, p");
  }

  function focoNoFim(el: Node) {
    const s = sel()!;
    const r = document.createRange();
    r.selectNodeContents(el);
    r.collapse(false);
    s.removeAllRanges();
    s.addRange(r);
  }

  function divComCaret(div: Element) {
    const s = sel()!;
    const r = document.createRange();
    r.setStart(div, 0);
    r.collapse(true);
    s.removeAllRanges();
    s.addRange(r);
  }

  function divDaCauda(tail: DocumentFragment): HTMLElement {
    const div = document.createElement("div");
    if (!temTexto(tail)) vazioBr(div);
    else div.appendChild(tail);
    return div;
  }

  function dividirDepoisDoCaret(li: Element) {
    const s = sel()!;
    const caret = s.getRangeAt(0);
    const cauda = document.createRange();
    cauda.setStart(caret.startContainer, caret.startOffset);
    cauda.setEnd(li, li.childNodes.length);
    const tail = cauda.extractContents();
    while (li.lastChild && ehBloco(li.lastChild, "BR")) li.removeChild(li.lastChild);
    if (!temTexto(li)) vazioBr(li);
    while (tail.firstChild && ehBloco(tail.firstChild, "BR")) tail.removeChild(tail.firstChild);
    const div = divDaCauda(tail);
    const list = li.parentElement!;
    const rest = document.createElement(list.tagName.toLowerCase());
    let n = li.nextElementSibling;
    while (n) {
      const next = n.nextElementSibling;
      if (n.tagName === "LI") rest.appendChild(n);
      n = next;
    }
    list.after(div);
    if (rest.childNodes.length) div.after(rest);
    divComCaret(div);
  }

  function lisSelecionados(list: Element): Element[] {
    const s = sel()!;
    const range = s.getRangeAt(0);
    const lis = [...list.children].filter((el) => el.tagName === "LI");
    if (!range.collapsed) {
      const hit = lis.filter((li) => {
        try {
          return range.intersectsNode(li);
        } catch {
          return false;
        }
      });
      if (hit.length) return hit;
    }
    const el = elementoDe(s.anchorNode);
    const li = el && el.closest ? el.closest("li") : null;
    return li && list.contains(li) ? [li] : [];
  }

  function tirarDaLista(lis: Element[]) {
    if (!lis.length) return;
    const list = lis[0].parentElement!;
    const tag = list.tagName.toLowerCase();
    const selecionados = new Set(lis);
    const frag = document.createDocumentFragment();
    let balde: HTMLElement | null = null;
    let foco: HTMLElement | null = null;
    const solta = () => {
      if (balde && balde.childNodes.length) frag.appendChild(balde);
      balde = null;
    };
    [...list.children].forEach((child) => {
      if (child.tagName !== "LI") return;
      if (selecionados.has(child)) {
        solta();
        const div = document.createElement("div");
        definirHtml(div, htmlDe(child) || "<br>");
        frag.appendChild(div);
        if (!foco) foco = div;
      } else {
        if (!balde) balde = document.createElement(tag);
        balde.appendChild(child);
      }
    });
    solta();
    list.replaceWith(frag);
    if (foco) focoNoFim(foco);
  }

  function trocarTipoDosItens(lis: Element[], tag: string) {
    if (!lis.length) return;
    const list = lis[0].parentElement!;
    const velha = list.tagName.toLowerCase();
    const selecionados = new Set(lis);
    const frag = document.createDocumentFragment();
    let balde: HTMLElement | null = null;
    let baldeTag = "";
    let foco: Element | null = null;
    const solta = () => {
      if (balde && balde.childNodes.length) frag.appendChild(balde);
      balde = null;
      baldeTag = "";
    };
    [...list.children].forEach((child) => {
      if (child.tagName !== "LI") return;
      const quer = selecionados.has(child) ? tag : velha;
      if (baldeTag !== quer) {
        solta();
        balde = document.createElement(quer);
        baldeTag = quer;
      }
      balde!.appendChild(child);
      if (selecionados.has(child) && !foco) foco = child;
    });
    solta();
    list.replaceWith(frag);
    if (foco) focoNoFim(foco);
  }

  function marcarCaret() {
    const mark = document.createElement("span");
    mark.id = "sb-caret";
    sel()!.getRangeAt(0).insertNode(mark);
    return mark;
  }

  function restaurarCaret() {
    const caret = ed.querySelector("#sb-caret");
    if (!caret) return;
    const s = sel()!;
    const r = document.createRange();
    r.setStartAfter(caret);
    r.collapse(true);
    caret.remove();
    s.removeAllRanges();
    s.addRange(r);
  }

  const listaPrecisaReparo = (list: Element) => [...list.children].some((el) => el.tagName !== "LI" || liPedacos(el).length > 1);

  function repararLista(list: Element) {
    [...list.childNodes].forEach((node) => {
      if (node.nodeType !== 1) return;
      const e = node as Element;
      if (e.tagName === "DIV" || e.tagName === "P") {
        const item = document.createElement("li");
        definirHtml(item, htmlDe(e) || "<br>");
        e.replaceWith(item);
      }
    });
    normalizaLista(list);
  }

  function alternarLista(tag: string) {
    const s = sel();
    if (!s || !s.rangeCount) return;
    const salvo = s.getRangeAt(0).cloneRange();
    ed.focus();
    s.removeAllRanges();
    s.addRange(salvo);
    const el = elementoDe(s.anchorNode);
    const list = el && el.closest ? el.closest("ol, ul") : null;
    const liAtual = el && el.closest ? el.closest("li") : null;
    if (list && ed.contains(list) && liAtual && list.contains(liAtual) && !caretNaLinhaDoItem(liAtual)) {
      dividirDepoisDoCaret(liAtual);
      cb.contar();
      sincronizar();
      return;
    }
    if (list && ed.contains(list)) {
      if (listaPrecisaReparo(list)) {
        marcarCaret();
        repararLista(list);
        restaurarCaret();
      }
      const itens = lisSelecionados(list);
      if (list.tagName.toLowerCase() !== tag) trocarTipoDosItens(itens, tag);
      else tirarDaLista(itens);
      cb.contar();
      sincronizar();
      return;
    }
    const blocos = blocosParaLista();
    const listEl = document.createElement(tag);
    const pedacos: string[] = [];
    (blocos.length ? blocos : [null]).forEach((bloco) => {
      if (!bloco) {
        pedacos.push("");
        return;
      }
      if (bloco.nodeType === 1 && ehBloco(bloco, "OL", "UL")) {
        [...(bloco as Element).children].forEach((li) => {
          if (li.tagName === "LI") pedacos.push(htmlDe(li));
        });
        return;
      }
      pedacos.push(bloco.nodeType === 1 ? htmlDe(bloco) || "" : serializarNo(bloco));
    });
    const itens = pedacos.map((p) => String(p).trim()).filter((p) => p && p !== "<br>");
    (itens.length ? itens : [""]).forEach((html) => {
      const li = document.createElement("li");
      definirHtml(li, html || "<br>");
      listEl.appendChild(li);
    });
    if (blocos.length) {
      (blocos[0] as ChildNode).before(listEl);
      blocos.forEach((b) => (b as ChildNode).remove());
    } else {
      ed.appendChild(listEl);
    }
    const caret = listEl.querySelector("li:last-child");
    if (caret) focoNoFim(caret);
    cb.contar();
    sincronizar();
  }

  function sairDaLista(li: Element) {
    const list = li.parentElement!;
    const tag = list.tagName.toLowerCase();
    const div = document.createElement("div");
    vazioBr(div);
    const rest = document.createElement(tag);
    let n = li.nextElementSibling;
    while (n) {
      const next = n.nextElementSibling;
      if (n.tagName === "LI") rest.appendChild(n);
      n = next;
    }
    li.remove();
    if (!list.querySelector("li")) list.replaceWith(div);
    else list.after(div);
    if (rest.childNodes.length) div.after(rest);
    divComCaret(div);
  }

  function listaAtual(): Element | null {
    const s = sel();
    if (!s || !s.rangeCount) return null;
    const el = elementoDe(s.anchorNode);
    const list = el && el.closest ? el.closest("ol, ul") : null;
    return list && ed.contains(list) ? list : null;
  }

  function novoItemDeLista(): boolean {
    const list = listaAtual();
    if (!list) return false;
    const s = sel()!;
    const el = elementoDe(s.anchorNode);
    let li: Element | null = el && el.closest ? el.closest("li") : null;
    if (!li || !list.contains(li)) {
      li = list.querySelector("li") || list;
    }
    if (li.tagName === "LI" && !temTexto(li)) {
      sairDaLista(li);
      cb.contar();
      return true;
    }
    marcarCaret();
    repararLista(list);
    const caret = ed.querySelector("#sb-caret");
    const host = caret && caret.closest ? caret.closest("li") : null;
    if (!host || !caret) {
      restaurarCaret();
      return true;
    }
    const range = document.createRange();
    range.setStartAfter(caret);
    range.setEnd(host, host.childNodes.length);
    const tail = range.extractContents();
    caret.remove();
    const next = document.createElement("li");
    if (!temTexto(tail)) vazioBr(next);
    else next.appendChild(tail);
    if (!temTexto(host)) vazioBr(host);
    host.after(next);
    divComCaret(next);
    cb.contar();
    return true;
  }

  function consertarListaNoInput() {
    if (histLock) return;
    const list = listaAtual();
    if (!list || !listaPrecisaReparo(list)) return;
    if (!sel()!.rangeCount) return;
    marcarCaret();
    repararLista(list);
    restaurarCaret();
  }

  // --- comandos da barra -------------------------------------------------------------------

  function fmt(cmd: string) {
    pushHist(true);
    if (cmd === "insertOrderedList" || cmd === "insertUnorderedList") {
      alternarLista(cmd === "insertOrderedList" ? "ol" : "ul");
      pushHist(true);
      cb.autosave();
      return;
    }
    ed.focus();
    document.execCommand(cmd, false, undefined);
    cb.contar();
    sincronizar();
    pushHist(true);
    cb.autosave();
  }

  function dividirCitacaoDepoisDoCaret(quote: Element) {
    const s = sel()!;
    const caret = s.getRangeAt(0);
    const cauda = document.createRange();
    cauda.setStart(caret.startContainer, caret.startOffset);
    cauda.setEnd(quote, quote.childNodes.length);
    const tail = cauda.extractContents();
    while (quote.lastChild && ehBloco(quote.lastChild, "BR")) quote.removeChild(quote.lastChild);
    if (!temTexto(quote)) vazioBr(quote);
    while (tail.firstChild && ehBloco(tail.firstChild, "BR")) tail.removeChild(tail.firstChild);
    const div = divDaCauda(tail);
    quote.after(div);
    divComCaret(div);
  }

  function tirarLinhaDaCitacao(quote: Element) {
    const div = document.createElement("div");
    if (!quote.querySelector("br, div, p")) {
      definirHtml(div, htmlDe(quote) || "<br>");
      quote.replaceWith(div);
      focoNoFim(div);
      return;
    }
    while (quote.firstChild && !ehBloco(quote.firstChild, "BR", "DIV", "P")) {
      div.appendChild(quote.firstChild);
    }
    if (quote.firstChild && ehBloco(quote.firstChild, "BR")) quote.removeChild(quote.firstChild);
    if (!div.childNodes.length) vazioBr(div);
    quote.before(div);
    if (!temTexto(quote)) quote.remove();
    focoNoFim(div);
  }

  function fmtBloco(tag: string) {
    const s = sel()!;
    if (s.rangeCount) {
      const salvo = s.getRangeAt(0).cloneRange();
      ed.focus();
      s.removeAllRanges();
      s.addRange(salvo);
    } else {
      ed.focus();
    }
    pushHist(true);
    if (tag === "blockquote") {
      const el = elementoDe(s.anchorNode);
      const quote = el && el.closest ? el.closest("blockquote") : null;
      if (quote && ed.contains(quote)) {
        if (caretNaLinhaDoItem(quote)) tirarLinhaDaCitacao(quote);
        else dividirCitacaoDepoisDoCaret(quote);
        cb.contar();
        sincronizar();
        pushHist(true);
        cb.autosave();
        return;
      }
    }
    document.execCommand("formatBlock", false, tag);
    const aplicado = String(document.queryCommandValue("formatBlock") || "").toLowerCase();
    if (aplicado.indexOf(tag) === -1) document.execCommand("formatBlock", false, `<${tag}>`);
    cb.contar();
    sincronizar();
    pushHist(true);
    cb.autosave();
  }

  function fmtLink() {
    ed.focus();
    const s = sel();
    let existente = "https://";
    if (s && s.anchorNode) {
      const el = elementoDe(s.anchorNode);
      const a = el && el.closest ? el.closest("a") : null;
      if (a && ed.contains(a) && a.getAttribute("href")) existente = a.getAttribute("href")!;
    }
    const url = window.prompt("URL do link:", existente);
    if (!url) return;
    const href = limparHref(url);
    if (!href) {
      cb.erro("Use um link que comece com http://, https:// ou mailto:.");
      return;
    }
    pushHist(true);
    document.execCommand("createLink", false, href);
    sincronizar();
    pushHist(true);
    cb.autosave();
  }

  // --- eventos do editor -------------------------------------------------------------------

  function aoTeclar(e: KeyboardEvent) {
    const mod = e.ctrlKey || e.metaKey;
    if (mod && !e.altKey && (e.key === "z" || e.key === "Z")) {
      e.preventDefault();
      if (e.shiftKey) refazer();
      else desfazer();
      return;
    }
    if (mod && !e.shiftKey && !e.altKey && (e.key === "y" || e.key === "Y")) {
      e.preventDefault();
      refazer();
      return;
    }
    if (mod && !e.shiftKey && !e.altKey && (e.key === "k" || e.key === "K")) {
      e.preventDefault();
      fmtLink();
      return;
    }
    if (mod && e.altKey && !e.shiftKey && (e.key === "1" || e.key === "2")) {
      e.preventDefault();
      fmtBloco(e.key === "1" ? "h1" : "h2");
      return;
    }
    if (mod && e.shiftKey && !e.altKey && (e.code === "Digit8" || e.key === "8" || e.key === "*")) {
      e.preventDefault();
      fmt("insertUnorderedList");
      return;
    }
    if (mod && e.shiftKey && !e.altKey && (e.code === "Digit7" || e.key === "7" || e.key === "&")) {
      e.preventDefault();
      fmt("insertOrderedList");
      return;
    }
    if (mod && !e.shiftKey && !e.altKey && (e.key === "[" || e.key === "]")) {
      e.preventDefault();
      passoFonte(e.key === "]" ? 1 : -1);
      return;
    }
    if (e.key !== "Enter" || e.shiftKey || !listaAtual()) return;
    e.preventDefault();
    enterNaLista();
  }

  function enterNaLista() {
    if (Date.now() - listaEnterAt < 80) return;
    listaEnterAt = Date.now();
    pushHist(true);
    novoItemDeLista();
    pushHist(true);
    cb.autosave();
  }

  function aoAntesDoInput(e: Event) {
    const tipo = (e as InputEvent).inputType;
    if (tipo === "historyUndo") {
      e.preventDefault();
      desfazer();
      return;
    }
    if (tipo === "historyRedo") {
      e.preventDefault();
      refazer();
      return;
    }
    if (tipo !== "insertParagraph" || !listaAtual()) return;
    e.preventDefault();
    enterNaLista();
  }

  function aoColar(e: ClipboardEvent) {
    e.preventDefault();
    const cd = e.clipboardData;
    if (!cd) return;
    const rawHtml = cd.getData("text/html");
    const rawText = cd.getData("text/plain");
    let limpo = rawHtml ? sanitizarColagem(rawHtml) : textoParaHtml(rawText);
    limpo = recolherBranco(limpo);
    if (!limpo) return;
    pushHist(true);
    ed.focus();
    document.execCommand("insertHTML", false, limpo);
    pushHist(true);
    cb.contar();
    cb.autosave();
  }

  function aoInput() {
    if (histLock) return;
    consertarListaNoInput();
    pushHist(false);
  }

  const aoMudarSelecao = () => {
    if (document.activeElement === ed) sincronizar();
  };

  ed.addEventListener("keydown", aoTeclar, true);
  ed.addEventListener("beforeinput", aoAntesDoInput);
  ed.addEventListener("paste", aoColar);
  ed.addEventListener("input", aoInput);
  document.addEventListener("selectionchange", aoMudarSelecao);
  resetHist();

  return {
    desfazer,
    refazer,
    fmt,
    fmtBloco,
    fmtLink,
    passoFonte,
    sincronizar,
    resetHist,
    destruir() {
      ed.removeEventListener("keydown", aoTeclar, true);
      ed.removeEventListener("beforeinput", aoAntesDoInput);
      ed.removeEventListener("paste", aoColar);
      ed.removeEventListener("input", aoInput);
      document.removeEventListener("selectionchange", aoMudarSelecao);
    },
  };
}

export type ControladorEditor = ReturnType<typeof criarEditor>;
