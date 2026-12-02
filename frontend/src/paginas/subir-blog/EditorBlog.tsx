import { forwardRef, useEffect, useImperativeHandle, useRef, useState } from "react";
import { criarEditor, type ControladorEditor } from "./editor";
import { definirHtml, htmlDe, recolherBranco, textoVisivel } from "./regras";

export interface EditorHandle {
  /** HTML recolhido (parágrafos vazios juntados) e sem espaços nas pontas: o `content` que vai ao servidor. */
  htmlRecolhido: () => string;
  /** HTML como está no editor (rascunhos). */
  htmlBruto: () => string;
  /** Texto como o usuário vê, sem o caractere de largura zero. */
  texto: () => string;
  /** Troca o conteúdo e zera o desfazer/refazer. */
  definir: (html: string, recolher: boolean) => void;
}

interface Props {
  aoContar: () => void;
  aoAutosave: () => void;
  aoErro: (texto: string) => void;
}

interface Botao {
  chave: string;
  titulo: string;
  rotulo?: string;
  icone?: string;
  negrito?: boolean;
  acao: (c: ControladorEditor) => void;
}

const SEP = "sep";
const BARRA: (Botao | typeof SEP)[] = [
  { chave: "desfazer", titulo: "Desfazer (Ctrl+Z)", icone: "undo", acao: (c) => c.desfazer() },
  { chave: "refazer", titulo: "Refazer (Ctrl+Y)", icone: "redo", acao: (c) => c.refazer() },
  SEP,
  { chave: "cmd:bold", titulo: "Negrito (Ctrl+B)", rotulo: "B", acao: (c) => c.fmt("bold") },
  { chave: "cmd:italic", titulo: "Itálico (Ctrl+I)", rotulo: "I", acao: (c) => c.fmt("italic") },
  { chave: "cmd:underline", titulo: "Sublinhado (Ctrl+U)", rotulo: "U", acao: (c) => c.fmt("underline") },
  SEP,
  { chave: "bloco:h1", titulo: "Título (Ctrl+Alt+1)", rotulo: "H1", acao: (c) => c.fmtBloco("h1") },
  { chave: "bloco:h2", titulo: "Subtítulo (Ctrl+Alt+2)", rotulo: "H2", acao: (c) => c.fmtBloco("h2") },
  SEP,
  { chave: "cmd:insertUnorderedList", titulo: "Tópicos (Ctrl+Shift+8)", icone: "format_list_bulleted", acao: (c) => c.fmt("insertUnorderedList") },
  { chave: "cmd:insertOrderedList", titulo: "Lista numerada (Ctrl+Shift+7)", icone: "format_list_numbered", acao: (c) => c.fmt("insertOrderedList") },
  { chave: "bloco:blockquote", titulo: "Citação", icone: "format_quote", acao: (c) => c.fmtBloco("blockquote") },
  { chave: "cmd:createLink", titulo: "Link (Ctrl+K)", icone: "link", acao: (c) => c.fmtLink() },
  SEP,
  { chave: "fonte-", titulo: "Diminuir fonte (Ctrl+[)", rotulo: "A−", acao: (c) => c.passoFonte(-1) },
  { chave: "fonte+", titulo: "Aumentar fonte (Ctrl+])", rotulo: "A+", acao: (c) => c.passoFonte(1) },
];

/** Barra e área de texto do post. O texto vive no DOM (contenteditable); o React não renderiza dentro dele. */
export const EditorBlog = forwardRef<EditorHandle, Props>(function EditorBlog({ aoContar, aoAutosave, aoErro }, ref) {
  const area = useRef<HTMLDivElement>(null);
  const ctrl = useRef<ControladorEditor | null>(null);
  const [ligados, setLigados] = useState<ReadonlySet<string>>(new Set());
  const cbs = useRef({ aoContar, aoAutosave, aoErro });
  cbs.current = { aoContar, aoAutosave, aoErro };

  useEffect(() => {
    const ed = area.current;
    if (!ed) return;
    const c = criarEditor(ed, {
      contar: () => cbs.current.aoContar(),
      autosave: () => cbs.current.aoAutosave(),
      barra: setLigados,
      erro: (t) => cbs.current.aoErro(t),
    });
    ctrl.current = c;
    return () => {
      c.destruir();
      ctrl.current = null;
    };
  }, []);

  useImperativeHandle(ref, () => ({
    htmlRecolhido: () => recolherBranco(htmlDe(area.current!)).trim(),
    htmlBruto: () => htmlDe(area.current!),
    texto: () => textoVisivel(area.current!).replace(/​/g, "").trim(),
    definir: (html, recolher) => {
      definirHtml(area.current!, recolher ? recolherBranco(html || "") : html || "");
      ctrl.current?.resetHist();
    },
  }));

  return (
    <div className="editor-blog-caixa">
      <div className="editor-blog-barra" role="toolbar" aria-label="Formatação do texto" onMouseDown={(e) => e.preventDefault()}>
        {BARRA.map((b, i) =>
          b === SEP ? (
            <span key={`s${i}`} className="editor-blog-sep" aria-hidden />
          ) : (
            <button
              key={b.chave}
              type="button"
              className="editor-blog-botao"
              title={b.titulo}
              aria-label={b.titulo}
              aria-pressed={ligados.has(b.chave)}
              onClick={() => ctrl.current && b.acao(ctrl.current)}
            >
              {b.icone ? <span className="material-symbols-outlined" aria-hidden>{b.icone}</span> : b.rotulo}
            </button>
          ),
        )}
      </div>
      <div
        ref={area}
        className="editor-blog"
        contentEditable
        suppressContentEditableWarning
        role="textbox"
        aria-multiline="true"
        aria-label="Conteúdo"
        data-placeholder="Escreva o artigo. Use a barra acima para negrito, itálico, tópicos..."
        onInput={() => {
          cbs.current.aoContar();
          cbs.current.aoAutosave();
        }}
        onKeyUp={() => ctrl.current?.sincronizar()}
        onMouseUp={() => ctrl.current?.sincronizar()}
      />
    </div>
  );
});
