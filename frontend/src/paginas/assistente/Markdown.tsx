import { type ReactNode, useState } from "react";

/**
 * Markdown seguro para as respostas do assistente: vira elementos React (nunca HTML cru,
 * nunca `dangerouslySetInnerHTML`). Suporta títulos, parágrafos, negrito, itálico, código,
 * blocos de código (com botão Copiar, usado nas mensagens sugeridas), listas, citações,
 * tabelas e links. Link só http(s) ou do próprio painel (/app/..., /#...).
 */

export function linkSeguro(url: string): string | null {
  const u = url.trim();
  if (/^https?:\/\/[^\s]+$/i.test(u)) return u;
  if (/^\/(app\/|#)[^\s]*$/.test(u)) return u;
  return null;
}

function Copiar({ texto, rotulo = "Copiar" }: { texto: string; rotulo?: string }) {
  const [ok, setOk] = useState(false);
  return (
    <button
      type="button"
      className="botao-texto !py-1 !px-2 text-xs"
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(texto);
          setOk(true);
          setTimeout(() => setOk(false), 1500);
        } catch {
          setOk(false);
        }
      }}
    >
      <span className="material-symbols-outlined text-[16px]" aria-hidden>{ok ? "check" : "content_copy"}</span>
      {ok ? "Copiado" : rotulo}
    </button>
  );
}

export { Copiar };

const INLINE = /(`[^`]+`)|(\*\*[^*]+\*\*)|(\*[^*\s][^*]*\*)|(\[[^\]]+\]\([^)\s]+\))|(https?:\/\/[^\s)<>]+)/g;

export function inline(texto: string, chave = "i"): ReactNode[] {
  const out: ReactNode[] = [];
  let ultimo = 0;
  let m: RegExpExecArray | null;
  let n = 0;
  // regex local: a chamada recursiva (negrito dentro de link etc.) não mexe no lastIndex desta
  const re = new RegExp(INLINE.source, "g");
  while ((m = re.exec(texto))) {
    if (m.index > ultimo) out.push(texto.slice(ultimo, m.index));
    const k = `${chave}-${n++}`;
    const s = m[0];
    if (m[1]) out.push(<code key={k} className="md-codigo">{s.slice(1, -1)}</code>);
    else if (m[2]) out.push(<strong key={k}>{inline(s.slice(2, -2), k)}</strong>);
    else if (m[3]) out.push(<em key={k}>{inline(s.slice(1, -1), k)}</em>);
    else if (m[4]) {
      const fim = s.indexOf("](");
      const rotulo = s.slice(1, fim);
      const url = linkSeguro(s.slice(fim + 2, -1));
      out.push(url ? <Link key={k} href={url}>{rotulo}</Link> : <span key={k}>{rotulo}</span>);
    } else if (m[5]) {
      const url = linkSeguro(s);
      out.push(url ? <Link key={k} href={url}>{s}</Link> : s);
    }
    ultimo = m.index + s.length;
  }
  if (ultimo < texto.length) out.push(texto.slice(ultimo));
  return out;
}

function Link({ href, children }: { href: string; children: ReactNode }) {
  const externo = /^https?:/i.test(href);
  return (
    <a
      href={href}
      className="md-link"
      {...(externo ? { target: "_blank", rel: "noopener noreferrer nofollow" } : {})}
    >
      {children}
    </a>
  );
}

function celulas(linha: string): string[] {
  return linha.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim());
}

const SEPARADOR = /^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)*\|?\s*$/;

export function Markdown({ texto }: { texto: string }) {
  const linhas = (texto || "").replace(/\r\n/g, "\n").split("\n");
  const blocos: ReactNode[] = [];
  let i = 0;
  let k = 0;
  while (i < linhas.length) {
    const l = linhas[i];
    const chave = `b${k++}`;
    if (/^```/.test(l)) {
      const corpo: string[] = [];
      i++;
      while (i < linhas.length && !/^```/.test(linhas[i])) corpo.push(linhas[i++]);
      i++;
      const conteudo = corpo.join("\n");
      blocos.push(
        <div key={chave} className="md-bloco">
          <div className="flex justify-end mb-1">
            <Copiar texto={conteudo} rotulo="Copiar mensagem" />
          </div>
          <pre className="whitespace-pre-wrap break-words">{conteudo}</pre>
        </div>,
      );
      continue;
    }
    const titulo = /^(#{1,4})\s+(.*)$/.exec(l);
    if (titulo) {
      const nivel = titulo[1].length;
      const cls = nivel <= 2 ? "text-base font-headline font-bold mt-3" : "text-sm font-bold mt-2";
      blocos.push(<p key={chave} role="heading" aria-level={nivel + 2} className={cls}>{inline(titulo[2], chave)}</p>);
      i++;
      continue;
    }
    if (l.includes("|") && i + 1 < linhas.length && SEPARADOR.test(linhas[i + 1])) {
      const cab = celulas(l);
      i += 2;
      const corpo: string[][] = [];
      while (i < linhas.length && linhas[i].includes("|") && linhas[i].trim()) corpo.push(celulas(linhas[i++]));
      blocos.push(
        <div key={chave} className="overflow-x-auto my-2 cartao !rounded-xl">
          <table className="tabela-cartao">
            <thead>
              <tr>{cab.map((c, j) => <th key={j} className="text-left">{inline(c, `${chave}h${j}`)}</th>)}</tr>
            </thead>
            <tbody>
              {corpo.map((row, r) => (
                <tr key={r}>{cab.map((_, j) => <td key={j}>{inline(row[j] ?? "", `${chave}c${r}-${j}`)}</td>)}</tr>
              ))}
            </tbody>
          </table>
        </div>,
      );
      continue;
    }
    if (/^\s*([-*+]|\d+[.)])\s+/.test(l)) {
      const ordenada = /^\s*\d+[.)]/.test(l);
      const itens: string[] = [];
      while (i < linhas.length && /^\s*([-*+]|\d+[.)])\s+/.test(linhas[i])) {
        itens.push(linhas[i].replace(/^\s*([-*+]|\d+[.)])\s+/, ""));
        i++;
      }
      const Lista = ordenada ? "ol" : "ul";
      blocos.push(
        <Lista key={chave} className={`${ordenada ? "list-decimal" : "list-disc"} pl-5 my-1 space-y-0.5`}>
          {itens.map((it, j) => <li key={j}>{inline(it, `${chave}l${j}`)}</li>)}
        </Lista>,
      );
      continue;
    }
    if (/^>\s?/.test(l)) {
      const cit: string[] = [];
      while (i < linhas.length && /^>\s?/.test(linhas[i])) cit.push(linhas[i++].replace(/^>\s?/, ""));
      blocos.push(<blockquote key={chave} className="md-citacao">{inline(cit.join(" "), chave)}</blockquote>);
      continue;
    }
    if (!l.trim()) {
      i++;
      continue;
    }
    const par: string[] = [];
    while (i < linhas.length && linhas[i].trim() && !/^(```|#{1,4}\s|>|\s*([-*+]|\d+[.)])\s)/.test(linhas[i])) {
      if (linhas[i].includes("|") && i + 1 < linhas.length && SEPARADOR.test(linhas[i + 1])) break;
      par.push(linhas[i++]);
    }
    if (!par.length) {
      blocos.push(<p key={chave} className="my-1.5">{inline(linhas[i++], chave)}</p>);
      continue;
    }
    blocos.push(
      <p key={chave} className="my-1.5">
        {par.map((p, j) => (
          <span key={j}>
            {j > 0 && <br />}
            {inline(p, `${chave}p${j}`)}
          </span>
        ))}
      </p>,
    );
  }
  return <div className="md text-sm leading-relaxed break-words">{blocos}</div>;
}
