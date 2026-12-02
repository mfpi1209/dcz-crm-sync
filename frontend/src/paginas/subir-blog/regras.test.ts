import { describe, expect, it } from "vitest";
import {
  contarPalavras,
  dataParaInput,
  definirHtml,
  ehImagemPrevisivel,
  fmtQuando,
  foiMexido,
  htmlDe,
  limparHref,
  nosDeHtml,
  recolherBranco,
  sanitizarColagem,
  slugify,
  tempoAutomatico,
  textoDeHtml,
  textoParaHtml,
  textoVisivel,
  urlDiretaDaImagem,
} from "./regras";

describe("regras do Subir Blog", () => {
  it("slug sem acento, em minúsculas e com hífens", () => {
    expect(slugify("Como escolher uma graduação em 2026?")).toBe("como-escolher-uma-graduacao-em-2026");
    expect(slugify("  --Olá,  Mundo!-- ")).toBe("ola-mundo");
    expect(slugify("???")).toBe("");
  });

  it("data do post (26 Ago 2026) vira a do campo de data", () => {
    expect(dataParaInput("26 Ago 2026")).toBe("2026-08-26");
    expect(dataParaInput("26 Xxx 2026")).toBe("2026-01-26");
    expect(dataParaInput("2026-08-26")).toBe("");
    expect(dataParaInput(undefined)).toBe("");
  });

  it("link do Google Imagens vira o link direto da foto; o resto só perde os espaços", () => {
    const g = "https://www.google.com/imgres?imgurl=https%3A%2F%2Fsite.com%2Ffoto.jpg&imgrefurl=x";
    expect(urlDiretaDaImagem(g)).toBe("https://site.com/foto.jpg");
    expect(urlDiretaDaImagem("https://www.google.com/imgres?imgurl=http%3A%2F%2Fsite.com%2Ffoto.jpg")).toBe(
      "https://www.google.com/imgres?imgurl=http%3A%2F%2Fsite.com%2Ffoto.jpg",
    );
    expect(urlDiretaDaImagem("  https://a.com/b.png ")).toBe("https://a.com/b.png");
    expect(urlDiretaDaImagem("abc")).toBe("abc");
  });

  it("prévia só para link https de imagem", () => {
    expect(ehImagemPrevisivel("https://a.com/b.JPG")).toBe(true);
    expect(ehImagemPrevisivel("https://a.com/b.png?x=1")).toBe(true);
    expect(ehImagemPrevisivel("http://a.com/b.png")).toBe(false);
    expect(ehImagemPrevisivel("https://a.com/pagina")).toBe(false);
  });

  it("link do editor: só http, https e mailto; javascript e vazio caem", () => {
    expect(limparHref("https://a.com/x")).toBe("https://a.com/x");
    expect(limparHref("mailto:a@b.com")).toBe("mailto:a@b.com");
    expect(limparHref("javascript:alert(1)")).toBe("");
    expect(limparHref("#")).toBe("");
    expect(limparHref("")).toBe("");
    expect(limparHref("ftp://a.com")).toBe("");
    expect(limparHref("https://www.google.com/url?q=https%3A%2F%2Fa.com%2Fx&sa=D")).toBe("https://a.com/x");
  });

  it("data e hora dos programados, tempo de leitura e palavras", () => {
    expect(fmtQuando("2026-12-05T10:30+00:00")).toBe("05/12/2026 10:30");
    expect(fmtQuando("lixo")).toBe("lixo");
    expect(fmtQuando(null)).toBe("");
    expect(tempoAutomatico(0)).toBe("");
    expect(tempoAutomatico(10)).toBe("1 min de leitura");
    expect(tempoAutomatico(450)).toBe("2 min de leitura");
    expect(contarPalavras("  duas   palavras\n")).toBe(2);
    expect(contarPalavras("")).toBe(0);
  });

  it("serializa como o navegador: escapa texto e atributos, br sem fechamento", () => {
    const d = document.createElement("div");
    definirHtml(d, '<p class="a&b">1 &lt; 2 &amp; 3&nbsp;x<br>fim</p>');
    expect(htmlDe(d)).toBe('<p class="a&amp;b">1 &lt; 2 &amp; 3&nbsp;x<br>fim</p>');
  });

  it("HTML que vem do servidor não executa nada: sem script, sem on*, sem javascript:", () => {
    (window as unknown as { __x: number }).__x = 0;
    const d = document.createElement("div");
    definirHtml(
      d,
      '<p onclick="window.__x=1">ok</p><img src="x" onerror="window.__x=2"><script>window.__x=3</script><a href="javascript:window.__x=4">l</a><iframe src="https://x"></iframe><style>p{}</style>',
    );
    const html = htmlDe(d);
    expect(html).not.toMatch(/onclick|onerror|<script|javascript:|<iframe|<style/i);
    expect(html).toContain("<p>ok</p>");
    expect((window as unknown as { __x: number }).__x).toBe(0);
    expect(nosDeHtml("  texto").length).toBe(1);
  });

  it("colar: só as marcas permitidas, sem imagem, estilo nem link perigoso", () => {
    const sujo =
      '<meta charset="utf-8"><div style="color:red" class="x"><b>forte</b> <img src="a.png"><script>x()</script><a href="javascript:x()">ruim</a> <a href="https://a.com/p?q=1" target="_blank">bom</a><span style="font-size:20px">s</span><span data-sb-size="22">g</span><table><tr><td>cel</td></tr></table></div>';
    const limpo = sanitizarColagem(sujo);
    expect(limpo).toBe('<div><b>forte</b> ruim <a href="https://a.com/p?q=1">bom</a>s<span data-sb-size="22" style="font-size: 22px;">g</span>cel</div>');
  });

  it("texto puro colado vira uma div por linha", () => {
    expect(textoParaHtml("a < b\r\n\nc & d")).toBe("<div>a &lt; b</div><div><br></div><div>c &amp; d</div>");
  });

  it("recolhe parágrafos vazios em sequência e nas pontas", () => {
    expect(recolherBranco("<p><br></p><p>a</p><p><br></p><p>&nbsp;</p><p>b</p><div></div>")).toBe("<p>a</p><p>&nbsp;</p><p>b</p>");
    expect(recolherBranco("a<br><br><br><br>b")).toBe("a<br><br><br><br>b");
    expect(recolherBranco("<div>a<br><br><br><br>b</div>")).toBe("<div>a<br><br>b</div>");
    expect(recolherBranco("")).toBe("");
  });

  it("texto visível (sem layout) separa os blocos; texto de HTML solto e rascunho sujo", () => {
    const d = document.createElement("div");
    definirHtml(d, "<div>um</div><div>dois</div>");
    expect(textoVisivel(d).trim()).toBe("um\ndois");
    expect(textoDeHtml("<p>oi​</p>")).toBe("oi");
    expect(foiMexido({ title: "  " })).toBe(false);
    expect(foiMexido({ content: "<p><br></p>" })).toBe(false);
    expect(foiMexido({ content: "<p>x</p>" })).toBe(true);
    expect(foiMexido({ tags: ["a"] })).toBe(true);
  });
});
