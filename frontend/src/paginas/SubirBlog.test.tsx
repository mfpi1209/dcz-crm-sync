import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json, type Chamada } from "../testeTela";
import { CHAVE_AUTOSAVE, CHAVE_RASCUNHOS, definirHtml, hoje } from "./subir-blog/regras";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

window.scrollTo = vi.fn() as unknown as typeof window.scrollTo;

const CATS = ["Cursos de Graduação", "Cursos de Pós-Graduação", "Curiosidades/dicas", "Financeiro", "Duvidas Academicas"];

const PUBLICADOS = [
  { id: "post-a", title: "Post A", category: CATS[0], date: "26 Ago 2026", read_time: "3 min de leitura", image: "https://x.com/a.jpg", is_featured: true },
  { id: "post b/c", title: "Post B", category: CATS[3], date: "01 Jan 2026", read_time: "", image: "", is_featured: false },
];
const PROGRAMADOS = [{ id: 7, title: "Prog 7", category: CATS[2], image: "", scheduled_at: "2026-12-05T10:30+00:00" }];

const POST_COMPLETO = {
  id: "post-a",
  title: "Post A",
  summary: "Resumo A",
  content: "<p>Texto <b>forte</b></p>",
  category: CATS[3],
  tags: [CATS[3], CATS[0]],
  date: "26 Ago 2026",
  read_time: "3 min de leitura",
  image: "https://x.com/a.jpg",
  is_featured: true,
  author_name: "Ana",
  author_role: "Redatora",
};
const AGENDADO_COMPLETO = {
  id: 7,
  title: "Prog 7",
  summary: "Resumo 7",
  content: "Corpo 7",
  category: CATS[0],
  tags: [CATS[0]],
  date: "05 Dez 2026",
  read_time: "1 min de leitura",
  image: "",
  is_featured: false,
  author_name: "",
  author_role: "",
  scheduled_at: "2099-12-05T10:30",
};

beforeEach(() => {
  localStorage.clear();
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  localStorage.clear();
});

type Tratador = (c: Chamada) => Response | undefined;

/** Atende as listas e deixa o resto para o teste. */
function servidor(extra: Tratador = () => undefined, opcoes: { posts?: unknown[]; agendados?: unknown[] } = {}): Tratador {
  return (c) => {
    const e = extra(c);
    if (e) return e;
    if (c.url === "/api/blog/posts" && c.metodo === "GET") return json({ ok: true, categorias: CATS, posts: opcoes.posts ?? PUBLICADOS });
    if (c.url === "/api/blog/scheduled" && c.metodo === "GET") return json({ ok: true, posts: opcoes.agendados ?? PROGRAMADOS });
    return undefined;
  };
}

const ESCRITAS = (c: Chamada[]) => c.filter((x) => x.metodo !== "GET" && x.url.startsWith("/api/blog"));
const LEITURAS = (c: Chamada[], url: string) => c.filter((x) => x.metodo === "GET" && x.url === url);

async function aberta(extra?: Tratador, opcoes?: { posts?: unknown[]; agendados?: unknown[] }) {
  const c = abrirTela("subir_blog", servidor(extra, opcoes));
  await screen.findByText("Post A");
  return c;
}

const editor = () => screen.getByRole("textbox", { name: "Conteúdo" });
function escreverNoEditor(html: string) {
  definirHtml(editor(), html);
  fireEvent.input(editor());
}
const titulo = () => screen.getByPlaceholderText("Ex.: Como escolher uma graduação em 2026?") as HTMLInputElement;
const resumo = () => screen.getByPlaceholderText("1 a 3 frases, texto puro") as HTMLTextAreaElement;
const tempo = () => screen.getByPlaceholderText("Calculado automaticamente") as HTMLInputElement;
const imagem = () => screen.getByLabelText("Endereço da imagem de capa") as HTMLInputElement;

function preencherBasico() {
  fireEvent.change(titulo(), { target: { value: "Meu título" } });
  fireEvent.change(resumo(), { target: { value: "Meu resumo" } });
  escreverNoEditor("Duas palavras");
  fireEvent.click(screen.getByRole("button", { name: CATS[2] }));
  fireEvent.click(screen.getByRole("button", { name: CATS[0] }));
}

describe("Subir Blog: abertura e listas", () => {
  it("lê as duas listas uma vez só, sem atualização periódica, e mostra categorias e itens", async () => {
    const c = await aberta();
    expect(LEITURAS(c, "/api/blog/posts").length).toBe(1);
    expect(LEITURAS(c, "/api/blog/scheduled").length).toBe(1);
    expect(ESCRITAS(c)).toEqual([]);
    expect(screen.getByText("Posts publicados").parentElement?.textContent).toContain("(2)");
    expect(screen.getByText("Posts programados").parentElement?.textContent).toContain("(1)");
    expect(screen.getByText(`${CATS[0]} · 26 Ago 2026 · 3 min de leitura`)).toBeTruthy();
    expect(screen.getByText(`${CATS[3]} · 01 Jan 2026 ·`)).toBeTruthy();
    expect(screen.getByText(`${CATS[2]} · 05/12/2026 10:30`)).toBeTruthy();
    expect(screen.getByText("Destaque")).toBeTruthy();
    for (const cat of CATS) expect(screen.getByRole("button", { name: cat })).toBeTruthy();
    expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe(CATS[0]);
    expect(screen.getByText("slug aparecerá aqui")).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Novo post" })).toBeTruthy();
  });

  it("listas vazias", async () => {
    abrirTela("subir_blog", servidor(undefined, { posts: [], agendados: [] }));
    expect(await screen.findByText("Nenhum post ainda.")).toBeTruthy();
    expect(screen.getByText("Nenhum post programado.")).toBeTruthy();
  });

  it("erro ao listar aparece no painel (e 403 usa o aviso padrão)", async () => {
    abrirTela("subir_blog", (c) => {
      if (c.url === "/api/blog/posts") return json({ error: "Supabase fora do ar" }, 502);
      if (c.url === "/api/blog/scheduled") return json({ error: "Sem permissão" }, 403);
      return undefined;
    });
    expect(await screen.findByText("Falha ao carregar: Supabase fora do ar")).toBeTruthy();
    expect(await screen.findByText("Falha ao carregar: Você não tem permissão para esta tela.")).toBeTruthy();
  });

  it("o título vira slug na hora; contagem de palavras e tempo de leitura automático", async () => {
    await aberta();
    fireEvent.change(titulo(), { target: { value: "Como Escolher uma Graduação?" } });
    expect(screen.getByTestId("slug").textContent).toBe("como-escolher-uma-graduacao");
    escreverNoEditor(Array.from({ length: 450 }, (_, i) => `p${i}`).join(" "));
    expect(await screen.findByText("450 palavras")).toBeTruthy();
    expect(tempo().value).toBe("2 min de leitura");
    fireEvent.change(tempo(), { target: { value: "5 min" } });
    escreverNoEditor("curto");
    expect(tempo().value).toBe("5 min");
  });

  it("recolher e abrir os painéis laterais", async () => {
    await aberta();
    const cab = screen.getByRole("button", { name: /Posts publicados/ });
    fireEvent.click(cab);
    expect(screen.queryByText("Post A")).toBeNull();
    fireEvent.click(cab);
    expect(screen.getByText("Post A")).toBeTruthy();
  });
});

describe("Subir Blog: publicar", () => {
  it("publica com o corpo exato, mostra o aviso e limpa o formulário", async () => {
    let n = 0;
    const c = await aberta((x) => {
      if (x.url === "/api/blog/posts" && x.metodo === "POST") return json({ ok: true, id: "meu-titulo", is_featured: false });
      if (x.url === "/api/blog/posts" && x.metodo === "GET" && ++n > 1) return json({ ok: true, categorias: CATS, posts: [] });
      return undefined;
    });
    preencherBasico();
    fireEvent.change(screen.getByLabelText("Autor (opcional)"), { target: { value: "Eu" } });
    fireEvent.change(screen.getByLabelText("Função do autor (opcional)"), { target: { value: "Dev" } });
    fireEvent.change(imagem(), { target: { value: "https://x.com/capa.png" } });
    fireEvent.click(screen.getByRole("button", { name: "Publicar agora" }));
    expect(await screen.findByText("Post publicado! Slug: meu-titulo")).toBeTruthy();
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].metodo).toBe("POST");
    expect(JSON.parse(w[0].corpo!)).toEqual({
      title: "Meu título",
      summary: "Meu resumo",
      content: "Duas palavras",
      category: CATS[0],
      tags: [CATS[0], CATS[2]],
      date: hoje(),
      read_time: "1 min de leitura",
      image: "https://x.com/capa.png",
      is_featured: false,
      author_name: "Eu",
      author_role: "Dev",
    });
    // formulário limpo e as duas listas lidas de novo (publicados primeiro)
    await waitFor(() => expect(titulo().value).toBe(""));
    expect(resumo().value).toBe("");
    expect(editor().textContent).toBe("");
    expect(imagem().value).toBe("");
    await waitFor(() => expect(LEITURAS(c, "/api/blog/posts").length).toBe(2));
    expect(LEITURAS(c, "/api/blog/scheduled").length).toBe(2);
    expect(await screen.findByText("Nenhum post ainda.")).toBeTruthy();
  });

  it("erro do servidor aparece na tela e o formulário fica como estava", async () => {
    const c = await aberta((x) =>
      x.url === "/api/blog/posts" && x.metodo === "POST" ? json({ error: "Título, resumo e conteúdo são obrigatórios." }, 400) : undefined,
    );
    fireEvent.change(titulo(), { target: { value: "Só o título" } });
    fireEvent.click(screen.getByRole("button", { name: "Publicar agora" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao publicar: Título, resumo e conteúdo são obrigatórios.");
    expect(titulo().value).toBe("Só o título");
    expect(ESCRITAS(c).length).toBe(1);
    // o botão volta a ficar livre
    expect((screen.getByRole("button", { name: "Publicar agora" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("não envia duas vezes enquanto a primeira resposta não chega", async () => {
    let soltar: (r: Response) => void = () => undefined;
    const c = await aberta((x) =>
      x.url === "/api/blog/posts" && x.metodo === "POST" ? (new Promise<Response>((ok) => (soltar = ok)) as unknown as Response) : undefined,
    );
    preencherBasico();
    const botao = screen.getByRole("button", { name: "Publicar agora" });
    fireEvent.click(botao);
    const ocupado = await screen.findByRole("button", { name: "Publicando..." });
    expect((ocupado as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(ocupado);
    expect(ESCRITAS(c).length).toBe(1);
    await act(async () => soltar(json({ ok: true, id: "x" })));
    expect(await screen.findByText("Post publicado! Slug: x")).toBeTruthy();
  });

  it("publicado com destaque avisa no texto do sucesso", async () => {
    await aberta((x) => (x.url === "/api/blog/posts" && x.metodo === "POST" ? json({ ok: true, id: "z", is_featured: true }) : undefined));
    preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Publicar agora" }));
    // novo post nunca é destaque no corpo; o texto segue a resposta do servidor
    expect(await screen.findByText("Post publicado! Slug: z (destaque)")).toBeTruthy();
  });

  it("link do Google Imagens na capa vira o link direto, com prévia", async () => {
    await aberta();
    fireEvent.change(imagem(), {
      target: { value: "https://www.google.com/imgres?imgurl=https%3A%2F%2Fsite.com%2Ffoto.jpg&w=1" },
    });
    expect(imagem().value).toBe("https://site.com/foto.jpg");
    expect((screen.getByAltText("Capa") as HTMLImageElement).src).toBe("https://site.com/foto.jpg");
    fireEvent.change(imagem(), { target: { value: "" } });
    expect(screen.queryByAltText("Capa")).toBeNull();
  });
});

describe("Subir Blog: editar e apagar", () => {
  it("editar um publicado: carrega, mostra o modo edição, salva com PUT e o corpo da antiga", async () => {
    const c = await aberta((x) => {
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "GET") return json({ ok: true, post: POST_COMPLETO });
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "PUT") return json({ ok: true, id: "post-a", is_featured: true });
      return undefined;
    });
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[0]);
    await waitFor(() => expect(titulo().value).toBe("Post A"));
    expect(screen.getByRole("heading", { name: "Editar post" })).toBeTruthy();
    expect(screen.getByText("Editando:").parentElement?.textContent).toContain("post-a");
    expect(screen.getByTestId("slug").textContent).toBe("post-a (não muda)");
    expect(resumo().value).toBe("Resumo A");
    expect(editor().textContent).toBe("Texto forte");
    expect(tempo().value).toBe("3 min de leitura");
    expect(imagem().value).toBe("https://x.com/a.jpg");
    expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe(CATS[3]);
    expect(screen.getByRole("button", { name: CATS[3] }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByRole("button", { name: CATS[1] }).getAttribute("aria-pressed")).toBe("false");
    // editando um publicado não tem Agendar; o botão vira Salvar alterações
    expect(screen.queryByRole("button", { name: "Agendar" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Salvar alterações" }));
    expect(await screen.findByText("Post atualizado: post-a (destaque)")).toBeTruthy();
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].metodo).toBe("PUT");
    expect(JSON.parse(w[0].corpo!)).toEqual({
      title: "Post A",
      summary: "Resumo A",
      content: "<p>Texto <b>forte</b></p>",
      category: CATS[3],
      tags: [CATS[0], CATS[3]],
      date: "2026-08-26",
      read_time: "3 min de leitura",
      image: "https://x.com/a.jpg",
      is_featured: true,
      author_name: "Ana",
      author_role: "Redatora",
    });
  });

  it("o id com barra e espaço vai codificado na URL", async () => {
    const c = await aberta((x) =>
      x.url === "/api/blog/posts/post%20b%2Fc" && x.metodo === "GET" ? json({ ok: true, post: { ...POST_COMPLETO, id: "post b/c", is_featured: false } }) : undefined,
    );
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[1]);
    await waitFor(() => expect(titulo().value).toBe("Post A"));
    expect(c.some((x) => x.url === "/api/blog/posts/post%20b%2Fc")).toBe(true);
  });

  it("erro ao carregar o post aparece na tela", async () => {
    await aberta((x) => (x.url === "/api/blog/posts/post-a" ? json({ error: "Post não encontrado." }, 404) : undefined));
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[0]);
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao carregar post: Post não encontrado.");
  });

  it("cancelar edição limpa o formulário sem chamar o servidor", async () => {
    const c = await aberta((x) => (x.url === "/api/blog/posts/post-a" ? json({ ok: true, post: POST_COMPLETO }) : undefined));
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[0]);
    await waitFor(() => expect(titulo().value).toBe("Post A"));
    fireEvent.click(screen.getByRole("button", { name: "Cancelar edição" }));
    expect(titulo().value).toBe("");
    expect(screen.getByRole("heading", { name: "Novo post" })).toBeTruthy();
    expect(ESCRITAS(c)).toEqual([]);
  });

  it("apagar publicado: cancelar não chama a API; confirmar apaga e relê as listas", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(false);
    const c = await aberta((x) => (x.url === "/api/blog/posts/post-a" && x.metodo === "DELETE" ? json({ ok: true, id: "post-a" }) : undefined));
    fireEvent.click(screen.getAllByRole("button", { name: "Apagar post" })[0]);
    expect(confirmar).toHaveBeenCalledWith('Apagar o post "post-a"?\n\nEssa ação não pode ser desfeita.');
    expect(ESCRITAS(c)).toEqual([]);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getAllByRole("button", { name: "Apagar post" })[0]);
    expect(await screen.findByText("Post apagado: post-a")).toBeTruthy();
    expect(ESCRITAS(c).map((x) => `${x.metodo} ${x.url}`)).toEqual(["DELETE /api/blog/posts/post-a"]);
    await waitFor(() => expect(LEITURAS(c, "/api/blog/posts").length).toBe(2));
    expect(LEITURAS(c, "/api/blog/scheduled").length).toBe(2);
  });

  it("apagar o post que está em edição limpa o formulário; erro de apagar aparece na tela", async () => {
    vi.spyOn(window, "confirm").mockReturnValue(true);
    let falhar = true;
    await aberta((x) => {
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "GET") return json({ ok: true, post: POST_COMPLETO });
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "DELETE") return falhar ? json({ error: "HTTP Error 500" }, 502) : json({ ok: true });
      return undefined;
    });
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[0]);
    await waitFor(() => expect(titulo().value).toBe("Post A"));
    fireEvent.click(screen.getAllByRole("button", { name: "Apagar post" })[0]);
    expect((await screen.findByRole("alert")).textContent).toBe("Erro ao apagar: HTTP Error 500");
    expect(titulo().value).toBe("Post A");
    falhar = false;
    fireEvent.click(screen.getAllByRole("button", { name: "Apagar post" })[0]);
    expect(await screen.findByText("Post apagado: post-a")).toBeTruthy();
    expect(titulo().value).toBe("");
  });

  it("apagar programado: confirmação própria e DELETE", async () => {
    const confirmar = vi.spyOn(window, "confirm").mockReturnValue(false);
    const c = await aberta((x) => (x.url === "/api/blog/scheduled/7" && x.metodo === "DELETE" ? json({ ok: true, id: 7 }) : undefined));
    fireEvent.click(screen.getByRole("button", { name: "Apagar programado" }));
    expect(confirmar).toHaveBeenCalledWith("Apagar o post programado #7?\n\nEssa ação não pode ser desfeita.");
    expect(ESCRITAS(c)).toEqual([]);
    confirmar.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Apagar programado" }));
    expect(await screen.findByText("Post programado apagado.")).toBeTruthy();
    expect(ESCRITAS(c).map((x) => `${x.metodo} ${x.url}`)).toEqual(["DELETE /api/blog/scheduled/7"]);
    await waitFor(() => expect(LEITURAS(c, "/api/blog/scheduled").length).toBe(2));
    // só os programados são relidos
    expect(LEITURAS(c, "/api/blog/posts").length).toBe(1);
  });
});

describe("Subir Blog: programados", () => {
  it("editar programado e publicar agora: POST em /publish com o corpo do formulário", async () => {
    const c = await aberta((x) => {
      if (x.url === "/api/blog/scheduled/7" && x.metodo === "GET") return json({ ok: true, post: AGENDADO_COMPLETO });
      if (x.url === "/api/blog/scheduled/7/publish") return json({ ok: true, id: "prog-7" });
      return undefined;
    });
    fireEvent.click(screen.getByRole("button", { name: "Editar programado" }));
    await waitFor(() => expect(titulo().value).toBe("Prog 7"));
    expect(screen.getByText("Editando:").parentElement?.textContent).toContain("programado #7");
    expect(screen.getByTestId("slug").textContent).toBe("prog-7");
    expect(screen.getByRole("button", { name: "Salvar agendamento" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Publicar agora" }));
    expect(await screen.findByText("Post publicado! Slug: prog-7")).toBeTruthy();
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].url).toBe("/api/blog/scheduled/7/publish");
    expect(JSON.parse(w[0].corpo!)).toEqual({
      title: "Prog 7",
      summary: "Resumo 7",
      content: "Corpo 7",
      category: CATS[0],
      tags: [CATS[0]],
      date: hoje(),
      read_time: "1 min de leitura",
      image: "",
      is_featured: false,
      author_name: "",
      author_role: "",
    });
  });

  it("agendar: valida, cancelar não grava e o POST leva date e scheduled_at", async () => {
    const c = await aberta((x) => (x.url === "/api/blog/scheduled" && x.metodo === "POST" ? json({ ok: true, id: 9, scheduled_at: "2099-01-02T09:30" }) : undefined));
    preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Agendar" }));
    const janela = within(screen.getByRole("dialog", { name: "Quando publicar?" }));
    // abre com daqui a uma hora, e cancelar não chama nada
    expect((janela.getByLabelText("Data de publicação") as HTMLInputElement).value).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    fireEvent.click(janela.getByRole("button", { name: "Cancelar" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(ESCRITAS(c)).toEqual([]);

    fireEvent.click(screen.getByRole("button", { name: "Agendar" }));
    const j2 = within(screen.getByRole("dialog"));
    fireEvent.change(j2.getByLabelText("Data de publicação"), { target: { value: "" } });
    fireEvent.click(j2.getByRole("button", { name: "Agendar publicação" }));
    expect((await j2.findByRole("alert")).textContent).toBe("Escolha a data e a hora.");
    fireEvent.change(j2.getByLabelText("Data de publicação"), { target: { value: "2020-01-01" } });
    fireEvent.change(j2.getByLabelText("Hora"), { target: { value: "08:00" } });
    fireEvent.click(j2.getByRole("button", { name: "Agendar publicação" }));
    expect((await j2.findByRole("alert")).textContent).toBe("O horário precisa ser no futuro.");
    expect(ESCRITAS(c)).toEqual([]);

    fireEvent.change(j2.getByLabelText("Data de publicação"), { target: { value: "2099-01-02" } });
    fireEvent.change(j2.getByLabelText("Hora"), { target: { value: "09:30" } });
    fireEvent.click(j2.getByRole("button", { name: "Agendar publicação" }));
    expect(await screen.findByText("Post programado para 2099-01-02T09:30")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].metodo).toBe("POST");
    expect(w[0].url).toBe("/api/blog/scheduled");
    expect(JSON.parse(w[0].corpo!)).toMatchObject({
      title: "Meu título",
      tags: [CATS[0], CATS[2]],
      date: "2099-01-02",
      scheduled_at: "2099-01-02T09:30",
      is_featured: false,
    });
    await waitFor(() => expect(titulo().value).toBe(""));
    await waitFor(() => expect(LEITURAS(c, "/api/blog/scheduled").length).toBe(2));
    expect(LEITURAS(c, "/api/blog/posts").length).toBe(2);
  });

  it("erro do servidor ao agendar aparece dentro da janela, que continua aberta", async () => {
    await aberta((x) =>
      x.url === "/api/blog/scheduled" && x.metodo === "POST" ? json({ error: "Informe data e hora do agendamento." }, 400) : undefined,
    );
    preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: "Agendar" }));
    const j = within(screen.getByRole("dialog"));
    fireEvent.change(j.getByLabelText("Data de publicação"), { target: { value: "2099-01-02" } });
    fireEvent.change(j.getByLabelText("Hora"), { target: { value: "09:30" } });
    fireEvent.click(j.getByRole("button", { name: "Agendar publicação" }));
    expect((await j.findByRole("alert")).textContent).toBe("Informe data e hora do agendamento.");
    expect(titulo().value).toBe("Meu título");
    expect((j.getByRole("button", { name: "Agendar publicação" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("salvar agendamento de um programado usa PUT e abre com a data guardada", async () => {
    const c = await aberta((x) => {
      if (x.url === "/api/blog/scheduled/7" && x.metodo === "GET") return json({ ok: true, post: AGENDADO_COMPLETO });
      if (x.url === "/api/blog/scheduled/7" && x.metodo === "PUT") return json({ ok: true, id: 7, scheduled_at: "2099-12-06T11:00" });
      return undefined;
    });
    fireEvent.click(screen.getByRole("button", { name: "Editar programado" }));
    await waitFor(() => expect(titulo().value).toBe("Prog 7"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar agendamento" }));
    const j = within(screen.getByRole("dialog"));
    expect((j.getByLabelText("Data de publicação") as HTMLInputElement).value).toBe("2099-12-05");
    expect((j.getByLabelText("Hora") as HTMLInputElement).value).toBe("10:30");
    fireEvent.change(j.getByLabelText("Data de publicação"), { target: { value: "2099-12-06" } });
    fireEvent.change(j.getByLabelText("Hora"), { target: { value: "11:00" } });
    fireEvent.click(j.getByRole("button", { name: "Salvar agendamento" }));
    expect(await screen.findByText("Agendamento atualizado. Publica em 2099-12-06T11:00")).toBeTruthy();
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].metodo).toBe("PUT");
    expect(w[0].url).toBe("/api/blog/scheduled/7");
    expect(JSON.parse(w[0].corpo!)).toMatchObject({ date: "2099-12-06", scheduled_at: "2099-12-06T11:00", title: "Prog 7" });
  });
});

describe("Subir Blog: capa", () => {
  it("enviar o arquivo: POST multipart com o campo file e a URL volta para o campo", async () => {
    const c = await aberta((x) =>
      x.url === "/api/blog/upload-image" ? json({ ok: true, url: "https://s.supabase.co/storage/v1/object/public/blog/capas/202612/a.png" }) : undefined,
    );
    const arq = new File(["x"], "capa.png", { type: "image/png" });
    fireEvent.change(screen.getByLabelText("Arquivo da capa"), { target: { files: [arq] } });
    await waitFor(() => expect(imagem().value).toBe("https://s.supabase.co/storage/v1/object/public/blog/capas/202612/a.png"));
    const w = ESCRITAS(c);
    expect(w.length).toBe(1);
    expect(w[0].metodo).toBe("POST");
    expect(w[0].formulario?.get("file")).toBe(arq);
    expect((screen.getByAltText("Capa") as HTMLImageElement).src).toContain("a.png");
  });

  it("erro no envio aparece na tela e a zona volta ao normal", async () => {
    await aberta((x) => (x.url === "/api/blog/upload-image" ? json({ error: "Formato inválido. Use jpg, png, webp ou gif." }, 400) : undefined));
    fireEvent.change(screen.getByLabelText("Arquivo da capa"), { target: { files: [new File(["x"], "a.txt")] } });
    expect((await screen.findByRole("alert")).textContent).toBe("Erro no upload: Formato inválido. Use jpg, png, webp ou gif.");
    expect(screen.getByText("Clique ou arraste a imagem")).toBeTruthy();
  });

  it("soltar uma imagem na tela envia a capa; outro tipo de arquivo é ignorado", async () => {
    const c = await aberta((x) => (x.url === "/api/blog/upload-image" ? json({ ok: true, url: "https://s.co/b.jpg" }) : undefined));
    const solta = (arq: File) => {
      const ev = new Event("drop", { bubbles: true, cancelable: true });
      Object.defineProperty(ev, "dataTransfer", { value: { files: [arq] } });
      screen.getByText("Clique ou arraste a imagem").dispatchEvent(ev);
      return ev;
    };
    expect(solta(new File(["x"], "a.pdf", { type: "application/pdf" })).defaultPrevented).toBe(true);
    expect(ESCRITAS(c)).toEqual([]);
    solta(new File(["x"], "b.jpg", { type: "image/jpeg" }));
    await waitFor(() => expect(imagem().value).toBe("https://s.co/b.jpg"));
    expect(ESCRITAS(c).length).toBe(1);
  });
});

describe("Subir Blog: rascunhos deste navegador", () => {
  it("salvar rascunho guarda no formato da antiga; sem nada preenchido avisa", async () => {
    await aberta();
    fireEvent.click(screen.getByRole("button", { name: /Salvar rascunho/ }));
    expect((await screen.findByRole("alert")).textContent).toBe("Nada para salvar no rascunho.");
    preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: /Salvar rascunho/ }));
    expect(await screen.findByText("Rascunho salvo neste navegador.")).toBeTruthy();
    const lista = JSON.parse(localStorage.getItem(CHAVE_RASCUNHOS)!);
    expect(lista.length).toBe(1);
    expect(lista[0]).toMatchObject({
      title: "Meu título",
      summary: "Meu resumo",
      content: "Duas palavras",
      category: CATS[0],
      tags: [CATS[0], CATS[2]],
      editingId: null,
      editingSid: null,
      featured: false,
      label: "Meu título",
    });
    expect(lista[0].draftId).toMatch(/^d\d+$/);
    expect(JSON.parse(localStorage.getItem(CHAVE_AUTOSAVE)!).title).toBe("Meu título");
  });

  it("listar, retomar e apagar rascunhos (apagar não pergunta, como na antiga)", async () => {
    const velho = {
      title: "Velho",
      summary: "R",
      content: "<div>corpo</div>",
      category: CATS[3],
      tags: [CATS[3]],
      read_time: "9 min",
      image: "",
      author_name: "",
      author_role: "",
      editingId: null,
      editingSid: null,
      draftId: "d1",
      featured: false,
      at: 1700000000000,
      label: "Velho",
    };
    localStorage.setItem(CHAVE_RASCUNHOS, JSON.stringify([velho, { ...velho, draftId: "d2", label: "Outro", title: "Outro" }]));
    const c = await aberta();
    fireEvent.click(screen.getByRole("button", { name: /Rascunhos/ }));
    const janela = within(screen.getByRole("dialog", { name: "Rascunhos" }));
    expect(janela.getByText("Velho")).toBeTruthy();
    fireEvent.click(janela.getAllByRole("button", { name: "Apagar rascunho" })[1]);
    expect(janela.queryByText("Outro")).toBeNull();
    expect(JSON.parse(localStorage.getItem(CHAVE_RASCUNHOS)!).length).toBe(1);
    fireEvent.click(janela.getByRole("button", { name: "Retomar rascunho" }));
    expect(await screen.findByText("Rascunho retomado.")).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(titulo().value).toBe("Velho");
    expect(editor().textContent).toBe("corpo");
    expect(tempo().value).toBe("9 min");
    expect((screen.getByRole("combobox") as HTMLSelectElement).value).toBe(CATS[3]);
    expect(ESCRITAS(c)).toEqual([]);
  });

  it("publicar um post vindo de rascunho tira o rascunho da lista", async () => {
    await aberta((x) => (x.url === "/api/blog/posts" && x.metodo === "POST" ? json({ ok: true, id: "ok" }) : undefined));
    preencherBasico();
    fireEvent.click(screen.getByRole("button", { name: /Salvar rascunho/ }));
    await screen.findByText("Rascunho salvo neste navegador.");
    expect(JSON.parse(localStorage.getItem(CHAVE_RASCUNHOS)!).length).toBe(1);
    fireEvent.click(screen.getByRole("button", { name: "Publicar agora" }));
    await screen.findByText("Post publicado! Slug: ok");
    expect(JSON.parse(localStorage.getItem(CHAVE_RASCUNHOS)!)).toEqual([]);
    expect(localStorage.getItem(CHAVE_AUTOSAVE)).toBeNull();
  });

  it("rascunho automático pendente é oferecido ao abrir; retomar preenche e descartar apaga", async () => {
    localStorage.setItem(
      CHAVE_AUTOSAVE,
      JSON.stringify({ title: "Auto", summary: "", content: "<div>texto</div>", category: CATS[1], tags: [], read_time: "", image: "", author_name: "", author_role: "", editingId: null, editingSid: null, draftId: null, featured: false, at: 1 }),
    );
    await aberta();
    expect(screen.getByText("Tem um rascunho deste navegador que não foi publicado.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Retomar" }));
    expect(await screen.findByText("Rascunho retomado.")).toBeTruthy();
    expect(titulo().value).toBe("Auto");
    expect(editor().textContent).toBe("texto");
    cleanup();

    localStorage.setItem(CHAVE_AUTOSAVE, JSON.stringify({ title: "Auto2", content: "" }));
    await aberta();
    fireEvent.click(screen.getByRole("button", { name: "Descartar" }));
    expect(localStorage.getItem(CHAVE_AUTOSAVE)).toBeNull();
    expect(screen.queryByText("Tem um rascunho deste navegador que não foi publicado.")).toBeNull();
  });

  it("autosave grava o que foi digitado depois de 800 ms", async () => {
    await aberta();
    fireEvent.change(titulo(), { target: { value: "Digitando" } });
    expect(localStorage.getItem(CHAVE_AUTOSAVE)).toBeNull();
    await waitFor(() => expect(JSON.parse(localStorage.getItem(CHAVE_AUTOSAVE) || "{}").title).toBe("Digitando"), { timeout: 3000 });
  });
});

describe("Subir Blog: segurança do conteúdo", () => {
  it("conteúdo do servidor com script e on* não executa nem volta no corpo", async () => {
    (window as unknown as { __x: number }).__x = 0;
    const c = await aberta((x) => {
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "GET")
        return json({
          ok: true,
          post: { ...POST_COMPLETO, content: '<p onclick="window.__x=1">ok</p><img src="a.png" onerror="window.__x=2"><script>window.__x=3</script>' },
        });
      if (x.url === "/api/blog/posts/post-a" && x.metodo === "PUT") return json({ ok: true, id: "post-a" });
      return undefined;
    });
    fireEvent.click(screen.getAllByRole("button", { name: "Editar post" })[0]);
    await waitFor(() => expect(titulo().value).toBe("Post A"));
    fireEvent.click(screen.getByRole("button", { name: "Salvar alterações" }));
    await screen.findByText("Post atualizado: post-a");
    const corpo = JSON.parse(ESCRITAS(c)[0].corpo!);
    expect(corpo.content).toBe('<p>ok</p><img src="a.png">');
    expect((window as unknown as { __x: number }).__x).toBe(0);
  });
});

describe("Subir Blog: barra do editor", () => {
  it("negrito chama o comando do navegador; link inválido avisa; cancelar o link não faz nada", async () => {
    const exec = vi.fn(() => true);
    (document as unknown as { execCommand: unknown }).execCommand = exec;
    await aberta();
    fireEvent.click(screen.getByRole("button", { name: "Negrito (Ctrl+B)" }));
    expect(exec).toHaveBeenCalledWith("bold", false, undefined);
    const prompt = vi.spyOn(window, "prompt").mockReturnValue(null);
    fireEvent.click(screen.getByRole("button", { name: "Link (Ctrl+K)" }));
    expect(prompt).toHaveBeenCalledWith("URL do link:", "https://");
    expect(exec).not.toHaveBeenCalledWith("createLink", expect.anything(), expect.anything());
    prompt.mockReturnValue("javascript:alert(1)");
    fireEvent.click(screen.getByRole("button", { name: "Link (Ctrl+K)" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Use um link que comece com http://, https:// ou mailto:.");
    prompt.mockReturnValue("https://a.com/x");
    fireEvent.click(screen.getByRole("button", { name: "Link (Ctrl+K)" }));
    expect(exec).toHaveBeenCalledWith("createLink", false, "https://a.com/x");
  });

  it("tópicos transformam a linha do cursor em lista e de novo em texto", async () => {
    await aberta();
    escreverNoEditor("<div>item</div>");
    const texto = editor().firstChild!.firstChild!;
    const r = document.createRange();
    r.setStart(texto, 2);
    r.collapse(true);
    window.getSelection()!.removeAllRanges();
    window.getSelection()!.addRange(r);
    fireEvent.click(screen.getByRole("button", { name: "Tópicos (Ctrl+Shift+8)" }));
    expect(editor().querySelector("ul > li")?.textContent).toBe("item");
    const item = editor().querySelector("li")!.firstChild!;
    const r2 = document.createRange();
    r2.setStart(item, 0);
    r2.collapse(true);
    window.getSelection()!.removeAllRanges();
    window.getSelection()!.addRange(r2);
    fireEvent.click(screen.getByRole("button", { name: "Tópicos (Ctrl+Shift+8)" }));
    expect(editor().querySelector("ul")).toBeNull();
    expect(editor().textContent).toBe("item");
  });

  it("desfazer volta ao texto anterior", async () => {
    await aberta();
    escreverNoEditor("<div>um</div>");
    fireEvent.click(screen.getByRole("button", { name: "Tópicos (Ctrl+Shift+8)" }));
    fireEvent.click(screen.getByRole("button", { name: "Desfazer (Ctrl+Z)" }));
    expect(editor().textContent).toBe("um");
  });
});
