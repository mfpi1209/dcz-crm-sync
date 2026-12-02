/** Briefing de design (Marketing) da Abertura de chamado: espelha SPEC_DEFS de static/js/solicitacoes_ti.js. */

export type Brief = Record<string, unknown>;

export interface DefSpec {
  key: string;
  tipo: "text" | "area" | "bool" | "multi" | "single";
  /** Nome da lista de opções em `briefing_opcoes[categoria]` (vem do config). */
  opts?: string;
  rotulo: string;
  ph?: string;
  sim?: string;
  nao?: string;
  /** Mostra o campo só quando o briefing tem estes valores. */
  mostrarSe?: Record<string, string | boolean>;
}

export const SPECS: Record<string, DefSpec[]> = {
  Imagem: [
    { key: "formatos", tipo: "multi", opts: "formatos", rotulo: "Formato / aplicação da imagem" },
    { key: "observacoes", tipo: "area", rotulo: "Observações de imagem", ph: "Ex: Peso máximo de arquivo, orientações de composição, estilo visual desejado..." },
  ],
  Vídeo: [
    { key: "tem_material_bruto", tipo: "bool", rotulo: "Existe material bruto disponível?", sim: "Sim, temos material", nao: "Não (precisa ser gravado / banco de vídeos)" },
    { key: "materiais_disponiveis", tipo: "multi", opts: "materiais_disponiveis", rotulo: "Materiais disponíveis para a edição", mostrarSe: { tem_material_bruto: true } },
    { key: "material_outro", tipo: "text", rotulo: "Quais outros materiais estão disponíveis?", ph: "Ex: Trilha sonora licenciada, vinheta 3D pronta…", mostrarSe: { tem_material_bruto: true, materiais_has: "outros" } },
    { key: "link_material_bruto", tipo: "text", rotulo: "Link da pasta na nuvem (Google Drive, Dropbox, WeTransfer, OneDrive)", ph: "https://drive.google.com/drive/folders/…", mostrarSe: { tem_material_bruto: true } },
    { key: "tem_roteiro", tipo: "bool", rotulo: "Possui roteiro pronto?", sim: "Sim", nao: "Não" },
    { key: "link_roteiro", tipo: "text", rotulo: "Link do roteiro (Google Docs, Word Online, Notion…)", ph: "https://docs.google.com/document/d/…", mostrarSe: { tem_roteiro: true } },
    { key: "ideia_roteiro", tipo: "area", rotulo: "Conceito / ideia do vídeo", ph: "Mensagem principal, objetivo, cenas desejadas ou referências…", mostrarSe: { tem_roteiro: false } },
    { key: "formato_video", tipo: "single", opts: "formato_video", rotulo: "Formato do vídeo" },
    { key: "formato_video_outro", tipo: "text", rotulo: "Qual formato?", ph: "Ex: Painel ultra-wide 32:9, 4:5 carrossel…", mostrarSe: { formato_video: "outro" } },
  ],
  "UX / UI": [
    { key: "o_que_sera_desenvolvido", tipo: "text", rotulo: "O que será desenvolvido?", ph: "Ex: Landing Page de produto, Aplicativo Mobile, Dashboard administrativo…" },
    { key: "quantidade_telas", tipo: "text", rotulo: "Quantidade de telas", ph: "Ex: 3 a 5 telas, 1 landing page…" },
    { key: "quais_telas", tipo: "text", rotulo: "Quais telas precisam ser criadas?", ph: "Ex: Home, Detalhe do Produto, Checkout, Login e Perfil" },
    { key: "observacoes", tipo: "area", rotulo: "Observações de UX / UI", ph: "Ex: Seguir Design System no Figma, prever modo escuro…" },
  ],
  "E-book": [
    { key: "tema_titulo", tipo: "text", rotulo: "Tema / título do e-book" },
    { key: "tem_texto", tipo: "bool", rotulo: "Tem texto?", sim: "Sim", nao: "Não" },
    { key: "link_conteudo_textual", tipo: "text", rotulo: "Link do documento com os textos", ph: "https://docs.google.com/document/d/…", mostrarSe: { tem_texto: true } },
    { key: "conceito_texto", tipo: "area", rotulo: "Conceito do e-book", mostrarSe: { tem_texto: false } },
    { key: "formato_entrega", tipo: "multi", opts: "formato_entrega", rotulo: "Formato de entrega" },
    { key: "formato_entrega_outro", tipo: "text", rotulo: "Especifique outro formato de entrega", ph: "Ex: ePub, InDesign aberto…", mostrarSe: { formato_has: "outro" } },
    { key: "observacoes", tipo: "area", rotulo: "Observações de e-book" },
  ],
  Brinde: [
    { key: "qual_brinde", tipo: "text", rotulo: "Qual será o brinde?", ph: "Ex: Garrafa térmica inox, Camiseta 100% algodão…" },
    { key: "quantidade", tipo: "text", rotulo: "Quantidade estimada", ph: "Ex: 100 un, 500 peças…" },
    { key: "observacoes", tipo: "area", rotulo: "Observações de brindes", ph: "Ex: Gravação a laser, área máxima de gravação…" },
  ],
};

export const ROTULO_CATEGORIA_MKT: Record<string, string> = {
  Imagem: "Imagem (Feed, Stories, Banner, E-mail)",
  Vídeo: "Vídeo (Motion, Reels, TikTok, YouTube)",
  "UX / UI": "UX / UI (Landing Page, App, Telas)",
  "E-book": "E-book (Editorial, Guia Digital)",
  Brinde: "Brinde (Merchandise, Personalizados)",
};

export const SETORES = ["Marketing", "Comercial", "Acadêmico", "TI", "Financeiro"];
export const URGENCIAS = ["Baixa", "Média", "Alta", "Crítica"];

/** O campo aparece? (mesma regra do `specVisible` da antiga, olhando só o briefing escolhido). */
export function campoVisivel(def: DefSpec, brief: Brief): boolean {
  if (!def.mostrarSe) return true;
  return Object.entries(def.mostrarSe).every(([k, v]) => {
    if (k === "materiais_has") return Array.isArray(brief.materiais_disponiveis) && brief.materiais_disponiveis.includes(v);
    if (k === "formato_has") return Array.isArray(brief.formato_entrega) && brief.formato_entrega.includes(v);
    return brief[k] === v;
  });
}

/**
 * Clique num botão do briefing (sim/não, única ou múltipla), igual à antiga: clicar de novo
 * na opção marcada a desmarca (a chave sai do briefing).
 */
export function alternarOpcao(brief: Brief, def: DefSpec, v: string | boolean): Brief {
  const novo = { ...brief };
  if (def.tipo === "bool") {
    if (novo[def.key] === v) delete novo[def.key];
    else novo[def.key] = v;
  } else if (def.tipo === "single") {
    if (novo[def.key] === v) delete novo[def.key];
    else novo[def.key] = v;
  } else {
    const atual = Array.isArray(novo[def.key]) ? (novo[def.key] as string[]) : [];
    const lista = atual.includes(v as string) ? atual.filter((x) => x !== v) : atual.concat([v as string]);
    if (lista.length) novo[def.key] = lista;
    else delete novo[def.key];
  }
  return novo;
}

/** Texto digitado, como está (para não engolir o espaço enquanto a pessoa digita); vazio tira a chave. */
export function comTexto(brief: Brief, key: string, valor: string): Brief {
  const novo = { ...brief };
  if (valor) novo[key] = valor;
  else delete novo[key];
  return novo;
}

/** O que a antiga guardava: textos aparados e sem os vazios. Os demais valores passam como estão. */
export function aparar(brief: Brief): Brief {
  const out: Brief = {};
  for (const [k, v] of Object.entries(brief)) {
    if (typeof v === "string") {
      const t = v.trim();
      if (t) out[k] = t;
    } else out[k] = v;
  }
  return out;
}
