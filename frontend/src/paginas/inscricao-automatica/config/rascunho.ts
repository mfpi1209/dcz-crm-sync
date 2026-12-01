/** Ajudas puras do rascunho da configuração (caminho "a.b.c", diff por seção, conversões de campo). */
export type Obj = Record<string, unknown>;

export const clonar = <T,>(v: T): T => JSON.parse(JSON.stringify(v)) as T;

export function ler(obj: unknown, caminho: string): unknown {
  return caminho.split(".").reduce<unknown>((o, k) => (o == null ? o : (o as Obj)[k]), obj);
}

/** Grava no próprio objeto (use sobre um clone). */
export function gravar(obj: Obj, caminho: string, valor: unknown): void {
  const ks = caminho.split(".");
  let o = obj;
  for (let i = 0; i < ks.length - 1; i++) {
    if (o[ks[i]] == null || typeof o[ks[i]] !== "object") o[ks[i]] = {};
    o = o[ks[i]] as Obj;
  }
  o[ks[ks.length - 1]] = valor;
}

function ordenado(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(ordenado);
  if (v && typeof v === "object") {
    return Object.fromEntries(
      Object.keys(v as Obj)
        .sort()
        .map((k) => [k, ordenado((v as Obj)[k])]),
    );
  }
  return v;
}

export const igual = (a: unknown, b: unknown): boolean => JSON.stringify(ordenado(a)) === JSON.stringify(ordenado(b));

/** Seções (chaves de topo) diferentes do original: o `PUT orq/config` leva só essas. */
export function secoesAlteradas(edit: Obj | null, original: Obj | null): string[] {
  if (!edit || !original) return [];
  return Object.keys(edit).filter((k) => !igual(edit[k], original[k]));
}

function folhas(v: unknown, prefixo: string, saida: Map<string, string>): void {
  if (v && typeof v === "object" && !Array.isArray(v)) {
    const o = v as Obj;
    if (!Object.keys(o).length && prefixo) saida.set(prefixo, "{}");
    for (const k of Object.keys(o)) folhas(o[k], prefixo ? `${prefixo}.${k}` : k, saida);
  } else saida.set(prefixo, JSON.stringify(v));
}

/** Quantos campos diferem do original (é o "N" da barra de salvar). */
export function contarMudancas(edit: Obj | null, original: Obj | null): number {
  if (!edit || !original) return 0;
  const a = new Map<string, string>();
  const b = new Map<string, string>();
  folhas(edit, "", a);
  folhas(original, "", b);
  let n = 0;
  for (const k of new Set([...a.keys(), ...b.keys()])) if (a.get(k) !== b.get(k)) n++;
  return n;
}

/** Preenche o que a tela precisa para editar (o servidor pode não devolver tudo). */
export function normalizar(cfg: Obj): Obj {
  const c = clonar(cfg);
  const crm1 = ((c.crm1 as Obj) ??= {});
  const ret = ((crm1.retorno as Obj) ??= {});
  ret.etapas ??= {};
  ret.campos ??= { numeroInscricao: "", situacao: "", polo: "", cursoNaoEncontrado: "" };
  ret.tags ??= { inscrito: "", pendencia: "", manual: "", revisao: "" };
  const enem = ((c.enem as Obj) ??= {});
  const CAMPOS_PADRAO = { ano: "ano_enem", linguagens: "nota_enem_linguagens", humanas: "nota_enem_humanas", natureza: "nota_enem_natureza", matematica: "nota_enem_matematica", redacao: "nota_enem_redacao", media: "media_enem" };
  // mesmos padrões do serviço (config.js enem.boletim)
  const bol = (enem.boletim as Obj) ?? {};
  enem.boletim = { ativo: false, dias: 7, maxAnexos: 5, modelo: "claude-opus-5-5", anosAceitos: 5, ...bol, campos: { ...CAMPOS_PADRAO, ...((bol.campos as Obj) ?? {}) } };
  return c;
}

const inteiroEm = (v: unknown, min: number, max: number) => typeof v === "number" && Number.isInteger(v) && v >= min && v <= max;

/** Confere a leitura do boletim antes de enviar; devolve a mensagem ou null. Mesmas faixas do serviço. */
export function validarBoletim(cfg: Obj | null): string | null {
  const b = ler(cfg, "enem.boletim") as Obj | undefined;
  if (!b) return null;
  if (!inteiroEm(b.dias, 1, 30)) return "Não salvei: \"Procurar anexos dos últimos\" aceita de 1 a 30 dias.";
  if (!inteiroEm(b.maxAnexos, 1, 10)) return "Não salvei: \"Ler até\" aceita de 1 a 10 anexos.";
  if (!inteiroEm(b.anosAceitos, 1, 15)) return "Não salvei: \"Anos do ENEM aceitos\" aceita de 1 a 15.";
  if (typeof b.modelo !== "string" || !/^[\w.:-]{1,80}$/.test(b.modelo.trim())) return "Não salvei: informe o modelo da IA (ex.: claude-opus-5-5).";
  const campos = (b.campos as Obj) ?? {};
  for (const [k, v] of Object.entries(campos))
    if (typeof v !== "string" || (v !== "" && !/^[a-z0-9_]{1,60}$/.test(v))) return `Não salvei: o campo do card para "${k}" usa só letras minúsculas, números e _ (ou fica vazio).`;
  return null;
}

export type TipoCampo = "num" | "seg" | "pct" | "txt" | "txtcru" | "lista";

export function paraTela(tipo: TipoCampo, v: unknown): string | number {
  if (tipo === "seg") return v === "" || v == null ? "" : Number(v) / 1000;
  if (tipo === "pct") return v === "" || v == null ? "" : Math.round(Number(v) * 100);
  if (tipo === "lista") return Array.isArray(v) ? v.join(", ") : "";
  return v == null ? "" : (v as string | number);
}

export function daTela(tipo: TipoCampo, s: string): unknown {
  if (tipo === "num") return s === "" ? "" : Number(s);
  if (tipo === "seg") return s === "" ? "" : Math.round(Number(s) * 1000);
  if (tipo === "pct") return s === "" ? "" : Number(s) / 100;
  if (tipo === "lista") return s.split(",").map((x) => x.trim()).filter(Boolean);
  if (tipo === "txtcru") return s;
  return s.trim();
}
