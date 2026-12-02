import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { api, ErroApi } from "../../api";

/** Tipos, contas e envios da tela Premiação (static/js/premiacao_admin.js). */

export interface Campanha {
  id: number;
  nome: string;
  dt_inicio: string;
  dt_fim: string;
  ativa?: boolean;
  tiers?: Record<string, number>;
  receb_regras?: { tier?: string; modo?: string; valor?: number }[];
  metas_padrao?: { meta_intermediaria?: number | null; meta?: number | null; supermeta?: number | null };
}

export interface Agente {
  kommo_uid: number;
  name: string;
}

export interface Resposta {
  ok?: boolean;
  error?: string;
  [chave: string]: unknown;
}

/** Linha de faixa (matrículas do dia → valor do PIX). `id` só serve de chave do React. */
export interface LinhaFaixa {
  id: number;
  min: string;
  valor: string;
}

export interface FaixaServidor {
  min_matriculas: number;
  valor: number;
  apenas_sabado?: boolean;
}

export const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Erro");

/** Como a antiga: 'YYYY-MM-DD' vira 'DD/MM/YYYY'; outro formato volta como veio. */
export function dataBR(d: string | null | undefined): string {
  if (!d) return "";
  const p = d.split("-");
  return p.length === 3 ? `${p[2]}/${p[1]}/${p[0]}` : d;
}

export const rotuloCampanha = (c: Campanha) => `${c.nome} (${dataBR(c.dt_inicio)} – ${dataBR(c.dt_fim)})`;

export const reais = (v: number | null | undefined) =>
  Number(v || 0).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });

/**
 * Leitura em que `ok: false` com status 200 também é erro (as rotas de suporte e PIX da antiga
 * passavam por `_paParseApiJson`). A mensagem é a do servidor.
 */
export async function ler<T extends Resposta>(url: string): Promise<T> {
  const r = await api<T>(url);
  if (r?.ok === false) throw new Error(r.error || "HTTP 200");
  return r;
}

/** Texto de erro de leitura; "Erro 404" sem corpo ganha a dica que a antiga dava. */
export function erroDeLeitura(e: unknown, dica404: string): string {
  if (e instanceof ErroApi && e.status === 404 && e.message === "Erro 404") return dica404;
  return textoErro(e);
}

/** Escrita em JSON; o corpo vai exatamente como montado. Sem `signal`: sair da tela não cancela. */
export async function gravar<T extends Resposta = Resposta>(
  url: string,
  metodo: "POST" | "PUT" | "DELETE",
  corpo?: unknown,
): Promise<T> {
  const r = await api<T>(url, {
    method: metodo,
    ...(corpo === undefined ? {} : { headers: { "Content-Type": "application/json" }, body: JSON.stringify(corpo) }),
  });
  if (!r?.ok) throw new Error(r?.error || "Erro");
  return r;
}

/** Uma gravação por vez por bloco: o botão fica desligado enquanto envia e o erro aparece na tela. */
export function useEnvio() {
  const [erro, setErro] = useState<string | null>(null);
  const m = useMutation({
    mutationFn: (executar: () => Promise<void>) => executar(),
    onMutate: () => setErro(null),
    onError: (e) => setErro(textoErro(e)),
  });
  return { ocupado: m.isPending, erro, setErro, enviar: (executar: () => Promise<void>) => m.mutate(executar) };
}

// ---------- campanha ----------

/** Campos do formulário de campanha (tudo texto, como nas caixas da antiga). */
export interface FormCampanha {
  nome: string;
  ini: string;
  fim: string;
  defInter: string;
  defMeta: string;
  defSuper: string;
  tBase: string;
  tInter: string;
  tMeta: string;
  tSuper: string;
  rModo: string;
  rValor: string;
}

export const formVazio = (): FormCampanha => ({
  nome: "", ini: "", fim: "", defInter: "", defMeta: "", defSuper: "",
  tBase: "", tInter: "", tMeta: "", tSuper: "", rModo: "percentual", rValor: "",
});

const texto = (v: unknown) => (v == null || v === 0 || v === "" ? "" : String(v));

/** Abrir a edição: os campos começam com o que veio da lista (valor 0 ou ausente = vazio, como a antiga). */
export function formDe(c: Campanha): FormCampanha {
  const rr = (c.receb_regras || [])[0];
  const mp = c.metas_padrao || {};
  const num = (v: number | null | undefined) => (v != null ? String(v) : "");
  return {
    nome: c.nome || "",
    ini: c.dt_inicio || "",
    fim: c.dt_fim || "",
    defInter: num(mp.meta_intermediaria),
    defMeta: num(mp.meta),
    defSuper: num(mp.supermeta),
    tBase: texto(c.tiers?.base),
    tInter: texto(c.tiers?.intermediaria),
    tMeta: texto(c.tiers?.meta),
    tSuper: texto(c.tiers?.supermeta),
    rModo: rr?.modo || "percentual",
    rValor: texto(rr?.valor),
  };
}

const pf = (v: string) => parseFloat(v || "0");

/**
 * Corpo de criar e de editar (o mesmo na antiga): faixas só se > 0; regra de recebimento só se o
 * valor for > 0 (sempre com tier "qualquer"); metas padrão só as preenchidas e numéricas.
 */
export function corpoCampanha(f: FormCampanha) {
  const tiers: Record<string, number> = {};
  const b = pf(f.tBase);
  const i = pf(f.tInter);
  const m = pf(f.tMeta);
  const s = pf(f.tSuper);
  if (b > 0) tiers.base = b;
  if (i > 0) tiers.intermediaria = i;
  if (m > 0) tiers.meta = m;
  if (s > 0) tiers.supermeta = s;
  const receb_regras: { tier: string; modo: string; valor: number }[] = [];
  const rv = pf(f.rValor);
  if (rv > 0) receb_regras.push({ tier: "qualquer", modo: f.rModo || "percentual", valor: rv });
  const metas_padrao: Record<string, number> = {};
  const valido = (v: string) => v !== "" && !Number.isNaN(parseFloat(v));
  if (valido(f.defInter)) metas_padrao.meta_intermediaria = parseFloat(f.defInter);
  if (valido(f.defMeta)) metas_padrao.meta = parseFloat(f.defMeta);
  if (valido(f.defSuper)) metas_padrao.supermeta = parseFloat(f.defSuper);
  return { nome: f.nome.trim(), dt_inicio: f.ini, dt_fim: f.fim, tiers, receb_regras, metas_padrao };
}

// ---------- faixas de PIX ----------

let proximoId = 1;
export const linhaFaixa = (min = "", valor = ""): LinhaFaixa => ({ id: proximoId++, min, valor });

export const linhasDe = (faixas: { min: number | string; valor: number | string }[]): LinhaFaixa[] =>
  faixas.map((f) => linhaFaixa(String(f.min), String(f.valor)));

/** Faixas preenchidas (matrículas e valor > 0), com as contas da antiga: parseInt e parseFloat. */
export function faixasPreenchidas(linhas: LinhaFaixa[]): { min_matriculas: number; valor: number }[] {
  const out: { min_matriculas: number; valor: number }[] = [];
  for (const l of linhas) {
    const mn = parseInt(l.min || "0", 10);
    const val = parseFloat(l.valor || "0");
    if (mn > 0 && val > 0) out.push({ min_matriculas: mn, valor: val });
  }
  return out;
}

type FaixaPreset = { min: number | string; valor: number | string };
export interface Preset {
  semana: FaixaPreset[];
  sabado: FaixaPreset[];
}

export const PRESETS_PIX: Record<"alta" | "impulso", Preset> = {
  alta: { semana: [{ min: 10, valor: 120 }, { min: 12, valor: 150 }, { min: 15, valor: 200 }], sabado: [{ min: 6, valor: 80 }] },
  impulso: { semana: [{ min: 8, valor: 100 }, { min: 10, valor: 120 }, { min: 12, valor: 150 }], sabado: [{ min: 4, valor: 60 }] },
};

/** Equipe "Alta..." e "Impulso..." começam com as faixas padrão da antiga; as outras com uma linha vazia. */
export function presetDoGrupo(nome: string): Preset {
  const n = (nome || "").toLowerCase();
  if (n.includes("alta")) return PRESETS_PIX.alta;
  if (n.includes("impulso")) return PRESETS_PIX.impulso;
  return { semana: [{ min: "", valor: "" }], sabado: [{ min: "", valor: "" }] };
}

/** Linhas de dias úteis e de sábado: as do servidor ou, se não houver, as do preset. */
export function linhasDaEquipe(faixas: FaixaServidor[], preset: Preset) {
  const semana = faixas.filter((f) => !f.apenas_sabado).map((f) => ({ min: f.min_matriculas, valor: f.valor }));
  const sabado = faixas.filter((f) => f.apenas_sabado).map((f) => ({ min: f.min_matriculas, valor: f.valor }));
  return {
    semana: linhasDe(semana.length ? semana : preset.semana),
    sabado: linhasDe(sabado.length ? sabado : preset.sabado),
  };
}
