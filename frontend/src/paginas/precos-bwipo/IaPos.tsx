import { useMutation, useQuery } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import { api } from "../../api";
import { Cartao, EscolherArquivo } from "./comum";
import type { Logar } from "./Log";
import { mensagem, SIAA } from "./regras";

/**
 * IA da Pós e Educação Corporativa (04/12/2026). Vieram da Atualizar Preço (seções "IA" e
 * "Salesbot" de `_atualizar_preco.html`), com as mesmas rotas de routes/atualizar_preco_app.py,
 * as mesmas confirmações e mensagens. O fluxo de cada parte é o da antiga: escolher a planilha
 * (lê os canais), escolher o canal (ou o mapeamento campo ↔ canal na Corporativa), Verificar
 * (não grava) e só então Atualizar, que pede confirmação e grava no Supabase.
 */

/** O PREÇO SIAA aparece com o nome da tela antiga. */
const ROTULO_SIAA = "PREÇO SIAA";
const rotuloCanal = (c: string) => (c === SIAA ? ROTULO_SIAA : c);

type Cat = "atualizar" | "sem_mudanca" | "nao_encontrado" | "so_planilha";
const CATS: Record<Cat, { rotulo: string; selo: string; cor?: string }> = {
  atualizar: { rotulo: "Serão atualizados", selo: "Atualizar", cor: "var(--positivo)" },
  sem_mudanca: { rotulo: "Sem mudança", selo: "Sem mudança" },
  nao_encontrado: { rotulo: "Não encontrado", selo: "Não encontrado", cor: "var(--negativo)" },
  so_planilha: { rotulo: "Só na planilha", selo: "Só planilha", cor: "var(--aviso, #d97706)" },
};

interface Canais {
  canais: string[];
  tem_siaa: boolean;
  error?: string;
}
interface Resultado {
  atualizados?: number;
  erros?: number;
  ultimo_erro?: string;
  nao_encontrado?: number;
  correcoes_aplicadas?: number;
  so_na_planilha?: number;
  error?: string;
}
interface Totais {
  total_atualizar?: number;
  total_sem_mudanca?: number;
  total_nao_enc?: number;
  total_so_plan?: number;
  error?: string;
}
interface MatchPos {
  curso?: string;
  nome?: string;
  chave?: string;
  duracao?: string | null;
  valor_atual?: string | null;
  novo_valor?: string | null;
  needs_update: boolean;
}
interface PreviewIaPos extends Totais {
  matches?: MatchPos[];
  nao_encontrado?: ({ curso?: string; nome?: string; chave?: string } | string)[];
  so_na_planilha?: ({ nome?: string; chave?: string } | string)[];
}
interface PreviewSalesbotPos extends Totais {
  matches?: { curso: string; slots?: { duracao?: string | null; valor_atual?: string | null; novo_valor?: string | null; needs_update: boolean }[] }[];
  nao_encontrado?: ({ curso?: string; nome?: string } | string)[];
}
interface CampoCorp {
  id: string;
  label: string;
}
interface PreviewCorp extends Totais {
  matches?: { curso: string; grau?: string; modalidade?: string; diff?: Record<string, { atual: string | null; novo: string | null }>; needs_update: boolean }[];
  nao_encontrado?: { curso?: string; grau?: string; modalidade?: string }[];
  campos?: CampoCorp[];
  mapping?: Record<string, string>;
}

/** Linha da tabela de verificação: a categoria (para o filtro) e as células depois do selo. */
interface Linha {
  cat: Cat;
  celulas: ReactNode[];
}

function formulario(campos: Record<string, string | File>) {
  const fd = new FormData();
  Object.entries(campos).forEach(([k, v]) => fd.append(k, v));
  return fd;
}

/** Ordem por nome, como o sortByName da antiga (minúsculas, pt-BR). */
function porNome<T>(lista: T[] | undefined, nome: (x: T) => string): T[] {
  return [...(lista ?? [])].sort((a, b) => nome(a).toLowerCase().localeCompare(nome(b).toLowerCase(), "pt-BR"));
}
const nomeDe = (x: unknown, ...chaves: string[]) =>
  typeof x === "string" ? x : String(chaves.map((k) => (x as Record<string, unknown>)?.[k]).find((v) => v) ?? "");

const reais = (v: string | null | undefined) => (v != null ? `R$ ${v}` : "—");

/** Contadores clicáveis (filtram a tabela; clicar de novo tira o filtro) e a tabela. */
function Verificacao({ titulo, cats, totais, colunas, linhas, extra }: {
  titulo: string;
  cats: Cat[];
  totais: Record<Cat, number>;
  colunas: ReactNode[];
  linhas: Linha[];
  extra?: ReactNode;
}) {
  const [filtro, setFiltro] = useState<Cat | null>(null);
  const visiveis = filtro ? linhas.filter((l) => l.cat === filtro) : linhas;
  return (
    <div className="flex flex-col gap-3" aria-label={titulo} role="region">
      {extra}
      <div className={`grid gap-2 ${cats.length === 4 ? "grid-cols-2 md:grid-cols-4" : "grid-cols-3"}`}>
        {cats.map((c) => (
          <button
            key={c}
            type="button"
            aria-pressed={filtro === c}
            onClick={() => setFiltro((f) => (f === c ? null : c))}
            className="cartao p-3 text-left"
            style={{ opacity: !filtro || filtro === c ? 1 : 0.4 }}
          >
            <span className="rotulo block">{CATS[c].rotulo}</span>
            <span className="text-xl font-extrabold tabular-nums" style={CATS[c].cor ? { color: CATS[c].cor } : undefined}>
              {totais[c] || 0}
            </span>
          </button>
        ))}
      </div>
      <div className="overflow-auto max-h-[28rem] border rounded-xl" style={{ borderColor: "var(--border)" }}>
        <table className="w-full text-sm">
          <thead>
            <tr className="text-left">
              <th className="py-2 px-3">Status</th>
              {colunas.map((c, i) => (
                <th key={i} className="py-2 px-3">
                  {c}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {visiveis.map((l, i) => (
              <tr key={i} data-cat={l.cat} className="border-t" style={{ borderColor: "var(--border)" }}>
                <td className="py-2 px-3 whitespace-nowrap" style={CATS[l.cat].cor ? { color: CATS[l.cat].cor } : undefined}>
                  {CATS[l.cat].selo}
                </td>
                {l.celulas.map((c, j) => (
                  <td key={j} className="py-2 px-3 whitespace-nowrap tabular-nums">
                    {c}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function Erro({ texto }: { texto: string }) {
  return (
    <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
      {texto}
    </p>
  );
}

function Sucesso({ children }: { children: ReactNode }) {
  return (
    <div role="status" className="text-sm">
      <p className="font-semibold" style={{ color: "var(--positivo)" }}>
        Atualização concluída!
      </p>
      <p>{children}</p>
    </div>
  );
}

/** Resumo do que a IA gravou (supaRenderSuccess da antiga). */
function textoSucessoIa(d: Resultado) {
  let t = `${d.atualizados || 0} documentos atualizados no Supabase.`;
  if ((d.nao_encontrado || 0) > 0) t += ` ${d.nao_encontrado} não encontrados.`;
  if ((d.erros || 0) > 0) t += ` ${d.erros} com erro.`;
  if ((d.correcoes_aplicadas || 0) > 0) t += ` ${d.correcoes_aplicadas} correções de duração.`;
  if ((d.so_na_planilha || 0) > 0) t += ` ${d.so_na_planilha} só na planilha.`;
  return t;
}

function totaisDe(d: Totais): Record<Cat, number> {
  return {
    atualizar: d.total_atualizar || 0,
    sem_mudanca: d.total_sem_mudanca || 0,
    nao_encontrado: d.total_nao_enc || 0,
    so_planilha: d.total_so_plan || 0,
  };
}

/** Seletor de canal (com o PREÇO SIAA quando a planilha tem a coluna preenchida). */
function SeletorCanal({ rotulo, canais, valor, desligado, onMudar }: {
  rotulo: string;
  canais: Canais;
  valor: string;
  desligado: boolean;
  onMudar: (v: string) => void;
}) {
  return (
    <label className="flex flex-col gap-1 text-sm">
      <span className="rotulo">Canal</span>
      <select className="controle" aria-label={rotulo} value={valor} disabled={desligado} onChange={(e) => onMudar(e.target.value)}>
        <option value="">— Selecione um canal —</option>
        {canais.tem_siaa && <option value={SIAA}>{ROTULO_SIAA}</option>}
        {canais.canais.map((c) => (
          <option key={c} value={c}>
            {c}
          </option>
        ))}
      </select>
    </label>
  );
}

/**
 * Estado comum das três partes: planilha → canais → verificação → atualização.
 * `rotas.canais` lê os canais; `verificar` e `atualizar` recebem o corpo extra (canal ou mapping).
 */
function useFluxo<P>(rotas: { canais: string; verificar: string; atualizar: string }) {
  const [arquivo, setArquivo] = useState<File | null>(null);
  const [preview, setPreview] = useState<P | null>(null);
  const [resultado, setResultado] = useState<Resultado | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [copiando, setCopiando] = useState(false);

  const canais = useMutation({
    mutationFn: async (f: File) => {
      const d = await api<Canais>(rotas.canais, { method: "POST", body: formulario({ file: f }) });
      if (d.error) throw new Error(d.error);
      return d;
    },
  });
  const verificar = useMutation({
    mutationFn: async (extra: Record<string, string>) => {
      const d = await api<P & Totais>(rotas.verificar, { method: "POST", body: formulario({ file: arquivo as File, ...extra }) });
      if (d.error) throw new Error(d.error);
      return d;
    },
    onMutate: () => {
      setPreview(null);
      setResultado(null);
      setErro(null);
    },
    onSuccess: (d) => setPreview(d),
    onError: (e) => setErro(mensagem(e) ?? "Falha ao verificar."),
  });
  const atualizar = useMutation({
    mutationFn: async (extra: Record<string, string>) => {
      const d = await api<Resultado>(rotas.atualizar, { method: "POST", body: formulario({ file: arquivo as File, ...extra }) });
      if (d.error) throw new Error(d.error);
      return d;
    },
    onMutate: () => setErro(null),
    onSuccess: (d) => {
      setPreview(null);
      setResultado(d);
    },
    onError: (e) => setErro(mensagem(e) ?? "Falha ao atualizar."),
  });

  async function escolher(original: File) {
    // Primeiro limpa tudo (antes de qualquer await): a verificação e os canais da planilha
    // anterior não podem ficar usáveis enquanto a nova é copiada.
    setArquivo(null);
    setPreview(null);
    setResultado(null);
    setErro(null);
    canais.reset();
    setCopiando(true);
    // Cópia em memória, como o materializeFile da antiga: Verificar e Atualizar mandam os mesmos
    // bytes, mesmo que a planilha seja salva de novo no Excel depois de escolhida.
    let f = original;
    try {
      f = new File([await original.arrayBuffer()], original.name, { type: original.type, lastModified: original.lastModified });
    } catch {
      /* sem cópia, segue com o arquivo original (como a antiga) */
    } finally {
      setCopiando(false);
    }
    setArquivo(f);
    canais.mutate(f);
  }
  /** Mudou o canal ou o mapeamento: a verificação anterior deixa de valer (Atualizar volta a travar). */
  function invalidar() {
    setPreview(null);
    setResultado(null);
  }

  const ocupado = copiando || canais.isPending || verificar.isPending || atualizar.isPending;
  const erroCanais = canais.isError ? (mensagem(canais.error) ?? "Não deu para ler os canais da planilha.") : null;
  return { arquivo, escolher, canais: canais.data ?? null, erroCanais, verificar, atualizar, preview, resultado, erro, invalidar, ocupado };
}

function Botoes({ verificar, atualizar, podeVerificar, podeAtualizar, ocupado, verificando, atualizando, rotuloVerificar, rotuloAtualizar }: {
  verificar: () => void;
  atualizar: () => void;
  podeVerificar: boolean;
  podeAtualizar: boolean;
  ocupado: boolean;
  verificando: boolean;
  atualizando: boolean;
  rotuloVerificar: string;
  rotuloAtualizar: string;
}) {
  return (
    <div className="flex flex-wrap gap-2">
      <button type="button" className="controle" disabled={!podeVerificar || ocupado} onClick={verificar}>
        {verificando ? "Verificando..." : rotuloVerificar}
      </button>
      <button type="button" className="controle controle-primario" disabled={!podeAtualizar || ocupado} onClick={atualizar}>
        {atualizando ? "Atualizando..." : rotuloAtualizar}
      </button>
    </div>
  );
}

// ── IA · Pós-Graduação (documents_precos) ──────────────────────────────────

function IaPos({ logar }: { logar: Logar }) {
  const f = useFluxo<PreviewIaPos>({ canais: "/api/listar_canais_pos", verificar: "/api/preview_pos_canal", atualizar: "/api/atualizar_pos_canal" });
  const [canal, setCanal] = useState("");
  const p = f.preview;

  const linhas: Linha[] = p
    ? [
        ...porNome(p.matches, (m) => m.curso || m.nome || m.chave || "").map<Linha>((m) => ({
          cat: m.needs_update ? "atualizar" : "sem_mudanca",
          celulas: [m.curso || m.nome || m.chave || "", m.duracao || "", reais(m.valor_atual), reais(m.novo_valor)],
        })),
        ...porNome(p.nao_encontrado, (n) => nomeDe(n, "curso", "nome", "chave")).map<Linha>((n) => ({
          cat: "nao_encontrado",
          celulas: [nomeDe(n, "nome", "curso", "chave"), "", "", ""],
        })),
        ...porNome(p.so_na_planilha, (s) => nomeDe(s, "nome", "chave")).map<Linha>((s) => ({
          cat: "so_planilha",
          celulas: [nomeDe(s, "nome", "chave"), "", "", ""],
        })),
      ]
    : [];

  function atualizar() {
    if (!window.confirm("Confirma a atualização da IA (Supabase) para Pós-Graduação?")) return;
    f.atualizar.mutate(
      { tipo: "pos", canal },
      {
        onSuccess: (d) => logar("IA · Pós", `Fechou. ${textoSucessoIa(d)}${d.ultimo_erro ? ` Último erro: ${d.ultimo_erro}` : ""}`, d.erros ? "erro" : "ok"),
      },
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Base de preços da IA (Supabase, documents_precos). Planilha <b>curso pós.xlsx</b>; só entram as linhas da certificadora Cruzeiro do Sul.
      </p>
      <EscolherArquivo rotulo="Planilha da IA da Pós" nome={f.arquivo?.name ?? null} desligado={f.ocupado} onEscolher={(a) => { setCanal(""); void f.escolher(a); }} />
      {f.erroCanais && <Erro texto={f.erroCanais} />}
      {f.canais && (
        <SeletorCanal rotulo="Canal da IA da Pós" canais={f.canais} valor={canal} desligado={f.ocupado} onMudar={(v) => { setCanal(v); f.invalidar(); }} />
      )}
      <Botoes
        verificar={() => f.verificar.mutate({ tipo: "pos", canal })}
        atualizar={atualizar}
        podeVerificar={!!f.arquivo && !!canal}
        podeAtualizar={!!p}
        ocupado={f.ocupado}
        verificando={f.verificar.isPending}
        atualizando={f.atualizar.isPending}
        rotuloVerificar="Verificar IA"
        rotuloAtualizar="Atualizar IA"
      />
      {f.erro && <Erro texto={f.erro} />}
      {p && (
        <Verificacao
          titulo="Verificação da IA da Pós"
          cats={["atualizar", "sem_mudanca", "nao_encontrado", "so_planilha"]}
          totais={totaisDe(p)}
          colunas={["Curso", "Duração", "Atual", "Novo"]}
          linhas={linhas}
        />
      )}
      {f.resultado && (
        <Sucesso>
          {textoSucessoIa(f.resultado)}
          {f.resultado.ultimo_erro ? ` Último erro: ${f.resultado.ultimo_erro}` : ""}
        </Sucesso>
      )}
    </div>
  );
}

// ── Salesbot · Pós (cursos_salesbot_pos_nome) ──────────────────────────────

function SalesbotPos({ logar }: { logar: Logar }) {
  const f = useFluxo<PreviewSalesbotPos>({
    canais: "/api/listar_canais_pos",
    verificar: "/api/preview_salesbot_pos_canal",
    atualizar: "/api/atualizar_salesbot_pos_canal",
  });
  const [canal, setCanal] = useState("");
  const p = f.preview;

  const linhas: Linha[] = p
    ? [
        ...porNome(p.matches, (m) => m.curso || "").flatMap((m) =>
          (m.slots ?? []).map<Linha>((s) => ({
            cat: s.needs_update ? "atualizar" : "sem_mudanca",
            celulas: [m.curso || "", s.duracao || "", reais(s.valor_atual), reais(s.novo_valor)],
          })),
        ),
        ...porNome(p.nao_encontrado, (n) => nomeDe(n, "curso", "nome")).map<Linha>((n) => ({
          cat: "nao_encontrado",
          celulas: [nomeDe(n, "curso", "nome"), "", "", ""],
        })),
      ]
    : [];

  function atualizar() {
    if (!window.confirm("Confirma a atualização do Salesbot Pós?")) return;
    f.atualizar.mutate(
      { canal },
      {
        onSuccess: (d) =>
          logar(
            "Salesbot · Pós",
            `Fechou. ${d.atualizados || 0} salesbots atualizados.${d.erros ? ` ${d.erros} com erro.` : ""}${d.ultimo_erro ? ` Último erro: ${d.ultimo_erro}` : ""}`,
            d.erros ? "erro" : "ok",
          ),
      },
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Preços do Salesbot da Pós (Supabase, cursos_salesbot_pos_nome), por duração. Mesma planilha de <b>Pós-Graduação</b>.
      </p>
      <EscolherArquivo rotulo="Planilha do Salesbot Pós" nome={f.arquivo?.name ?? null} desligado={f.ocupado} onEscolher={(a) => { setCanal(""); void f.escolher(a); }} />
      {f.erroCanais && <Erro texto={f.erroCanais} />}
      {f.canais && (
        <SeletorCanal rotulo="Canal do Salesbot Pós" canais={f.canais} valor={canal} desligado={f.ocupado} onMudar={(v) => { setCanal(v); f.invalidar(); }} />
      )}
      <Botoes
        verificar={() => f.verificar.mutate({ canal })}
        atualizar={atualizar}
        podeVerificar={!!f.arquivo && !!canal}
        podeAtualizar={!!p}
        ocupado={f.ocupado}
        verificando={f.verificar.isPending}
        atualizando={f.atualizar.isPending}
        rotuloVerificar="Verificar Salesbot Pós"
        rotuloAtualizar="Atualizar Salesbot Pós"
      />
      {f.erro && <Erro texto={f.erro} />}
      {p && (
        <Verificacao
          titulo="Verificação do Salesbot Pós"
          cats={["atualizar", "sem_mudanca", "nao_encontrado"]}
          totais={totaisDe(p)}
          colunas={["Curso", "Duração", "Atual", `Novo${canal ? ` (${canal === SIAA ? "Preço SIAA" : canal})` : ""}`]}
          linhas={linhas}
        />
      )}
      {f.resultado && (
        <Sucesso>
          {`${f.resultado.atualizados || 0} salesbots atualizados.`}
          {(f.resultado.erros || 0) > 0 ? ` ${f.resultado.erros} com erro.` : ""}
          {f.resultado.ultimo_erro ? ` Último erro: ${f.resultado.ultimo_erro}` : ""}
        </Sucesso>
      )}
    </div>
  );
}

// ── IA · Educação Corporativa (documents_corporativa) ──────────────────────

interface Mapeamento {
  id: number;
  campo: string;
  canal: string;
}

function Corporativa({ logar }: { logar: Logar }) {
  const f = useFluxo<PreviewCorp>({
    canais: "/api/listar_canais_corporativa",
    verificar: "/api/preview_corporativa_canais",
    atualizar: "/api/atualizar_corporativa_canais",
  });
  const camposQ = useQuery({
    queryKey: ["precos-bwipo", "campos-corporativa"],
    queryFn: ({ signal }) => api<CampoCorp[]>("/api/listar_campos_corporativa", { signal }),
    enabled: !!f.arquivo,
    staleTime: Infinity,
  });
  const campos = Array.isArray(camposQ.data) ? camposQ.data : [];
  const [mapa, setMapa] = useState<Mapeamento[]>([]);
  const [seq, setSeq] = useState(1);
  const validos = mapa.filter((m) => m.campo && m.canal).map(({ campo, canal }) => ({ campo, canal }));
  const p = f.preview;

  function mudar(id: number, parte: Partial<Mapeamento>) {
    setMapa((l) => l.map((m) => (m.id === id ? { ...m, ...parte } : m)));
    f.invalidar();
  }
  function adicionar() {
    setMapa((l) => [...l, { id: seq, campo: "", canal: "" }]);
    setSeq((n) => n + 1);
  }
  function tirar(id: number) {
    setMapa((l) => l.filter((m) => m.id !== id));
    f.invalidar();
  }

  const colunasCampos = p?.campos ?? campos;
  const celula = (d?: { atual: string | null; novo: string | null }) => {
    if (!d || d.novo == null || d.novo === "") return "—";
    if (String(d.atual) === String(d.novo)) return `R$ ${d.novo}`;
    return (
      <>
        <span style={{ color: "var(--text-muted)", textDecoration: "line-through" }}>{d.atual != null && d.atual !== "" ? `R$ ${d.atual}` : "—"}</span>
        <br />
        <span style={{ color: "var(--positivo)" }}>R$ {d.novo}</span>
      </>
    );
  };
  const linhas: Linha[] = p
    ? [
        ...porNome(p.matches, (m) => m.curso || "").map<Linha>((m) => ({
          cat: m.needs_update ? "atualizar" : "sem_mudanca",
          celulas: [m.curso || "", m.grau || "", m.modalidade || "", ...colunasCampos.map((c) => celula(m.diff?.[c.id]))],
        })),
        ...porNome(p.nao_encontrado, (n) => n.curso || "").map<Linha>((n) => ({
          cat: "nao_encontrado",
          celulas: [n.curso || "", n.grau || "", n.modalidade || "", ...colunasCampos.map(() => "")],
        })),
      ]
    : [];
  const chips = Object.entries(p?.mapping ?? {}).map(([k, v]) => `${colunasCampos.find((c) => c.id === k)?.label ?? k} ← ${rotuloCanal(v)}`);

  function atualizar() {
    if (!window.confirm("Confirma a atualização da IA (Supabase) para Educação Corporativa?")) return;
    f.atualizar.mutate(
      { tipo: "corp", mapping: JSON.stringify(validos) },
      {
        onSuccess: (d) =>
          logar("IA · Corporativa", `Fechou. ${textoSucessoIa(d)}${d.ultimo_erro ? ` Último erro: ${d.ultimo_erro}` : ""}`, d.erros ? "erro" : "ok"),
      },
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Base de preços da IA da Educação Corporativa (Supabase, documents_corporativa). Cada campo recebe o valor de um canal da planilha.
      </p>
      <EscolherArquivo
        rotulo="Planilha da Educação Corporativa"
        nome={f.arquivo?.name ?? null}
        desligado={f.ocupado}
        onEscolher={(a) => {
          setMapa([]);
          void f.escolher(a);
        }}
      />
      {f.erroCanais && <Erro texto={f.erroCanais} />}
      {camposQ.isError && <Erro texto={mensagem(camposQ.error) ?? "Não deu para ler os campos da Corporativa."} />}
      {f.canais && (
        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <span className="rotulo">Mapeamento Campo ↔ Canal</span>
            <button type="button" className="botao-texto" disabled={f.ocupado} onClick={adicionar}>
              + Adicionar mapeamento
            </button>
          </div>
          {mapa.map((m, i) => {
            const usados = mapa.filter((o) => o.id !== m.id).map((o) => o.campo);
            return (
              <div key={m.id} className="flex gap-2 items-center">
                <select
                  className="controle flex-1"
                  aria-label={`Campo do mapeamento ${i + 1}`}
                  value={m.campo}
                  disabled={f.ocupado}
                  onChange={(e) => mudar(m.id, { campo: e.target.value })}
                >
                  <option value="">— Campo —</option>
                  {campos.map((c) => (
                    <option key={c.id} value={c.id} disabled={usados.includes(c.id)}>
                      {c.label}
                    </option>
                  ))}
                </select>
                <select
                  className="controle flex-1"
                  aria-label={`Canal do mapeamento ${i + 1}`}
                  value={m.canal}
                  disabled={f.ocupado}
                  onChange={(e) => mudar(m.id, { canal: e.target.value })}
                >
                  <option value="">— Canal —</option>
                  {f.canais!.tem_siaa && <option value={SIAA}>{ROTULO_SIAA}</option>}
                  {f.canais!.canais.map((c) => (
                    <option key={c} value={c}>
                      {c}
                    </option>
                  ))}
                </select>
                <button type="button" className="botao-texto" aria-label={`Tirar o mapeamento ${i + 1}`} disabled={f.ocupado} onClick={() => tirar(m.id)}>
                  ✕
                </button>
              </div>
            );
          })}
        </div>
      )}
      <Botoes
        verificar={() => f.verificar.mutate({ tipo: "corp", mapping: JSON.stringify(validos) })}
        atualizar={atualizar}
        podeVerificar={!!f.arquivo && validos.length > 0}
        podeAtualizar={!!p}
        ocupado={f.ocupado}
        verificando={f.verificar.isPending}
        atualizando={f.atualizar.isPending}
        rotuloVerificar="Verificar IA Corp"
        rotuloAtualizar="Atualizar IA Corp"
      />
      {f.erro && <Erro texto={f.erro} />}
      {p && (
        <Verificacao
          titulo="Verificação da IA da Corporativa"
          cats={["atualizar", "sem_mudanca", "nao_encontrado", "so_planilha"]}
          totais={totaisDe(p)}
          colunas={["Curso", "Grau", "Modalidade", ...colunasCampos.map((c) => `${c.label} (atual→novo)`)]}
          linhas={linhas}
          extra={
            chips.length > 0 && (
              <div className="flex flex-wrap gap-2 text-xs">
                {chips.map((c) => (
                  <span key={c} className="px-2 py-1 rounded-full border" style={{ borderColor: "var(--border)" }}>
                    {c}
                  </span>
                ))}
              </div>
            )
          }
        />
      )}
      {f.resultado && (
        <Sucesso>
          {textoSucessoIa(f.resultado)}
          {f.resultado.ultimo_erro ? ` Último erro: ${f.resultado.ultimo_erro}` : ""}
        </Sucesso>
      )}
    </div>
  );
}

// ── Cartões ────────────────────────────────────────────────────────────────

type Aba = "ia" | "salesbot";

/** IA da Pós: a base da IA e o Salesbot, cada um com a sua planilha e o seu canal. */
export function CartaoIaPos({ logar }: { logar: Logar }) {
  const [aba, setAba] = useState<Aba>("ia");
  return (
    <Cartao titulo="IA da Pós" icone="smart_toy" sub="Atualiza a base de preços da IA e o Salesbot da Pós (Supabase).">
      <div role="tablist" aria-label="Parte da IA da Pós" className="flex gap-2 mb-4">
        {(
          [
            ["ia", "IA (documents_precos)"],
            ["salesbot", "Salesbot"],
          ] as [Aba, string][]
        ).map(([v, r]) => (
          <button
            key={v}
            type="button"
            role="tab"
            aria-selected={aba === v}
            className={`controle ${aba === v ? "controle-primario" : ""}`}
            onClick={() => setAba(v)}
          >
            {r}
          </button>
        ))}
      </div>
      {/* As duas ficam montadas, para trocar de aba sem perder a planilha e a verificação. */}
      <div hidden={aba !== "ia"}>
        <IaPos logar={logar} />
      </div>
      <div hidden={aba !== "salesbot"}>
        <SalesbotPos logar={logar} />
      </div>
    </Cartao>
  );
}

export function CartaoCorporativa({ logar }: { logar: Logar }) {
  return (
    <Cartao titulo="Educação Corporativa" icone="business_center" sub="Atualiza a base de preços da IA da Educação Corporativa (Supabase).">
      <Corporativa logar={logar} />
    </Cartao>
  );
}
