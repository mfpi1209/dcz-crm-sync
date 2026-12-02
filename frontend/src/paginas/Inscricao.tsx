import { useMutation, useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Inscrições (página `inscricao`). Mesmas regras da tela antiga (templates/partials/_inscricao.html +
 * static/js/inscricao.js). Lê `GET /api/inscricao` (home, erros, busca e afiliados) ao abrir e a cada
 * Aplicar / troca de visão / página, e `GET /api/inscricao/afiliados` uma vez ao abrir. A única escrita é
 * `PATCH /api/inscricao/afiliados` (percentual de indicação), só no clique em Salvar. Sem polling.
 */

type Visao = "home" | "errors" | "search" | "afiliados";

interface Linha {
  id?: string | number | null;
  execution_id?: string | number | null;
  created_at?: string | null;
  data_fim?: string | null;
  duration_ms?: number | null;
  ok?: boolean;
  lead_url?: string;
  forma_ingresso?: string;
  tipo_inscricao?: string;
  department?: string;
  etapa_erro?: string;
  error_code?: string;
  erro_mensagem?: string;
  error_message?: string;
  lead_id?: string | number | null;
  cpf?: string;
  email?: string;
  curso?: string;
  polo?: string;
  polo_km?: string | number | null;
  order_id?: string;
  inscricao_siaa?: string;
  telefone?: string;
}

interface Contagem {
  total?: number | null;
  [chave: string]: string | number | null | undefined;
}

interface Dados {
  view?: string;
  filters?: { from?: string | null; to?: string | null; q?: string | null };
  q?: string;
  error_code?: string | null;
  pagination?: { limit?: number; offset?: number };
  total_returned?: number;
  total_erros?: number;
  total_afiliados?: number;
  metrics?: {
    avg_execution_seconds?: number | null;
    avg_execution_hhmmss?: string | null;
    total?: number | null;
    total_ok?: number | null;
    total_erro?: number | null;
    total_afiliados?: number | null;
  };
  tipo_inscricao?: Contagem[];
  department?: Contagem[];
  errors_breakdown?: Contagem[];
  recent?: Linha[];
  rows?: Linha[];
}

interface Consulta {
  view: Visao;
  from: string;
  to: string;
  q: string;
  errorCode: string;
  offset: number;
  /** Muda a cada pedido, para Aplicar repetido reler (como a antiga). */
  n: number;
}

const LIMITE = 200;

/** Mesmo texto da antiga para valor vazio (`inscSafe`). */
function seguro(v: unknown, padrao = "—"): string {
  return v === null || v === undefined || v === "" ? padrao : String(v);
}

function formatarData(iso?: string | null): string {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleDateString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric" });
  } catch {
    return iso;
  }
}

function formatarDataHora(iso?: string | null): string | null {
  if (!iso) return null;
  const d = new Date(iso);
  if (isNaN(d.getTime())) return null;
  return d.toLocaleString("pt-BR", {
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

/** Padrão da antiga: de 7 dias atrás até hoje, em UTC (`toISOString`). */
function periodoPadrao(): { from: string; to: string } {
  const agora = new Date();
  return {
    to: agora.toISOString().split("T")[0],
    from: new Date(agora.getTime() - 7 * 24 * 60 * 60 * 1000).toISOString().split("T")[0],
  };
}

function montarUrl(c: Consulta): string {
  const p = new URLSearchParams();
  p.set("view", c.view);
  if (c.from) p.set("from", c.from);
  if (c.to) p.set("to", c.to);
  if (c.view === "errors" || c.view === "afiliados") {
    p.set("limit", String(LIMITE));
    p.set("offset", String(c.offset));
    if (c.view === "errors" && c.errorCode) p.set("error_code", c.errorCode);
  }
  if (c.view === "search" && c.q) p.set("q", c.q);
  return `/api/inscricao?${p.toString()}`;
}

function Ligacao({ linha, texto }: { linha: Linha; texto: string }) {
  const url = linha.lead_url;
  if (!url || !/^https?:\/\//i.test(url)) return <>{texto}</>;
  return (
    <a href={url} target="_blank" rel="noopener noreferrer" title="Abrir lead no Kommo" className="underline underline-offset-2">
      {texto}&nbsp;↗
    </a>
  );
}

function Selo({ linha }: { linha: Linha }) {
  return linha.ok ? (
    <span className="selo" data-tom="ok">
      OK
    </span>
  ) : (
    <span className="selo" data-tom="bad">
      {seguro(linha.error_code || linha.etapa_erro, "Erro")}
    </span>
  );
}

function Detalhes({ linha: r }: { linha: Linha }) {
  const pares: [string, unknown][] = [
    ["Curso", r.curso],
    ["Polo", r.polo],
    ["Km polo", r.polo_km],
    ["Forma", r.forma_ingresso || r.tipo_inscricao],
    ["Departamento", r.department],
    ["CPF", r.cpf],
    ["Telefone", r.telefone],
    ["E-mail", r.email],
    ["Lead", r.lead_id],
    ["Pedido", r.order_id],
    ["Inscrição SIAA", r.inscricao_siaa],
    ["Duração", r.duration_ms != null ? `${Math.round(r.duration_ms)} ms` : ""],
  ];
  const visiveis = pares.filter(([, v]) => v !== null && v !== undefined && String(v).trim() !== "");
  if (!visiveis.length) return null;
  return (
    <dl className="grid gap-x-4 gap-y-2 mt-3" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(190px, 1fr))" }}>
      {visiveis.map(([k, v]) => (
        <div key={k}>
          <dt className="rotulo">{k}</dt>
          <dd className="text-sm break-words" style={{ color: "var(--text-primary)", fontWeight: 600 }}>
            {seguro(v)}
          </dd>
        </div>
      ))}
    </dl>
  );
}

function Vazio({ titulo, texto }: { titulo: string; texto: string }) {
  return (
    <div className="cartao p-8 text-center">
      <h3 className="text-sm">{titulo}</h3>
      <p className="text-sm mt-1" style={{ color: "var(--text-muted)" }}>
        {texto}
      </p>
    </div>
  );
}

function Barras({ itens, chave, aoClicar }: { itens: Contagem[]; chave: string; aoClicar?: (nome: string) => void }) {
  if (!itens.length) {
    return (
      <p className="text-sm py-3" style={{ color: "var(--text-muted)" }}>
        Nenhum item.
      </p>
    );
  }
  const maximo = Math.max(...itens.map((t) => Number(t.total) || 0));
  return (
    <ul className="flex flex-col gap-2 mt-3">
      {itens.map((t, i) => {
        const pct = maximo > 0 ? ((Number(t.total) || 0) / maximo) * 100 : 0;
        const nome = seguro(t[chave]);
        const conteudo = (
          <>
            <span className="text-sm truncate" style={{ minWidth: 0, flex: "0 1 45%" }} title={nome}>
              {nome}
            </span>
            <span className="flex-1 h-2 rounded-full" style={{ background: "var(--surface-variant)" }}>
              <span className="block h-2 rounded-full" style={{ width: `${pct}%`, background: "var(--primary)" }} />
            </span>
            <span className="text-sm" style={{ fontWeight: 700 }}>
              {seguro(t.total)}
            </span>
          </>
        );
        return (
          <li key={`${nome}-${i}`}>
            {aoClicar ? (
              <button
                type="button"
                className="flex items-center gap-3 w-full text-left"
                title={`Ver erros: ${nome}`}
                onClick={() => aoClicar(String(t[chave]))}
              >
                {conteudo}
              </button>
            ) : (
              <div className="flex items-center gap-3">{conteudo}</div>
            )}
          </li>
        );
      })}
    </ul>
  );
}

function Paginacao({
  offset,
  limite,
  temMais,
  anterior,
  proxima,
}: {
  offset: number;
  limite: number;
  temMais: boolean;
  anterior: () => void;
  proxima: () => void;
}) {
  return (
    <div className="flex items-center justify-center gap-4 mt-4">
      <button type="button" className="controle" disabled={offset <= 0} onClick={anterior}>
        Anterior
      </button>
      <span className="text-sm" style={{ color: "var(--text-secondary)" }}>
        Página {Math.floor(offset / limite) + 1}
      </span>
      <button type="button" className="controle" disabled={!temMais} onClick={proxima}>
        Próximo
      </button>
    </div>
  );
}

function Chip({ rotulo, valor, filho }: { rotulo: string; valor?: string; filho?: ReactNode }) {
  return (
    <span className="selo" data-tom="neutral">
      {rotulo}
      {valor !== undefined && <strong>&nbsp;{valor}</strong>}
      {filho}
    </span>
  );
}

function Pessoas({ linhas, vazio }: { linhas: Linha[]; vazio: { titulo: string; texto: string } }) {
  if (!linhas.length) return <Vazio {...vazio} />;
  return (
    <div className="flex flex-col gap-3">
      {linhas.map((r, i) => (
        <div key={`${r.id ?? i}-${i}`} className="cartao p-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm" style={{ fontWeight: 700 }}>
              <Ligacao linha={r} texto={seguro(r.cpf || r.id)} />
            </span>
            <div className="flex items-center gap-3">
              {formatarDataHora(r.created_at) && (
                <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                  {formatarDataHora(r.created_at)}
                </span>
              )}
              <Selo linha={r} />
            </div>
          </div>
          {!r.ok && (
            <p className="text-sm mt-2" style={{ color: "var(--negativo)" }}>
              {seguro(r.error_message || r.erro_mensagem, "Sem mensagem")}
            </p>
          )}
          <Detalhes linha={r} />
        </div>
      ))}
    </div>
  );
}

const MENSAGEM_PERCENTUAL = "Informe um valor entre 0 e 100";

interface RespostaAfiliados {
  ok?: boolean;
  valor?: number | null;
  total_indicados?: number | null;
  error?: string;
}

function Afiliados({ avisar }: { avisar: (a: Aviso) => void }) {
  const leitura = useQuery({
    queryKey: ["inscricao", "afiliados"],
    queryFn: async () => {
      const r = await api<RespostaAfiliados>("/api/inscricao/afiliados");
      if (!r.ok) throw new Error(r.error || "Erro ao carregar");
      return r;
    },
  });
  const [valor, setValor] = useState("0");
  const [erro, setErro] = useState<string | null>(null);

  useEffect(() => {
    if (leitura.data) setValor(String(leitura.data.valor != null ? leitura.data.valor : 0));
  }, [leitura.data]);

  const salvar = useMutation({
    mutationFn: async (v: number) => {
      const r = await api<RespostaAfiliados>("/api/inscricao/afiliados", {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ valor: v }),
      });
      if (!r.ok) throw new Error(r.error || "Erro");
      return r;
    },
    onSuccess: () => {
      setErro(null);
      avisar({ tipo: "sucesso", texto: "Salvo ✓" });
    },
    onError: (e) => setErro(`Erro: ${e instanceof Error ? e.message : "falha ao salvar"}`),
  });

  function aoSalvar() {
    if (salvar.isPending) return;
    const n = parseInt(valor, 10);
    if (isNaN(n) || n < 0 || n > 100) {
      setErro(MENSAGEM_PERCENTUAL);
      return;
    }
    setValor(String(n));
    setErro(null);
    salvar.mutate(n);
  }

  const total = leitura.data?.total_indicados;
  return (
    <div className="cartao p-5 flex flex-wrap items-end gap-5">
      <div style={{ minWidth: 220 }}>
        <h2 className="text-sm">Indicação de afiliados</h2>
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          0% = desligado · 10% = 1 a cada 10 inscrições, em média
        </p>
        <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
          Total de indicados: <strong>{total != null ? total : "—"}</strong>
        </p>
      </div>
      <div className="flex-1" style={{ minWidth: 260 }}>
        <input
          type="range"
          aria-label="Percentual de afiliados (barra)"
          min={0}
          max={100}
          step={1}
          value={Number(valor) || 0}
          onChange={(e) => setValor(e.target.value)}
          className="w-full"
          style={{ accentColor: "var(--primary)" }}
        />
      </div>
      <label className="rotulo">
        <span className="block mb-1">%</span>
        <input
          type="number"
          className="controle"
          style={{ width: 90 }}
          min={0}
          max={100}
          step={1}
          value={valor}
          onChange={(e) => setValor(e.target.value)}
        />
      </label>
      <div className="flex items-center gap-3">
        <button type="button" className="controle controle-primario" disabled={salvar.isPending} onClick={aoSalvar}>
          {salvar.isPending ? "Salvando…" : "Salvar"}
        </button>
        {leitura.isError && (
          <span role="alert" className="text-sm" style={{ color: "var(--negativo)", fontWeight: 600 }}>
            Erro ao carregar
          </span>
        )}
        {erro && (
          <span role="alert" className="text-sm" style={{ color: "var(--negativo)", fontWeight: 600 }}>
            {erro}
          </span>
        )}
      </div>
    </div>
  );
}

export function Inscricao() {
  const padrao = periodoPadrao();
  const [de, setDe] = useState(padrao.from);
  const [ate, setAte] = useState(padrao.to);
  const [busca, setBusca] = useState("");
  const [consulta, setConsulta] = useState<Consulta>(() => ({
    view: "home",
    from: padrao.from,
    to: padrao.to,
    q: "",
    errorCode: "",
    offset: 0,
    n: 0,
  }));
  const [erroLocal, setErroLocal] = useState<string | null>(null);
  const [fechadoN, setFechadoN] = useState(-1);
  const [aviso, setAviso] = useState<Aviso | null>(null);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const url = montarUrl(consulta);
  const leitura = useQuery({
    queryKey: ["inscricao", "dados", url, consulta.n],
    queryFn: () => api<Dados>(url),
  });

  function ir(parcial: Partial<Consulta>, sincronizar = true) {
    setErroLocal(null);
    setConsulta((c) => ({
      ...c,
      ...(sincronizar ? { from: de, to: ate } : {}),
      ...parcial,
      n: c.n + 1,
    }));
  }

  function aplicar() {
    const q = busca.trim();
    const digitos = q.replace(/\D/g, "");
    if (digitos.length >= 8) {
      ir({ view: "search", q });
      return;
    }
    if (q) {
      setErroLocal("Informe um CPF ou telefone com pelo menos 8 dígitos, ou deixe o campo vazio para filtrar por data.");
      return;
    }
    ir({ view: "home", q: "", offset: 0 });
  }

  const verErros = (codigo = "") => ir({ view: "errors", errorCode: codigo, offset: 0 });
  const verAfiliados = () => ir({ view: "afiliados", errorCode: "", offset: 0 });
  const voltar = () => {
    setBusca("");
    ir({ view: "home", q: "", errorCode: "" });
  };
  // Como a antiga: a página não relê as datas dos campos, usa as da última consulta.
  const pagina = (delta: number) => ir({ offset: Math.max(0, consulta.offset + delta) }, false);

  const d = leitura.data;
  const mensagemErro = erroLocal ?? (leitura.isError && fechadoN !== consulta.n ? `Erro de rede: ${(leitura.error as Error).message}. Verifique sua conexão e tente novamente.` : null);
  const naHome = consulta.view === "home";

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="cartao p-5 flex flex-wrap items-end gap-4">
        <label className="rotulo">
          <span className="block mb-1">Data inicial</span>
          <input type="date" className="controle" value={de} onChange={(e) => setDe(e.target.value)} />
        </label>
        <label className="rotulo">
          <span className="block mb-1">Data final</span>
          <input type="date" className="controle" value={ate} onChange={(e) => setAte(e.target.value)} />
        </label>
        <label className="rotulo">
          <span className="block mb-1">CPF ou telefone</span>
          <input
            type="text"
            className="controle"
            style={{ minWidth: 220 }}
            placeholder="000.000.000-00 ou telefone"
            value={busca}
            onChange={(e) => setBusca(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                aplicar();
              }
            }}
          />
        </label>
        <div className="flex items-center gap-2">
          <button type="button" className="controle controle-primario" onClick={aplicar}>
            Aplicar
          </button>
          {naHome ? (
            <button type="button" className="controle controle-perigo" onClick={() => verErros()}>
              Erros
            </button>
          ) : (
            <button type="button" className="controle" onClick={voltar}>
              Voltar (Home)
            </button>
          )}
        </div>
      </div>

      <Afiliados avisar={setAviso} />

      {mensagemErro && (
        <div role="alert" className="cartao p-4 flex items-start justify-between gap-3" style={{ color: "var(--negativo)" }}>
          <span className="text-sm">{mensagemErro}</span>
          <button
            type="button"
            className="botao-icone"
            aria-label="Fechar aviso de erro"
            onClick={() => {
              setErroLocal(null);
              setFechadoN(consulta.n);
            }}
          >
            ×
          </button>
        </div>
      )}

      {leitura.isFetching && (
        <p role="status" className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando dados...
        </p>
      )}

      {!leitura.isFetching && d && <Resultado d={d} consulta={consulta} aoErros={verErros} aoAfiliados={verAfiliados} pagina={pagina} />}
      {!leitura.isFetching && leitura.isError && (
        <Vazio titulo="Falha ao carregar" texto="Não foi possível conectar ao servidor. Tente novamente." />
      )}

      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}

function Resultado({
  d,
  consulta,
  aoErros,
  aoAfiliados,
  pagina,
}: {
  d: Dados;
  consulta: Consulta;
  aoErros: (codigo: string) => void;
  aoAfiliados: () => void;
  pagina: (delta: number) => void;
}) {
  const f = d.filters || {};
  const view = consulta.view;
  const textoFiltro =
    view === "search"
      ? `Busca: ${seguro(d.q || consulta.q)}`
      : view === "errors" && (d.error_code || consulta.errorCode)
        ? `Erros: ${seguro(d.error_code || consulta.errorCode)}`
        : f.from || f.to
          ? `Período: ${formatarData(f.from)} a ${formatarData(f.to)}`
          : "Sem filtro de data";
  const nomeVisao = { home: "Home", search: "Busca", afiliados: "Afiliados", errors: "Erros" }[view];

  const linhas = d.rows || [];
  const totalRetornado = d.total_returned != null ? d.total_returned : linhas.length;
  const limite = d.pagination?.limit != null ? d.pagination.limit : LIMITE;
  const offset = d.pagination?.offset != null ? d.pagination.offset : consulta.offset;
  const temMais = linhas.length >= limite;

  return (
    <>
      <div className="flex flex-wrap items-center gap-3">
        <span className="selo" data-tom={view === "home" ? "ok" : "bad"}>
          {nomeVisao}
        </span>
        <span className="text-sm" style={{ color: "var(--text-secondary)" }}>
          {textoFiltro}
        </span>
      </div>

      {view === "home" && <Home d={d} aoErros={aoErros} aoAfiliados={aoAfiliados} />}

      {view === "search" && (
        <>
          <div className="flex flex-wrap gap-2">
            <Chip rotulo="Encontradas:" valor={seguro(d.total_returned != null ? d.total_returned : linhas.length)} />
          </div>
          <Pessoas linhas={linhas} vazio={{ titulo: "Nenhuma inscrição", texto: "Não achei CPF/telefone nesse valor." }} />
        </>
      )}

      {view === "afiliados" && (
        <>
          <div className="flex flex-wrap gap-2">
            <Chip rotulo="Afiliados:" valor={seguro(d.total_afiliados != null ? d.total_afiliados : totalRetornado)} />
            <Chip rotulo="Nesta página:" valor={seguro(totalRetornado)} />
          </div>
          <Pessoas
            linhas={linhas}
            vazio={{ titulo: "Nenhum afiliado", texto: "Não há inscrições de afiliados neste período." }}
          />
          <Paginacao offset={offset} limite={limite} temMais={temMais} anterior={() => pagina(-LIMITE)} proxima={() => pagina(LIMITE)} />
        </>
      )}

      {view === "errors" && (
        <>
          <div className="flex flex-wrap gap-2">
            <Chip rotulo="Erros:" valor={seguro(d.total_erros != null ? d.total_erros : totalRetornado)} />
            {(d.error_code || consulta.errorCode) && (
              <Chip
                rotulo="Filtro:"
                valor={seguro(d.error_code || consulta.errorCode)}
                filho={
                  <button type="button" className="ml-1" title="Limpar filtro" aria-label="Limpar filtro" onClick={() => aoErros("")}>
                    ×
                  </button>
                }
              />
            )}
            <Chip rotulo="Nesta página:" valor={seguro(totalRetornado)} />
            <Chip rotulo="Limit:" valor={seguro(limite)} />
            <Chip rotulo="Offset:" valor={seguro(offset)} />
          </div>
          {linhas.length === 0 ? (
            <Vazio titulo="Nenhum erro encontrado" texto="Ótima notícia! Não há erros registrados neste período." />
          ) : (
            <div className="flex flex-col gap-3">
              {linhas.map((r, i) => {
                const fim = formatarDataHora(r.data_fim || r.created_at);
                return (
                  <div key={`${r.id ?? i}-${i}`} className="cartao p-4">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="text-sm" style={{ fontWeight: 700 }} title={seguro(r.execution_id || r.id)}>
                        <Ligacao linha={r} texto={seguro(r.execution_id || r.id)} />
                      </span>
                      <div className="flex items-center gap-3">
                        {fim && (
                          <span className="text-xs" style={{ color: "var(--text-muted)" }} title="Data">
                            {fim}
                          </span>
                        )}
                        <span className="selo" data-tom="bad">
                          {seguro(r.error_code || r.etapa_erro, "Erro")}
                        </span>
                      </div>
                    </div>
                    <p className="rotulo mt-3">Mensagem de erro</p>
                    <p className="text-sm" style={{ color: "var(--negativo)" }}>
                      {seguro(r.error_message || r.erro_mensagem, "Sem mensagem")}
                    </p>
                    <Detalhes linha={r} />
                  </div>
                );
              })}
            </div>
          )}
          <Paginacao offset={offset} limite={limite} temMais={temMais} anterior={() => pagina(-LIMITE)} proxima={() => pagina(LIMITE)} />
        </>
      )}
    </>
  );
}

function Home({ d, aoErros, aoAfiliados }: { d: Dados; aoErros: (codigo: string) => void; aoAfiliados: () => void }) {
  const m = d.metrics || {};
  const recentes = d.recent || [];
  const media = m.avg_execution_seconds;
  const rotuloMedia = media != null ? `${Math.round(media * 10) / 10} segundos` : "";
  return (
    <>
      <div className="grid gap-4" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(280px, 1fr))" }}>
        <div className="cartao p-5">
          <p className="rotulo">Tempo médio</p>
          <p className="text-2xl mt-1" style={{ fontWeight: 800 }}>
            {seguro(m.avg_execution_hhmmss)}
          </p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {rotuloMedia}
          </p>
        </div>
        <div className="cartao p-5">
          <p className="rotulo">Registros</p>
          <p className="text-2xl mt-1" style={{ fontWeight: 800 }}>
            {seguro(m.total)}
          </p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {seguro(m.total_ok)} ok · {seguro(m.total_erro)} erro
          </p>
        </div>
        <button
          type="button"
          className="cartao p-5 text-left"
          title="Ver apenas inscrições de afiliados"
          onClick={aoAfiliados}
        >
          <p className="rotulo">Afiliados</p>
          <p className="text-2xl mt-1" style={{ fontWeight: 800 }}>
            {seguro(m.total_afiliados, "0")}
          </p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            de {seguro(m.total)} inscrições no período · clique para filtrar
          </p>
        </button>
        <div className="cartao p-5">
          <p className="rotulo">Erros</p>
          <Barras itens={d.errors_breakdown || []} chave="error_code" aoClicar={aoErros} />
        </div>
        <div className="cartao p-5">
          <p className="rotulo">Forma de ingresso</p>
          <Barras itens={d.tipo_inscricao || []} chave="tipo_inscricao" />
        </div>
        <div className="cartao p-5">
          <p className="rotulo">Departamento</p>
          <Barras itens={d.department || []} chave="department" />
        </div>
      </div>

      <div className="flex flex-wrap gap-2">
        <Chip rotulo="Últimos registros" />
      </div>
      {recentes.length === 0 ? (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Nenhum registro no período.
        </p>
      ) : (
        <div className="cartao overflow-hidden">
          <ul>
            {recentes.map((r, i) => (
              <li
                key={`${r.id ?? i}-${i}`}
                className="flex flex-wrap items-center gap-x-4 gap-y-1 px-5 py-3"
                style={{ borderBottom: "1px solid var(--border-subtle)" }}
              >
                <span className="text-sm" style={{ fontWeight: 700, minWidth: 150 }}>
                  <Ligacao linha={r} texto={seguro(r.cpf || "sem CPF")} />
                </span>
                <span className="text-sm flex-1" style={{ color: r.ok ? "var(--text-secondary)" : "var(--negativo)", minWidth: 180 }}>
                  {r.ok ? "Inscrição concluída" : seguro(r.error_message || r.erro_mensagem, "Erro")}
                </span>
                <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                  {formatarDataHora(r.created_at) || ""}
                </span>
                <Selo linha={r} />
              </li>
            ))}
          </ul>
        </div>
      )}
    </>
  );
}
