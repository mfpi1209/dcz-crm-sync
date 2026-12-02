import { type ReactNode, useMemo } from "react";
import {
  CAT_DIRETO,
  CAT_GOOGLE,
  CAT_META,
  ETAPAS_CANAL,
  type Dados,
  type Faixa,
  ROTULO_STATUS,
  STATUS,
  type Status,
  caminhosPorStatus,
  calcKpis,
  classificarOrigem,
  contagem,
  contagemStatus,
  dadosCanal,
  dadosFunil,
  dadosPorSessoes,
  dadosStatus,
  dadosTrafego,
  distribuicaoPalavras,
  evolucaoCursos,
  evolucaoFunil,
  evolucaoQuiz,
  evolucaoTrafego,
  fmtDia,
  fmtPct,
  funilPorCanal,
  kpisCursos,
  kpisLeads,
  kpisQuiz,
  leadsPorDia,
  leadsReais,
  listaLeads,
  origemBarras,
  origemCliques,
  pct,
  rankingCursos,
  rankingPalavras,
  statusPorDia,
  tabelaCampanhas,
  tabelaCursosFonte,
  tabelaQuizFonte,
  tabelaTrafego,
  telefoneStatus,
} from "./calculo";
import { GraficoVoc, type SerieVoc, varSerie } from "./Graficos";

/** Filtros que a tela guarda entre as abas (como os `<select>` da antiga, que não eram limpos ao trocar de aba). */
export interface Filtros {
  fonte: string;
  campanha: string;
  categoria: string;
}
interface PropsPagina {
  dados: Dados;
  faixa: Faixa;
  filtros: Filtros;
  aoFiltrar: (f: Partial<Filtros>) => void;
}

// ── cores (só variáveis do tema) ───────────────────────────────────────────
const COR_CATEGORIA: Record<string, string> = { [CAT_GOOGLE]: "--grafico-2", [CAT_META]: "--grafico-7", [CAT_DIRETO]: "--grafico-3" };
const CORES_PADRAO = ["--grafico-4", "--grafico-6", "--grafico-5", "--grafico-1", "--grafico-7", "--grafico-2", "--grafico-9"];
export const corCategoria = (cat: string, i: number) => COR_CATEGORIA[cat] || CORES_PADRAO[i % CORES_PADRAO.length];
const COR_STATUS: Record<Status, string> = { ganho: "--positivo", perdido: "--negativo", novo: "--primary", sem_match: "--text-muted" };
const COR_FUNIL = ["--grafico-2", "--grafico-6", "--grafico-6", "--grafico-7", "--grafico-3", "--grafico-5"];

const fundo = (cor: string, p = 15) => `color-mix(in srgb, var(${cor}) ${p}%, transparent)`;
const tomTaxa = (v: number) => (v >= 30 ? "var(--positivo)" : v >= 15 ? "var(--aviso)" : "var(--negativo)");
const tomAbandono = (v: number) => (v >= 50 ? "var(--negativo)" : v >= 25 ? "var(--aviso)" : "var(--positivo)");

// ── peças ──────────────────────────────────────────────────────────────────
function Icone({ nome, tamanho = 18 }: { nome: string; tamanho?: number }) {
  return (
    <span className="material-symbols-outlined" style={{ fontSize: tamanho }} aria-hidden>
      {nome}
    </span>
  );
}

function SeloCor({ cor, children }: { cor: string; children: ReactNode }) {
  return (
    <span className="selo" style={{ color: `var(${cor})`, background: fundo(cor) }}>
      {children}
    </span>
  );
}

export interface ItemKpi {
  rotulo: string;
  valor: string | number;
  icone: string;
  cor: string;
  sub?: string;
  pequeno?: boolean;
}
function GradeKpi({ itens, id }: { itens: ItemKpi[]; id: string }) {
  return (
    <div className="grid gap-4 [grid-template-columns:repeat(auto-fit,minmax(180px,1fr))]" data-teste={id}>
      {itens.map((k) => (
        <div key={k.rotulo} className="cartao flex flex-col gap-2 p-4">
          <div className="flex items-center justify-between gap-2">
            <span className="rotulo">{k.rotulo}</span>
            <span className="flex h-8 w-8 items-center justify-center rounded-lg" style={{ background: fundo(k.cor, 14), color: `var(${k.cor})` }}>
              <Icone nome={k.icone} />
            </span>
          </div>
          <p className={`${k.pequeno ? "text-xl" : "text-3xl"} font-bold tabular-nums`} style={{ color: `var(${k.cor})` }} data-teste={`${id}:${k.rotulo}`}>
            {k.valor}
          </p>
          {k.sub && (
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              {k.sub}
            </p>
          )}
        </div>
      ))}
    </div>
  );
}

function Secao({ titulo, icone, children }: { titulo: string; icone: string; children: ReactNode }) {
  return (
    <section className="cartao flex flex-col gap-3 p-5" aria-label={titulo}>
      <h2 className="flex items-center gap-2 text-sm font-semibold">
        <Icone nome={icone} />
        {titulo}
      </h2>
      {children}
    </section>
  );
}

function Vazio({ icone, texto }: { icone: string; texto: string }) {
  return (
    <div className="flex h-full min-h-[8rem] flex-col items-center justify-center gap-2 text-sm" style={{ color: "var(--text-muted)" }}>
      <Icone nome={icone} tamanho={36} />
      <p>{texto}</p>
    </div>
  );
}

/** Área de um gráfico: altura fixa; sem dados mostra o aviso no lugar. */
function Quadro({ alto = 320, vazio, icone = "bar_chart", textoVazio = "Sem dados", children }: { alto?: number; vazio: boolean; icone?: string; textoVazio?: string; children: ReactNode }) {
  return (
    <div className="relative" style={{ height: alto }}>
      {vazio ? <Vazio icone={icone} texto={textoVazio} /> : children}
    </div>
  );
}

function Tabela({ colunas, id, children, vazio }: { colunas: string[]; id: string; children: ReactNode; vazio: boolean }) {
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao" data-teste={id}>
        <thead>
          <tr>
            {colunas.map((c) => (
              <th key={c} className="text-left">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {vazio ? (
            <tr>
              <td colSpan={colunas.length} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                Sem dados
              </td>
            </tr>
          ) : (
            children
          )}
        </tbody>
      </table>
    </div>
  );
}

const Duas = ({ children }: { children: ReactNode }) => <div className="grid gap-6 lg:grid-cols-2">{children}</div>;

function Campo({ rotulo, valor, opcoes, vazio, aoMudar, id }: { rotulo: string; valor: string; opcoes: string[]; vazio: string; aoMudar: (v: string) => void; id: string }) {
  return (
    <select className="controle" aria-label={rotulo} value={opcoes.includes(valor) ? valor : ""} onChange={(e) => aoMudar(e.target.value)} data-teste={id}>
      <option value="">{vazio}</option>
      {opcoes.map((o) => (
        <option key={o} value={o}>
          {o}
        </option>
      ))}
    </select>
  );
}

const unicos = (v: (string | null | undefined)[]) => [...new Set(v.filter(Boolean) as string[])].sort();

// ── 1. Funil ───────────────────────────────────────────────────────────────
export function PaginaFunil({ dados, faixa, filtros, aoFiltrar }: PropsPagina) {
  const fontes = useMemo(() => unicos(dados.sessoes.map((s) => s.utm_source)), [dados]);
  const campanhas = useMemo(() => unicos(dados.sessoes.map((s) => s.utm_campaign)), [dados]);
  const f = useMemo(() => dadosFunil(dados, faixa, filtros.fonte, filtros.campanha), [dados, faixa, filtros.fonte, filtros.campanha]);
  const k = useMemo(() => calcKpis(f), [f]);
  const evolucao = useMemo(() => evolucaoFunil(f.eventos), [f]);
  const linhas = useMemo(() => tabelaCampanhas(f), [f]);

  const cartoes: ItemKpi[] = [
    { rotulo: "Visitantes", valor: k.landing, icone: "people", cor: "--grafico-2", sub: "sessões únicas" },
    { rotulo: "Quiz iniciados", valor: k.quiz_start, icone: "play_circle", cor: "--grafico-6", sub: "sessões únicas" },
    { rotulo: "Quiz completos", valor: k.quiz_submit, icone: "check_circle", cor: "--grafico-6", sub: "sessões únicas" },
    { rotulo: "Leads enviados", valor: k.leads, icone: "person_add", cor: "--grafico-3", sub: "telefones únicos" },
    { rotulo: "Taxa de lead", valor: k.lead_rate, icone: "percent", cor: "--grafico-4", sub: "leads / visitantes" },
    { rotulo: "Leads duplicados", valor: k.leads_dup, icone: "content_copy", cor: "--grafico-10", sub: "mesmo telefone" },
    { rotulo: "Resultado", valor: k.result_view, icone: "emoji_events", cor: "--grafico-4", sub: "sessões únicas" },
    { rotulo: "Cliques em curso", valor: k.course_click, icone: "school", cor: "--grafico-5", sub: "sessões únicas" },
  ];
  const taxas = [
    { rotulo: "Taxa de início do quiz", v: pct(k.quiz_start, k.landing), cor: "--grafico-6", detalhe: `${k.quiz_start} de ${k.landing}` },
    { rotulo: "Taxa de conclusão do quiz", v: pct(k.quiz_submit, k.quiz_start), cor: "--grafico-6", detalhe: `${k.quiz_submit} de ${k.quiz_start}` },
    { rotulo: "Taxa de lead", v: pct(k.leads, k.quiz_submit), cor: "--grafico-3", detalhe: `${k.leads} de ${k.quiz_submit}` },
    { rotulo: "Taxa de clique em curso", v: pct(k.course_click, k.result_view), cor: "--grafico-5", detalhe: `${k.course_click} de ${k.result_view}` },
    { rotulo: "Taxa de ver curso sem quiz", v: pct(k.direct_click, k.landing), cor: "--grafico-4", detalhe: `${k.direct_click} de ${k.landing}` },
  ];
  const etapas = [
    { rotulo: "Visitantes", n: k.landing },
    { rotulo: "Quiz iniciados", n: k.quiz_start },
    { rotulo: "Quiz completos", n: k.quiz_submit },
    { rotulo: "Leads enviados", n: k.leads },
    { rotulo: "Resultado", n: k.result_view },
    { rotulo: "Cliques em curso", n: k.course_click },
  ];
  const maximo = Math.max(etapas[0].n, 1);
  const series: SerieVoc[] = evolucao.series.map((s, i) => ({ rotulo: s.rotulo, dados: s.dados, cor: varSerie(i + 1) }));

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-wrap gap-2">
        <Campo id="filtro-fonte" rotulo="Fonte" valor={filtros.fonte} opcoes={fontes} vazio="Todas as fontes" aoMudar={(v) => aoFiltrar({ fonte: v })} />
        <Campo id="filtro-campanha" rotulo="Campanha" valor={filtros.campanha} opcoes={campanhas} vazio="Todas as campanhas" aoMudar={(v) => aoFiltrar({ campanha: v })} />
      </div>
      <GradeKpi id="kpis-funil" itens={cartoes} />
      <div className="grid gap-4 [grid-template-columns:repeat(auto-fit,minmax(170px,1fr))]">
        {taxas.map((t) => (
          <div key={t.rotulo} className="cartao flex flex-col gap-2 p-4">
            <span className="rotulo">{t.rotulo}</span>
            <p className="text-2xl font-bold tabular-nums" style={{ color: `var(${t.cor})` }}>
              {fmtPct(t.v)}
            </p>
            <div className="h-1.5 overflow-hidden rounded-full" style={{ background: "var(--surface-variant)" }}>
              <div className="h-full rounded-full" style={{ width: `${Math.min(t.v, 100)}%`, background: `var(${t.cor})` }} />
            </div>
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>
              {t.detalhe}
            </span>
          </div>
        ))}
      </div>
      <Secao titulo="Funil de conversão" icone="filter_alt">
        <div className="flex flex-col gap-1" data-teste="funil">
          {etapas.map((e, i) => (
            <div key={e.rotulo}>
              <div className="flex items-center gap-3">
                <span className="w-28 shrink-0 text-right text-xs sm:w-36" style={{ color: "var(--text-secondary)" }}>
                  {e.rotulo}
                </span>
                <div className="flex-1">
                  <div
                    className="flex h-9 min-w-[5rem] items-center justify-between rounded-md px-3"
                    style={{ width: `${Math.max((e.n / maximo) * 100, 12)}%`, background: `var(${COR_FUNIL[i]})`, color: "var(--texto-sobre-cor)" }}
                  >
                    <span className="text-sm font-bold">{e.n}</span>
                    <span className="text-xs font-semibold">{fmtPct(pct(e.n, etapas[0].n))}</span>
                  </div>
                </div>
              </div>
              {i < etapas.length - 1 && (
                <p className="py-0.5 text-center text-xs" style={{ color: "var(--text-muted)" }}>
                  {"▼ "}
                  {etapas[i].n - etapas[i + 1].n >= 0 ? "-" + (etapas[i].n - etapas[i + 1].n) : "+" + Math.abs(etapas[i].n - etapas[i + 1].n)} ({fmtPct(pct(etapas[i + 1].n, e.n))} de conversão)
                </p>
              )}
            </div>
          ))}
        </div>
      </Secao>
      <Secao titulo="Evolução diária" icone="show_chart">
        <Quadro vazio={!evolucao.dias.length} textoVazio="Sem dados para o período">
          <GraficoVoc tipo="line" rotulos={evolucao.dias.map(fmtDia)} series={series} legenda descricao="Evolução diária do funil, em sessões únicas por dia" />
        </Quadro>
      </Secao>
      <Secao titulo="Desempenho por fonte e campanha" icone="campaign">
        <Tabela id="tabela-campanhas" vazio={!linhas.length} colunas={["Fonte", "Campanha", "Sessões", "Quiz iniciados", "Quiz completos", "Leads", "Taxa de lead"]}>
          {linhas.map((r) => (
            <tr key={r.fonte + "||" + r.campanha}>
              <td>
                <SeloCor cor="--primary">{r.fonte}</SeloCor>
              </td>
              <td>{r.campanha}</td>
              <td className="tabular-nums">{r.sessoes}</td>
              <td className="tabular-nums">{r.quizIniciados}</td>
              <td className="tabular-nums">{r.quizCompletos}</td>
              <td className="tabular-nums">{r.leads}</td>
              <td className="font-semibold tabular-nums" style={{ color: tomTaxa(r.taxa) }}>
                {fmtPct(r.taxa)}
              </td>
            </tr>
          ))}
        </Tabela>
      </Secao>
    </div>
  );
}

// ── 2. Tráfego ─────────────────────────────────────────────────────────────
export function PaginaTrafego({ dados, faixa, filtros, aoFiltrar }: PropsPagina) {
  const categorias = useMemo(() => unicos(dados.sessoes.map((s) => classificarOrigem(s))), [dados]);
  const t = useMemo(() => dadosTrafego(dados, faixa, filtros.categoria), [dados, faixa, filtros.categoria]);
  const barras = useMemo(() => origemBarras(t), [t]);
  const linhas = useMemo(() => tabelaTrafego(t), [t]);
  const evolucao = useMemo(() => evolucaoTrafego(t.sessoes), [t]);
  const cats = new Set(t.sessoes.map((s) => s.categoria));

  const seriesBarras: SerieVoc[] = [
    { rotulo: "Sessões", dados: barras.sessoes, cor: barras.categorias.map((c, i) => corCategoria(c, i)) },
    { rotulo: "Leads", dados: barras.leads, cor: "--grafico-3" },
    { rotulo: "Quiz iniciados", dados: barras.quiz, cor: "--grafico-6" },
  ];
  const seriesEvolucao: SerieVoc[] = evolucao.categorias.map((c, i) => ({ rotulo: c, dados: evolucao.dados[i], cor: corCategoria(c, i), preenchida: true }));

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-wrap gap-2">
        <Campo id="filtro-categoria" rotulo="Categoria" valor={filtros.categoria} opcoes={categorias} vazio="Todas as categorias" aoMudar={(v) => aoFiltrar({ categoria: v })} />
      </div>
      <GradeKpi id="kpis-trafego" itens={[{ rotulo: "Fontes ativas", valor: cats.size, icone: "hub", cor: "--grafico-5", sub: "categorias de origem" }]} />
      <Secao titulo="Sessões e leads por origem" icone="bar_chart">
        <Quadro vazio={!barras.categorias.length}>
          <GraficoVoc tipo="bar" horizontal rotulos={barras.categorias} series={seriesBarras} legenda descricao="Sessões, leads e quizes iniciados por categoria de origem" />
        </Quadro>
      </Secao>
      <Secao titulo="Detalhamento por fonte, meio e campanha" icone="table_chart">
        <Tabela id="tabela-trafego" vazio={!linhas.length} colunas={["Categoria", "Fonte", "Meio", "Campanha", "Sessões", "Quiz iniciado", "Quiz completo", "Leads", "Taxa de lead"]}>
          {linhas.map((r) => (
            <tr key={`${r.categoria}||${r.fonte}||${r.meio}||${r.campanha}`}>
              <td>
                <SeloCor cor={corCategoria(r.categoria, 0)}>{r.categoria}</SeloCor>
              </td>
              <td>{r.fonte}</td>
              <td>{r.meio}</td>
              <td>{r.campanha}</td>
              <td className="tabular-nums">{r.sessoes}</td>
              <td className="tabular-nums">{r.quizIniciados}</td>
              <td className="tabular-nums">{r.quizCompletos}</td>
              <td className="tabular-nums">{r.leads}</td>
              <td className="font-semibold tabular-nums" style={{ color: tomTaxa(r.taxa) }}>
                {fmtPct(r.taxa)}
              </td>
            </tr>
          ))}
        </Tabela>
      </Secao>
      <Secao titulo="Evolução diária por origem" icone="timeline">
        <Quadro vazio={!evolucao.dias.length}>
          <GraficoVoc tipo="line" rotulos={evolucao.dias.map(fmtDia)} series={seriesEvolucao} legenda descricao="Sessões por dia e por categoria de origem" />
        </Quadro>
      </Secao>
    </div>
  );
}
// ── 3. Quiz ────────────────────────────────────────────────────────────────
export function PaginaQuiz({ dados, faixa }: PropsPagina) {
  const q = useMemo(() => dadosPorSessoes(dados, faixa), [dados, faixa]);
  const k = useMemo(() => kpisQuiz(q.eventos), [q]);
  const escolhidas = useMemo(() => rankingPalavras(q.eventos, "word_selected"), [q]);
  const removidas = useMemo(() => rankingPalavras(q.eventos, "word_unselected"), [q]);
  const dist = useMemo(() => distribuicaoPalavras(q.eventos), [q]);
  const evolucao = useMemo(() => evolucaoQuiz(q.eventos), [q]);
  const linhas = useMemo(() => tabelaQuizFonte(dados, q), [dados, q]);
  const cores = ["--grafico-6", "--grafico-3", "--grafico-2"];

  return (
    <div className="flex flex-col gap-6">
      <GradeKpi
        id="kpis-quiz"
        itens={[
          { rotulo: "Seleções de palavras", valor: k.selecoes, icone: "touch_app", cor: "--grafico-6" },
          { rotulo: "Média de palavras por sessão", valor: k.media, icone: "calculate", cor: "--grafico-2" },
          { rotulo: "Quiz completos", valor: k.completos, icone: "check_circle", cor: "--grafico-3" },
          { rotulo: "Taxa de abandono do quiz", valor: fmtPct(k.abandono), icone: "exit_to_app", cor: "--grafico-1" },
        ]}
      />
      <Duas>
        <Secao titulo="Palavras mais escolhidas" icone="thumb_up">
          <Quadro alto={360} vazio={!escolhidas.length}>
            <GraficoVoc tipo="bar" horizontal rotulos={escolhidas.map((s) => s[0])} series={[{ rotulo: "Seleções", dados: escolhidas.map((s) => s[1]), cor: "--grafico-6" }]} descricao="Palavras mais escolhidas no quiz" />
          </Quadro>
        </Secao>
        <Secao titulo="Palavras removidas" icone="thumb_down">
          <Quadro alto={360} vazio={!removidas.length} icone="do_not_disturb" textoVazio="Sem remoções registradas">
            <GraficoVoc tipo="bar" horizontal rotulos={removidas.map((s) => s[0])} series={[{ rotulo: "Remoções", dados: removidas.map((s) => s[1]), cor: "--grafico-1" }]} descricao="Palavras mais removidas no quiz" />
          </Quadro>
        </Secao>
      </Duas>
      <Secao titulo="Distribuição: quantas palavras por sessão" icone="equalizer">
        <Quadro vazio={!dist.rotulos.length}>
          <GraficoVoc tipo="bar" rotulos={dist.rotulos} series={[{ rotulo: "Sessões", dados: dist.valores, cor: "--grafico-6" }]} espessura={64} descricao="Quantidade de sessões por número de palavras escolhidas" />
        </Quadro>
      </Secao>
      <Secao titulo="Evolução diária do quiz" icone="show_chart">
        <Quadro vazio={!evolucao.dias.length}>
          <GraficoVoc tipo="line" rotulos={evolucao.dias.map(fmtDia)} series={evolucao.series.map((s, i) => ({ rotulo: s.rotulo, dados: s.dados, cor: cores[i] }))} legenda descricao="Quizes iniciados, completos e seleções por dia" />
        </Quadro>
      </Secao>
      <Secao titulo="Comparação por fonte" icone="compare">
        <Tabela id="tabela-quiz-fonte" vazio={!linhas.length} colunas={["Fonte", "Quiz iniciado", "Quiz completo", "Abandono", "Taxa de abandono", "Média de palavras", "Total de seleções"]}>
          {linhas.map((r) => (
            <tr key={r.categoria}>
              <td>
                <SeloCor cor={corCategoria(r.categoria, 0)}>{r.categoria}</SeloCor>
              </td>
              <td className="tabular-nums">{r.iniciados}</td>
              <td className="tabular-nums">{r.completos}</td>
              <td className="tabular-nums">{r.abandono}</td>
              <td className="font-semibold tabular-nums" style={{ color: tomAbandono(r.taxaAbandono) }}>
                {fmtPct(r.taxaAbandono)}
              </td>
              <td className="tabular-nums">{r.media}</td>
              <td className="tabular-nums">{r.selecoes}</td>
            </tr>
          ))}
        </Tabela>
      </Secao>
    </div>
  );
}

// ── 4. Leads ───────────────────────────────────────────────────────────────
export function PaginaLeads({ dados, faixa }: PropsPagina) {
  const leads = useMemo(() => leadsReais(dados, faixa), [dados, faixa]);
  // O "hoje" da antiga é a data UTC do navegador (toISOString), igual ao dia gravado nos created_at.
  const k = useMemo(() => kpisLeads(leads, new Date().toISOString().substring(0, 10)), [leads]);
  const perfis = useMemo(() => contagem(leads, "quiz_profile", "Sem perfil"), [leads]);
  const cursos = useMemo(() => contagem(leads, "recommended_course", "Sem curso"), [leads]);
  const porDia = useMemo(() => leadsPorDia(leads), [leads]);
  const lista = useMemo(() => listaLeads(dados, leads), [dados, leads]);

  return (
    <div className="flex flex-col gap-6">
      <GradeKpi
        id="kpis-leads"
        itens={[
          { rotulo: "Total de leads", valor: k.total, icone: "people", cor: "--grafico-3" },
          { rotulo: "Leads hoje", valor: k.hoje, icone: "today", cor: "--grafico-2" },
          { rotulo: "Perfis diferentes", valor: k.perfis, icone: "fingerprint", cor: "--grafico-6" },
          { rotulo: "Cursos recomendados", valor: k.cursos, icone: "school", cor: "--grafico-4" },
        ]}
      />
      <Duas>
        <Secao titulo="Leads por perfil vocacional" icone="donut_large">
          <Quadro alto={300} vazio={!perfis.length} icone="donut_large">
            <GraficoVoc tipo="doughnut" legenda rotulos={perfis.map((s) => s[0])} series={[{ rotulo: "Leads", dados: perfis.map((s) => s[1]), cor: perfis.map((_, i) => varSerie(i + 5)) }]} descricao="Leads por perfil vocacional" />
          </Quadro>
        </Secao>
        <Secao titulo="Leads por curso recomendado" icone="school">
          <Quadro alto={300} vazio={!cursos.length} icone="school">
            <GraficoVoc tipo="bar" rotulos={cursos.map((s) => s[0])} series={[{ rotulo: "Leads", dados: cursos.map((s) => s[1]), cor: "--grafico-3" }]} espessura={56} descricao="Leads por curso recomendado" />
          </Quadro>
        </Secao>
      </Duas>
      <Secao titulo="Leads por dia" icone="show_chart">
        <Quadro vazio={!porDia.dias.length}>
          <GraficoVoc tipo="line" rotulos={porDia.dias.map(fmtDia)} series={[{ rotulo: "Leads", dados: porDia.valores, cor: "--grafico-3", preenchida: true }]} descricao="Leads por dia" />
        </Quadro>
      </Secao>
      <Secao titulo="Lista de leads" icone="list_alt">
        <div className="overflow-x-auto">
          <table className="tabela-cartao" data-teste="tabela-leads">
            <thead>
              <tr>
                {["Data", "Nome", "Telefone", "Perfil", "Curso", "Fonte"].map((c) => (
                  <th key={c} className="text-left">
                    {c}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {lista.length === 0 ? (
                <tr>
                  <td colSpan={6} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                    Sem leads
                  </td>
                </tr>
              ) : (
                lista.map((l, i) => (
                  <tr key={i}>
                    <td className="whitespace-nowrap">{l.criado}</td>
                    <td>{l.nome}</td>
                    <td>{l.telefone}</td>
                    <td>{l.perfil ? <SeloCor cor="--grafico-6">{l.perfil}</SeloCor> : "—"}</td>
                    <td>{l.curso ? <SeloCor cor="--grafico-3">{l.curso}</SeloCor> : "—"}</td>
                    <td>
                      <SeloCor cor={corCategoria(l.fonte, 0)}>{l.fonte}</SeloCor>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </Secao>
    </div>
  );
}

// ── 5. Cursos ──────────────────────────────────────────────────────────────
export function PaginaCursos({ dados, faixa }: PropsPagina) {
  const c = useMemo(() => dadosPorSessoes(dados, faixa), [dados, faixa]);
  const k = useMemo(() => kpisCursos(c.eventos), [c]);
  const ranking = useMemo(() => rankingCursos(c.eventos), [c]);
  const origem = useMemo(() => origemCliques(c.eventos), [c]);
  const evolucao = useMemo(() => evolucaoCursos(c.eventos), [c]);
  const linhas = useMemo(() => tabelaCursosFonte(dados, c.eventos), [dados, c]);

  return (
    <div className="flex flex-col gap-6">
      <GradeKpi
        id="kpis-cursos"
        itens={[
          { rotulo: "Cliques em curso", valor: k.cliques, icone: "ads_click", cor: "--grafico-2" },
          { rotulo: "Cliques direto (sem quiz)", valor: k.diretos, icone: "shortcut", cor: "--grafico-4" },
          { rotulo: "Curso mais clicado", valor: k.maisClicado, icone: "emoji_events", cor: "--grafico-3", pequeno: true },
          { rotulo: "Taxa de clique após resultado", valor: fmtPct(k.taxaApos), icone: "percent", cor: "--grafico-6" },
          { rotulo: "Taxa de clique direto", valor: fmtPct(k.taxaDireto), icone: "percent", cor: "--grafico-1" },
        ]}
      />
      <Duas>
        <Secao titulo="Ranking de cursos mais clicados" icone="emoji_events">
          <Quadro alto={320} vazio={!ranking.length} icone="school" textoVazio="Sem cliques em cursos">
            <GraficoVoc tipo="bar" horizontal rotulos={ranking.map((s) => s[0])} series={[{ rotulo: "Cliques", dados: ranking.map((s) => s[1]), cor: "--grafico-3" }]} descricao="Cursos mais clicados" />
          </Quadro>
        </Secao>
        <Secao titulo="Cliques: após quiz e direto" icone="compare_arrows">
          <Quadro alto={320} vazio={origem.vazio} icone="compare_arrows">
            <GraficoVoc
              tipo="bar"
              rotulos={origem.rotulos}
              series={[
                { rotulo: "Após quiz", dados: origem.apos, cor: "--grafico-6" },
                { rotulo: "Direto", dados: origem.direto, cor: "--grafico-4" },
              ]}
              legenda
              espessura={40}
              descricao="Cliques em curso depois do quiz e diretos"
            />
          </Quadro>
        </Secao>
      </Duas>
      <Secao titulo="Cliques em cursos por dia" icone="show_chart">
        <Quadro vazio={!evolucao.dias.length}>
          <GraficoVoc
            tipo="line"
            rotulos={evolucao.dias.map(fmtDia)}
            series={[
              { rotulo: "Clique em curso", dados: evolucao.curso, cor: "--grafico-3", preenchida: true },
              { rotulo: "Clique direto", dados: evolucao.direto, cor: "--grafico-4", preenchida: true },
            ]}
            legenda
            descricao="Cliques em curso e cliques diretos por dia"
          />
        </Quadro>
      </Secao>
      <Secao titulo="Interesse por fonte" icone="table_chart">
        <Tabela id="tabela-cursos-fonte" vazio={!linhas.length} colunas={["Fonte", "Cliques em curso", "Cliques direto", "Total", "Curso mais clicado", "Taxa de clique (após resultado)"]}>
          {linhas.map((r) => (
            <tr key={r.categoria}>
              <td>
                <SeloCor cor={corCategoria(r.categoria, 0)}>{r.categoria}</SeloCor>
              </td>
              <td className="tabular-nums">{r.cliquesCurso}</td>
              <td className="tabular-nums">{r.cliquesDireto}</td>
              <td className="font-bold tabular-nums">{r.total}</td>
              <td>
                <SeloCor cor="--grafico-3">{r.maisClicado}</SeloCor>
              </td>
              <td className="font-semibold tabular-nums" style={{ color: tomTaxa(r.taxaApos) }}>
                {fmtPct(r.taxaApos)}
              </td>
            </tr>
          ))}
        </Tabela>
      </Secao>
    </div>
  );
}

// ── 6. Funil por canal ─────────────────────────────────────────────────────
export function PaginaCanal({ dados, faixa }: PropsPagina) {
  const c = useMemo(() => dadosCanal(dados, faixa), [dados, faixa]);
  const linhas = useMemo(() => funilPorCanal(c), [c]);
  const maxCol = ETAPAS_CANAL.map((_, i) => Math.max(...linhas.map((r) => r.contagens[i]), 1));
  const taxas = ETAPAS_CANAL.slice(1).map((e, i) => ETAPAS_CANAL[i].rotulo + " → " + e.rotulo);
  const series: SerieVoc[] = ETAPAS_CANAL.map((e, i) => ({ rotulo: e.rotulo, dados: linhas.map((r) => r.contagens[i]), cor: varSerie(i + 1) }));

  return (
    <div className="flex flex-col gap-6">
      <Secao titulo="Funil completo por canal (mapa de calor)" icone="grid_on">
        <div className="overflow-x-auto">
          <table className="tabela-cartao" data-teste="mapa-canal">
            <thead>
              <tr>
                <th className="text-left">Canal</th>
                {ETAPAS_CANAL.map((e) => (
                  <th key={e.evento} className="text-left">
                    {e.rotulo}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {linhas.length === 0 ? (
                <tr>
                  <td colSpan={ETAPAS_CANAL.length + 1} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                    Sem dados
                  </td>
                </tr>
              ) : (
                linhas.map((r) => (
                  <tr key={r.nome}>
                    <td>
                      <SeloCor cor={corCategoria(r.nome, 0)}>{r.nome}</SeloCor>
                    </td>
                    {r.contagens.map((v, i) => (
                      <td key={i}>
                        <span
                          className="inline-flex flex-col items-center rounded-md px-2 py-1 text-sm font-semibold tabular-nums"
                          style={{ background: v === 0 ? "var(--surface-variant)" : `color-mix(in srgb, var(--primary) ${Math.round((0.08 + (v / maxCol[i]) * 0.5) * 100)}%, transparent)` }}
                        >
                          {v}
                          <span className="text-[10px] font-normal" style={{ color: "var(--text-muted)" }}>
                            {i > 0 ? fmtPct(r.contagens[0] > 0 ? pct(v, r.contagens[0]) : 0) : "—"}
                          </span>
                        </span>
                      </td>
                    ))}
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </Secao>
      <Secao titulo="Taxas de conversão entre etapas por canal" icone="swap_vert">
        <div className="overflow-x-auto">
          <table className="tabela-cartao" data-teste="taxas-canal">
            <thead>
              <tr>
                <th className="text-left">Canal</th>
                {taxas.map((t) => (
                  <th key={t} className="text-left">
                    {t}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {linhas.length === 0 ? (
                <tr>
                  <td colSpan={taxas.length + 1} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                    Sem dados
                  </td>
                </tr>
              ) : (
                linhas.map((r) => (
                  <tr key={r.nome}>
                    <td>
                      <SeloCor cor={corCategoria(r.nome, 0)}>{r.nome}</SeloCor>
                    </td>
                    {taxas.map((_, j) => {
                      const i = j + 1;
                      const taxa = pct(r.contagens[i], r.contagens[i - 1]);
                      const sem = r.contagens[i - 1] === 0;
                      const cor = sem ? "--text-muted" : taxa >= 60 ? "--positivo" : taxa >= 30 ? "--aviso" : "--negativo";
                      return (
                        <td key={j}>
                          <span className="inline-flex rounded-md px-2 py-1 text-sm font-semibold tabular-nums" style={{ color: `var(${cor})`, background: sem ? "transparent" : fundo(cor, 14) }}>
                            {sem ? "—" : fmtPct(taxa)}
                          </span>
                        </td>
                      );
                    })}
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </Secao>
      <Secao titulo="Comparação visual do funil por canal" icone="stacked_bar_chart">
        <Quadro alto={380} vazio={!linhas.length} icone="stacked_bar_chart">
          <GraficoVoc tipo="bar" rotulos={linhas.map((r) => r.nome)} series={series} legenda espessura={48} descricao="Etapas do funil por canal de origem" />
        </Quadro>
      </Secao>
    </div>
  );
}

// ── 7. Status comercial ────────────────────────────────────────────────────
function SeloStatus({ status }: { status: string }) {
  const rotulo = (ROTULO_STATUS as Record<string, string>)[status] ?? status;
  if (status === "ganho") return <span className="selo" data-tom="ok">{rotulo}</span>;
  if (status === "perdido") return <span className="selo" data-tom="bad">{rotulo}</span>;
  if (status === "novo") return <SeloCor cor="--primary">{rotulo}</SeloCor>;
  return <span className="selo" data-tom="neutral">{rotulo}</span>;
}

function Caminho({ passos }: { passos: string[] }) {
  return (
    <div className="flex flex-wrap items-center gap-1">
      {passos.map((p, i) => (
        <span key={i} className="flex items-center gap-1">
          {i > 0 && <span style={{ color: "var(--text-muted)" }}>→</span>}
          <span className="rounded px-1.5 py-0.5 text-xs" style={{ background: "var(--surface-variant)" }}>
            {p}
          </span>
        </span>
      ))}
    </div>
  );
}

export function PaginaStatus({ dados, faixa }: PropsPagina) {
  const d = useMemo(() => dadosStatus(dados, faixa), [dados, faixa]);
  const c = useMemo(() => contagemStatus(d), [d]);
  const origens = useMemo(() => {
    const m: Record<string, number> = {};
    for (const x of d) m[x.fonte] = (m[x.fonte] || 0) + 1;
    return Object.entries(m).sort((a, b) => b[1] - a[1]);
  }, [d]);
  const dias = useMemo(() => statusPorDia(d), [d]);
  const caminhos = useMemo(() => caminhosPorStatus(d), [d]);
  const detalhe = useMemo(() => [...d].sort((a, b) => b.data.localeCompare(a.data)), [d]);
  const presentes = STATUS.filter((s) => c[s] > 0);

  return (
    <div className="flex flex-col gap-6">
      <GradeKpi
        id="kpis-status"
        itens={[
          { rotulo: "Leads comparados", valor: d.length, icone: "compare_arrows", cor: "--grafico-6" },
          { rotulo: "Ganhos", valor: c.ganho, icone: "emoji_events", cor: "--positivo" },
          { rotulo: "Perdidos", valor: c.perdido, icone: "cancel", cor: "--negativo" },
          { rotulo: "Novos", valor: c.novo, icone: "fiber_new", cor: "--primary" },
          { rotulo: "Sem match", valor: c.sem_match, icone: "help_outline", cor: "--text-muted" },
        ]}
      />
      <Duas>
        <Secao titulo="Distribuição por status" icone="donut_large">
          <Quadro alto={300} vazio={!d.length} icone="donut_large">
            <GraficoVoc
              tipo="doughnut"
              legenda
              porcentagem
              rotulos={presentes.map((s) => ROTULO_STATUS[s])}
              series={[{ rotulo: "Leads", dados: presentes.map((s) => c[s]), cor: presentes.map((s) => COR_STATUS[s]) }]}
              descricao="Leads por status comercial"
            />
          </Quadro>
        </Secao>
        <Secao titulo="Leads por fonte de tráfego" icone="leaderboard">
          <Quadro alto={300} vazio={!d.length} icone="pie_chart">
            <GraficoVoc
              tipo="doughnut"
              legenda
              porcentagem
              rotulos={origens.map(([n]) => n)}
              series={[{ rotulo: "Leads", dados: origens.map(([, v]) => v), cor: origens.map(([n], i) => corCategoria(n, i)) }]}
              descricao="Leads por fonte de tráfego"
            />
          </Quadro>
        </Secao>
      </Duas>
      <Secao titulo="Evolução por dia" icone="timeline">
        <Quadro alto={300} vazio={!d.length} icone="timeline">
          <GraficoVoc
            tipo="bar"
            legenda
            totalNaDica
            rotulos={dias.dias.map(fmtDia)}
            series={STATUS.map((s) => ({ rotulo: ROTULO_STATUS[s], dados: dias.dias.map((dia) => dias.dados[dia][s]), cor: COR_STATUS[s] }))}
            espessura={28}
            descricao="Leads por dia e por status comercial"
          />
        </Quadro>
      </Secao>
      <Secao titulo="Caminhos mais comuns por status" icone="route">
        <div className="overflow-x-auto">
          <table className="tabela-cartao" data-teste="tabela-caminhos">
            <thead>
              <tr>
                {["Status", "Caminho", "Total", "%"].map((t) => (
                  <th key={t} className="text-left">
                    {t}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {caminhos.length === 0 ? (
                <tr>
                  <td colSpan={4} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                    Sem dados
                  </td>
                </tr>
              ) : (
                caminhos.flatMap((g) =>
                  g.linhas.map((l, i) => (
                    <tr key={g.status + i}>
                      {i === 0 && (
                        <td rowSpan={g.linhas.length}>
                          <SeloStatus status={g.status} />
                        </td>
                      )}
                      <td>
                        <Caminho passos={l.caminho} />
                      </td>
                      <td className="tabular-nums">{l.total}</td>
                      <td className="font-semibold tabular-nums">{fmtPct(l.taxa)}</td>
                    </tr>
                  )),
                )
              )}
            </tbody>
          </table>
        </div>
      </Secao>
      <Secao titulo="Detalhamento de leads" icone="table_chart">
        <div className="overflow-x-auto">
          <table className="tabela-cartao" data-teste="tabela-status">
            <thead>
              <tr>
                {["Data", "Telefone", "Nome", "Fonte", "Meio", "Status", "Caminho"].map((t) => (
                  <th key={t} className="text-left">
                    {t}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {detalhe.length === 0 ? (
                <tr>
                  <td colSpan={7} className="py-6 text-center" style={{ color: "var(--text-muted)" }}>
                    Sem dados
                  </td>
                </tr>
              ) : (
                detalhe.map((x, i) => (
                  <tr key={i}>
                    <td>{fmtDia(x.data)}</td>
                    <td className="whitespace-nowrap">{telefoneStatus(x.telefone)}</td>
                    <td>{x.nome}</td>
                    <td>{x.fonteUtm}</td>
                    <td>{x.meioUtm}</td>
                    <td>
                      <SeloStatus status={x.status} />
                    </td>
                    <td>
                      <Caminho passos={x.caminho} />
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </Secao>
    </div>
  );
}
