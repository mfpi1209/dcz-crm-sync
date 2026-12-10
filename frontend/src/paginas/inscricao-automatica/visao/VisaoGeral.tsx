import type { CSSProperties } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { type Automacao, chamar } from "../api";
import { chaves } from "../chaves";
import type { ConfigMotores, RespostaFila, SaudeDetalhada } from "../tipos";
import { duracao, textoErro, NOME_MOTOR } from "../ui/formato";
import { postar } from "../ui/chamarOk";
import { useAcompanhamento } from "../ui/prova";
import { useAdmin } from "../ui/papel";
import { useAcoesJob } from "../ui/AcoesJob";
import { BarraFiltros, combina, FILTROS_FILA, passaNosFiltros, Seletor, useFiltrosDaUrl } from "../ui/FiltrosJobs";
import { TabelaJobs } from "../ui/TabelaJobs";
import { usarAviso } from "../ui/usarAviso";
import { CartaoMotor } from "./CartaoMotor";
import { Disjuntor } from "./Disjuntor";

const RAPIDO_MS = 5_000;
const LENTO_MS = 30_000;

/** 5 s com algo executando ou a automação ligada; 30 s com tudo parado. */
export function intervaloDaVisao(ligada: boolean, executando: boolean): number {
  return ligada || executando ? RAPIDO_MS : LENTO_MS;
}

type TomKpi = "info" | "ativo" | "ok" | "erro" | "atencao";

const COR_KPI: Record<TomKpi, { cor: string; fundo: string }> = {
  info: { cor: "var(--insa-info)", fundo: "var(--insa-info-bg)" },
  ativo: { cor: "var(--destaque)", fundo: "color-mix(in srgb, var(--destaque) 14%, transparent)" },
  ok: { cor: "var(--insa-ok)", fundo: "var(--insa-ok-bg)" },
  erro: { cor: "var(--insa-err)", fundo: "var(--insa-err-bg)" },
  atencao: { cor: "var(--insa-warn)", fundo: "var(--insa-warn-bg)" },
};

function Kpi({
  titulo,
  valor,
  detalhe,
  icone,
  tom,
}: {
  titulo: string;
  valor: string | number;
  detalhe?: string;
  icone: string;
  tom: TomKpi;
}) {
  const c = COR_KPI[tom];
  const zerado = valor === 0 || valor === "—";
  return (
    <div
      className="cartao insa-kpi"
      role="group"
      aria-label={titulo}
      style={{ "--kpi-cor": c.cor, "--kpi-fundo": c.fundo } as CSSProperties}
    >
      <span className="insa-kpi-icone" aria-hidden>
        <span className="material-symbols-outlined">{icone}</span>
      </span>
      <div className="min-w-0">
        <p className="rotulo">{titulo}</p>
        <p className="insa-kpi-valor" style={{ color: zerado ? "var(--text-muted)" : "var(--text-primary)" }}>
          {valor}
        </p>
        {detalhe && <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>{detalhe}</p>}
      </div>
    </div>
  );
}

export function VisaoGeral() {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const { mostrar, toast } = usarAviso();
  const acomp = useAcompanhamento();
  const { acoes, confirmacao } = useAcoesJob(mostrar);
  const f = useFiltrosDaUrl();

  // Mesmas chaves da casca: compartilham o cache; o menor intervalo vence.
  const automacao = useQuery({ queryKey: chaves.automacao, queryFn: () => chamar<Automacao>("orq/automacao") });
  const ligada = !!automacao.data?.automacao.ligada;

  const saude = useQuery({
    queryKey: chaves.saude,
    queryFn: () => chamar<SaudeDetalhada>("orq/health"),
    refetchInterval: (q) => intervaloDaVisao(ligada, (q.state.data?.fila?.rodando ?? 0) > 0),
  });
  const config = useQuery({ queryKey: chaves.config, queryFn: () => chamar<ConfigMotores>("orq/config") });
  const ultimas = useQuery({
    queryKey: chaves.ultimas,
    queryFn: () => chamar<RespostaFila>("orq/fila?limite=100"),
    refetchInterval: (q) =>
      intervaloDaVisao(ligada, !!q.state.data?.jobs?.some((j) => j.status === "executando") || (saude.data?.fila?.rodando ?? 0) > 0),
  });

  const recolocar = useMutation({
    mutationFn: (motor: string) => postar(`orq/engines/${encodeURIComponent(motor)}/reset`),
    onSuccess: (_r, motor) => {
      mostrar("sucesso", `${NOME_MOTOR[motor] ?? motor} recolocado em rotação.`);
      void cliente.invalidateQueries({ queryKey: chaves.saude });
    },
    onError: (e) => mostrar("erro", textoErro(e)),
  });

  const h = saude.data;
  const motores = config.data?.config?.motores;
  const ordem = motores?.ordem ?? ["api", "browser"];
  const habilitados = motores?.habilitados ?? ordem;
  const s = h?.fila ?? {};
  const ps = s.porStatus ?? {};
  const ritmo = `${s.concorrencia ? `${s.concorrencia} inscrição${s.concorrencia > 1 ? "ões" : ""} por vez` : ""}${s.mediaMs ? `, média de ${duracao(s.mediaMs)} por inscrição` : ""}`;
  // Filtros no navegador sobre as últimas 100; a situação (status) aqui também é local.
  const situacoes = f.status ? f.status.split(",") : null;
  const todas = ultimas.data?.ok ? ultimas.data.jobs : [];
  const filtradas = todas.filter(
    (j) => (!situacoes || situacoes.includes(j.status)) && combina(j, f.busca) && passaNosFiltros(j, f.filtros, new Date(), acomp),
  );
  const algumFiltro = f.algum || !!f.status;
  const limparTudo = () => f.limpar(["status"]);
  const qs = f.params.toString();
  const erroUltimas = ultimas.error ? textoErro(ultimas.error) : ultimas.data && !ultimas.data.ok ? "Não consegui ler a fila." : null;

  return (
    <div className="flex flex-col gap-6">
      {automacao.data?.automacao ? (
        <Disjuntor a={automacao.data.automacao} admin={admin} onAviso={mostrar} />
      ) : (
        <section className="cartao p-5" aria-label="Estado da inscrição automática">
          <p style={{ color: "var(--text-muted)" }}>{automacao.error ? "Estado indisponível agora." : "Carregando…"}</p>
        </section>
      )}

      <section aria-label="Fila agora" className="flex flex-col gap-2">
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Fila agora</h3>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>{ritmo}</span>
        </div>
        <div className="grid gap-3 grid-cols-[repeat(auto-fit,minmax(190px,1fr))]">
          <Kpi tom="info" icone="hourglass_top" titulo="Aguardando" valor={s.naFila ?? "—"} detalhe={s.etaMs ? `termina em ~${duracao(s.etaMs)}` : ""} />
          <Kpi tom="ativo" icone="autorenew" titulo="Executando" valor={s.rodando ?? "—"} />
          <Kpi tom="ok" icone="task_alt" titulo="Inscritos" valor={ps.sucesso || 0} />
          <Kpi tom="erro" icone="error" titulo="Falharam ou em revisão" valor={(ps.falhou || 0) + (ps.revisao || 0)} />
          <Kpi tom="atencao" icone="back_hand" titulo="Processo manual" valor={ps.manual || 0} />
        </div>
      </section>

      <section className="cartao p-5 flex flex-col gap-3" aria-label="Motores">
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Motores</h3>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>
            {`Ordem atual: ${ordem.map((n) => NOME_MOTOR[n] ?? n).join(" e depois ")}${motores && motores.fallback === false ? ", sem contingência" : ""}.`}
          </span>
        </div>
        <div className="grid gap-3 grid-cols-[repeat(auto-fit,minmax(240px,1fr))]">
          {ordem.map((n, i) => (
            <CartaoMotor
              key={n}
              nome={n}
              posicao={i}
              habilitado={habilitados.includes(n)}
              s={h?.motores?.[n]}
              carregados={Array.isArray(h?.engines) ? h.engines : null}
              admin={admin}
              recolocando={recolocar.isPending}
              onRecolocar={(m) => recolocar.mutate(m)}
            />
          ))}
        </div>
      </section>

      <section className="cartao p-5 flex flex-col gap-3" aria-label="Últimas inscrições">
        <div className="flex items-center justify-between gap-2 flex-wrap">
          <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Últimas inscrições</h3>
          <div className="flex items-center gap-2 flex-wrap">
            <input
              type="search"
              aria-label="Buscar por nome, CPF ou nº SIAA"
              placeholder="Buscar por nome, CPF ou nº SIAA"
              value={f.busca}
              onChange={(e) => f.mudar("q", e.target.value)}
              className="controle w-64"
              style={{ fontWeight: 400 }}
            />
            <Link className="controle" to={`/inscricao_automatica/fila${qs ? `?${qs}` : ""}`}>Ver a fila completa</Link>
          </div>
        </div>
        <BarraFiltros
          jobs={todas}
          filtros={f.filtros}
          mudar={f.mudar}
          limpar={limparTudo}
          algum={algumFiltro}
          total={filtradas.length}
          carregando={ultimas.isPending}
          sufixoTotal={algumFiltro ? ` de ${todas.length} recentes` : " recentes"}
          antes={
            <Seletor
              rotulo="Situação"
              valor={f.status}
              onMudar={(v) => f.mudar("status", v)}
              opcoes={FILTROS_FILA.filter((o) => o.valor !== "arquivados")}
            />
          }
        />
        <TabelaJobs
          key={`${f.status}|${f.busca}|${Object.values(f.filtros).join("|")}`}
          compacta
          porPagina={8}
          vazio={algumFiltro ? "Nenhuma inscrição recente bate com a busca e os filtros." : undefined}
          jobs={filtradas}
          acomp={acomp}
          carregando={ultimas.isPending}
          erro={erroUltimas}
          acoes={acoes}
        />
      </section>
      {confirmacao}
      {toast}
    </div>
  );
}
