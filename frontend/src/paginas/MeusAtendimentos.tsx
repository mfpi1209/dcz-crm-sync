import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { ErroApi, SEM_PERMISSAO, api, navegador } from "../api";
import { GraficoAtendimentos } from "./meus-atendimentos/GraficoAtendimentos";
import {
  META_TEMPO_RESPOSTA_MIN,
  type Payload,
  canon,
  dataLocal,
  diaMes,
  expandirSerie,
  fmtDec,
  fmtMin,
  fmtNum,
  isoLocal,
  metricas,
  periodoAnterior,
  pickDetalhe,
  produtividade,
  rotuloPonto,
  serieDia,
  valorPonto,
} from "./meus-atendimentos/calculo";

/**
 * Meus Atendimentos (página `meus_atendimentos`), painel do consultor. Mesmas rotas da tela antiga
 * (templates/partials/_meus_atendimentos.html + static/js/meus_atendimentos.js):
 *
 * - `GET /api/meus-atendimentos/me` uma vez ao abrir (admin e supervisor acadêmico veem todos e
 *   escolhem o consultor; os demais só veem o seu, o servidor força). Se falhar, vale "não admin".
 * - `GET /api/meus-atendimentos?start&end&topN=5[&consultor]` do período e, em paralelo, do período
 *   anterior de mesmo tamanho (só para o "vs período anterior"; se este falhar, é ignorado).
 *   Roda ao abrir, nos atalhos de período, em "Aplicar" e ao trocar o consultor (espera 180 ms).
 * - Sem atualização automática (a antiga também não tinha).
 * É a home do acadêmico (ver Dashboard.tsx).
 */

const ATALHOS = [
  { dias: 7, rotulo: "Últ. 7 dias" },
  { dias: 15, rotulo: "Últ. 15 dias" },
  { dias: 30, rotulo: "Mês" },
];
const ESPERA_CONSULTOR_MS = 180;

interface Eu {
  is_admin: boolean;
  consultor_nome: string | null;
  categoria: string | null;
}
interface Pedido {
  ini: string;
  fim: string;
  consultor: string | null;
  rodada: number;
}

/** O erro do servidor pode vir em `hint` (ex.: n8n lento), que tem prioridade sobre `error`, como na antiga. */
async function lerPeriodo(ini: string, fim: string, consultor: string | null): Promise<Payload> {
  const qs = new URLSearchParams();
  qs.set("start", ini);
  qs.set("end", fim);
  qs.set("topN", "5");
  if (consultor) qs.set("consultor", consultor);
  const r = await fetch("/api/meus-atendimentos?" + qs.toString(), { cache: "no-store", credentials: "same-origin", headers: { Accept: "application/json" } });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new ErroApi(401, "Sessão expirada. Entre de novo.");
  }
  if (r.status === 403) throw new ErroApi(403, SEM_PERMISSAO);
  if (!r.ok) {
    let msg = "HTTP " + r.status;
    try {
      const j = await r.json();
      if (j?.hint) msg = j.hint;
      else if (j?.error) msg = j.error;
    } catch {
      /* corpo sem JSON */
    }
    throw new ErroApi(r.status, msg);
  }
  return (await r.json()) as Payload;
}

function ultimosDias(dias: number): { ini: string; fim: string } {
  const hoje = new Date();
  const ini = new Date();
  ini.setDate(ini.getDate() - (dias - 1));
  return { ini: isoLocal(ini), fim: isoLocal(hoje) };
}

function Pilula({ tom, children }: { tom: "pos" | "neg" | "neu"; children: string }) {
  const cor = tom === "pos" ? "var(--positivo)" : tom === "neg" ? "var(--negativo)" : "var(--primary)";
  return (
    <span className="inline-flex items-center text-[10px] font-bold uppercase tracking-wider px-2 py-1 rounded-full border" style={{ color: cor, borderColor: cor }}>
      {children}
    </span>
  );
}

function Estrelas({ valor }: { valor: number | null | undefined }) {
  const v5 = valor == null ? 0 : Math.round(Number(valor) * 2) / 2 / 2;
  return (
    <span className="flex gap-0.5" role="img" aria-label={valor == null ? "Sem nota" : `${Math.round(v5)} de 5 estrelas`}>
      {[1, 2, 3, 4, 5].map((i) => (
        <span key={i} className="material-symbols-outlined text-[16px]" aria-hidden style={{ color: i <= Math.round(v5) ? "var(--positivo)" : "var(--text-muted)", fontVariationSettings: i <= Math.round(v5) ? "'FILL' 1" : undefined }}>
          star
        </span>
      ))}
    </span>
  );
}

export function MeusAtendimentos() {
  const inicial = useMemo(() => ultimosDias(7), []);
  const [ini, setIni] = useState(inicial.ini);
  const [fim, setFim] = useState(inicial.fim);
  const [atalho, setAtalho] = useState<number | null>(7);
  const [consultor, setConsultor] = useState<string | null>(null);
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const [semDatas, setSemDatas] = useState(false);
  const [todos, setTodos] = useState<string[]>([]);
  const rodada = useRef(0);
  const entrada = useRef({ ini, fim, consultor });
  entrada.current = { ini, fim, consultor };
  const espera = useRef<ReturnType<typeof setTimeout> | null>(null);

  const meQ = useQuery({
    queryKey: ["meus-atendimentos", "me"],
    staleTime: Infinity,
    queryFn: async (): Promise<Eu> => {
      try {
        const j = await api<{ ok?: boolean; is_admin?: boolean; consultor_nome?: string | null; categoria?: string | null }>("/api/meus-atendimentos/me");
        if (j?.ok) return { is_admin: !!j.is_admin, consultor_nome: (j.consultor_nome || "").trim() || null, categoria: j.categoria || null };
      } catch {
        /* a antiga também seguia como "não admin" */
      }
      return { is_admin: false, consultor_nome: null, categoria: null };
    },
  });
  const eu = meQ.data;
  const admin = !!eu?.is_admin;

  function aplicar(sobre: Partial<{ ini: string; fim: string; consultor: string | null }> = {}) {
    const v = { ...entrada.current, ...sobre };
    if (!v.ini || !v.fim) {
      setSemDatas(true);
      return;
    }
    setSemDatas(false);
    rodada.current += 1;
    setPedido({ ini: v.ini, fim: v.fim, consultor: admin ? v.consultor : null, rodada: rodada.current });
  }

  // Primeira carga: depois de saber quem é o usuário.
  useEffect(() => {
    if (eu && !pedido) aplicar();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [eu]);
  useEffect(() => () => void (espera.current && clearTimeout(espera.current)), []);

  const dadosQ = useQuery({
    queryKey: ["meus-atendimentos", "dados", pedido],
    enabled: !!pedido,
    placeholderData: keepPreviousData,
    queryFn: async () => {
      const p = pedido as Pedido;
      const ant = periodoAnterior(p.ini, p.fim);
      const [cur, prev] = await Promise.all([lerPeriodo(p.ini, p.fim, p.consultor), lerPeriodo(ant.ini, ant.fim, p.consultor).catch(() => null)]);
      return { cur, prev, pedido: p };
    },
  });
  const d = dadosQ.data;

  // Lista de consultores do seletor: guarda a maior lista já recebida (a visão sem filtro traz todos).
  useEffect(() => {
    const incoming = (d?.cur?.consultores ?? []).map((c) => c?.consultor).filter((x): x is string => !!x);
    if (incoming.length > todos.length) setTodos(incoming);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [d]);
  const opcoes = useMemo(() => {
    const nomes = new Set<string>();
    todos.forEach((n) => nomes.add(canon(n) as string));
    (d?.cur?.consultores ?? []).forEach((c) => c?.consultor && nomes.add(canon(c.consultor) as string));
    if (consultor) nomes.add(consultor);
    return Array.from(nomes).sort((a, b) => a.localeCompare(b, "pt-BR"));
  }, [todos, d, consultor]);

  function trocarConsultor(valor: string) {
    const v = valor.trim() || null;
    setConsultor(v);
    if (espera.current) clearTimeout(espera.current);
    espera.current = setTimeout(() => {
      espera.current = null;
      aplicar({ consultor: v });
    }, ESPERA_CONSULTOR_MS);
  }
  function escolherAtalho(dias: number) {
    const p = ultimosDias(dias);
    setIni(p.ini);
    setFim(p.fim);
    setAtalho(dias);
    aplicar(p);
  }

  // Derivados do período já carregado.
  const calc = useMemo(() => {
    if (!d) return null;
    const alvo = admin ? d.pedido.consultor : eu?.consultor_nome;
    const det = pickDetalhe(d.cur, alvo);
    const met = metricas(d.cur, det);
    const serie = serieDia(d.cur, det);
    const prod = produtividade(met, serie);
    const pontos = serie.map((p) => ({ rotulo: rotuloPonto(p), v: valorPonto(p) }));
    const hojeIso = isoLocal(new Date());
    const ehHoje = hojeIso >= d.pedido.ini && hojeIso <= d.pedido.fim;
    let idx = -1;
    let valorDia: number | null = null;
    let anterior: number | null = null;
    if (ehHoje) {
      idx = pontos.findIndex((p) => String(p.rotulo || "").slice(0, 10) === hojeIso);
      if (idx >= 0) {
        valorDia = pontos[idx].v;
        anterior = idx > 0 ? pontos[idx - 1].v : null;
      } else {
        valorDia = 0;
        anterior = pontos.length ? pontos[pontos.length - 1].v : null;
      }
    } else if (pontos.length) {
      idx = pontos.length - 1;
      valorDia = pontos[idx].v;
      anterior = idx > 0 ? pontos[idx - 1].v : null;
    }
    const media = pontos.length ? Math.round((met.total_atendimentos || 0) / pontos.length) : null;
    let sub: string;
    if (valorDia != null) {
      const lbl = ehHoje ? diaMes(hojeIso) : idx >= 0 && pontos[idx].rotulo ? diaMes(pontos[idx].rotulo) : "";
      const prefixo = ehHoje ? "Hoje, " : "Último dia: ";
      sub = lbl ? prefixo + lbl + (media != null ? " • média " + fmtNum(media) + "/dia" : "") : media != null ? "Média do período: " + fmtNum(media) + "/dia" : "Sem dados";
    } else {
      sub = media != null ? "Média do período: " + fmtNum(media) + "/dia" : "Sem dados";
    }
    const deltaDia = valorDia != null && anterior != null && anterior > 0 ? ((valorDia - anterior) / anterior) * 100 : null;

    const expandida = expandirSerie(serie, d.pedido.ini, d.pedido.fim);
    const rotulos = expandida.map((p) => {
      const raw = rotuloPonto(p);
      if (!raw) return "";
      const dt = dataLocal(raw);
      return dt ? dt.toLocaleDateString("pt-BR", { day: "2-digit", month: "short" }) : String(raw).slice(5);
    });
    const atend = expandida.map((p) => Number(p.atendimentos ?? p.total ?? p.qtd ?? 0));
    const notas = expandida.map((p) => (p.nota_media != null ? Number(p.nota_media) : null));

    const metAnt = metricas(d.prev, pickDetalhe(d.prev, alvo));
    return { met, prod, valorDia, sub, deltaDia, rotulos, atend, notas, totalAnt: metAnt.total_atendimentos || 0 };
  }, [d, admin, eu]);

  const mute = { color: "var(--text-muted)" };
  const alerta = semDatas ? "Selecione as datas." : dadosQ.isError ? "Erro ao carregar dados: " + ((dadosQ.error as Error)?.message || "falha") : null;
  const met = calc?.met;
  const tempo = met?.tempo_medio_resposta_min ?? null;
  const prod = calc?.prod ?? null;
  const pctProd = prod != null ? Math.max(0, Math.min(100, (prod / 10) * 100)) : null;
  const totalAtual = met?.total_atendimentos || 0;
  let deltaMes = "— vs período anterior";
  if (calc && calc.totalAnt > 0) {
    const pct = ((totalAtual - calc.totalAnt) / calc.totalAnt) * 100;
    deltaMes = (pct >= 0 ? "+" : "") + pct.toFixed(1) + "% vs período anterior";
  } else if (calc && totalAtual > 0) deltaMes = "Sem dado anterior";
  const temFeedback = !!(met?.feedback_geral || met?.feedback_positivo || met?.feedback_negativo);
  let info = "";
  if (admin) {
    if (dadosQ.isFetching) info = consultor ? `Carregando ${consultor}…` : "Carregando visão global…";
    else if (d) info = d.pedido.consultor ? `Filtrando por ${d.pedido.consultor}.` : "Visão global do período.";
  }

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      {alerta && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {alerta}
        </p>
      )}

      <div className="flex flex-wrap items-end justify-between gap-4">
        <p className="text-sm font-medium" style={{ color: "var(--text-secondary)" }} data-ola>
          {!eu ? "Bem-vindo. Aqui está o seu desempenho recente." : admin ? "Visão geral — você pode filtrar pelo consultor desejado." : `Bem-vindo, ${eu.consultor_nome || eu.categoria || "Consultor"}. Aqui está o seu desempenho recente.`}
        </p>
        <div className="flex items-center gap-2 flex-wrap">
          {ATALHOS.map((a) => (
            <button key={a.dias} type="button" className={atalho === a.dias ? "controle controle-primario" : "controle"} aria-pressed={atalho === a.dias} onClick={() => escolherAtalho(a.dias)}>
              {a.rotulo}
            </button>
          ))}
          <div className="flex items-center gap-1 ml-2">
            <input type="date" className="controle" aria-label="Data inicial" value={ini} onChange={(e) => setIni(e.target.value)} />
            <span className="text-xs" style={mute}>
              →
            </span>
            <input type="date" className="controle" aria-label="Data final" value={fim} onChange={(e) => setFim(e.target.value)} />
            <button type="button" className="controle" onClick={() => aplicar()}>
              Aplicar
            </button>
          </div>
        </div>
      </div>

      {admin && (
        <div className="cartao p-3 flex items-center gap-3 flex-wrap">
          <label htmlFor="ma-consultor" className="text-xs font-semibold uppercase tracking-wider" style={mute}>
            Consultor
          </label>
          <select id="ma-consultor" className="controle min-w-[220px]" value={consultor ?? ""} onChange={(e) => trocarConsultor(e.target.value)}>
            <option value="">Todos os consultores</option>
            {opcoes.map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
          <span className="text-[11px]" style={mute} data-info>
            {info}
          </span>
        </div>
      )}

      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4">
        <div className="cartao p-5 flex flex-col justify-between gap-3">
          <div className="flex justify-end min-h-[24px]">{calc?.deltaDia != null && <Pilula tom={calc.deltaDia >= 0 ? "pos" : "neg"}>{(calc.deltaDia >= 0 ? "+" : "") + calc.deltaDia.toFixed(1) + "%"}</Pilula>}</div>
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest mb-1" style={mute}>
              Atendimentos finalizados no dia
            </p>
            <p className="text-3xl font-bold" data-kpi="dia">
              {calc?.valorDia != null ? fmtNum(calc.valorDia) : "—"}
            </p>
            <p className="text-[10px] font-semibold mt-1" style={mute} data-kpi="dia-sub">
              {calc ? calc.sub : "Capacidade: —"}
            </p>
          </div>
        </div>

        <div className="cartao p-5 flex flex-col justify-between gap-3">
          <div className="flex justify-end min-h-[24px]">{tempo != null && (tempo <= META_TEMPO_RESPOSTA_MIN ? <Pilula tom="pos">Dentro da meta</Pilula> : <Pilula tom="neg">Acima da meta</Pilula>)}</div>
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest mb-1" style={mute}>
              Tempo de resposta
            </p>
            <p className="text-3xl font-bold" data-kpi="resposta">
              {calc ? fmtMin(tempo) : "—"}
            </p>
            <p className="text-[10px] font-semibold mt-1" style={mute}>
              Meta: &lt; 5 min
            </p>
          </div>
        </div>

        <div className="cartao p-5 flex flex-col justify-between gap-3">
          <div className="flex justify-end min-h-[24px]">
            <Estrelas valor={met?.nota_media} />
          </div>
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest mb-1" style={mute}>
              Nota de atendimento
            </p>
            <p className="text-3xl font-bold" data-kpi="nota">
              {calc ? fmtDec(met?.nota_media, 2) : "—"}
            </p>
            <p className="text-[10px] font-semibold mt-1" style={mute} data-kpi="nota-sub">
              {calc ? fmtNum(met?.notas_informadas) : "—"} avaliações
            </p>
          </div>
        </div>

        <div className="cartao p-5 flex flex-col justify-between gap-3">
          <div className="flex justify-end min-h-[24px]">{prod != null && (prod >= 7 ? <Pilula tom="pos">ALTA</Pilula> : prod >= 5 ? <Pilula tom="neu">MÉDIA</Pilula> : <Pilula tom="neg">BAIXA</Pilula>)}</div>
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest mb-1" style={mute}>
              Nota de produtividade
            </p>
            <p className="text-3xl font-bold" data-kpi="produtividade">
              {pctProd != null ? pctProd.toFixed(0) + "%" : "—"}
            </p>
            <p className="text-[10px] font-semibold mt-1" style={mute}>
              {prod != null ? "Nota: " + fmtDec(prod, 1) + " / 10" : "—"}
            </p>
            <div className="h-1.5 rounded-full overflow-hidden mt-2" style={{ background: "var(--surface-variant)" }}>
              <div className="h-full rounded-full" style={{ width: `${pctProd ?? 0}%`, background: "var(--positivo)" }} />
            </div>
          </div>
        </div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-4 gap-5">
        <div className="cartao p-6 lg:col-span-3">
          <div className="flex items-start justify-between mb-4 flex-wrap gap-3">
            <div>
              <h3 className="text-lg font-bold mb-1">Atendimento vs Nota</h3>
              <p className="text-xs" style={mute}>
                Tendência diária no período selecionado
              </p>
            </div>
            <div className="flex gap-4 flex-wrap">
              <span className="flex items-center gap-2 text-[10px] uppercase tracking-widest font-bold" style={mute}>
                <span className="w-2.5 h-2.5 rounded-full" style={{ background: "var(--grafico-total)" }} /> Atendimentos
              </span>
              <span className="flex items-center gap-2 text-[10px] uppercase tracking-widest font-bold" style={mute}>
                <span className="w-2.5 h-2.5 rounded-full" style={{ background: "var(--positivo)" }} /> Nota média
              </span>
            </div>
          </div>
          <div className="relative h-[340px]">
            {calc && calc.rotulos.length > 0 ? (
              <GraficoAtendimentos rotulos={calc.rotulos} atendimentos={calc.atend} notas={calc.notas} descricao="Atendimentos por dia e nota média no período selecionado" />
            ) : (
              <p className="text-xs" style={mute}>
                {calc ? "Sem dados no período." : ""}
              </p>
            )}
          </div>
        </div>

        <div className="rounded-2xl p-6 flex flex-col justify-between" style={{ background: "var(--primary)", color: "var(--bg-card)" }}>
          <div>
            <p className="text-[10px] font-bold uppercase tracking-widest mb-3" style={{ opacity: 0.85 }}>
              Total de atendimentos do mês
            </p>
            <p className="text-5xl font-black tracking-tight" data-kpi="total">
              {calc ? fmtNum(totalAtual) : "—"}
            </p>
          </div>
          <p className="text-xs font-bold mt-6" data-kpi="total-delta">
            {deltaMes}
          </p>
        </div>
      </div>

      {temFeedback && (
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-5" data-feedback>
          <div className="cartao p-5">
            <p className="text-[10px] font-bold uppercase tracking-widest mb-2" style={mute}>
              Feedback geral
            </p>
            <p className="text-sm leading-relaxed" style={{ color: "var(--text-secondary)" }}>
              {met?.feedback_geral || "—"}
            </p>
          </div>
          <div className="cartao p-5">
            <p className="text-[10px] font-bold uppercase tracking-widest mb-2" style={{ color: "var(--positivo)" }}>
              Pontos fortes
            </p>
            <p className="text-sm leading-relaxed" style={{ color: "var(--text-secondary)" }}>
              {met?.feedback_positivo || "—"}
            </p>
          </div>
          <div className="cartao p-5">
            <p className="text-[10px] font-bold uppercase tracking-widest mb-2" style={{ color: "var(--aviso)" }}>
              Oportunidades
            </p>
            <p className="text-sm leading-relaxed" style={{ color: "var(--text-secondary)" }}>
              {met?.feedback_negativo || "—"}
            </p>
          </div>
        </div>
      )}

      {(dadosQ.isFetching || (!eu && meQ.isPending)) && (
        <p className="text-center py-4 text-sm" style={mute} role="status">
          Carregando…
        </p>
      )}
    </div>
  );
}
