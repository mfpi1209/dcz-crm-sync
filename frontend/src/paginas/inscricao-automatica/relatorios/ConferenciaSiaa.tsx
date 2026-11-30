import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useEffect, useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { hojeIso, somarDias } from "../../../datas";
import { useMe } from "../../../me";
import { chamar } from "../api";
import { RAIZ } from "../chaves";
import { Selo } from "../Selo";
import { Confirmar } from "../ui/Confirmar";
import { Kpi } from "../ui/Kpi";
import { Sub } from "../ui/Sub";
import { chavesRelatorios } from "./chaves";
import { consultar, semRota } from "./consulta";
import { ha, NOME_MOTOR, numero, quando, STATUS_CONF, STATUS_JOB } from "./formato";
import { INTERVALO_CONFERINDO_MS, INTERVALO_RELATORIO_MS } from "./intervalos";
import type { ConferenciaResposta, LinhaRelatorio, RelatorioResposta } from "./tipos";

const PAPEL_ADMIN = "inscricao_automatica_admin";
const CAMPOS = ["de", "ate", "polo", "status", "conferencia"] as const;

export function ConferenciaSiaa() {
  const me = useMe();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
  const cliente = useQueryClient();
  const [params, setParams] = useSearchParams();
  const hoje = hojeIso();
  const filtros = {
    de: params.get("de") || somarDias(hoje, -7),
    ate: params.get("ate") || hoje,
    polo: params.get("polo") || "",
    status: params.get("status") || "",
    conferencia: params.get("conferencia") || "",
  };
  const qs = new URLSearchParams(Object.entries(filtros).filter(([, v]) => v)).toString();

  const [poloDigitado, setPoloDigitado] = useState(filtros.polo);
  useEffect(() => setPoloDigitado(filtros.polo), [filtros.polo]);
  useEffect(() => {
    if (poloDigitado.trim() === filtros.polo) return;
    const t = setTimeout(() => mudar("polo", poloDigitado.trim()), 400);
    return () => clearTimeout(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [poloDigitado]);

  function mudar(campo: (typeof CAMPOS)[number], valor: string) {
    const prox = new URLSearchParams(params);
    if (valor) prox.set(campo, valor);
    else prox.delete(campo);
    setParams(prox, { replace: true });
  }

  const conferencia = useQuery({
    queryKey: chavesRelatorios.conferencia,
    queryFn: () => chamar<ConferenciaResposta>("orq/conferencia/siaa"),
    // acompanha de perto enquanto roda; o serviço antigo (404) não tem a rota
    refetchInterval: (q) => (q.state.data?.emAndamento ? INTERVALO_CONFERINDO_MS : INTERVALO_RELATORIO_MS),
  });
  const relatorio = useQuery({
    queryKey: chavesRelatorios.relatorio(qs),
    queryFn: () => consultar<RelatorioResposta>(`orq/relatorio/inscricoes?${qs}`),
    refetchInterval: INTERVALO_RELATORIO_MS,
  });

  const conf = conferencia.data;
  const andando = !!conf?.emAndamento;

  // Terminou a conferência: recarrega o relatório com os resultados novos.
  const andava = useRef(false);
  useEffect(() => {
    if (andava.current && !andando) void cliente.invalidateQueries({ queryKey: [RAIZ, "relatorios", "siaa", "linhas"] });
    andava.current = andando;
  }, [andando, cliente]);

  const [confirmando, setConfirmando] = useState(false);
  const conferir = useMutation({
    mutationFn: () => chamar<ConferenciaResposta>("orq/conferencia/siaa", { method: "POST", body: "{}", headers: { "Content-Type": "application/json" } }),
    onSuccess: (r) => {
      setConfirmando(false);
      cliente.setQueryData<ConferenciaResposta>(chavesRelatorios.conferencia, (antes) => ({
        ...antes,
        emAndamento: true,
        desde: r.desde || new Date().toISOString(),
      }));
    },
    onError: () => {
      setConfirmando(false);
      void cliente.invalidateQueries({ queryKey: chavesRelatorios.conferencia });
    },
  });

  const r = relatorio.data;
  const sessao = r?.sessaoSiaa ?? {};
  const tc = r?.totais?.conferencia ?? {};
  const ts = r?.totais?.status ?? {};
  const linhas = r?.linhas ?? [];
  const porPolo = useMemo(() => agruparPorPolo(linhas), [linhas]);

  return (
    <div className="flex flex-col gap-4">
      <section className="cartao p-5 flex flex-col gap-3" aria-label="Conferência no SIAA">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h3 className="text-sm font-bold" style={{ color: "var(--text-primary)" }}>Inscrições × SIAA</h3>
          <div className="flex flex-wrap gap-2">
            <BotaoCsv qs={qs} de={filtros.de} ate={filtros.ate} />
            {admin && (
              <button
                type="button"
                className="controle controle-primario"
                disabled={andando || !sessao.definida || conferir.isPending}
                title={andando ? "Já há uma conferência em andamento" : sessao.definida ? undefined : "Cole a sessão do SIAA primeiro"}
                onClick={() => setConfirmando(true)}
              >
                <span className="material-symbols-outlined" aria-hidden>fact_check</span>
                {andando ? "Conferindo no SIAA…" : "Conferir agora"}
              </button>
            )}
          </div>
        </div>
        <SituacaoConferencia conf={conf} erro={conferencia.error} />
        {conferir.error && (
          <p role="status" className="text-xs" style={{ color: "var(--insa-err)" }}>
            {conferir.error.message}
          </p>
        )}
        {relatorio.error && (
          <p role="status" className="text-xs" style={{ color: "var(--insa-err)" }}>
            {relatorio.error.message}
          </p>
        )}
        <AcessoSiaa sessao={r?.sessaoSiaa} carregado={!!r} admin={admin} />
      </section>

      <div className="grid gap-3 grid-cols-2 lg:grid-cols-5">
        <Kpi destaque titulo="Inscritas pelo robô" valor={numero(ts.sucesso || 0)} />
        <Kpi titulo="Confirmadas no SIAA" valor={numero(tc.confirmado || 0)} />
        <Kpi titulo="Fora do SIAA" valor={numero(tc.ausente || 0)} />
        <Kpi titulo="Com número diferente" valor={numero(tc.divergente || 0)} />
        <Kpi titulo="A conferir" valor={numero(tc.pendente || 0)} />
      </div>

      <section className="cartao p-5 flex flex-col gap-4" aria-label="Filtros do relatório">
        <form className="flex flex-wrap items-end gap-3" onSubmit={(e) => e.preventDefault()}>
          <label className="flex flex-col gap-1 rotulo">
            De
            <input type="date" className="controle font-normal" value={filtros.de} onChange={(e) => mudar("de", e.target.value)} />
          </label>
          <label className="flex flex-col gap-1 rotulo">
            Até
            <input type="date" className="controle font-normal" value={filtros.ate} onChange={(e) => mudar("ate", e.target.value)} />
          </label>
          <label className="flex flex-col gap-1 rotulo">
            Polo
            <input
              type="text"
              placeholder="parte do nome"
              autoComplete="off"
              className="controle font-normal"
              value={poloDigitado}
              onChange={(e) => setPoloDigitado(e.target.value)}
            />
          </label>
          <label className="flex flex-col gap-1 rotulo">
            Situação
            <select className="controle font-normal" value={filtros.status} onChange={(e) => mudar("status", e.target.value)}>
              <option value="">Todas</option>
              {Object.entries(STATUS_JOB).map(([v, x]) => (
                <option key={v} value={v}>{x.rotulo}</option>
              ))}
            </select>
          </label>
          <label className="flex flex-col gap-1 rotulo">
            No SIAA
            <select className="controle font-normal" value={filtros.conferencia} onChange={(e) => mudar("conferencia", e.target.value)}>
              <option value="">Todas</option>
              {Object.entries(STATUS_CONF).map(([v, x]) => (
                <option key={v} value={v}>{x.rotulo}</option>
              ))}
            </select>
          </label>
        </form>

        {porPolo.length > 0 && (
          <div className="overflow-x-auto">
            <table className="tabela-cartao" aria-label="Resultado por polo">
              <caption className="text-left text-sm font-bold pb-2" style={{ color: "var(--text-primary)" }}>
                Resultado por polo
              </caption>
              <thead>
                <tr>
                  <th scope="col" className="text-left">Polo</th>
                  <th scope="col" className="text-right">Inscrições</th>
                  <th scope="col" className="text-right">Confirmadas</th>
                  <th scope="col" className="text-right">Nº diferente</th>
                  <th scope="col" className="text-right">Fora do SIAA</th>
                  <th scope="col" className="text-right">A conferir</th>
                </tr>
              </thead>
              <tbody>
                {porPolo.map((l) => (
                  <tr key={l.polo}>
                    <th scope="row" className="text-left font-semibold">{l.polo}</th>
                    <td className="text-right tabular-nums">{numero(l.total)}</td>
                    <td className="text-right tabular-nums">{numero(l.confirmado)}</td>
                    <td className="text-right tabular-nums">{numero(l.divergente)}</td>
                    <td className="text-right tabular-nums">{numero(l.ausente)}</td>
                    <td className="text-right tabular-nums">{numero(l.pendente)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        <div className="overflow-x-auto -mx-5">
          <table className="tabela-cartao" aria-label="Inscrições e situação no SIAA">
            <thead>
              <tr>
                {["Recebida", "Candidato", "Curso e polo", "Situação", "Motor", "Nº do robô", "No SIAA"].map((c) => (
                  <th key={c} scope="col" className="text-left whitespace-nowrap">{c}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {relatorio.isPending && (
                <tr><td colSpan={7} style={{ color: "var(--text-muted)" }}>Carregando…</td></tr>
              )}
              {r && linhas.length === 0 && (
                <tr><td colSpan={7} style={{ color: "var(--text-muted)" }}>Nenhuma inscrição neste período.</td></tr>
              )}
              {linhas.map((l, i) => {
                const s1 = STATUS_JOB[l.status] ?? { rotulo: l.status, tom: "neutro" as const };
                const c = l.conferencia ? STATUS_CONF[l.conferencia] : null;
                return (
                  <tr key={`${l.cpf}-${l.criadoEm}-${i}`}>
                    <td className="whitespace-nowrap tabular-nums">{quando(l.criadoEm, true)}</td>
                    <td>
                      {l.primeiroNome || "—"}
                      <Sub>{l.cpf}</Sub>
                    </td>
                    <td>
                      {l.curso || "—"}
                      <Sub>{l.polo}</Sub>
                    </td>
                    <td><Selo tom={s1.tom}>{s1.rotulo}</Selo></td>
                    <td>{l.motor ? NOME_MOTOR[l.motor] ?? l.motor : "—"}</td>
                    <td className="tabular-nums">{l.inscricaoMotor || "—"}</td>
                    <td>
                      {c ? <Selo tom={c.tom}>{c.rotulo}</Selo> : "—"}
                      {l.inscricaoSiaa && l.conferencia === "divergente" && <Sub>{`SIAA: ${l.inscricaoSiaa}`}</Sub>}
                      {l.conferidoEm && <Sub>{ha(l.conferidoEm)}</Sub>}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {confirmando && (
        <Confirmar
          titulo="Conferir as inscrições no SIAA agora?"
          texto="O serviço consulta o SIAA polo a polo, usando a sessão colada, e marca cada inscrição como confirmada, com número diferente ou fora do SIAA. Não cria nem altera nada no SIAA e pode levar alguns minutos."
          acao={conferir.isPending ? "Iniciando…" : "Sim, conferir"}
          ocupado={conferir.isPending}
          erro={conferir.error ? (conferir.error as Error).message : null}
          onConfirmar={() => conferir.mutate()}
          onCancelar={() => setConfirmando(false)}
        />
      )}
    </div>
  );
}

interface LinhaPolo {
  polo: string;
  total: number;
  confirmado: number;
  divergente: number;
  ausente: number;
  pendente: number;
}

/** Soma o relatório por polo (a conferência do serviço roda polo a polo). */
function agruparPorPolo(linhas: LinhaRelatorio[]): LinhaPolo[] {
  const mapa = new Map<string, LinhaPolo>();
  for (const l of linhas) {
    const polo = l.polo || "Sem polo";
    const x = mapa.get(polo) ?? { polo, total: 0, confirmado: 0, divergente: 0, ausente: 0, pendente: 0 };
    x.total += 1;
    if (l.conferencia === "confirmado") x.confirmado += 1;
    else if (l.conferencia === "divergente") x.divergente += 1;
    else if (l.conferencia === "ausente") x.ausente += 1;
    else x.pendente += 1;
    mapa.set(polo, x);
  }
  return [...mapa.values()].sort((a, b) => b.total - a.total || a.polo.localeCompare(b.polo, "pt-BR"));
}

function SituacaoConferencia({ conf, erro }: { conf?: ConferenciaResposta; erro: Error | null }) {
  // serviço sem a rota (versão antiga): não mostra nada
  if (erro && semRota(erro)) return null;
  let texto = "";
  let tom: "ok" | "erro" | "info" = "info";
  if (erro) {
    texto = erro.message;
    tom = "erro";
  } else if (!conf) {
    return null;
  } else if (conf.emAndamento) {
    texto = `Conferindo polo a polo no SIAA… (começou ${ha(conf.desde)})`;
  } else if (!conf.ultima) {
    texto = "Nenhuma conferência feita ainda.";
  } else {
    const u = conf.ultima;
    const quem = `Última conferência ${ha(u.em)}${u.por ? ` por ${u.por}` : ""}`;
    if (u.ok === false) {
      texto = `${quem} não terminou: ${u.motivo || "sem detalhe"}.`;
      tom = "erro";
    } else {
      const c = u.contagem ?? {};
      texto = `${quem}: ${u.jobs != null ? `${u.jobs} inscrições, ` : ""}${c.confirmado || 0} confirmadas, ${c.divergente || 0} com número diferente, ${c.ausente || 0} fora do SIAA.`;
      tom = c.ausente || c.divergente ? "erro" : "ok";
    }
  }
  const cor = tom === "erro" ? "var(--insa-err)" : tom === "ok" ? "var(--insa-ok)" : "var(--text-secondary)";
  return (
    <p role="status" aria-live="polite" className="text-sm" style={{ color: cor }}>
      {texto}
    </p>
  );
}

function AcessoSiaa({ sessao, carregado, admin }: { sessao?: RelatorioResposta["sessaoSiaa"]; carregado: boolean; admin: boolean }) {
  const cliente = useQueryClient();
  const [aberto, setAberto] = useState(false);
  const [curl, setCurl] = useState("");
  const [salvo, setSalvo] = useState(false);
  const salvar = useMutation({
    mutationFn: () =>
      chamar("orq/siaa/sessao", { method: "PUT", body: JSON.stringify({ curl }), headers: { "Content-Type": "application/json" } }),
    onSuccess: () => {
      setCurl("");
      setAberto(false);
      setSalvo(true);
      void cliente.invalidateQueries({ queryKey: [RAIZ, "relatorios", "siaa"] });
    },
  });
  const s = sessao ?? {};
  const texto = !carregado
    ? ""
    : !s.definida
      ? "Para conferir, cole o cURL de uma pesquisa no SVREL28 (Rede, botão direito na requisição svrel28.jsf, Copiar como cURL)."
      : s.valida === false
        ? `A sessão expirou (${s.motivo || "o SIAA recusou"}). Cole um cURL novo.`
        : `Sessão colada por ${s.por || "?"} ${ha(s.em)}${s.valida ? ", funcionando na última conferência" : ""}.`;

  function enviar(ev: FormEvent) {
    ev.preventDefault();
    if (curl.trim()) salvar.mutate();
  }

  return (
    <div className="border-t pt-3 flex flex-col gap-2" style={{ borderColor: "var(--border-subtle)" }}>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h4 className="text-sm font-bold" style={{ color: "var(--text-primary)" }}>Acesso ao SIAA</h4>
        {admin && (
          <button type="button" className="controle" aria-expanded={aberto} onClick={() => setAberto((v) => !v)}>
            {s.definida ? "Trocar sessão" : "Colar sessão"}
          </button>
        )}
      </div>
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>{texto}</p>
      {admin && aberto && (
        <form onSubmit={enviar} className="flex flex-col gap-2">
          <label className="flex flex-col gap-1 rotulo">
            cURL do svrel28.jsf
            <textarea
              spellCheck={false}
              rows={4}
              className="controle font-normal h-auto py-2 whitespace-pre-wrap"
              placeholder="curl 'https://siaa.cruzeirodosul.edu.br/siaa_vestibular/secure/ves/svrel28/svrel28.jsf' ..."
              value={curl}
              onChange={(e) => setCurl(e.target.value)}
            />
            <small className="font-normal">
              Contém o seu login no SIAA: fica só no servidor do serviço de inscrição, fora do repositório, e expira sozinho.
            </small>
          </label>
          <div>
            <button type="submit" className="controle controle-primario" disabled={!curl.trim() || salvar.isPending}>
              Salvar sessão
            </button>
          </div>
        </form>
      )}
      {salvar.error && (
        <p role="status" className="text-xs" style={{ color: "var(--insa-err)" }}>{salvar.error.message}</p>
      )}
      {salvo && !aberto && (
        <p role="status" className="text-xs" style={{ color: "var(--insa-ok)" }}>
          Sessão salva no servidor. Ela não aparece mais aqui.
        </p>
      )}
    </div>
  );
}

function BotaoCsv({ qs, de, ate }: { qs: string; de: string; ate: string }) {
  const [erro, setErro] = useState("");
  async function baixar() {
    setErro("");
    try {
      const r = await fetch(`/api/inscricao-auto/orq/relatorio/inscricoes.csv?${qs}`, {
        credentials: "same-origin",
        headers: { Accept: "text/csv" },
      });
      if (!r.ok) {
        let j: { erro?: string; error?: string } = {};
        try {
          j = await r.json();
        } catch {
          /* sem corpo */
        }
        throw new Error(j.erro || j.error || `Erro HTTP ${r.status}`);
      }
      const href = URL.createObjectURL(await r.blob());
      const a = document.createElement("a");
      a.href = href;
      a.download = `inscricoes-siaa-${de || "inicio"}-a-${ate || "hoje"}.csv`;
      document.body.append(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(href), 2000);
    } catch (e) {
      setErro(`Não baixei: ${(e as Error).message}`);
    }
  }
  return (
    <>
      <button type="button" className="controle" onClick={() => void baixar()}>
        <span className="material-symbols-outlined" aria-hidden>download</span>
        Baixar planilha (CSV)
      </button>
      {erro && (
        <p role="status" className="text-xs w-full" style={{ color: "var(--insa-err)" }}>{erro}</p>
      )}
    </>
  );
}
