import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { Reprise } from "./motor-ativacoes/Reprise";
import { Resultados } from "./motor-ativacoes/Resultados";
import {
  COR,
  DECISAO,
  EXCLUSAO,
  FRENTES,
  MENSAGENS,
  NUM,
  ROTULOS,
  STATUS_LOTE,
  Selo,
  TD,
  TH,
  type Tom,
  Cartao,
  chamar,
  dia,
  diaHora,
  hora,
  num,
} from "./motor-ativacoes/comum";

/**
 * Motor de Ativações (página `motor_ativacoes`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_motor_ativacoes.html + static/js/motor_ativacoes.js e os blocos de
 * resultados e reprise). A tela liga/desliga um motor que envia mensagens a alunos: as ações
 * (Instalar, Ligar, Desligar, Parada geral, Liberar parada, Aprovar plano) são as mesmas, com as
 * mesmas confirmações, e só gravam com o clique. Quem pode é decidido pelo servidor.
 * Atualiza a cada 30 s (pausa com a aba escondida), como a antiga.
 */

const INTERVALO_MS = 30000;

interface Controle {
  ligado: boolean;
  parada_geral: boolean;
  parada_motivo?: string;
  atualizado_por?: string | null;
  atualizado_em?: string | null;
}
interface Worker {
  modo: string;
  ultimo_tick_em?: string | null;
  ultimo_erro?: string | null;
  config?: Record<string, any>;
}
interface FilaLinha {
  ok?: boolean;
  decisao?: string;
  aguardando?: number;
  maior_espera_s?: number | null;
  atendentes_online?: number;
  lida_em?: string;
  erro?: string | null;
  motivo?: string;
}
interface Lote {
  ordem: number;
  mensagem: string;
  tamanho_previsto: number;
  tamanho?: number;
  entregues?: number;
  falhas?: number;
  parar_reclamar?: number;
  status: string;
  liberado_em?: string | null;
  motivo?: string;
}
interface Plano {
  status: string;
  simulado: boolean;
  aprovado_por?: string | null;
  ciclo: string;
  etiqueta_dia?: string | null;
  campanha?: { estado?: string; total?: number; processados?: number; falhas?: number; janela?: string; nao_enviados?: number; motivo?: string } | null;
  resumo?: {
    total: number;
    lotes: number;
    adiados: number;
    controle: number;
    acoes?: { frente: string; mensagem: string; elegiveis: number; fora_do_alvo: number; exclusoes?: Record<string, number> }[];
    por_estado?: Record<string, number>;
  };
}
interface Estado {
  ok?: boolean;
  instalado: boolean;
  controle?: Controle;
  worker?: Worker | null;
  worker_vivo?: boolean;
  fila?: FilaLinha[];
  lotes?: Lote[];
  plano?: Plano | null;
  carga?: { concluida_em?: string; abertos_dia10?: number } | null;
  estados?: Record<string, string>;
  experiencia?: { casos?: number; min_casos: number; por_mil?: number; entregues?: number; segura_por_mil: number; encerra_por_mil: number };
  respostas?: { rotulo: string; n: number; revisar?: number }[];
  agenda?: { dia: string; mensagens: string[] }[];
}
interface Diario {
  itens?: { criado_em: string; autor: string; texto: string }[];
}

const textoErro = (e: unknown, padrao: string) => (e instanceof Error && e.message ? e.message : padrao);

function Faixa({ tom, children }: { tom: "sim" | "parada"; children: React.ReactNode }) {
  const estilo = tom === "parada" ? { background: "rgba(225,29,72,.12)", border: "1px solid rgba(225,29,72,.5)" } : { background: "rgba(245,158,11,.12)", border: "1px solid rgba(245,158,11,.45)" };
  return (
    <div role={tom === "parada" ? "alert" : "status"} data-faixa className="rounded-xl px-3.5 py-3 text-[13px] leading-snug" style={estilo}>
      {children}
    </div>
  );
}

function modoDoMotor(e: Estado): { rotulo: string; tom: Tom; faixa: { tom: "sim" | "parada"; texto: string } | null } {
  const c = e.controle || ({} as Controle);
  const vivo = !!e.worker_vivo;
  const modo = vivo && e.worker ? e.worker.modo : null;
  if (c.parada_geral)
    return {
      rotulo: "Parado",
      tom: "ruim",
      faixa: { tom: "parada", texto: `PARADA GERAL acionada por ${c.atualizado_por || "—"}${c.parada_motivo ? `: ${c.parada_motivo}` : ""}. Nenhum lote sai até a parada ser liberada.` },
    };
  if (!c.ligado) return { rotulo: "Desligado", tom: "neutro", faixa: null };
  if (modo === "simulacao")
    return { rotulo: "Simulação", tom: "aviso", faixa: { tom: "sim", texto: "Modo simulação: o motor monta os lotes e registra o que faria. Nenhuma mensagem é enviada e nada é gravado no CRM." } };
  if (modo === "real")
    return {
      rotulo: "Envio real",
      tom: "ruim",
      faixa: { tom: "parada", texto: "ENVIO REAL: com o plano do dia aprovado e a etiqueta do dia informada, a campanha do dia sai para os alunos pelo CRM, em janelas. A parada geral cancela a campanha." },
    };
  if (modo === "desligado")
    return {
      rotulo: "Desligado",
      tom: "neutro",
      faixa: { tom: "sim", texto: "Ligado na página, mas o worker está com MOTOR_ENABLED=0. Ele só começa a simular depois que a variável mudar no serviço do worker." },
    };
  return { rotulo: "Ligado", tom: "aviso", faixa: { tom: "parada", texto: "Ligado na página, mas o worker não está respondendo." } };
}

function Limites({ cfg }: { cfg?: Record<string, any> }) {
  if (!cfg) return <div>O worker ainda não informou os limites.</div>;
  const linhas = [
    `Expediente: ${cfg.janela_inicio_h}h às ${cfg.janela_fim_h}h, em dia útil · último lote ${cfg.corte_min} min antes do fim (nunca depois das 21h)`,
    `Teto diário: ${num(cfg.teto_diario)} · lotes de ${(cfg.rampa || []).map(num).join(", ")} e depois até ${num(cfg.lote_max)}`,
    `Trava de experiência: segura com ${cfg.exp_segura_por_mil} por 1.000 e encerra o dia com ${cfg.exp_encerra_por_mil} (mínimo de ${cfg.exp_min_casos} casos)`,
    `Público: ${cfg.nivel_alvo === "graduacao" ? "só graduação" : cfg.nivel_alvo || "todos os níveis"} · respostas classificadas por ${cfg.classificador || "—"} · API do CRM a ${cfg.crm_rpm} chamadas por minuto`,
    `Fila: segura quando sobe ${cfg.fila_sobe_segura} desde o lote anterior e pausa quando sobe ${cfg.fila_sobe_pausa} · mínimo de ${cfg.atendentes_min} atendentes online`,
    `Falha de envio até ${Math.round(cfg.falha_envio_max * 100)}% · a maior espera aparece na tabela, mas não entra nas regras`,
    `Grupo de controle: ${cfg.controle_pct}% · até ${cfg.max_msgs_ciclo} mensagens por aluno no ciclo`,
  ];
  return (
    <>
      {linhas.map((l) => (
        <div key={l}>{l}</div>
      ))}
    </>
  );
}

function textoCampanha(p: Plano): { texto: string; tom: Tom | null } {
  const c = p.campanha;
  const estados: Record<string, [string, Tom | null]> = {
    enviando: ["enviando", "ok"],
    pausada: ["pausada", "aviso"],
    concluida: ["concluída", "neutro"],
    cancelada: ["cancelada", "ruim"],
    erro: ["em erro: precisa de uma pessoa", "ruim"],
    recusada: ["não lançada: a conferência do público recusou", "ruim"],
  };
  let texto = `Etiqueta do dia: ${p.etiqueta_dia || "não informada"}. `;
  let tom: Tom | null = null;
  if (!c || !c.estado) {
    texto += "Campanha do dia ainda não lançada.";
  } else {
    const e = estados[c.estado] || [c.estado, null];
    tom = e[1];
    texto += `Campanha do dia ${e[0]}`;
    if (c.total != null) texto += `: ${num(c.processados || 0)} de ${num(c.total)} processados, ${num(c.falhas || 0)} falhas`;
    if (c.janela) texto += `, janela ${c.janela}`;
    if (c.nao_enviados) texto += `, ${num(c.nao_enviados)} ficaram sem receber`;
    texto += `.${c.motivo ? ` ${c.motivo}.` : ""}`;
  }
  return { texto, tom };
}

export function MotorAtivacoes() {
  const cliente = useQueryClient();
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erroAcao, setErroAcao] = useState<string | null>(null);
  const [ocupado, setOcupado] = useState(false);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  // Mesmas duas chamadas da antiga, juntas, a cada 30 s. O diário que falha vira lista vazia.
  const q = useQuery({
    queryKey: ["motor-estado"],
    queryFn: async () => {
      const [estado, diario] = await Promise.all([
        chamar<Estado>("/api/motor/estado", undefined, "Falha ao ler o estado do motor."),
        chamar<Diario>("/api/motor/diario?limit=120").catch(() => ({}) as Diario),
      ]);
      return { estado, diario: diario.itens || [] };
    },
    refetchInterval: INTERVALO_MS,
  });
  const e = q.data?.estado;
  const diario = q.data?.diario ?? [];

  async function acao(url: string, corpo: unknown, padrao: string, sucesso: (r: any) => string, depois?: () => void) {
    setErroAcao(null);
    setOcupado(true);
    try {
      const r = await chamar<any>(url, { method: "POST", corpo }, padrao);
      setAviso({ tipo: "sucesso", texto: sucesso(r) });
      void cliente.invalidateQueries({ queryKey: ["motor-estado"] });
      depois?.();
    } catch (err) {
      setErroAcao(textoErro(err, padrao));
    } finally {
      setOcupado(false);
    }
  }

  function aprovar() {
    let etiqueta = "";
    if (e?.plano && !e.plano.simulado) {
      const r = window.prompt("Envio real. Qual é a etiqueta do dia (a que a importação da equipe aplicou no público de hoje)? Sem ela nada sai.", "");
      if (r === null || !r.trim()) return;
      etiqueta = r;
    } else if (!window.confirm("Aprovar o plano simulado de hoje? Em simulação a aprovação não envia nada.")) {
      return;
    }
    void acao("/api/motor/plano/aprovar", { etiqueta: etiqueta.trim() }, "Não consegui aprovar.", () => "Plano aprovado.");
  }

  function instalar() {
    if (!window.confirm("Criar as tabelas do motor neste banco? Só são criadas tabelas motor_. O motor continua desligado e em simulação.")) return;
    void acao(
      "/api/motor/instalar",
      "{}",
      "Não consegui instalar.",
      (r) => (r.ja_estava ? "As tabelas já existiam." : "Tabelas do motor criadas. O motor segue desligado."),
      () => void cliente.invalidateQueries({ queryKey: ["motor-resultados"] }),
    );
  }

  function controle(a: "ligar" | "desligar" | "parar" | "retomar") {
    let motivo = "";
    if (a === "parar") {
      const r = window.prompt("Parada geral: nenhum lote sai até alguém liberar. Motivo (opcional):", "");
      if (r === null) return;
      motivo = r;
    } else if (a === "ligar") {
      if (!window.confirm("Ligar o motor? Em simulação nada é enviado. Com o worker em envio real, os lotes saem depois da aprovação do plano.")) return;
    }
    const textos = { ligar: "Motor ligado.", desligar: "Motor desligado.", parar: "Parada geral acionada.", retomar: "Parada liberada." };
    void acao("/api/motor/controle", { acao: a, motivo }, "Não consegui gravar.", () => textos[a]);
  }

  const instalado = !!e?.instalado;
  const c = e?.controle || ({} as Controle);
  const modo = e && instalado ? modoDoMotor(e) : null;
  const faixaEstado = e && !instalado ? { tom: "sim" as const, texto: 'O motor ainda não foi instalado neste banco. Um administrador cria as tabelas pelo botão "Instalar o motor"; depois falta só o serviço do worker.' } : (modo?.faixa ?? null);
  const faixa = q.isError ? { tom: "parada" as const, texto: textoErro(q.error, "Falha ao ler o estado do motor.") } : faixaEstado;
  const w = e?.worker;
  const vivo = !!e?.worker_vivo;
  const ultima = (e?.fila || [])[0];
  const lotes = e?.lotes || [];
  const liberados = lotes.filter((l) => l.liberado_em);
  const totalHoje = liberados.reduce((s, l) => s + (l.tamanho || 0), 0);
  const p = e?.plano;
  const real = !!(p && !p.simulado);
  const campanha = real && p ? textoCampanha(p) : null;
  const x = e?.experiencia;
  const forte = !!x && (x.casos ?? 0) >= x.min_casos;
  const nivelExp: Tom | null = x && forte && (x.por_mil ?? 0) >= x.encerra_por_mil ? "ruim" : x && forte && (x.por_mil ?? 0) >= x.segura_por_mil ? "aviso" : null;
  const decisao = ultima && ultima.ok ? DECISAO[ultima.decisao || ""] || [ultima.decisao || "—", "neutro" as Tom] : null;
  const statusPlano: [string, Tom] | null = p ? ({ proposto: ["Aguardando aprovação", "aviso"], aprovado: [`Aprovado por ${p.aprovado_por || "—"}`, "ok"], encerrado: ["Dia encerrado", "ruim"] } as Record<string, [string, Tom]>)[p.status] || [p.status, "neutro"] : null;
  const r = p?.resumo;

  const btn = "controle";
  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <p className="text-sm max-w-2xl" style={{ color: "var(--text-muted)" }}>
          Avisos de pagamento em lotes, dosados pela fila de atendimento. Em simulação o motor monta os lotes e registra o que faria, sem enviar nada.
        </p>
        {e && (
          <div className="flex flex-wrap items-center gap-2">
            {!instalado && (
              <button type="button" className={`${btn} controle-primario`} disabled={ocupado} onClick={instalar}>
                Instalar o motor
              </button>
            )}
            {instalado && !c.ligado && (
              <button type="button" className={btn} disabled={ocupado} onClick={() => controle("ligar")}>
                Ligar
              </button>
            )}
            {instalado && !!c.ligado && (
              <button type="button" className={btn} disabled={ocupado} onClick={() => controle("desligar")}>
                Desligar
              </button>
            )}
            {instalado && !!c.parada_geral && (
              <button type="button" className={btn} disabled={ocupado} onClick={() => controle("retomar")}>
                Liberar parada
              </button>
            )}
            {instalado && !c.parada_geral && (
              <button type="button" className="rounded-xl px-4 py-2.5 text-sm font-bold text-white" style={{ background: "#e11d48" }} disabled={ocupado} onClick={() => controle("parar")}>
                Parada geral
              </button>
            )}
          </div>
        )}
      </div>

      {erroAcao && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroAcao}
        </p>
      )}
      {faixa && <Faixa tom={faixa.tom}>{faixa.texto}</Faixa>}
      {!e && q.isLoading && (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando…
        </p>
      )}

      {e && (
        <>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            <Cartao
              id="modo"
              rotulo="Motor"
              valor={instalado ? (modo?.rotulo ?? "—") : "Não instalado"}
              tom={instalado ? modo?.tom : "neutro"}
              sub={instalado ? (c.atualizado_por ? `Última mudança: ${c.atualizado_por}, ${diaHora(c.atualizado_em)}` : "") : "As tabelas do motor ainda não foram criadas neste banco."}
            />
            {instalado && (
              <>
                <Cartao
                  id="worker"
                  rotulo="Worker"
                  valor={!w ? "Nunca subiu" : vivo ? "Ativo" : "Sem sinal"}
                  tom={!w ? "neutro" : vivo ? "ok" : "ruim"}
                  sub={!w ? "Crie o segundo serviço no EasyPanel." : `Último tick ${diaHora(w.ultimo_tick_em)}${w.ultimo_erro ? ` · erro: ${w.ultimo_erro}` : ""}`}
                />
                <Cartao
                  id="fila"
                  rotulo="Fila agora"
                  valor={ultima && ultima.ok ? num(ultima.aguardando) : "—"}
                  tom={decisao ? decisao[1] : "neutro"}
                  sub={
                    ultima && ultima.ok
                      ? `${decisao?.[0]} · ${num(ultima.atendentes_online)} online · ${hora(ultima.lida_em)}${ultima.erro ? " · ensaio" : ""}`
                      : ultima
                        ? `Sem leitura: ${ultima.erro || ultima.motivo || ""}`
                        : "Sem leituras ainda."
                  }
                />
                <Cartao id="hoje" rotulo={real ? "Enviado hoje" : "Simulado hoje"} valor={num(totalHoje)} sub={`${liberados.length} de ${lotes.length} lotes${real ? " · envio real" : " · simulação"}`} />
              </>
            )}
          </div>

          {instalado && (
            <>
              <section className="cartao p-5 flex flex-col gap-3" aria-label="Plano do dia">
                <div className="flex flex-wrap items-baseline justify-between gap-2">
                  <h3 className="text-lg font-bold">{p ? (p.simulado ? "Plano do dia (simulado)" : "Plano do dia (envio real)") : "Plano do dia"}</h3>
                  <div className="flex flex-wrap items-center gap-2">
                    {statusPlano && <Selo tom={statusPlano[1]}>{statusPlano[0]}</Selo>}
                    {p && p.status === "proposto" && (
                      <button type="button" className="controle controle-primario" disabled={ocupado} onClick={aprovar}>
                        Aprovar plano
                      </button>
                    )}
                  </div>
                </div>
                <div>
                  {p && r && (
                    <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                      {`Ciclo ${p.ciclo} · ${num(r.total)} alunos em ${num(r.lotes)} lotes · ${num(r.adiados)} adiados · ${num(r.controle)} no grupo de controle`}
                    </span>
                  )}
                  {campanha && (
                    <p className="text-sm mt-2" style={campanha.tom ? { color: COR[campanha.tom] } : undefined}>
                      {campanha.texto}
                    </p>
                  )}
                </div>
                {!p && (
                  <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                    {e.carga
                      ? `Sem plano para hoje. Última carga: ${diaHora(e.carga.concluida_em)} (${num(e.carga.abertos_dia10)} com Dia 10 em aberto).`
                      : "Sem plano para hoje. O motor ainda não fez nenhuma carga da base."}
                  </p>
                )}
                {p && r && (
                  <div className="flex flex-col gap-4">
                    <div className="overflow-x-auto">
                      <table className="w-full text-[13px]">
                        <thead>
                          <tr>
                            <th className={TH}>Frente</th>
                            <th className={TH}>Mensagem</th>
                            <th className={`${TH} ${NUM}`}>Elegíveis hoje</th>
                            <th className={`${TH} ${NUM}`}>Fora do alvo</th>
                            <th className={TH}>Tirados pelos trilhos</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(r.acoes || []).map((a) => (
                            <tr key={`${a.frente}-${a.mensagem}`}>
                              <td className={TD}>{FRENTES[a.frente] || a.frente}</td>
                              <td className={TD}>{MENSAGENS[a.mensagem] || a.mensagem}</td>
                              <td className={`${TD} ${NUM}`}>{num(a.elegiveis)}</td>
                              <td className={`${TD} ${NUM}`}>{num(a.fora_do_alvo)}</td>
                              <td className={TD}>
                                {Object.entries(a.exclusoes || {})
                                  .map(([k, n]) => `${EXCLUSAO[k] || k} ${num(n)}`)
                                  .join(" · ") || "—"}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {Object.entries(r.por_estado || {}).map(([k, n]) => (
                        <Selo key={k} tom="neutro">{`${(e.estados || {})[k] || k} ${num(n)}`}</Selo>
                      ))}
                    </div>
                  </div>
                )}
              </section>

              <section className="cartao p-5 flex flex-col gap-3" aria-label="Lotes">
                <h3 className="text-lg font-bold">{real ? "Janelas de envio de hoje" : "Lotes de hoje"}</h3>
                {lotes.length === 0 ? (
                  <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                    Nenhum lote planejado para hoje.
                  </p>
                ) : (
                  <div className="overflow-x-auto">
                    <table className="w-full text-[13px]">
                      <thead>
                        <tr>
                          <th className={`${TH} ${NUM}`}>#</th>
                          <th className={TH}>Mensagem</th>
                          <th className={`${TH} ${NUM}`}>Previsto</th>
                          <th className={`${TH} ${NUM}`}>Liberado</th>
                          <th className={`${TH} ${NUM}`}>Entregues</th>
                          <th className={`${TH} ${NUM}`}>Falhas</th>
                          <th className={`${TH} ${NUM}`} title="Alunos que pediram para parar ou reclamaram">Parar/reclamar</th>
                          <th className={TH}>Situação</th>
                          <th className={TH}>Hora</th>
                          <th className={TH}>Motivo</th>
                        </tr>
                      </thead>
                      <tbody>
                        {lotes.map((l) => {
                          const s = STATUS_LOTE[l.status] || [l.status, "neutro" as Tom];
                          return (
                            <tr key={l.ordem}>
                              <td className={`${TD} ${NUM}`}>{num(l.ordem)}</td>
                              <td className={TD}>{MENSAGENS[l.mensagem] || l.mensagem}</td>
                              <td className={`${TD} ${NUM}`}>{num(l.tamanho_previsto)}</td>
                              <td className={`${TD} ${NUM}`}>{l.tamanho ? num(l.tamanho) : "—"}</td>
                              <td className={`${TD} ${NUM}`}>{l.entregues ? num(l.entregues) : "—"}</td>
                              <td className={`${TD} ${NUM}`}>{l.falhas ? num(l.falhas) : "—"}</td>
                              <td className={`${TD} ${NUM}`}>{l.parar_reclamar ? num(l.parar_reclamar) : "—"}</td>
                              <td className={TD}>
                                <Selo tom={s[1]}>{s[0]}</Selo>
                              </td>
                              <td className={TD}>{hora(l.liberado_em)}</td>
                              <td className={TD}>{l.motivo || ""}</td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </section>

              <section className="cartao p-5 flex flex-col gap-3" aria-label="Respostas e experiência">
                <h3 className="text-lg font-bold">Respostas e experiência (hoje)</h3>
                {x && (
                  <p className="text-sm" style={nivelExp ? { color: COR[nivelExp] } : undefined} data-experiencia>
                    {`${num(x.casos || 0)} alunos pediram para parar ou reclamaram, em ${num(x.entregues || 0)} mensagens: ${(x.por_mil || 0).toLocaleString("pt-BR")} por 1.000. Segura o próximo lote com ${x.segura_por_mil} e encerra o dia com ${x.encerra_por_mil} (a partir de ${x.min_casos} casos).`}
                  </p>
                )}
                <div className="flex flex-wrap gap-2">
                  {(e.respostas || []).length ? (
                    (e.respostas || []).map((a) => (
                      <Selo key={a.rotulo} tom="neutro">{`${ROTULOS[a.rotulo] || a.rotulo} ${num(a.n)}${a.revisar ? ` · ${num(a.revisar)} para revisão` : ""}`}</Selo>
                    ))
                  ) : (
                    <span className="text-sm" style={{ color: "var(--text-muted)" }}>
                      Nenhuma resposta registrada hoje.
                    </span>
                  )}
                </div>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                  O CRM não avisa quando o robô assume a conversa, então esta contagem é menor que o total de respostas.
                </p>
              </section>
            </>
          )}

          <div className="grid md:grid-cols-2 gap-5">
            {instalado && (
              <section className="cartao p-5 flex flex-col gap-3" aria-label="Fila e governador">
                <h3 className="text-lg font-bold">Fila e governador</h3>
                {(e.fila || []).length === 0 ? (
                  <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                    Sem leituras ainda.
                  </p>
                ) : (
                  <div className="overflow-x-auto">
                    <table className="w-full text-[13px]">
                      <thead>
                        <tr>
                          <th className={TH}>Hora</th>
                          <th className={`${TH} ${NUM}`}>Aguardando</th>
                          <th className={`${TH} ${NUM}`}>Maior espera</th>
                          <th className={`${TH} ${NUM}`}>Online</th>
                          <th className={TH}>Decisão</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(e.fila || []).slice(0, 12).map((f, i) => {
                          const d = DECISAO[f.decisao || ""] || [f.decisao || "—", "neutro" as Tom];
                          return (
                            <tr key={i}>
                              <td className={TD}>{hora(f.lida_em)}</td>
                              <td className={`${TD} ${NUM}`}>{num(f.aguardando)}</td>
                              <td className={`${TD} ${NUM}`}>{f.maior_espera_s == null ? "—" : `${Math.round(f.maior_espera_s / 60)} min`}</td>
                              <td className={`${TD} ${NUM}`}>{num(f.atendentes_online)}</td>
                              <td className={TD}>
                                <Selo tom={d[1]} titulo={f.motivo || ""}>{d[0]}</Selo>
                                {f.erro && <span className="text-xs ml-1" style={{ color: "var(--text-muted)" }}>{f.erro}</span>}
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </section>
            )}
            <section className="cartao p-5 flex flex-col gap-3" aria-label="Próximos dias de envio">
              <h3 className="text-lg font-bold">Próximos dias de envio</h3>
              <div className="text-sm flex flex-col gap-2">
                {(e.agenda || []).length ? (
                  (e.agenda || []).map((a) => (
                    <div key={a.dia}>
                      <b>{dia(a.dia)}</b> — {a.mensagens.map((m) => MENSAGENS[m] || m).join(", ")}
                    </div>
                  ))
                ) : (
                  <span style={{ color: "var(--text-muted)" }}>Nenhum dia de envio nos próximos dois meses.</span>
                )}
              </div>
              {instalado && (
                <>
                  <h3 className="text-lg font-bold pt-2">Limites em vigor</h3>
                  <div className="text-sm flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
                    <Limites cfg={w?.config} />
                  </div>
                </>
              )}
            </section>
          </div>

          {instalado && (
            <section className="cartao p-5 flex flex-col gap-3" aria-label="Diário de decisões">
              <h3 className="text-lg font-bold">Diário de decisões</h3>
              {diario.length === 0 && (
                <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                  Nada registrado ainda.
                </p>
              )}
              <div className="max-h-[26rem] overflow-auto">
                {diario.map((i, k) => (
                  <div key={k} className="grid gap-2.5 py-1.5 border-b text-[13px] md:grid-cols-[7.5rem_8.5rem_1fr]" style={{ borderColor: "var(--border)" }}>
                    <span className="tabular-nums" style={{ color: "var(--text-muted)" }}>{diaHora(i.criado_em)}</span>
                    <span style={{ color: "var(--text-muted)" }}>{i.autor}</span>
                    <span>{i.texto}</span>
                  </div>
                ))}
              </div>
            </section>
          )}
        </>
      )}

      <Resultados />
      <Reprise />
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
