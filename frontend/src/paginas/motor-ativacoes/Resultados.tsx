import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Cartao, MENSAGENS, NUM, ROTULOS, TD, TH, chamar, dia, num } from "./comum";

/**
 * Resultado do ciclo, comportamento/previsão e textos dos avisos (bloco da página `motor_ativacoes`;
 * mesma API da tela antiga: GET /api/motor/resultados[?ciclo=]). Só leitura.
 */

const ESTADOS: Record<string, string> = {
  sem_historico: "Sem histórico",
  em_dia: "Em dia",
  silenciado: "Silenciado",
  tardio: "Tardio",
  primeiro_atraso: "Primeiro atraso",
  nao_reage: "Não reage",
};

interface Braco {
  alunos: number;
  em_dia: number;
  taxa_em_dia: number | null;
  taxa_ate_dia25: number | null;
}
interface Diferenca {
  diferenca_pp: number | null;
  de_pp: number | null;
  ate_pp: number | null;
  conclusivo: boolean;
  a_mais?: number;
}
interface Resultado {
  ciclo: string;
  motor: Braco;
  controle: Braco;
  em_dia: Diferenca;
  cobertura: { taxa: number | null; receberam: number; controle_que_recebeu?: number };
  dia10_fechado: boolean;
  dia25_fechado: boolean;
  corte_dia10: string;
  corte_dia25: string;
  amostra_minima_controle: number;
  por_estado: { estado: string; motor: Braco; controle: Braco; em_dia: Diferenca }[];
  por_mensagem: {
    mensagem: string;
    variante: string;
    sairam: number;
    taxa_entrega: number | null;
    taxa_leitura: number | null;
    taxa_resposta: number | null;
    parar_por_mil: number | null;
    taxa_em_dia: number | null;
  }[];
  respostas: Record<string, number>;
}
interface Faixa {
  esperado: number;
  margem: number;
}
interface Comportamento {
  ciclo: string;
  previsao: { em_dia: Faixa; tardio: Faixa; nao_pagou: Faixa } | null;
  ritmo: { diferenca: number; pagaram_ate_hoje: number; esperado_ate_hoje: number } | null;
  ciclos_de_base: string[];
  alunos_no_ciclo: number;
  pagaram_ate_hoje: number;
  amostra_minima: number;
  por_estado: { estado: string; alunos: number; em_dia: number | null; tardio: number | null; nao_pagou: number | null }[];
  por_estado_atual: Record<string, number>;
}
interface Texto {
  mensagem: string;
  variante: string;
  angulo: string;
  corpo: string;
  botoes: string[];
  problemas: string[];
  aprovado: boolean;
}
interface Dados {
  ok?: boolean;
  instalado?: boolean;
  ciclos: string[];
  resultado: Resultado;
  comportamento: Comportamento;
  textos?: Texto[];
}

const pct = (v: number | null | undefined) => (v == null ? "—" : `${(v * 100).toLocaleString("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })}%`);
const pp = (v: number | null | undefined) => (v == null ? "—" : `${v > 0 ? "+" : ""}${v.toLocaleString("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })} p.p.`);
const cicloTxt = (c: string) => {
  const [a, m] = c.split("-");
  return `${m}/${a}`;
};

function avisosDoResultado(r: Resultado): string[] {
  const avisos: string[] = [];
  if (!r.dia10_fechado) avisos.push(`Ciclo em andamento: "pagou em dia" só fecha depois de ${dia(r.corte_dia10)} (prazo mais a folga da baixa). Até lá os números sobem.`);
  else if (!r.dia25_fechado) avisos.push(`"Até o dia 25" só fecha depois de ${dia(r.corte_dia25)}.`);
  if (r.controle.alunos && r.controle.alunos < r.amostra_minima_controle)
    avisos.push(`Grupo de controle com ${num(r.controle.alunos)} alunos: abaixo de ${r.amostra_minima_controle} a diferença não é dada como conclusiva.`);
  if (r.cobertura.controle_que_recebeu)
    avisos.push(`${num(r.cobertura.controle_que_recebeu)} alunos do controle receberam mensagem: o controle está contaminado e a diferença fica menor do que o efeito real.`);
  if (!r.por_mensagem.some((x) => x.sairam)) avisos.push("Nenhum envio real neste ciclo: motor e controle receberam o mesmo tratamento, então a diferença esperada é zero.");
  return avisos;
}

function Previsao({ rotulo, f, id }: { rotulo: string; f: Faixa | undefined; id: string }) {
  return <Cartao id={id} rotulo={rotulo} valor={f ? num(f.esperado) : "—"} sub={f ? `entre ${num(Math.max(0, f.esperado - f.margem))} e ${num(f.esperado + f.margem)}` : "sem histórico suficiente"} />;
}

export function chaveResultados(ciclo: string) {
  return ["motor-resultados", ciclo] as const;
}

export function Resultados() {
  const [ciclo, setCiclo] = useState("");
  const q = useQuery({
    queryKey: chaveResultados(ciclo),
    queryFn: () => chamar<Dados>(`/api/motor/resultados${ciclo ? `?ciclo=${encodeURIComponent(ciclo)}` : ""}`, undefined, "Falha ao ler o resultado do ciclo."),
    staleTime: Infinity,
  });
  const d = q.data;
  const textos = d?.textos ?? [];
  const r = d?.resultado;
  const c = d?.comportamento;
  const avisos = r ? avisosDoResultado(r) : [];
  const msgs = r ? r.por_mensagem.filter((x) => x.sairam) : [];
  const rot = r ? Object.entries(r.respostas) : [];

  return (
    <>
      {q.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Resultado do ciclo: {q.error instanceof Error ? q.error.message : "falha ao ler."}
        </p>
      )}
      {d?.instalado && r && (
        <section className="cartao p-5 flex flex-col gap-4" aria-label="Resultado do ciclo">
          <div className="flex flex-wrap items-end justify-between gap-3">
            <div>
              <h3 className="text-lg font-bold">Resultado do ciclo</h3>
              <p className="text-sm max-w-3xl" style={{ color: "var(--text-muted)" }}>
                Pagamento dos alunos que ficaram com o motor contra o grupo de controle, que não recebe nada. O sorteio do controle é por aluno, então a diferença entre os dois é o efeito do motor.
              </p>
            </div>
            <div>
              <label htmlFor="mtz-ciclo" className="text-[11px] uppercase tracking-wider block mb-1" style={{ color: "var(--text-muted)" }}>
                Ciclo
              </label>
              <select id="mtz-ciclo" className="controle" value={ciclo || r.ciclo} onChange={(e) => setCiclo(e.target.value)}>
                {(d.ciclos.length ? d.ciclos : [r.ciclo]).map((x) => (
                  <option key={x} value={x}>
                    {cicloTxt(x)}
                  </option>
                ))}
              </select>
            </div>
          </div>
          {avisos.length > 0 && (
            <div className="rounded-xl p-3 text-sm" style={{ background: "rgba(245,158,11,.12)", border: "1px solid rgba(245,158,11,.45)" }}>
              {avisos.map((a) => (
                <p key={a}>{a}</p>
              ))}
            </div>
          )}
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            <Cartao id="motor" rotulo="Pagou em dia · motor" valor={pct(r.motor.taxa_em_dia)} sub={`${num(r.motor.em_dia)} de ${num(r.motor.alunos)} · até o dia 25: ${pct(r.motor.taxa_ate_dia25)}`} />
            <Cartao id="controle" rotulo="Pagou em dia · controle" valor={pct(r.controle.taxa_em_dia)} sub={`${num(r.controle.em_dia)} de ${num(r.controle.alunos)} · até o dia 25: ${pct(r.controle.taxa_ate_dia25)}`} />
            <Cartao
              id="efeito"
              rotulo="Efeito do motor"
              valor={pp(r.em_dia.diferenca_pp)}
              sub={r.em_dia.diferenca_pp == null ? "sem grupo de controle neste ciclo" : `entre ${pp(r.em_dia.de_pp)} e ${pp(r.em_dia.ate_pp)}${r.em_dia.conclusivo ? ` · ${num(r.em_dia.a_mais)} alunos a mais em dia` : " · ainda não dá para afirmar"}`}
            />
            <Cartao id="cobertura" rotulo="Receberam mensagem" valor={pct(r.cobertura.taxa)} sub={`${num(r.cobertura.receberam)} alunos fora do controle`} />
          </div>
          <div className="overflow-x-auto">
            <h4 className="text-sm font-bold mb-1">Por estado do aluno ao entrar no ciclo</h4>
            <table className="w-full text-[13px]">
              <thead>
                <tr>
                  <th className={TH}>Estado</th>
                  <th className={`${TH} ${NUM}`}>Alunos · motor</th>
                  <th className={`${TH} ${NUM}`}>Em dia</th>
                  <th className={`${TH} ${NUM}`}>Até o dia 25</th>
                  <th className={`${TH} ${NUM}`}>Alunos · controle</th>
                  <th className={`${TH} ${NUM}`}>Em dia</th>
                  <th className={`${TH} ${NUM}`}>Diferença</th>
                </tr>
              </thead>
              <tbody>
                {r.por_estado.length ? (
                  r.por_estado.map((x) => (
                    <tr key={x.estado}>
                      <td className={TD}>{ESTADOS[x.estado] || x.estado}</td>
                      <td className={`${TD} ${NUM}`}>{num(x.motor.alunos)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.motor.taxa_em_dia)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.motor.taxa_ate_dia25)}</td>
                      <td className={`${TD} ${NUM}`}>{num(x.controle.alunos)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.controle.taxa_em_dia)}</td>
                      <td className={`${TD} ${NUM}`}>
                        {pp(x.em_dia.diferenca_pp)}
                        {!x.em_dia.conclusivo && x.em_dia.diferenca_pp != null && <span style={{ color: "var(--text-muted)" }}> (incerto)</span>}
                      </td>
                    </tr>
                  ))
                ) : (
                  <tr>
                    <td className={TD} colSpan={7}>
                      Sem alunos neste ciclo.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          <div className="overflow-x-auto">
            <h4 className="text-sm font-bold mb-1">Por mensagem e variante</h4>
            {!msgs.length ? (
              <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                Nenhum envio real neste ciclo.
              </p>
            ) : (
              <table className="w-full text-[13px]">
                <thead>
                  <tr>
                    <th className={TH}>Mensagem</th>
                    <th className={TH}>Variante</th>
                    <th className={`${TH} ${NUM}`}>Saíram</th>
                    <th className={`${TH} ${NUM}`}>Entrega</th>
                    <th className={`${TH} ${NUM}`}>Leitura</th>
                    <th className={`${TH} ${NUM}`}>Resposta</th>
                    <th className={`${TH} ${NUM}`}>Parar ou reclamar / 1.000</th>
                    <th className={`${TH} ${NUM}`}>Pagou em dia</th>
                  </tr>
                </thead>
                <tbody>
                  {msgs.map((x) => (
                    <tr key={`${x.mensagem}-${x.variante}`}>
                      <td className={TD}>{MENSAGENS[x.mensagem] || x.mensagem}</td>
                      <td className={TD}>{x.variante}</td>
                      <td className={`${TD} ${NUM}`}>{num(x.sairam)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.taxa_entrega)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.taxa_leitura)}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.taxa_resposta)}</td>
                      <td className={`${TD} ${NUM}`}>{x.parar_por_mil == null ? "—" : x.parar_por_mil.toLocaleString("pt-BR")}</td>
                      <td className={`${TD} ${NUM}`}>{pct(x.taxa_em_dia)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
            <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
              "Pagou em dia" por mensagem é de quem recebeu, sem controle: serve para comparar variantes da mesma mensagem, não para medir o efeito.
            </p>
          </div>
          {rot.length > 0 && (
            <p className="text-sm" style={{ color: "var(--text-muted)" }}>
              Respostas: {rot.map(([k, v]) => `${ROTULOS[k] || k} ${num(v)}`).join(" · ")}
            </p>
          )}
        </section>
      )}

      {d?.instalado && c && (
        <section className="cartao p-5 flex flex-col gap-4" aria-label="Comportamento e previsão">
          <div>
            <h3 className="text-lg font-bold">Comportamento e previsão</h3>
            <p className="text-sm max-w-3xl" style={{ color: "var(--text-muted)" }}>
              O que o histórico de pagamento do semestre diz sobre o ciclo corrente. É leitura para quem aprova o plano: não muda nenhuma decisão do motor.
            </p>
          </div>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            <Previsao id="p-emdia" rotulo="Devem pagar em dia" f={c.previsao?.em_dia} />
            <Previsao id="p-tardio" rotulo="Devem pagar depois" f={c.previsao?.tardio} />
            <Previsao id="p-nao" rotulo="Devem ficar sem pagar" f={c.previsao?.nao_pagou} />
            <Cartao
              id="p-ritmo"
              rotulo="Ritmo até hoje"
              valor={c.ritmo ? `${c.ritmo.diferenca > 0 ? "+" : ""}${num(c.ritmo.diferenca)}` : "—"}
              sub={c.ritmo ? `${num(c.ritmo.pagaram_ate_hoje)} pagaram; o esperado para hoje era ${num(c.ritmo.esperado_ate_hoje)}` : "sem ciclo fechado para comparar"}
            />
          </div>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            {c.ciclos_de_base.length
              ? `Base: ${c.ciclos_de_base.map(cicloTxt).join(", ")}. ${num(c.alunos_no_ciclo)} alunos em ${cicloTxt(c.ciclo)}, ${num(c.pagaram_ate_hoje)} já com baixa. Estado com menos de ${c.amostra_minima} casos usa a taxa geral.`
              : "Ainda não há ciclo fechado no livro-razão do motor: a previsão aparece depois do primeiro ciclo completo (ou da importação do histórico)."}
          </p>
          <div className="overflow-x-auto">
            <h4 className="text-sm font-bold mb-1">De cada estado, como o aluno fechou o ciclo seguinte</h4>
            <table className="w-full text-[13px]">
              <thead>
                <tr>
                  <th className={TH}>Estado</th>
                  <th className={`${TH} ${NUM}`}>Casos no histórico</th>
                  <th className={`${TH} ${NUM}`}>Pagou em dia</th>
                  <th className={`${TH} ${NUM}`}>Pagou depois</th>
                  <th className={`${TH} ${NUM}`}>Não pagou</th>
                  <th className={`${TH} ${NUM}`}>Alunos hoje</th>
                </tr>
              </thead>
              <tbody>
                {c.por_estado.map((x) => (
                  <tr key={x.estado}>
                    <td className={TD}>{ESTADOS[x.estado] || x.estado}</td>
                    <td className={`${TD} ${NUM}`}>{num(x.alunos)}</td>
                    <td className={`${TD} ${NUM}`}>{pct(x.em_dia)}</td>
                    <td className={`${TD} ${NUM}`}>{pct(x.tardio)}</td>
                    <td className={`${TD} ${NUM}`}>{pct(x.nao_pagou)}</td>
                    <td className={`${TD} ${NUM}`}>{num(c.por_estado_atual[x.estado] || 0)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {textos.length > 0 && (
        <section className="cartao p-5 flex flex-col gap-3" aria-label="Textos dos avisos">
          <div>
            <h3 className="text-lg font-bold">Textos dos avisos</h3>
            <p className="text-sm max-w-3xl" style={{ color: "var(--text-muted)" }}>
              Propostas por mensagem e variante, com a verificação de qualidade. Nenhuma está cadastrada na Meta nem no CRM: o envio real usa o template configurado no ambiente.
            </p>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-[13px]">
              <thead>
                <tr>
                  <th className={TH}>Mensagem</th>
                  <th className={TH}>Var.</th>
                  <th className={TH}>O que testa</th>
                  <th className={TH}>Texto</th>
                  <th className={TH}>Botões</th>
                  <th className={TH}>Verificação</th>
                </tr>
              </thead>
              <tbody>
                {textos.map((t) => (
                  <tr key={`${t.mensagem}-${t.variante}`}>
                    <td className={TD}>{MENSAGENS[t.mensagem] || t.mensagem}</td>
                    <td className={TD}>{t.variante}</td>
                    <td className={TD}>{t.angulo}</td>
                    <td className={TD} style={{ whiteSpace: "pre-line", minWidth: "18rem" }}>
                      {t.corpo}
                    </td>
                    <td className={TD}>
                      {t.botoes.map((b, i) => (
                        <span key={i} className="block">
                          {b}
                        </span>
                      ))}
                    </td>
                    <td className={TD}>
                      {t.problemas.length ? (
                        <span style={{ color: "#f59e0b" }}>
                          {t.problemas.map((p, i) => (
                            <span key={i} className="block">
                              {p}
                            </span>
                          ))}
                        </span>
                      ) : (
                        <span style={{ color: "var(--positivo)" }}>Sem problemas</span>
                      )}
                      <br />
                      <span style={{ color: "var(--text-muted)" }}>{t.aprovado ? "Aprovado" : "Proposta: falta aprovar e cadastrar"}</span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </>
  );
}
