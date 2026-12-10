import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import { api } from "../../../api";
import { Cartao, Indicador, textoErro } from "../comum";
import { fmt, fmtData, fmtPct } from "../formato";
import { ListaAlunos } from "./ListaAlunos";
import { QuadrosPorMes } from "./QuadrosPorMes";
import { H, type Resumo, type RodadaLista, reais } from "./tipos";

/**
 * Aba Histórico (09/12/2026): recuperação das mensalidades antigas, rodada a rodada, a partir do
 * card "Inadimplentes – Histórico" do Upload Acadêmico. Só lê o resumo pronto do servidor.
 * Filtros: datas de upload (rodadas) e competências; vale o Aplicar, como na aba Atual.
 */
interface Filtro {
  rodadas: number[] | null; // null = todas
  competencias: string[] | null;
}
const TODAS: Filtro = { rodadas: null, competencias: null };

/** O que está nos controles antes do Aplicar: semestre ("2026-2") e/ou uma competência. */
interface Rascunho {
  rodadas: number[] | null;
  semestre: string;
  competencia: string;
}
const RASCUNHO_VAZIO: Rascunho = { rodadas: null, semestre: "", competencia: "" };

/** "2026-08" → "2026-2" (jul–dez); "2026-03" → "2026-1" (jan–jun). */
export const semestreDe = (comp: string) => `${comp.slice(0, 4)}-${Number(comp.slice(5, 7)) <= 6 ? 1 : 2}`;
const rotuloSemestre = (s: string) =>
  s.endsWith("-1") ? `1º semestre/${s.slice(0, 4)} (jan–jun)` : `2º semestre/${s.slice(0, 4)} (jul–dez)`;

function filtroDe(r: Rascunho, comps: string[]): Filtro {
  const competencias = r.competencia ? [r.competencia] : r.semestre ? comps.filter((c) => semestreDe(c) === r.semestre) : null;
  return { rodadas: r.rodadas, competencias: competencias?.length ? competencias : null };
}

function qs(f: Filtro): string {
  const p: string[] = [];
  if (f.rodadas) p.push(`rodadas=${[...f.rodadas].sort((a, b) => a - b).join(",")}`);
  if (f.competencias) p.push(`competencias=${f.competencias.join(",")}`);
  return p.length ? `?${p.join("&")}` : "";
}

export function Recuperacao({ seletor }: { seletor: ReactNode }) {
  const [rascunho, setRascunho] = useState<Rascunho>(RASCUNHO_VAZIO);
  const [filtro, setFiltro] = useState<Filtro>(TODAS);
  const [rodadaAplicar, setRodadaAplicar] = useState(0);

  const rodadasQ = useQuery({
    queryKey: ["inad-historico", "rodadas"],
    queryFn: ({ signal }) => api<{ rodadas: RodadaLista[] }>(`${H}rodadas`, { signal }),
  });
  const resumoQ = useQuery({
    queryKey: ["inad-historico", "resumo", filtro, rodadaAplicar],
    queryFn: ({ signal }) => api<Resumo>(`${H}resumo${qs(filtro)}`, { signal }),
  });

  const cliente = useQueryClient();
  const todasRodadas = rodadasQ.data?.rodadas ?? [];
  const ultimaRodada = todasRodadas[0]; // a rota devolve a mais recente primeiro
  const apagar = useMutation({
    mutationFn: (id: number) => api<{ ok: boolean }>(`${H}rodada/${id}`, { method: "DELETE" }),
    onSuccess: () => {
      setRascunho(RASCUNHO_VAZIO);
      setFiltro(TODAS);
      void cliente.invalidateQueries({ queryKey: ["inad-historico"] });
    },
    onError: (e) => window.alert("Erro: " + (e as Error).message),
  });
  function pedirApagar() {
    if (!ultimaRodada) return;
    const quando = fmtData(ultimaRodada.data);
    if (!window.confirm(`Apagar a rodada de ${quando}?\nOs dados dela saem do Histórico. Esta ação não pode ser desfeita.`)) return;
    apagar.mutate(ultimaRodada.id);
  }
  const todasComps = [...new Set(todasRodadas.flatMap((r) => r.arquivos.map((a) => a.competencia)))].sort();
  const semestres = [...new Set(todasComps.map(semestreDe))].sort().reverse();
  const compsDoSemestre = rascunho.semestre ? todasComps.filter((c) => semestreDe(c) === rascunho.semestre) : todasComps;
  const rotuloComp = (c: string) => resumo?.competencias.find((x) => x.value === c)?.label ?? c;
  const marcada = (id: number) => rascunho.rodadas == null || rascunho.rodadas.includes(id);
  const alternar = (id: number) =>
    setRascunho((r) => {
      const atuais = r.rodadas ?? todasRodadas.map((x) => x.id);
      const prox = atuais.includes(id) ? atuais.filter((x) => x !== id) : [...atuais, id];
      return { ...r, rodadas: prox.length === todasRodadas.length ? null : prox };
    });
  const aplicar = (f: Filtro) => {
    setFiltro(f);
    setRodadaAplicar((n) => n + 1);
  };

  const resumo = resumoQ.data;
  const pctEsp = resumo?.pct_repasse_especulado ?? 30;
  // Só admin vê valores (R$, repasse, lista de alunos): o servidor diz se a resposta veio completa.
  const completo = resumo?.completo === true;
  const pos = resumo?.posicao ?? null;
  const opcoesLista = (pos?.tabela ?? []).flatMap((t) => {
    const pontos = resumo?.series.find((s) => s.competencia === t.competencia)?.pontos ?? [];
    const ultimo = pontos[pontos.length - 1];
    return ultimo ? [{ competencia: t.competencia, label: t.label, rodadaId: ultimo.rodada_id }] : [];
  });

  return (
    <div className="flex flex-col gap-6 max-w-6xl">
      <section className="flex flex-wrap gap-2 items-center" aria-label="Filtros do histórico">
        <div className="flex flex-wrap gap-3 items-center text-sm" role="group" aria-label="Uploads">
          <span className="rotulo">Uploads:</span>
          {todasRodadas.length === 0 && <span style={{ color: "var(--text-muted)" }}>—</span>}
          {todasRodadas.map((r) => (
            <label key={r.id} className="flex items-center gap-1">
              <input type="checkbox" checked={marcada(r.id)} onChange={() => alternar(r.id)} />
              {fmtData(r.data)}
            </label>
          ))}
          {ultimaRodada && completo && (
            <button type="button" className="controle text-xs" disabled={apagar.isPending} onClick={pedirApagar}>
              {`Apagar última rodada (${fmtData(ultimaRodada.data)})`}
            </button>
          )}
        </div>
        <select
          className="controle"
          aria-label="Semestre do histórico"
          value={rascunho.semestre}
          onChange={(e) => setRascunho((r) => ({ ...r, semestre: e.target.value, competencia: "" }))}
        >
          <option value="">Todos os semestres</option>
          {semestres.map((s) => (
            <option key={s} value={s}>{rotuloSemestre(s)}</option>
          ))}
        </select>
        <select
          className="controle"
          aria-label="Competências do histórico"
          value={rascunho.competencia}
          onChange={(e) => setRascunho((r) => ({ ...r, competencia: e.target.value }))}
        >
          <option value="">Todas as competências</option>
          {compsDoSemestre.map((c) => (
            <option key={c} value={c}>{rotuloComp(c)}</option>
          ))}
        </select>
        <div className="flex gap-2 md:ml-auto">
          {seletor}
          <button
            type="button"
            className="controle"
            onClick={() => {
              setRascunho(RASCUNHO_VAZIO);
              aplicar(TODAS);
            }}
          >
            Limpar
          </button>
          <button type="button" className="controle controle-primario" disabled={resumoQ.isFetching} onClick={() => aplicar(filtroDe(rascunho, todasComps))}>
            {resumoQ.isFetching ? "Aplicando…" : "Aplicar"}
          </button>
        </div>
      </section>

      {resumoQ.isError ? (
        <div role="alert" className="cartao p-5 text-sm">{textoErro(resumoQ.error)}</div>
      ) : !resumo ? (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</p>
      ) : !pos ? (
        <div className="cartao p-12 text-center">
          <p className="text-lg font-semibold mb-2">Nenhuma rodada enviada ainda</p>
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            Suba as planilhas atualizadas em <strong>Upload Acadêmico → Inadimplentes – Histórico</strong>.
          </p>
        </div>
      ) : (
        <>
          <p className="text-xs -mb-3" style={{ color: "var(--text-muted)" }}>Posição em {fmtData(pos.data)}</p>
          <div className={`grid grid-cols-2 ${completo ? "lg:grid-cols-5" : "lg:grid-cols-4"} gap-4`}>
            <Indicador
              rotulo="Devendo"
              valor={fmt(pos.cartoes.alunos_devendo)}
              rodape={completo ? `${reais(pos.cartoes.repasse_aberto)} de repasse em aberto` : "alunos com fatura em aberto"}
            />
            <Indicador rotulo="Pagaram" valor={fmt(pos.cartoes.pagaram)} rodape="desde a rodada anterior" />
            <Indicador rotulo="Saíram do curso" valor={fmt(pos.cartoes.sairam)} rodape="desde a rodada anterior" />
            <Indicador rotulo="Sem matrícula encontrada" valor={fmt(pos.cartoes.sem_matricula)} rodape="fora do Matriculados" />
            {!completo ? null : pos.cartoes.repasse_recuperado >= 1_000_000 ? (
              <Indicador
                rotulo="Repasse recuperado"
                valor={`R$ ${(pos.cartoes.repasse_recuperado / 1_000_000).toFixed(2).replace(".", ",")} mi`}
                rodape={`${reais(pos.cartoes.repasse_recuperado)} · planilha de comissão`}
              />
            ) : (
              <Indicador rotulo="Repasse recuperado" valor={reais(pos.cartoes.repasse_recuperado)} rodape="planilha de comissão" />
            )}
          </div>

          <div className="text-xs flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            <p>“Pagou” inclui acordos e renegociações: a planilha não diferencia.</p>
            {completo && (
              <>
                <p>{`Repasse em aberto é especulação: ${pctEsp}% de repasse sobre o valor em aberto (que inclui juros).`}</p>
                <p>
                  Repasse recuperado é o valor real da planilha de comissão, só de quem saiu da inadimplência pagando (quem
                  saiu de vários meses tem o repasse dividido entre eles). O teto por mês é a dívida × % real de repasse do aluno.
                </p>
              </>
            )}
          </div>

          <QuadrosPorMes
            titulo="Alunos devendo"
            icone="group"
            resumo={resumo}
            metrica={{ campo: "alunos_devendo", formatar: fmt, melhorQuando: "cai", variacao: "pct" }}
          />
          {/* Daqui para baixo há valores do que a empresa ganha: só admin (10/12/2026). O servidor nem manda os campos. */}
          {completo && (
          <>
          <QuadrosPorMes
            titulo="Repasse em aberto (R$)"
            icone="payments"
            resumo={resumo}
            nota={`Especulação: ${pctEsp}% de repasse sobre o valor em aberto.`}
            metrica={{
              campo: "repasse_aberto",
              formatar: reais,
              formatarEixo: (v) => (Math.abs(v) >= 1000 ? `R$ ${fmt(Math.round(v / 1000))} mil` : reais(v)),
              melhorQuando: "cai",
              variacao: "pct",
              extra: (p) => `Por aluno: ${reais((Number(p.media_por_aluno) * pctEsp) / 100)}`,
            }}
          />
          <QuadrosPorMes
            titulo="% recuperado"
            icone="trending_up"
            resumo={resumo}
            metrica={{
              campo: "pct_recuperado_alunos",
              formatar: fmtPct,
              melhorQuando: "sobe",
              variacao: "pp",
              extra: (p) => `Do valor: ${fmtPct(Number(p.pct_recuperado_valor))}`,
            }}
          />

          <Cartao titulo="Recuperação por competência" icone="table_rows" semPadding>
            <div className="overflow-x-auto">
              <table className="tabela-cartao" aria-label="Recuperação por competência">
                <thead>
                  <tr>
                    <th className="text-left">Competência</th>
                    <th className="text-right">Alunos (1ª rodada → agora)</th>
                    <th className="text-right">Repasse em aberto</th>
                    <th className="text-right">Pagaram</th>
                    <th className="text-right">Saíram</th>
                    <th className="text-right">Sem matrícula</th>
                    <th className="text-right">Repasse recuperado</th>
                    <th className="text-right">% alunos</th>
                    <th className="text-right">% valor</th>
                  </tr>
                </thead>
                <tbody>
                  {pos.tabela.map((t) => (
                    <tr key={t.competencia}>
                      <td>{t.label}</td>
                      <td className="text-right tabular-nums">{`${fmt(t.base_alunos)} → ${fmt(t.alunos_devendo)}`}</td>
                      <td className="text-right tabular-nums whitespace-nowrap">{reais(t.repasse_aberto)}</td>
                      <td className="text-right tabular-nums">{fmt(t.pagaram_total)}</td>
                      <td className="text-right tabular-nums">{fmt(t.sairam_total)}</td>
                      <td className="text-right tabular-nums">{fmt(t.sem_matricula_total)}</td>
                      <td className="text-right tabular-nums whitespace-nowrap">
                        {reais(t.repasse_recuperado)}
                        {t.pagou_sem_comissao > 0 && (
                          <span className="block text-[11px]" style={{ color: "var(--text-muted)" }}>
                            {`${fmt(t.pagou_sem_comissao)} sem comissão`}
                          </span>
                        )}
                      </td>
                      <td className="text-right tabular-nums">{fmtPct(t.pct_recuperado_alunos)}</td>
                      <td className="text-right tabular-nums">{fmtPct(t.pct_recuperado_valor)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </Cartao>

          {opcoesLista.length > 0 && (
            <ListaAlunos key={`${pos.data}|${opcoesLista.map((o) => `${o.competencia}:${o.rodadaId}`).join(",")}`} opcoes={opcoesLista} />
          )}
          </>
          )}
        </>
      )}
    </div>
  );
}
