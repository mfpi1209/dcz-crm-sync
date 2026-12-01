import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { ia } from "../cliente";
import { AvisoErro, Carregando, Indicador, num, periodoDoMes, qs, Secao, SeletorPeriodo, Tabela, useNomeUsuario, usd, Vazio, type Periodo } from "./comum";

/** Aba Indicadores: uso, qualidade e falhas do assistente no período. */

export interface RespostaIndicadores {
  resumo: { ativos: number; perguntas: number; sem_fundamento: number; erros: number; respostas: number; latencia_media: number };
  por_usuario: { user_id: number; perguntas: number }[];
  ferramentas: { source: string; tool_name: string; total: number; falhas: number; ms: number | null }[];
  falhas_integracao: { name: string; falhas: number }[];
  avaliacoes: { positivas: number; negativas: number };
  custo_por_usuario: { user_id: number; custo: number; tokens: number }[];
  assuntos: { palavra: string; n: number }[];
}

function pct(a: number, b: number): string {
  if (!b) return "—";
  return `${((100 * a) / b).toLocaleString("pt-BR", { maximumFractionDigits: 1 })}%`;
}

export function Indicadores() {
  const [rascunho, setRascunho] = useState<Periodo>(periodoDoMes);
  const [periodo, setPeriodo] = useState<Periodo>(rascunho);
  const nome = useNomeUsuario(true);
  const q = useQuery({
    queryKey: ["ia-admin", "indicadores", periodo.de, periodo.ate],
    queryFn: () => ia<RespostaIndicadores>(`/api/admin/indicadores${qs({ de: periodo.de, ate: periodo.ate })}`),
  });
  const d = q.data;
  const maxAssunto = d ? Math.max(1, ...d.assuntos.map((a) => a.n)) : 1;

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <div className="flex flex-wrap gap-2 items-center">
        <SeletorPeriodo valor={rascunho} onChange={setRascunho} />
        <button type="button" className="controle" onClick={() => setPeriodo({ ...rascunho })}>
          Aplicar
        </button>
      </div>
      {q.isPending && <Carregando />}
      {q.isError && <AvisoErro erro={q.error} />}
      {d && (
        <>
          <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3">
            <Indicador rotulo="Usuários ativos" valor={num(d.resumo.ativos)} />
            <Indicador rotulo="Perguntas" valor={num(d.resumo.perguntas)} />
            <Indicador
              rotulo="Sem fundamento"
              valor={num(d.resumo.sem_fundamento)}
              contexto={`${pct(d.resumo.sem_fundamento, d.resumo.respostas)} das respostas`}
              cor="var(--aviso)"
            />
            <Indicador rotulo="Erros" valor={num(d.resumo.erros)} contexto={`${pct(d.resumo.erros, d.resumo.respostas)} das respostas`} cor="var(--negativo)" />
            <Indicador rotulo="Latência média" valor={`${num(d.resumo.latencia_media)} ms`} />
            <Indicador
              rotulo="Avaliações"
              valor={
                <span>
                  <span style={{ color: "var(--positivo)" }}><span className="material-symbols-outlined text-[18px] align-middle" aria-label="positivas">thumb_up</span> {num(d.avaliacoes.positivas)}</span>{" "}
                  <span style={{ color: "var(--negativo)" }}><span className="material-symbols-outlined text-[18px] align-middle" aria-label="negativas">thumb_down</span> {num(d.avaliacoes.negativas)}</span>
                </span>
              }
            />
          </div>

          <Secao titulo="Ferramentas mais usadas" icone="build">
            {!d.ferramentas.length ? (
              <Vazio texto="Nenhuma ferramenta usada no período." />
            ) : (
              <Tabela rotulo="Ferramentas mais usadas" alturaMax="360px">
                <thead>
                  <tr>
                    <th className="text-left">Ferramenta</th>
                    <th className="text-left">Origem</th>
                    <th className="text-right">Usos</th>
                    <th className="text-right">Falhas</th>
                    <th className="text-right">Tempo médio</th>
                  </tr>
                </thead>
                <tbody>
                  {d.ferramentas.map((f) => (
                    <tr key={`${f.source}:${f.tool_name}`}>
                      <td className="break-all">{f.tool_name}</td>
                      <td>{f.source}</td>
                      <td className="text-right tabular-nums">{num(f.total)}</td>
                      <td className="text-right tabular-nums" style={f.falhas ? { color: "var(--negativo)" } : undefined}>{num(f.falhas)}</td>
                      <td className="text-right tabular-nums">{f.ms === null ? "—" : `${num(Math.round(f.ms))} ms`}</td>
                    </tr>
                  ))}
                </tbody>
              </Tabela>
            )}
          </Secao>

          <div className="grid gap-4 lg:grid-cols-2">
            <Secao titulo="Falhas por integração" icone="error">
              {!d.falhas_integracao.length ? (
                <Vazio texto="Nenhuma falha de integração." />
              ) : (
                <Tabela rotulo="Falhas por integração">
                  <thead>
                    <tr>
                      <th className="text-left">Integração</th>
                      <th className="text-right">Falhas</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.falhas_integracao.map((f) => (
                      <tr key={f.name}>
                        <td>{f.name}</td>
                        <td className="text-right tabular-nums" style={{ color: "var(--negativo)" }}>{num(f.falhas)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Tabela>
              )}
            </Secao>

            <Secao titulo="Assuntos mais perguntados" icone="tag">
              {!d.assuntos.length ? (
                <Vazio texto="Sem perguntas no período." />
              ) : (
                <ul className="px-5 pb-4 flex flex-col gap-1 text-sm" aria-label="Assuntos">
                  {d.assuntos.map((a) => (
                    <li key={a.palavra} className="flex items-center gap-2">
                      <span className="w-28 truncate">{a.palavra}</span>
                      <span className="flex-1 h-1.5 rounded-full" style={{ background: "var(--bg-elevated)" }} aria-hidden>
                        <span className="block h-1.5 rounded-full" style={{ width: `${(a.n / maxAssunto) * 100}%`, background: "var(--primary)" }} />
                      </span>
                      <span className="tabular-nums w-10 text-right">{num(a.n)}</span>
                    </li>
                  ))}
                </ul>
              )}
            </Secao>
          </div>

          <div className="grid gap-4 lg:grid-cols-2">
            <Secao titulo="Perguntas por usuário" icone="person">
              {!d.por_usuario.length ? (
                <Vazio texto="Sem perguntas no período." />
              ) : (
                <Tabela rotulo="Perguntas por usuário" alturaMax="360px">
                  <thead>
                    <tr>
                      <th className="text-left">Usuário</th>
                      <th className="text-right">Perguntas</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.por_usuario.map((u) => (
                      <tr key={u.user_id}>
                        <td>{nome(u.user_id)}</td>
                        <td className="text-right tabular-nums">{num(u.perguntas)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Tabela>
              )}
            </Secao>
            <Secao titulo="Custo por usuário" icone="payments">
              {!d.custo_por_usuario.length ? (
                <Vazio texto="Sem consumo no período." />
              ) : (
                <Tabela rotulo="Custo por usuário" alturaMax="360px">
                  <thead>
                    <tr>
                      <th className="text-left">Usuário</th>
                      <th className="text-right">Tokens</th>
                      <th className="text-right">Custo</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.custo_por_usuario.map((u) => (
                      <tr key={u.user_id}>
                        <td>{nome(u.user_id)}</td>
                        <td className="text-right tabular-nums">{num(u.tokens)}</td>
                        <td className="text-right tabular-nums">{usd(u.custo)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Tabela>
              )}
            </Secao>
          </div>
        </>
      )}
    </div>
  );
}
