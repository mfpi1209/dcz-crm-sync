import { useQuery } from "@tanstack/react-query";
import { type FormEvent, useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { hojeIso, somarDias } from "../../../datas";
import { chamar } from "../api";
import { Selo } from "../Selo";
import { GraficoBarras } from "../ui/GraficoBarras";
import { Kpi } from "../ui/Kpi";
import { Sub } from "../ui/Sub";
import { chavesRelatorios } from "./chaves";
import { consultar } from "./consulta";
import { dataBr, hms, NOME_MOTOR, numero, ORIGEM_PAINEL, quando } from "./formato";
import { INTERVALO_RELATORIO_MS } from "./intervalos";
import type { AfiliadosResposta, PainelResposta } from "./tipos";

const AVISO_AFILIADOS = "Afiliados: integração não configurada (Configuração → Afiliados)";

export function Inscricoes() {
  const [params, setParams] = useSearchParams();
  const hoje = hojeIso();
  const de = params.get("de") || somarDias(hoje, -7);
  const ate = params.get("ate") || hoje;
  const busca = params.get("busca") || "";
  const soErros = params.get("erros") === "1";

  // O que está digitado só vale depois do "Aplicar" (como na tela atual).
  const [rascunho, setRascunho] = useState({ de, ate, busca });
  useEffect(() => setRascunho({ de, ate, busca }), [de, ate, busca]);

  const q = new URLSearchParams({ de, ate });
  if (busca) q.set("busca", busca);
  if (soErros) q.set("erros", "1");

  const painel = useQuery({
    queryKey: chavesRelatorios.painel({ de, ate, busca, soErros }),
    queryFn: () => consultar<PainelResposta>(`painel?${q.toString()}`),
    refetchInterval: INTERVALO_RELATORIO_MS,
  });
  const afiliados = useQuery({
    queryKey: chavesRelatorios.afiliados(de, ate),
    queryFn: () => chamar<AfiliadosResposta>(`afiliados?${new URLSearchParams({ de, ate }).toString()}`),
    refetchInterval: INTERVALO_RELATORIO_MS,
  });

  function aplicar(ev: FormEvent) {
    ev.preventDefault();
    const prox = new URLSearchParams();
    prox.set("de", rascunho.de || de);
    prox.set("ate", rascunho.ate || ate);
    if (rascunho.busca.trim()) prox.set("busca", rascunho.busca.trim());
    if (soErros) prox.set("erros", "1");
    setParams(prox);
  }

  function alternarErros() {
    const prox = new URLSearchParams(params);
    if (soErros) prox.delete("erros");
    else prox.set("erros", "1");
    setParams(prox);
  }

  const p = painel.data;
  const af = afiliados.data;
  const afConectado = !!(af && af.ok !== false && af.chave);
  const afAvisar = !afiliados.isPending && !afConectado;
  const per = p?.periodo;

  return (
    <div className="flex flex-col gap-4">
      <section className="cartao p-5 flex flex-col gap-3" aria-label="Filtros das inscrições">
        <form onSubmit={aplicar} className="flex flex-wrap items-end gap-3">
          <label className="flex flex-col gap-1 rotulo">
            Data inicial
            <input
              type="date"
              className="controle font-normal"
              value={rascunho.de}
              onChange={(e) => setRascunho({ ...rascunho, de: e.target.value })}
            />
          </label>
          <label className="flex flex-col gap-1 rotulo">
            Data final
            <input
              type="date"
              className="controle font-normal"
              value={rascunho.ate}
              onChange={(e) => setRascunho({ ...rascunho, ate: e.target.value })}
            />
          </label>
          <label className="flex flex-col gap-1 rotulo grow min-w-[14rem] max-w-md">
            CPF, e-mail ou nome
            <input
              type="search"
              autoComplete="off"
              placeholder="000.000.000-00, e-mail ou nome"
              className="controle font-normal"
              value={rascunho.busca}
              onChange={(e) => setRascunho({ ...rascunho, busca: e.target.value })}
            />
          </label>
          <button type="submit" className="controle controle-primario">
            <span className="material-symbols-outlined" aria-hidden>check</span>
            Aplicar
          </button>
          <button type="button" className="controle" aria-pressed={soErros} onClick={alternarErros}
            style={soErros ? { borderColor: "var(--insa-err)", color: "var(--insa-err)", background: "var(--insa-err-bg)" } : undefined}>
            <span className="material-symbols-outlined" aria-hidden>error</span>
            Só erros
          </button>
        </form>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          {per ? `Período: ${dataBr(per.de)} a ${dataBr(per.ate)} · ` : ""}histórico do serviço de inscrição (Nova inscrição, CRM e manutenção)
        </p>
        {afAvisar && (
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {AVISO_AFILIADOS}
          </p>
        )}
        {painel.error && (
          <p role="status" className="text-xs" style={{ color: "var(--insa-err)" }}>
            {painel.error.message}
          </p>
        )}
      </section>

      {painel.isPending ? (
        <p role="status" className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando…
        </p>
      ) : p ? (
        <>
          <div className="grid gap-3 grid-cols-1 sm:grid-cols-2 lg:grid-cols-3">
            <Kpi
              destaque
              titulo="Tempo médio"
              valor={hms(p.tempoMedioS)}
              detalhe={p.tempoMedioS != null ? `${p.tempoMedioS} s por inscrição` : "sem execuções no período"}
            />
            <Kpi
              titulo="Registros"
              valor={numero(p.total)}
              detalhe={`${numero(p.sucesso)} ok · ${numero(p.falha)} erro · ${numero(p.real)} real · ${numero(p.ensaio)} ensaio`}
            />
            {afConectado && (
              <Kpi
                titulo="Afiliados"
                valor={af!.periodo ? numero(af!.periodo.afiliados) : "—"}
                detalhe={`${af!.periodo ? `de ${numero(af!.periodo.inscricoes)} inscrições · ` : ""}indicação em ${af!.valor == null ? "?" : af!.valor}% · total ${numero(af!.totalIndicados)}`}
              />
            )}
          </div>

          <div className="grid gap-3 grid-cols-1 lg:grid-cols-3">
            <GraficoBarras titulo="Erros" itens={p.erros} cor="--grafico-1" />
            <GraficoBarras titulo="Forma de ingresso" itens={p.porForma} cor="--grafico-2" />
            <GraficoBarras titulo="Departamento" itens={p.porDepartamento} cor="--grafico-3" />
          </div>

          <section className="cartao overflow-hidden" aria-labelledby="insa-ultimos">
            <h3 id="insa-ultimos" className="text-sm font-bold px-5 pt-5 pb-3" style={{ color: "var(--text-primary)" }}>
              Últimos registros
            </h3>
            <div className="overflow-x-auto">
              <table className="tabela-cartao">
                <thead>
                  <tr>
                    {["Quando", "Origem · modo", "Candidato", "Forma · curso", "Resultado", "Tempo"].map((c) => (
                      <th key={c} scope="col" className="text-left whitespace-nowrap">{c}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {(p.ultimos ?? []).length === 0 && (
                    <tr>
                      <td colSpan={6} style={{ color: "var(--text-muted)" }}>
                        {soErros ? "Nenhum erro no período." : "Nenhum registro no período."}
                      </td>
                    </tr>
                  )}
                  {(p.ultimos ?? []).map((r, i) => (
                    <tr key={`${r.em}-${i}`}>
                      <td className="whitespace-nowrap tabular-nums">{quando(r.em)}</td>
                      <td>{`${ORIGEM_PAINEL[r.origem ?? ""] || r.origem || "—"} · ${r.modo || "—"}${r.motor ? ` · ${NOME_MOTOR[r.motor] ?? r.motor}` : ""}`}</td>
                      <td>
                        {r.nome || "—"}
                        <Sub>{r.cpf}</Sub>
                      </td>
                      <td>
                        {r.forma || "—"}
                        <Sub>{`${r.curso || "—"} · ${r.polo || "—"}`}</Sub>
                      </td>
                      <td title={r.erro || undefined}>
                        <Selo tom={r.ok ? "ok" : "erro"}>{String(r.status || (r.ok ? "OK" : "ERRO"))}</Selo>
                        <Sub>{r.siaa ? `SIAA ${r.siaa}` : r.orderId}</Sub>
                      </td>
                      <td className="tabular-nums whitespace-nowrap">{r.s != null ? `${r.s}s` : "—"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </>
      ) : null}
    </div>
  );
}
