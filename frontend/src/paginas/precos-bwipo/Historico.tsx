import { useState } from "react";
import { Cartao, textoErro } from "./comum";
import {
  acimaDoMenor,
  type ColunaHist,
  dinheiro,
  filtrarHistorico,
  type FiltroHist,
  opcoesHistorico,
  type Ordem,
} from "./regras";
import type { Painel } from "./tipos";

const COLUNAS: { col: ColunaHist; rotulo: string }[] = [
  { col: "curso", rotulo: "Curso" },
  { col: "grau", rotulo: "Grau" },
  { col: "final", rotulo: "Final" },
  { col: "delta", rotulo: "Vs anterior" },
  { col: "menor", rotulo: "Menor em 6 meses" },
];

/** Histórico do painel (bpPainel + bpFiltrar + bpOrdenar). Filtro, busca e ordem não buscam nada. */
export function Historico({
  canais,
  painel,
  erro,
  carregando,
  canal,
  onCanal,
}: {
  canais: Painel["canais"];
  painel: Painel | undefined;
  erro: unknown;
  carregando: boolean;
  canal: string;
  onCanal: (c: string) => void;
}) {
  const [filtro, setFiltro] = useState<FiltroHist>("");
  const [busca, setBusca] = useState("");
  const [ordem, setOrdem] = useState<Ordem>({ col: "final", dir: "desc" });
  const opcoes = opcoesHistorico(canais);
  const linhas = filtrarHistorico(painel?.linhas ?? [], busca, filtro, ordem);

  function ordenar(col: ColunaHist) {
    setOrdem((o) => (o.col === col ? { col, dir: o.dir === "desc" ? "asc" : "desc" } : { col, dir: "desc" }));
  }

  return (
    <Cartao
      titulo="Histórico"
      icone="history"
      semPadding
      acoes={
        <div className="flex flex-wrap gap-2 items-center">
          <select className="controle" aria-label="Cota do histórico" value={canal} onChange={(e) => onCanal(e.target.value)}>
            {opcoes.map((o) => (
              <option key={o.canal} value={o.canal}>
                {o.nome}
              </option>
            ))}
          </select>
          <select className="controle" aria-label="Filtro do histórico" value={filtro} onChange={(e) => setFiltro(e.target.value as FiltroHist)}>
            <option value="">Todos</option>
            <option value="subiu">Mais caro</option>
            <option value="caiu">Mais barato</option>
            <option value="igual">Igual</option>
            <option value="acima">Acima do menor</option>
          </select>
          <input
            type="search"
            className="controle w-40"
            placeholder="Buscar"
            aria-label="Buscar no histórico"
            value={busca}
            onChange={(e) => setBusca(e.target.value)}
          />
        </div>
      }
    >
      {erro ? (
        <p className="px-5 pb-5 text-sm" style={{ color: "var(--danger)" }}>
          {textoErro(erro)}
        </p>
      ) : (
        <>
          <div className="overflow-auto max-h-[28rem]">
            <table className="tabela-cartao w-full" aria-label="Histórico de preços">
              <thead>
                <tr>
                  {COLUNAS.map(({ col, rotulo }) => {
                    const on = ordem.col === col;
                    return (
                      <th key={col} aria-sort={on ? (ordem.dir === "desc" ? "descending" : "ascending") : "none"}>
                        <button
                          type="button"
                          className="inline-flex items-center gap-1"
                          style={{ color: on ? "var(--text-primary)" : undefined }}
                          onClick={() => ordenar(col)}
                        >
                          {rotulo}
                          <span aria-hidden className="text-[9px]">
                            {on ? (ordem.dir === "desc" ? "▼" : "▲") : ""}
                          </span>
                        </button>
                      </th>
                    );
                  })}
                </tr>
              </thead>
              <tbody>
                {linhas.map((l) => (
                  <tr key={`${l.curso}|${l.grau}`}>
                    <td>{l.curso}</td>
                    <td>{l.grau}</td>
                    <td className="tabular-nums">{dinheiro(l.final)}</td>
                    <td className="tabular-nums">
                      {l.delta == null ? (
                        "—"
                      ) : (
                        <span style={{ color: l.delta < 0 ? "var(--positivo)" : l.delta > 0 ? "var(--negativo)" : undefined }}>
                          {`${l.delta > 0 ? "+" : ""}${l.delta.toLocaleString("pt-BR")}%`}
                        </span>
                      )}
                    </td>
                    <td className="tabular-nums">{acimaDoMenor(l) ? dinheiro(l.menor_6m) : "é o menor"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {carregando && !painel && (
            <p className="text-sm px-5 py-4" style={{ color: "var(--text-muted)" }}>
              Carregando…
            </p>
          )}
          {painel && !painel.linhas.length && (
            <p className="text-sm px-5 pb-5 pt-3" style={{ color: "var(--text-muted)" }}>
              Ainda não há snapshot.
            </p>
          )}
        </>
      )}
    </Cartao>
  );
}
