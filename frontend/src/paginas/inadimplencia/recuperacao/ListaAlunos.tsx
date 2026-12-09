import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../../api";
import { Cartao, textoErro } from "../comum";
import { fmt, rotuloCompetencia } from "../formato";
import { H, type PaginaAlunos, type Situacao, reais } from "./tipos";

const ABAS: { valor: Situacao; rotulo: string }[] = [
  { valor: "pagou", rotulo: "Pagou" },
  { valor: "saiu", rotulo: "Saiu do curso" },
  { valor: "sem_matricula", rotulo: "Sem matrícula" },
  { valor: "devendo", rotulo: "Devendo" },
  { valor: "entrou", rotulo: "Entrou de novo" },
];

export interface OpcaoLista {
  competencia: string;
  label: string;
  /** Rodada da posição desta competência (a última dela até a data da posição). */
  rodadaId: number;
}

/** Alunos de uma competência na rodada da posição dela, por situação, 50 por página, com CSV. */
export function ListaAlunos({ opcoes }: { opcoes: OpcaoLista[] }) {
  const [comp, setComp] = useState(opcoes[0]?.competencia ?? "");
  const [situacao, setSituacao] = useState<Situacao>("pagou");
  const [pagina, setPagina] = useState(1);
  const atual = opcoes.find((o) => o.competencia === comp) ?? opcoes[0];
  const qs = `rodada=${atual?.rodadaId}&competencia=${atual?.competencia}&situacao=${situacao}`;
  const q = useQuery({
    queryKey: ["inad-historico", "alunos", atual?.rodadaId, atual?.competencia, situacao, pagina],
    enabled: !!atual,
    queryFn: ({ signal }) => api<PaginaAlunos>(`${H}alunos?${qs}&pagina=${pagina}`, { signal }),
  });
  const total = q.data?.total ?? 0;
  const paginas = Math.max(1, Math.ceil(total / (q.data?.por_pagina || 50)));
  const muted = { color: "var(--text-muted)" };

  return (
    <Cartao
      titulo="Alunos"
      icone="group"
      acoes={
        <a className="controle" href={`${H}alunos?${qs}&formato=csv`} download>
          Exportar
        </a>
      }
    >
      <div className="flex flex-wrap gap-2 items-center mb-3">
      <select
        className="controle"
        aria-label="Competência da lista"
        value={atual?.competencia ?? ""}
        onChange={(e) => {
          setComp(e.target.value);
          setPagina(1);
        }}
      >
        {opcoes.map((o) => (
          <option key={o.competencia} value={o.competencia}>{o.label}</option>
        ))}
      </select>
      <div className="segmentado" role="tablist" aria-label="Situação">
        {ABAS.map((a) => (
          <button
            key={a.valor}
            type="button"
            role="tab"
            aria-selected={situacao === a.valor}
            onClick={() => {
              setSituacao(a.valor);
              setPagina(1);
            }}
          >
            {a.rotulo}
          </button>
        ))}
      </div>
      </div>
      {q.isError ? (
        <p role="alert" className="text-sm">{textoErro(q.error)}</p>
      ) : !q.data ? (
        <p className="text-sm" style={muted}>Carregando…</p>
      ) : q.data.alunos.length === 0 ? (
        <p className="text-sm" style={muted}>Nenhum aluno nesta situação.</p>
      ) : (
        <>
          <div className="overflow-x-auto">
            <table className="tabela-cartao" aria-label="Alunos da rodada">
              <thead>
                <tr>
                  <th className="text-left">RGM</th>
                  <th className="text-left">Nome</th>
                  <th className="text-left">Polo</th>
                  <th className="text-left">Curso</th>
                  <th className="text-left">Competência</th>
                  <th className="text-right">Valor em aberto</th>
                  <th className="text-right">Valor anterior</th>
                  <th className="text-left">No Matriculados</th>
                </tr>
              </thead>
              <tbody>
                {q.data.alunos.map((a) => (
                  <tr key={`${a.competencia}-${a.rgm}`}>
                    <td>{a.rgm}</td>
                    <td>{a.nome}</td>
                    <td>{a.polo}</td>
                    <td>{a.curso}</td>
                    <td>{rotuloCompetencia(a.competencia)}</td>
                    <td className="text-right tabular-nums">{reais(a.valor_aberto)}</td>
                    <td className="text-right tabular-nums">{reais(a.valor_anterior)}</td>
                    <td>{a.situacao_matriculado ?? "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="flex items-center justify-between mt-3 text-xs" style={muted}>
            <span>{fmt(total)} aluno(s)</span>
            <div className="flex gap-2 items-center">
              <button type="button" className="controle" disabled={pagina <= 1} onClick={() => setPagina((p) => p - 1)}>
                Anterior
              </button>
              <span>{pagina} / {paginas}</span>
              <button type="button" className="controle" disabled={pagina >= paginas} onClick={() => setPagina((p) => p + 1)}>
                Próxima
              </button>
            </div>
          </div>
        </>
      )}
    </Cartao>
  );
}
