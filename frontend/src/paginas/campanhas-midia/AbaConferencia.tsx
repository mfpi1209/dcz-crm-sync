import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { hojeIso } from "../../datas";
import { fmtNum, ordenarConferencia, resumoConferencia } from "./calculo";
import type { Aceite, ItemAceite } from "./tipos";
import { corTexto2, Erro, Esqueleto, Icone } from "./ui";

const ESTADO = {
  ok: { rotulo: "Dentro do limite", cor: "var(--positivo)", icone: "check_circle" },
  fora: { rotulo: "Fora do limite", cor: "var(--negativo)", icone: "error" },
  sem: { rotulo: "Sem veredito", cor: "var(--aviso)", icone: "help" },
} as const;
const estadoDe = (ok: boolean | null) => (ok === true ? "ok" : ok === false ? "fora" : "sem");

function Item({ i }: { i: ItemAceite }) {
  const e = ESTADO[estadoDe(i.ok)];
  return (
    <article data-testid="conf-item" className="cartao p-4 flex flex-col gap-3" style={{ borderLeft: `3px solid ${e.cor}` }}>
      <header className="flex items-start justify-between gap-3">
        <h4 className="text-sm font-semibold">{i.titulo}</h4>
        <span className="inline-flex items-center gap-1 text-xs font-semibold rounded-full px-2 py-0.5 shrink-0" style={{ color: e.cor, border: `1px solid ${e.cor}` }}>
          <Icone nome={e.icone} tamanho={14} cor={e.cor} /><span>{e.rotulo}</span>
        </span>
      </header>
      <dl className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm">
        <div><dt className="text-xs" style={corTexto2}>Painel</dt><dd className="font-semibold tabular-nums">{fmtNum(i.valor_painel)}</dd></div>
        <div><dt className="text-xs" style={corTexto2}>Referência</dt><dd className="font-semibold tabular-nums">{fmtNum(i.valor_referencia)}</dd></div>
        <div><dt className="text-xs" style={corTexto2}>Diferença</dt><dd className="font-semibold tabular-nums" style={i.ok === false ? { color: e.cor } : undefined}>{i.diferenca_pct == null ? "—" : `${fmtNum(i.diferenca_pct, 1)}%`}</dd></div>
        <div><dt className="text-xs" style={corTexto2}>Limite</dt><dd className="tabular-nums">{fmtNum(i.limite_pct)}%</dd></div>
      </dl>
      {i.motivo && <p className="text-xs flex items-center gap-1" style={corTexto2}><Icone nome="info" tamanho={14} />{i.motivo}</p>}
      <details className="text-xs">
        <summary className="cursor-pointer" style={corTexto2}>Consulta de conferência · fonte: {i.fonte}</summary>
        <pre className="mt-2 p-3 rounded-md overflow-x-auto whitespace-pre-wrap" style={{ background: "var(--surface-variant)" }}>{i.sql}</pre>
      </details>
    </article>
  );
}

export function AbaConferencia() {
  const [dia, setDia] = useState(hojeIso());
  const q = useQuery({ queryKey: ["camp-midia", "aceite", dia], queryFn: () => api<Aceite>(`/api/campanhas-midia/aceite?data=${dia}`) });
  const itens = useMemo(() => ordenarConferencia(q.data?.itens ?? []), [q.data]);
  const r = resumoConferencia(itens);

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm" style={corTexto2}>Cada número do painel conferido contra a fonte original do dia.</p>
        <label className="text-sm flex items-center gap-2">Dia <input type="date" className="controle" value={dia} onChange={(e) => setDia(e.target.value)} /></label>
      </div>
      {q.isError ? <Erro e={q.error} /> : !q.data ? (
        <div className="flex flex-col gap-4"><div className="grid grid-cols-3 gap-4">{[0, 1, 2].map((k) => <Esqueleto key={k} altura="h-20" />)}</div><Esqueleto altura="h-40" /></div>
      ) : (
        <>
          <div className="grid grid-cols-3 gap-4">
            {(["ok", "fora", "sem"] as const).map((k) => (
              <div key={k} className="cartao p-4 flex items-center gap-3">
                <Icone nome={ESTADO[k].icone} cor={ESTADO[k].cor} tamanho={28} />
                <div>
                  <div className="text-2xl font-bold tabular-nums" data-testid={`conf-${k}`}>{r[k]}</div>
                  <div className="text-xs" style={corTexto2}>{ESTADO[k].rotulo}</div>
                </div>
              </div>
            ))}
          </div>
          <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">{itens.map((i) => <Item key={i.id} i={i} />)}</div>
        </>
      )}
    </div>
  );
}
