import { useQuery } from "@tanstack/react-query";
import { chamar } from "../api";
import { RAIZ } from "../chaves";
import { Selo } from "../Selo";

interface Item {
  id: string;
  criadoEm: string;
  modo: string;
  motor?: string;
  nome: string;
  curso: string;
  polo: string;
  cupom?: string;
  status: string;
  resultado?: { ok?: boolean; status?: string; orderId?: string; siaa?: string };
}

export function Historico({ onVer, desabilitado }: { onVer: (id: string) => void; desabilitado: boolean }) {
  const q = useQuery({
    queryKey: [RAIZ, "nova", "historico"],
    queryFn: () => chamar<{ inscricoes?: Item[] }>("inscricoes"),
    refetchInterval: 15_000,
  });
  const lista = q.data?.inscricoes ?? [];
  const ok = lista.filter((x) => x.resultado?.ok).length;
  const erro = lista.filter((x) => x.status === "concluido" && !x.resultado?.ok).length;
  const resumo = lista.length
    ? `${lista.length} execução(ões) · ${ok} ok · ${erro} com problema (desde o último reinício do serviço)`
    : "desde o último reinício do serviço";

  return (
    <section className="cartao p-5 flex flex-col gap-3" aria-label="Execuções recentes">
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>
          Execuções recentes
        </h3>
        <span className="text-xs" style={{ color: "var(--text-muted)" }}>
          {resumo}
        </span>
      </div>
      {q.error && (
        <p role="status" className="text-xs m-0" style={{ color: "var(--insa-err)" }}>
          Não consegui carregar o histórico ({q.error.message}).
        </p>
      )}
      <div className="overflow-x-auto">
        <table className="tabela-cartao">
          <thead>
            <tr>
              {["Quando", "Modo · motor", "Candidato", "Curso · polo", "Cupom", "Resultado", ""].map((c, i) => (
                <th key={i} scope="col" className="text-left text-[11px] font-semibold uppercase whitespace-nowrap">
                  {c}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {lista.length === 0 && (
              <tr>
                <td colSpan={7} className="text-center py-5" style={{ color: "var(--text-muted)" }}>
                  Nenhuma ainda.
                </td>
              </tr>
            )}
            {lista.map((x) => {
              const res = x.resultado ?? {};
              return (
                <tr key={x.id}>
                  <td className="whitespace-nowrap">
                    {new Date(x.criadoEm).toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" })}
                  </td>
                  <td>{`${x.modo} · ${x.motor || "http"}`}</td>
                  <td>{x.nome}</td>
                  <td>
                    {x.curso}
                    <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>
                      {x.polo}
                    </small>
                  </td>
                  <td className="font-mono text-xs">{x.cupom || "—"}</td>
                  <td>
                    {x.status === "executando" ? (
                      <Selo tom="ativo">executando…</Selo>
                    ) : (
                      <>
                        <Selo tom={res.ok ? "ok" : "erro"}>{res.status || "?"}</Selo>
                        {res.orderId && <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>{res.orderId}</small>}
                        {res.siaa && <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>{`SIAA ${res.siaa}`}</small>}
                      </>
                    )}
                  </td>
                  <td className="text-right">
                    <button type="button" className="controle" disabled={desabilitado} onClick={() => onVer(x.id)} aria-label={`Ver execução de ${x.nome}`}>
                      Ver
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
