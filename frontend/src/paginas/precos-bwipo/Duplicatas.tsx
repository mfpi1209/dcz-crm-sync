import { useMutation, useQuery } from "@tanstack/react-query";
import { Fragment, useEffect, useState } from "react";
import { api } from "../../api";
import { Cartao } from "./comum";
import type { Logar } from "./Log";
import { dinheiro, mensagem } from "./regras";
import type { Duplicata, Duplicatas as RespostaDuplicatas, RespostaApagar } from "./tipos";

const P = "/api/bwipo-precos/duplicatas";

/**
 * Duplicatas "Cst Em X" / "X (4.0)" no CRM (bpDuplicatas): primeiro só lista (no clique);
 * apagar é outro clique com confirmação, e o servidor relê o CRM antes de apagar.
 */
export function CartaoDuplicatas({ logar }: { logar: Logar }) {
  // Cada "Procurar" (e cada volta depois de apagar) é uma leitura nova.
  const [rodada, setRodada] = useState(0);
  const [marcados, setMarcados] = useState<string[]>([]);

  const listaQ = useQuery({
    queryKey: ["precos-bwipo", "duplicatas", rodada],
    enabled: rodada > 0,
    queryFn: async ({ signal }) => {
      try {
        const data = await api<RespostaDuplicatas>(P, { signal });
        if (!data.ok) throw new Error(data.error || "");
        logar(
          "Duplicatas",
          `${data.apagar.length} para apagar, ${(data.outros || []).length} que não foram criadas pelo painel, ${data.sem_base.length} sem original.`,
          "info",
        );
        return data;
      } catch (e) {
        const m = mensagem(e) ?? "Falha ao listar.";
        logar("Duplicatas", m, "erro");
        throw new Error(m);
      }
    },
  });
  const dados = listaQ.data;
  useEffect(() => {
    setMarcados((dados?.apagar ?? []).map((x) => String(x.id)));
  }, [dados]);

  const apagar = useMutation({
    mutationFn: async (ids: string[]) => {
      logar("Duplicatas", `Apagando ${ids.length}…`, "info");
      try {
        const data = await api<RespostaApagar>(P + "/apagar", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ ids }),
        });
        if (!data.ok) throw new Error(data.error || "");
        (data.resultados || []).forEach((r) =>
          logar(
            "Duplicatas",
            r.ok ? `${r.nome} — apagado (fica ${r.mantem_nome})` : `${r.nome || r.id} — ${r.erro}`,
            r.ok ? "ok" : "erro",
          ),
        );
        logar("Duplicatas", `Fechou. ${data.apagados} apagados, ${data.erros} erro.`, data.erros ? "erro" : "ok");
      } catch (e) {
        logar("Duplicatas", mensagem(e) ?? "Falha ao apagar.", "erro");
      }
      setRodada((r) => r + 1);
    },
  });

  function pedirApagar() {
    const ids = (dados?.apagar ?? []).map((x) => String(x.id)).filter((id) => marcados.includes(id));
    if (!ids.length || apagar.isPending) return;
    if (!window.confirm(`Apagar ${ids.length} produtos duplicados no CRM? Não tem como desfazer. O curso de nome limpo fica.`)) return;
    apagar.mutate(ids);
  }

  const lendo = listaQ.isFetching;
  const n = marcados.length;
  const mostrarApagar = !lendo && !listaQ.isError && !!dados?.apagar.length;

  return (
    <Cartao
      titulo="Duplicatas no CRM"
      icone="content_copy"
      sub={'Produtos "Cst Em …" e "… (4.0)" que já têm o curso de nome limpo no mesmo grau. O curso de nome limpo nunca é apagado.'}
      acoes={
        <div className="flex gap-2">
          <button type="button" className="controle" disabled={lendo || apagar.isPending} onClick={() => setRodada((r) => r + 1)}>
            Procurar duplicatas
          </button>
          {mostrarApagar && (
            <button
              type="button"
              className="controle"
              style={{ color: "var(--negativo)", borderColor: "var(--negativo)" }}
              disabled={!n || apagar.isPending}
              onClick={pedirApagar}
            >
              {`Apagar ${n} ${n === 1 ? "duplicata" : "duplicatas"}`}
            </button>
          )}
        </div>
      }
    >
      {rodada > 0 && (
        <div className="text-sm flex flex-col gap-2">
          {lendo ? (
            <p style={{ color: "var(--text-muted)" }}>Lendo os produtos do CRM…</p>
          ) : listaQ.isError ? (
            <p style={{ color: "var(--negativo)" }}>{(listaQ.error as Error).message}</p>
          ) : dados ? (
            <>
              {dados.apagar.length ? (
                <div className="max-h-80 overflow-auto">
                  {dados.apagar.map((x) => (
                    <label key={String(x.id)} className="flex items-start gap-2 py-1">
                      <input
                        type="checkbox"
                        className="mt-1"
                        checked={marcados.includes(String(x.id))}
                        onChange={() =>
                          setMarcados((m) => (m.includes(String(x.id)) ? m.filter((i) => i !== String(x.id)) : [...m, String(x.id)]))
                        }
                      />
                      <span>
                        <b>{x.nome}</b>{" "}
                        <span style={{ color: "var(--text-muted)" }}>
                          · {x.grau} · {dinheiro(x.preco)}
                        </span>
                        <br />
                        <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                          Fica: {x.mantem_nome}
                        </span>
                      </span>
                    </label>
                  ))}
                </div>
              ) : (
                <p style={{ color: "var(--text-muted)" }}>Nenhuma duplicata com o curso original no CRM.</p>
              )}
              <Bloco lista={dados.outros} titulo="Têm o original, mas não foram criados pelo painel" />
              <Bloco lista={dados.sem_base} titulo="Sem o curso original no CRM" />
            </>
          ) : null}
        </div>
      )}
    </Cartao>
  );
}

function Bloco({ lista, titulo }: { lista?: Duplicata[]; titulo: string }) {
  if (!lista?.length) return null;
  return (
    <div className="pt-3">
      <div className="font-semibold">{`${titulo} (${lista.length}), não serão apagados:`}</div>
      <div className="text-xs" style={{ color: "var(--text-muted)" }}>
        {lista.map((x, i) => (
          <Fragment key={String(x.id)}>
            {i > 0 && " · "}
            <span>{`${x.nome} (${x.grau}${x.sku ? " · " + x.sku : ""})`}</span>
          </Fragment>
        ))}
      </div>
    </div>
  );
}
