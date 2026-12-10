import { useQuery } from "@tanstack/react-query";
import { B, Cartao, type Livre, req, SeloNatureza, Tabela, textoErro, type Natureza } from "./comum";
import { Estado } from "./graficos";

/**
 * Central de preparação financeira (revisão 10/12/2026). Mostra o que já está pronto, o que falta e
 * onde resolver: fontes de dados, configurações (regras de comissão, calendário acadêmico,
 * atribuição), pendências e quais indicadores os dados de hoje já habilitam. O histórico de
 * repasses NÃO é obrigatório: sem ele o módulo usa a comissão reportada como estimativa.
 * Tudo vem pronto de GET /api/financeiro/preparacao (financeiro/painel.preparacao).
 */
export type IrPara = (area: string, sub?: string | null) => void;

const SITUACAO: Record<string, [Natureza, string]> = {
  realizado: ["realizado", "realizado"], reportado: ["reportado", "reportado"], estimado: ["estimativa", "estimado"],
  parcial: ["estimativa", "parcial"], indisponivel: ["indisponivel", "indisponível"],
};
const STATUS: Record<string, [string, string]> = { ok: ["ok", "em dia"], parcial: ["warn", "parcial"], ausente: ["bad", "ausente"] };

export function usePreparacao(dataCorte?: string) {
  return useQuery({
    queryKey: ["financeiro", "preparacao", dataCorte || ""], staleTime: 60000,
    queryFn: async () => (await req(`${B}/preparacao${dataCorte ? `?data_corte=${dataCorte}` : ""}`)).data as Livre,
  });
}

/** Faixa curta para a Visão geral: quantos indicadores estão habilitados e atalho para a central. */
export function FaixaPreparacao({ irPara, dataCorte }: { irPara: IrPara; dataCorte?: string }) {
  const q = usePreparacao(dataCorte);
  if (!q.data?.fontes) return null;   // resposta incompleta: a faixa é só atalho, some em silêncio
  const d = q.data;
  const faltam = (d.fontes as Livre[]).filter((f) => f.obrigatoria && f.status === "ausente");
  return (
    <div className="caixa-aviso flex flex-wrap items-center gap-2" data-tom={faltam.length ? "warn" : "ok"} role="status">
      <span><b>{d.habilitados} de {d.total_indicadores}</b> indicadores com dados.</span>
      {faltam.length > 0 && <span>Falta: {faltam.map((f: Livre) => f.nome).join(", ")}.</span>}
      <button type="button" className="underline ml-auto" onClick={() => irPara("admin", "preparacao")}>Abrir a central de preparação</button>
    </div>
  );
}

export function CentralPreparacao({ irPara, dataCorte }: { irPara: IrPara; dataCorte?: string }) {
  const q = usePreparacao(dataCorte);
  if (q.isLoading || q.isError || !q.data?.fontes) return <Estado carregando={q.isLoading} erro={q.isError ? textoErro(q.error) : q.data ? "Resposta incompleta do servidor." : null} />;
  const d = q.data;
  const acao = (a: Livre) => (
    <button type="button" className="controle" onClick={() => irPara(a.area, a.sub)}>
      {a.area === "receitas" ? "Lançar / conferir" : a.sub === "importacao" ? "Importar" : "Configurar"}
    </button>
  );
  return (
    <div className="flex flex-col gap-5">
      <Cartao titulo={`Indicadores habilitados: ${d.habilitados} de ${d.total_indicadores}`}
        nota="O módulo libera cada indicador conforme os dados chegam. Sem o extrato de repasses, LTV e payback usam a comissão reportada (estimativa).">
        <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
          {(d.indicadores as Livre[]).map((x) => {
            const [nat, txt] = SITUACAO[x.situacao] || SITUACAO.indisponivel;
            return (
              <div key={x.indicador} className="cartao p-3 flex flex-col gap-1">
                <div className="flex items-center justify-between gap-2"><span className="font-semibold text-sm">{x.indicador}</span>
                  <SeloNatureza natureza={nat} titulo={txt} /></div>
                <span className="text-xs" style={{ color: "var(--text-muted)" }}>usa: {(x.requer as string[]).join(", ")}</span>
              </div>
            );
          })}
        </div>
      </Cartao>
      <Cartao titulo="Fontes de dados" nota="Últimos 12 meses. Obrigatórias: matrículas, relatório de repasse e gasto de mídia. As demais refinam os números.">
        <Tabela linhas={d.fontes as Livre[]} colunas={[
          ["Fonte", (f) => <span><span className="font-semibold">{f.nome}</span>{!f.obrigatoria && <span className="text-xs" style={{ color: "var(--text-muted)" }}> (opcional)</span>}</span>],
          ["Situação", (f) => { const [tom, t] = STATUS[f.status] || STATUS.ausente; return <span className="selo" data-tom={tom}>{t}</span>; }],
          ["Meses conferidos", (f) => `${f.meses_completos}${f.meses_parciais ? ` + ${f.meses_parciais} parciais` : ""}`],
          ["Habilita", (f) => <span className="text-xs">{f.habilita}</span>],
          ["", (f) => acao(f.acao)],
        ]} />
      </Cartao>
      <div className="grid gap-5 lg:grid-cols-2">
        <Cartao titulo="Configurações" nota="Regras de comissão e calendário acadêmico ficam em Administração → Regras e calendário.">
          <Tabela linhas={d.configuracoes as Livre[]} colunas={[
            ["Item", (c) => <span title={c.dica}>{c.item}</span>],
            ["", (c) => <span className="selo" data-tom={c.ok ? "ok" : "warn"}>{Number(c.valor).toLocaleString("pt-BR")}</span>],
            ["", (c) => (c.ok ? null : acao(c.acao))],
          ]} />
        </Cartao>
        <Cartao titulo="Pendências abertas">
          {(d.pendencias_abertas as Livre[]).length ? (
            <Tabela linhas={d.pendencias_abertas as Livre[]} colunas={[["Tipo", (p) => String(p.tipo).replace(/_/g, " ")], ["Quantidade", (p) => p.n],
              ["", () => <button type="button" className="controle" onClick={() => irPara("admin", "pendencias")}>Resolver</button>]]} />
          ) : <p className="text-sm">Nenhuma pendência aberta.</p>}
        </Cartao>
      </div>
    </div>
  );
}
