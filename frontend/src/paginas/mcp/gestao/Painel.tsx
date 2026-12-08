import { useQuery } from "@tanstack/react-query";
import { mcp } from "../cliente";
import { AvisoErro, Carregando, Indicador, num, Secao, Selo, Tabela, Vazio } from "../comum";

/** Aba Dashboard: números das últimas 24 h e das ferramentas mais usadas em 7 dias. */

export interface RespostaPainel {
  numeros: {
    liberados: number;
    conexoes: number;
    chamadas_24h: number;
    negadas_24h: number;
    erros_24h: number;
    pendentes: number;
    clientes: number;
  };
  top_ferramentas: { ferramenta: string | null; n: number; ms: number | null }[];
  por_plataforma: { plataforma: string | null; n: number }[];
  servico_ativo: boolean;
}

export function Painel() {
  const q = useQuery({ queryKey: ["mcp-admin", "painel"], queryFn: () => mcp<RespostaPainel>("/painel"), refetchInterval: 60_000 });
  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const { numeros: n, top_ferramentas, por_plataforma, servico_ativo } = q.data;
  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <div className="flex items-center gap-2 text-sm">
        Acesso externo: {servico_ativo ? <Selo cor="positivo">Ligado</Selo> : <Selo cor="negativo">Desligado</Selo>}
      </div>
      <div className="grid gap-3 grid-cols-2 md:grid-cols-4">
        <Indicador rotulo="Usuários liberados" valor={num(n.liberados)} />
        <Indicador rotulo="Conexões ativas" valor={num(n.conexoes)} />
        <Indicador rotulo="Clientes ativos" valor={num(n.clientes)} />
        <Indicador rotulo="Ações pendentes" valor={num(n.pendentes)} cor={n.pendentes ? "var(--aviso)" : undefined} />
        <Indicador rotulo="Chamadas (24 h)" valor={num(n.chamadas_24h)} />
        <Indicador rotulo="Negadas (24 h)" valor={num(n.negadas_24h)} cor={n.negadas_24h ? "var(--aviso)" : undefined} />
        <Indicador rotulo="Erros (24 h)" valor={num(n.erros_24h)} cor={n.erros_24h ? "var(--negativo)" : undefined} />
      </div>
      <div className="grid gap-4 lg:grid-cols-2">
        <Secao titulo="Ferramentas mais usadas (7 dias)" icone="construction">
          {!top_ferramentas.length ? (
            <Vazio texto="Nenhuma chamada nos últimos 7 dias." />
          ) : (
            <Tabela rotulo="Ferramentas mais usadas">
              <thead>
                <tr>
                  <th className="text-left">Ferramenta</th>
                  <th className="text-right">Chamadas</th>
                  <th className="text-right">Tempo médio</th>
                </tr>
              </thead>
              <tbody>
                {top_ferramentas.map((f) => (
                  <tr key={f.ferramenta ?? "—"}>
                    <td className="break-all">{f.ferramenta ?? "—"}</td>
                    <td className="text-right tabular-nums">{num(f.n)}</td>
                    <td className="text-right tabular-nums">{f.ms != null ? `${num(f.ms)} ms` : "—"}</td>
                  </tr>
                ))}
              </tbody>
            </Tabela>
          )}
        </Secao>
        <Secao titulo="Chamadas por plataforma (7 dias)" icone="hub">
          {!por_plataforma.length ? (
            <Vazio texto="Nenhuma chamada nos últimos 7 dias." />
          ) : (
            <Tabela rotulo="Chamadas por plataforma">
              <thead>
                <tr>
                  <th className="text-left">Plataforma</th>
                  <th className="text-right">Chamadas</th>
                </tr>
              </thead>
              <tbody>
                {por_plataforma.map((p) => (
                  <tr key={p.plataforma ?? "—"}>
                    <td>{p.plataforma ?? "—"}</td>
                    <td className="text-right tabular-nums">{num(p.n)}</td>
                  </tr>
                ))}
              </tbody>
            </Tabela>
          )}
        </Secao>
      </div>
    </div>
  );
}
