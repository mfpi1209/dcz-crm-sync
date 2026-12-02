import { Cartao, Dica, LinhaAviso, Mono, Selo } from "./comum";
import { CLASSES, data, MODOS, MODULOS, ORIGENS, tomHistorico } from "./formato";
import type { ItemHistorico } from "./tipos";

export interface ListaHistorico {
  itens: ItemHistorico[];
  temMais: boolean;
  carregando: boolean;
  carregandoMais: boolean;
  erro: string | null;
  modulo: string;
  limite: string;
  onModulo: (v: string) => void;
  onLimite: (v: string) => void;
  onMais: () => void;
}

/** Histórico recente das verificações do keepalive (csHistoricoRow da antiga). */
export function Historico({ h }: { h: ListaHistorico }) {
  const controles = (
    <div className="flex flex-wrap gap-2 items-center">
      <select className="controle font-normal" aria-label="Módulo" value={h.modulo} onChange={(e) => h.onModulo(e.target.value)}>
        <option value="">Todos os módulos</option>
        <option value="academico">Acadêmico</option>
        <option value="financeiro">Financeiro</option>
        <option value="inscricoes">Inscrições</option>
      </select>
      <select className="controle font-normal" aria-label="Quantidade de eventos por vez" value={h.limite} onChange={(e) => h.onLimite(e.target.value)}>
        <option value="25">25 por vez</option>
        <option value="50">50 por vez</option>
        <option value="100">100 por vez</option>
        <option value="200">200 por vez</option>
      </select>
    </div>
  );
  return (
    <Cartao titulo="Histórico recente" icone="history" direita={controles}>
      <div className="overflow-x-auto">
        <table className="tabela-cartao">
          <thead>
            <tr>
              {["Quando", "Módulo", "Resultado", "Motivo", "Etapa", "Modo", "HTTP", "Duração", "Origem"].map((t) => (
                <th key={t} className="text-left">
                  {t}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {h.itens.length ? (
              h.itens.map((it, n) => {
                const mod = MODULOS.find((mm) => mm[0] === it.modulo)?.[1] || it.modulo || "—";
                return (
                  <tr key={(it.em || "") + n}>
                    <td className="whitespace-nowrap">{data(it.em, true)}</td>
                    <td>{mod}</td>
                    <td>
                      <Selo tom={tomHistorico(it.classe)}>{CLASSES[it.classe ?? ""] || it.classe || "—"}</Selo>
                    </td>
                    <td>
                      <Mono>{it.motivo || "—"}</Mono>
                    </td>
                    <td>{it.etapa || "—"}</td>
                    <td>{it.modo ? MODOS[it.modo] || it.modo : "—"}</td>
                    <td>{it.status_http === null || it.status_http === undefined ? "—" : it.status_http}</td>
                    <td>{it.duracao_ms === null || it.duracao_ms === undefined ? "—" : it.duracao_ms + " ms"}</td>
                    <td>{(it.origem && ORIGENS[it.origem]) || it.origem || "—"}</td>
                  </tr>
                );
              })
            ) : (
              <LinhaAviso
                colunas={9}
                texto={h.carregando ? "Carregando…" : h.erro ? h.erro : "Nenhum evento registrado."}
                erro={!h.carregando && !!h.erro}
              />
            )}
          </tbody>
        </table>
      </div>
      <div className="mt-3 flex gap-3 items-center">
        {h.temMais && (
          <button type="button" className="controle" disabled={h.carregandoMais} onClick={h.onMais}>
            Carregar mais
          </button>
        )}
        <Dica>{h.itens.length ? h.itens.length + " eventos exibidos" + (h.temMais ? "" : " (fim do histórico)") : ""}</Dica>
      </div>
    </Cartao>
  );
}
