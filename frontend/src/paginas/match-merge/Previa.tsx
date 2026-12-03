import { COR_ACAO, enderecoLead, type Acao } from "./base";

/**
 * Tabela da prévia de ações. Todo texto vindo do servidor entra como texto, nunca como HTML.
 * UNIFICAR é só aviso de duplicidade (mostra os ids): a execução do Bwipo não unifica nada.
 */

const fundo = (cor: string) => `color-mix(in srgb, ${cor} 14%, transparent)`;

function Leads({ acao }: { acao: Acao }) {
  const ids = acao.acao === "UNIFICAR" && acao.dup_lead_ids ? acao.dup_lead_ids : acao.lead_id ? [acao.lead_id] : [];
  if (!ids.length) return <span className="font-mono" style={{ color: "var(--text-muted)" }}>—</span>;
  return (
    <>
      {ids.map((id, i) => (
        <span key={`${id}-${i}`}>
          {i > 0 && ", "}
          <a href={enderecoLead(id)} target="_blank" rel="noopener noreferrer" className="font-mono hover:underline" style={{ color: "var(--destaque)" }}>
            {id}
          </a>
        </span>
      ))}
    </>
  );
}

export function TabelaPrevia({ acoes }: { acoes: Acao[] }) {
  return (
    <div className="overflow-auto max-h-[400px]">
      <table className="tabela-cartao text-left" aria-label="Prévia de ações">
        <thead>
          <tr>
            <th>Ação</th>
            <th>Nome</th>
            <th>CPF</th>
            <th>Curso SIAA</th>
            <th>Polo</th>
            <th>Sit. SIAA</th>
            <th>Sit. Bwipo</th>
            <th>Dt. inscrição</th>
            <th>Fase do funil</th>
            <th>Match</th>
            <th>Lead ID</th>
          </tr>
        </thead>
        <tbody>
          {acoes.length === 0 ? (
            <tr>
              <td colSpan={11} className="text-center py-4" style={{ color: "var(--text-muted)" }}>
                Nenhuma ação
              </td>
            </tr>
          ) : (
            acoes.map((a, i) => {
              const cor = (a.acao && COR_ACAO[a.acao]) || "var(--text-muted)";
              return (
                <tr key={i}>
                  <td>
                    <span className="text-[10px] font-bold px-2 py-0.5 rounded-full" style={{ color: cor, background: fundo(cor) }}>
                      {a.acao}
                    </span>
                  </td>
                  <td>{a.nome || ""}</td>
                  <td className="font-mono">{a.cpf || ""}</td>
                  <td>{a.curso_siaa || ""}</td>
                  <td>{a.polo || ""}</td>
                  <td>{a.situacao_siaa || ""}</td>
                  <td>{a.situacao_bwipo || "—"}</td>
                  <td className="font-mono">{a.data_inscr || "—"}</td>
                  <td>{a.lead_fase || "—"}</td>
                  <td>{a.match_tipo || "—"}</td>
                  <td>
                    <Leads acao={a} />
                  </td>
                </tr>
              );
            })
          )}
        </tbody>
      </table>
    </div>
  );
}
