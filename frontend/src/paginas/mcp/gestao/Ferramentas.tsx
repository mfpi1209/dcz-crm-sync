import { useQueryClient } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { mcp } from "../cliente";
import {
  AvisoErro,
  Campo,
  Carregando,
  CHAVE_FERRAMENTAS,
  type Ferramenta,
  JsonDetalhe,
  ROTULO_ACAO,
  ROTULO_NIVEL,
  Secao,
  Selo,
  SeloRisco,
  Tabela,
  useConfirmacao,
  useFerramentasMcp,
  Vazio,
} from "../comum";

/**
 * Aba Catálogo de ferramentas: o que o MCP oferece, com risco, recurso, ação e fonte.
 * Toda ferramenta de escrita nasce desligada; ligar uma de escrita pede a confirmação reforçada.
 */
export function Ferramentas() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useFerramentasMcp();
  const [filtro, setFiltro] = useState("");
  const [acao, setAcao] = useState("");

  const lista = useMemo(() => {
    const f = filtro.trim().toLowerCase();
    return (q.data?.ferramentas ?? []).filter(
      (x) => (!acao || x.acao === acao) && (!f || `${x.nome} ${x.titulo} ${x.recurso ?? ""} ${x.fonte ?? ""}`.toLowerCase().includes(f)),
    );
  }, [q.data, filtro, acao]);

  function ajustar(f: Ferramenta, enabled: boolean, exigir: boolean) {
    const precisa = enabled && !f.ligada && f.acao === "escrita";
    c.enviar(
      {
        titulo: `Ligar “${f.titulo}”`,
        texto: (
          <>
            <span>
              Ferramenta de escrita ({f.nome}): passa a poder mudar dados no painel para quem tem o nível exigido no recurso
              {f.recurso ? ` “${f.recurso}”` : ""}. Conforme o risco, cada uso ainda pede confirmação no painel.
            </span>
          </>
        ),
        acao: "Ligar",
        executar: (confirmacao) =>
          mcp(`/ferramentas/${encodeURIComponent(f.nome)}`, { method: "PUT", corpo: { enabled, exigir_confirmacao: exigir, confirmacao } }),
        sucesso: enabled ? (f.ligada ? "Ferramenta salva." : "Ferramenta ligada.") : "Ferramenta desligada.",
        depois: () => void qc.invalidateQueries({ queryKey: CHAVE_FERRAMENTAS }),
      },
      precisa,
    );
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <Secao titulo="Catálogo de ferramentas" icone="construction">
        <div className="px-5 pb-3 flex flex-wrap items-end gap-3">
          <Campo rotulo="Buscar">
            <input className="controle font-normal w-56" value={filtro} onChange={(e) => setFiltro(e.target.value)} placeholder="nome, recurso ou fonte" />
          </Campo>
          <Campo rotulo="Ação">
            <select className="controle font-normal" value={acao} onChange={(e) => setAcao(e.target.value)}>
              <option value="">Todas</option>
              <option value="leitura">Leitura</option>
              <option value="escrita">Escrita</option>
            </select>
          </Campo>
          <p className="text-xs ml-auto max-w-md" style={{ color: "var(--text-muted)" }}>
            Escrita nasce desligada. Ferramenta que fala com cliente final não existe no catálogo.
          </p>
        </div>
        {q.isPending && <div className="px-5"><Carregando /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !lista.length && <Vazio texto="Nenhuma ferramenta encontrada." />}
        {lista.length > 0 && (
          <Tabela rotulo="Ferramentas do MCP" alturaMax="70vh">
            <thead>
              <tr>
                <th className="text-left">Ferramenta</th>
                <th className="text-left">Recurso</th>
                <th className="text-left">Ação</th>
                <th className="text-left">Risco</th>
                <th className="text-left">Fonte</th>
                <th className="text-left">Ligada</th>
                <th className="text-left">Confirmação extra</th>
              </tr>
            </thead>
            <tbody>
              {lista.map((f) => (
                <tr key={f.nome}>
                  <td className="min-w-[240px]">
                    <div className="font-medium">{f.titulo}</div>
                    <div className="text-[11px] break-all" style={{ color: "var(--text-muted)" }}>{f.nome}</div>
                    <div className="text-xs mt-0.5" style={{ color: "var(--text-secondary)" }}>{f.descricao}</div>
                    <div className="flex flex-wrap gap-1 mt-1">
                      {f.so_admin && <Selo cor="destaque">só admin</Selo>}
                      {f.precisa_contato && <Selo cor="aviso">contato do aluno</Selo>}
                      {f.nivel_minimo && f.nivel_minimo !== "proprio" && <Selo>mínimo {ROTULO_NIVEL[f.nivel_minimo] ?? f.nivel_minimo}</Selo>}
                    </div>
                    {Object.keys(f.parametros ?? {}).length > 0 && <JsonDetalhe valor={f.parametros} rotulo="parâmetros" />}
                  </td>
                  <td>{f.recurso ?? "—"}</td>
                  <td>{ROTULO_ACAO[f.acao] ?? f.acao}</td>
                  <td>
                    <SeloRisco risco={f.risco} />
                  </td>
                  <td className="text-xs">
                    {f.fonte || "—"}
                    <div style={{ color: "var(--text-muted)" }}>{f.origem}</div>
                  </td>
                  <td>
                    <label className="inline-flex items-center gap-1 text-sm cursor-pointer">
                      <input
                        type="checkbox"
                        aria-label={`Ligada: ${f.nome}`}
                        checked={f.ligada}
                        disabled={c.ocupado}
                        onChange={(e) => ajustar(f, e.target.checked, f.exigir_confirmacao)}
                      />
                      {f.ligada !== f.padrao_ligada && <span className="text-[11px]" style={{ color: "var(--text-muted)" }}>alterada</span>}
                    </label>
                  </td>
                  <td>
                    {f.confirmacao ? (
                      <span className="text-xs" title="O risco já exige confirmação; não dá para tirar.">
                        sempre
                      </span>
                    ) : (
                      <input
                        type="checkbox"
                        aria-label={`Exigir confirmação: ${f.nome}`}
                        checked={f.exigir_confirmacao}
                        disabled={c.ocupado}
                        onChange={(e) => ajustar(f, f.ligada, e.target.checked)}
                      />
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
    </div>
  );
}
