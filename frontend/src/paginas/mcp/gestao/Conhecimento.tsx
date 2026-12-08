import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { mcp } from "../cliente";
import { AvisoErro, Campo, Carregando, dataHora, ENTRADA, Secao, Tabela, useConfirmacao, Vazio } from "../comum";

/**
 * Aba Base de conhecimento: o MCP usa a base do Assistente IA (sem cópia). Aqui ficam só as restrições
 * próprias do MCP (categorias e documentos que NÃO saem por ele) e um teste de busca com o seu usuário.
 * Restringir vale na hora; tirar a restrição pede a confirmação reforçada.
 */
interface RespostaKb {
  regras: { id: number; tipo: "categoria" | "documento"; valor: string; created_at: string | null }[];
  disponivel: boolean;
}

interface ResultadoTeste {
  resultados: { doc_id: number; titulo: string; categoria: string | null; versao: number; atualizado_em: string; trecho: string; referencia?: string | null }[];
  aviso?: string;
}

const CHAVE = ["mcp-admin", "conhecimento"];

export function Conhecimento() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useQuery({ queryKey: CHAVE, queryFn: () => mcp<RespostaKb>("/conhecimento") });
  const [tipo, setTipo] = useState<"categoria" | "documento">("categoria");
  const [valor, setValor] = useState("");
  const [pergunta, setPergunta] = useState("");
  const atualizar = () => void qc.invalidateQueries({ queryKey: CHAVE });
  const teste = useMutation({
    mutationFn: () => mcp<ResultadoTeste>("/conhecimento/testar", { method: "POST", corpo: { pergunta: pergunta.trim() } }),
  });

  function restringir() {
    const v = valor.trim();
    void c.rodar({
      titulo: "Restringir",
      texto: "",
      acao: "Restringir",
      executar: () => mcp("/conhecimento", { method: "POST", corpo: { tipo, valor: v } }),
      sucesso: "Restrição salva: não sai mais pelo MCP.",
      depois: () => {
        setValor("");
        atualizar();
      },
    });
  }

  function apagar(r: RespostaKb["regras"][number]) {
    c.pedir({
      titulo: "Liberar para o MCP",
      texto: `${r.tipo === "categoria" ? "Categoria" : "Documento"} “${r.valor}” volta a poder sair pelo MCP, para quem já tem acesso a ele no Assistente IA.`,
      acao: "Tirar restrição",
      exige: "frase",
      executar: (confirmacao) => mcp(`/conhecimento/${r.id}?confirmacao=${encodeURIComponent(confirmacao ?? "")}`, { method: "DELETE" }),
      sucesso: "Restrição removida.",
      depois: atualizar,
    });
  }

  const valido = tipo === "documento" ? /^\d+$/.test(valor.trim()) : valor.trim().length > 0;

  return (
    <div className="flex flex-col gap-4 max-w-5xl">
      {c.dialogo}
      {c.mensagens}
      {q.data && !q.data.disponivel && (
        <div className="cartao p-4 text-sm" role="status" style={{ color: "var(--aviso)" }}>
          A base de conhecimento não está configurada para o MCP (MCP_AI_SERVICE_URL e MCP_KB_SECRET no serviço). As ferramentas de conhecimento respondem
          “indisponível”.
        </div>
      )}
      <Secao titulo="Fora do MCP" icone="block">
        <p className="text-xs px-5 pb-3" style={{ color: "var(--text-muted)" }}>
          A visibilidade de cada documento (perfil, equipe, publicado, validade) continua sendo a do Assistente IA. Aqui você só tira do MCP.
        </p>
        {q.isPending && <div className="px-5"><Carregando /></div>}
        {q.isError && <div className="px-5 pb-4"><AvisoErro erro={q.error} /></div>}
        {q.data && !q.data.regras.length && <Vazio texto="Nenhuma restrição: tudo o que a pessoa vê no Assistente IA pode sair pelo MCP." />}
        {q.data && q.data.regras.length > 0 && (
          <Tabela rotulo="Restrições da base de conhecimento">
            <thead>
              <tr>
                <th className="text-left">Tipo</th>
                <th className="text-left">Valor</th>
                <th className="text-left">Desde</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {q.data.regras.map((r) => (
                <tr key={r.id}>
                  <td>{r.tipo === "categoria" ? "Categoria" : "Documento"}</td>
                  <td className="break-all">{r.tipo === "documento" ? `#${r.valor}` : r.valor}</td>
                  <td className="whitespace-nowrap">{dataHora(r.created_at)}</td>
                  <td className="text-right">
                    <button type="button" className="controle" aria-label={`Tirar restrição ${r.valor}`} onClick={() => apagar(r)}>
                      Tirar restrição
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
        <div className="px-5 py-4 flex flex-wrap items-end gap-3 border-t" style={{ borderColor: "var(--border-subtle)" }}>
          <Campo rotulo="Tipo">
            <select className="controle font-normal" value={tipo} onChange={(e) => setTipo(e.target.value as "categoria" | "documento")}>
              <option value="categoria">Categoria</option>
              <option value="documento">Documento (número)</option>
            </select>
          </Campo>
          <Campo rotulo={tipo === "categoria" ? "Nome da categoria" : "Número do documento"}>
            <input className="controle font-normal w-64" value={valor} maxLength={200} onChange={(e) => setValor(e.target.value)} />
          </Campo>
          <button type="button" className="controle controle-primario" disabled={!valido || c.ocupado} onClick={restringir}>
            Tirar do MCP
          </button>
        </div>
      </Secao>
      <Secao titulo="Testar a busca" icone="manage_search">
        <div className="px-5 pb-5 flex flex-col gap-3">
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            Busca como o MCP buscaria para o seu usuário, já sem o que está restrito acima.
          </p>
          <form
            className="flex flex-wrap items-end gap-2"
            onSubmit={(e) => {
              e.preventDefault();
              if (pergunta.trim().length >= 2) teste.mutate();
            }}
          >
            <Campo rotulo="Pergunta" className="flex-1 min-w-[240px]">
              <input className={ENTRADA} value={pergunta} maxLength={300} onChange={(e) => setPergunta(e.target.value)} />
            </Campo>
            <button type="submit" className="controle" disabled={pergunta.trim().length < 2 || teste.isPending}>
              {teste.isPending ? "Buscando…" : "Testar"}
            </button>
          </form>
          {teste.isError && <AvisoErro erro={teste.error} />}
          {teste.data?.aviso && <p className="text-sm" style={{ color: "var(--aviso)" }}>{teste.data.aviso}</p>}
          {teste.data && !teste.data.resultados.length && !teste.data.aviso && <Vazio texto="Nada encontrado." />}
          {teste.data && teste.data.resultados.length > 0 && (
            <ol className="flex flex-col gap-2" aria-label="Resultados do teste">
              {teste.data.resultados.map((r, i) => (
                <li key={`${r.doc_id}-${i}`} className="cartao p-3">
                  <p className="text-sm font-semibold">
                    {r.titulo} <span className="text-[11px] font-normal" style={{ color: "var(--text-muted)" }}>#{r.doc_id} · v{r.versao}{r.categoria ? ` · ${r.categoria}` : ""}</span>
                  </p>
                  <p className="text-xs mt-1 whitespace-pre-wrap" style={{ color: "var(--text-secondary)" }}>{r.trecho}</p>
                </li>
              ))}
            </ol>
          )}
        </div>
      </Secao>
    </div>
  );
}
