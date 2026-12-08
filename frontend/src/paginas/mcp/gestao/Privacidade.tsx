import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { mcp } from "../cliente";
import { AvisoErro, Campo, Carregando, dataHora, Secao, Selo, Tabela, useClientesMcp, useConfirmacao, usePermissoesMcp, Vazio } from "../comum";

/**
 * Aba Privacidade e mascaramento: como cada categoria de dado pessoal sai pelo MCP (completo, mascarado,
 * bloqueado), em geral ou por recurso, plataforma ou aplicativo. O teto (documento e bancário no máximo
 * mascarados) e a regra fixa (segredos nunca saem) não mudam por aqui. Afrouxar pede a confirmação reforçada.
 */
interface RespostaPrivacidade {
  regras: { id: number; alvo: string; categoria: string; modo: string; updated_at?: string | null }[];
  categorias: Record<string, string>;
  padrao: Record<string, string>;
  teto: Record<string, string>;
  modos: string[];
  fixo: string;
}

const ROTULO_MODO: Record<string, string> = { completo: "Completo", mascarado: "Mascarado", bloqueado: "Bloqueado" };
const COR_MODO: Record<string, "positivo" | "aviso" | "negativo"> = { completo: "aviso", mascarado: "positivo", bloqueado: "negativo" };
const CHAVE = ["mcp-admin", "privacidade"];

export function Privacidade() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useQuery({ queryKey: CHAVE, queryFn: () => mcp<RespostaPrivacidade>("/privacidade") });
  const atualizar = () => void qc.invalidateQueries({ queryKey: CHAVE });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const d = q.data;
  const globais = new Map(d.regras.filter((r) => r.alvo === "global").map((r) => [r.categoria, r.modo]));

  function gravar(alvo: string, categoria: string, modo: string) {
    c.enviar(
      {
        titulo: "Expor mais dados pelo MCP",
        texto: `${alvo === "global" ? "Todos os clientes" : alvo} · ${d.categorias[categoria] ?? categoria}: “${ROTULO_MODO[modo] ?? modo}”. Vale na hora, para todas as chamadas desse alvo.`,
        acao: "Salvar",
        executar: (confirmacao) => mcp("/privacidade", { method: "PUT", corpo: { alvo, categoria, modo, confirmacao } }),
        sucesso: "Regra de privacidade salva.",
        depois: atualizar,
      },
      modo !== "bloqueado",
    );
  }

  function apagar(r: RespostaPrivacidade["regras"][number]) {
    c.pedir({
      titulo: "Apagar regra de privacidade",
      texto: `${r.alvo} · ${d.categorias[r.categoria] ?? r.categoria} (${ROTULO_MODO[r.modo] ?? r.modo}). Sem ela, vale a regra mais geral ou o padrão do código.`,
      acao: "Apagar regra",
      exige: "frase",
      perigo: true,
      executar: (confirmacao) => mcp(`/privacidade/${r.id}?confirmacao=${encodeURIComponent(confirmacao ?? "")}`, { method: "DELETE" }),
      sucesso: "Regra apagada.",
      depois: atualizar,
    });
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <div className="cartao p-4 text-sm flex items-start gap-2" role="note">
        <span className="material-symbols-outlined text-[18px]" aria-hidden style={{ color: "var(--primary)" }}>lock</span>
        <span>{d.fixo} Mascarar não é, sozinho, conformidade com a LGPD: base legal, finalidade e retenção continuam sendo decisões da organização.</span>
      </div>
      <Secao titulo="Regra geral (todos os clientes)" icone="visibility_off">
        <Tabela rotulo="Privacidade por categoria">
          <thead>
            <tr>
              <th className="text-left">Categoria</th>
              <th className="text-left">Padrão</th>
              <th className="text-left">Vale para todos</th>
              <th className="text-left">Teto</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(d.categorias).map(([cat, rotulo]) => {
              const atual = globais.get(cat) ?? d.padrao[cat];
              return (
                <tr key={cat}>
                  <td>{rotulo}</td>
                  <td>{ROTULO_MODO[d.padrao[cat]] ?? d.padrao[cat]}</td>
                  <td>
                    <select
                      className="controle font-normal"
                      aria-label={`${rotulo} para todos`}
                      value={atual}
                      disabled={c.ocupado}
                      onChange={(e) => gravar("global", cat, e.target.value)}
                    >
                      {d.modos.map((m) => (
                        <option key={m} value={m} disabled={m === "completo" && !!d.teto[cat]}>
                          {ROTULO_MODO[m] ?? m}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td className="text-xs">{d.teto[cat] ? `no máximo ${ROTULO_MODO[d.teto[cat]]?.toLowerCase() ?? d.teto[cat]}` : "—"}</td>
                </tr>
              );
            })}
          </tbody>
        </Tabela>
        <p className="text-xs px-5 py-3" style={{ color: "var(--text-muted)" }}>
          Telefone e e-mail completos só saem nas ferramentas que precisam do contato; nas demais, mascarados, mesmo com “Completo”.
        </p>
      </Secao>
      <RegrasEspecificas d={d} onGravar={gravar} onApagar={apagar} ocupado={c.ocupado} />
    </div>
  );
}

function RegrasEspecificas({
  d,
  onGravar,
  onApagar,
  ocupado,
}: {
  d: RespostaPrivacidade;
  onGravar: (alvo: string, categoria: string, modo: string) => void;
  onApagar: (r: RespostaPrivacidade["regras"][number]) => void;
  ocupado: boolean;
}) {
  const perm = usePermissoesMcp();
  const clientes = useClientesMcp();
  const [tipo, setTipo] = useState<"recurso" | "plataforma" | "cliente">("recurso");
  const [valor, setValor] = useState("");
  const [categoria, setCategoria] = useState(Object.keys(d.categorias)[0] ?? "");
  const [modo, setModo] = useState("mascarado");
  const opcoes: [string, string][] =
    tipo === "recurso"
      ? Object.entries(perm.data?.recursos ?? {}).map(([k, v]) => [k, v.rotulo])
      : tipo === "plataforma"
        ? Object.entries(clientes.data?.plataformas ?? {})
        : (clientes.data?.clientes ?? []).map((x) => [x.client_id, x.nome || x.client_id]);

  return (
    <Secao titulo="Regras gravadas" icone="rule">
      {!d.regras.length ? (
        <Vazio texto="Nenhuma regra gravada: vale o padrão do código." />
      ) : (
        <Tabela rotulo="Regras de privacidade gravadas">
          <thead>
            <tr>
              <th className="text-left">Alvo</th>
              <th className="text-left">Categoria</th>
              <th className="text-left">Modo</th>
              <th className="text-left">Atualizada</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {d.regras.map((r) => (
              <tr key={r.id}>
                <td className="break-all">{r.alvo === "global" ? "Todos os clientes" : r.alvo}</td>
                <td>{d.categorias[r.categoria] ?? r.categoria}</td>
                <td>
                  <Selo cor={COR_MODO[r.modo] ?? "neutro"}>{ROTULO_MODO[r.modo] ?? r.modo}</Selo>
                </td>
                <td className="whitespace-nowrap">{dataHora(r.updated_at)}</td>
                <td className="text-right">
                  <button type="button" className="controle" aria-label={`Apagar regra de privacidade ${r.id}`} onClick={() => onApagar(r)}>
                    Apagar
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
      <div className="px-5 py-4 flex flex-wrap items-end gap-3 border-t" style={{ borderColor: "var(--border-subtle)" }}>
        <Campo rotulo="Vale para">
          <select
            className="controle font-normal"
            value={tipo}
            onChange={(e) => {
              setTipo(e.target.value as typeof tipo);
              setValor("");
            }}
          >
            <option value="recurso">Um recurso</option>
            <option value="plataforma">Uma plataforma</option>
            <option value="cliente">Um aplicativo</option>
          </select>
        </Campo>
        <Campo rotulo="Qual">
          <select className="controle font-normal max-w-xs" value={valor} onChange={(e) => setValor(e.target.value)}>
            <option value="">Escolha…</option>
            {opcoes.map(([k, v]) => (
              <option key={k} value={k}>
                {v}
              </option>
            ))}
          </select>
        </Campo>
        <Campo rotulo="Categoria">
          <select className="controle font-normal" value={categoria} onChange={(e) => setCategoria(e.target.value)}>
            {Object.entries(d.categorias).map(([k, v]) => (
              <option key={k} value={k}>
                {v}
              </option>
            ))}
          </select>
        </Campo>
        <Campo rotulo="Modo">
          <select className="controle font-normal" value={modo} onChange={(e) => setModo(e.target.value)}>
            {d.modos.map((m) => (
              <option key={m} value={m} disabled={m === "completo" && !!d.teto[categoria]}>
                {ROTULO_MODO[m] ?? m}
              </option>
            ))}
          </select>
        </Campo>
        <button
          type="button"
          className="controle controle-primario"
          disabled={!valor || !categoria || ocupado || (modo === "completo" && !!d.teto[categoria])}
          onClick={() => onGravar(`${tipo}:${valor}`, categoria, modo)}
        >
          Salvar regra
        </button>
      </div>
    </Secao>
  );
}
