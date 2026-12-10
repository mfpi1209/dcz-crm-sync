import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { mcp } from "../cliente";
import {
  AvisoErro,
  Caixa,
  Campo,
  Carregando,
  CHAVE_CLIENTES,
  dataHora,
  num,
  type RespostaClientes,
  Secao,
  Selo,
  Tabela,
  useClientesMcp,
  useConfirmacao,
  usePermissoesMcp,
  Vazio,
} from "../comum";

/**
 * Aba Conexões externas: os aplicativos (clientes OAuth) que se registraram, com bloquear/desbloquear e
 * a plataforma, e as regras por plataforma ou cliente (o que cada um pode ler ou escrever).
 * Sem regra = permitido; a regra mais específica vence (cliente > plataforma; recurso > "*").
 */
type Cliente = RespostaClientes["clientes"][number];

export function Clientes() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = useClientesMcp();
  const atualizar = () => void qc.invalidateQueries({ queryKey: CHAVE_CLIENTES });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const d = q.data;

  function mudarStatus(x: Cliente, status: "ativo" | "bloqueado") {
    const pedido = {
      titulo: status === "ativo" ? `Desbloquear ${x.nome || x.client_id}` : `Bloquear ${x.nome || x.client_id}`,
      texto:
        status === "ativo"
          ? "O aplicativo volta a poder pedir login e acessar o painel (com as permissões de cada pessoa)."
          : "Todas as conexões deste aplicativo caem na hora e ele não consegue mais pedir login.",
      acao: status === "ativo" ? "Desbloquear" : "Bloquear",
      perigo: status === "bloqueado",
      executar: (confirmacao?: string) =>
        mcp<{ conexoes_revogadas: number }>(`/clientes/${encodeURIComponent(x.client_id)}`, { method: "PATCH", corpo: { status, confirmacao } }),
      sucesso: (r: unknown) =>
        status === "ativo" ? "Cliente desbloqueado." : `Cliente bloqueado. ${num((r as { conexoes_revogadas?: number }).conexoes_revogadas)} conexão(ões) revogada(s).`,
      depois: atualizar,
    };
    if (status === "ativo") c.pedir({ ...pedido, exige: "frase" });
    else c.pedir(pedido);
  }

  function mudarPlataforma(x: Cliente, plataforma: string) {
    // O serviço pede a frase em qualquer PATCH com status "ativo" (mesmo só trocando a plataforma).
    c.enviar(
      {
        titulo: `Plataforma de ${x.nome || x.client_id}`,
        texto: `Passa a valer as regras de “${d.plataformas[plataforma] ?? plataforma}”.`,
        acao: "Salvar",
        executar: (confirmacao) => mcp(`/clientes/${encodeURIComponent(x.client_id)}`, { method: "PATCH", corpo: { status: x.status, plataforma, confirmacao } }),
        sucesso: "Plataforma salva.",
        depois: atualizar,
      },
      x.status === "ativo",
    );
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <Secao titulo="Aplicativos conectados" icone="hub">
        {!d.clientes.length ? (
          <Vazio texto="Nenhum aplicativo se registrou ainda." />
        ) : (
          <Tabela rotulo="Clientes externos" alturaMax="60vh">
            <thead>
              <tr>
                <th className="text-left">Aplicativo</th>
                <th className="text-left">Registro</th>
                <th className="text-left">Plataforma</th>
                <th className="text-left">Situação</th>
                <th className="text-left">Criado</th>
                <th className="text-left">Último uso</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {d.clientes.map((x) => (
                <tr key={x.client_id}>
                  <td className="min-w-[200px]">
                    <div className="font-medium">{x.nome || "Sem nome"}</div>
                    <div className="text-[11px] break-all" style={{ color: "var(--text-muted)" }}>{x.client_id}</div>
                    {x.redirect_uris?.length > 0 && (
                      <div className="text-[11px] break-all" style={{ color: "var(--text-muted)" }}>
                        volta para: {x.redirect_uris.join(", ")}
                      </div>
                    )}
                  </td>
                  <td>{x.tipo === "dcr" ? "Registro dinâmico" : x.tipo === "cimd" ? "Documento de metadados" : "Manual"}</td>
                  <td>
                    <select
                      className="controle font-normal"
                      aria-label={`Plataforma de ${x.nome || x.client_id}`}
                      value={x.plataforma}
                      disabled={c.ocupado}
                      onChange={(e) => mudarPlataforma(x, e.target.value)}
                    >
                      {Object.entries(d.plataformas).map(([k, v]) => (
                        <option key={k} value={k}>
                          {v}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>{x.status === "ativo" ? <Selo cor="positivo">Ativo</Selo> : <Selo cor="negativo">Bloqueado</Selo>}</td>
                  <td className="whitespace-nowrap">{dataHora(x.created_at)}</td>
                  <td className="whitespace-nowrap">{dataHora(x.last_used_at)}</td>
                  <td className="text-right">
                    {x.status === "ativo" ? (
                      <button type="button" className="controle" aria-label={`Bloquear ${x.nome || x.client_id}`} onClick={() => mudarStatus(x, "bloqueado")}>
                        Bloquear
                      </button>
                    ) : (
                      <button type="button" className="controle" aria-label={`Desbloquear ${x.nome || x.client_id}`} onClick={() => mudarStatus(x, "ativo")}>
                        Desbloquear
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
      </Secao>
      <Regras d={d} />
    </div>
  );
}

function rotuloAlvo(alvo: string, d: RespostaClientes): string {
  const [tipo, ...resto] = alvo.split(":");
  const valor = resto.join(":");
  if (tipo === "plataforma") return `Plataforma: ${d.plataformas[valor] ?? valor}`;
  if (tipo === "cliente") {
    const cli = d.clientes.find((x) => x.client_id === valor);
    return `Aplicativo: ${cli?.nome || valor}`;
  }
  return alvo;
}

function Regras({ d }: { d: RespostaClientes }) {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const perm = usePermissoesMcp();
  const recursos = perm.data?.recursos ?? {};
  const [tipo, setTipo] = useState<"plataforma" | "cliente">("plataforma");
  const [valor, setValor] = useState("");
  const [recurso, setRecurso] = useState("*");
  const [leitura, setLeitura] = useState(true);
  const [escrita, setEscrita] = useState(false);
  const atualizar = () => void qc.invalidateQueries({ queryKey: CHAVE_CLIENTES });

  function salvar() {
    if (!valor) return;
    const alvo = `${tipo}:${valor}`;
    c.enviar(
      {
        titulo: "Permitir escrita a um cliente externo",
        texto: `${rotuloAlvo(alvo, d)} · ${recurso === "*" ? "todos os recursos" : (recursos[recurso]?.rotulo ?? recurso)}: leitura ${leitura ? "sim" : "não"}, escrita sim.`,
        acao: "Salvar regra",
        executar: (confirmacao) => mcp("/clientes-regras", { method: "PUT", corpo: { alvo, recurso, leitura, escrita, confirmacao } }),
        sucesso: "Regra salva.",
        depois: atualizar,
      },
      escrita,
    );
  }

  function apagar(r: RespostaClientes["regras"][number]) {
    // Apagar uma regra que bloqueava amplia o acesso: o serviço exige a confirmação reforçada.
    c.enviar(
      {
        titulo: "Apagar regra",
        texto: `${rotuloAlvo(r.alvo, d)} · ${r.recurso === "*" ? "todos os recursos" : (recursos[r.recurso]?.rotulo ?? r.recurso)}. Sem regra, vale a mais geral (ou permitido).`,
        acao: "Apagar",
        perigo: true,
        executar: (confirmacao) =>
          mcp(`/clientes-regras/${r.id}?confirmacao=${encodeURIComponent(confirmacao ?? "")}`, { method: "DELETE" }),
        sucesso: "Regra apagada.",
        depois: atualizar,
      },
      true,
    );
  }

  return (
    <Secao titulo="Regras por plataforma ou aplicativo" icone="rule">
      <div className="px-5 pb-3 flex flex-col gap-3">
        {c.dialogo}
        {c.mensagens}
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Sem regra, o cliente segue só as permissões da pessoa. A mais específica vence: aplicativo antes de plataforma, recurso antes de “todos”.
          Cliente desconhecido (“Outro cliente”) só lê, por padrão.
        </p>
      </div>
      {!d.regras.length ? (
        <Vazio texto="Nenhuma regra." />
      ) : (
        <Tabela rotulo="Regras dos clientes externos">
          <thead>
            <tr>
              <th className="text-left">Alvo</th>
              <th className="text-left">Recurso</th>
              <th className="text-left">Leitura</th>
              <th className="text-left">Escrita</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {d.regras.map((r) => (
              <tr key={r.id}>
                <td className="break-all">{rotuloAlvo(r.alvo, d)}</td>
                <td>{r.recurso === "*" ? "Todos" : (recursos[r.recurso]?.rotulo ?? r.recurso)}</td>
                <td>{r.leitura ? <Selo cor="positivo">Sim</Selo> : <Selo cor="negativo">Não</Selo>}</td>
                <td>{r.escrita ? <Selo cor="aviso">Sim</Selo> : <Selo>Não</Selo>}</td>
                <td className="text-right">
                  <button type="button" className="controle" aria-label={`Apagar regra ${r.id}`} onClick={() => apagar(r)}>
                    Apagar
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
      <div className="px-5 py-4 flex flex-wrap items-end gap-3 border-t" style={{ borderColor: "var(--border-subtle)" }}>
        <Campo rotulo="Alvo">
          <select
            className="controle font-normal"
            value={tipo}
            onChange={(e) => {
              setTipo(e.target.value as "plataforma" | "cliente");
              setValor("");
            }}
          >
            <option value="plataforma">Plataforma</option>
            <option value="cliente">Aplicativo</option>
          </select>
        </Campo>
        <Campo rotulo={tipo === "plataforma" ? "Plataforma" : "Aplicativo"}>
          <select className="controle font-normal max-w-xs" value={valor} onChange={(e) => setValor(e.target.value)}>
            <option value="">Escolha…</option>
            {tipo === "plataforma"
              ? Object.entries(d.plataformas).map(([k, v]) => (
                  <option key={k} value={k}>
                    {v}
                  </option>
                ))
              : d.clientes.map((x) => (
                  <option key={x.client_id} value={x.client_id}>
                    {x.nome || x.client_id}
                  </option>
                ))}
          </select>
        </Campo>
        <Campo rotulo="Recurso">
          <select className="controle font-normal" value={recurso} onChange={(e) => setRecurso(e.target.value)}>
            <option value="*">Todos</option>
            {Object.entries(recursos).map(([k, v]) => (
              <option key={k} value={k}>
                {v.rotulo}
              </option>
            ))}
          </select>
        </Campo>
        <Caixa marcado={leitura} onChange={setLeitura}>
          Leitura
        </Caixa>
        <Caixa marcado={escrita} onChange={setEscrita}>
          Escrita
        </Caixa>
        <button type="button" className="controle controle-primario" disabled={!valor || c.ocupado} onClick={salvar}>
          Salvar regra
        </button>
      </div>
    </Secao>
  );
}
