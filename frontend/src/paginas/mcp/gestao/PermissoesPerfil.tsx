import { useMutation, useQueryClient } from "@tanstack/react-query";
import { mcp } from "../cliente";
import {
  amplia,
  AvisoErro,
  Carregando,
  CHAVE_PERMISSOES,
  CHAVE_USUARIOS,
  ordemNivel,
  type RespostaPermissoes,
  ROTULO_ACAO,
  ROTULO_NIVEL,
  ROTULO_PERFIL,
  Secao,
  Tabela,
  useConfirmacao,
  usePermissoesMcp,
  Vazio,
} from "../comum";

/**
 * Aba Permissões por perfil: matriz recurso × perfil × (leitura, escrita). Cada célula mostra o nível
 * gravado ou o padrão do código; o teto do perfil vale sempre (o serviço corta).
 * Embaixo, "Importar do Assistente IA" (sugestão primeiro; gravar pede a confirmação reforçada).
 */

const ROTULO_TIPO: Record<string, string> = { pessoal: "dado pessoal", catalogo: "catálogo", sistema: "sistema (só admin)" };

export function PermissoesPerfil() {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const q = usePermissoesMcp();

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  const p = q.data;

  function mudar(perfil: string, recurso: string, acao: string, valor: string) {
    const celula = p.matriz[`${perfil}|${recurso}|${acao}`];
    const nivel = valor || null;
    const atual = celula?.gravado ?? celula?.padrao ?? null;
    c.enviar(
      {
        titulo: "Ampliar permissão de perfil",
        texto: `${ROTULO_PERFIL[perfil] ?? perfil} · ${p.recursos[recurso]?.rotulo ?? recurso} · ${ROTULO_ACAO[acao] ?? acao}: de “${ROTULO_NIVEL[atual ?? ""] ?? "—"}” para “${ROTULO_NIVEL[nivel ?? ""] ?? "padrão"}”. Vale na hora para todas as conexões desse perfil.`,
        acao: "Salvar",
        executar: (confirmacao) => mcp("/permissoes/perfil", { method: "PUT", corpo: { perfil, recurso, acao, nivel, confirmacao } }),
        sucesso: "Permissão salva.",
        depois: () => void qc.invalidateQueries({ queryKey: CHAVE_PERMISSOES }),
      },
      // Voltar ao padrão também amplia quando o padrão passa do gravado (o serviço não exige a frase
      // nesse caso; a tela pede mesmo assim).
      amplia(nivel ?? celula?.padrao ?? null, atual),
    );
  }

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {c.dialogo}
      {c.mensagens}
      <Secao titulo="Matriz por perfil" icone="table_chart">
        <Tabela rotulo="Matriz de permissões por perfil">
          <thead>
            <tr>
              <th className="text-left" rowSpan={2}>
                Recurso
              </th>
              {p.perfis.map((perfil) => (
                <th key={perfil} className="text-left" colSpan={p.acoes.length}>
                  {ROTULO_PERFIL[perfil] ?? perfil}
                  <span className="text-[11px] font-normal ml-1" style={{ color: "var(--text-muted)" }}>
                    teto {ROTULO_NIVEL[p.teto[perfil]] ?? p.teto[perfil]}
                  </span>
                </th>
              ))}
            </tr>
            <tr>
              {p.perfis.flatMap((perfil) =>
                p.acoes.map((acao) => (
                  <th key={`${perfil}-${acao}`} className="text-left text-[11px]">
                    {ROTULO_ACAO[acao] ?? acao}
                  </th>
                )),
              )}
            </tr>
          </thead>
          <tbody>
            {Object.entries(p.recursos).map(([rec, info]) => (
              <tr key={rec}>
                <td className="min-w-[200px]">
                  <div className="font-medium">{info.rotulo}</div>
                  <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{ROTULO_TIPO[info.tipo] ?? info.tipo}</div>
                </td>
                {p.perfis.flatMap((perfil) =>
                  p.acoes.map((acao) => {
                    const celula = p.matriz[`${perfil}|${rec}|${acao}`] ?? { gravado: null, padrao: null };
                    const efetivo = celula.gravado ?? celula.padrao ?? "bloqueado";
                    const cortado =
                      (info.tipo === "sistema" && perfil !== "admin" && efetivo !== "bloqueado") ||
                      (info.tipo === "pessoal" && ordemNivel(efetivo) > ordemNivel(p.teto[perfil]));
                    return (
                      <td key={`${perfil}-${acao}`} className="whitespace-nowrap">
                        <select
                          className="controle font-normal"
                          aria-label={`${info.rotulo} — ${ROTULO_PERFIL[perfil] ?? perfil} — ${ROTULO_ACAO[acao] ?? acao}`}
                          value={celula.gravado ?? ""}
                          disabled={c.ocupado}
                          onChange={(e) => mudar(perfil, rec, acao, e.target.value)}
                        >
                          <option value="">Padrão ({ROTULO_NIVEL[celula.padrao ?? ""] ?? "—"})</option>
                          {p.niveis.map((n) => (
                            <option key={n} value={n}>
                              {ROTULO_NIVEL[n] ?? n}
                            </option>
                          ))}
                        </select>
                        {cortado && (
                          <div className="text-[11px]" style={{ color: "var(--aviso)" }}>
                            {info.tipo === "sistema" ? "só admin: vale Bloqueado" : `limitado a ${ROTULO_NIVEL[p.teto[perfil]]}`}
                          </div>
                        )}
                      </td>
                    );
                  }),
                )}
              </tr>
            ))}
          </tbody>
        </Tabela>
        <p className="text-xs px-5 py-3" style={{ color: "var(--text-muted)" }}>
          Teto em dado pessoal: {Object.entries(p.teto).map(([perfil, n]) => `${ROTULO_PERFIL[perfil] ?? perfil} até “${ROTULO_NIVEL[n] ?? n}”`).join(" · ")}.
          Escrita nunca passa da leitura. “Equipe” sem equipe cadastrada vira “Próprio”. Ampliar pede a confirmação reforçada.
        </p>
      </Secao>
      <Importar p={p} />
    </div>
  );
}

interface Sugestao {
  perfil: { perfil: string; recurso: string; acao: string; nivel: string }[];
  usuario: { user_id: number; recurso: string; acao: string; nivel: string }[];
  equipes: { user_id: number; equipe: string }[];
}

function Importar({ p }: { p: RespostaPermissoes }) {
  const qc = useQueryClient();
  const c = useConfirmacao();
  const ver = useMutation({
    mutationFn: () => mcp<{ sugestao: Sugestao; aplicado: boolean }>("/importar-assistente", { method: "POST", corpo: { aplicar: false } }),
  });
  const s = ver.data?.sugestao;
  const rot = (r: string) => p.recursos[r]?.rotulo ?? r;

  function aplicar() {
    c.pedir({
      titulo: "Aplicar a sugestão do Assistente IA",
      texto: `Grava ${s?.perfil.length ?? 0} nível(is) por perfil, ${s?.usuario.length ?? 0} individual(is) e ${s?.equipes.length ?? 0} equipe(s) de coordenador. Só leitura: a escrita continua bloqueada, e ninguém é liberado por isto.`,
      acao: "Aplicar sugestão",
      exige: "frase",
      executar: (confirmacao) => mcp("/importar-assistente", { method: "POST", corpo: { aplicar: true, confirmacao } }),
      sucesso: "Sugestão aplicada.",
      depois: () => {
        void qc.invalidateQueries({ queryKey: CHAVE_PERMISSOES });
        void qc.invalidateQueries({ queryKey: CHAVE_USUARIOS });
        ver.reset();
      },
    });
  }

  return (
    <Secao
      titulo="Importar do Assistente IA"
      icone="move_down"
      acoes={
        <button type="button" className="controle" disabled={ver.isPending} onClick={() => ver.mutate()}>
          {ver.isPending ? "Lendo…" : "Ver sugestão"}
        </button>
      }
    >
      <div className="px-5 pb-5 flex flex-col gap-3">
        {c.dialogo}
        {c.mensagens}
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Lê (só leitura) as permissões do Assistente IA e mostra como ficariam aqui. Nada é gravado até você aplicar.
        </p>
        {ver.isError && <AvisoErro erro={ver.error} />}
        {s && (
          <>
            {!s.perfil.length && !s.usuario.length && !s.equipes.length && <Vazio texto="O Assistente IA não tem permissões para importar." />}
            {s.perfil.length > 0 && (
              <Tabela rotulo="Sugestão por perfil">
                <thead>
                  <tr>
                    <th className="text-left">Perfil</th>
                    <th className="text-left">Recurso</th>
                    <th className="text-left">Ação</th>
                    <th className="text-left">Nível</th>
                  </tr>
                </thead>
                <tbody>
                  {s.perfil.map((x) => (
                    <tr key={`${x.perfil}-${x.recurso}-${x.acao}`}>
                      <td>{ROTULO_PERFIL[x.perfil] ?? x.perfil}</td>
                      <td>{rot(x.recurso)}</td>
                      <td>{ROTULO_ACAO[x.acao] ?? x.acao}</td>
                      <td>{ROTULO_NIVEL[x.nivel] ?? x.nivel}</td>
                    </tr>
                  ))}
                </tbody>
              </Tabela>
            )}
            {s.usuario.length > 0 && (
              <Tabela rotulo="Sugestão individual">
                <thead>
                  <tr>
                    <th className="text-left">Usuário</th>
                    <th className="text-left">Recurso</th>
                    <th className="text-left">Nível</th>
                  </tr>
                </thead>
                <tbody>
                  {s.usuario.map((x) => (
                    <tr key={`${x.user_id}-${x.recurso}`}>
                      <td>#{x.user_id}</td>
                      <td>{rot(x.recurso)}</td>
                      <td>{ROTULO_NIVEL[x.nivel] ?? x.nivel}</td>
                    </tr>
                  ))}
                </tbody>
              </Tabela>
            )}
            {s.equipes.length > 0 && (
              <p className="text-sm">
                Equipes de coordenador: {s.equipes.map((e) => `#${e.user_id} → ${e.equipe}`).join(" · ")}
              </p>
            )}
            {(s.perfil.length > 0 || s.usuario.length > 0 || s.equipes.length > 0) && (
              <button type="button" className="controle controle-primario self-start" onClick={aplicar}>
                Aplicar sugestão…
              </button>
            )}
          </>
        )}
      </div>
    </Secao>
  );
}
