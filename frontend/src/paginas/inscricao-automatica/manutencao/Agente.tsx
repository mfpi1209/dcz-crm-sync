import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useMe } from "../../../me";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Selo, type Tom } from "../Selo";
import { Alerta } from "../ui/Alerta";
import { ConfirmarAcao as Confirmar } from "../ui/ConfirmarAcao";
import { ha, linkSeguro, quando } from "../ui/formatoNova";
import { PAPEL_ADMIN } from "./dados";

const TIPO_ACHADO: Record<string, string> = {
  api_mudou: "A loja mudou uma resposta da API",
  tela_mudou: "Uma tela mudou e o seletor não encontra mais o campo",
  falhas_em_producao: "Falhas repetidas nas inscrições reais",
  check_quebrou: "Uma verificação não conseguiu rodar",
};
const CHECK: Record<string, string> = { api: "API da loja", telas: "Telas (replay)", producao: "Inscrições reais (24 h)" };

interface Achado {
  tipo: string;
  alvo?: string;
  detalhe?: unknown;
}
interface Verificacao {
  em: string;
  ok: boolean;
  achados?: Achado[];
  checks?: { nome: string; ok?: boolean; erroExecucao?: boolean; achados?: number }[];
  avisos?: string[];
  correcao?: { ok: boolean; pr?: string; branch?: string; motivo?: string; relato?: { causa?: string } };
}
interface AgenteResp {
  ok: boolean;
  agente?: { rodando?: boolean; abrirPr?: boolean; ultima?: Verificacao | null; historico?: Verificacao[] };
}

function detalheAchado(x: Achado): string {
  const d = x.detalhe as Record<string, unknown> | string | null | undefined;
  if (d && typeof d === "object") {
    if (d.ocorrencias24h) return `${d.ocorrencias24h} vezes nas últimas 24 h`;
    if (d.faltando) return `campos que sumiram: ${(d.faltando as string[]).join(", ") || "—"} (HTTP ${d.status})`;
    if (d.sugestoes) return `${(d.sugestoes as unknown[]).length} sugestão(ões) de seletor`;
  }
  if (typeof d === "string") return d;
  return d == null ? "" : JSON.stringify(d);
}

export function Agente() {
  const me = useMe();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
  const cliente = useQueryClient();
  const [confirmar, setConfirmar] = useState<null | "verificar" | "corrigir">(null);
  const [msg, setMsg] = useState<{ tom: "ok" | "erro"; texto: string } | null>(null);

  const q = useQuery({
    queryKey: [RAIZ, "manutencao", "agente"],
    queryFn: () => chamarBruto<AgenteResp>("orq/agente"),
    refetchInterval: 10_000,
  });
  const r = q.data;
  const a = r?.ok ? (r.agente ?? {}) : null;
  const u = a?.ultima;

  async function verificar(corrigir: boolean): Promise<string | void> {
    const x = await chamarBruto(`orq/agente/verificar${corrigir ? "?corrigir=true" : ""}`, { method: "POST" });
    if (!x.ok) return erroDe(x);
    setMsg({
      tom: "ok",
      texto: corrigir ? "Verificando e, se houver mudança nova, preparando a correção. Pode levar alguns minutos." : "Verificando a loja e as telas.",
    });
    void cliente.invalidateQueries({ queryKey: [RAIZ, "manutencao", "agente"] });
  }

  const inativo = r && !r.ok && r.http === 404;

  return (
    <div className="flex flex-col gap-4">
      <div className="flex items-start justify-between gap-3 flex-wrap">
        <p className="text-[13px] m-0 max-w-[80ch]" style={{ color: "var(--text-secondary)" }}>
          {`O agente confere se a loja ou as telas mudaram, sem criar nada na VTEX nem no SIAA. Quando acha uma mudança, prepara a correção num branch separado e só entrega depois que os testes passam. ${
            a?.abrirPr ? "Ele abre um PR em rascunho; o merge é sempre de uma pessoa." : "Abertura de PR está desligada (AGENTE_ABRIR_PR); a correção fica num branch local."
          }`}
        </p>
        {admin && (
          <div className="flex gap-2 flex-wrap">
            <button type="button" className="controle" disabled={!a || !!a.rodando} onClick={() => setConfirmar("verificar")}>
              {a?.rodando ? "Verificando…" : "Verificar agora"}
            </button>
            <button type="button" className="controle controle-primario" disabled={!a || !!a.rodando} onClick={() => setConfirmar("corrigir")}>
              Verificar e corrigir
            </button>
          </div>
        )}
      </div>

      {inativo && <Alerta tom="info">O agente de manutenção não está ativo neste serviço.</Alerta>}
      {r && !r.ok && !inativo && <Alerta tom="erro">{erroDe(r)}</Alerta>}
      {q.error && <Alerta tom="erro">Não consegui consultar o agente ({q.error.message}).</Alerta>}
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}

      {a && !u && <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Nenhuma verificação feita ainda.</p>}
      {a && u && (
        <section className="flex flex-col gap-3" aria-label="Última verificação">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>{`Última verificação, ${ha(u.em)}`}</h3>
            {u.ok ? <Selo tom="ok">Nada mudou</Selo> : <Selo tom="atencao">{`${(u.achados ?? []).length} possível(is) mudança(s)`}</Selo>}
          </div>
          <div className="flex gap-1.5 flex-wrap">
            {(u.checks ?? []).map((c) => {
              const tom: Tom = c.erroExecucao ? "erro" : c.ok ? "ok" : "atencao";
              return <Selo key={c.nome} tom={tom}>{`${CHECK[c.nome] ?? c.nome}: ${c.erroExecucao ? "não rodou" : c.ok ? "ok" : `${c.achados} achado(s)`}`}</Selo>;
            })}
          </div>
          {(u.achados ?? []).length > 0 && (
            <div className="overflow-x-auto">
              <table className="tabela-cartao">
                <thead>
                  <tr>{["O que mudou", "Onde", "Detalhe"].map((c) => <th key={c} scope="col" className="text-left">{c}</th>)}</tr>
                </thead>
                <tbody>
                  {(u.achados ?? []).map((x, i) => (
                    <tr key={i}>
                      <td>{TIPO_ACHADO[x.tipo] ?? x.tipo}</td>
                      <td className="whitespace-nowrap">{x.alvo || "—"}</td>
                      <td style={{ color: "var(--text-muted)" }}>{detalheAchado(x)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {u.avisos && u.avisos.length > 0 && <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>{`Avisos: ${u.avisos.join("; ")}.`}</p>}
          {u.correcao &&
            (u.correcao.ok ? (
              <Alerta tom="ok">
                Correção pronta para revisão{" "}
                {linkSeguro(u.correcao.pr) ? (
                  <a href={linkSeguro(u.correcao.pr) as string} target="_blank" rel="noopener noreferrer" className="underline">no PR</a>
                ) : (
                  `no branch ${u.correcao.branch || "?"}`
                )}
                . {u.correcao.relato?.causa}
              </Alerta>
            ) : (
              <Alerta tom="erro">{`Correção não concluída: ${u.correcao.motivo || "sem detalhe"}`}</Alerta>
            ))}
        </section>
      )}

      {a && (
        <section className="flex flex-col gap-2" aria-label="Histórico do agente">
          <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>Histórico</h3>
          {(a.historico ?? []).length === 0 ? (
            <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Sem histórico.</p>
          ) : (
            <ul className="list-none p-0 m-0">
              {(a.historico ?? []).map((x, i) => (
                <li key={i} className="grid gap-2 py-2 text-[13px]" style={{ gridTemplateColumns: "120px minmax(0, 1fr)", borderBottom: "1px solid var(--border-subtle)", color: "var(--text-primary)", borderLeft: x.ok ? undefined : "3px solid var(--insa-warn)", paddingLeft: x.ok ? undefined : 8 }}>
                  <time className="text-xs" style={{ color: "var(--text-muted)" }}>{quando(x.em)}</time>
                  <div>
                    {x.ok ? "Nada mudou" : `${(x.achados ?? []).length} achado(s): ${(x.achados ?? []).map((y) => y.alvo).join(", ")}`}
                    {x.correcao && <span style={{ color: "var(--text-muted)" }}>{`; correção ${x.correcao.ok ? "pronta" : "não concluída"}`}</span>}
                  </div>
                </li>
              ))}
            </ul>
          )}
        </section>
      )}

      {confirmar && (
        <Confirmar
          titulo={confirmar === "corrigir" ? "Verificar e corrigir?" : "Verificar agora?"}
          acao={confirmar === "corrigir" ? "Verificar e corrigir" : "Verificar"}
          texto={
            confirmar === "corrigir"
              ? "Confere a loja e as telas e, se achar uma mudança nova, prepara a correção com o Claude Code num branch separado. Tem custo por correção e pode levar alguns minutos."
              : "Confere a loja e as telas agora, sem criar nada na VTEX nem no SIAA."
          }
          onCancelar={() => setConfirmar(null)}
          onConfirmar={() => verificar(confirmar === "corrigir")}
        />
      )}
    </div>
  );
}
