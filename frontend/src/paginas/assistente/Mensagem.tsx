import { useState } from "react";
import { AnexosMensagem } from "./Anexos";
import { type Acao, ErroIA, type Fonte, ia, type Mensagem as Msg } from "./cliente";
import { Copiar, Markdown, linkSeguro } from "./Markdown";

const ROTULO_ACAO: Record<Acao["status"], string> = {
  pendente: "Aguardando sua confirmação",
  reconfirmar: "O negócio mudou: confira e confirme de novo",
  executando: "Executando no CRM…",
  executada: "Alteração feita no CRM",
  falhou: "Não foi feita",
  expirada: "Confirmação expirada",
  cancelada: "Cancelada",
};

function valor(v: unknown): string {
  if (v === null || v === undefined || v === "") return "—";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

/** Cartão de confirmação: nada é alterado no CRM sem o clique do usuário. */
export function CartaoAcao({ acao, aoMudar }: { acao: Acao; aoMudar?: (a: Acao) => void }) {
  const [atual, setAtual] = useState<Acao>(acao);
  const [ocupado, setOcupado] = useState(false);
  const [erro, setErro] = useState<string | null>(null);
  const aberta = atual.status === "pendente" || atual.status === "reconfirmar";
  const campos = Array.from(new Set([...Object.keys(atual.depois || {}), ...Object.keys(atual.antes || {})]));
  const link = atual.deal_url ? linkSeguro(atual.deal_url) : null;

  async function decidir(qual: "confirmar" | "cancelar") {
    setOcupado(true);
    setErro(null);
    try {
      const r = await ia<{ acao: Acao }>(`/api/acoes/${atual.id}/${qual}`, { method: "POST" });
      setAtual(r.acao);
      aoMudar?.(r.acao);
    } catch (e) {
      const ei = e as ErroIA;
      setErro(ei.message);
      const nova = (ei.corpo as { acao?: Acao } | undefined)?.acao;
      if (nova) setAtual(nova);
    } finally {
      setOcupado(false);
    }
  }

  const cor =
    atual.status === "executada" ? "var(--positivo)" : atual.status === "falhou" ? "var(--negativo)" : "var(--aviso)";
  return (
    <div className="cartao p-4 my-2 border-l-4" style={{ borderLeftColor: cor }} role="group" aria-label="Alteração proposta no CRM">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p className="text-sm font-semibold">
          <span className="material-symbols-outlined text-[18px] align-[-4px] mr-1" aria-hidden>edit_note</span>
          Alteração proposta{atual.negocio ? ` · negócio ${atual.negocio}` : ""}
        </p>
        <span className="text-xs font-semibold" style={{ color: cor }}>{ROTULO_ACAO[atual.status]}</span>
      </div>
      {link && (
        <a href={link} target="_blank" rel="noopener noreferrer" className="md-link text-xs">
          Abrir o negócio no CRM
        </a>
      )}
      <p className="text-xs mt-2" style={{ color: "var(--text-muted)" }}>Ação: {atual.ferramenta}</p>
      {campos.length > 0 && (
        <div className="overflow-x-auto mt-2">
          <table className="tabela-cartao">
            <thead>
              <tr>
                <th className="text-left">Campo</th>
                <th className="text-left">Hoje</th>
                <th className="text-left">Depois</th>
              </tr>
            </thead>
            <tbody>
              {campos.map((c) => (
                <tr key={c}>
                  <td className="font-mono text-xs">{c}</td>
                  <td>{valor(atual.antes?.[c])}</td>
                  <td className="font-semibold">{valor(atual.depois?.[c])}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="text-xs mt-2" style={{ color: "var(--text-secondary)" }}>{atual.consequencias}</p>
      {atual.erro && <p className="text-xs mt-2" style={{ color: "var(--negativo)" }}>{atual.erro}</p>}
      {erro && <p role="alert" className="text-xs mt-2" style={{ color: "var(--negativo)" }}>{erro}</p>}
      {aberta && (
        <div className="flex flex-wrap gap-2 mt-3">
          <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => decidir("confirmar")}>
            {ocupado ? "Enviando…" : "Confirmar alteração"}
          </button>
          <button type="button" className="controle" disabled={ocupado} onClick={() => decidir("cancelar")}>
            Cancelar
          </button>
          <span className="text-xs self-center" style={{ color: "var(--text-muted)" }}>
            Vale até {new Date(atual.expira_em).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" })}
          </span>
        </div>
      )}
    </div>
  );
}

function Fontes({ fontes }: { fontes: Fonte[] }) {
  if (!fontes?.length) return null;
  return (
    <div className="mt-2 flex flex-wrap gap-1.5" aria-label="Fontes consultadas">
      {fontes.map((f, i) => {
        const link = f.link ? linkSeguro(f.link) : null;
        const icone = f.tipo === "documento" ? "description" : f.tipo === "crm" ? "handshake" : "query_stats";
        const texto = f.tipo === "documento" ? `${f.titulo}${f.versao ? ` (v${f.versao})` : ""}` : f.titulo;
        const conteudo = (
          <>
            <span className="material-symbols-outlined text-[14px]" aria-hidden>{icone}</span>
            {texto}
          </>
        );
        return link ? (
          <a key={i} href={link} className="fonte-chip" target={/^https?:/.test(link) ? "_blank" : undefined} rel="noopener noreferrer">
            {conteudo}
          </a>
        ) : (
          <span key={i} className="fonte-chip">{conteudo}</span>
        );
      })}
    </div>
  );
}

export interface MensagemTela extends Msg {
  /** Estado operacional durante o streaming ("Consultando CRM"...). */
  andamento?: string;
}

export function Mensagem({
  m,
  aoTentarDeNovo,
  aoAvaliar,
}: {
  m: MensagemTela;
  aoTentarDeNovo?: (m: MensagemTela) => void;
  aoAvaliar?: (m: MensagemTela, nota: 1 | -1) => void;
}) {
  if (m.papel === "user") {
    return (
      <div className="flex justify-end">
        <div className="balao-usuario flex flex-col gap-2">
          {m.anexos && m.anexos.length > 0 && <AnexosMensagem anexos={m.anexos} />}
          {m.conteudo && <p className="whitespace-pre-wrap break-words text-sm">{m.conteudo}</p>}
        </div>
      </div>
    );
  }
  const gerando = m.status === "gerando" || m.status === "fila";
  return (
    <div className="flex gap-3" aria-busy={gerando}>
      <span className="avatar-ia" aria-hidden>
        <span className="material-symbols-outlined text-[18px]">smart_toy</span>
      </span>
      <div className="min-w-0 flex-1">
        {m.oculta ? (
          <p className="text-sm italic" style={{ color: "var(--text-muted)" }}>
            Conteúdo oculto: a resposta usou dados que você não pode mais ver.
          </p>
        ) : (
          m.conteudo && <Markdown texto={m.conteudo} />
        )}
        {gerando && (
          <p className="flex items-center gap-2 text-xs mt-1" style={{ color: "var(--text-muted)" }} role="status">
            <span className="pontinhos" aria-hidden><i /><i /><i /></span>
            {m.andamento || "Pensando"}
          </p>
        )}
        {m.anexos && m.anexos.length > 0 && (
          <div className="mt-2">
            <AnexosMensagem anexos={m.anexos} />
          </div>
        )}
        {m.acoes?.map((a) => <CartaoAcao key={a.id} acao={a} />)}
        <Fontes fontes={m.fontes} />
        {m.sem_fundamento && m.status === "ok" && (
          <p className="text-xs mt-2" style={{ color: "var(--aviso)" }}>
            Não encontrei informação suficiente nas fontes. A pergunta foi registrada para a equipe completar o conhecimento.
          </p>
        )}
        {(m.status === "erro" || m.status === "cancelada") && (
          <div className="erro-ia mt-2" role="alert">
            <span className="material-symbols-outlined text-[18px]" aria-hidden>{m.status === "erro" ? "error" : "block"}</span>
            <span className="flex-1">{m.erro || (m.status === "cancelada" ? "Geração cancelada." : "Algo deu errado.")}</span>
            {aoTentarDeNovo && (
              <button type="button" className="controle !h-8" onClick={() => aoTentarDeNovo(m)}>
                <span className="material-symbols-outlined text-[16px]" aria-hidden>refresh</span>
                Tentar de novo
              </button>
            )}
          </div>
        )}
        {m.status === "ok" && !m.oculta && m.conteudo && (
          <div className="flex items-center gap-1 mt-1.5">
            <Copiar texto={m.conteudo} rotulo="Copiar resposta" />
            {aoAvaliar && (
              <>
                <button
                  type="button"
                  className="botao-icone !w-8 !h-8"
                  aria-label="Resposta útil"
                  aria-pressed={m.avaliacao === 1}
                  onClick={() => aoAvaliar(m, 1)}
                >
                  <span className={`material-symbols-outlined text-[18px] ${m.avaliacao === 1 ? "icone-cheio" : ""}`}>thumb_up</span>
                </button>
                <button
                  type="button"
                  className="botao-icone !w-8 !h-8"
                  aria-label="Resposta não útil"
                  aria-pressed={m.avaliacao === -1}
                  onClick={() => aoAvaliar(m, -1)}
                >
                  <span className={`material-symbols-outlined text-[18px] ${m.avaliacao === -1 ? "icone-cheio" : ""}`}>thumb_down</span>
                </button>
              </>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
