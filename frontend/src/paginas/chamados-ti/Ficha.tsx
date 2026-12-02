import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useState } from "react";
import type { Aviso } from "../../fixadas";
import { Briefing, formatarData } from "../MeusChamadosTi";
import {
  type Chamado,
  COR_STATUS,
  type Detalhe,
  type ItemChecklist,
  JSON_HEADERS,
  STATUS_ORDEM,
  type Resposta,
  chamar,
  prazoBadge,
  textoErro,
} from "./base";

/** Janela do chamado (ctiOpen / ctiSaveStatus / ctiAssumir / ctiLiberar / ctiExcluir / ctiCopiar da antiga). */

export function SeloStatus({ status }: { status: string }) {
  const cor = COR_STATUS[status] ?? "var(--text-secondary)";
  return (
    <span className="selo" style={{ color: cor, background: `color-mix(in srgb, ${cor} 14%, transparent)` }}>
      {status}
    </span>
  );
}

function Campo({ rotulo, children }: { rotulo: string; children: ReactNode }) {
  return (
    <label className="flex flex-col gap-1">
      <span className="rotulo">{rotulo}</span>
      {children}
    </label>
  );
}

interface FichaProps {
  dados: Detalhe;
  avisar: (a: Aviso) => void;
  onFechar: () => void;
  recarregarDetalhe: () => Promise<unknown>;
  recarregarLista: () => Promise<unknown>;
  /** Erro de uma ação que fecha a janela (o chamado foi puxado por outra pessoa, por exemplo). */
  erroNaTela: (texto: string) => void;
  /** Vivem na janela (não na ficha): reler o chamado refaz a ficha, e o erro e o "enviando" não podem sumir. */
  estado: EstadoJanela;
}

interface EstadoJanela {
  ocupado: boolean;
  setOcupado: (v: boolean) => void;
  erro: string | null;
  setErro: (v: string | null) => void;
}

function Ficha({ dados, avisar, onFechar, recarregarDetalhe, recarregarLista, erroNaTela, estado }: FichaProps) {
  const t = dados.ticket as Chamado;
  const podeGerir = !!dados.can_manage;
  const depto = t.departamento || "TI";
  const marketing = depto === "Marketing";
  const [escolhido, setEscolhido] = useState(t.status);
  const [link, setLink] = useState(t.link_demanda || "");
  const [obs, setObs] = useState(t.observacoes || "");
  const [checks, setChecks] = useState<ItemChecklist[]>(() =>
    (Array.isArray(t.checklist) ? t.checklist : []).map((c) => ({ id: c.id, texto: c.texto, feito: !!c.feito })),
  );
  const [novo, setNovo] = useState("");
  const { ocupado, setOcupado, erro, setErro } = estado;

  const feitos = checks.filter((c) => c.feito).length;
  const pct = checks.length ? Math.round((feitos * 100) / checks.length) : 0;
  const prazo = prazoBadge(t);

  async function salvar() {
    if (ocupado || !podeGerir) return;
    setOcupado(true);
    setErro(null);
    try {
      await chamar<Resposta>(
        `/api/solicitacoes_ti/chamados/${t.id}/quadro`,
        {
          method: "PATCH",
          headers: JSON_HEADERS,
          body: JSON.stringify({ link_demanda: link.trim(), observacoes: obs.trim(), checklist: checks }),
        },
        "Falha ao salvar o quadro.",
      );
    } catch (e) {
      setErro(textoErro(e, "Falha ao salvar o quadro."));
      setOcupado(false);
      return;
    }
    try {
      if (escolhido && escolhido !== t.status) {
        try {
          await chamar<Resposta>(
            `/api/solicitacoes_ti/chamados/${t.id}/status`,
            { method: "PATCH", headers: JSON_HEADERS, body: JSON.stringify({ status: escolhido, nota: "" }) },
            "Quadro salvo, mas o status não mudou.",
          );
        } catch (e) {
          setErro(textoErro(e, "Quadro salvo, mas o status não mudou."));
          await recarregarDetalhe();
          await recarregarLista();
          return;
        }
      }
      avisar({ tipo: "sucesso", texto: "Alterações salvas." });
      await recarregarDetalhe();
      await recarregarLista();
    } finally {
      setOcupado(false);
    }
  }

  async function acao(caminho: "assumir" | "liberar", padrao: string) {
    if (ocupado) return;
    setOcupado(true);
    setErro(null);
    try {
      const r = await chamar<Resposta>(`/api/solicitacoes_ti/chamados/${t.id}/${caminho}`, { method: "POST" }, "Não foi possível concluir.");
      avisar({ tipo: "sucesso", texto: r.message || padrao });
      await recarregarDetalhe();
      await recarregarLista();
    } catch (e) {
      // Outra pessoa pode ter puxado primeiro (409): fecha e relê a fila, como a antiga.
      erroNaTela(textoErro(e, "Não foi possível concluir."));
      onFechar();
      await recarregarLista();
    } finally {
      setOcupado(false);
    }
  }

  async function excluir() {
    if (ocupado) return;
    if (!window.confirm("Excluir este chamado? Essa ação não volta.")) return;
    setOcupado(true);
    setErro(null);
    try {
      const r = await chamar<Resposta>(`/api/solicitacoes_ti/chamados/${t.id}`, { method: "DELETE" }, "Não foi possível excluir.");
      avisar({ tipo: "sucesso", texto: r.message || "Chamado excluído." });
      onFechar();
      await recarregarLista();
    } catch (e) {
      setErro(textoErro(e, "Não foi possível excluir."));
    } finally {
      setOcupado(false);
    }
  }

  async function copiar() {
    const linhas = [
      t.protocolo,
      t.titulo,
      t.status,
      t.link_demanda ? "Link: " + t.link_demanda : "",
      t.observacoes ? "Obs: " + t.observacoes : "",
      checks.map((c) => (c.feito ? "[x] " : "[ ] ") + c.texto).join("\n"),
    ]
      .filter(Boolean)
      .join("\n");
    try {
      await navigator.clipboard.writeText(linhas);
      avisar({ tipo: "sucesso", texto: "Copiado." });
    } catch {
      setErro("Não foi possível copiar.");
    }
  }

  function adicionar() {
    const texto = novo.trim();
    if (!texto) return;
    setChecks((c) => [...c, { id: Math.random().toString(36).slice(2, 10), texto, feito: false }]);
    setNovo("");
  }

  return (
    <>
      <div className="flex items-start justify-between gap-3 px-5 py-4" style={{ borderBottom: "1px solid var(--border)" }}>
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="font-mono text-xs font-bold" style={{ color: "var(--primary)" }}>
              {t.protocolo || ""}
            </span>
            <SeloStatus status={escolhido} />
            <span className="selo" data-tom="neutral">
              {t.categoria || depto}
            </span>
            {t.bandeira && (
              <span className="selo" data-tom="neutral">
                {t.bandeira}
              </span>
            )}
            {prazo && (
              <span className="selo" data-tom={prazo.tom}>
                {prazo.texto}
              </span>
            )}
          </div>
          <h2 className="text-lg mt-2 break-words">{t.titulo || ""}</h2>
          <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
            Criado em {formatarData(t.created_at)} · Solicitante: {t.solicitante || "—"}
          </p>
        </div>
        <button type="button" className="botao-icone" aria-label="Fechar" onClick={onFechar}>
          <span className="material-symbols-outlined" aria-hidden>
            close
          </span>
        </button>
      </div>

      <div className="px-5 py-4 flex flex-col gap-4 text-sm max-h-[60vh] overflow-y-auto">
        {erro && (
          <p role="alert" className="caixa-aviso" data-tom="bad">
            {erro}
          </p>
        )}
        {podeGerir && (
          <Campo rotulo="Status">
            <select className="controle w-full" aria-label="Status" value={escolhido} onChange={(e) => setEscolhido(e.target.value)}>
              {STATUS_ORDEM.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </Campo>
        )}
        <Campo rotulo="Link da demanda / arquivos">
          <input
            type="url"
            className="controle w-full"
            maxLength={500}
            disabled={!podeGerir}
            placeholder="https://drive.google.com/… ou Figma, Canva"
            aria-label="Link da demanda"
            value={link}
            onChange={(e) => setLink(e.target.value)}
          />
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>
            Link de arquivos, pastas do Drive, Figma ou material de entrega.
          </span>
        </Campo>
        <Campo rotulo="Observação / alinhamento interno">
          <textarea
            className="controle w-full"
            style={{ height: "auto", padding: "0.5rem 0.875rem", whiteSpace: "pre-wrap" }}
            rows={3}
            maxLength={300}
            disabled={!podeGerir}
            placeholder="Notas de alinhamento para a equipe"
            aria-label="Observação"
            value={obs}
            onChange={(e) => setObs(e.target.value)}
          />
        </Campo>
        <div>
          <p className="rotulo">{marketing ? "Informações obrigatórias" : "Descrição"}</p>
          <p className="whitespace-pre-line break-words">{t.descricao || ""}</p>
        </div>

        <section className="flex flex-col gap-2" aria-label="Checklist de entregas">
          <div className="flex items-center justify-between gap-2">
            <span className="rotulo">Checklist de entregas</span>
            <span className="text-xs" style={{ color: "var(--text-muted)" }}>
              {feitos} de {checks.length} concluídos
            </span>
          </div>
          <div className="h-1.5 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
            <div className="h-full" style={{ width: `${pct}%`, background: "var(--positivo)" }} />
          </div>
          <ul className="flex flex-col gap-1">
            {checks.map((c, i) => (
              <li key={c.id ?? i} className="flex items-center justify-between gap-2">
                <label className="flex items-center gap-2 min-w-0">
                  <input
                    type="checkbox"
                    disabled={!podeGerir}
                    checked={c.feito}
                    onChange={(e) => setChecks((l) => l.map((x, j) => (j === i ? { ...x, feito: e.target.checked } : x)))}
                  />
                  <span className="break-words" style={c.feito ? { textDecoration: "line-through", color: "var(--text-muted)" } : undefined}>
                    {c.texto}
                  </span>
                </label>
                {podeGerir && (
                  <button type="button" className="botao-icone" aria-label={`Remover ${c.texto}`} onClick={() => setChecks((l) => l.filter((_, j) => j !== i))}>
                    ×
                  </button>
                )}
              </li>
            ))}
            {!checks.length && (
              <li className="text-xs" style={{ color: "var(--text-muted)" }}>
                Nenhuma entrega neste checklist.
              </li>
            )}
          </ul>
          {podeGerir && (
            <div className="flex gap-2">
              <input
                className="controle flex-1"
                maxLength={180}
                placeholder="Adicionar nova etapa ou entrega…"
                aria-label="Nova etapa"
                value={novo}
                onChange={(e) => setNovo(e.target.value)}
              />
              <button type="button" className="controle" onClick={adicionar}>
                Adicionar
              </button>
            </div>
          )}
        </section>

        {marketing && <Briefing brief={t.briefing} categoria={t.categoria} />}

        <div>
          <p className="rotulo mb-2">Histórico</p>
          {!dados.eventos?.length ? (
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              Sem histórico ainda.
            </p>
          ) : (
            <ol className="flex flex-col gap-2 border-l pl-4" style={{ borderColor: "var(--border)" }}>
              {dados.eventos.map((ev, i) => (
                <li key={ev.id ?? i}>
                  <p className="text-xs font-semibold">
                    {ev.status_novo || ""}
                    <span className="font-normal" style={{ color: "var(--text-muted)" }}>
                      {" "}
                      · {ev.autor_nome || ""}
                    </span>
                  </p>
                  <p className="text-[11px] font-mono" style={{ color: "var(--text-muted)" }}>
                    {formatarData(ev.created_at)}
                  </p>
                  {ev.nota && (
                    <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>
                      {ev.nota}
                    </p>
                  )}
                </li>
              ))}
            </ol>
          )}
        </div>
      </div>

      <div className="px-5 py-3 flex flex-col gap-3" style={{ borderTop: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            {t.responsavel_nome ? (
              <>
                Responsável: <strong>{t.responsavel_nome}</strong>
                {dados.sou_responsavel ? " (você)" : ""}
              </>
            ) : (
              "Sem responsável — puxe o chamado para assumir."
            )}
          </p>
          <div className="flex gap-2">
            {dados.can_assumir && (
              <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => void acao("assumir", "Chamado atribuído a você.")}>
                Puxar chamado
              </button>
            )}
            {dados.can_liberar && (
              <button type="button" className="controle" disabled={ocupado} onClick={() => void acao("liberar", "Chamado devolvido à fila.")}>
                {dados.sou_responsavel ? "Devolver à fila" : "Liberar (admin)"}
              </button>
            )}
          </div>
        </div>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex gap-2">
            <button type="button" className="controle" onClick={() => void copiar()}>
              Copiar
            </button>
            {dados.is_admin && (
              <button type="button" className="controle controle-perigo" disabled={ocupado} onClick={() => void excluir()}>
                Excluir
              </button>
            )}
          </div>
          <div className="flex gap-2">
            <button type="button" className="controle" onClick={onFechar}>
              Cancelar
            </button>
            {podeGerir && (
              <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => void salvar()}>
                Salvar alterações
              </button>
            )}
          </div>
        </div>
      </div>
    </>
  );
}

export function JanelaChamado({
  id,
  onFechar,
  avisar,
  recarregarLista,
  erroNaTela,
}: {
  id: number;
  onFechar: () => void;
  avisar: (a: Aviso) => void;
  recarregarLista: () => Promise<unknown>;
  erroNaTela: (texto: string) => void;
}) {
  const q = useQuery({
    queryKey: ["chamados-ti", "detalhe", id],
    queryFn: () => chamar<Detalhe>(`/api/solicitacoes_ti/chamados/${id}`, { cache: "no-store" }, "Não foi possível abrir o chamado."),
    gcTime: 0,
  });
  useEffect(() => {
    const f = (e: KeyboardEvent) => {
      if (e.key === "Escape") onFechar();
    };
    document.addEventListener("keydown", f);
    return () => document.removeEventListener("keydown", f);
  }, [onFechar]);

  const [ocupado, setOcupado] = useState(false);
  const [erro, setErro] = useState<string | null>(null);
  const dados = q.data;
  return (
    <div
      className="fixed inset-0 z-[80] flex items-start justify-center p-4 overflow-y-auto fundo-gaveta"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onFechar();
      }}
    >
      <div role="dialog" aria-modal="true" aria-label="Chamado" className="cartao w-full max-w-2xl my-8 flex flex-col overflow-hidden" style={{ background: "var(--bg-card)" }}>
        {dados?.ticket ? (
          // Depois de salvar, a janela relê o chamado e recomeça do que o servidor tem (como a antiga).
          <Ficha
            key={q.dataUpdatedAt}
            dados={dados}
            avisar={avisar}
            onFechar={onFechar}
            recarregarDetalhe={() => q.refetch()}
            recarregarLista={recarregarLista}
            erroNaTela={erroNaTela}
            estado={{ ocupado, setOcupado, erro, setErro }}
          />
        ) : (
          <div className="p-5 flex flex-col gap-3 text-sm">
            {q.isPending && <p style={{ color: "var(--text-muted)" }}>Carregando...</p>}
            {q.isError && (
              <p role="alert" className="caixa-aviso" data-tom="bad">
                {textoErro(q.error, "Não foi possível abrir o chamado.")}
              </p>
            )}
            {dados && !dados.ticket && (
              <p role="alert" className="caixa-aviso" data-tom="bad">
                {dados.message || "Não foi possível abrir o chamado."}
              </p>
            )}
            <div>
              <button type="button" className="controle" onClick={onFechar}>
                Fechar
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
