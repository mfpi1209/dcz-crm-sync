import { useEffect, useRef, useState } from "react";
import { api, apiResposta } from "../../api";
import { Janela } from "../configuracoes/Janela";
import {
  type EntradaLog,
  type Regra,
  type Snapshots,
  type Turno,
  URL_LOG,
  URL_REGRAS,
  URL_SNAPSHOT,
  enviarJson,
  formatarData,
  segmentosDaJanela,
  textoDoErro,
} from "./base";

/**
 * Janela "Regras automáticas de troca de turno" (modal `dist-modal-regras` da antiga).
 * Ao abrir: `GET /rules`, `GET /snapshot` e `GET /apply-log?limit=20`, juntas. Uma gravação relê só a lista dela
 * (regras) ou a dela (snapshots). Tudo por clique; fechar nunca grava. Estas regras só valem no servidor:
 * nada aqui aplica turno no CRM (o job do servidor faz isso nos horários).
 */

const ROTULO: Record<Turno, string> = { dia: "DIA", noite: "NOITE" };
const VAZIO: Snapshots = { dia: null, noite: null };

/** Régua de 24 h com a janela do turno alvo; o marcador "Agora" usa o relógio do navegador, como na antiga. */
function Regua({ inicio, fim, alvo }: { inicio: string; fim: string; alvo: Turno }) {
  const oposto: Turno = alvo === "noite" ? "dia" : "noite";
  const agora = new Date();
  const pctAgora = ((agora.getHours() * 60 + agora.getMinutes()) / (24 * 60)) * 100;
  return (
    <div className="dcom-regua">
      <div className="dcom-regua-barra">
        {segmentosDaJanela(inicio, fim).map((s, i) => (
          <div
            key={i}
            className="dcom-regua-trecho"
            data-turno={s.tipo === "alvo" ? alvo : oposto}
            title={ROTULO[s.tipo === "alvo" ? alvo : oposto]}
            style={{ left: `${(s.de / 1440) * 100}%`, width: `${((s.ate - s.de) / 1440) * 100}%` }}
          />
        ))}
        <div className="dcom-regua-agora" title="Agora" style={{ left: `${pctAgora}%` }} />
      </div>
      <div className="dcom-regua-legenda">
        <span>
          <i data-turno={alvo} /> {ROTULO[alvo]}
        </span>
        <span>
          <i data-turno={oposto} /> {ROTULO[oposto]}
        </span>
      </div>
      <div className="dcom-regua-marcas">
        {[0, 6, 12, 18, 24].map((h) => (
          <span key={h} style={{ left: `${(h / 24) * 100}%` }}>
            {h < 10 ? `0${h}` : h}h
          </span>
        ))}
      </div>
    </div>
  );
}

function CartaoRegra({ r, aoAtualizar, aoRemover, removendo }: { r: Regra; aoAtualizar: (id: number, patch: Record<string, unknown>) => void; aoRemover: (id: number) => void; removendo: boolean }) {
  const hi = (r.hora_inicio || "").slice(0, 5) || "00:00";
  const hf = (r.hora_fim || "").slice(0, 5) || "00:00";
  const alvo: Turno = r.turno_alvo === "dia" ? "dia" : "noite";
  const oposto: Turno = alvo === "noite" ? "dia" : "noite";
  return (
    <div className="dcom-regra" data-testid={`regra-${r.id}`}>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2 text-sm">
          <span className="dcom-selo" data-turno={alvo}>
            {ROTULO[alvo]}
          </span>
          <label className="flex items-center gap-2">
            ativo das
            <input
              key={`i-${hi}`}
              type="time"
              className="controle"
              aria-label={`Início da regra ${r.id}`}
              defaultValue={hi}
              onChange={(e) => aoAtualizar(r.id, { hora_inicio: e.target.value })}
            />
          </label>
          <label className="flex items-center gap-2">
            até
            <input
              key={`f-${hf}`}
              type="time"
              className="controle"
              aria-label={`Fim da regra ${r.id}`}
              defaultValue={hf}
              onChange={(e) => aoAtualizar(r.id, { hora_fim: e.target.value })}
            />
          </label>
        </div>
        <div className="flex items-center gap-3">
          <label className="flex items-center gap-2 text-sm">
            <input
              key={`e-${r.enabled ? 1 : 0}`}
              type="checkbox"
              defaultChecked={!!r.enabled}
              aria-label={`Regra ${r.id} ativa`}
              onChange={(e) => aoAtualizar(r.id, { enabled: e.target.checked })}
            />
            <span>{r.enabled ? "Ativa" : "Pausada"}</span>
          </label>
          <button type="button" className="botao-icone" title="Remover regra" aria-label={`Remover regra ${r.id}`} disabled={removendo} onClick={() => aoRemover(r.id)}>
            <span className="material-symbols-outlined" aria-hidden>close</span>
          </button>
        </div>
      </div>
      <label className="text-sm flex items-center gap-2">
        Turno da janela:
        <select
          key={`t-${alvo}`}
          className="controle"
          aria-label={`Turno da regra ${r.id}`}
          defaultValue={alvo}
          onChange={(e) => aoAtualizar(r.id, { turno_alvo: e.target.value })}
        >
          <option value="noite">Noite</option>
          <option value="dia">Dia</option>
        </select>
      </label>
      <Regua inicio={hi} fim={hf} alvo={alvo} />
      <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
        Das <strong>{hi}</strong> às <strong>{hf}</strong>: aplica <strong>Modo {ROTULO[alvo]}</strong> ({ROTULO[oposto]} inativo, {ROTULO[alvo]} conforme snapshot).
        <br />
        Às <strong>{hf}</strong>: volta pro <strong>Modo {ROTULO[oposto]}</strong> ({ROTULO[alvo]} inativo, {ROTULO[oposto]} conforme snapshot).
      </p>
      <p
        className="text-xs"
        style={{ color: "var(--text-muted)" }}
        title={r.last_run_at ? `Última execução: ${formatarData(r.last_run_at)} (${r.last_run_result || ""})` : "Nunca executada"}
      >
        {r.last_run_at ? `⏱ ${formatarData(r.last_run_at)} (${r.last_run_result || ""})` : "⏱ Ainda não rodou"}
      </p>
    </div>
  );
}

export function Regras({ aoFechar, aoSucesso }: { aoFechar: () => void; aoSucesso: (texto: string) => void }) {
  const [regras, setRegras] = useState<Regra[]>([]);
  const [snaps, setSnaps] = useState<Snapshots>(VAZIO);
  const [log, setLog] = useState<EntradaLog[] | null>(null);
  const [erroRegras, setErroRegras] = useState<string | null>(null);
  const [erroSnaps, setErroSnaps] = useState<string | null>(null);
  const [erroLog, setErroLog] = useState<string | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [info, setInfo] = useState<string | null>(null);
  const [nova, setNova] = useState(false);
  const [turnoNovo, setTurnoNovo] = useState<Turno>("noite");
  const [inicioNovo, setInicioNovo] = useState("17:00");
  const [fimNovo, setFimNovo] = useState("22:00");
  const [criando, setCriando] = useState(false);
  const criandoRef = useRef(false);
  const [removendo, setRemovendo] = useState<number | null>(null);
  const removendoRef = useRef(false);

  async function carregarRegras() {
    try {
      const d = await api<{ rules?: Regra[] }>(URL_REGRAS);
      setRegras(Array.isArray(d.rules) ? d.rules : []);
      setErroRegras(null);
    } catch (e) {
      setRegras([]);
      setErroRegras(textoDoErro(e));
    }
  }
  async function carregarSnapshots() {
    try {
      const d = await api<{ snapshots?: Snapshots }>(URL_SNAPSHOT);
      setSnaps(d.snapshots || VAZIO);
      setErroSnaps(null);
    } catch (e) {
      setSnaps(VAZIO);
      setErroSnaps(textoDoErro(e));
    }
  }
  async function carregarLog() {
    try {
      const d = await api<{ log?: EntradaLog[] }>(URL_LOG);
      setLog(Array.isArray(d.log) ? d.log : []);
      setErroLog(null);
    } catch (e) {
      setErroLog(textoDoErro(e));
    }
  }

  useEffect(() => {
    void Promise.all([carregarRegras(), carregarSnapshots(), carregarLog()]);
  }, []);

  function escolherTurnoNovo(t: Turno) {
    setTurnoNovo(t);
    setInicioNovo(t === "noite" ? "17:00" : "07:00");
    setFimNovo(t === "noite" ? "22:00" : "17:00");
  }

  async function criar() {
    if (criandoRef.current) return;
    const hi = inicioNovo.trim();
    const hf = fimNovo.trim();
    if (!hi || !hf) return;
    criandoRef.current = true;
    setCriando(true);
    setErro(null);
    setInfo(null);
    try {
      // Mesmo corpo da antiga: horários aparados, turno em minúsculas e a regra já nasce ativa.
      await enviarJson(URL_REGRAS, "POST", { hora_inicio: hi, hora_fim: hf, turno_alvo: turnoNovo, enabled: true });
      await carregarRegras();
      aoSucesso("Regra criada.");
      setNova(false);
    } catch (e) {
      setErro(`Falha ao criar regra: ${textoDoErro(e)}`);
    } finally {
      criandoRef.current = false;
      setCriando(false);
    }
  }

  async function atualizar(id: number, patch: Record<string, unknown>) {
    setErro(null);
    setInfo(null);
    try {
      await enviarJson(`${URL_REGRAS}/${id}`, "PATCH", patch);
      await carregarRegras();
    } catch (e) {
      setErro(`Falha ao atualizar regra: ${textoDoErro(e)}`);
    }
  }

  async function remover(id: number) {
    if (removendoRef.current) return;
    if (!window.confirm("Remover esta regra? Ela para de disparar imediatamente.")) return;
    removendoRef.current = true;
    setRemovendo(id);
    setErro(null);
    setInfo(null);
    try {
      await apiResposta(`${URL_REGRAS}/${id}`, { method: "DELETE" });
      await carregarRegras();
      aoSucesso("Regra removida.");
    } catch (e) {
      setErro(`Falha ao remover: ${textoDoErro(e)}`);
    } finally {
      removendoRef.current = false;
      setRemovendo(null);
    }
  }

  async function limparSnapshot(turno: Turno) {
    if (
      !window.confirm(
        "Limpar o snapshot do turno " + turno.toUpperCase() + "?\n\n" +
          "Regras automaticas para este turno vao FALHAR ate voce criar " +
          "um novo snapshot (aplicando Modo " + turno.toUpperCase() + " + SALVAR).",
      )
    )
      return;
    setErro(null);
    setInfo(null);
    try {
      await apiResposta(`${URL_SNAPSHOT}/${turno}`, { method: "DELETE" });
      await carregarSnapshots();
      setInfo("Snapshot removido.");
    } catch (e) {
      setErro(`Falha ao limpar snapshot: ${textoDoErro(e)}`);
    }
  }

  function cartaoSnapshot(turno: Turno) {
    const snap = snaps[turno];
    const titulo = `Snapshot ${ROTULO[turno]}`;
    if (!snap || !snap.payload || Object.keys(snap.payload).length === 0) {
      return (
        <div className="dcom-snap" key={turno}>
          <h4 className="text-sm font-bold">{titulo}</h4>
          <p className="text-xs" style={{ color: "var(--negativo)" }}>
            Nunca criado — regra automática deste turno não funciona sem snapshot.
          </p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            Para criar: clique em <strong>Turno {turno}</strong> na tela principal e depois em <strong>Salvar</strong>.
          </p>
        </div>
      );
    }
    const valores = Object.values(snap.payload);
    const total = valores.length;
    const ativos = valores.filter((v) => (v || "").toUpperCase() === "ATIVO").length;
    return (
      <div className="dcom-snap" key={turno}>
        <h4 className="text-sm font-bold">{titulo}</h4>
        <p className="text-xs">
          <strong>{total}</strong> consultor(es) no snapshot · <strong style={{ color: "var(--positivo)" }}>{ativos} ATIVO</strong> ·{" "}
          <strong style={{ color: "var(--negativo)" }}>{total - ativos} INATIVO</strong>
        </p>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Tirado em {formatarData(snap.taken_at)}
          {snap.taken_by ? ` por ${snap.taken_by}` : ""}
        </p>
        <button type="button" className="controle" onClick={() => void limparSnapshot(turno)}>
          Limpar snapshot
        </button>
      </div>
    );
  }

  return (
    <Janela
      titulo="Regras automáticas de troca de turno"
      largura="max-w-3xl"
      onFechar={aoFechar}
      rodape={
        <button type="button" className="controle" onClick={aoFechar}>
          Fechar
        </button>
      }
    >
      <div className="flex flex-col gap-4">
        <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
          Cada regra define uma <strong>janela horária</strong> em que um turno fica ativo (ex: NOITE das 17:00 às 22:00). No <strong>início</strong> da janela aplica o Modo do turno escolhido; no{" "}
          <strong>fim</strong> volta pro turno oposto — automaticamente. Roda no servidor (não precisa estar com o painel aberto) e usa o <strong>snapshot</strong> tirado quando você clicou em Turno
          dia/noite + Salvar manualmente, para respeitar quem estava ativo/inativo.
        </p>

        {erro && (
          <div role="alert" className="caixa-aviso" data-tom="bad">
            {erro}
          </div>
        )}
        {info && (
          <div role="status" className="caixa-aviso">
            {info}
          </div>
        )}

        {erroSnaps && (
          <div role="alert" className="caixa-aviso" data-tom="bad">
            Não foi possível carregar os snapshots: {erroSnaps}
          </div>
        )}
        {!erroSnaps && <div className="flex flex-wrap gap-3">{(["dia", "noite"] as Turno[]).map(cartaoSnapshot)}</div>}

        <div className="flex items-center justify-between gap-3">
          <h3 className="text-sm font-bold">Regras configuradas</h3>
          <button type="button" className="controle" onClick={() => setNova((v) => !v)} aria-expanded={nova}>
            Adicionar regra
          </button>
        </div>

        {nova && (
          <form
            className="dcom-regra"
            aria-label="Nova regra"
            onSubmit={(e) => {
              e.preventDefault();
              void criar();
            }}
          >
            <div className="flex flex-wrap items-end gap-3">
              <label className="flex flex-col gap-1">
                <span className="rotulo">Turno da janela</span>
                <select className="controle" value={turnoNovo} onChange={(e) => escolherTurnoNovo(e.target.value as Turno)}>
                  <option value="noite">Noite</option>
                  <option value="dia">Dia</option>
                </select>
              </label>
              <label className="flex flex-col gap-1">
                <span className="rotulo">Começa às</span>
                <input type="time" className="controle" value={inicioNovo} onChange={(e) => setInicioNovo(e.target.value)} />
              </label>
              <label className="flex flex-col gap-1">
                <span className="rotulo">Termina às</span>
                <input type="time" className="controle" value={fimNovo} onChange={(e) => setFimNovo(e.target.value)} />
              </label>
              <button type="submit" className="controle controle-primario" disabled={criando || !inicioNovo.trim() || !fimNovo.trim()}>
                Criar regra
              </button>
              <button type="button" className="controle" onClick={() => setNova(false)}>
                Cancelar
              </button>
            </div>
          </form>
        )}

        {erroRegras && (
          <div role="alert" className="caixa-aviso" data-tom="bad">
            Não foi possível carregar as regras: {erroRegras}
          </div>
        )}
        {!erroRegras && regras.length === 0 && (
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            Sem regras configuradas. Clique em <strong>Adicionar regra</strong> para criar sua primeira janela (ex: NOITE das 17:00 até 22:00).
          </p>
        )}
        <div className="flex flex-col gap-3">
          {regras.map((r) => (
            <CartaoRegra key={r.id} r={r} aoAtualizar={(id, p) => void atualizar(id, p)} aoRemover={(id) => void remover(id)} removendo={removendo === r.id} />
          ))}
        </div>

        <details>
          <summary className="cursor-pointer text-xs" style={{ color: "var(--text-muted)" }}>
            Histórico de execuções (últimas 20)
          </summary>
          <div className="mt-2 text-xs max-h-56 overflow-auto">
            {erroLog && (
              <div role="alert" className="caixa-aviso" data-tom="bad">
                Não foi possível carregar o histórico: {erroLog}
              </div>
            )}
            {!erroLog && log && log.length === 0 && <p style={{ color: "var(--text-muted)" }}>Nenhuma execução registrada ainda.</p>}
            {(log || []).map((e, i) => (
              <div key={i} className="dcom-log">
                <div className="min-w-0 flex-1">
                  <div className="font-semibold">
                    {(e.turno_alvo || "").toUpperCase()} · {e.origem || ""}
                    {e.autor ? ` · ${e.autor}` : ""}
                  </div>
                  <div style={{ color: "var(--text-muted)" }}>
                    {formatarData(e.executed_at)} · {e.mensagem || ""}
                  </div>
                </div>
                <span className="selo" data-tom={e.resultado === "ok" ? "ok" : "bad"}>
                  {e.resultado || ""}
                </span>
              </div>
            ))}
          </div>
        </details>
      </div>
    </Janela>
  );
}
