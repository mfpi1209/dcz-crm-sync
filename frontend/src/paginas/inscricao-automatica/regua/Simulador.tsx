import { useEffect, useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { Alerta } from "../ui/Alerta";
import { Selo } from "../Selo";
import { type ItemCelular, Balao, CelularWhatsApp } from "./CelularWhatsApp";
import { ESTADO, nomeFase, nomeForma, temProva, tempo } from "./dados";
import {
  type Detalhe,
  type Faixa,
  type Momento,
  FAIXAS,
  ICONE_FAIXA,
  montarMomentos,
  NOME_FAIXA,
  nomeCenario,
  OPCOES,
  tomDoMomento,
  veredito,
} from "./simulacao";
import type { Op, Regua } from "./tipos";

const semMovimento = () => typeof window !== "undefined" && !!window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
const icone = (nome: string, cls = "") => <span className={`material-symbols-outlined ${cls}`} aria-hidden>{nome}</span>;
const PASSO_MS = 1600;

const TOM_BORDA: Record<string, string> = {
  ok: "var(--insa-ok)",
  erro: "var(--insa-err)",
  atencao: "var(--insa-warn)",
  info: "var(--insa-info)",
  neutro: "var(--border)",
};

/** Lê um cenário da URL; `p` é o prefixo ("" = A, "b" = B). Valor desconhecido cai no padrão. */
function lerOp(r: Regua, params: URLSearchParams, p: "" | "b", padrao?: Op): Op {
  const k = (n: string) => (p ? `${p}${n}` : n);
  const pega = (n: string, validos: readonly string[], d: string) => {
    const v = params.get(k(n));
    return v && validos.includes(v) ? v : d;
  };
  const formas = r.formas.map((f) => f.chave);
  const base = padrao ?? { forma: formas[0] ?? "", inscricao: "ok", abre: "60", resultado: "aprovado" };
  return {
    forma: pega("forma", formas, base.forma),
    inscricao: pega("inscricao", OPCOES.inscricao.map((o) => o[0]), base.inscricao),
    abre: pega("abre", OPCOES.abre.map((o) => o[0]), base.abre),
    resultado: pega("resultado", OPCOES.resultado.map((o) => o[0]), base.resultado),
  };
}

function Chips({ rotulo, valor, lista, onEscolher }: { rotulo: string; valor: string; lista: readonly (readonly [string, string])[]; onEscolher: (v: string) => void }) {
  return (
    <div className="grid gap-1 sm:grid-cols-[170px_minmax(0,1fr)] sm:items-center">
      <span className="text-[13px] font-semibold" style={{ color: "var(--text-secondary)" }}>{rotulo}</span>
      <div role="group" aria-label={rotulo} className="flex flex-wrap gap-1.5">
        {lista.map(([v, t]) => (
          <button
            key={v}
            type="button"
            aria-pressed={valor === v}
            onClick={() => onEscolher(v)}
            className="text-[13px] font-semibold px-3 py-1.5 rounded-full border"
            style={{
              borderColor: valor === v ? "var(--primary)" : "var(--border)",
              background: valor === v ? "var(--primary)" : "var(--bg-elevated)",
              color: valor === v ? "var(--bg-card)" : "var(--text-primary)",
            }}
          >
            {t}
          </button>
        ))}
      </div>
    </div>
  );
}

function Filtros({ regua, op, onMudar }: { regua: Regua; op: Op; onMudar: (campo: keyof Op, v: string) => void }) {
  return (
    <div className="flex flex-col gap-2.5">
      <Chips rotulo="Forma de ingresso" valor={op.forma} lista={regua.formas.map((f) => [f.chave, nomeForma(f)] as const)} onEscolher={(v) => onMudar("forma", v)} />
      <Chips rotulo="A inscrição" valor={op.inscricao} lista={OPCOES.inscricao} onEscolher={(v) => onMudar("inscricao", v)} />
      {temProva(regua, op) && op.inscricao === "ok" && (
        <Chips rotulo="O aluno abre a prova" valor={op.abre} lista={OPCOES.abre} onEscolher={(v) => onMudar("abre", v)} />
      )}
      {temProva(regua, op) && op.inscricao === "ok" && op.abre !== "nunca" && (
        <Chips rotulo="Resultado" valor={op.resultado} lista={OPCOES.resultado} onEscolher={(v) => onMudar("resultado", v)} />
      )}
    </div>
  );
}

interface Sel {
  c: number;
  m: number;
  f: Faixa;
  k: number;
}

function DetalheItem({ det, faixa }: { det: Detalhe; faixa: Faixa }) {
  const s = det.sv;
  const m = det.m;
  const est = ESTADO[m?.estado ?? "falta"] ?? ESTADO.falta;
  return (
    <div className="grid gap-4 md:grid-cols-[minmax(0,1fr)_minmax(0,300px)] items-start p-3.5 rounded-[14px] mt-3" style={{ border: "1px solid var(--border)" }}>
      <div className="text-[13px]" style={{ color: "var(--text-secondary)" }}>
        <h4 className="text-[15px] font-bold mb-1.5 flex items-center gap-1" style={{ color: "var(--text-primary)" }}>
          {icone(ICONE_FAIXA[faixa], "text-[18px]")} {det.titulo}
        </h4>
        {det.texto && <p className="mb-1.5">{det.texto}</p>}
        {s && (
          <>
            <Rotulo>Fase</Rotulo>
            <p>{s.fase ? nomeFase(s.fase) : "não muda"}</p>
            {!!s.tags?.length && (
              <>
                <Rotulo>Tags</Rotulo>
                <div className="flex flex-wrap gap-1.5">
                  {s.tags.map((t) => (
                    <span key={t} className="text-xs px-2 py-0.5 rounded-md font-semibold" style={{ background: "var(--insa-info-bg)", color: "var(--insa-info)" }}>{t}</span>
                  ))}
                </div>
              </>
            )}
            {s.situacao && (<><Rotulo>Campo Situação</Rotulo><p>{s.situacao}</p></>)}
            {s.nota && (
              <>
                <Rotulo>Nota no card</Rotulo>
                <div className="whitespace-pre-wrap break-words text-[12.5px] leading-snug px-2.5 py-2 rounded-[10px]" style={{ background: "var(--bg-elevated)", border: "1px solid var(--border-subtle)", color: "var(--text-primary)" }}>{s.nota}</div>
              </>
            )}
          </>
        )}
        {det.temM && (
          <>
            <Rotulo>No CRM Bwipo</Rotulo>
            <p className="flex flex-wrap items-center gap-1.5">
              <Selo tom={est.tom}>{est.rotulo}</Selo>
              {m?.modelo ? `modelo ${m.modelo}` : "sem modelo"}
              {m?.automacao?.nome ? ` · ${m.automacao.nome}` : ""}
            </p>
            {m?.motivo && <p>{m.motivo}</p>}
            {m?.tag && <p>Dispara com a tag <b>{m.tag}</b>.</p>}
          </>
        )}
      </div>
      {det.temM && (
        <div>
          <Rotulo primeiro>Texto da mensagem</Rotulo>
          <div className="rounded-[14px] p-3" style={{ background: "var(--rg-wa-fundo)" }}>
            {m?.previa ? <Balao m={m} /> : (
              <div className="text-center text-[13px] font-semibold rounded-[10px] p-2.5" style={{ background: "var(--insa-err-bg)", color: "var(--insa-err)" }}>
                Nenhuma mensagem configurada aqui.
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

function Rotulo({ children, primeiro }: { children: string; primeiro?: boolean }) {
  return (
    <p className="text-[11px] font-semibold uppercase tracking-wide mb-1" style={{ color: "var(--text-secondary)", marginTop: primeiro ? 0 : 10 }}>
      {children}
    </p>
  );
}

function Trilha({ regua, momentos, op, titulo, tVis, sel, onVer }: {
  regua: Regua;
  momentos: Momento[];
  op: Op;
  titulo?: string;
  tVis: number;
  sel: Sel | null;
  onVer: (m: number, f: Faixa, k: number) => void;
}) {
  const vistos = momentos.filter((m) => m.t <= tVis);
  const ultimo = vistos[vistos.length - 1];
  const v = veredito(momentos, tVis);
  return (
    <div className="min-w-0">
      <div className="mb-3.5">
        {titulo && (
          <b className="block text-xs font-extrabold uppercase tracking-[0.08em] mb-1.5" style={{ color: "var(--primary)" }}>
            {titulo} · {nomeCenario(regua, op)}
          </b>
        )}
        <div
          data-testid="veredito"
          className="flex flex-wrap items-center gap-x-3.5 gap-y-1.5 px-3 py-2.5 rounded-xl text-[13px]"
          style={{ background: "var(--bg-elevated)", border: "1px solid var(--border)", color: "var(--text-primary)" }}
        >
          <span>{icone("smartphone", "text-[18px] align-[-4px]")} <span data-testid="veredito-recebe">{`Recebe ${v.recebe} mensage${v.recebe === 1 ? "m" : "ns"}`}</span></span>
          {v.incertos > 0 && (
            <span style={{ color: "var(--text-muted)" }}>{icone("help", "text-[18px] align-[-4px]")} {`+ ${v.incertos} sem confirmar (CRM Bwipo não lido)`}</span>
          )}
          {v.faltas.length > 0 && (
            <span className="font-semibold" style={{ color: "var(--insa-err)" }}>{icone("warning", "text-[18px] align-[-4px]")} {`Sem mensagem: ${v.faltas.join(", ")}`}</span>
          )}
          <span style={{ color: "var(--text-muted)" }}>{icone("schedule", "text-[18px] align-[-4px]")} {`${tempo(v.fim)} do formulário ao fim`}</span>
        </div>
      </div>
      <ol className="list-none p-0 m-0">
        {momentos.map((m, i) => {
          const futuro = m.t > tVis;
          const agora = tVis !== Infinity && m === ultimo;
          const tom = tomDoMomento(m);
          const espera = i ? m.t - momentos[i - 1].t : 0;
          const corNo = tom === "erro" ? "var(--insa-err)" : tom === "atencao" ? "var(--insa-warn)" : tom === "ok" ? "var(--insa-ok)" : "";
          const primeiro = i === 0;
          const ultimoDaLista = i === momentos.length - 1;
          return (
            <li key={m.t} data-agora={agora || undefined} className="list-none">
              {espera >= 30 && (
                <div className={`grid grid-cols-[58px_36px_minmax(0,1fr)] sm:grid-cols-[100px_44px_minmax(0,1fr)] gap-x-2 sm:gap-x-3 transition-opacity motion-reduce:transition-none ${futuro ? "opacity-15" : ""}`}>
                  <span />
                  <span className="mx-auto w-[3px]" style={{ background: "repeating-linear-gradient(to bottom, var(--border) 0 6px, transparent 6px 11px)" }} />
                  <span className="text-xs font-semibold flex items-center gap-1 pb-3" style={{ color: "var(--text-muted)" }}>
                    {icone("hourglass_top", "text-base")} {tempo(espera)} de espera
                  </span>
                </div>
              )}
              <div className={`grid grid-cols-[58px_36px_minmax(0,1fr)] sm:grid-cols-[100px_44px_minmax(0,1fr)] gap-x-2 sm:gap-x-3 transition-opacity motion-reduce:transition-none ${futuro ? "opacity-15" : ""}`}>
                <div className="text-right pt-1.5">
                  <b className="block text-[13px] sm:text-[15px] font-extrabold tabular-nums leading-tight" style={{ color: "var(--text-primary)" }}>
                    {i ? `+${tempo(m.t)}` : "Início"}
                  </b>
                </div>
                <div className="relative flex justify-center">
                  <span className="absolute w-[3px]" style={{ background: "var(--border)", top: primeiro ? 20 : 0, bottom: ultimoDaLista ? "calc(100% - 20px)" : 0 }} />
                  <span
                    className="relative z-[1] grid place-items-center rounded-full w-9 h-9 sm:w-11 sm:h-11 border-[3px]"
                    style={{
                      background: corNo || "var(--bg-card)",
                      borderColor: corNo || "var(--primary)",
                      color: corNo ? "var(--bg-card)" : "var(--primary)",
                      boxShadow: agora ? "0 0 0 6px var(--insa-info-bg)" : undefined,
                    }}
                  >
                    {icone(m.icone, "text-[18px] sm:text-[22px]")}
                  </span>
                </div>
                <div className="min-w-0 pb-[18px]">
                  <h5 className="text-[15px] sm:text-base font-extrabold mt-2 mb-2" style={{ color: "var(--text-primary)" }}>{m.titulo}</h5>
                  <div className="flex flex-col gap-1.5">
                    {FAIXAS.flatMap((f) =>
                      m.faixas[f].map((e, k) => {
                        const aberto = !!sel && sel.m === i && sel.f === f && sel.k === k;
                        return (
                          <button
                            key={`${f}-${k}`}
                            type="button"
                            aria-pressed={aberto}
                            title={NOME_FAIXA[f]}
                            tabIndex={futuro ? -1 : undefined}
                            onClick={() => onVer(i, f, k)}
                            className="flex items-start gap-1.5 w-full text-left text-[13px] font-semibold leading-snug px-[9px] py-[7px] rounded-[9px] border border-l-4"
                            style={{
                              borderColor: "var(--border)",
                              borderLeftColor: TOM_BORDA[e.tom],
                              background: e.tom === "erro" ? "var(--insa-err-bg)" : "var(--bg-card)",
                              color: e.tom === "neutro" ? "var(--text-secondary)" : "var(--text-primary)",
                              boxShadow: aberto ? "0 0 0 2px var(--primary)" : undefined,
                            }}
                          >
                            {icone(ICONE_FAIXA[f], "text-base shrink-0")}
                            <span>{e.rotulo}</span>
                          </button>
                        );
                      }),
                    )}
                  </div>
                  {sel && sel.m === i && (() => {
                    const e = momentos[i].faixas[sel.f][sel.k];
                    return e ? <DetalheItem det={e.det} faixa={sel.f} /> : null;
                  })()}
                </div>
              </div>
            </li>
          );
        })}
      </ol>
    </div>
  );
}

function itensDoCelular(momentos: Momento[], tVis: number): ItemCelular[] {
  return momentos
    .filter((m) => m.t <= tVis)
    .flatMap((m) =>
      m.faixas.aluno
        .filter((e) => e.m || e.falta)
        .map((e): ItemCelular => {
          const base = { chave: `${m.t}-${e.nome}`, hora: `+${tempo(m.t)}`, nome: e.nome ?? "", m: e.m };
          if (e.recebe) return { ...base, estado: "recebe" };
          if (e.incerto) return { ...base, estado: e.m?.previa ? "incerto" : "sem-leitura" };
          return { ...base, estado: e.tom === "erro" ? "sem-mensagem" : "desligada" };
        }),
    );
}

/** Simulador de jornada: filtros na URL, linha do tempo à esquerda e celular do WhatsApp fixo à direita. */
export function Simulador({ regua }: { regua: Regua }) {
  const [params, setParams] = useSearchParams();
  const comparar = params.get("comparar") === "1";
  const opA = lerOp(regua, params, "");
  const opB = lerOp(regua, params, "b", { ...opA, abre: opA.abre === "nunca" ? "60" : "nunca" });
  const ops = comparar ? [opA, opB] : [opA];
  const cenarios = useMemo(
    () => ops.map((op) => montarMomentos(regua, op)),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [regua, comparar, JSON.stringify(ops)],
  );
  const chaveCenario = JSON.stringify(ops);

  const [tVis, setTVis] = useState<number>(Infinity);
  const [tocando, setTocando] = useState(false);
  const [sel, setSel] = useState<(Sel) | null>(null);
  const palco = useRef<HTMLDivElement>(null);

  const tempos = useMemo(() => [...new Set(cenarios.flatMap((c) => c.map((m) => m.t)))].sort((a, b) => a - b), [cenarios]);
  const temposRef = useRef(tempos);
  temposRef.current = tempos;

  useEffect(() => {
    setTVis(Infinity);
    setTocando(false);
    setSel(null);
  }, [chaveCenario]);

  const proximo = (atual: number) => {
    const ts = temposRef.current;
    return atual === Infinity ? ts[0] : (ts.find((t) => t > atual) ?? ts[0]);
  };
  const passo = () => {
    setSel(null);
    setTVis((t) => proximo(t));
  };

  useEffect(() => {
    if (!tocando) return;
    const id = setInterval(passo, PASSO_MS);
    return () => clearInterval(id);
  }, [tocando]);
  useEffect(() => {
    if (tocando && tVis !== Infinity && tVis >= tempos[tempos.length - 1]) setTocando(false);
  }, [tVis, tocando, tempos]);
  useEffect(() => {
    if (tVis === Infinity) return;
    const agora = palco.current?.querySelector('[data-agora="true"]') as HTMLElement | null;
    agora?.scrollIntoView?.({ block: "nearest", behavior: semMovimento() ? "auto" : "smooth" });
  }, [tVis]);

  function mudar(c: number, campo: keyof Op, valor: string) {
    const p = new URLSearchParams(params);
    // grava o cenário inteiro, para o link compartilhado não depender de padrões
    const prefixo = c === 0 ? "" : "b";
    const atual = c === 0 ? opA : opB;
    (Object.keys(atual) as (keyof Op)[]).forEach((k) => p.set(`${prefixo}${k}`, k === campo ? valor : atual[k]));
    setParams(p, { replace: true });
  }
  function alternarComparar() {
    const p = new URLSearchParams(params);
    if (comparar) {
      p.delete("comparar");
      (["forma", "inscricao", "abre", "resultado"] as const).forEach((k) => p.delete(`b${k}`));
    } else {
      p.set("comparar", "1");
      (Object.keys(opB) as (keyof Op)[]).forEach((k) => p.set(`b${k}`, opB[k]));
    }
    setParams(p, { replace: true });
  }

  const toca = () => {
    if (tocando) return setTocando(false);
    setSel(null);
    setTVis(proximo(Infinity));
    setTocando(true);
  };
  const agora = (() => {
    const vistos = cenarios[0].filter((m) => m.t <= tVis);
    return vistos.length ? vistos[vistos.length - 1].t : 0;
  })();

  return (
    <div className="flex flex-col gap-4">
      {!regua.crm1?.ok && (
        <Alerta tom="atencao">
          O painel não leu o CRM Bwipo agora: as mensagens aparecem como "não confirmadas" até a leitura voltar.
        </Alerta>
      )}
      <section aria-label="Cenário" className="flex flex-col gap-3">
        <div className={comparar ? "grid gap-4 lg:grid-cols-2" : ""}>
          {ops.map((op, c) => (
            <div key={c} className={comparar ? "flex flex-col gap-2.5 p-3 rounded-[14px]" : ""} style={comparar ? { border: "1px solid var(--border)" } : undefined}>
              {comparar && <b className="text-xs font-extrabold uppercase tracking-[0.08em]" style={{ color: "var(--primary)" }}>Cenário {c ? "B" : "A"}</b>}
              <Filtros regua={regua} op={op} onMudar={(campo, v) => mudar(c, campo, v)} />
            </div>
          ))}
        </div>
        <div className="flex items-center gap-2 flex-wrap">
          <button type="button" className="controle controle-primario" onClick={toca}>
            {icone(tocando ? "pause" : "play_arrow")}
            {tocando ? "Pausar" : "Ver acontecendo"}
          </button>
          <button type="button" className="controle" onClick={() => { setTocando(false); passo(); }}>
            {icone("skip_next")}Próximo momento
          </button>
          <button type="button" className="controle" onClick={() => { setTocando(false); setSel(null); setTVis(Infinity); }}>
            {icone("view_timeline")}Ver tudo
          </button>
          <button type="button" className="controle ml-auto" aria-pressed={comparar} onClick={alternarComparar}>
            {icone(comparar ? "close" : "compare_arrows")}
            {comparar ? "Voltar a um cenário" : "Comparar dois cenários"}
          </button>
        </div>
      </section>

      <div ref={palco} className={`grid gap-6 items-start ${comparar ? "lg:grid-cols-2" : "lg:grid-cols-[minmax(0,1fr)_330px]"}`}>
        {ops.map((op, c) => (
          <Trilha
            key={c}
            regua={regua}
            momentos={cenarios[c]}
            op={op}
            titulo={comparar ? `Cenário ${c ? "B" : "A"}` : undefined}
            tVis={tVis}
            sel={sel && sel.c === c ? sel : null}
            onVer={(m, f, k) => setSel((s) => (s && s.c === c && s.m === m && s.f === f && s.k === k ? null : { c, m, f, k }))}
          />
        ))}
        {!comparar && (
          <div className="lg:sticky lg:top-4 self-start" data-testid="celular-fixo">
            <CelularWhatsApp itens={itensDoCelular(cenarios[0], tVis)} topo={tVis === Infinity ? "tudo" : `+${tempo(agora)}`} />
          </div>
        )}
      </div>
    </div>
  );
}
