import { useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";
import { chamarBruto, erroDe } from "../bruto";
import { CLASSE_CAMPO, Campo } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { BlocoCrm } from "./BlocoCrm";
import { type CampoEvento, camposDoEvento, chavesRegua, paramsDoEvento, patchDoRascunho, RAIZ_REGUA, valorInicial } from "./dados";
import type { EventoRegua, ModeloMeta, Regua, RespostaRegua } from "./tipos";

type Rascunho = Record<string, string>;
const idCampo = (c: CampoEvento) => c.caminho.join(".");
const rascunhoDe = (r: Regua, campos: CampoEvento[]): Rascunho => Object.fromEntries(campos.map((c) => [idCampo(c), valorInicial(r, c)]));

/** O `Campo` injeta id e aria-* no filho: eles chegam aqui em `extra` e vão para o controle. */
function Entrada({ regua, c, valor, onMudar, ...extra }: { regua: Regua; c: CampoEvento; valor: string; onMudar: (v: string) => void } & Record<string, unknown>) {
  const ev = (e: { target: { value: string } }) => onMudar(e.target.value);
  if (c.tipo === "fase") {
    const fases = regua.fasesCrm1 ?? [];
    if (!fases.length) return <input {...extra} className={CLASSE_CAMPO} value={valor} maxLength={64} placeholder="id da fase no CRM Bwipo" onChange={ev} />;
    const funis = [...new Set(fases.map((f) => f.funil ?? ""))];
    const desconhecida = valor && !fases.some((f) => f.id === valor);
    return (
      <select {...extra} className={CLASSE_CAMPO} value={valor} onChange={ev}>
        <option value="">— não muda —</option>
        {desconhecida && <option value={valor}>{`id ${valor} (não achei no CRM Bwipo)`}</option>}
        {funis.map((fu) => {
          const itens = fases.filter((f) => (f.funil ?? "") === fu).map((f) => <option key={f.id} value={f.id}>{f.nome}</option>);
          return fu ? <optgroup key={fu} label={fu}>{itens}</optgroup> : itens;
        })}
      </select>
    );
  }
  if (c.tipo === "automacao" && Array.isArray(regua.automacoesCrm1)) {
    const lista = regua.automacoesCrm1;
    const perdida = valor && !lista.some((a) => a.id === valor);
    return (
      <select {...extra} className={CLASSE_CAMPO} value={valor} onChange={ev}>
        <option value="">— nenhuma —</option>
        {perdida && <option value={valor}>{`Não encontrada no CRM Bwipo (id ${valor})`}</option>}
        {lista.map((a) => <option key={a.id} value={a.id}>{`${a.nome}${a.ativa ? " · ligada" : " · desligada"}`}</option>)}
      </select>
    );
  }
  if (c.tipo === "lista" || c.tipo === "area")
    return <textarea {...extra} className={`${CLASSE_CAMPO} h-auto py-2 ${c.tipo === "area" ? "min-h-[140px]" : "min-h-[84px]"}`} value={valor} maxLength={c.tipo === "area" ? c.max : undefined} onChange={ev} />;
  if (c.tipo === "numero") return <input {...extra} className={CLASSE_CAMPO} type="number" inputMode="numeric" min={c.min} max={c.max} value={valor} onChange={ev} />;
  return <input {...extra} className={CLASSE_CAMPO} value={valor} maxLength={c.max ?? 200} autoComplete="off" onChange={ev} />;
}

interface Props {
  regua: Regua;
  evento: EventoRegua;
  forma: string;
  onFechar: () => void;
  onSalva: (aviso: string) => void;
}

/** Gaveta lateral de edição do evento: a lista continua visível atrás. Esc ou "Fechar" voltam o foco para "Editar". */
export function Gaveta({ regua, evento, forma, onFechar, onSalva }: Props) {
  const cliente = useQueryClient();
  const campos = camposDoEvento(regua, evento, forma);
  const [rascunho, setRascunho] = useState<Rascunho>(() => rascunhoDe(regua, campos));
  const [status, setStatus] = useState("");
  const [erro, setErro] = useState("");
  const [salvando, setSalvando] = useState<{ patch: Record<string, unknown>; mudancas: string[] } | null>(null);
  const caixa = useRef<HTMLElement>(null);
  const ev = evento;

  useEffect(() => {
    const origem = document.activeElement as HTMLElement | null;
    caixa.current?.querySelector<HTMLElement>("input, select, textarea")?.focus();
    return () => origem?.focus?.();
  }, []);

  function pedirSalvar() {
    const { patch, mudancas } = patchDoRascunho(regua, campos, rascunho);
    setErro("");
    if (!mudancas.length) return setStatus("Nada mudou.");
    setStatus("");
    setSalvando({ patch, mudancas });
  }

  async function salvar(): Promise<string | void> {
    if (!salvando) return;
    const r = await chamarBruto<{ regua?: Regua }>("orq/regua", { method: "PUT", corpo: salvando.patch });
    if (!r.ok) {
      const e = erroDe(r);
      setErro(e);
      return e;
    }
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    onSalva(`Régua salva: ${salvando.mudancas.join(", ")}.`);
  }

  function usarModelo(t: ModeloMeta) {
    const chave = ev.mensagem?.chave;
    if (!chave) return;
    const k = (n: string) => `regua.mensagens.${chave}.${n}`;
    setRascunho((x) => ({ ...x, [k("modelo")]: t.nome, [k("cabecalho")]: t.cabecalho ?? "", [k("previa")]: t.corpo ?? "", [k("botaoTexto")]: t.botaoTexto ?? "" }));
    const n = (t.corpo?.match(/\{\{\s*\d+\s*\}\}/g) ?? []).length;
    setErro("");
    setStatus(`Modelo ${t.nome} escolhido${n ? `: o texto tem ${n} variável(is), preencha "Variáveis no envio"` : ""}. Confira o botão e clique em Salvar.`);
  }

  function aposAcao(nova: Regua, aviso: string) {
    // a régua nova chega na resposta: a gaveta continua aberta, com os valores novos
    setRascunho(rascunhoDe(nova, camposDoEvento(nova, ev, forma)));
    setErro("");
    setStatus(aviso);
  }

  const simular = paramsDoEvento(regua, ev, forma).toString();
  let secaoAnterior = "";

  return (
    <>
      <aside
        ref={caixa}
        role="dialog"
        aria-label={`Editar · ${ev.titulo}`}
        onKeyDown={(e) => {
          if (e.key === "Escape" && !salvando) {
            e.stopPropagation();
            onFechar();
          }
        }}
        className="fixed top-0 right-0 bottom-0 z-40 w-[min(480px,100vw)] overflow-y-auto p-5 flex flex-col gap-3"
        style={{ background: "var(--bg-card)", borderLeft: "1px solid var(--border)", boxShadow: "0 20px 50px -12px rgba(2, 8, 20, .45)", color: "var(--text-primary)" }}
      >
        <div className="flex items-start justify-between gap-3">
          <div className="min-w-0">
            <h4 className="text-base font-bold">{`Editar · ${ev.titulo}`}</h4>
            <p className="text-xs mt-0.5" style={{ color: "var(--text-secondary)" }}>{`${ev.quando} · gatilho: ${ev.gatilho}`}</p>
          </div>
          <button type="button" className="controle" onClick={onFechar} aria-label="Fechar a gaveta">
            <span className="material-symbols-outlined" aria-hidden>close</span>
          </button>
        </div>
        <Link className="controle self-start" to={`${RAIZ_REGUA}/simulador?${simular}`}>
          <span className="material-symbols-outlined" aria-hidden>play_circle</span>
          Simular este cenário
        </Link>

        {ev.mensagem?.chave && <BlocoCrm regua={regua} evento={ev} onUsarModelo={usarModelo} onAtualizada={aposAcao} onErro={setErro} />}

        <div className="flex flex-col gap-3">
          {campos.map((c) => {
            const novaSecao = c.secao && c.secao !== secaoAnterior;
            if (c.secao) secaoAnterior = c.secao;
            return (
              <div key={idCampo(c)} className="flex flex-col gap-3">
                {novaSecao && (
                  <h5 className="text-[11px] font-bold uppercase tracking-[0.08em] pt-2.5" style={{ color: "var(--text-secondary)", borderTop: "1px solid var(--border-subtle)" }}>{c.secao}</h5>
                )}
                <Campo rotulo={c.rotulo} ajuda={c.ajuda}>
                  <Entrada regua={regua} c={c} valor={rascunho[idCampo(c)] ?? ""} onMudar={(v) => setRascunho((x) => ({ ...x, [idCampo(c)]: v }))} />
                </Campo>
              </div>
            );
          })}
        </div>

        <div className="sticky bottom-[-20px] flex flex-col gap-2 py-3 mt-auto" style={{ background: "var(--bg-card)" }}>
          {erro && <p role="alert" className="text-[13px]" style={{ color: "var(--insa-err)" }}>{erro}</p>}
          {status && <p role="status" className="text-[13px]" style={{ color: "var(--text-secondary)" }}>{status}</p>}
          <div className="flex justify-end gap-2">
            <button type="button" className="controle" onClick={onFechar}>Cancelar</button>
            <button type="button" className="controle controle-primario" onClick={pedirSalvar}>Salvar</button>
          </div>
        </div>
      </aside>
      {salvando && (
        <ConfirmarAcao
          titulo="Salvar a régua?"
          texto={`Muda ${salvando.mudancas.join(", ")}. Vale para as próximas inscrições e resultados de prova; tags e fases novas precisam existir no CRM Bwipo com o mesmo nome.`}
          acao="Salvar"
          onConfirmar={salvar}
          onCancelar={() => setSalvando(null)}
        />
      )}
    </>
  );
}
