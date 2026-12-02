import { useEffect, useState } from "react";
import { Caixa, Cartao, Dica, escrever } from "./comum";
import { atravessa, DIAS } from "./formato";
import type { Agenda, StatusConexao } from "./tipos";

interface Formulario {
  ativa: boolean;
  dias: number[];
  inicio: string;
  fim: string;
  tipoIv: "fixo" | "aleatorio";
  modoIv: "padrao" | "custom";
  iv: string;
  min: string;
  max: string;
}

function doServidor(a: Partial<Agenda>): Formulario {
  const custom = a.intervalo_s !== null && a.intervalo_s !== undefined;
  return {
    ativa: !!a.ativa,
    dias: a.dias || [],
    inicio: a.inicio || "",
    fim: a.fim || "",
    // O modo exibido é sempre o salvo; 5 e 8 são só a proposta dos campos.
    tipoIv: a.intervalo_modo === "aleatorio" ? "aleatorio" : "fixo",
    modoIv: custom ? "custom" : "padrao",
    iv: custom ? String(a.intervalo_s) : "",
    min: String(typeof a.intervalo_min_min === "number" ? a.intervalo_min_min : 5),
    max: String(typeof a.intervalo_max_min === "number" ? a.intervalo_max_min : 8),
  };
}

interface CorpoAgenda {
  ativa: boolean;
  dias: number[];
  inicio: string | null;
  fim: string | null;
  intervalo_s: number | null;
  intervalo_modo: "fixo" | "aleatorio";
  intervalo_min_min: number | null;
  intervalo_max_min: number | null;
  versao?: number;
}

const HHMM = /^([01]\d|2[0-3]):[0-5]\d$/;

/** Mesma validação do csValidarAgenda. */
export function validarAgenda(a: CorpoAgenda): string {
  if (a.ativa && !a.dias.length) return "Marque ao menos um dia da semana.";
  if (a.ativa && (!a.inicio || !a.fim)) return "Informe início e fim.";
  if (a.ativa && a.inicio === a.fim) return "Início e fim não podem ser iguais.";
  if ((a.inicio && !HHMM.test(a.inicio)) || (a.fim && !HHMM.test(a.fim))) return "Horário inválido (use HH:MM).";
  if (a.intervalo_modo === "aleatorio") {
    const mn = a.intervalo_min_min as number;
    const mx = a.intervalo_max_min as number;
    if (isNaN(mn) || isNaN(mx)) return "Intervalo aleatório: informe mínimo e máximo em minutos.";
    if (mn < 1 || mn > 30 || mx < 1 || mx > 30) return "Intervalo aleatório: de 1 a 30 minutos.";
    if (mn > mx) return "Intervalo aleatório: o mínimo não pode passar do máximo.";
  } else if (a.intervalo_s !== null && (isNaN(a.intervalo_s) || a.intervalo_s < 60 || a.intervalo_s > 1800)) {
    return "Intervalo: de 60 a 1800 segundos, ou padrão do serviço.";
  }
  return "";
}

/**
 * Editor da agenda do keepalive. Preenchido uma vez com a agenda do status; o polling não
 * mexe no que está sendo editado: se a versão do servidor mudar, aparece o aviso para recarregar.
 */
export function AgendaEditor({
  agendaAtual,
  recarregarStatus,
}: {
  agendaAtual: Agenda | undefined;
  recarregarStatus: () => Promise<StatusConexao | undefined>;
}) {
  const [base, setBase] = useState<Agenda | null>(null);
  const [f, setF] = useState<Formulario>(() => doServidor({}));
  const [msg, setMsg] = useState<{ texto: string; ok: boolean } | null>(null);
  const [salvando, setSalvando] = useState(false);

  function preencher(a: Agenda | undefined | null) {
    const ag = a || ({} as Agenda);
    setBase(ag);
    setF(doServidor(ag));
  }

  useEffect(() => {
    if (!base && agendaAtual) preencher(agendaAtual);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [agendaAtual]);

  const mudou = !!(agendaAtual && base && agendaAtual.versao !== base.versao);
  const alea = f.tipoIv === "aleatorio";
  const custom = f.modoIv === "custom";
  const set = (parcial: Partial<Formulario>) => setF((x) => ({ ...x, ...parcial }));

  function descartar() {
    setMsg(null);
    preencher(agendaAtual);
  }

  async function salvar() {
    const b = base || ({} as Agenda);
    const customFixo = !alea && custom;
    const a: CorpoAgenda = {
      ativa: f.ativa,
      dias: [...f.dias].sort((x, y) => x - y),
      inicio: f.inicio,
      fim: f.fim,
      intervalo_s: customFixo ? parseInt(f.iv, 10) : alea ? (b.intervalo_s === undefined ? null : b.intervalo_s) : null,
      intervalo_modo: alea ? "aleatorio" : "fixo",
      intervalo_min_min: parseInt(f.min, 10),
      intervalo_max_min: parseInt(f.max, 10),
    };
    const erro = validarAgenda(a);
    if (erro) {
      setMsg({ texto: erro, ok: false });
      return;
    }
    // Horário vazio com agenda desativada vai como null: nada de horário inventado.
    if (!a.inicio) a.inicio = null;
    if (!a.fim) a.fim = null;
    if (!alea) {
      // Fixo: a proposta 5–8 do formulário não é gravada sem o admin escolher Aleatório.
      a.intervalo_min_min = typeof b.intervalo_min_min === "number" ? b.intervalo_min_min : null;
      a.intervalo_max_min = typeof b.intervalo_max_min === "number" ? b.intervalo_max_min : null;
    }
    a.versao = typeof b.versao === "number" ? b.versao : 0;
    setSalvando(true);
    const r = await escrever("PUT", "/agenda", a);
    setSalvando(false);
    if (r.status === 409) {
      const st = await recarregarStatus();
      preencher(st?.agenda);
      setMsg({ texto: "Outra pessoa alterou a agenda. Recarregamos a versão mais recente; confira e salve de novo.", ok: false });
      return;
    }
    if (r.status !== 200 || !r.dados || !r.dados.ok) {
      setMsg({ texto: r.erro || "Não foi possível salvar a agenda.", ok: false });
      return;
    }
    setMsg({ texto: "Agenda salva. Vale a partir da próxima checagem do keepalive (até ~10 s).", ok: true });
    const st = await recarregarStatus();
    preencher(st?.agenda || (r.dados.agenda as Agenda));
  }

  return (
    <Cartao titulo="Agenda do keepalive" icone="event_repeat" direita={<Dica>Fuso fixo: America/Sao_Paulo</Dica>}>
      {mudou && (
        <div className="mb-3">
          <Caixa tom="warn" papel="status">
            <span>Outra pessoa alterou a agenda (versão {agendaAtual?.versao}). </span>
            <button type="button" className="underline font-semibold" onClick={descartar}>
              Recarregar a agenda
            </button>
          </Caixa>
        </div>
      )}
      {msg && (
        <div className="mb-3">
          <Caixa tom={msg.ok ? "ok" : "bad"} papel={msg.ok ? "status" : "alert"}>
            {msg.texto}
          </Caixa>
        </div>
      )}
      <div className="flex flex-wrap gap-3 items-center mb-4">
        <label className="inline-flex items-center gap-2 text-[13px] font-semibold cursor-pointer">
          <input type="checkbox" checked={f.ativa} onChange={(e) => set({ ativa: e.target.checked })} /> Agenda ativa
        </label>
        <Dica>{f.ativa ? "Ativa: fora da janela o keepalive não consulta o SIAA." : "Desativada: o keepalive verifica o SIAA o tempo todo."}</Dica>
      </div>
      <fieldset className="mb-4">
        <legend className="rotulo mb-1">Dias da semana</legend>
        <div className="segmentado">
          {DIAS.map((nome, i) => {
            const marcado = f.dias.includes(i);
            return (
              <label key={nome} className="inline-flex items-center gap-1.5 px-2.5 text-[13px] cursor-pointer h-full rounded-[7px]" style={marcado ? { background: "var(--primary)", color: "var(--bg-card)" } : undefined}>
                <input
                  type="checkbox"
                  className="sr-only"
                  checked={marcado}
                  onChange={() => set({ dias: marcado ? f.dias.filter((d) => d !== i) : [...f.dias, i] })}
                />
                {nome}
              </label>
            );
          })}
        </div>
      </fieldset>
      <div className="flex flex-wrap gap-3 items-end mb-1.5">
        <label className="flex flex-col gap-1">
          <span className="rotulo">Início</span>
          <input type="time" className="controle font-normal" value={f.inicio} onChange={(e) => set({ inicio: e.target.value })} />
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Fim</span>
          <input type="time" className="controle font-normal" value={f.fim} onChange={(e) => set({ fim: e.target.value })} />
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Intervalo</span>
          <select className="controle font-normal" value={f.tipoIv} onChange={(e) => set({ tipoIv: e.target.value as Formulario["tipoIv"] })}>
            <option value="fixo">Fixo</option>
            <option value="aleatorio">Aleatório</option>
          </select>
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Valor fixo</span>
          <select className="controle font-normal" value={f.modoIv} disabled={alea} onChange={(e) => set({ modoIv: e.target.value as Formulario["modoIv"] })}>
            <option value="padrao">Padrão do serviço</option>
            <option value="custom">Personalizado</option>
          </select>
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Segundos (60–1800)</span>
          <input type="number" className="controle font-normal w-[130px]" min={60} max={1800} step={1} value={f.iv} disabled={alea || !custom} onChange={(e) => set({ iv: e.target.value })} />
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Mínimo (minutos, 1–30)</span>
          <input type="number" className="controle font-normal w-[130px]" min={1} max={30} step={1} value={f.min} disabled={!alea} onChange={(e) => set({ min: e.target.value })} />
        </label>
        <label className="flex flex-col gap-1">
          <span className="rotulo">Máximo (minutos, 1–30)</span>
          <input type="number" className="controle font-normal w-[130px]" min={1} max={30} step={1} value={f.max} disabled={!alea} onChange={(e) => set({ max: e.target.value })} />
        </label>
      </div>
      <Dica className="mb-1.5">
        A aleatoriedade apenas distribui as verificações no tempo: não evita detecção nem aumenta a duração da sessão. Os valores 5 e 8 são só
        uma proposta; o modo só muda quando você escolhe Aleatório e salva.
      </Dica>
      <Dica className="min-h-[18px] mb-4">
        {atravessa(f.inicio, f.fim) ? "Atravessa a meia-noite: a janela começa no dia marcado e termina na manhã seguinte." : ""}
      </Dica>
      <div className="flex flex-wrap gap-2.5 items-center">
        <button type="button" className="controle controle-primario" disabled={salvando} onClick={salvar}>
          <span className="material-symbols-outlined text-[16px]" aria-hidden>
            save
          </span>
          Salvar agenda
        </button>
        <button type="button" className="controle" onClick={descartar}>
          Descartar alterações
        </button>
        <Dica>{base && base.versao !== undefined && base.versao !== null ? "Versão " + base.versao : ""}</Dica>
      </div>
    </Cartao>
  );
}
