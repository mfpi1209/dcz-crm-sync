import { useEffect, useId, useRef, useState } from "react";
import { hojeIso } from "../../datas";
import { type Faixa, PRESETS, type PresetId, faixaDoPreset, rotuloPeriodo } from "./calculo";

/** Período aplicado: o que a tela filtra e o texto do botão. */
export interface PeriodoEscolhido {
  preset: PresetId;
  incluirHoje: boolean;
  faixa: Faixa;
  rotulo: string;
}

export function periodoInicial(agora: Date = new Date()): PeriodoEscolhido {
  const faixa = faixaDoPreset("15d", true, agora);
  return { preset: "15d", incluirHoje: true, faixa, rotulo: rotuloPeriodo("15d", true, faixa.inicio, faixa.fim) };
}

const dataDeIso = (iso: string, fimDoDia: boolean) => {
  const [a, m, d] = iso.split("-").map(Number);
  return fimDoDia ? new Date(a, m - 1, d, 23, 59, 59, 999) : new Date(a, m - 1, d);
};

interface Rascunho {
  preset: PresetId;
  incluirHoje: boolean;
  ini: string;
  fim: string;
}

function rascunhoDe(p: PeriodoEscolhido): Rascunho {
  return {
    preset: p.preset,
    incluirHoje: p.incluirHoje,
    ini: p.faixa.inicio ? hojeIso(p.faixa.inicio) : "",
    fim: p.faixa.fim ? hojeIso(p.faixa.fim) : "",
  };
}

/**
 * Seletor de período (o da tela antiga: atalhos, "Incluir hoje" e datas livres, com Cancelar e Aplicar).
 * Nada muda na tela até clicar em Aplicar; Cancelar ou Esc fecham sem alterar.
 */
export function SeletorPeriodo({ periodo, desativado, aoAplicar }: { periodo: PeriodoEscolhido; desativado?: boolean; aoAplicar: (p: PeriodoEscolhido) => void }) {
  const [aberto, setAberto] = useState(false);
  const [r, setR] = useState<Rascunho>(() => rascunhoDe(periodo));
  const raiz = useRef<HTMLDivElement>(null);
  const idIncluir = useId();
  const idPreset = useId();

  useEffect(() => {
    if (!aberto) return;
    const fora = (e: MouseEvent) => {
      if (raiz.current && !raiz.current.contains(e.target as Node)) setAberto(false);
    };
    const tecla = (e: KeyboardEvent) => {
      if (e.key === "Escape") setAberto(false);
    };
    document.addEventListener("mousedown", fora);
    document.addEventListener("keydown", tecla);
    return () => {
      document.removeEventListener("mousedown", fora);
      document.removeEventListener("keydown", tecla);
    };
  }, [aberto]);

  function abrir() {
    setR(rascunhoDe(periodo));
    setAberto(true);
  }

  function escolherPreset(id: PresetId) {
    if (id === "custom") {
      setR({ ...r, preset: id, ini: "", fim: "" });
      return;
    }
    const f = faixaDoPreset(id, r.incluirHoje);
    setR({ ...r, preset: id, ini: f.inicio ? hojeIso(f.inicio) : "", fim: f.fim ? hojeIso(f.fim) : "" });
  }

  function mudarIncluirHoje(v: boolean) {
    if (r.preset === "custom") {
      setR({ ...r, incluirHoje: v });
      return;
    }
    const f = faixaDoPreset(r.preset, v);
    setR({ ...r, incluirHoje: v, ini: f.inicio ? hojeIso(f.inicio) : "", fim: f.fim ? hojeIso(f.fim) : "" });
  }

  function aplicar() {
    let faixa: Faixa;
    let inicioCustom: Date | null = null;
    let fimCustom: Date | null = null;
    if (r.preset === "custom") {
      let ini = r.ini;
      let fim = r.fim;
      if (ini && fim && fim < ini) [ini, fim] = [fim, ini];
      inicioCustom = ini ? dataDeIso(ini, false) : null;
      fimCustom = ini ? dataDeIso(fim || ini, true) : null;
      faixa = { inicio: inicioCustom, fim: fimCustom };
    } else {
      faixa = faixaDoPreset(r.preset, r.incluirHoje);
    }
    aoAplicar({ preset: r.preset, incluirHoje: r.incluirHoje, faixa, rotulo: rotuloPeriodo(r.preset, r.incluirHoje, faixa.inicio, faixa.fim) });
    setAberto(false);
  }

  return (
    <div ref={raiz} className="relative">
      <button type="button" className="controle" onClick={abrir} disabled={desativado} aria-haspopup="dialog" aria-expanded={aberto}>
        <span className="material-symbols-outlined" style={{ fontSize: 18 }} aria-hidden>date_range</span>
        <span data-teste="periodo-rotulo">{periodo.rotulo}</span>
        <span className="material-symbols-outlined" style={{ fontSize: 18 }} aria-hidden>expand_more</span>
      </button>
      {aberto && (
        <div role="dialog" aria-label="Período" className="cartao absolute left-0 top-full z-30 mt-2 flex w-[min(22rem,calc(100vw-2rem))] flex-col gap-3 p-4">
          <label className="flex items-center gap-2 text-sm" htmlFor={idIncluir}>
            <input id={idIncluir} type="checkbox" checked={r.incluirHoje} onChange={(e) => mudarIncluirHoje(e.target.checked)} />
            Incluir hoje
          </label>
          <div className="flex flex-col gap-1">
            <label className="rotulo" htmlFor={idPreset}>Atalho</label>
            <select id={idPreset} className="controle" value={r.preset} onChange={(e) => escolherPreset(e.target.value as PresetId)}>
              {PRESETS.map((p) => (
                <option key={p.id} value={p.id}>{p.rotulo}</option>
              ))}
            </select>
          </div>
          <div className="grid grid-cols-2 gap-2">
            <label className="flex flex-col gap-1">
              <span className="rotulo">Data de início</span>
              <input type="date" className="controle" value={r.ini} onChange={(e) => setR({ ...r, preset: "custom", ini: e.target.value })} />
            </label>
            <label className="flex flex-col gap-1">
              <span className="rotulo">Data de término</span>
              <input type="date" className="controle" value={r.fim} onChange={(e) => setR({ ...r, preset: "custom", fim: e.target.value })} />
            </label>
          </div>
          <div className="flex justify-end gap-2">
            <button type="button" className="controle" onClick={() => setAberto(false)}>Cancelar</button>
            <button type="button" className="controle controle-primario" onClick={aplicar}>Aplicar</button>
          </div>
        </div>
      )}
    </div>
  );
}
