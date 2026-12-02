import { useEffect, useRef, useState } from "react";
import { Cartao, NUM, Selo, TD, TH, chamar, num, type Tom } from "./comum";

/**
 * Reprise de uma rodada real (bloco da página `motor_ativacoes`). Mesma API da tela antiga:
 * GET /api/motor/reprise/rodadas e POST /api/motor/reprise. O servidor só calcula: não lê nem grava
 * no banco e não envia nada. O bloco só aparece quando o servidor diz que há rodadas.
 */

interface Padrao {
  inicio: string;
  lotes: number[];
  pela_folga: boolean;
  intervalo_min: number;
  fila_sobe_segura: number;
  fila_sobe_pausa: number;
  base: string;
  corte_ia: number;
  atend_por_hora: number;
  teto_dia: number;
}
interface Rodada {
  dia: string;
  arquivo: string;
  enviados: number;
  foram_a_atendente: number;
}
interface Rodadas {
  ok?: boolean;
  configurada?: boolean;
  local?: boolean;
  rodadas?: Rodada[];
  padrao: Padrao;
}
interface Lado {
  enviados: number;
  primeiro_envio: string | null;
  ultimo_envio: string | null;
  pico: number;
  hora_do_pico: string;
  foram_a_atendente: number;
  min_fila_acima_de_30: number;
  espera_p50_min: number | null;
  espera_p90_min: number | null;
  sem_atendimento_no_fim: number;
}
interface Motor extends Lado {
  lotes: number;
  nao_enviados: number;
  min_segurando: number;
  min_pausado: number;
  fila_base: number;
}
interface Resposta {
  ok?: boolean;
  parametros: Padrao;
  motor: Motor;
  real: Lado;
  horas: { hora: number; atendentes: number; motor_enviados: number; motor_pico: number; real_enviados: number; real_pico: number }[];
  lotes: { n: number; inicio: string; fim: string; enviados: number; fila: number; atendentes: number }[];
  trechos: { estado: string; de: string; ate: string; minutos: number; motivo: string; causa: string }[];
  avisos: string[];
  serie: { de_min: number; motor: number[]; real: number[]; motor_envios: number[]; real_envios: number[] };
}

const ESTADO: Record<string, [string, Tom]> = { segurando: ["Segurando", "aviso"], pausado: ["Pausado", "ruim"] };
const COR_MOTOR = "var(--mtr-motor, #6366f1)";
const COR_REAL = "var(--mtr-real, #f59e0b)";

const hm = (minuto: number) => `${String(Math.floor(minuto / 60)).padStart(2, "0")}:${String(minuto % 60).padStart(2, "0")}`;
const minutos = (v: number | null) => (v == null ? "—" : `${num(v)} min`);

interface Form {
  rodada: string;
  inicio: string;
  lote1: string;
  lote2: string;
  lote3: string;
  tamanho: string;
  intervalo: string;
  segura: string;
  pausa: string;
  base: string;
  ia: string;
  atend: string;
  teto: string;
}

function formDoPadrao(p: Padrao, rodada: string): Form {
  return {
    rodada,
    inicio: p.inicio,
    lote1: String(p.lotes[0]),
    lote2: String(p.lotes[1]),
    lote3: String(p.lotes[2]),
    tamanho: p.pela_folga ? "folga" : "fixo",
    intervalo: String(p.intervalo_min),
    segura: String(p.fila_sobe_segura),
    pausa: String(p.fila_sobe_pausa),
    base: p.base,
    ia: String(Math.round(p.corte_ia * 100)),
    atend: String(p.atend_por_hora),
    teto: String(p.teto_dia),
  };
}

function parametros(f: Form) {
  return {
    inicio: f.inicio,
    lotes: [Number(f.lote1), Number(f.lote2), Number(f.lote3)],
    pela_folga: f.tamanho === "folga",
    intervalo_min: Number(f.intervalo),
    fila_sobe_segura: Number(f.segura),
    fila_sobe_pausa: Number(f.pausa),
    base: f.base,
    corte_ia: Number(f.ia) / 100,
    atend_por_hora: Number(f.atend),
    teto_dia: Number(f.teto),
  };
}

function escala(max: number) {
  const passo = [5, 10, 20, 25, 50, 100, 200, 500, 1000, 2000, 2500, 5000, 10000].find((v) => max / v <= 4) || 20000;
  return { passo, topo: Math.max(passo, Math.ceil(max / passo) * passo) };
}

function Grafico({ d, tocar }: { d: Resposta; tocar: number }) {
  const s = d.serie;
  const n = s.motor.length;
  const [filme, setFilme] = useState<number | null>(null);
  const [cursor, setCursor] = useState<number | null>(null);
  const [duracao, setDuracao] = useState("30");
  const quadro = useRef(0);
  const caixa = useRef<HTMLDivElement>(null);
  const [dica, setDica] = useState<{ i: number; esq: number; topo: number } | null>(null);

  const W = 900, E = 46, D = 14, T1 = 22, H1 = 120, VAO = 34, H2 = 190, B = 24;
  const T2 = T1 + H1 + VAO;
  const H = T2 + H2 + B;
  const acumular = (serie: number[]) => {
    let t = 0;
    return serie.map((v) => (t += v));
  };
  const envM = acumular(s.motor_envios);
  const envR = acumular(s.real_envios);
  const eE = escala(Math.max(10, envM[n - 1], envR[n - 1]));
  const eF = escala(Math.max(10, ...s.motor, ...s.real));
  const x = (i: number) => E + ((W - E - D) * i) / (n - 1);
  const yE = (v: number) => T1 + H1 * (1 - v / eE.topo);
  const yF = (v: number) => T2 + H2 * (1 - v / eF.topo);
  const linha = (serie: number[], y: (v: number) => number) => serie.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)} ${y(v).toFixed(1)}`).join("");
  const grade = (e: { passo: number; topo: number }, y: (v: number) => number) => {
    const itens = [];
    for (let v = 0; v <= e.topo; v += e.passo)
      itens.push(
        <g key={v}>
          <line x1={E} x2={W - D} y1={y(v)} y2={y(v)} stroke="var(--border)" strokeWidth="1" />
          <text x={E - 6} y={y(v) + 4} textAnchor="end" fontSize="11" fill="var(--text-muted)">
            {v.toLocaleString("pt-BR")}
          </text>
        </g>,
      );
    return itens;
  };
  const minutoDe = (h: string) => {
    const [a, b] = h.split(":").map(Number);
    return a * 60 + b - s.de_min;
  };
  const estados: string[] = new Array(n).fill("");
  d.trechos.forEach((t) => {
    for (let i = Math.max(0, minutoDe(t.de)); i < Math.min(n, minutoDe(t.ate)); i++) estados[i] = `${t.estado === "pausado" ? "pausado: " : "segurando: "}${t.causa}`;
  });
  const primeiro = s.motor_envios.findIndex((v) => v > 0);
  const total = envM[n - 1];
  const estadoEm = (i: number) => (s.motor_envios[i] > 0 ? "enviando" : estados[i] || (primeiro < 0 || i < primeiro ? "aguardando o início" : envM[i] >= total ? "envio do dia concluído" : "entre lotes"));
  const relogio = (i: number) => `${hm(i + s.de_min)} · motor enviou ${envM[i].toLocaleString("pt-BR")} de ${total.toLocaleString("pt-BR")} · fila ${s.motor[i]} · ${estadoEm(i)}`;

  const parar = () => {
    cancelAnimationFrame(quadro.current);
    setFilme(null);
  };
  const tocarFilme = () => {
    cancelAnimationFrame(quadro.current);
    setDica(null);
    const ms = Number(duracao || 30) * 1000;
    const inicio = performance.now();
    const passo = (agora: number) => {
      const i = Math.min(n - 1, Math.floor(((agora - inicio) / ms) * (n - 1)));
      if (i >= n - 1) {
        setFilme(null);
        return;
      }
      setFilme(i);
      quadro.current = requestAnimationFrame(passo);
    };
    setFilme(0);
    quadro.current = requestAnimationFrame(passo);
  };
  // Cada rodada refeita (clique em "Refazer a rodada") começa passando o dia como filme.
  useEffect(() => {
    if (tocar > 0) tocarFilme();
    return () => cancelAnimationFrame(quadro.current);
  }, [tocar]); // eslint-disable-line react-hooks/exhaustive-deps

  const tocando = filme !== null;
  const picos = (serie: number[], cor: string, acima: boolean) => {
    const v = Math.max(...serie);
    const i = serie.indexOf(v);
    const ancora = x(i) > W - 90 ? "end" : "start";
    return (
      <g>
        <circle cx={x(i)} cy={yF(v)} r="4" fill={cor} stroke="var(--bg-card)" strokeWidth="2" />
        <text x={x(i) + (ancora === "end" ? -8 : 8)} y={yF(v) + (acima ? -6 : 14)} textAnchor={ancora} fontSize="12" fontWeight="600" fill="var(--text-primary)">
          {`${v} às ${hm(i + s.de_min)}`}
        </text>
      </g>
    );
  };
  const maxM = Math.max(...s.motor);
  const maxR = Math.max(...s.real);
  const cursorI = tocando ? filme : cursor;
  const horas = [];
  for (let h = 8; h <= 22; h += 2)
    horas.push(
      <text key={h} x={x(h * 60 - s.de_min)} y={H - 6} textAnchor="middle" fontSize="11" fill="var(--text-muted)">
        {h}h
      </text>,
    );

  return (
    <div>
      <div className="flex flex-wrap items-end justify-between gap-2 mb-2">
        <div className="flex flex-wrap items-center gap-3">
          <h4 className="text-sm font-bold">Envios e fila ao longo do dia</h4>
          <button type="button" className="controle text-xs" onClick={() => (tocando ? parar() : tocarFilme())}>
            {tocando ? "■ Mostrar tudo" : "▶ Assistir de novo"}
          </button>
          <label className="text-xs normal-case">
            Duração{" "}
            <select className="controle" value={duracao} onChange={(e) => setDuracao(e.target.value)}>
              <option value="15">15 s</option>
              <option value="30">30 s</option>
              <option value="60">1 min</option>
              <option value="120">2 min</option>
            </select>
          </label>
        </div>
        <div className="flex flex-wrap gap-3 text-xs" style={{ color: "var(--text-muted)" }}>
          <span><span className="inline-block w-3 h-2 mr-1 rounded-sm" style={{ background: COR_MOTOR }} />Motor (reprise)</span>
          <span><span className="inline-block w-3 h-2 mr-1 rounded-sm" style={{ background: COR_REAL }} />Dia real</span>
          <span><span className="inline-block mr-1" style={{ background: "var(--text-muted)", width: 2, height: 10 }} />Início de lote do motor</span>
        </div>
      </div>
      <div className="text-sm font-semibold tabular-nums mb-1" style={{ minHeight: "1.3em" }} data-relogio>
        {tocando ? relogio(filme) : ""}
      </div>
      <div ref={caixa} className="relative">
        <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label="Envios acumulados e conversas esperando atendente ao longo do dia: motor e dia real" className="w-full h-auto">
          <defs>
            <clipPath id="mtr-corte">
              <rect x="0" y="0" width={tocando ? x(filme) : W} height={H} />
            </clipPath>
          </defs>
          {grade(eE, yE)}
          {grade(eF, yF)}
          <text x={E} y={T1 - 8} fontSize="12" fontWeight="600" fill="var(--text-primary)">Envios acumulados</text>
          <text x={E} y={T2 - 8} fontSize="12" fontWeight="600" fill="var(--text-primary)">Conversas esperando atendente</text>
          {horas}
          <g clipPath="url(#mtr-corte)">
            {d.lotes.map((l) => {
              const i = minutoDe(l.inicio);
              return i >= 0 && i < n ? <line key={l.n} x1={x(i)} x2={x(i)} y1={T2 + H2} y2={T2 + H2 - 9} stroke="var(--text-muted)" strokeWidth="2" /> : null;
            })}
            <path d={linha(envR, yE)} fill="none" stroke={COR_REAL} strokeWidth="2" strokeLinejoin="round" />
            <path d={linha(envM, yE)} fill="none" stroke={COR_MOTOR} strokeWidth="2" strokeLinejoin="round" />
            <path d={linha(s.real, yF)} fill="none" stroke={COR_REAL} strokeWidth="2" strokeLinejoin="round" />
            <path d={linha(s.motor, yF)} fill="none" stroke={COR_MOTOR} strokeWidth="2" strokeLinejoin="round" />
            {picos(s.real, COR_REAL, true)}
            {picos(s.motor, COR_MOTOR, maxM < maxR * 0.85 || maxM > maxR)}
          </g>
          {cursorI != null && <line x1={x(cursorI)} x2={x(cursorI)} y1={T1} y2={T2 + H2} stroke="var(--text-muted)" strokeWidth="1" />}
          <rect
            data-alvo
            x={E}
            y={T1}
            width={W - E - D}
            height={T2 + H2 - T1}
            fill="transparent"
            onMouseMove={(ev) => {
              if (tocando) return;
              const r = ev.currentTarget.getBoundingClientRect();
              const i = Math.max(0, Math.min(n - 1, Math.round(((ev.clientX - r.left) / (r.width || 1)) * (n - 1))));
              const pai = caixa.current?.getBoundingClientRect();
              setCursor(i);
              setDica({ i, esq: ev.clientX - (pai?.left ?? 0), topo: Math.max(0, ev.clientY - (pai?.top ?? 0) - 30) });
            }}
            onMouseLeave={() => {
              if (tocando) return;
              setCursor(null);
              setDica(null);
            }}
          />
        </svg>
        {dica && !tocando && (
          <div
            data-dica
            className="absolute pointer-events-none rounded-xl border px-2.5 py-1.5 text-xs leading-relaxed whitespace-nowrap shadow-lg"
            style={{ left: dica.esq + 12, top: dica.topo, background: "var(--bg-main, var(--bg-card))", borderColor: "var(--border)" }}
          >
            <strong>{hm(dica.i + s.de_min)}</strong>
            <br />
            Motor: {envM[dica.i].toLocaleString("pt-BR")} envios · fila {s.motor[dica.i]}
            <br />
            Dia real: {envR[dica.i].toLocaleString("pt-BR")} envios · fila {s.real[dica.i]}
          </div>
        )}
      </div>
      <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
        O dia real passa pelo mesmo modelo de fila do motor (equipe e conversas de fundo do dia), para comparar igual com igual.
      </p>
    </div>
  );
}

function Campo({ rotulo, id, children, largo }: { rotulo: string; id: string; children: React.ReactNode; largo?: boolean }) {
  return (
    <div className={largo ? "col-span-2" : undefined}>
      <label htmlFor={id} className="text-[11px] uppercase tracking-wider block mb-1" style={{ color: "var(--text-muted)" }}>
        {rotulo}
      </label>
      {children}
    </div>
  );
}

export function Reprise() {
  const [rodadas, setRodadas] = useState<Rodadas | null>(null);
  const [padrao, setPadrao] = useState<Padrao | null>(null);
  const [f, setF] = useState<Form | null>(null);
  const [d, setD] = useState<Resposta | null>(null);
  const [estado, setEstado] = useState("");
  const [rodando, setRodando] = useState(false);
  const [tocar, setTocar] = useState(0);
  const iniciou = useRef(false);

  async function rodar(form: Form, filme: boolean) {
    setRodando(true);
    setEstado("Refazendo a rodada…");
    try {
      const r = await chamar<Resposta>("/api/motor/reprise", { method: "POST", corpo: { arquivo: form.rodada, parametros: parametros(form) } }, "Não consegui refazer a rodada.");
      setD(r);
      // A tela mostra o que a conta usou de fato (o início, por exemplo, fica entre 9h e 10h).
      setF((a) => (a ? { ...a, inicio: r.parametros.inicio } : a));
      if (filme) setTocar((t) => t + 1);
      setEstado("");
    } catch (e) {
      setEstado(e instanceof Error && e.message ? e.message : "Não consegui refazer a rodada.");
    } finally {
      setRodando(false);
    }
  }

  useEffect(() => {
    if (iniciou.current) return;
    iniciou.current = true;
    (async () => {
      try {
        const r = await chamar<Rodadas>("/api/motor/reprise/rodadas");
        if (!r.configurada || !(r.rodadas || []).length) return;
        const form = formDoPadrao(r.padrao, r.rodadas![0].arquivo);
        setRodadas(r);
        setPadrao(r.padrao);
        setF(form);
        void rodar(form, false);
      } catch {
        /* sem reprise: o bloco fica escondido */
      }
    })();
  }, []);

  if (!rodadas || !f || !padrao) return null;
  const set = (k: keyof Form) => (e: { target: { value: string } }) => setF({ ...f, [k]: e.target.value });
  const m = d?.motor;
  const r = d?.real;

  return (
    <section className="cartao p-5 flex flex-col gap-4" aria-label="Reprise de uma rodada real">
      <div>
        <h3 className="text-lg font-bold">Reprise de uma rodada real</h3>
        <p className="text-sm max-w-3xl" style={{ color: "var(--text-muted)" }}>
          O motor refaz um dia que já aconteceu: mesmos alunos, na mesma ordem, com a mesma equipe e as mesmas conversas de fundo, mas começando cedo e dosando pela fila. Nenhuma mensagem é enviada e o CRM não é chamado.
        </p>
      </div>
      {rodadas.local && (
        <div className="rounded-xl p-3 text-sm" style={{ background: "rgba(245,158,11,.12)", border: "1px solid rgba(245,158,11,.45)" }}>
          Ambiente local: o CRM não consegue entregar aqui o webhook de respostas (precisaria de um endereço público). Resposta de aluno ao vivo não aparece neste ambiente; a reprise cobre isso com o histórico da rodada.
        </div>
      )}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        <Campo rotulo="Rodada" id="mtr-rodada" largo>
          <select id="mtr-rodada" className="controle w-full" value={f.rodada} onChange={set("rodada")}>
            {(rodadas.rodadas || []).map((x) => {
              const [a, mm, dd] = String(x.dia).split("-");
              return (
                <option key={x.arquivo} value={x.arquivo}>
                  {`${dd}/${mm}/${a} · ${num(x.enviados)} envios · ${num(x.foram_a_atendente)} foram a atendente`}
                </option>
              );
            })}
          </select>
        </Campo>
        <Campo rotulo="Início (9h às 10h)" id="mtr-inicio">
          <input id="mtr-inicio" type="time" min="09:00" max="10:00" step="300" className="controle w-full" value={f.inicio} onChange={set("inicio")} />
        </Campo>
        <Campo rotulo="Lotes: 1º, 2º e demais" id="mtr-lote1" largo>
          <div className="grid grid-cols-3 gap-2">
            <input id="mtr-lote1" type="number" min="50" step="50" aria-label="1º lote" className="controle w-full" value={f.lote1} onChange={set("lote1")} />
            <input type="number" min="50" step="50" aria-label="2º lote" className="controle w-full" value={f.lote2} onChange={set("lote2")} />
            <input type="number" min="50" step="50" aria-label="Demais lotes" className="controle w-full" value={f.lote3} onChange={set("lote3")} />
          </div>
        </Campo>
        <Campo rotulo="Tamanho do lote" id="mtr-tamanho">
          <select id="mtr-tamanho" className="controle w-full" value={f.tamanho} onChange={set("tamanho")}>
            <option value="fixo">Como acima</option>
            <option value="folga">Pela folga da equipe</option>
          </select>
        </Campo>
        <Campo rotulo="Entre lotes (min)" id="mtr-intervalo">
          <input id="mtr-intervalo" type="number" min="1" max="240" className="controle w-full" value={f.intervalo} onChange={set("intervalo")} />
        </Campo>
        <Campo rotulo="Segura com fila +" id="mtr-segura">
          <input id="mtr-segura" type="number" min="1" className="controle w-full" value={f.segura} onChange={set("segura")} />
        </Campo>
        <Campo rotulo="Pausa com fila +" id="mtr-pausa">
          <input id="mtr-pausa" type="number" min="1" className="controle w-full" value={f.pausa} onChange={set("pausa")} />
        </Campo>
        <Campo rotulo="Base da trava" id="mtr-base">
          <select id="mtr-base" className="controle w-full" value={f.base} onChange={set("base")}>
            <option value="dia">Antes do 1º lote do dia</option>
            <option value="lote">Último lote (2 h)</option>
          </select>
        </Campo>
        <Campo rotulo={`IA segura a mais: ${f.ia}%`} id="mtr-ia">
          <input id="mtr-ia" type="range" min="0" max="40" step="1" className="w-full" value={f.ia} onChange={set("ia")} />
        </Campo>
        <Campo rotulo="Atendimentos por atendente/h" id="mtr-atend">
          <input id="mtr-atend" type="number" min="0.5" max="30" step="0.1" className="controle w-full" value={f.atend} onChange={set("atend")} />
        </Campo>
        <Campo rotulo="Teto do dia (0 = tudo)" id="mtr-teto">
          <input id="mtr-teto" type="number" min="0" step="500" className="controle w-full" value={f.teto} onChange={set("teto")} />
        </Campo>
      </div>
      <div className="flex flex-wrap items-center gap-2">
        <button
          type="button"
          className="controle controle-primario"
          disabled={rodando}
          onClick={() => {
            document.getElementById("mtr-filme")?.scrollIntoView?.({ block: "start" });
            void rodar(f, true);
          }}
        >
          Refazer a rodada
        </button>
        <button
          type="button"
          className="controle"
          onClick={() => {
            const novo = formDoPadrao(padrao, f.rodada);
            setF(novo);
            void rodar(novo, false);
          }}
        >
          Voltar ao padrão
        </button>
        {estado && (
          <span className="text-xs" style={{ color: "var(--text-muted)" }} role="status">
            {estado}
          </span>
        )}
      </div>
      {d && m && r && (
        <div className="flex flex-col gap-4">
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            <Cartao id="lotes" rotulo="Lotes do motor" valor={num(m.lotes)} sub={`${num(m.enviados)} envios${m.nao_enviados ? ` · ${num(m.nao_enviados)} não enviados` : ""}`} />
            <Cartao id="fim" rotulo="Último envio" valor={m.ultimo_envio || "—"} sub={`começou às ${m.primeiro_envio || "—"} · real: ${r.primeiro_envio} às ${r.ultimo_envio}`} />
            <Cartao id="pico" rotulo="Pico da fila" valor={num(m.pico)} sub={`às ${m.hora_do_pico} · real: ${num(r.pico)} às ${r.hora_do_pico}`} />
            <Cartao id="seg" rotulo="Segurando · pausado" valor={`${num(m.min_segurando)} · ${num(m.min_pausado)} min`} sub={`fila antes do 1º lote: ${num(m.fila_base)}`} />
          </div>
          <span id="mtr-filme" />
          <Grafico d={d} tocar={tocar} />
          <div className="grid md:grid-cols-2 gap-5">
            <div className="overflow-x-auto">
              <h4 className="text-sm font-bold mb-1">Motor e dia real</h4>
              <table className="w-full text-[13px]">
                <thead>
                  <tr>
                    <th className={TH} />
                    <th className={`${TH} ${NUM}`}>Motor</th>
                    <th className={`${TH} ${NUM}`}>Dia real</th>
                  </tr>
                </thead>
                <tbody>
                  {(
                    [
                      ["Envios", num(m.enviados), num(r.enviados)],
                      ["Primeiro e último envio", `${m.primeiro_envio || "—"} às ${m.ultimo_envio || "—"}`, `${r.primeiro_envio} às ${r.ultimo_envio}`],
                      ["Foram a atendente", num(m.foram_a_atendente), num(r.foram_a_atendente)],
                      ["Pico da fila", `${num(m.pico)} às ${m.hora_do_pico}`, `${num(r.pico)} às ${r.hora_do_pico}`],
                      ["Minutos com fila acima de 30", num(m.min_fila_acima_de_30), num(r.min_fila_acima_de_30)],
                      ["Espera pelo atendente (mediana)", minutos(m.espera_p50_min), minutos(r.espera_p50_min)],
                      ["Espera pelo atendente (9 em cada 10)", `até ${minutos(m.espera_p90_min)}`, `até ${minutos(r.espera_p90_min)}`],
                      ["Sem atendimento no fim do dia", num(m.sem_atendimento_no_fim), num(r.sem_atendimento_no_fim)],
                      ["Lotes", num(m.lotes), "—"],
                      ["Minutos segurando", num(m.min_segurando), "—"],
                      ["Minutos pausado", num(m.min_pausado), "—"],
                      ["Não enviados no dia", num(m.nao_enviados), "0"],
                    ] as string[][]
                  ).map((l) => (
                    <tr key={l[0]}>
                      <td className={TD}>{l[0]}</td>
                      <td className={`${TD} ${NUM}`}>{l[1]}</td>
                      <td className={`${TD} ${NUM}`}>{l[2]}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="overflow-x-auto">
              <h4 className="text-sm font-bold mb-1">Fila por hora</h4>
              <table className="w-full text-[13px]">
                <thead>
                  <tr>
                    <th className={TH}>Hora</th>
                    <th className={`${TH} ${NUM}`}>Atendentes</th>
                    <th className={`${TH} ${NUM}`}>Envios motor</th>
                    <th className={`${TH} ${NUM}`}>Pico motor</th>
                    <th className={`${TH} ${NUM}`}>Envios real</th>
                    <th className={`${TH} ${NUM}`}>Pico real</th>
                  </tr>
                </thead>
                <tbody>
                  {d.horas.map((h) => (
                    <tr key={h.hora}>
                      <td className={TD}>{h.hora}h</td>
                      <td className={`${TD} ${NUM}`}>{num(h.atendentes)}</td>
                      <td className={`${TD} ${NUM}`}>{h.motor_enviados ? num(h.motor_enviados) : "—"}</td>
                      <td className={`${TD} ${NUM}`}>{num(h.motor_pico)}</td>
                      <td className={`${TD} ${NUM}`}>{h.real_enviados ? num(h.real_enviados) : "—"}</td>
                      <td className={`${TD} ${NUM}`}>{num(h.real_pico)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
          <div className="grid md:grid-cols-2 gap-5">
            <div className="overflow-x-auto">
              <h4 className="text-sm font-bold mb-1">Lotes</h4>
              <table className="w-full text-[13px]">
                <thead>
                  <tr>
                    <th className={TH}>Lote</th>
                    <th className={TH}>Envio</th>
                    <th className={`${TH} ${NUM}`}>Tamanho</th>
                    <th className={`${TH} ${NUM}`}>Fila</th>
                    <th className={`${TH} ${NUM}`}>Atendentes</th>
                  </tr>
                </thead>
                <tbody>
                  {d.lotes.length ? (
                    d.lotes.map((l) => (
                      <tr key={l.n}>
                        <td className={TD}>{l.n}</td>
                        <td className={`${TD} whitespace-nowrap`}>{`${l.inicio} às ${l.fim}`}</td>
                        <td className={`${TD} ${NUM}`}>{num(l.enviados)}</td>
                        <td className={`${TD} ${NUM}`}>{num(l.fila)}</td>
                        <td className={`${TD} ${NUM}`}>{num(l.atendentes)}</td>
                      </tr>
                    ))
                  ) : (
                    <tr>
                      <td className={TD} colSpan={5}>
                        Nenhum lote saiu.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
            <div className="overflow-x-auto">
              <h4 className="text-sm font-bold mb-1">Quando o motor segurou ou pausou</h4>
              {!d.trechos.length && (
                <p className="text-sm" style={{ color: "var(--text-muted)" }}>
                  Não precisou segurar nem pausar.
                </p>
              )}
              <table className="w-full text-[13px]">
                <thead>
                  <tr>
                    <th className={TH}>Período</th>
                    <th className={`${TH} ${NUM}`}>Min</th>
                    <th className={TH}>Estado</th>
                    <th className={TH}>Motivo</th>
                  </tr>
                </thead>
                <tbody>
                  {d.trechos.map((t, i) => {
                    const [rotulo, tom] = ESTADO[t.estado] || [t.estado, "neutro" as Tom];
                    return (
                      <tr key={i}>
                        <td className={`${TD} whitespace-nowrap`}>{`${t.de} às ${t.ate}`}</td>
                        <td className={`${TD} ${NUM}`}>{num(t.minutos)}</td>
                        <td className={`${TD} whitespace-nowrap`}>
                          <Selo tom={tom}>{rotulo}</Selo>
                        </td>
                        <td className={TD} title={t.motivo}>
                          {t.causa}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
          <div className="text-xs flex flex-col gap-1" style={{ color: "var(--text-muted)" }}>
            {d.avisos.map((a, i) => (
              <p key={i}>{a}</p>
            ))}
          </div>
        </div>
      )}
    </section>
  );
}
