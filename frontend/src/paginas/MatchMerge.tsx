import { useEffect, useRef, useState } from "react";
import { ErroApi, api, navegador } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import {
  CONFIRMA_LIMPAR,
  FILTROS_ACAO,
  INTERVALO_EXECUCAO_MS,
  INTERVALO_PROCESSAMENTO_MS,
  TEMPO_BARRA_UPLOAD_MS,
  lerLimite,
  numero,
  semHora,
  textoConfirmaExecucao,
  textoCorte,
  type DataCorte,
  type InfoArquivos,
  type Logs,
  type Nivel,
  type Previa,
  type Status,
  type StatusExec,
  type Tipo,
} from "./match-merge/base";
import { TabelaPrevia } from "./match-merge/Previa";

/**
 * Match & Merge / Upload Comercial (página `match_merge`). Mesmas rotas, confirmações e intervalos
 * da tela antiga (templates/partials/_match_merge.html + static/js/match_merge.js).
 * GRAVA NO BWIPO (CRM comercial, único destino): "Processar" lê o Bwipo e monta a prévia; "Executar" grava.
 *
 * - Ao abrir: GET upload-info, GET status, GET data-corte; se o pipeline roda, segue o andamento;
 *   se há resultado, GET preview.
 * - Processar: POST process {nivel}; depois, a cada 1,5 s, GET logs?since e GET status até parar.
 * - Executar (confirmação): POST execute {filtro, limit}; GET exec-status?since logo em seguida e a cada 1 s.
 *   Limite vazio = sem limite; 0, negativo ou texto é recusado aqui (e pelo servidor, com 400).
 * - Sair da tela só para a leitura do andamento; o que já foi enviado continua no servidor.
 */

interface Barra {
  largura: number;
  msg: string;
  cor: "neutro" | "ok" | "erro";
  visivel: boolean;
}
interface Texto {
  texto: string;
  erro: boolean;
}
const VAZIO: Texto = { texto: "", erro: false };
const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : String(e));
/** Erro de resposta do servidor: a antiga mostrava só o texto dele; falha de rede: "Erro: ...". */
const textoDoErro = (e: unknown): Texto => ({ texto: e instanceof ErroApi ? e.message : `Erro: ${mensagemDe(e)}`, erro: true });
const COR_BARRA: Record<Barra["cor"], string> = { neutro: "var(--primary)", ok: "var(--positivo)", erro: "var(--negativo)" };

function Zona({ tipo, titulo, cor, ocupada, aoEscolher }: {
  tipo: Tipo;
  titulo: string;
  cor: string;
  ocupada: boolean;
  aoEscolher: (arquivos: File[], tipo: Tipo) => void;
}) {
  const entrada = useRef<HTMLInputElement>(null);
  const [sobre, setSobre] = useState(false);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Escolher arquivos: ${titulo}`}
      aria-disabled={ocupada}
      className="rounded-xl text-center cursor-pointer p-5"
      style={{ border: `2px dashed ${sobre ? cor : "var(--border)"}`, background: sobre ? "var(--bg-elevated)" : "transparent", opacity: ocupada ? 0.6 : 1 }}
      onClick={() => entrada.current?.click()}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          entrada.current?.click();
        }
      }}
      onDragOver={(e) => {
        e.preventDefault();
        setSobre(true);
      }}
      onDragLeave={() => setSobre(false)}
      onDrop={(e) => {
        e.preventDefault();
        setSobre(false);
        aoEscolher(Array.from(e.dataTransfer.files), tipo);
      }}
    >
      <input
        ref={entrada}
        type="file"
        hidden
        multiple
        accept=".xlsx,.xlsm"
        aria-label={`Arquivos ${titulo}`}
        onClick={(e) => e.stopPropagation()}
        onChange={(e) => {
          const f = Array.from(e.target.files ?? []);
          e.target.value = "";
          aoEscolher(f, tipo);
        }}
      />
      <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
        Arraste arquivos <strong style={{ color: cor }}>.xlsm / .xlsx</strong> ou clique para escolher
      </p>
      <p className="text-[10px] mt-1" style={{ color: "var(--text-muted)" }}>Vários arquivos (um por polo)</p>
    </div>
  );
}

function Numero({ rotulo, valor, cor }: { rotulo: string; valor: number | undefined; cor?: string }) {
  return (
    <div className="cartao p-4">
      <p className="rotulo">{rotulo}</p>
      <p className="text-xl font-bold mt-1" style={cor ? { color: cor } : undefined}>{numero(valor)}</p>
    </div>
  );
}

export function MatchMerge() {
  const [nivel, setNivel] = useState<Nivel>("grad");
  const [corte, setCorte] = useState<{ texto: string; destaque: boolean } | null>(null);
  const [arquivos, setArquivos] = useState<InfoArquivos | null>(null);
  const [barras, setBarras] = useState<Partial<Record<Tipo, Barra>>>({});
  const [enviandoTipo, setEnviandoTipo] = useState<Partial<Record<Tipo, boolean>>>({});
  const [statusProc, setStatusProc] = useState<Texto>(VAZIO);
  const [processando, setProcessando] = useState(false);
  const [pollProc, setPollProc] = useState(false);
  const [limpando, setLimpando] = useState(false);
  const [previa, setPrevia] = useState<Previa | null>(null);
  const [filtroAcao, setFiltroAcao] = useState("");
  const [filtroExec, setFiltroExec] = useState("");
  const [limite, setLimite] = useState("");
  const [statusExec, setStatusExec] = useState<Texto>(VAZIO);
  const [executando, setExecutando] = useState(false);
  const [pollExec, setPollExec] = useState(false);
  const [log, setLog] = useState("");
  const [erros, setErros] = useState<Record<string, string>>({});
  const [aviso, setAviso] = useState<Aviso | null>(null);

  const vivo = useRef(true);
  const paginaRef = useRef(1);
  const filtroRef = useRef("");
  const nivelRef = useRef<Nivel>("grad");
  const sinceProc = useRef(0);
  const sinceExec = useRef(0);
  const rodandoProc = useRef(false);
  const rodandoExec = useRef(false);
  const emVoo = useRef(new Set<string>());
  const timersBarra = useRef<Partial<Record<Tipo, ReturnType<typeof setTimeout>>>>({});
  const caixaLog = useRef<HTMLPreElement>(null);

  nivelRef.current = nivel;
  filtroRef.current = filtroAcao;

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  useEffect(() => {
    if (caixaLog.current) caixaLog.current.scrollTop = caixaLog.current.scrollHeight;
  }, [log]);

  const erro = (chave: string, e: unknown) => setErros((a) => ({ ...a, [chave]: mensagemDe(e) }));
  const semErro = (chave: string) => setErros((a) => (chave in a ? Object.fromEntries(Object.entries(a).filter(([k]) => k !== chave)) : a));
  const anexar = (linhas: string[]) => setLog((l) => `${l}${linhas.join("\n")}\n`);

  /** Garante um envio de cada vez por ação (o botão também fica travado na tela). */
  async function umPorVez(chave: string, fn: () => Promise<void>) {
    if (emVoo.current.has(chave)) return;
    emVoo.current.add(chave);
    try {
      await fn();
    } finally {
      emVoo.current.delete(chave);
    }
  }

  // ── Leituras ────────────────────────────────────────────────────────────

  async function atualizarArquivos() {
    try {
      const d = await api<InfoArquivos>("/api/match-merge/upload-info");
      if (!vivo.current) return;
      setArquivos(d);
      semErro("arquivos");
    } catch (e) {
      if (vivo.current) erro("arquivos", e);
    }
  }

  async function carregarCorte() {
    try {
      const d = await api<DataCorte>("/api/match-merge/data-corte");
      if (!vivo.current || !d.ok) return;
      setCorte({ texto: textoCorte(d), destaque: !!d.override_ativo });
      semErro("corte");
    } catch (e) {
      if (vivo.current) erro("corte", e);
    }
  }

  async function carregarPrevia(pagina: number, filtro: string) {
    try {
      const d = await api<Previa>(`/api/match-merge/preview?page=${pagina}&per_page=100&filtro=${filtro}`);
      if (!vivo.current || d.error || d.running) return;
      setPrevia(d);
      semErro("previa");
    } catch (e) {
      if (vivo.current) erro("previa", e);
    }
  }

  async function verificarStatus() {
    try {
      const d = await api<Status>("/api/match-merge/status");
      if (!vivo.current) return;
      if (d.running) {
        setStatusProc({ texto: "Pipeline em execução...", erro: false });
        setProcessando(true);
        rodandoProc.current = true;
        setPollProc(true);
      } else if (d.has_result) {
        void carregarPrevia(paginaRef.current, filtroRef.current);
      }
    } catch (e) {
      if (vivo.current) erro("andamento", e);
    }
  }

  useEffect(() => {
    vivo.current = true;
    void atualizarArquivos();
    void verificarStatus();
    void carregarCorte();
    const timers = timersBarra.current;
    return () => {
      vivo.current = false;
      for (const t of Object.values(timers)) if (t) clearTimeout(t);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // ── Upload ──────────────────────────────────────────────────────────────

  function pintarBarra(tipo: Tipo, b: Barra) {
    setBarras((a) => ({ ...a, [tipo]: b }));
  }
  function esconderBarraDepois(tipo: Tipo) {
    const t = timersBarra.current[tipo];
    if (t) clearTimeout(t);
    timersBarra.current[tipo] = setTimeout(
      () => setBarras((a) => (a[tipo] ? { ...a, [tipo]: { ...a[tipo]!, visivel: false } } : a)),
      TEMPO_BARRA_UPLOAD_MS,
    );
  }

  async function enviar(files: File[], tipo: Tipo) {
    if (!files.length) return;
    await umPorVez(`upload-${tipo}`, async () => {
      const fd = new FormData();
      for (const f of files) fd.append("files", f);
      fd.append("tipo", tipo);
      fd.append("nivel", nivelRef.current);
      setEnviandoTipo((a) => ({ ...a, [tipo]: true }));
      const t0 = timersBarra.current[tipo];
      if (t0) clearTimeout(t0);
      pintarBarra(tipo, { largura: 30, msg: `Enviando ${files.length} arquivo(s)...`, cor: "neutro", visivel: true });
      try {
        const d = await api<{ ok?: boolean; saved?: number; error?: string }>("/api/match-merge/upload", { method: "POST", body: fd });
        if (!vivo.current) return;
        const msg = d.ok ? `${d.saved} arquivo(s) enviado(s)` : d.error || "Erro";
        pintarBarra(tipo, { largura: 100, msg, cor: d.ok ? "ok" : "erro", visivel: true });
        if (d.ok) setAviso({ tipo: "sucesso", texto: msg });
        esconderBarraDepois(tipo);
        void atualizarArquivos();
      } catch (e) {
        if (!vivo.current) return;
        if (e instanceof ErroApi) {
          // A antiga mostrava o texto do servidor, escondia a barra em 3 s e relia a lista.
          pintarBarra(tipo, { largura: 100, msg: e.message, cor: "erro", visivel: true });
          esconderBarraDepois(tipo);
          void atualizarArquivos();
        } else {
          pintarBarra(tipo, { largura: 0, msg: "Erro no upload", cor: "erro", visivel: true });
        }
      } finally {
        if (vivo.current) setEnviandoTipo((a) => ({ ...a, [tipo]: false }));
      }
    });
  }

  async function limpar() {
    if (!window.confirm(CONFIRMA_LIMPAR)) return;
    await umPorVez("limpar", async () => {
      setLimpando(true);
      try {
        await api("/api/match-merge/clear-uploads", { method: "POST" });
        if (!vivo.current) return;
        void atualizarArquivos();
        setPrevia(null);
        setLog("");
        setStatusProc(VAZIO);
        semErro("limpar");
      } catch (e) {
        if (vivo.current) erro("limpar", e);
      } finally {
        if (vivo.current) setLimpando(false);
      }
    });
  }

  // ── Processar ───────────────────────────────────────────────────────────

  async function processar() {
    await umPorVez("processar", async () => {
      setProcessando(true);
      setStatusProc({ texto: "Iniciando...", erro: false });
      setLog("");
      setPrevia(null);
      sinceProc.current = 0;
      try {
        await api("/api/match-merge/process", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ nivel }),
        });
        if (!vivo.current) return;
        setStatusProc({ texto: "Pipeline em execução...", erro: false });
        rodandoProc.current = true;
        setPollProc(true);
      } catch (e) {
        if (!vivo.current) return;
        setStatusProc(textoDoErro(e));
        setProcessando(false);
      }
    });
  }

  function lerAndamento() {
    api<Logs>(`/api/match-merge/logs?since=${sinceProc.current}`)
      .then((d) => {
        if (!vivo.current) return;
        if (d.lines && d.lines.length) {
          anexar(d.lines);
          sinceProc.current = d.total ?? 0;
        }
        semErro("andamento");
      })
      .catch((e) => vivo.current && erro("andamento", e));
    api<Status>("/api/match-merge/status")
      .then((d) => {
        if (!vivo.current || d.running || !rodandoProc.current) return;
        rodandoProc.current = false;
        setPollProc(false);
        setProcessando(false);
        if (d.has_result) {
          setStatusProc({ texto: "Concluído!", erro: false });
          setAviso({ tipo: "sucesso", texto: "Pipeline concluído." });
          void carregarPrevia(paginaRef.current, filtroRef.current);
        } else {
          setStatusProc({ texto: "Erro no pipeline.", erro: true });
        }
      })
      .catch((e) => vivo.current && erro("andamento", e));
  }
  const lerAndamentoRef = useRef(lerAndamento);
  lerAndamentoRef.current = lerAndamento;
  useEffect(() => {
    if (!pollProc) return;
    const id = setInterval(() => lerAndamentoRef.current(), INTERVALO_PROCESSAMENTO_MS);
    return () => clearInterval(id);
  }, [pollProc]);

  // ── Prévia ──────────────────────────────────────────────────────────────

  function trocarFiltro(v: string) {
    setFiltroAcao(v);
    filtroRef.current = v;
    void carregarPrevia(paginaRef.current, v);
  }
  function anterior() {
    if (paginaRef.current > 1) {
      paginaRef.current -= 1;
      void carregarPrevia(paginaRef.current, filtroRef.current);
    }
  }
  function proxima() {
    paginaRef.current += 1;
    void carregarPrevia(paginaRef.current, filtroRef.current);
  }
  function exportar() {
    navegador.irPara(`/api/match-merge/preview/export?filtro=${filtroRef.current}`);
  }

  // ── Executar ────────────────────────────────────────────────────────────

  async function executar() {
    const { limite: lim, erro: erroLimite } = lerLimite(limite);
    if (erroLimite) {
      setStatusExec({ texto: erroLimite, erro: true });
      return;
    }
    if (!window.confirm(textoConfirmaExecucao(filtroExec, lim))) return;
    await umPorVez("executar", async () => {
      setExecutando(true);
      setStatusExec({ texto: "Iniciando...", erro: false });
      setLog("");
      sinceExec.current = 0;
      try {
        const d = await api<{ total?: number }>("/api/match-merge/execute", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ filtro: filtroExec, limit: lim }),
        });
        if (!vivo.current) return;
        setStatusExec({ texto: `Executando ${d.total} ações — o log abaixo atualiza a cada pessoa`, erro: false });
        rodandoExec.current = true;
        setPollExec(true);
        lerExecucao();
      } catch (e) {
        if (!vivo.current) return;
        setStatusExec(textoDoErro(e));
        setExecutando(false);
      }
    });
  }

  function lerExecucao() {
    api<StatusExec>(`/api/match-merge/exec-status?since=${sinceExec.current}`)
      .then((d) => {
        if (!vivo.current || !rodandoExec.current) return;
        if (d.lines && d.lines.length) {
          anexar(d.lines);
          sinceExec.current = d.total ?? 0;
          if (d.running) setStatusExec({ texto: semHora(d.lines[d.lines.length - 1] || ""), erro: false });
        }
        semErro("execucao");
        if (!d.running) {
          rodandoExec.current = false;
          setPollExec(false);
          setExecutando(false);
          const r = d.result || {};
          if (r.error) {
            setStatusExec({ texto: `Erro: ${r.error}`, erro: true });
          } else {
            const texto = `Concluído: ${r.ok || 0} OK, ${r.erro || 0} erros, ${r.skip || 0} ignorados`;
            setStatusExec({ texto, erro: false });
            setAviso({ tipo: "sucesso", texto });
          }
        }
      })
      .catch((e) => vivo.current && erro("execucao", e)); // a leitura segue; a execução continua no servidor
  }
  const lerExecucaoRef = useRef(lerExecucao);
  lerExecucaoRef.current = lerExecucao;
  useEffect(() => {
    if (!pollExec) return;
    const id = setInterval(() => lerExecucaoRef.current(), INTERVALO_EXECUCAO_MS);
    return () => clearInterval(id);
  }, [pollExec]);

  // ── Tela ────────────────────────────────────────────────────────────────

  const stats = previa?.stats ?? {};
  const match = stats.match ?? {};
  const porTipo = previa?.acoes_por_tipo ?? {};
  const textoStatus = (t: Texto) => (
    <span role={t.erro ? "alert" : "status"} className="text-xs" style={{ color: t.erro ? "var(--negativo)" : "var(--text-muted)" }}>
      {t.texto}
    </span>
  );
  const ZONAS: { tipo: Tipo; titulo: string; cor: string }[] = [
    { tipo: "candidatos", titulo: "Candidatos inscritos por polo", cor: "var(--grafico-novos)" },
    { tipo: "matriculados", titulo: "Matriculados por polo", cor: "var(--positivo)" },
  ];

  return (
    <div className="max-w-7xl flex flex-col gap-4">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Upload comercial: cruzamento com o SIAA e atualização do CRM (Bwipo).
      </p>
      {Object.entries(erros).map(([k, v]) => (
        <p key={k} role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {v}
        </p>
      ))}

      {corte && (
        <div
          className="rounded-xl px-4 py-3 text-sm"
          style={{ border: `1px solid ${corte.destaque ? "var(--aviso)" : "var(--border)"}`, background: "color-mix(in srgb, var(--aviso) 10%, transparent)" }}
        >
          <p className="font-semibold">Data de corte do processamento</p>
          <p className="text-xs mt-1">{corte.texto}</p>
        </div>
      )}
      <div className="rounded-xl px-4 py-3 text-sm" style={{ border: "1px solid var(--border)", background: "color-mix(in srgb, var(--grafico-recompra) 10%, transparent)" }}>
        <p className="font-semibold">Bwipo (comercialcruzeiro)</p>
        <p className="text-xs mt-1">Processar lê o Bwipo e Executar grava nele. Matriculados usam só a data de corte (D-1 / D-2 na segunda).</p>
      </div>

      <section aria-label="Enviar relatórios" className="cartao p-5">
        <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
          <h3 className="text-sm font-bold">1. Enviar relatórios do SIAA</h3>
          <div className="flex items-center gap-3">
            <label className="rotulo flex items-center gap-2">
              Nível
              <select className="controle" value={nivel} onChange={(e) => setNivel(e.target.value as Nivel)}>
                <option value="grad">Graduação</option>
                <option value="pos">Pós-graduação</option>
              </select>
            </label>
          </div>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {ZONAS.map((z) => {
            const b = barras[z.tipo];
            const lista = arquivos?.[z.tipo];
            return (
              <div key={z.tipo} className="rounded-xl p-4" style={{ border: "1px solid var(--border)" }}>
                <h4 className="text-xs font-bold mb-3" style={{ color: z.cor }}>{z.titulo}</h4>
                <Zona tipo={z.tipo} titulo={z.titulo} cor={z.cor} ocupada={!!enviandoTipo[z.tipo]} aoEscolher={(f, t) => void enviar(f, t)} />
                {b?.visivel && (
                  <div className="mt-2" data-testid={`barra-${z.tipo}`}>
                    <div className="w-full h-1.5 rounded-full" style={{ background: "var(--bg-elevated)" }}>
                      <div className="h-1.5 rounded-full" style={{ width: `${b.largura}%`, background: COR_BARRA[b.cor] }} />
                    </div>
                    <p role={b.cor === "erro" ? "alert" : "status"} className="text-xs mt-1" style={{ color: b.cor === "neutro" ? "var(--text-muted)" : COR_BARRA[b.cor] }}>
                      {b.msg}
                    </p>
                  </div>
                )}
                <div className="mt-3 flex flex-col gap-1" data-testid={`arquivos-${z.tipo}`}>
                  {lista && lista.length === 0 && <p className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhum arquivo</p>}
                  {lista?.map((f, i) => (
                    <div key={`${f.name}-${i}`} className="flex items-center gap-2 text-xs" style={{ color: "var(--text-secondary)" }}>
                      <span className="truncate">{f.name}</span>
                      <span style={{ color: "var(--text-muted)" }}>{(f.size / 1024).toFixed(0)}KB</span>
                      <span style={{ color: "var(--text-muted)" }}>{f.nivel}</span>
                    </div>
                  ))}
                </div>
              </div>
            );
          })}
        </div>

        <div className="flex flex-wrap items-center gap-3 mt-4">
          <button type="button" className="controle controle-primario" disabled={processando} onClick={() => void processar()}>
            Processar
          </button>
          <button type="button" className="controle" disabled={limpando} onClick={() => void limpar()}>
            Limpar
          </button>
          {textoStatus(statusProc)}
        </div>
      </section>

      {previa && (
        <>
          <div className="grid grid-cols-2 lg:grid-cols-6 gap-4">
            <Numero rotulo="Inscritos" valor={stats.inscritos} />
            <Numero rotulo="Matriculados" valor={stats.matriculados} />
            <Numero rotulo="Match Bwipo" valor={match.com_match} />
            <Numero rotulo="Já existe" valor={match.lead_fechado} />
            <Numero rotulo="Sem match" valor={match.sem_match} />
            <Numero rotulo="Ações" valor={previa.acoes_total} />
          </div>
          <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-4">
            <Numero rotulo="Novos (criar)" valor={porTipo.NOVO} cor="var(--positivo)" />
            <Numero rotulo="Matriculados (ação)" valor={porTipo.MATRICULADO} cor="var(--grafico-novos)" />
            <Numero rotulo="Atualizar" valor={porTipo.ATUALIZAR} cor="var(--aviso)" />
            <Numero rotulo="Mover perdido" valor={porTipo.MOVER_PERDIDO} cor="var(--negativo)" />
            <Numero rotulo="Restaurar" valor={porTipo.RESTAURAR} cor="var(--grafico-regresso)" />
            <Numero rotulo="Já existe (fechado)" valor={match.lead_fechado} />
          </div>

          <section aria-label="Prévia de ações" className="cartao p-5">
            <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
              <h3 className="text-sm font-bold">2. Prévia de ações</h3>
              <div className="flex items-center gap-3">
                <select className="controle" aria-label="Filtrar prévia" value={filtroAcao} onChange={(e) => trocarFiltro(e.target.value)}>
                  <option value="">Todas</option>
                  {FILTROS_ACAO.map((f) => (
                    <option key={f.valor} value={f.valor}>{f.rotulo}</option>
                  ))}
                </select>
                <button type="button" className="controle" onClick={exportar}>
                  Exportar CSV
                </button>
              </div>
            </div>
            <TabelaPrevia acoes={previa.acoes ?? []} />
            <div className="flex items-center justify-between mt-3">
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                Página {previa.page}/{previa.pages} ({previa.acoes_total} ações)
              </span>
              <div className="flex gap-2">
                <button type="button" className="controle" onClick={anterior}>Anterior</button>
                <button type="button" className="controle" onClick={proxima}>Próximo</button>
              </div>
            </div>
          </section>

          <section aria-label="Executar atualizações" className="cartao p-5">
            <h3 className="text-sm font-bold mb-4">3. Executar atualizações no Bwipo</h3>
            <div className="flex flex-wrap items-center gap-3">
              <select className="controle" aria-label="Ações a executar" value={filtroExec} onChange={(e) => setFiltroExec(e.target.value)}>
                <option value="">Todas as ações</option>
                {FILTROS_ACAO.map((f) => (
                  <option key={f.valor} value={f.valor}>{f.rotulo}</option>
                ))}
              </select>
              <label className="rotulo flex items-center gap-2">
                Limite
                <input type="number" min={1} placeholder="Todos" className="controle w-24" value={limite} onChange={(e) => setLimite(e.target.value)} />
              </label>
              <button type="button" className="controle controle-primario" disabled={executando} onClick={() => void executar()}>
                Executar
              </button>
              {textoStatus(statusExec)}
            </div>
          </section>
        </>
      )}

      <section aria-label="Log" className="cartao p-5">
        <div className="flex items-center justify-between mb-3">
          <h3 className="text-sm font-bold">Log</h3>
          <button type="button" className="rotulo" onClick={() => setLog("")}>
            Limpar log
          </button>
        </div>
        <pre
          ref={caixaLog}
          data-testid="log"
          className="rounded-lg p-3 text-xs font-mono max-h-[300px] overflow-y-auto whitespace-pre-wrap"
          style={{ background: "var(--bg-elevated)", color: "var(--text-secondary)" }}
        >
          {log}
        </pre>
      </section>

      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
