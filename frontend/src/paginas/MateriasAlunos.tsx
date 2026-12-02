import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { SEM_PERMISSAO, api, navegador } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";

/**
 * Matérias dos Alunos (página `materias_alunos`, só admin). Mesma API e mesmas regras da tela
 * antiga (templates/partials/_materias_alunos.html). Lê a planilha de matriculados, "Analisar"
 * só conta, "Iniciar processamento" dispara o lote no SIAA (confirmação obrigatória) e a tela
 * acompanha o job a cada 3 s enquanto ele roda. Nenhuma ação nova.
 */

interface Job {
  status: string;
  total: number;
  processados: number;
  sucesso: number;
  sem_materias: number;
  erros: number;
  ultimo_rgm?: string | null;
  ultimo_aluno?: string | null;
  ultima_msg?: string | null;
  eta_segundos?: number;
}
interface RespostaStatus {
  ok?: boolean;
  job?: Job | null;
}
interface RespostaPreview {
  ok?: boolean;
  total: number;
  ja_consultados: number;
  pendentes: number;
  eta_segundos: number;
  error?: string;
}
interface RespostaStart {
  ok?: boolean;
  job?: Job;
  error?: string;
  session_expired?: boolean;
}

const INTERVALO_POLLING_MS = 3000;
const MSG_SESSAO =
  "O SIAA encerrou a sessão durante o processamento. Suba uma nova cURL em Atualizar sessão SIAA (aba Acadêmico) e clique em Iniciar processamento novamente — o job retoma de onde parou.";
const SITUACAO: Record<string, string> = {
  done: "Concluído",
  cancelled: "Cancelado",
  session_expired: "Sessão expirada",
  error: "Erro",
};

export function duracao(segundos: number): string {
  let s = Math.max(0, Math.round(segundos));
  const d = Math.floor(s / 86400);
  s -= d * 86400;
  const h = Math.floor(s / 3600);
  s -= h * 3600;
  const m = Math.floor(s / 60);
  s -= m * 60;
  const partes: string[] = [];
  if (d) partes.push(`${d}d`);
  if (h) partes.push(`${h}h`);
  if (m) partes.push(`${m}min`);
  if (!partes.length) partes.push(`${s}s`);
  return partes.join(" ");
}

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : String(e);
}

/** Lê o arquivo inteiro em memória (como a antiga), para o envio não falhar com arquivo em nuvem. */
async function lerArquivo(f: File): Promise<Blob> {
  const tipo = f.type || "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
  if (typeof f.arrayBuffer === "function") return new Blob([await f.arrayBuffer()], { type: tipo });
  const buf = await new Promise<ArrayBuffer>((ok, falha) => {
    const r = new FileReader();
    r.onload = () => ok(r.result as ArrayBuffer);
    r.onerror = () => falha(r.error);
    r.readAsArrayBuffer(f);
  });
  return new Blob([buf], { type: tipo });
}

interface Filtro {
  modo: string;
  ini: string;
  fim: string;
}

async function postarArquivo(url: string, arquivo: File, v: Filtro): Promise<{ status: number; ok: boolean; corpo: any }> {
  const blob = await lerArquivo(arquivo);
  const fd = new FormData();
  fd.append("matriculados", blob, arquivo.name);
  fd.append("modo_data", v.modo);
  if (v.ini) fd.append("data_ini", v.ini);
  if (v.fim) fd.append("data_fim", v.fim);
  if (v.modo === "unica" && v.ini) fd.append("data_matricula", v.ini);
  fd.append("intervalo", "15");
  const r = await fetch(url, { method: "POST", body: fd, cache: "no-store", credentials: "same-origin" });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new Error("Sessão expirada. Entre de novo.");
  }
  let corpo: any = {};
  try {
    corpo = await r.json();
  } catch {
    corpo = {};
  }
  return { status: r.status, ok: r.ok, corpo };
}

function Numero({ rotulo, valor, cor, id }: { rotulo: string; valor: string | number; cor?: string; id?: string }) {
  return (
    <div className="cartao p-3 min-w-[140px]">
      <p className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
        {rotulo}
      </p>
      <p className="text-2xl font-black" style={cor ? { color: cor } : undefined} data-valor={id}>
        {valor}
      </p>
    </div>
  );
}

export function MateriasAlunos() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const cliente = useQueryClient();
  const entrada = useRef<HTMLInputElement>(null);
  const [arquivo, setArquivo] = useState<File | null>(null);
  const [arrastando, setArrastando] = useState(false);
  const [modo, setModo] = useState("unica");
  const [ini, setIni] = useState("");
  const [fim, setFim] = useState("");
  const [campoErro, setCampoErro] = useState<"ini" | "fim" | null>(null);
  const [mensagem, setMensagem] = useState<{ tipo: "info" | "error"; texto: string } | null>(null);
  const [previa, setPrevia] = useState<RespostaPreview | null>(null);
  const [podeIniciar, setPodeIniciar] = useState(false);
  const [ocupado, setOcupado] = useState(false);
  const [mostrarProgresso, setMostrarProgresso] = useState(false);
  const [acompanhando, setAcompanhando] = useState(false);
  const [bannerSessao, setBannerSessao] = useState<string | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const primeiraCarga = useRef(true);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  // Mesma chamada da antiga: ao abrir lê o status; só repete a cada 3 s enquanto o job roda.
  const status = useQuery({
    queryKey: ["materias-alunos-status"],
    enabled: admin,
    queryFn: () => api<RespostaStatus>("/api/materias-alunos/status", { cache: "no-store" }),
    refetchInterval: (q) => (q.state.status === "error" || q.state.data?.job?.status !== "running" ? false : INTERVALO_POLLING_MS),
  });
  const job = status.data?.ok ? (status.data.job ?? null) : null;
  const rodando = job?.status === "running";

  useEffect(() => {
    if (!job) return;
    if (primeiraCarga.current) {
      primeiraCarga.current = false;
      if (job.status === "running") {
        setMostrarProgresso(true);
        setAcompanhando(true);
        setPodeIniciar(false);
      }
      return;
    }
    if (job.status === "session_expired") setBannerSessao(job.ultima_msg || MSG_SESSAO);
    else setBannerSessao(null);
    if (job.status !== "running" && acompanhando) {
      setAcompanhando(false);
      setPodeIniciar(true);
    }
  }, [job]); // eslint-disable-line react-hooks/exhaustive-deps

  if (me.data && !admin) {
    return (
      <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
        {SEM_PERMISSAO}
      </p>
    );
  }

  function escolher(f: File | undefined) {
    if (f) setArquivo(f);
  }

  function validar(): Filtro | null {
    setCampoErro(null);
    if (!arquivo) {
      setMensagem({ tipo: "error", texto: "Envie a planilha antes." });
      return null;
    }
    if (modo === "unica") {
      if (!ini) {
        setMensagem({
          tipo: "error",
          texto: 'Escolha uma Data Matrícula clicando no calendário (o "19/07/2026" que aparece é apenas o formato do campo).',
        });
        setCampoErro("ini");
        return null;
      }
    } else if (modo === "intervalo") {
      if (!ini && !fim) {
        setMensagem({ tipo: "error", texto: "Informe ao menos uma data do intervalo (inicial e/ou final)." });
        setCampoErro("ini");
        return null;
      }
      if (ini && fim && ini > fim) {
        setMensagem({ tipo: "error", texto: "A data inicial não pode ser maior que a final." });
        setCampoErro("fim");
        return null;
      }
    }
    setMensagem(null);
    return { modo, ini, fim };
  }

  async function analisar() {
    const v = validar();
    if (!v || !arquivo) return;
    setOcupado(true);
    setMensagem({ tipo: "info", texto: "Enviando ao servidor..." });
    try {
      const { status: http, ok, corpo } = await postarArquivo("/api/materias-alunos/preview", arquivo, v);
      const d = corpo as RespostaPreview;
      if (!ok || !d.ok) throw new Error(d.error || `HTTP ${http}`);
      setPrevia(d);
      setPodeIniciar(d.pendentes !== 0);
      setMensagem(d.pendentes === 0 ? { tipo: "info", texto: "Todos os RGMs desse filtro já foram consultados." } : null);
    } catch (e) {
      setMensagem({ tipo: "error", texto: `Erro ao analisar: ${textoErro(e)}` });
    } finally {
      setOcupado(false);
    }
  }

  async function iniciar() {
    const v = validar();
    if (!v || !arquivo) return;
    if (!window.confirm("Iniciar processamento em lote? O intervalo entre alunos é 15s.")) return;
    setPodeIniciar(false);
    try {
      const { status: http, ok, corpo } = await postarArquivo("/api/materias-alunos/start", arquivo, v);
      const d = corpo as RespostaStart;
      if (!ok || !d.ok) {
        if (d.session_expired) {
          setBannerSessao(d.error || MSG_SESSAO);
          setMensagem(null);
        } else {
          setMensagem({ tipo: "error", texto: `Erro ao iniciar: ${d.error || `HTTP ${http}`}` });
        }
        setPodeIniciar(true);
        return;
      }
      setMensagem(null);
      setBannerSessao(null);
      setMostrarProgresso(true);
      setAcompanhando(true);
      if (d.job) cliente.setQueryData<RespostaStatus>(["materias-alunos-status"], { ok: true, job: d.job });
    } catch (e) {
      setMensagem({ tipo: "error", texto: `Erro ao iniciar: ${textoErro(e)}` });
      setPodeIniciar(true);
    }
  }

  async function cancelar() {
    if (!window.confirm("Cancelar o processamento em andamento?")) return;
    try {
      await api<{ ok?: boolean }>("/api/materias-alunos/cancel", { method: "POST", cache: "no-store" });
      setAviso({ tipo: "sucesso", texto: "Cancelamento pedido." });
    } catch (e) {
      setMensagem({ tipo: "error", texto: `Erro ao cancelar: ${textoErro(e)}` });
    }
  }

  const pct = job && job.total ? Math.round((job.processados / job.total) * 100) : 0;
  const borda = (c: "ini" | "fim") => (campoErro === c ? { borderColor: "var(--negativo)" } : undefined);

  return (
    <div
      className="flex flex-col gap-4 max-w-5xl"
      onDragOver={(e) => e.preventDefault()}
      onDrop={(e) => e.preventDefault()}
    >
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Consulta em lote no SIAA (módulo Acadêmico) e grava em <code>eduit.materias_alunos</code>.
      </p>

      {mensagem && (
        <p role={mensagem.tipo === "error" ? "alert" : "status"} className="text-sm" style={{ color: mensagem.tipo === "error" ? "var(--negativo)" : "var(--text-muted)" }}>
          {mensagem.texto}
        </p>
      )}
      {status.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Erro ao ler o andamento: {textoErro(status.error)}
        </p>
      )}

      {bannerSessao && (
        <div role="alert" aria-label="Sessão do SIAA expirada" className="cartao p-4 flex flex-col gap-2" style={{ borderColor: "var(--negativo)" }}>
          <p className="text-sm font-bold" style={{ color: "var(--negativo)" }}>
            Sessão do SIAA (Acadêmico) expirada
          </p>
          <p className="text-sm">{bannerSessao}</p>
          <div className="flex gap-2">
            <a className="controle controle-primario" href="/#siaa_sessao">
              Ir para Atualizar sessão SIAA
            </a>
            <button type="button" className="controle" onClick={() => setBannerSessao(null)}>
              Fechar
            </button>
          </div>
        </div>
      )}

      <section className="cartao p-5">
        <h2 className="text-sm mb-3">Arquivo</h2>
        <div
          role="button"
          tabIndex={0}
          aria-label="Relação de matriculados por polo"
          className="rounded-lg border-2 border-dashed p-5 text-center cursor-pointer"
          style={{ borderColor: arrastando ? "var(--primary, #4f46e5)" : arquivo ? "var(--positivo)" : "var(--border)" }}
          onClick={() => entrada.current?.click()}
          onKeyDown={(e) => {
            if (e.key === "Enter" || e.key === " ") entrada.current?.click();
          }}
          onDragEnter={(e) => {
            e.preventDefault();
            setArrastando(true);
          }}
          onDragOver={(e) => {
            e.preventDefault();
            setArrastando(true);
          }}
          onDragLeave={(e) => {
            e.preventDefault();
            setArrastando(false);
          }}
          onDrop={(e) => {
            e.preventDefault();
            e.stopPropagation();
            setArrastando(false);
            escolher(e.dataTransfer?.files?.[0]);
          }}
        >
          <p className="text-sm font-bold">Relação de matriculados por polo</p>
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            Clique ou arraste um .xlsx
          </p>
          {arquivo && (
            <p className="text-xs font-semibold mt-1 break-all" data-nome-arquivo>
              {arquivo.name}
            </p>
          )}
        </div>
        <input ref={entrada} type="file" accept=".xlsx" hidden aria-label="Arquivo .xlsx" onChange={(e) => escolher(e.target.files?.[0])} />
      </section>

      <section className="cartao p-5">
        <h2 className="text-sm mb-3">Filtros</h2>
        <div className="flex flex-wrap items-center gap-3 text-xs">
          <span style={{ color: "var(--text-muted)" }}>Negócio:</span>
          <span className="font-bold">GRADUAÇÃO</span>
          <span style={{ color: "var(--text-muted)" }}>Tipo Matrícula:</span>
          <span className="font-bold">NOVA MATRICULA</span>
          <span style={{ color: "var(--text-muted)" }}>Data Matrícula:</span>
          <select className="controle" aria-label="Modo da data" value={modo} onChange={(e) => setModo(e.target.value)}>
            <option value="unica">Data única</option>
            <option value="intervalo">Intervalo</option>
            <option value="tudo">Tudo</option>
          </select>
          {modo !== "tudo" && <input type="date" className="controle" aria-label="Data inicial" style={borda("ini")} value={ini} onChange={(e) => setIni(e.target.value)} />}
          {modo === "intervalo" && (
            <>
              <span style={{ color: "var(--text-muted)" }}>até</span>
              <input type="date" className="controle" aria-label="Data final" style={borda("fim")} value={fim} onChange={(e) => setFim(e.target.value)} />
            </>
          )}
        </div>
      </section>

      <section className="cartao p-5 flex flex-col gap-3">
        <div className="flex flex-wrap gap-2">
          <button type="button" className="controle" disabled={ocupado || rodando} onClick={() => void analisar()}>
            Analisar
          </button>
          <button type="button" className="controle controle-primario" disabled={!podeIniciar || rodando} onClick={() => void iniciar()}>
            Iniciar processamento
          </button>
          {rodando && (
            <button type="button" className="controle" onClick={() => void cancelar()}>
              Cancelar
            </button>
          )}
        </div>
        {previa && (
          <div className="flex flex-wrap gap-3" aria-label="Resultado da análise">
            <Numero rotulo="Total encontrados" valor={previa.total.toLocaleString("pt-BR")} id="total" />
            <Numero rotulo="Já consultados" valor={previa.ja_consultados.toLocaleString("pt-BR")} id="ja" />
            <Numero rotulo="Pendentes" valor={previa.pendentes.toLocaleString("pt-BR")} id="pendentes" />
            <Numero rotulo="Tempo estimado" valor={previa.pendentes ? duracao(previa.eta_segundos) : "–"} id="eta" />
          </div>
        )}
      </section>

      {mostrarProgresso && job && (
        <section className="cartao p-5" aria-label="Progresso">
          <h2 className="text-sm mb-3">Progresso</h2>
          <div className="h-3 rounded-full overflow-hidden border" style={{ borderColor: "var(--border)" }}>
            <div role="progressbar" aria-valuenow={pct} className="h-full" style={{ width: `${pct}%`, background: "var(--primary, #4f46e5)" }} />
          </div>
          <div className="flex justify-between text-xs mt-1" style={{ color: "var(--text-muted)" }}>
            <span data-rotulo-progresso>{`${job.processados} / ${job.total} (${pct}%)`}</span>
            <span data-situacao>{job.status === "running" ? `Estimativa: ${duracao(job.eta_segundos || 0)}` : SITUACAO[job.status] || job.status}</span>
          </div>
          <div className="flex flex-wrap gap-3 mt-3">
            <Numero rotulo="Sucesso" valor={job.sucesso} id="sucesso" cor="var(--positivo)" />
            <Numero rotulo="Sem matérias" valor={job.sem_materias} id="sem" />
            <Numero rotulo="Erros" valor={job.erros} id="erros" cor="var(--negativo)" />
          </div>
          <p className="text-xs mt-3" style={{ color: "var(--text-muted)" }}>
            Último RGM: <span data-ultimo-rgm>{job.ultimo_rgm || "–"}</span>
            <span className="ml-3">{job.ultimo_aluno || ""}</span>
          </p>
        </section>
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
