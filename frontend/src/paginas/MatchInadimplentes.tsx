import { useState } from "react";
import { SEM_PERMISSAO, navegador } from "../api";
import { useMe } from "../me";

/**
 * Match Inadimplentes (página `match_inadimplentes`, só admin). Mesma API e mesmas regras da tela
 * antiga (templates/partials/_match_inadimplentes.html): sobe 3 arquivos, o servidor cruza
 * (`POST /api/match-inadimplentes`, só calcula) e a tela filtra e pagina no navegador.
 * "Exportar XLSX" é o mesmo POST com `export=xlsx` e baixa o arquivo.
 */

interface Linha {
  rgm?: string | null;
  nome?: string | null;
  curso?: string | null;
  polo?: string | null;
  telefone?: string | null;
  email?: string | null;
  valor?: number | string | null;
  atraso?: string | number | null;
  portador?: string | null;
  lead_id?: string | number | null;
}
interface Resposta {
  ok?: boolean;
  error?: string;
  stats?: { inadimplentes: number; matriculados: number; leads: number; matches: number };
  rows?: Linha[];
}
type Chave = "inadimplentes" | "matriculados" | "leads";

const POR_PAGINA = 25;
const ARQUIVOS: { chave: Chave; titulo: string; dica: string; aceita: string }[] = [
  { chave: "inadimplentes", titulo: "Inadimplentes (SIAA)", dica: "Clique ou arraste um .xlsx", aceita: ".xlsx" },
  { chave: "matriculados", titulo: "Matriculados por polo", dica: "Clique ou arraste um .xlsx", aceita: ".xlsx" },
  { chave: "leads", titulo: "Leads DataCrazy", dica: "Clique ou arraste um .csv", aceita: ".csv,text/csv" },
];
const FALTA: Record<Chave, string> = { inadimplentes: "Inadimplentes", matriculados: "Matriculados", leads: "Leads DataCrazy" };
const FILTROS = [
  { v: "ambos", r: "Ambos" },
  { v: "pos", r: "Pós-graduação" },
  { v: "grad", r: "Graduação" },
];

function brl(v: unknown): string {
  try {
    return Number(v).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
  } catch {
    return String(v ?? "");
  }
}
const txt = (v: unknown) => (v == null ? "" : String(v));
const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : String(e));

export function MatchInadimplentes() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [arquivos, setArquivos] = useState<Record<Chave, File | null>>({ inadimplentes: null, matriculados: null, leads: null });
  const [arrastando, setArrastando] = useState<Chave | null>(null);
  const [filtro, setFiltro] = useState("ambos");
  const [erro, setErro] = useState<string | null>(null);
  const [processando, setProcessando] = useState(false);
  const [exportando, setExportando] = useState(false);
  const [resultado, setResultado] = useState<{ stats: NonNullable<Resposta["stats"]>; rows: Linha[] } | null>(null);
  const [mostrarCartao, setMostrarCartao] = useState(false);
  const [busca, setBusca] = useState("");
  const [pagina, setPagina] = useState(1);

  if (me.data && !admin) {
    return (
      <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
        {SEM_PERMISSAO}
      </p>
    );
  }

  const rows = resultado?.rows ?? [];
  const q = busca.trim().toLowerCase();
  const filtradas = q ? rows.filter((r) => [r.rgm, r.nome, r.curso, r.polo, r.telefone, r.email, r.portador, r.lead_id].some((v) => txt(v).toLowerCase().includes(q))) : rows;
  const total = filtradas.length;
  const paginas = Math.max(1, Math.ceil(total / POR_PAGINA));
  const atual = Math.min(pagina, paginas);
  const fatia = filtradas.slice((atual - 1) * POR_PAGINA, atual * POR_PAGINA);

  function escolher(chave: Chave, f: File | undefined) {
    if (f) setArquivos((a) => ({ ...a, [chave]: f }));
  }

  function validar(): boolean {
    const faltam = (Object.keys(FALTA) as Chave[]).filter((k) => !arquivos[k]).map((k) => FALTA[k]);
    if (faltam.length) {
      setErro(`Envie os arquivos: ${faltam.join(", ")}`);
      return false;
    }
    setErro(null);
    return true;
  }

  function formulario(exportar: boolean): FormData {
    const fd = new FormData();
    fd.append("inadimplentes", arquivos.inadimplentes as File);
    fd.append("matriculados", arquivos.matriculados as File);
    fd.append("leads", arquivos.leads as File);
    fd.append("filtro", filtro);
    if (exportar) fd.append("export", "xlsx");
    return fd;
  }

  async function enviar(exportar: boolean): Promise<Response> {
    const r = await fetch("/api/match-inadimplentes", { method: "POST", body: formulario(exportar), cache: "no-store", credentials: "same-origin" });
    if (r.status === 401) {
      navegador.irPara("/login");
      throw new Error("Sessão expirada. Entre de novo.");
    }
    return r;
  }

  async function processar() {
    if (!validar()) return;
    setProcessando(true);
    setMostrarCartao(true);
    setResultado(null);
    try {
      const r = await enviar(false);
      let d: Resposta = {};
      try {
        d = await r.json();
      } catch {
        d = {};
      }
      if (!r.ok || !d.ok) throw new Error(d.error || `HTTP ${r.status}`);
      const lista = d.rows || [];
      setResultado({ stats: d.stats || { inadimplentes: 0, matriculados: 0, leads: 0, matches: lista.length }, rows: lista });
      setBusca("");
      setPagina(1);
    } catch (e) {
      setErro(`Erro ao processar: ${textoErro(e)}`);
      setMostrarCartao(false);
    } finally {
      setProcessando(false);
    }
  }

  async function exportar() {
    if (!validar()) return;
    setExportando(true);
    try {
      const r = await enviar(true);
      if (!r.ok) {
        let msg = `HTTP ${r.status}`;
        try {
          const j = await r.json();
          if (j.error) msg = j.error;
        } catch {
          /* mantém o HTTP */
        }
        throw new Error(msg);
      }
      const blob = await r.blob();
      const m = /filename="?([^"]+)"?/.exec(r.headers.get("content-disposition") || "");
      const nome = (m && m[1]) || `match_inadimplentes_${new Date().toISOString().slice(0, 10)}.xlsx`;
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = nome;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
    } catch (e) {
      setErro(`Erro ao exportar: ${textoErro(e)}`);
    } finally {
      setExportando(false);
    }
  }

  const stats = resultado?.stats;
  const th = "text-left text-[11px] uppercase tracking-wider font-semibold px-2.5 py-2 border-b whitespace-nowrap border-[color:var(--border)] text-[color:var(--text-muted)]";
  const td = "px-2.5 py-2 border-b border-[color:var(--border)]";

  return (
    <div className="flex flex-col gap-4 max-w-7xl" onDragOver={(e) => e.preventDefault()} onDrop={(e) => e.preventDefault()}>
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Cruze inadimplentes SIAA x matriculados x leads DataCrazy para achar quem pode ser trabalhado.
      </p>
      {erro && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}

      <section className="cartao p-5">
        <h2 className="text-sm mb-3">Arquivos</h2>
        <div className="grid gap-3 md:grid-cols-3">
          {ARQUIVOS.map((a) => (
            <label
              key={a.chave}
              className="rounded-lg border-2 border-dashed p-5 text-center cursor-pointer block"
              style={{ borderColor: arrastando === a.chave ? "var(--primary, #4f46e5)" : arquivos[a.chave] ? "var(--positivo)" : "var(--border)" }}
              onDragOver={(e) => {
                e.preventDefault();
                setArrastando(a.chave);
              }}
              onDragLeave={() => setArrastando(null)}
              onDrop={(e) => {
                e.preventDefault();
                setArrastando(null);
                escolher(a.chave, e.dataTransfer?.files?.[0]);
              }}
            >
              <span className="block text-sm font-bold">{a.titulo}</span>
              <span className="block text-xs" style={{ color: "var(--text-muted)" }}>
                {a.dica}
              </span>
              {arquivos[a.chave] && (
                <span className="block text-xs font-semibold mt-1 break-all" data-arquivo={a.chave}>
                  {arquivos[a.chave]?.name}
                </span>
              )}
              <input type="file" hidden accept={a.aceita} aria-label={a.titulo} onChange={(e) => escolher(a.chave, e.target.files?.[0])} />
            </label>
          ))}
        </div>
      </section>

      <section className="cartao p-5">
        <div className="flex flex-wrap items-center gap-3 text-xs">
          <span style={{ color: "var(--text-muted)" }}>Filtro:</span>
          <div role="radiogroup" aria-label="Filtro" className="flex flex-wrap gap-3">
            {FILTROS.map((f) => (
              <label key={f.v} className="flex items-center gap-1">
                <input type="radio" name="mi-filtro" value={f.v} checked={filtro === f.v} onChange={() => setFiltro(f.v)} />
                {f.r}
              </label>
            ))}
          </div>
          <div className="flex-1" />
          <button type="button" className="controle controle-primario" disabled={processando} onClick={() => void processar()}>
            {processando ? "Processando..." : "Processar"}
          </button>
          <button type="button" className="controle" disabled={exportando || rows.length === 0} onClick={() => void exportar()}>
            {exportando ? "Gerando..." : "Exportar XLSX"}
          </button>
        </div>
      </section>

      {mostrarCartao && (
        <section className="cartao p-5 flex flex-col gap-3" aria-label="Resultado">
          {stats && (
            <div className="flex flex-wrap gap-3">
              {[
                ["Inadimplentes", stats.inadimplentes],
                ["Matriculados", stats.matriculados],
                ["Leads", stats.leads],
                ["Matches", stats.matches],
              ].map(([r, v]) => (
                <div key={r} className="cartao p-3 min-w-[140px]">
                  <p className="text-[10px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
                    {r}
                  </p>
                  <p className="text-2xl font-black" data-valor={r}>
                    {Number(v).toLocaleString("pt-BR")}
                  </p>
                </div>
              ))}
            </div>
          )}
          <div className="flex flex-wrap items-center justify-between gap-2">
            <input
              type="text"
              className="controle flex-1 min-w-[16rem]"
              aria-label="Buscar"
              placeholder="Buscar por nome, RGM, telefone, curso, polo..."
              value={busca}
              onChange={(e) => {
                setBusca(e.target.value);
                setPagina(1);
              }}
            />
            <span className="text-xs" style={{ color: "var(--text-muted)" }} data-contagem>
              {resultado ? `${total} match${total === 1 ? "" : "es"}` : ""}
            </span>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-[13px]">
              <thead>
                <tr>
                  <th className={th}>RGM</th>
                  <th className={th}>Nome</th>
                  <th className={th}>Curso</th>
                  <th className={th}>Polo</th>
                  <th className={th}>Telefone</th>
                  <th className={th}>E-mail</th>
                  <th className={`${th} text-right`}>Valor</th>
                  <th className={`${th} text-right`}>Atraso</th>
                  <th className={th}>Portador</th>
                  <th className={th}>Lead ID</th>
                </tr>
              </thead>
              <tbody>
                {!resultado ? (
                  <tr>
                    <td className={td} colSpan={10} role="status">
                      Processando...
                    </td>
                  </tr>
                ) : fatia.length === 0 ? (
                  <tr>
                    <td className={td} colSpan={10}>
                      Nenhum registro encontrado.
                    </td>
                  </tr>
                ) : (
                  fatia.map((r, i) => (
                    <tr key={`${r.rgm}-${r.lead_id}-${i}`}>
                      <td className={td}>{txt(r.rgm)}</td>
                      <td className={td}>{txt(r.nome)}</td>
                      <td className={td}>{txt(r.curso)}</td>
                      <td className={td}>{txt(r.polo)}</td>
                      <td className={td}>{txt(r.telefone)}</td>
                      <td className={td}>{txt(r.email)}</td>
                      <td className={`${td} text-right`}>{brl(r.valor)}</td>
                      <td className={`${td} text-right`}>{txt(r.atraso)}</td>
                      <td className={td}>{txt(r.portador)}</td>
                      <td className={`${td} font-mono text-[11px]`}>{txt(r.lead_id)}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
          <div className="flex items-center justify-between">
            <span className="text-xs" style={{ color: "var(--text-muted)" }} data-pagina>
              {resultado ? `Página ${atual} de ${paginas}` : ""}
            </span>
            <div className="flex gap-2">
              <button type="button" className="controle" disabled={atual <= 1} onClick={() => setPagina(atual - 1)}>
                Anterior
              </button>
              <button type="button" className="controle" disabled={atual >= paginas} onClick={() => setPagina(atual + 1)}>
                Próxima
              </button>
            </div>
          </div>
        </section>
      )}
    </div>
  );
}
