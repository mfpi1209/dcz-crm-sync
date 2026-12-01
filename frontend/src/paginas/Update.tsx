import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Upload Acadêmico (página `update`). Mesmas rotas e mesmos campos da tela antiga
 * (templates/partials/_update.html + static/js/update.js):
 * - `GET /api/upload/info` ao abrir e depois de cada envio (último snapshot de cada tipo);
 * - `POST /api/upload` (multipart `file` + `tipo`, e `subtipo` em Sem Rematrícula);
 * - `POST /api/upload-batch` (multipart `files` + `tipo=inadimplentes` + `nivel`);
 * - `POST /api/upload-folder` (JSON `{tipo}`) para processar a pasta do servidor.
 * Sem polling. O servidor exige a página `update`.
 */
type Tipo = "matriculados" | "inadimplentes" | "concluintes" | "acesso_ava" | "sem_rematricula" | "lista_alunos";
type Fase = "ocioso" | "lendo" | "enviando" | "ok" | "aviso" | "erro";

interface Snapshot {
  filename: string;
  row_count: number;
  uploaded_at: string;
}
interface Info {
  snapshots?: Record<string, Snapshot | null>;
  error?: string;
}
interface RespUpload {
  error?: string;
  snapshot_rows?: number;
  files_count?: number;
  warning?: string;
}
interface Estado {
  fase: Fase;
  msg: string;
}

const OCIOSO: Estado = { fase: "ocioso", msg: "" };
const CARTOES: { tipo: Tipo; titulo: string; cor: string; dica?: string; pasta?: boolean; lote?: boolean; aceita: string; rotulo: string }[] = [
  { tipo: "matriculados", titulo: "Matriculados", cor: "var(--positivo)", aceita: ".xlsx", rotulo: ".xlsx" },
  { tipo: "inadimplentes", titulo: "Inadimplentes", cor: "var(--aviso)", pasta: true, lote: true, aceita: ".xlsx,.xlsm,.zip", rotulo: ".xlsx / .xlsm / .zip" },
  { tipo: "concluintes", titulo: "Concluintes", cor: "var(--destaque)", pasta: true, aceita: ".xlsx", rotulo: ".xlsx" },
  { tipo: "acesso_ava", titulo: "Acesso AVA", cor: "var(--grafico-novos)", pasta: true, aceita: ".xlsx", rotulo: ".xlsx" },
  { tipo: "sem_rematricula", titulo: "Sem Rematrícula", cor: "var(--negativo)", pasta: true, aceita: ".xlsx", rotulo: ".xlsx" },
  { tipo: "lista_alunos", titulo: "Lista de Alunos", cor: "var(--grafico-recompra)", dica: "Relatório com coluna Inadimplente (Sim/Não)", aceita: ".xlsx", rotulo: ".xlsx" },
];

const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");
const extensao = (nome: string) => nome.toLowerCase().split(".").pop() ?? "";
const linhas = (n: number) => n.toLocaleString("pt-BR");

/** Lê o arquivo na memória antes de enviar (como a antiga: evita falha de arquivo do OneDrive só na nuvem). */
async function copiar(f: File): Promise<Blob> {
  const buf = await new Promise<ArrayBuffer>((ok, falha) => {
    const l = new FileReader();
    l.onload = () => ok(l.result as ArrayBuffer);
    l.onerror = () => falha(l.error ?? new Error("leitura falhou"));
    l.readAsArrayBuffer(f);
  });
  return new Blob([buf], { type: f.type || "application/octet-stream" });
}
const ERRO_LEITURA = (e: unknown) =>
  `Erro ao ler arquivo (OneDrive?): ${mensagemDe(e)}. Tente clicar com botão direito no arquivo > "Sempre manter neste dispositivo".`;

function Zona({ rotulo, aceita, multiplo, cor, pequena, titulo, aoEscolher }: {
  rotulo: string;
  aceita: string;
  multiplo?: boolean;
  cor: string;
  pequena?: boolean;
  titulo: string;
  aoEscolher: (arquivos: File[]) => void;
}) {
  const entrada = useRef<HTMLInputElement>(null);
  const [sobre, setSobre] = useState(false);
  return (
    <div
      role="button"
      tabIndex={0}
      aria-label={`Escolher arquivo: ${titulo}`}
      className={`rounded-xl text-center cursor-pointer ${pequena ? "p-3" : "p-5"}`}
      style={{ border: `2px dashed ${sobre ? cor : "var(--border)"}`, background: sobre ? "var(--bg-elevated)" : "transparent" }}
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
        const f = Array.from(e.dataTransfer.files);
        if (f.length) aoEscolher(multiplo ? f : f.slice(0, 1));
      }}
    >
      <input
        ref={entrada}
        type="file"
        hidden
        accept={aceita}
        multiple={multiplo}
        aria-label={`Arquivo ${titulo}`}
        onClick={(e) => e.stopPropagation()}
        onChange={(e) => {
          const f = Array.from(e.target.files ?? []);
          if (f.length) aoEscolher(f);
          e.target.value = "";
        }}
      />
      <p className="text-xs" style={{ color: "var(--text-secondary)" }}>
        Arraste <strong style={{ color: cor }}>{rotulo}</strong>
      </p>
      <p className="text-[10px] mt-1" style={{ color: "var(--text-muted)" }}>ou clique para selecionar</p>
    </div>
  );
}

const COR_FASE: Record<Fase, string> = {
  ocioso: "var(--text-muted)",
  lendo: "var(--text-secondary)",
  enviando: "var(--text-secondary)",
  ok: "var(--positivo)",
  aviso: "var(--aviso)",
  erro: "var(--negativo)",
};
const LARGURA: Record<Fase, string> = { ocioso: "0%", lendo: "15%", enviando: "60%", ok: "100%", aviso: "100%", erro: "100%" };

export function Update() {
  const cliente = useQueryClient();
  const info = useQuery({ queryKey: ["upload-info"], queryFn: () => api<Info>("/api/upload/info") });
  const [estados, setEstados] = useState<Partial<Record<Tipo, Estado>>>({});
  const [semRemat, setSemRemat] = useState<Record<string, string>>({});
  const [aviso, setAviso] = useState<Aviso | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const marcar = (t: Tipo, fase: Fase, msg: string) => setEstados((a) => ({ ...a, [t]: { fase, msg } }));
  const atualizarInfo = () => void cliente.invalidateQueries({ queryKey: ["upload-info"] });
  const sucesso = (texto: string) => setAviso({ tipo: "sucesso", texto });

  async function enviar(t: Tipo, caminho: string, form: FormData | null, corpoJson?: unknown) {
    try {
      const d = await api<RespUpload>(caminho, corpoJson !== undefined
        ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(corpoJson) }
        : { method: "POST", body: form as FormData });
      return d;
    } catch (e) {
      marcar(t, "erro", mensagemDe(e));
      return null;
    }
  }

  async function enviarTipado(t: Tipo, arquivo: File) {
    if (!["xlsx", "xlsm", "zip"].includes(extensao(arquivo.name))) return marcar(t, "erro", "Aceitos: .xlsx, .xlsm ou .zip");
    marcar(t, "lendo", `Lendo ${arquivo.name}...`);
    const form = new FormData();
    try {
      form.append("file", await copiar(arquivo), arquivo.name);
    } catch (e) {
      return marcar(t, "erro", ERRO_LEITURA(e));
    }
    form.append("tipo", t);
    marcar(t, "enviando", `Enviando ${arquivo.name}...`);
    const d = await enviar(t, "/api/upload", form);
    if (!d) return;
    if (d.error) return marcar(t, "erro", d.error);
    if (t === "sem_rematricula" && d.snapshot_rows === 0) {
      marcar(t, "aviso", "Arquivo recebido! Envie o outro arquivo (adimplente/inadimplente).");
    } else {
      const txt = typeof d.snapshot_rows === "number" && d.snapshot_rows >= 0 ? ` (${linhas(d.snapshot_rows)} linhas)` : "";
      marcar(t, "ok", `Upload concluído!${txt}`);
      sucesso(`Upload concluído!${txt}`);
    }
    atualizarInfo();
  }

  async function enviarSemRemat(subtipo: "adimplente" | "inadimplente", arquivo: File) {
    const t: Tipo = "sem_rematricula";
    if (!["xlsx", "xlsm"].includes(extensao(arquivo.name))) return marcar(t, "erro", "Aceitos: .xlsx ou .xlsm");
    marcar(t, "enviando", `Enviando ${subtipo}: ${arquivo.name}...`);
    setSemRemat((a) => ({ ...a, [subtipo]: "Enviando..." }));
    const form = new FormData();
    form.append("file", arquivo);
    form.append("tipo", t);
    form.append("subtipo", subtipo);
    const d = await enviar(t, "/api/upload", form);
    if (!d || d.error) {
      if (d?.error) marcar(t, "erro", d.error);
      return setSemRemat((a) => ({ ...a, [subtipo]: "Erro" }));
    }
    if (typeof d.snapshot_rows === "number" && d.snapshot_rows > 0) {
      marcar(t, "ok", `Snapshot criado! (${linhas(d.snapshot_rows)} linhas)`);
      sucesso(`Snapshot criado! (${linhas(d.snapshot_rows)} linhas)`);
      setSemRemat((a) => ({ ...a, [subtipo]: `✓ ${linhas(d.snapshot_rows as number)} linhas` }));
    } else {
      marcar(t, "aviso", `${subtipo} recebido! Envie o outro arquivo.`);
      setSemRemat((a) => ({ ...a, [subtipo]: "✓ Recebido" }));
    }
    atualizarInfo();
  }

  async function enviarLote(arquivos: File[]) {
    const t: Tipo = "inadimplentes";
    marcar(t, "lendo", `Lendo ${arquivos.length} arquivo(s)...`);
    const form = new FormData();
    try {
      for (const f of arquivos) form.append("files", await copiar(f), f.name);
    } catch (e) {
      return marcar(t, "erro", ERRO_LEITURA(e));
    }
    form.append("tipo", t);
    form.append("nivel", "null"); // a antiga mandava `FormData.append('nivel', null)`, que vira o texto "null"
    marcar(t, "enviando", `Enviando ${arquivos.length} arquivo(s)...`);
    const d = await enviar(t, "/api/upload-batch", form);
    if (!d) return;
    if (d.error) return marcar(t, "erro", d.error);
    const txt = (d.snapshot_rows ?? 0) > 0 ? ` (${linhas(d.snapshot_rows as number)} linhas)` : "";
    const msg = `${d.files_count || arquivos.length} arquivo(s) processado(s)!${txt}`;
    if (d.warning) marcar(t, "aviso", `${msg} ⚠ ${d.warning}`);
    else marcar(t, "ok", msg);
    sucesso(msg);
    atualizarInfo();
  }

  async function processarPasta(t: Tipo) {
    marcar(t, "enviando", "Processando pasta do servidor...");
    const d = await enviar(t, "/api/upload-folder", null, { tipo: t });
    if (!d) return;
    if (d.error) return marcar(t, "erro", d.error);
    const msg = `Processado! ${linhas(d.snapshot_rows || 0)} linhas`;
    marcar(t, "ok", msg);
    sucesso(msg);
    atualizarInfo();
  }

  const snaps = info.data?.snapshots ?? {};
  return (
    <div className="max-w-7xl flex flex-col gap-4">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>Envie planilhas acadêmicas para alimentar snapshots e dashboards.</p>
      {info.error && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          Não foi possível carregar os arquivos enviados: {mensagemDe(info.error)}
        </p>
      )}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-5">
        {CARTOES.map((c) => {
          const est = estados[c.tipo] ?? OCIOSO;
          const s = snaps[c.tipo];
          return (
            <section key={c.tipo} aria-label={c.titulo} className="cartao p-5 flex flex-col gap-3" style={{ borderLeft: `4px solid ${c.cor}` }}>
              <h3 className="text-sm font-bold">{c.titulo}</h3>
              {c.dica && <p className="text-xs" style={{ color: "var(--text-muted)" }}>{c.dica}</p>}
              {c.tipo === "sem_rematricula" ? (
                <div className="grid grid-cols-2 gap-2">
                  {(["adimplente", "inadimplente"] as const).map((sub) => (
                    <div key={sub} className="flex flex-col gap-1">
                      <Zona
                        pequena
                        titulo={sub === "adimplente" ? "Adimplente" : "Inadimplente"}
                        rotulo={sub === "adimplente" ? "Adimplente" : "Inadimplente"}
                        aceita=".xlsx"
                        cor={sub === "adimplente" ? "var(--positivo)" : "var(--aviso)"}
                        aoEscolher={(f) => void enviarSemRemat(sub, f[0])}
                      />
                      <p className="text-[10px] truncate" style={{ color: "var(--text-muted)" }} data-testid={`sem-remat-${sub}`}>{semRemat[sub] ?? "—"}</p>
                    </div>
                  ))}
                </div>
              ) : (
                <Zona
                  titulo={c.titulo}
                  rotulo={c.rotulo}
                  aceita={c.aceita}
                  multiplo={c.lote}
                  cor={c.cor}
                  aoEscolher={(f) => void (c.lote ? enviarLote(f) : enviarTipado(c.tipo, f[0]))}
                />
              )}
              {c.pasta && (
                <button type="button" className="controle w-full" disabled={est.fase === "enviando" || est.fase === "lendo"} onClick={() => void processarPasta(c.tipo)} aria-label={`Processar pasta do servidor: ${c.titulo}`}>
                  Processar pasta do servidor
                </button>
              )}
              {est.fase !== "ocioso" && (
                <div>
                  <div className="w-full h-1.5 rounded-full" style={{ background: "var(--bg-elevated)" }}>
                    <div className="h-1.5 rounded-full" style={{ width: LARGURA[est.fase], background: COR_FASE[est.fase] === "var(--text-secondary)" ? "var(--primary)" : COR_FASE[est.fase] }} />
                  </div>
                  <p role={est.fase === "erro" ? "alert" : "status"} className="text-xs mt-1 font-semibold" style={{ color: COR_FASE[est.fase] }}>
                    {est.fase === "ok" || est.fase === "aviso" ? "✓ " : ""}
                    {est.msg}
                  </p>
                </div>
              )}
              <div className="text-xs min-h-[1.25rem]" style={{ color: "var(--text-muted)" }} data-testid={`snap-${c.tipo}`}>
                {info.isPending ? "—" : s ? (
                  <div className="rounded-lg p-2.5" style={{ border: `1px solid ${c.cor}`, background: "var(--bg-elevated)", color: "var(--text-secondary)" }}>
                    <div className="font-semibold truncate" style={{ color: "var(--text-primary)" }}>✓ {s.filename}</div>
                    <div>{linhas(s.row_count)} linhas · {s.uploaded_at}</div>
                  </div>
                ) : "Nenhum snapshot"}
              </div>
            </section>
          );
        })}
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
