import { useRef, useState } from "react";
import { api } from "../../api";
import type { Aviso } from "../../fixadas";
import { textoErro } from "./formato";

/** Ferramentas que ainda vivem na tela antiga: abrem numa aba nova, já com a ferramenta aberta. */
export const FERRAMENTAS_ANTIGAS: { id: string; rotulo: string; admin?: boolean }[] = [
  { id: "metas", rotulo: "Metas" },
  { id: "consultores", rotulo: "Editar consultores", admin: true },
  { id: "sync_kommo", rotulo: "Sync Kommo" },
  { id: "historico", rotulo: "Histórico" },
  { id: "congelar", rotulo: "Congelar" },
  { id: "novo_ciclo", rotulo: "Novo ciclo" },
  { id: "nova_turma", rotulo: "Nova turma" },
  { id: "ver_turmas", rotulo: "Ver turmas" },
  { id: "solicitacoes", rotulo: "Solicitações" },
];

/** ?antigo=1 vale só para a aba nova (sessionStorage); a aba do app novo continua igual. */
export function urlFerramentaAntiga(id: string): string {
  return `/?antigo=1&ferramenta=${id}#bwipo_comercial`;
}

const CHAVE = "bwipo_mais_ferramentas";

type Resposta = { ok?: boolean; error?: string; rows?: number; snapshot_rows?: number; comercial_added?: number };

function lerAberto(): boolean {
  try {
    return localStorage.getItem(CHAVE) === "1";
  } catch {
    return false;
  }
}

/**
 * "Mais ferramentas" do Dashboard Comercial Bwipo: fechado por padrão (lembra a escolha).
 * Upload é o mesmo da tela antiga (`POST /api/comercial-rgm/upload`, .csv/.xlsx/.xlsm).
 */
export function MaisFerramentas({
  admin,
  onAviso,
  onEnviou,
}: {
  admin: boolean;
  onAviso: (tipo: Aviso["tipo"], texto: string, ms?: number) => void;
  onEnviou: () => void;
}) {
  const [aberto, setAberto] = useState(lerAberto);
  const [enviando, setEnviando] = useState(false);
  const arquivo = useRef<HTMLInputElement>(null);

  function alternar() {
    const novo = !aberto;
    setAberto(novo);
    try {
      localStorage.setItem(CHAVE, novo ? "1" : "0");
    } catch {
      /* sem localStorage: só não lembra */
    }
  }

  async function enviar(f: File) {
    setEnviando(true);
    const fd = new FormData();
    fd.append("file", f);
    try {
      const d = await api<Resposta>("/api/comercial-rgm/upload", { method: "POST", body: fd });
      if (d.error) throw new Error(d.error);
      const msg =
        d.snapshot_rows !== undefined
          ? `Arquivo enviado: ${d.snapshot_rows.toLocaleString("pt-BR")} matriculados processados, ${d.comercial_added ?? 0} novos registros comerciais.`
          : d.rows !== undefined
            ? `Arquivo enviado: ${d.rows.toLocaleString("pt-BR")} linhas importadas.`
            : "Arquivo enviado.";
      onAviso("sucesso", msg, 8000);
      onEnviou();
    } catch (e) {
      onAviso("erro", textoErro(e), 8000);
    } finally {
      setEnviando(false);
    }
  }

  return (
    <>
      <button type="button" className="controle" onClick={alternar} aria-expanded={aberto} aria-controls="bwc-mais-ferramentas">
        <span className="material-symbols-outlined text-[18px]" aria-hidden>
          {aberto ? "expand_less" : "expand_more"}
        </span>
        Mais ferramentas
      </button>
      {aberto && (
        <div id="bwc-mais-ferramentas" className="w-full flex flex-wrap items-center gap-2 pt-1">
          <label className={`controle cursor-pointer${enviando ? " opacity-60 pointer-events-none" : ""}`}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>upload_file</span>
            {enviando ? "Enviando…" : "Upload"}
            <input
              ref={arquivo}
              type="file"
              accept=".csv,.xlsx,.xlsm"
              className="hidden"
              aria-label="Upload do relatório de matriculados"
              disabled={enviando}
              onChange={(e) => {
                const f = e.target.files?.[0];
                e.target.value = "";
                if (f) void enviar(f);
              }}
            />
          </label>
          {FERRAMENTAS_ANTIGAS.filter((f) => admin || !f.admin).map((f) => (
            <a
              key={f.id}
              className="controle"
              href={urlFerramentaAntiga(f.id)}
              target="_blank"
              rel="noopener"
              title="Abre na tela antiga, numa aba nova"
            >
              {f.rotulo}
              <span className="material-symbols-outlined text-[16px]" aria-hidden>open_in_new</span>
            </a>
          ))}
        </div>
      )}
    </>
  );
}
