import { useId, useState } from "react";
import { CLASSE_CAMPO } from "../ui/Campo";
import { modeloNaoServe } from "./passos";
import type { ModeloMeta } from "./tipos";

/** A mensagem como o aluno vê no WhatsApp. */
export function Balao({ cabecalho, texto, botao }: { cabecalho?: string; texto?: string; botao?: string }) {
  return (
    <figure aria-label="Prévia da mensagem" className="m-0 p-3 rounded-xl text-xs flex flex-col gap-2" style={{ background: "#DCF8C6", color: "#111B21", maxWidth: 380 }}>
      {cabecalho && <b className="text-sm">{cabecalho}</b>}
      <span className="whitespace-pre-wrap">{texto || "Este modelo não tem texto para mostrar."}</span>
      {botao && <span className="text-center font-semibold pt-2" style={{ borderTop: "1px solid #A9CF92", color: "#075E54" }}>{botao}</span>}
    </figure>
  );
}

/** Busca entre os modelos da Meta, com prévia antes de escolher. */
export function EscolherModelo({ rotulo, modelos, carregando, valor, onEscolher }: { rotulo: string; modelos: ModeloMeta[]; carregando: boolean; valor: string; onEscolher: (m: ModeloMeta) => void }) {
  const [aberto, setAberto] = useState(false);
  const [busca, setBusca] = useState("");
  const [visto, setVisto] = useState<string>("");
  const idLista = useId();
  const atual = modelos.find((m) => m.nome === valor);
  const t = busca.trim().toLowerCase();
  const achados = modelos
    .filter((m) => !t || `${m.nome} ${m.cabecalho ?? ""} ${m.corpo ?? ""}`.toLowerCase().includes(t))
    // os que servem primeiro
    .sort((a, z) => Number(Boolean(modeloNaoServe(a))) - Number(Boolean(modeloNaoServe(z))) || a.nome.localeCompare(z.nome));
  const mostrado = modelos.find((m) => m.nome === visto);

  return (
    <div className="flex flex-col gap-2 w-full">
      <div className="flex items-center gap-2 flex-wrap">
        <span className="text-xs">{valor ? <>Modelo: <b>{valor}</b></> : "Nenhum modelo escolhido"}</span>
        <button type="button" className="controle" aria-expanded={aberto} aria-controls={idLista} aria-label={`${valor ? "Trocar" : "Escolher"} modelo · ${rotulo}`} onClick={() => { setAberto((x) => !x); setVisto(valor); }}>
          {aberto ? "Fechar" : valor ? "Trocar modelo" : "Escolher modelo"}
        </button>
      </div>
      {!aberto && atual && <Balao cabecalho={atual.cabecalho} texto={atual.corpo} botao={atual.botaoTexto} />}
      {aberto && (
        <div id={idLista} className="flex flex-col gap-2 p-2 rounded-lg" style={{ border: "1px solid var(--border)" }}>
          <input className={CLASSE_CAMPO} aria-label={`Buscar modelo · ${rotulo}`} placeholder="Busque pelo nome ou por uma palavra do texto" value={busca} onChange={(e) => setBusca(e.target.value)} />
          <span role="status" className="text-xs">{carregando ? "Lendo os modelos…" : `${achados.length} modelo(s)${achados.length > 30 ? ", mostrando 30" : ""}`}</span>
          <ul aria-label="Modelos da Meta" className="m-0 p-0 flex flex-col gap-1 overflow-y-auto" style={{ listStyle: "none", maxHeight: 220 }}>
            {achados.slice(0, 30).map((m) => {
              const nao = modeloNaoServe(m);
              return (
                <li key={m.nome}>
                  <button type="button" aria-pressed={visto === m.nome} className="w-full text-left text-xs p-2 rounded-lg" style={{ border: `1px solid ${visto === m.nome ? "var(--primary)" : "var(--border)"}`, color: "var(--text-primary)", opacity: nao ? 0.65 : 1 }} onClick={() => setVisto(m.nome)}>
                    <b>{m.nome}</b>{nao && ` · não serve: ${nao}`}
                  </button>
                </li>
              );
            })}
          </ul>
          {mostrado && (
            <>
              <Balao cabecalho={mostrado.cabecalho} texto={mostrado.corpo} botao={mostrado.botaoTexto} />
              <button type="button" className="controle controle-primario self-start" disabled={Boolean(modeloNaoServe(mostrado))} onClick={() => { onEscolher(mostrado); setAberto(false); }}>Usar este modelo</button>
            </>
          )}
        </div>
      )}
    </div>
  );
}
