import { useId, useState } from "react";
import { CLASSE_CAMPO } from "../ui/Campo";
import { Balao } from "./Balao";
import { modeloNaoServe, prontaNaoServe } from "./passos";
import type { MensagemPronta, ModeloMeta, PassoFollowup } from "./tipos";

type Aba = "meta" | "interno" | "rapida";
export type Escolha = Pick<PassoFollowup, "modelo" | "pronta" | "previa"> & { botaoProva?: boolean };

interface Opcao {
  chave: string;
  aba: Aba;
  nome: string;
  grupo: string;
  corpo: string;
  cabecalho?: string;
  botao?: string;
  naoServe: string;
  escolha: Escolha;
}

const ABAS: { id: Aba; nome: string; ajuda: string }[] = [
  { id: "meta", nome: "Modelos da Meta", ajuda: "Saem a qualquer momento." },
  { id: "interno", nome: "Mensagens prontas", ajuda: "Só saem até 24 h depois da última mensagem do aluno. O texto é copiado do CRM." },
  { id: "rapida", nome: "Respostas rápidas", ajuda: "Só saem até 24 h depois da última mensagem do aluno. O texto é copiado do CRM." },
];
const CATEGORIA_META: Record<string, string> = { UTILITY: "Utilidade", MARKETING: "Marketing", AUTHENTICATION: "Autenticação" };
const semAcento = (t: string) => t.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();

function opcoesDe(modelos: ModeloMeta[], prontas: MensagemPronta[]): Opcao[] {
  return [
    ...modelos.map((m): Opcao => ({ chave: `meta:${m.nome}`, aba: "meta", nome: m.nome, grupo: CATEGORIA_META[m.categoria ?? ""] ?? m.categoria ?? "", corpo: m.corpo ?? "", cabecalho: m.cabecalho, botao: m.botaoTexto, naoServe: modeloNaoServe(m), escolha: { modelo: m.nome, pronta: "", previa: (m.corpo ?? "").slice(0, 1024) } })),
    ...prontas.map((m): Opcao => ({ chave: m.id, aba: m.tipo, nome: m.nome, grupo: m.categoria, corpo: m.corpo, naoServe: prontaNaoServe(m), escolha: { modelo: "", pronta: m.id, previa: m.corpo, botaoProva: false } })),
  ];
}

/** Escolhe a mensagem do passo: modelos da Meta, mensagens prontas e respostas rápidas do CRM, por categoria e com prévia. */
export function EscolherMensagem({ rotulo, modelos, prontas, carregando, passo, barrar, onEscolher }: { rotulo: string; modelos: ModeloMeta[]; prontas?: MensagemPronta[]; carregando: boolean; passo: Pick<PassoFollowup, "modelo" | "pronta" | "previa">; /** Motivo extra para não servir; "" = serve. */ barrar?: (aba: Aba, botao?: string) => string; onEscolher: (x: Escolha) => void }) {
  const idLista = useId();
  const chaveAtual = passo.pronta || (passo.modelo ? `meta:${passo.modelo}` : "");
  const [aberto, setAberto] = useState(false);
  const [aba, setAba] = useState<Aba>("meta");
  const [busca, setBusca] = useState("");
  const [visto, setVisto] = useState("");
  const opcoes = opcoesDe(modelos, prontas ?? []).map((o) => ({ ...o, naoServe: o.naoServe || (barrar?.(o.aba, o.botao) ?? "") }));
  const atual = opcoes.find((o) => o.chave === chaveAtual);
  const t = semAcento(busca.trim());
  const achados = opcoes.filter((o) => !t || semAcento(`${o.nome} ${o.grupo} ${o.cabecalho ?? ""} ${o.corpo}`).includes(t));
  const daAba = achados.filter((o) => o.aba === aba).sort((a, z) => a.nome.localeCompare(z.nome));
  const servem = daAba.filter((o) => !o.naoServe);
  const naoServem = daAba.filter((o) => o.naoServe);
  // "Sem categoria" por último
  const grupos = [...new Set(servem.map((o) => o.grupo))].sort((a, z) => Number(!a) - Number(!z) || a.localeCompare(z));
  const mostrado = daAba.find((o) => o.chave === visto);
  const mudouNoCrm = passo.pronta && atual && !atual.naoServe && atual.corpo !== passo.previa;

  const linha = (o: Opcao) => (
    <li key={o.chave}>
      <button type="button" aria-pressed={visto === o.chave} className="w-full text-left text-xs p-2 rounded-lg" style={{ border: `1px solid ${visto === o.chave ? "var(--primary)" : "var(--border)"}`, color: "var(--text-primary)", opacity: o.naoServe ? 0.65 : 1 }} onClick={() => setVisto(o.chave)}>
        <b>{o.nome}</b>{o.naoServe && ` · não serve: ${o.naoServe}`}
      </button>
    </li>
  );

  return (
    <div className="flex flex-col gap-2 w-full">
      <div className="flex items-center gap-2 flex-wrap">
        <span className="text-xs">
          {chaveAtual ? <>{passo.pronta ? (passo.pronta.startsWith("rapida:") ? "Resposta rápida" : "Mensagem pronta") : "Modelo da Meta"}: <b>{atual?.nome ?? (passo.modelo || (carregando ? "lendo…" : "não achei no CRM"))}</b></> : "Nenhuma mensagem escolhida"}
        </span>
        <button type="button" className="controle" aria-expanded={aberto} aria-controls={idLista} aria-label={`${chaveAtual ? "Trocar" : "Escolher"} mensagem · ${rotulo}`} onClick={() => { setAberto((x) => !x); setVisto(chaveAtual); setAba(atual?.aba ?? "meta"); }}>
          {aberto ? "Fechar" : chaveAtual ? "Trocar mensagem" : "Escolher mensagem"}
        </button>
        {mudouNoCrm && <button type="button" className="controle" onClick={() => onEscolher(atual.escolha)}>O texto mudou no CRM: atualizar</button>}
      </div>
      {passo.pronta && <span className="text-xs" style={{ color: "var(--text-secondary)" }}>Só sai até 24 h depois da última mensagem do aluno.</span>}
      {!aberto && chaveAtual && (passo.previa || atual) && <Balao cabecalho={passo.pronta ? undefined : atual?.cabecalho} texto={passo.pronta ? passo.previa : atual?.corpo ?? passo.previa} botao={passo.pronta ? undefined : atual?.botao} />}
      {aberto && (
        <div id={idLista} className="flex flex-col gap-2 p-2 rounded-lg" style={{ border: "1px solid var(--border)" }}>
          <div role="group" aria-label={`Tipo de mensagem · ${rotulo}`} className="flex gap-2 flex-wrap">
            {ABAS.map((a) => (
              <button key={a.id} type="button" aria-pressed={aba === a.id} className={aba === a.id ? "controle controle-primario" : "controle"} onClick={() => setAba(a.id)}>
                {a.nome} ({achados.filter((o) => o.aba === a.id).length})
              </button>
            ))}
          </div>
          <span className="text-xs" style={{ color: "var(--text-secondary)" }}>{ABAS.find((a) => a.id === aba)!.ajuda}</span>
          <input className={CLASSE_CAMPO} aria-label={`Buscar mensagem · ${rotulo}`} placeholder="Busque pelo nome, categoria ou uma palavra do texto" value={busca} onChange={(e) => setBusca(e.target.value)} />
          <span role="status" className="text-xs">
            {carregando ? "Lendo as mensagens…" : aba !== "meta" && !prontas ? "Atualize o serviço para ver estas mensagens." : daAba.length ? "" : busca ? "Nada encontrado aqui." : "Nenhuma mensagem deste tipo no CRM."}
          </span>
          <div className="flex flex-col gap-2 overflow-y-auto" style={{ maxHeight: 260 }}>
            {grupos.map((g) => (
              <section key={g} aria-label={g || "Sem categoria"} className="flex flex-col gap-1">
                <h5 className="text-xs font-bold m-0" style={{ color: "var(--text-secondary)" }}>{g || "Sem categoria"}</h5>
                <ul className="m-0 p-0 flex flex-col gap-1" style={{ listStyle: "none" }}>{servem.filter((o) => o.grupo === g).map(linha)}</ul>
              </section>
            ))}
            {naoServem.length > 0 && (
              <details open={Boolean(t) || undefined}>
                <summary className="text-xs cursor-pointer">Não servem ({naoServem.length})</summary>
                <ul className="m-0 mt-1 p-0 flex flex-col gap-1" style={{ listStyle: "none" }}>{naoServem.map(linha)}</ul>
              </details>
            )}
          </div>
          {mostrado && (
            <>
              <Balao cabecalho={mostrado.cabecalho} texto={mostrado.corpo} botao={mostrado.botao} />
              <button type="button" className="controle controle-primario self-start" disabled={Boolean(mostrado.naoServe)} onClick={() => { onEscolher(mostrado.escolha); setAberto(false); }}>Usar esta mensagem</button>
            </>
          )}
        </div>
      )}
    </div>
  );
}
