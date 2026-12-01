import { useEffect, useRef } from "react";
import type { MensagemRegua } from "./tipos";

const icone = (nome: string) => <span className="material-symbols-outlined text-[14px] align-[-3px]" aria-hidden>{nome}</span>;

/** Balão do WhatsApp: cabeçalho, texto do modelo, hora e botão. `aviso` marca o balão como "não confirmado". */
export function Balao({ m, hora, aviso }: { m: MensagemRegua; hora?: string; aviso?: string }) {
  return (
    <div
      data-testid="balao"
      className="max-w-full rounded-[0_10px_10px_10px] px-[9px] pt-1.5 pb-1 text-[13px] leading-[1.4]"
      style={{
        background: "var(--rg-wa-balao)",
        color: "var(--rg-wa-texto)",
        boxShadow: "0 1px .5px rgba(11, 20, 26, .13)",
        outline: aviso ? "1px dashed var(--rg-wa-meta)" : undefined,
        outlineOffset: -1,
      }}
    >
      {aviso && (
        <span className="flex items-center gap-1 text-[11px] font-semibold mb-1" style={{ color: "var(--rg-wa-meta)" }}>
          {icone("help")} {aviso}
        </span>
      )}
      {m.cabecalho && <b className="block mb-1">{m.cabecalho}</b>}
      <div className="whitespace-pre-wrap break-words">{m.previa || "(texto do modelo não guardado no serviço)"}</div>
      {hora && (
        <span className="block text-right text-[11px] mt-0.5" style={{ color: "var(--rg-wa-meta)" }}>
          {hora}
        </span>
      )}
      {(m.botaoTexto || m.botao) && (
        <span
          className="block text-center font-semibold pt-[7px] pb-[3px] mt-1.5 -mx-[9px]"
          style={{ color: "var(--rg-wa-link)", borderTop: "1px solid rgba(134, 150, 160, .25)" }}
        >
          ↗ {m.botaoTexto || "Abrir link"}
        </span>
      )}
    </div>
  );
}

export type EstadoItem = "recebe" | "incerto" | "sem-mensagem" | "desligada" | "sem-leitura";

export interface ItemCelular {
  chave: string;
  hora: string;
  nome: string;
  estado: EstadoItem;
  m?: MensagemRegua | null;
}

const AVISO: Record<string, { fundo: string; cor: string }> = {
  "sem-mensagem": { fundo: "var(--insa-err-bg)", cor: "var(--insa-err)" },
  desligada: { fundo: "var(--insa-warn-bg)", cor: "var(--insa-warn)" },
  "sem-leitura": { fundo: "var(--insa-neutral-bg)", cor: "var(--insa-neutral)" },
};

function textoAviso(i: ItemCelular) {
  if (i.estado === "sem-mensagem") return `${i.hora} · ${i.nome}: nenhuma mensagem configurada`;
  if (i.estado === "desligada") return `${i.hora} · ${i.nome}: automação desligada, não chega`;
  return `${i.hora} · ${i.nome}: CRM Bwipo não lido`;
}

/** Celular do WhatsApp do aluno: mensagens que chegam, as que não chegam e as não confirmadas. */
export function CelularWhatsApp({ itens, topo }: { itens: ItemCelular[]; topo: string }) {
  const caixa = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (caixa.current) caixa.current.scrollTop = caixa.current.scrollHeight;
  }, [itens]);
  return (
    <div role="region" aria-label="WhatsApp do aluno" className="rounded-[30px] p-2.5" style={{ background: "var(--rg-wa-aparelho)", boxShadow: "0 20px 50px -12px rgba(2, 8, 20, .45)" }}>
      <div className="rounded-[22px] overflow-hidden flex flex-col h-[560px]" style={{ background: "var(--rg-wa-fundo)" }}>
        <div className="flex items-center justify-between gap-2 px-3.5 py-3 text-sm font-semibold text-white" style={{ background: "var(--rg-wa-topo)" }}>
          <span>{icone("account_circle")} Cruzeiro do Sul EAD</span>
          <small className="font-normal opacity-85 tabular-nums">{topo}</small>
        </div>
        <div ref={caixa} className="flex-1 overflow-y-auto px-2.5 py-3 flex flex-col gap-2">
          {itens.length === 0 ? (
            <p className="m-auto text-center text-xs px-5" style={{ color: "var(--rg-wa-meta)" }}>
              As mensagens que o aluno recebe aparecem aqui.
            </p>
          ) : (
            itens.map((i, k) =>
              (i.estado === "recebe" || (i.estado === "incerto" && i.m?.previa)) && i.m ? (
                <div key={`${i.chave}-${k}`} className="self-start max-w-[94%]">
                  <Balao m={i.m} hora={i.hora} aviso={i.estado === "incerto" ? "Não confirmado: o painel não leu o CRM Bwipo" : undefined} />
                </div>
              ) : (
                <div
                  key={`${i.chave}-${k}`}
                  className="self-center max-w-[96%] text-center text-xs font-semibold px-2.5 py-1.5 rounded-lg"
                  style={{ background: (AVISO[i.estado] ?? AVISO["sem-leitura"]).fundo, color: (AVISO[i.estado] ?? AVISO["sem-leitura"]).cor }}
                >
                  {textoAviso(i)}
                </div>
              ),
            )
          )}
        </div>
      </div>
    </div>
  );
}
