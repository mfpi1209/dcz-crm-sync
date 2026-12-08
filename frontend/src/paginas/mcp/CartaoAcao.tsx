import { useEffect, useRef, type ReactNode } from "react";
import type { AcaoMcp } from "./cliente";
import { dataHora, JsonDetalhe, type Pedido, RISCO, SeloRisco, SeloStatus, STATUS_ACAO } from "./comum";

/**
 * Cartão de uma ação pedida por um cliente externo (ChatGPT, Claude…), com a prévia antes/depois,
 * quem pediu, a validade, o status e o resultado. Usado na Gestão (privilégios) e em Minhas conexões.
 */

function Valor({ v }: { v: unknown }) {
  if (v === null || v === undefined || v === "") return <span style={{ color: "var(--text-muted)" }}>—</span>;
  if (typeof v === "boolean") return <>{v ? "sim" : "não"}</>;
  if (typeof v === "object") return <code className="text-[11px] break-all">{JSON.stringify(v)}</code>;
  return <>{String(v)}</>;
}

function Lado({ titulo, valor }: { titulo: string; valor: unknown }) {
  const objeto = valor && typeof valor === "object" && !Array.isArray(valor) ? (valor as Record<string, unknown>) : null;
  return (
    <div className="rounded-[10px] border p-3 min-w-0" style={{ borderColor: "var(--border-subtle)" }} role="group" aria-label={titulo}>
      <p className="rotulo mb-1">{titulo}</p>
      {objeto ? (
        <dl className="text-xs grid grid-cols-[auto_1fr] gap-x-3 gap-y-0.5">
          {Object.entries(objeto).map(([k, v]) => (
            <div key={k} className="contents">
              <dt style={{ color: "var(--text-muted)" }}>{k}</dt>
              <dd className="break-words min-w-0">
                <Valor v={v} />
              </dd>
            </div>
          ))}
        </dl>
      ) : (
        <p className="text-xs">
          <Valor v={valor} />
        </p>
      )}
    </div>
  );
}

export function textoResultado(r: unknown): string {
  const a = r as Partial<AcaoMcp> | null;
  const s = a?.status ?? "";
  if (s === "executada") return "Ação confirmada e executada.";
  if (s === "estado_mudou") return "O estado mudou desde o pedido: nada foi executado. Peça a ação de novo.";
  if (s === "cancelada") return "Ação cancelada.";
  return `A ação terminou como “${STATUS_ACAO[s]?.rotulo ?? s}”${a?.erro ? `: ${a.erro}` : ""}.`;
}

export function vencida(a: AcaoMcp, agora = Date.now()): boolean {
  return !!a.expira_em && new Date(a.expira_em).getTime() <= agora;
}

/** Pedidos de confirmar e de cancelar uma ação (o caminho muda entre gestão e minhas ações). */
export function pedidosDaAcao(a: AcaoMcp, base: string, rodar: (caminho: string, corpo: unknown) => Promise<unknown>, depois: () => void) {
  const codigo = !!a.precisa_codigo || a.risco === "destrutiva" || a.risco === "privilegio";
  const confirmar: Pedido = {
    titulo: `Confirmar “${a.tool}”`,
    texto: (
      <>
        <span>
          Ao confirmar, a ação é executada <b>agora</b> no painel, com as permissões de quem pediu conferidas de novo. Se o estado mudou desde o
          pedido, nada é executado.
        </span>
        {RISCO[a.risco] && <span className="text-xs">{RISCO[a.risco].ajuda}</span>}
        {a.codigo && (
          <span>
            Código desta ação: <b className="font-mono tracking-widest">{a.codigo}</b>. Digite-o abaixo para confirmar.
          </span>
        )}
      </>
    ),
    acao: "Confirmar e executar",
    exige: codigo ? "codigo" : null,
    perigo: a.risco === "destrutiva",
    executar: (digitado) => rodar(`${base}/${encodeURIComponent(a.id)}/confirmar`, codigo ? { codigo: digitado } : {}),
    sucesso: textoResultado,
    depois,
  };
  const cancelar: Pedido = {
    titulo: `Cancelar “${a.tool}”`,
    texto: "A ação não será executada. Para fazer depois, o cliente externo precisa pedir de novo.",
    acao: "Cancelar ação",
    executar: () => rodar(`${base}/${encodeURIComponent(a.id)}/cancelar`, undefined),
    sucesso: "Ação cancelada.",
    depois,
  };
  return { confirmar, cancelar };
}

export function CartaoAcao({
  acao: a,
  solicitante,
  destaque = false,
  aviso,
  onConfirmar,
  onCancelar,
}: {
  acao: AcaoMcp;
  solicitante?: string;
  destaque?: boolean;
  /** Por que esta pessoa não pode confirmar (ex.: precisa de outro administrador). */
  aviso?: ReactNode;
  onConfirmar?: () => void;
  onCancelar?: () => void;
}) {
  const ref = useRef<HTMLElement>(null);
  useEffect(() => {
    if (destaque) ref.current?.scrollIntoView?.({ block: "center", behavior: "smooth" });
  }, [destaque]);
  const previa = a.previa ?? {};
  const pendente = a.status === "pendente" && !vencida(a);
  return (
    <article
      ref={ref}
      className="cartao p-4 flex flex-col gap-3"
      aria-label={`Ação ${a.tool}`}
      style={destaque ? { outline: "2px solid var(--primary)", outlineOffset: 2 } : undefined}
    >
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="text-sm font-semibold mr-auto break-all">{a.tool}</h3>
        {destaque && (
          <span className="text-[11px] font-semibold" style={{ color: "var(--primary)" }}>
            Aberta pelo link
          </span>
        )}
        <SeloRisco risco={a.risco} />
        <SeloStatus status={a.status === "pendente" && vencida(a) ? "expirada" : a.status} />
      </div>
      <dl className="text-xs grid sm:grid-cols-2 gap-x-6 gap-y-1" style={{ color: "var(--text-secondary)" }}>
        {solicitante && (
          <div>
            <dt className="inline">Pedida por: </dt>
            <dd className="inline font-medium">{solicitante}</dd>
          </div>
        )}
        <div>
          <dt className="inline">Cliente: </dt>
          <dd className="inline">{a.plataforma ?? "—"}</dd>
        </div>
        <div>
          <dt className="inline">Pedida em: </dt>
          <dd className="inline">{dataHora(a.criado_em)}</dd>
        </div>
        <div>
          <dt className="inline">{a.status === "pendente" ? "Vence em: " : "Venceria em: "}</dt>
          <dd className="inline">{dataHora(a.expira_em)}</dd>
        </div>
        {a.finalizado_em && (
          <div>
            <dt className="inline">Finalizada em: </dt>
            <dd className="inline">{dataHora(a.finalizado_em)}</dd>
          </div>
        )}
      </dl>
      <div className="grid gap-2 md:grid-cols-2">
        <Lado titulo="Antes" valor={previa.antes} />
        <Lado titulo="Depois" valor={previa.depois} />
      </div>
      {typeof previa.justificativa === "string" && previa.justificativa && (
        <p className="text-xs">
          <span style={{ color: "var(--text-muted)" }}>Justificativa: </span>
          {previa.justificativa}
        </p>
      )}
      {a.args !== undefined && <JsonDetalhe valor={a.args} rotulo="ver parâmetros (dados pessoais mascarados)" />}
      {a.erro && (
        <p className="text-xs" role="note" style={{ color: "var(--negativo)" }}>
          {a.erro}
        </p>
      )}
      {a.status === "estado_mudou" && <p className="text-xs">O estado mudou desde o pedido: nada foi executado.</p>}
      {a.resultado !== null && a.resultado !== undefined && <JsonDetalhe valor={a.resultado} rotulo="ver resultado" />}
      {pendente && (onConfirmar || onCancelar || aviso) && (
        <div className="flex flex-wrap items-center gap-2">
          {aviso ? (
            <span className="text-xs" style={{ color: "var(--aviso)" }}>
              {aviso}
            </span>
          ) : (
            onConfirmar && (
              <button type="button" className="controle controle-primario" onClick={onConfirmar}>
                Confirmar…
              </button>
            )
          )}
          {onCancelar && (
            <button type="button" className="controle" onClick={onCancelar}>
              Cancelar ação…
            </button>
          )}
        </div>
      )}
    </article>
  );
}
