import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useId, useRef, useState } from "react";
import { AvisoErro, AvisoOk, type CorSelo, Selo } from "../assistente/gestao/comum";
import { mcp, pedeFrase } from "./cliente";

/**
 * Peças comuns das telas do MCP externo (Gerenciamento MCP e Minhas conexões MCP).
 * As peças visuais genéricas são as mesmas da Gestão do Assistente IA.
 */
export { AvisoErro, AvisoOk, Selo };
export {
  AREA,
  Caixa,
  Campo,
  Carregando,
  dataHora,
  ENTRADA,
  ESTILO_AREA,
  Indicador,
  JsonDetalhe,
  num,
  qs,
  Secao,
  Tabela,
  textoErro,
  Vazio,
} from "../assistente/gestao/comum";

export const FRASE = "CONFIRMAR";

export const PERFIS_MCP = ["admin", "gestao", "consultor"] as const;
export const ROTULO_PERFIL: Record<string, string> = { admin: "Admin", gestao: "Gestão", consultor: "Consultor" };

export const NIVEIS = ["bloqueado", "proprio", "equipe", "total"] as const;
export const ROTULO_NIVEL: Record<string, string> = { bloqueado: "Bloqueado", proprio: "Próprio", equipe: "Equipe", total: "Total" };

export function ordemNivel(n: string | null | undefined): number {
  const i = NIVEIS.indexOf((n ?? "") as (typeof NIVEIS)[number]);
  return i < 0 ? 0 : i;
}

/** Mesma regra do serviço (`admin_api._amplia`): o nível novo passa do atual? */
export function amplia(novo: string | null, atual: string | null | undefined): boolean {
  return novo !== null && (atual === null || atual === undefined || ordemNivel(novo) > ordemNivel(atual));
}

export const ROTULO_ACAO: Record<string, string> = { leitura: "Leitura", escrita: "Escrita" };

export const RISCO: Record<string, { rotulo: string; cor: CorSelo; ajuda: string }> = {
  consulta: { rotulo: "Consulta", cor: "neutro", ajuda: "Só lê; executa direto quando autorizada." },
  operacional: { rotulo: "Operacional", cor: "primario", ajuda: "Escrita simples; executa direto quando autorizada." },
  sensivel: { rotulo: "Sensível", cor: "aviso", ajuda: "O próprio solicitante confirma no painel." },
  destrutiva: { rotulo: "Destrutiva", cor: "negativo", ajuda: "O solicitante confirma digitando o código." },
  privilegio: { rotulo: "Privilégio", cor: "destaque", ajuda: "Só um administrador confirma, digitando o código." },
};

export function SeloRisco({ risco }: { risco: string }) {
  const r = RISCO[risco];
  return (
    <Selo cor={r?.cor ?? "neutro"} titulo={r?.ajuda}>
      {r?.rotulo ?? risco}
    </Selo>
  );
}

export const STATUS_ACAO: Record<string, { rotulo: string; cor: CorSelo }> = {
  pendente: { rotulo: "Pendente", cor: "aviso" },
  executando: { rotulo: "Executando", cor: "primario" },
  executada: { rotulo: "Executada", cor: "positivo" },
  falhou: { rotulo: "Falhou", cor: "negativo" },
  cancelada: { rotulo: "Cancelada", cor: "neutro" },
  expirada: { rotulo: "Expirada", cor: "neutro" },
  estado_mudou: { rotulo: "Estado mudou", cor: "aviso" },
  negada: { rotulo: "Negada", cor: "negativo" },
};

export function SeloStatus({ status }: { status: string }) {
  const s = STATUS_ACAO[status];
  return <Selo cor={s?.cor ?? "neutro"}>{s?.rotulo ?? status}</Selo>;
}

/** `?acao=<id>` da barra de endereço (link mandado pelo cliente externo para confirmar uma ação). */
export function acaoDaUrl(): string | null {
  const v = new URLSearchParams(window.location.search).get("acao");
  return v && /^[0-9a-fA-F-]{8,64}$/.test(v) ? v : null;
}

// ── copiar ─────────────────────────────────────────────────────────────
export function BotaoCopiar({ texto, rotulo = "Copiar", descricao }: { texto: string; rotulo?: string; descricao?: string }) {
  const [estado, setEstado] = useState<"" | "ok" | "erro">("");
  async function copiar() {
    try {
      await navigator.clipboard.writeText(texto);
      setEstado("ok");
    } catch {
      setEstado("erro");
    }
  }
  return (
    <span className="inline-flex items-center gap-2">
      <button type="button" className="controle inline-flex items-center gap-1" aria-label={descricao ?? rotulo} onClick={() => void copiar()}>
        <span className="material-symbols-outlined text-[16px]" aria-hidden>
          {estado === "ok" ? "check" : "content_copy"}
        </span>
        {estado === "ok" ? "Copiado" : rotulo}
      </button>
      {estado === "erro" && (
        <span className="text-xs" role="alert" style={{ color: "var(--negativo)" }}>
          Não consegui copiar: selecione o texto e copie.
        </span>
      )}
    </span>
  );
}

/** Texto só de leitura com o botão copiar ao lado (endereço do MCP, credencial). */
export function TextoCopiavel({ rotulo, texto }: { rotulo: string; texto: string }) {
  const id = useId();
  return (
    <div className="flex flex-col gap-1 min-w-0">
      <label className="rotulo" htmlFor={id}>
        {rotulo}
      </label>
      <div className="flex flex-wrap items-center gap-2 min-w-0">
        <input id={id} readOnly value={texto} className="controle font-normal font-mono flex-1 min-w-[220px]" onFocus={(e) => e.currentTarget.select()} />
        <BotaoCopiar texto={texto} descricao={`Copiar ${rotulo.toLowerCase()}`} />
      </div>
    </div>
  );
}

// ── confirmação ────────────────────────────────────────────────────────
/**
 * Pedido de confirmação.
 * - `exige: "frase"`: confirmação reforçada. A pessoa DIGITA "CONFIRMAR" (nunca vem preenchido);
 *   o texto digitado vai no corpo (`confirmacao`) e o serviço confere de novo.
 * - `exige: "codigo"`: ação pendente destrutiva ou de privilégio; a pessoa digita o código de 6 caracteres.
 * - sem `exige`: só "tem certeza?".
 */
export interface Pedido {
  titulo: string;
  texto: ReactNode;
  acao: string;
  exige?: "frase" | "codigo" | null;
  perigo?: boolean;
  executar: (digitado?: string) => Promise<unknown>;
  sucesso?: string | ((r: unknown) => string | null);
  depois?: (r: unknown) => void;
}

const FOCAVEIS = 'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

export function DialogoConfirmacao({ pedido, onFechar, onConcluido }: { pedido: Pedido; onFechar: () => void; onConcluido: (r: unknown) => void }) {
  const idTitulo = useId();
  const idTexto = useId();
  const idCampo = useId();
  const caixa = useRef<HTMLDivElement>(null);
  const voltar = useRef<HTMLButtonElement>(null);
  const campo = useRef<HTMLInputElement>(null);
  const [digitado, setDigitado] = useState("");
  const [ocupado, setOcupado] = useState(false);
  const [erro, setErro] = useState<unknown>(null);
  const exige = pedido.exige ?? null;

  useEffect(() => {
    const origem = document.activeElement as HTMLElement | null;
    (campo.current ?? voltar.current)?.focus();
    return () => origem?.focus?.();
  }, []);

  const pronto = exige === "frase" ? digitado.trim() === FRASE : exige === "codigo" ? digitado.trim().length === 6 : true;

  async function confirmar() {
    if (!pronto || ocupado) return;
    setOcupado(true);
    setErro(null);
    try {
      const r = await pedido.executar(exige ? digitado.trim() : undefined);
      onConcluido(r);
    } catch (e) {
      setErro(e);
      setOcupado(false);
    }
  }

  function teclado(ev: React.KeyboardEvent) {
    if (ev.key === "Escape") {
      ev.stopPropagation();
      if (!ocupado) onFechar();
      return;
    }
    if (ev.key !== "Tab") return;
    const itens = Array.from(caixa.current?.querySelectorAll<HTMLElement>(FOCAVEIS) ?? []);
    if (!itens.length) return;
    const primeiro = itens[0];
    const ultimo = itens[itens.length - 1];
    if (ev.shiftKey && document.activeElement === primeiro) {
      ev.preventDefault();
      ultimo.focus();
    } else if (!ev.shiftKey && document.activeElement === ultimo) {
      ev.preventDefault();
      primeiro.focus();
    }
  }

  const corPerigo = pedido.perigo ? { background: "var(--negativo)", borderColor: "var(--negativo)", color: "#fff" } : undefined;

  return (
    <div className="fixed inset-0 z-[90] flex items-center justify-center p-4 fundo-gaveta" onKeyDown={teclado}>
      <div
        ref={caixa}
        role="dialog"
        aria-modal="true"
        aria-labelledby={idTitulo}
        aria-describedby={idTexto}
        className="cartao p-5 flex flex-col gap-3 w-full max-w-md"
        style={{ background: "var(--bg-card)", boxShadow: "0 20px 50px -12px rgba(2, 8, 20, 0.45)" }}
      >
        <h3 id={idTitulo} className="text-base font-bold flex items-center gap-2" style={{ color: "var(--text-primary)" }}>
          {exige === "frase" && (
            <span className="material-symbols-outlined text-[20px]" aria-hidden style={{ color: "var(--aviso)" }}>
              shield_lock
            </span>
          )}
          {pedido.titulo}
        </h3>
        <div id={idTexto} className="text-sm flex flex-col gap-2" style={{ color: "var(--text-secondary)" }}>
          {pedido.texto}
          {exige === "frase" && (
            <p className="text-xs">
              Confirmação reforçada: a mudança amplia acesso ou privilégio e fica na auditoria com o seu usuário.
            </p>
          )}
        </div>
        {exige && (
          <div className="flex flex-col gap-1">
            <label className="rotulo" htmlFor={idCampo}>
              {exige === "frase" ? `Digite ${FRASE} para continuar` : "Código de confirmação (6 caracteres)"}
            </label>
            <input
              ref={campo}
              id={idCampo}
              className="controle font-normal font-mono uppercase tracking-widest"
              value={digitado}
              autoComplete="off"
              spellCheck={false}
              maxLength={exige === "codigo" ? 6 : 20}
              onChange={(e) => setDigitado(exige === "codigo" ? e.target.value.toUpperCase() : e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") void confirmar();
              }}
              disabled={ocupado}
            />
            {exige === "codigo" && (
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>
                Digite o código de 6 caracteres mostrado acima (ele só aparece aqui no painel, nunca no cliente externo).
              </span>
            )}
          </div>
        )}
        {erro ? <AvisoErro erro={erro} /> : null}
        <div className="flex justify-end gap-2 flex-wrap">
          <button ref={voltar} type="button" className="controle" disabled={ocupado} onClick={onFechar}>
            Voltar
          </button>
          <button type="button" className="controle controle-primario" style={corPerigo} disabled={!pronto || ocupado} aria-busy={ocupado} onClick={() => void confirmar()}>
            {ocupado ? "Aguarde…" : pedido.acao}
          </button>
        </div>
      </div>
    </div>
  );
}

/**
 * Estado de confirmação de uma aba: `pedir` abre o diálogo; `rodar` envia direto (mudança que não amplia)
 * e, se o serviço ainda assim exigir a frase, abre o diálogo da confirmação reforçada.
 */
export function useConfirmacao() {
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const [ok, setOk] = useState<string | null>(null);
  const [erro, setErro] = useState<unknown>(null);
  const [ocupado, setOcupado] = useState(false);

  function concluir(p: Pedido, r: unknown) {
    setOk((typeof p.sucesso === "function" ? p.sucesso(r) : p.sucesso) ?? null);
    p.depois?.(r);
  }

  function pedir(p: Pedido) {
    setOk(null);
    setErro(null);
    setPedido(p);
  }

  async function rodar(p: Pedido) {
    setOk(null);
    setErro(null);
    setOcupado(true);
    try {
      concluir(p, await p.executar(undefined));
    } catch (e) {
      if (pedeFrase(e)) setPedido({ ...p, exige: "frase" });
      else setErro(e);
    } finally {
      setOcupado(false);
    }
  }

  /** `precisa` = a mudança amplia acesso (mesma regra do serviço): pede a frase; senão envia direto. */
  function enviar(p: Pedido, precisa: boolean) {
    if (precisa) pedir({ ...p, exige: "frase" });
    else void rodar(p);
  }

  const dialogo = pedido ? (
    <DialogoConfirmacao
      pedido={pedido}
      onFechar={() => setPedido(null)}
      onConcluido={(r) => {
        setPedido(null);
        concluir(pedido, r);
      }}
    />
  ) : null;

  const mensagens = (
    <>
      <AvisoOk texto={ok} />
      {erro ? <AvisoErro erro={erro} /> : null}
    </>
  );

  return { pedir, rodar, enviar, dialogo, mensagens, ok, erro, ocupado, limpar: () => (setOk(null), setErro(null)) };
}

// ── listas compartilhadas da gestão ──────────────────────────────────────
export interface UsuarioMcp {
  id: number;
  username: string;
  role: string;
  categoria: string;
  perfil_deduzido: string;
  perfil: string | null;
  liberado: boolean;
  automacao: boolean;
  observacao: string;
  equipes: string[];
  conexoes_ativas: number;
}

export const CHAVE_USUARIOS = ["mcp-admin", "usuarios"];

export function useUsuariosMcp(ativo = true) {
  return useQuery({
    queryKey: CHAVE_USUARIOS,
    queryFn: () => mcp<{ usuarios: UsuarioMcp[] }>("/usuarios"),
    enabled: ativo,
    staleTime: 60_000,
  });
}

/** Nome do usuário pelo id (cai para "#id" sem a lista). */
export function useNomeUsuario(ativo = true): (id: number | null | undefined) => string {
  const q = useUsuariosMcp(ativo);
  const mapa = new Map((q.data?.usuarios ?? []).map((u) => [u.id, u.username]));
  return (id) => {
    if (id === null || id === undefined) return "—";
    const n = mapa.get(id);
    return n ? `${n} (#${id})` : `#${id}`;
  };
}

export interface RespostaPermissoes {
  recursos: Record<string, { rotulo: string; tipo: string }>;
  perfis: string[];
  acoes: string[];
  niveis: string[];
  teto: Record<string, string>;
  matriz: Record<string, { gravado: string | null; padrao: string | null }>;
}

export const CHAVE_PERMISSOES = ["mcp-admin", "permissoes"];

export function usePermissoesMcp() {
  return useQuery({ queryKey: CHAVE_PERMISSOES, queryFn: () => mcp<RespostaPermissoes>("/permissoes") });
}

export interface Ferramenta {
  nome: string;
  titulo: string;
  descricao: string;
  recurso: string;
  acao: string;
  risco: string;
  origem: string;
  fonte: string;
  nivel_minimo: string;
  so_admin: boolean;
  precisa_contato: boolean;
  confirmacao: boolean;
  padrao_ligada: boolean;
  ligada: boolean;
  exigir_confirmacao: boolean;
  parametros: Record<string, unknown>;
}

export const CHAVE_FERRAMENTAS = ["mcp-admin", "ferramentas"];

export function useFerramentasMcp() {
  return useQuery({ queryKey: CHAVE_FERRAMENTAS, queryFn: () => mcp<{ ferramentas: Ferramenta[] }>("/ferramentas") });
}

export interface RespostaClientes {
  clientes: {
    client_id: string;
    tipo: string;
    nome: string;
    redirect_uris: string[];
    plataforma: string;
    status: "ativo" | "bloqueado";
    created_at: string | null;
    last_used_at: string | null;
  }[];
  regras: { id: number; alvo: string; recurso: string; leitura: boolean; escrita: boolean; updated_at?: string | null }[];
  plataformas: Record<string, string>;
}

export const CHAVE_CLIENTES = ["mcp-admin", "clientes"];

export function useClientesMcp() {
  return useQuery({ queryKey: CHAVE_CLIENTES, queryFn: () => mcp<RespostaClientes>("/clientes") });
}
