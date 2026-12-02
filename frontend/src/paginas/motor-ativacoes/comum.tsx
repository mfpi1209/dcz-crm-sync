import type { ReactNode } from "react";
import { navegador } from "../../api";

/** Rótulos, formatos e chamadas comuns dos blocos do Motor de Ativações (mesmos textos da tela antiga). */

export const MENSAGENS: Record<string, string> = {
  lembrete_dia10: "Lembrete do dia 10",
  aviso_calouro: "Aviso do calouro (1ª mensalidade)",
  reconhecimento: "Reconhecimento (em dia)",
  lembrete_dia25: "Lembrete do dia 25",
  recuperacao: "Conversa de recuperação",
  firme: "Mensagem firme",
};
export const FRENTES: Record<string, string> = { dia10: "Dia 10", dia25: "Dia 25", recuperacao: "Recuperação" };
export type Tom = "ok" | "aviso" | "ruim" | "neutro";
export const STATUS_LOTE: Record<string, [string, Tom]> = {
  planejado: ["Planejado", "neutro"],
  simulado: ["Liberado (simulação)", "ok"],
  enviando: ["Enviando", "ok"],
  cancelado: ["Cancelado", "ruim"],
  pausado: ["Pausado", "aviso"],
  concluido: ["Concluído", "neutro"],
  adiado: ["Adiado", "aviso"],
  recusado: ["Recusado", "ruim"],
};
export const DECISAO: Record<string, [string, Tom]> = { liberar: ["Libera", "ok"], segurar: ["Segura", "aviso"], pausar: ["Pausa", "ruim"] };
export const EXCLUSAO: Record<string, string> = {
  grupo_de_controle: "grupo de controle",
  situacao_diferente_de_em_curso: "fora de Em Curso",
  sem_telefone: "sem telefone",
  erro_131026: "número com erro 131026",
  recusou_mensagens: "recusou mensagens",
  ja_recebeu_hoje: "já recebeu hoje",
  limite_de_mensagens_no_ciclo: "limite de 2 no ciclo",
  ja_recebeu_desta_frente_no_ciclo: "já recebeu desta frente",
  ja_recebeu_esta_mensagem_no_ciclo: "já recebeu esta mensagem",
  declarou_pagamento: "declarou pagamento",
  negocio_em_dois_niveis: "negócio em dois níveis",
  fora_do_nivel_do_piloto: "fora da graduação",
  reclamou_no_ciclo: "reclamou no ciclo",
  numero_errado: "número errado",
  fica_para_outro_dia: "fica para outro dia",
};
export const ROTULOS: Record<string, string> = {
  ja_paguei: "Já paguei",
  vai_pagar: "Vai pagar",
  como_pagar: "Como pagar",
  desconto_valor_prazo: "Desconto, valor ou prazo",
  negociar: "Negociar",
  cancelar_trancar: "Cancelar ou trancar",
  pediu_parar: "Pediu para parar",
  reclamou: "Reclamou",
  numero_errado: "Número errado",
  outro_assunto: "Outro assunto",
  sem_conteudo: "Sem conteúdo",
  silenciar: "Não precisa lembrar",
  continuar: "Continuar lembrando",
  aguardando: "Aguardando classificação",
};

export const COR: Record<Tom, string> = { ok: "var(--positivo)", aviso: "#f59e0b", ruim: "var(--negativo)", neutro: "var(--text-muted)" };

export const num = (n: number | null | undefined): string => (n == null ? "—" : Number(n).toLocaleString("pt-BR"));

export function hora(iso?: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit", timeZone: "America/Sao_Paulo" });
}
export function diaHora(iso?: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", timeZone: "America/Sao_Paulo" });
}
export function dia(isoDia: string): string {
  const [a, m, d] = isoDia.split("-").map(Number);
  return new Date(a, m - 1, d).toLocaleDateString("pt-BR", { weekday: "short", day: "2-digit", month: "2-digit" });
}

/** Chamada às APIs do motor: devolve a mensagem do servidor no erro (inclusive no 403), como a antiga. */
export async function chamar<T>(url: string, init?: { method?: string; corpo?: unknown }, padrao = "Falha na chamada."): Promise<T> {
  const r = await fetch(url, {
    method: init?.method,
    credentials: "same-origin",
    headers: init?.corpo === undefined ? { Accept: "application/json" } : { Accept: "application/json", "Content-Type": "application/json" },
    body: init?.corpo === undefined ? undefined : typeof init.corpo === "string" ? init.corpo : JSON.stringify(init.corpo),
  });
  if (r.status === 401) {
    navegador.irPara("/login");
    throw new Error("Sessão expirada");
  }
  let corpo: any = {};
  try {
    corpo = await r.json();
  } catch {
    corpo = {};
  }
  if (!r.ok || corpo?.ok === false) throw new Error(corpo?.error || padrao);
  return corpo as T;
}

export function Selo({ tom, children, titulo }: { tom: Tom; children: ReactNode; titulo?: string }) {
  return (
    <span className="inline-flex items-center gap-1 px-2.5 py-0.5 rounded-full text-xs font-semibold border" style={{ color: COR[tom], borderColor: "currentColor" }} title={titulo}>
      {children}
    </span>
  );
}

export function Cartao({ rotulo, valor, sub, tom, id }: { rotulo: string; valor: ReactNode; sub?: ReactNode; tom?: Tom; id?: string }) {
  return (
    <div className="cartao p-4">
      <p className="text-[11px] uppercase tracking-wider" style={{ color: "var(--text-muted)" }}>
        {rotulo}
      </p>
      <p className="text-[22px] font-bold tabular-nums mt-1" style={tom ? { color: COR[tom] } : undefined} data-cartao={id}>
        {valor}
      </p>
      <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }} data-cartao-sub={id}>
        {sub}
      </p>
    </div>
  );
}

/** Cabeçalho e células das tabelas do motor. */
export const TH = "text-left text-[11px] uppercase tracking-wider font-semibold px-2.5 py-2 border-b whitespace-nowrap border-[color:var(--border)] text-[color:var(--text-muted)]";
export const TD = "px-2.5 py-2 border-b border-[color:var(--border)] align-top";
export const NUM = "text-right tabular-nums whitespace-nowrap";
