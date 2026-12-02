import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Selo } from "../Selo";
import { CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";
import { Sub, Tabela } from "../ui/Tabela";
import { chavesRegua } from "./dados";
import type { ConfigFollowups, Regua, RespostaRegua } from "./tipos";

const NOME_GRUPO: Record<string, string> = {
  prova: "Vestibular (Múltipla Escolha e Redação)",
  enem: "ENEM",
  documentos: "Transferência e Segunda Graduação",
  pos: "Pós e MBA",
};

const COLUNAS = [
  { chave: "situacao", titulo: "Situação" },
  { chave: "tag", titulo: "Tag no card" },
  { chave: "cad", titulo: "Aviso ao atendente (dias)" },
];

/** "1, 3" → [1, 3] (decimal com ponto: 0.5 = 12 h); vazio → []; inválido → null. */
export function lerDias(t: string): number[] | null {
  const partes = t.split(/[,;\s]+/).map((x) => x.trim()).filter(Boolean);
  const dias = partes.map((x) => Number(x));
  if (dias.some((d) => !Number.isFinite(d) || d < 0 || d > 60) || dias.length > 10) return null;
  return dias;
}

interface Linha {
  id: string;
  rotulo: string;
  tags: string[];
  acao: string;
  padrao: number[];
}

/** Situações agrupadas (as formas do mesmo grupo dividem a cadência; cada uma tem a sua tag). */
export function linhasPorGrupo(r: Regua): { grupo: string; linhas: Linha[] }[] {
  const out: { grupo: string; linhas: Linha[] }[] = [];
  for (const f of r.situacoesFollowup ?? []) {
    let g = out.find((x) => x.grupo === f.grupo);
    if (!g) out.push((g = { grupo: f.grupo, linhas: [] }));
    for (const s of f.situacoes) {
      const l = g.linhas.find((x) => x.id === s.id);
      if (l) {
        if (!l.tags.includes(s.tag)) l.tags.push(s.tag);
      } else g.linhas.push({ id: s.id, rotulo: s.rotulo, tags: [s.tag], acao: s.acao, padrao: s.cadenciaPadrao });
    }
  }
  return out;
}

/**
 * "Situações e follow-ups": a tag "<Forma> · <Situação>" que o serviço mantém no card (uma por vez) e os dias em que
 * avisa o atendente enquanto a inscrição continua na situação. Ligar e salvar: admin, com confirmação.
 */
export function CartaoFollowups({ regua, onAviso }: { regua: Regua; onAviso: (texto: string) => void }) {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const fu = (regua.editavel?.followups ?? null) as ConfigFollowups | null;
  const grupos = linhasPorGrupo(regua);
  const [rascunho, setRascunho] = useState<Record<string, string>>({});
  const [pedido, setPedido] = useState<{ titulo: string; texto: string; acao: string; perigo?: boolean; corpo: unknown; aviso: string } | null>(null);
  const [erro, setErro] = useState("");

  // serviço antigo (sem follow-ups): nada a mostrar
  if (!fu || !grupos.length) return null;

  const diasDe = (l: Linha) => fu.situacoes?.[l.id]?.atendente ?? l.padrao;
  const texto = (l: Linha) => rascunho[l.id] ?? diasDe(l).join(", ");

  async function rodar(corpo: unknown, aviso: string): Promise<string | void> {
    const r = await chamarBruto<{ regua?: Regua }>("orq/regua", { method: "PUT", corpo });
    if (!r.ok) return erroDe(r);
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    else void cliente.invalidateQueries({ queryKey: chavesRegua.regua });
    setRascunho({});
    onAviso(aviso);
  }

  function alternar() {
    const ativo = !fu!.ativo;
    setPedido({
      titulo: ativo ? "Ligar as tags de situação e os avisos ao atendente?" : "Desligar os follow-ups?",
      texto: ativo
        ? "Na próxima rodada (até 15 min) o serviço grava em cada card acompanhado a tag da situação e, nos dias da tabela, deixa uma nota para o atendente. Nenhuma mensagem vai ao aluno."
        : "O serviço para de trocar as tags de situação e de avisar o atendente. As tags que já estão nos cards ficam.",
      acao: ativo ? "Ligar" : "Desligar",
      perigo: ativo,
      corpo: { followups: { ativo } },
      aviso: ativo ? "Follow-ups ligados." : "Follow-ups desligados.",
    });
  }

  function salvar() {
    setErro("");
    const situacoes: Record<string, { atendente: number[] }> = {};
    const mudou: string[] = [];
    for (const g of grupos)
      for (const l of g.linhas) {
        const t = rascunho[l.id];
        if (t === undefined) continue;
        const dias = lerDias(t);
        if (!dias) return setErro(`"${l.rotulo}": use dias de 0 a 60 separados por vírgula (ex.: 1, 3).`);
        if (JSON.stringify(dias) === JSON.stringify(diasDe(l))) continue;
        situacoes[l.id] = { atendente: dias };
        mudou.push(`${NOME_GRUPO[g.grupo] ?? g.grupo} · ${l.rotulo}`);
      }
    if (!mudou.length) return setErro("Nada mudou.");
    setPedido({
      titulo: "Salvar os dias dos avisos?",
      texto: `Muda: ${mudou.join("; ")}.`,
      acao: "Salvar",
      corpo: { followups: { situacoes } },
      aviso: `Follow-ups salvos: ${mudou.join("; ")}.`,
    });
  }

  const h = fu.horario;
  const dias = ["dom", "seg", "ter", "qua", "qui", "sex", "sáb"];
  return (
    <section aria-label="Situações e follow-ups" className="flex flex-col gap-3 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <div className="flex items-center gap-2 flex-wrap">
        <h4 className="text-[11px] font-bold uppercase tracking-[0.08em] m-0" style={{ color: "var(--text-secondary)" }}>Situações e follow-ups</h4>
        <Selo tom={fu.ativo ? "ok" : "atencao"} ponto>{fu.ativo ? "Ligados" : "Desligados"}</Selo>
        {admin && (
          <button type="button" className={fu.ativo ? "controle" : "controle controle-primario"} onClick={alternar}>
            {fu.ativo ? "Desligar" : "Ligar"}
          </button>
        )}
      </div>
      <p className="text-xs m-0" style={{ color: "var(--text-secondary)" }}>
        {"Cada card acompanhado leva uma tag de situação por vez (a nova substitui a anterior). Enquanto a inscrição continua na situação, o atendente recebe uma nota nos dias abaixo"}
        {fu.tagAtendente ? `, com a tag "${fu.tagAtendente}"` : ""}
        {h ? `. Horário: ${h.dias.map((d) => dias[d]).join(", ")}, das ${h.inicio} às ${h.fim}.` : "."}
        {" Mensagens ao aluno ficam para a próxima etapa."}
      </p>
      {grupos.map((g) => (
        <div key={g.grupo} className="flex flex-col gap-1">
          <h5 className="text-sm font-bold m-0" style={{ color: "var(--text-primary)" }}>{NOME_GRUPO[g.grupo] ?? g.grupo}</h5>
          <Tabela legenda={`Situações · ${NOME_GRUPO[g.grupo] ?? g.grupo}`} colunas={COLUNAS} vazio="Sem situações.">
            {g.linhas.map((l) => (
              <tr key={l.id}>
                <td>
                  <b>{l.rotulo}</b>
                  {l.acao && <Sub>{l.acao}</Sub>}
                </td>
                <td className="text-xs">{l.tags.join(" / ")}</td>
                <td>
                  {admin ? (
                    <input
                      className={CLASSE_CAMPO}
                      style={{ maxWidth: 140 }}
                      aria-label={`Dias do aviso ao atendente · ${l.rotulo}`}
                      value={texto(l)}
                      placeholder="sem aviso"
                      inputMode="text"
                      onChange={(e) => setRascunho((x) => ({ ...x, [l.id]: e.target.value }))}
                    />
                  ) : (
                    <span className="text-sm">{diasDe(l).length ? diasDe(l).join(", ") : "sem aviso"}</span>
                  )}
                </td>
              </tr>
            ))}
          </Tabela>
        </div>
      ))}
      {admin && (
        <div className="flex items-center gap-2 flex-wrap">
          <button type="button" className="controle controle-primario" onClick={salvar} disabled={!Object.keys(rascunho).length}>
            Salvar os dias
          </button>
          {erro && (
            <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>
              {erro}
            </span>
          )}
        </div>
      )}
      {pedido && (
        <ConfirmarAcao
          titulo={pedido.titulo}
          texto={pedido.texto}
          acao={pedido.acao}
          perigo={pedido.perigo}
          onConfirmar={() => rodar(pedido.corpo, pedido.aviso)}
          onCancelar={() => setPedido(null)}
        />
      )}
    </section>
  );
}
