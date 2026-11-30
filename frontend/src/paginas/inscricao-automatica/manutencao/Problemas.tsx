import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { useNavigate } from "react-router-dom";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Selo } from "../Selo";
import { Alerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { hora } from "../ui/formatoNova";
import { RAIZ_MANUTENCAO, useManutencao } from "./dados";

export function Problemas() {
  const q = useManutencao();
  const navegar = useNavigate();
  const cliente = useQueryClient();
  const [email, setEmail] = useState("");
  const [obs, setObs] = useState("");
  const [erroEmail, setErroEmail] = useState("");
  const [msg, setMsg] = useState<{ tom: "ok" | "erro" | "info"; texto: string } | null>(null);
  const [iniciando, setIniciando] = useState(false);

  async function diagnosticar(corpo: Record<string, string>) {
    setIniciando(true);
    setMsg({ tom: "info", texto: "Iniciando diagnóstico…" });
    try {
      const r = await chamarBruto<{ id?: string }>("manutencao/diagnosticos", { method: "POST", corpo });
      if (!r.ok) {
        setMsg({ tom: "erro", texto: erroDe(r) });
        if (r.http === 412) navegar(`${RAIZ_MANUTENCAO}/chave-ia`); // IA sem chave: leva para cadastrar
        return;
      }
      setMsg(null);
      void cliente.invalidateQueries({ queryKey: [RAIZ, "manutencao"] });
      navegar(`${RAIZ_MANUTENCAO}/diagnostico-ia?id=${encodeURIComponent(r.id ?? "")}`);
    } finally {
      setIniciando(false);
    }
  }

  function porEmail(ev: FormEvent) {
    ev.preventDefault();
    const v = email.trim();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(v)) {
      setErroEmail(v ? "E-mail inválido." : "Informe o e-mail do candidato.");
      return;
    }
    setErroEmail("");
    void diagnosticar({ email: v, observacao: obs.trim() } as Record<string, string>);
  }

  const problemas = q.data?.problemas ?? [];
  const diags = q.data?.diagnosticos ?? [];

  return (
    <div className="flex flex-col gap-5">
      <p className="text-[13px] m-0 max-w-[80ch]" style={{ color: "var(--text-secondary)" }}>
        Execuções da Nova inscrição (desde o último reinício do serviço) que terminaram com problema. A IA investiga e propõe a correção; nada roda sem alguém aplicar.
      </p>
      {q.error && <Alerta tom="erro">Não consegui carregar os problemas ({q.error.message}).</Alerta>}

      <div className="overflow-x-auto">
        <table className="tabela-cartao" aria-label="Problemas">
          <thead>
            <tr>
              {["Hora", "Candidato", "Modo · motor", "Problema", ""].map((c, i) => (
                <th key={i} scope="col" className="text-left uppercase whitespace-nowrap">{c}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {problemas.length === 0 && (
              <tr>
                <td colSpan={5} className="text-center py-5" style={{ color: "var(--text-muted)" }}>
                  Nenhum problema desde o último reinício do serviço.
                </td>
              </tr>
            )}
            {problemas.map((p) => (
              <tr key={p.id}>
                <td className="whitespace-nowrap">{hora(p.criadoEm)}</td>
                <td>
                  {p.nome}
                  <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>{`${p.curso || ""} · ${p.polo || ""}`}</small>
                </td>
                <td>{`${p.modo} · ${p.motor || "http"}`}</td>
                <td>{`${p.status || "?"}${p.erro ? ` — ${String(p.erro).slice(0, 120)}` : ""}`}</td>
                <td className="text-right">
                  <button
                    type="button"
                    className="controle"
                    disabled={iniciando}
                    aria-label={`${p.diagnosticos?.length ? "Diagnosticar de novo" : "Diagnosticar"}: ${p.nome}`}
                    onClick={() => void diagnosticar({ jobId: p.id })}
                  >
                    {p.diagnosticos?.length ? "Diagnosticar de novo" : "Diagnosticar"}
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <form noValidate onSubmit={porEmail} className="grid gap-3 sm:grid-cols-2 items-end" aria-label="Diagnosticar por e-mail">
        <Campo rotulo="Diagnosticar por e-mail (inscrição feita fora da tela)" erro={erroEmail}>
          <input className={CLASSE_CAMPO} type="email" autoComplete="off" placeholder="candidato@exemplo.com" value={email} onChange={(e) => setEmail(e.target.value)} />
        </Campo>
        <Campo rotulo="Observação (opcional)">
          <input className={CLASSE_CAMPO} autoComplete="off" maxLength={1000} placeholder="Ex.: não aparece no SIAA" value={obs} onChange={(e) => setObs(e.target.value)} />
        </Campo>
        <div>
          <button type="submit" className="controle controle-primario" disabled={iniciando}>
            <span className="material-symbols-outlined" aria-hidden>auto_awesome</span>
            Diagnosticar
          </button>
        </div>
      </form>
      {msg && (
        <p role={msg.tom === "erro" ? "alert" : "status"} aria-live="polite" className="text-[13px] m-0" style={{ color: msg.tom === "erro" ? "var(--insa-err)" : "var(--text-secondary)" }}>
          {msg.texto}
        </p>
      )}

      <section aria-label="Diagnósticos recentes" className="flex flex-col gap-2">
        <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>
          Diagnósticos recentes
        </h3>
        <div className="overflow-x-auto">
          <table className="tabela-cartao">
            <thead>
              <tr>
                {["Caso", "Situação", "Resumo", ""].map((c, i) => (
                  <th key={i} scope="col" className="text-left uppercase whitespace-nowrap">{c}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {diags.length === 0 && (
                <tr>
                  <td colSpan={4} className="text-center py-5" style={{ color: "var(--text-muted)" }}>
                    Nenhum diagnóstico ainda.
                  </td>
                </tr>
              )}
              {diags.map((d) => (
                <tr key={d.id}>
                  <td>{d.email || d.jobId || "—"}</td>
                  <td><Selo tom={d.status === "concluido" ? "ok" : "ativo"}>{d.status === "concluido" ? "Concluído" : "Investigando"}</Selo></td>
                  <td style={{ color: "var(--text-muted)" }}>{d.resumo || ""}</td>
                  <td className="text-right">
                    <button type="button" className="controle" aria-label={`Ver diagnóstico de ${d.email || d.jobId || d.id}`} onClick={() => navegar(`${RAIZ_MANUTENCAO}/diagnostico-ia?id=${encodeURIComponent(d.id)}`)}>
                      Ver
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
