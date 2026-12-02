import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useEffect, useState } from "react";
import { hojeIso, numero, somarDias } from "../../../datas";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Alerta, type TomAlerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";

interface RespostaAfiliados {
  chave?: string;
  valor?: number;
  configurado?: boolean;
  totalIndicados?: number;
  periodo?: { afiliados?: number; inscricoes?: number };
  atualizadoEm?: string;
}
type Pedido = { titulo: string; texto: string; acao: string; executar: () => Promise<string | void> } | null;

/**
 * Afiliados: percentual de indicação (Supabase) e a chave de acesso ao banco.
 * A chave digitada fica só neste estado, vai uma vez ao servidor e é apagada; só a máscara devolvida aparece.
 */
export function Afiliados() {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const q = useQuery({
    queryKey: [RAIZ, "afiliados"],
    queryFn: () => {
      const ate = hojeIso();
      return chamarBruto<RespostaAfiliados>(`afiliados?de=${somarDias(ate, -7)}&ate=${ate}`);
    },
  });
  const r = q.data;
  const temChave = !!r?.chave;
  const [valor, setValor] = useState(0);
  const [chave, setChave] = useState("");
  const [msg, setMsg] = useState<{ tom: TomAlerta; texto: string } | null>(null);
  const [pedido, setPedido] = useState<Pedido>(null);
  useEffect(() => {
    if (r && typeof r.valor === "number") setValor(r.valor);
  }, [r]);

  const salvo = r?.valor;
  const naoSalvo = salvo != null && valor !== salvo;
  const quando = valor > 0 ? `≈ 1 a cada ${Math.round(100 / valor)} inscrição(ões)` : "desligado";

  function pedirPercentual(ev: FormEvent) {
    ev.preventDefault();
    const v = Math.round(valor);
    if (!(v >= 0 && v <= 100)) return setMsg({ tom: "erro", texto: "Percentual de 0 a 100." });
    setPedido({
      titulo: v > 0 && salvo === 0 ? `Ligar a indicação de afiliados em ${v}%?` : `Salvar a indicação em ${v}%?`,
      texto: "Vale também para o painel de produção (mesma configuração).",
      acao: v > 0 && salvo === 0 ? "Ligar" : "Salvar",
      async executar() {
        const x = await chamarBruto<{ valor?: number }>("afiliados", { method: "PUT", corpo: { valor: v } });
        if (!x.ok) return erroDe(x);
        await cliente.invalidateQueries({ queryKey: [RAIZ, "afiliados"] });
        setMsg({ tom: "ok", texto: `Salvo: ${x.valor}%${x.valor ? "" : " (desligado)"}. O motor aplica em até 60 s.` });
      },
    });
  }

  function pedirChave(ev: FormEvent) {
    ev.preventDefault();
    if (!chave.trim()) return setMsg({ tom: "erro", texto: "Informe a chave." });
    setPedido({
      titulo: "Salvar a chave do Supabase?",
      texto: "Ela fica só no servidor do serviço e volta mascarada. Vale também para o painel de produção.",
      acao: "Salvar chave",
      async executar() {
        const valorChave = chave.trim();
        setChave(""); // apagada já: não fica no estado, na tela, na URL nem em log depois do envio
        const x = await chamarBruto("afiliados/chave", { method: "PUT", corpo: { chave: valorChave } });
        if (!x.ok) return erroDe(x);
        await cliente.invalidateQueries({ queryKey: [RAIZ, "afiliados"] });
        setMsg(null);
      },
    });
  }

  return (
    <section className="cartao p-5 flex flex-col gap-3 max-w-3xl" aria-label="Indicação de afiliados">
      <h3 className="text-base font-bold m-0" style={{ color: "var(--text-primary)" }}>Indicação de afiliados</h3>
      <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>
        Vale para as inscrições reais da Nova inscrição e do CRM: o lead sorteado é indicado na BeeViral e a inscrição começa 55 s depois. O ensaio não sorteia. O percentual é o mesmo do painel de produção.
      </p>
      {q.isError && <Alerta tom="erro">Não consegui consultar os afiliados ({q.error.message}).</Alerta>}
      {r && !r.ok && <Alerta tom="erro">{erroDe(r)}</Alerta>}

      {r && !temChave && (
        <div className="flex flex-col gap-2">
          <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>
            O percentual fica no banco de inscrições (Supabase), o mesmo que o painel de produção usa. Para o serviço ler e salvar, cole uma vez a chave de acesso desse banco. Ela fica só no servidor do serviço e volta mascarada.
          </p>
          {admin ? (
            <form noValidate autoComplete="off" className="flex items-end gap-2 flex-wrap" onSubmit={pedirChave} aria-label="Formulário da chave do Supabase">
              <div className="flex-1 min-w-[14rem]">
                <Campo rotulo="Chave do Supabase">
                  <input className={CLASSE_CAMPO} type="password" autoComplete="new-password" spellCheck={false} placeholder="eyJ… ou sb_secret_…" value={chave} onChange={(e) => setChave(e.target.value)} />
                </Campo>
              </div>
              <button type="submit" className="controle controle-primario">
                <span className="material-symbols-outlined" aria-hidden>key</span>
                Salvar chave
              </button>
            </form>
          ) : (
            <p role="status" className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Falta a chave do Supabase no serviço (quem administra cadastra).</p>
          )}
        </div>
      )}

      {r && temChave && (
        <div className="flex flex-col gap-2">
          <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>0% = desligado · 10% = 1 a cada 10 inscrições, em média.</p>
          <p className="text-sm m-0" style={{ color: "var(--text-primary)" }}>
            Total de indicados: <strong>{numero(r.totalIndicados)}</strong> · Últimos 7 dias: <strong>{r.periodo ? numero(r.periodo.afiliados) : "—"}</strong>
            {r.periodo && <span className="text-xs ml-1" style={{ color: "var(--text-muted)" }}>(de {numero(r.periodo.inscricoes)} inscrições)</span>}
          </p>
          <form noValidate className="flex items-end gap-3 flex-wrap" onSubmit={pedirPercentual} aria-label="Formulário do percentual">
            <input
              type="range" min={0} max={100} step={1} className="flex-1" style={{ accentColor: "var(--primary)", minWidth: 160 }}
              aria-label="Percentual de indicação" value={valor} disabled={!admin} onChange={(e) => setValor(Number(e.target.value))}
            />
            <div className="w-24">
              <Campo rotulo="%">
                <input className={CLASSE_CAMPO} type="number" min={0} max={100} step={1} inputMode="numeric" value={valor} disabled={!admin} onChange={(e) => setValor(Number(e.target.value))} />
              </Campo>
            </div>
            {admin && (
              <button type="submit" className="controle controle-primario">
                <span className="material-symbols-outlined" aria-hidden>save</span>
                Salvar percentual
              </button>
            )}
          </form>
          <p role="status" className="text-xs m-0" style={{ color: "var(--text-muted)" }}>{`${valor}% · ${quando}${naoSalvo ? " · não salvo" : ""}`}</p>
          <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
            {r.configurado === false ? "Percentual ainda não existe no Supabase: o Salvar cria." : `Chave ${r.chave} · alterado em ${r.atualizadoEm ? new Date(r.atualizadoEm).toLocaleString("pt-BR") : "nunca"}`}
          </p>
        </div>
      )}
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}
      {pedido && <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} onConfirmar={pedido.executar} onCancelar={() => setPedido(null)} />}
    </section>
  );
}
