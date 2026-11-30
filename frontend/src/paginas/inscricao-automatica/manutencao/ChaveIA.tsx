import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { useMe } from "../../../me";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Alerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao as Confirmar } from "../ui/ConfirmarAcao";
import { PAPEL_ADMIN, useManutencao } from "./dados";

/**
 * Chave da API da Anthropic. O valor digitado fica só neste estado, vai uma vez para o servidor e é apagado;
 * nunca é registrado em log, na URL nem na tela. Só aparece a máscara que o servidor devolve.
 */
export function ChaveIA() {
  const me = useMe();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
  const q = useManutencao();
  const cliente = useQueryClient();
  const [chave, setChave] = useState("");
  const [confirmando, setConfirmando] = useState(false);
  const [msg, setMsg] = useState<{ tom: "ok" | "erro"; texto: string } | null>(null);

  const ia = q.data?.ia;

  function pedir(ev: FormEvent) {
    ev.preventDefault();
    setConfirmando(true);
  }

  async function salvar(): Promise<string | void> {
    const valor = chave.trim();
    setChave(""); // apaga já: não fica no estado depois do envio
    const r = await chamarBruto<{ credencial?: boolean; chave?: string }>("manutencao/ia", { method: "PUT", corpo: { chave: valor } });
    if (!r.ok) {
      setMsg({ tom: "erro", texto: erroDe(r) });
      return;
    }
    setMsg({ tom: "ok", texto: r.credencial ? `Chave salva (${r.chave}).` : "Chave removida." });
    void cliente.invalidateQueries({ queryKey: [RAIZ, "manutencao"] });
  }

  return (
    <div className="flex flex-col gap-3 max-w-2xl">
      <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>
        O diagnóstico usa o Claude (API da Anthropic). A chave fica só no servidor do serviço de inscrição e aparece mascarada.
      </p>
      {q.error && <Alerta tom="erro">Não consegui consultar o estado da IA ({q.error.message}).</Alerta>}
      {ia && (
        <Alerta tom={ia.credencial ? "ok" : "erro"}>
          {ia.credencial
            ? `IA configurada · chave ${ia.chave || "(variável de ambiente do serviço)"} · modelo ${ia.modelo}`
            : "IA sem chave: cadastre a chave da API da Anthropic abaixo."}
        </Alerta>
      )}

      {admin ? (
        <form noValidate autoComplete="off" onSubmit={pedir} className="flex items-end gap-2 flex-wrap" aria-label="Chave da IA">
          <div className="flex-1" style={{ minWidth: 200 }}>
            <Campo rotulo="Chave da API da Anthropic" ajuda="Deixe em branco e salve para remover a chave.">
              <input
                className={CLASSE_CAMPO}
                type="password"
                autoComplete="new-password"
                spellCheck={false}
                placeholder="sk-ant-…"
                value={chave}
                onChange={(e) => setChave(e.target.value)}
              />
            </Campo>
          </div>
          <button type="submit" className="controle controle-primario">
            <span className="material-symbols-outlined" aria-hidden>save</span>
            Salvar
          </button>
        </form>
      ) : (
        <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
          Cadastrar ou trocar a chave é de quem administra.
        </p>
      )}
      {msg && (
        <p role={msg.tom === "erro" ? "alert" : "status"} aria-live="polite" className="text-[13px] m-0" style={{ color: msg.tom === "erro" ? "var(--insa-err)" : "var(--insa-ok)" }}>
          {msg.texto}
        </p>
      )}

      {confirmando && (
        <Confirmar
          titulo={chave.trim() ? "Salvar a chave da IA?" : "Remover a chave da IA?"}
          acao={chave.trim() ? "Salvar chave" : "Remover chave"}
          perigo={!chave.trim()}
          texto={
            chave.trim()
              ? "A chave nova substitui a atual no servidor. Os diagnósticos passam a usar a conta dela."
              : "Sem chave, o diagnóstico por IA para de funcionar até alguém cadastrar outra."
          }
          onCancelar={() => setConfirmando(false)}
          onConfirmar={salvar}
        />
      )}
    </div>
  );
}
