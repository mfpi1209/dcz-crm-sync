import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Selo } from "../Selo";
import { CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";
import { Sub, Tabela } from "../ui/Tabela";
import { chavesRegua, NOME_MENSAGEM } from "./dados";
import type { ConfigEnvio, ItemEnvio, PreviaTeste, Regua, RespostaRegua } from "./tipos";

const MODOS = {
  crm: { nome: "Pelo CRM", tom: "neutro", texto: "As mensagens saem pelas automações do CRM Bwipo, como antes." },
  sombra: { nome: "Sombra", tom: "atencao", texto: "O serviço só registra o que enviaria. Nenhuma mensagem sai por aqui." },
  direto: { nome: "Direto", tom: "ok", texto: "O serviço envia as mensagens ligadas abaixo. O CRM dispara e guarda a conversa." },
} as const;
type Modo = keyof typeof MODOS;

const ESTADO_ENVIO: Record<string, string> = {
  agendada: "Agendada",
  enviando: "Enviando",
  aceita: "Aceita pelo CRM",
  simulada: "Simulada",
  falhou: "Falhou",
  indeterminada: "Incerta",
  cancelada: "Cancelada",
};

interface Pedido {
  titulo: string;
  texto: string;
  acao: string;
  perigo?: boolean;
  fazer: () => Promise<string | void>;
}

/** Quem manda as mensagens (CRM ou serviço), a chave de cada uma, o teste num negócio e o que saiu. */
export function CartaoEnvio({ regua, onAviso }: { regua: Regua; onAviso: (texto: string) => void }) {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const cfg = (regua.editavel?.regua ?? null) as ConfigEnvio | null;
  const temEnvio = Boolean(cfg?.envio);
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const [escolhido, setEscolhido] = useState<string | null>(null);
  const [testes, setTestes] = useState("");
  const [erro, setErro] = useState("");
  const [resultado, setResultado] = useState("");
  const chaveEnvios = [...chavesRegua.regua, "envios"];
  const envios = useQuery({
    queryKey: chaveEnvios,
    enabled: temEnvio,
    refetchInterval: 30000,
    queryFn: () => chamarBruto<{ envios?: { itens: ItemEnvio[] } }>("orq/regua/envios"),
  });

  // serviço antigo (sem envio direto): nada a mostrar
  if (!cfg || !cfg.envio) return null;
  const modo = cfg.envio as Modo;
  const lista = cfg.negociosTeste ?? [];
  const negocio = escolhido && lista.includes(escolhido) ? escolhido : (lista[0] ?? "");
  const nome = (k: string) => NOME_MENSAGEM[k as keyof typeof NOME_MENSAGEM] ?? k;
  const itens = (envios.data?.envios?.itens ?? []).slice(0, 15);

  async function salvar(corpo: unknown, aviso: string): Promise<string | void> {
    const r = await chamarBruto<{ regua?: Regua }>("orq/regua", { method: "PUT", corpo });
    if (!r.ok) return erroDe(r);
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    onAviso(aviso);
  }

  function trocar(m: Modo) {
    setPedido({
      titulo: `Mudar o envio para "${MODOS[m].nome}"?`,
      texto:
        m === "direto"
          ? "As mensagens ligadas passam a sair pelo serviço para as próximas inscrições. Antes, desligue no CRM Bwipo as automações que mandam as mesmas mensagens: senão o aluno recebe em dobro."
          : MODOS[m].texto,
      acao: "Mudar",
      perigo: m === "direto",
      fazer: () => salvar({ regua: { envio: m } }, `Envio: ${MODOS[m].nome}.`),
    });
  }

  function ligar(k: string) {
    const ativa = !cfg!.mensagens?.[k]?.ativa;
    setPedido({
      titulo: `${ativa ? "Ligar" : "Desligar"} "${nome(k)}" no envio direto?`,
      texto: ativa ? "Vale para as próximas inscrições, quando o envio estiver em Direto." : "O serviço deixa de enviar esta mensagem.",
      acao: ativa ? "Ligar mensagem" : "Desligar mensagem",
      fazer: () => salvar({ regua: { mensagens: { [k]: { ativa } } } }, `${nome(k)}: ${ativa ? "ligada" : "desligada"}.`),
    });
  }

  async function testar(k: string) {
    setErro("");
    setResultado("");
    const r = await chamarBruto<{ previa?: PreviaTeste }>("orq/regua/testar", { method: "POST", corpo: { negocio, mensagem: k } });
    if (!r.ok || !r.previa) return setErro(erroDe(r));
    const p = r.previa;
    const final = p.contato?.finalTelefone;
    if (!final) return setErro("O CRM não informou o telefone do contato deste negócio. Sem saber para quem vai, o teste não é enviado.");
    setPedido({
      titulo: `Enviar o teste de "${nome(k)}" ao negócio ${negocio}?`,
      texto: `Vai uma mensagem de verdade para ${p.contato?.nome ?? "o contato"}, telefone com final ${final}. Modelo ${p.modelo}, canal ${p.canal}.${p.texto ? ` Texto: ${p.texto}` : ""}`,
      acao: "Enviar teste",
      perigo: true,
      fazer: async () => {
        const e = await chamarBruto("orq/regua/testar", { method: "POST", corpo: { negocio, mensagem: k, enviar: true } });
        if (!e.ok) return erroDe(e);
        setResultado(`${nome(k)}: o CRM aceitou o envio. Confira a chegada no WhatsApp.`);
      },
    });
  }

  function reenviar(i: ItemEnvio) {
    setPedido({
      titulo: `Reenviar "${nome(i.mensagem)}" de ${i.jobId}?`,
      texto: "Confira antes a conversa no CRM Bwipo. Se a primeira saiu, o aluno recebe em dobro.",
      acao: "Conferi, reenviar",
      perigo: true,
      fazer: async () => {
        const r = await chamarBruto("orq/regua/reenviar", { method: "POST", corpo: { chave: i.chave, confirmo: true } });
        if (!r.ok) return erroDe(r);
        void cliente.invalidateQueries({ queryKey: chaveEnvios });
      },
    });
  }

  async function salvarLista() {
    setErro("");
    const e = await salvar({ regua: { negociosTeste: testes.split(/[,;\s]+/).filter(Boolean) } }, "Negócios de teste salvos.");
    if (e) setErro(e);
    else setTestes("");
  }

  return (
    <section aria-label="Envio das mensagens" className="flex flex-col gap-3 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <div className="flex items-center gap-2 flex-wrap">
        <h4 className="text-[11px] font-bold uppercase tracking-[0.08em] m-0" style={{ color: "var(--text-secondary)" }}>Envio das mensagens</h4>
        <Selo tom={MODOS[modo].tom} ponto>{MODOS[modo].nome}</Selo>
        {admin &&
          (Object.keys(MODOS) as Modo[]).filter((m) => m !== modo).map((m) => (
            <button key={m} type="button" className="controle" onClick={() => trocar(m)}>
              Mudar para {MODOS[m].nome}
            </button>
          ))}
      </div>
      <p className="text-xs m-0" style={{ color: "var(--text-secondary)" }}>
        {MODOS[modo].texto}
        {!cfg.canalId && " Para o modo Direto, preencha o canal do WhatsApp na gaveta de uma mensagem."}
      </p>
      {admin && (
        <div className="flex items-center gap-2 flex-wrap">
          <label className="text-xs">
            Negócio de teste{" "}
            <select className={CLASSE_CAMPO} style={{ width: "auto" }} value={negocio} onChange={(e) => setEscolhido(e.target.value)}>
              {!lista.length && <option value="">nenhum</option>}
              {lista.map((x) => <option key={x}>{x}</option>)}
            </select>
          </label>
          <input className={CLASSE_CAMPO} style={{ maxWidth: 180 }} aria-label="Lista de negócios de teste" placeholder={lista.join(", ") || "ex.: 76748"} value={testes} onChange={(e) => setTestes(e.target.value)} />
          <button type="button" className="controle" disabled={!testes.trim()} onClick={() => void salvarLista()}>Salvar lista</button>
        </div>
      )}
      <Tabela legenda="Mensagens do envio direto" colunas={[{ chave: "m", titulo: "Mensagem" }, { chave: "e", titulo: "No envio direto" }, { chave: "a", titulo: "Ações", rotuloSr: "Ações" }]} vazio="Sem mensagens.">
        {Object.entries(cfg.mensagens ?? {}).map(([k, m]) => (
          <tr key={k}>
            <td><b>{nome(k)}</b><Sub>{m.modelo || "sem modelo"}</Sub></td>
            <td><Selo tom={m.ativa ? "ok" : "neutro"}>{m.ativa ? "Ligada" : "Desligada"}</Selo></td>
            <td>
              {admin && (
                <span className="flex gap-2 flex-wrap">
                  <button type="button" className="controle" onClick={() => ligar(k)} aria-label={`${m.ativa ? "Desligar" : "Ligar"} ${nome(k)}`}>{m.ativa ? "Desligar" : "Ligar"}</button>
                  <button type="button" className="controle" disabled={!negocio || !m.modelo} onClick={() => void testar(k)} aria-label={`Testar ${nome(k)} no negócio`}>Testar no negócio</button>
                </span>
              )}
            </td>
          </tr>
        ))}
      </Tabela>
      {erro && <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{erro}</span>}
      {resultado && <span role="status" className="text-xs">{resultado}</span>}
      {itens.length > 0 && (
        <Tabela legenda="Últimos envios" colunas={[{ chave: "q", titulo: "Inscrição" }, { chave: "m", titulo: "Mensagem" }, { chave: "e", titulo: "Resultado" }]} vazio="Nenhum envio.">
          {itens.map((i) => (
            <tr key={i.chave}>
              <td>{i.jobId}<Sub>{new Date(i.tentadoEm ?? i.criadoEm).toLocaleString("pt-BR", { timeZone: "America/Sao_Paulo" })}</Sub></td>
              <td>{nome(i.mensagem)}</td>
              <td>
                {ESTADO_ENVIO[i.estado] ?? i.estado}
                {i.motivo && <Sub>{i.motivo}</Sub>}
                {admin && ["falhou", "indeterminada"].includes(i.estado) && !i.reenviadaComo && <button type="button" className="controle" onClick={() => reenviar(i)}>Reenviar</button>}
              </td>
            </tr>
          ))}
        </Tabela>
      )}
      {pedido && <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} perigo={pedido.perigo} onConfirmar={pedido.fazer} onCancelar={() => setPedido(null)} />}
    </section>
  );
}
