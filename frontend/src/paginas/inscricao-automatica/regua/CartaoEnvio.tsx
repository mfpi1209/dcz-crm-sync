import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Selo } from "../Selo";
import { MensagemDaRegua, useMensagensDoCrm } from "./MensagemDaRegua";
import { TesteBoletim } from "./TesteBoletim";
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
  const [numero, setNumero] = useState("");
  const [erro, setErro] = useState("");
  const [resultado, setResultado] = useState("");
  const chaveEnvios = [...chavesRegua.regua, "envios"];
  const envios = useQuery({
    queryKey: chaveEnvios,
    enabled: temEnvio,
    refetchInterval: 30000,
    queryFn: () => chamarBruto<{ envios?: { itens: ItemEnvio[] } }>("orq/regua/envios"),
  });

  const mensagens = useMensagensDoCrm(admin && temEnvio);

  // serviço antigo (sem envio direto): nada a mostrar
  if (!cfg || !cfg.envio) return null;
  const modo = cfg.envio as Modo;
  // sem a informação, trata como fechado
  const bloqueio = cfg.bloqueio ?? { ativo: true, numero: "", finalTelefone: "" };
  const negocio = bloqueio.ativo ? bloqueio.numero : "";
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
          ? bloqueio.ativo
            ? `As mensagens ligadas passam a sair pelo serviço só para ${negocio ? `o negócio ${negocio}` : "ninguém (o bloqueio está sem negócio)"}. Os outros alunos continuam como hoje. Se uma automação antiga do CRM também mandar a mensagem, esse negócio recebe em dobro.`
            : "TODOS os alunos: as mensagens ligadas passam a sair pelo serviço para as próximas inscrições. Antes, desligue no CRM Bwipo as automações que mandam as mesmas mensagens: senão o aluno recebe em dobro."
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

  function trocarMensagem(k: string, campos: Record<string, unknown>, pronta: boolean) {
    setPedido({
      titulo: `Trocar a mensagem "${nome(k)}"?`,
      texto: pronta
        ? "Vale para o envio Direto e o teste, até 24 h depois da última mensagem do aluno. O texto é uma cópia do CRM."
        : "Vale para o envio Direto e o teste. Com o envio Pelo CRM, abra a mensagem em Editar e atualize a automação para o CRM usar a troca.",
      acao: "Trocar mensagem",
      fazer: () => salvar({ regua: { mensagens: { [k]: campos } } }, `${nome(k)}: mensagem trocada.`),
    });
  }

  async function testar(k: string) {
    setErro("");
    setResultado("");
    const r = await chamarBruto<{ previa?: PreviaTeste }>("orq/regua/testar", { method: "POST", corpo: { mensagem: k } });
    if (!r.ok || !r.previa) return setErro(erroDe(r));
    const p = r.previa;
    const final = p.contato?.finalTelefone;
    if (!final) return setErro("O CRM não informou o telefone do contato deste negócio. Sem saber para quem vai, o teste não é enviado.");
    setPedido({
      titulo: `Enviar o teste de "${nome(k)}" ao negócio ${negocio}?`,
      texto: `Vai uma mensagem de verdade para ${p.contato?.nome ?? "o contato"}, telefone com final ${final}. ${p.modelo === "mensagem pronta" ? "Mensagem pronta" : `Modelo ${p.modelo}`}, canal ${p.canal}.${p.texto ? ` Texto: ${p.texto}` : ""}`,
      acao: "Enviar teste",
      perigo: true,
      fazer: async () => {
        const e = await chamarBruto("orq/regua/testar", { method: "POST", corpo: { mensagem: k, enviar: true } });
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

  async function mudarBloqueio(corpo: unknown, aviso: string): Promise<string | void> {
    const r = await chamarBruto<{ regua?: Regua }>("orq/regua/bloqueio", { method: "POST", corpo });
    if (!r.ok) return erroDe(r);
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    onAviso(aviso);
  }

  async function bloquear() {
    setErro("");
    const n = numero.trim();
    const e = await mudarBloqueio({ negocio: n }, `Bloqueio: só o negócio ${n} recebe.`);
    if (e) setErro(e);
    else setNumero("");
  }

  function liberar() {
    setPedido({
      titulo: "Liberar o envio para TODOS os negócios?",
      texto: "O envio direto, os follow-ups e a leitura do boletim do ENEM, quando ligados, passam a valer para todos os alunos. Para voltar, defina um negócio de novo.",
      acao: "Liberar todos",
      perigo: true,
      fazer: () => mudarBloqueio({ liberarTodos: true, confirmo: true }, "Bloqueio retirado: vale para todos os negócios."),
    });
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
      <div role="group" aria-label="Bloqueio por negócio" className="flex items-center gap-2 flex-wrap">
        <Selo tom={bloqueio.ativo ? "ok" : "erro"} ponto>
          {!bloqueio.ativo ? "Liberado para todos" : negocio ? `Só o negócio ${negocio} · telefone final ${bloqueio.finalTelefone}` : "Bloqueado: ninguém recebe"}
        </Selo>
        {admin && (
          <>
            <input className={CLASSE_CAMPO} style={{ maxWidth: 150 }} aria-label="Número do negócio liberado" placeholder="ex.: 76748" inputMode="numeric" value={numero} onChange={(e) => setNumero(e.target.value)} />
            <button type="button" className="controle" disabled={!numero.trim()} onClick={() => void bloquear()}>Só este negócio</button>
            {bloqueio.ativo && <button type="button" className="controle" onClick={liberar}>Liberar todos</button>}
          </>
        )}
      </div>
      <p className="text-xs m-0" style={{ color: "var(--text-secondary)" }}>
        O bloqueio vale para o envio direto e os follow-ups. A leitura do boletim do ENEM, as inscrições e as automações do CRM seguem normais.
      </p>
      {admin && negocio && <TesteBoletim negocio={negocio} />}
      <Tabela legenda="Mensagens do envio direto" colunas={[{ chave: "m", titulo: "Mensagem" }, { chave: "e", titulo: "No envio direto" }]} vazio="Sem mensagens.">
        {Object.entries(cfg.mensagens ?? {}).map(([k, m]) => (
          <tr key={k}>
            <td>
              <b>{nome(k)}</b>
              {!admin && <Sub>{m.pronta ? "mensagem pronta" : m.modelo || "sem modelo"}</Sub>}
              {admin && <MensagemDaRegua nome={nome(k)} m={m} dados={mensagens.data} carregando={mensagens.isFetching && !mensagens.data} onTrocar={(campos, pronta) => trocarMensagem(k, campos, pronta)} />}
              {admin && (
                <span className="flex gap-2 flex-wrap mt-2">
                  <button type="button" className="controle" onClick={() => ligar(k)} aria-label={`${m.ativa ? "Desligar" : "Ligar"} ${nome(k)}`}>{m.ativa ? "Desligar" : "Ligar"}</button>
                  <button type="button" className="controle" disabled={!negocio || !(m.modelo || m.pronta)} onClick={() => void testar(k)} aria-label={`Testar ${nome(k)} no negócio`}>Testar</button>
                </span>
              )}
            </td>
            <td><Selo tom={m.ativa ? "ok" : "neutro"}>{m.ativa ? "Ligada" : "Desligada"}</Selo></td>
          </tr>
        ))}
      </Tabela>
      {(mensagens.error || mensagens.data?.prontasErro) && <span className="text-xs" style={{ color: "var(--insa-err)" }}>Nem todas as mensagens foram lidas: {mensagens.error ? mensagens.error.message : mensagens.data?.prontasErro}</span>}
      {erro && <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{erro}</span>}
      {resultado && <span role="status" className="text-xs">{resultado}</span>}
      {itens.length > 0 && (
        <Tabela legenda="Últimos envios" colunas={[{ chave: "q", titulo: "Inscrição" }, { chave: "m", titulo: "Mensagem" }, { chave: "e", titulo: "Resultado" }]} vazio="Nenhum envio.">
          {itens.map((i) => (
            <tr key={i.chave}>
              <td>{i.jobId}<Sub>{new Date(i.tentadoEm ?? i.criadoEm).toLocaleString("pt-BR", { timeZone: "America/Sao_Paulo" })}</Sub></td>
              <td>{i.mensagem === "followup" ? <>Follow-up<Sub>{i.rotulo}</Sub></> : nome(i.mensagem)}</td>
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
