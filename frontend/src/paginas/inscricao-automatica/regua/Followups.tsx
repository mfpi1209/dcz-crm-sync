import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Selo } from "../Selo";
import type { ItemAcompanhamento } from "../tipos";
import { Alerta } from "../ui/Alerta";
import { CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";
import { Sub, Tabela } from "../ui/Tabela";
import { chavesRegua } from "./dados";
import { EscolherModelo, Balao } from "./EscolherModelo";
import { EM_HORAS, haQuanto, naoTesta, naUnidade, NOME_GRUPO, novoId, problema, quandoEntra, saiEm, temasDe, textoData, unidadeDe, type Tema, type Unidade } from "./passos";
import type { ConfigEnvio, ConfigFollowups, ModeloMeta, PassoFollowup, PreviaTeste, Regua, RespostaRegua } from "./tipos";

interface Pedido {
  titulo: string;
  texto: string;
  acao: string;
  perigo?: boolean;
  fazer: () => Promise<string | void>;
}

const DIAS = ["dom", "seg", "ter", "qua", "qui", "sex", "sáb"];

/** Aba "Follow-ups": os temas, com vários passos no tempo, e a agenda do que vai sair. */
export function Followups({ regua, onAviso }: { regua: Regua; onAviso: (texto: string) => void }) {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const fu = (regua.editavel?.followups ?? null) as ConfigFollowups | null;
  const envio = (regua.editavel?.regua ?? {}) as ConfigEnvio;
  const temPassos = Boolean(regua.situacoesFollowup?.some((f) => f.situacoes.some((s) => s.passosPadrao)));
  const [grupo, setGrupo] = useState("");
  const [pedido, setPedido] = useState<Pedido | null>(null);
  const [erro, setErro] = useState("");
  const modelos = useQuery({
    queryKey: chavesRegua.modelos,
    enabled: admin && temPassos,
    staleTime: 60_000,
    queryFn: async () => {
      const r = await chamarBruto<{ modelos?: ModeloMeta[] }>("orq/regua/modelos");
      if (!r.ok) throw new Error(erroDe(r));
      return r.modelos ?? [];
    },
  });
  const agenda = useQuery({
    queryKey: [...chavesRegua.regua, "agenda"],
    enabled: Boolean(fu?.ativo) && temPassos,
    refetchInterval: 60_000,
    queryFn: () => chamarBruto<{ acompanhamento?: { lista?: ItemAcompanhamento[] } }>("orq/acompanhamento"),
  });

  if (!fu || !temPassos) return <Alerta tom="atencao">O serviço ainda não tem os follow-ups com vários passos. Atualize o serviço.</Alerta>;
  const temas = temasDe(regua, fu);
  const grupos = [...new Set(temas.map((t) => t.grupo))];
  const atual = grupos.includes(grupo) ? grupo : grupos[0];
  const bloqueio = envio.bloqueio;
  const proximos = (agenda.data?.acompanhamento?.lista ?? []).filter((i) => i.situacao?.proximo).sort((a, z) => Date.parse(a.situacao!.proximo!.em) - Date.parse(z.situacao!.proximo!.em));

  async function salvar(corpo: unknown, aviso: string): Promise<string | void> {
    const r = await chamarBruto<{ regua?: Regua }>("orq/regua", { method: "PUT", corpo });
    if (!r.ok) return erroDe(r);
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    else void cliente.invalidateQueries({ queryKey: chavesRegua.regua });
    onAviso(aviso);
  }

  function alternar() {
    const ativo = !fu!.ativo;
    const quem = bloqueio?.ativo ? (bloqueio.numero ? `Só o negócio ${bloqueio.numero}, por causa do bloqueio.` : "Ninguém, porque o bloqueio está sem negócio.") : "TODOS os alunos acompanhados.";
    setPedido({
      titulo: ativo ? "Ligar os follow-ups?" : "Desligar os follow-ups?",
      texto: ativo ? `Vale para: ${quem} O card ganha a tag da situação e os avisos ao atendente. Mensagens ao aluno só saem no envio Direto.` : "Para tudo, inclusive o que já estava agendado. As tags que já estão nos cards ficam.",
      acao: ativo ? "Ligar follow-ups" : "Desligar follow-ups",
      perigo: ativo,
      fazer: () => salvar({ followups: { ativo } }, ativo ? "Follow-ups ligados." : "Follow-ups desligados."),
    });
  }

  async function testar(tema: Tema, p: PassoFollowup) {
    setErro("");
    const followup = { situacao: tema.id, passo: p.id };
    const r = await chamarBruto<{ previa?: PreviaTeste & { negocio?: string } }>("orq/regua/testar", { method: "POST", corpo: { followup } });
    const final = r.previa?.contato?.finalTelefone;
    if (!r.ok || !final) return setErro(r.ok ? "Não sei para qual telefone vai. O teste não foi enviado." : erroDe(r));
    setPedido({
      titulo: `Enviar este teste ao negócio ${r.previa!.negocio ?? ""}?`,
      texto: `Vai uma mensagem de verdade para o telefone com final ${final}. Modelo ${r.previa!.modelo}. ${r.previa!.texto ?? ""}`,
      acao: "Enviar teste",
      perigo: true,
      fazer: async () => {
        const e = await chamarBruto("orq/regua/testar", { method: "POST", corpo: { followup, enviar: true } });
        if (!e.ok) return erroDe(e);
        onAviso("O CRM aceitou o teste. Confira no WhatsApp.");
      },
    });
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex items-center gap-2 flex-wrap">
        <Selo tom={fu.ativo ? "ok" : "erro"} ponto>{fu.ativo ? "FOLLOW-UPS LIGADOS" : "FOLLOW-UPS DESLIGADOS: nada sai"}</Selo>
        <Selo tom={bloqueio?.ativo === false ? "erro" : "ok"}>{bloqueio?.ativo === false ? "Vale para todos" : bloqueio?.numero ? `Só o negócio ${bloqueio.numero}` : "Bloqueado: ninguém"}</Selo>
        {admin && <button type="button" className={fu.ativo ? "controle" : "controle controle-primario"} onClick={alternar}>{fu.ativo ? "Desligar" : "Ligar"}</button>}
        {admin && (
          <label className="text-xs">
            Cada aluno recebe no máximo{" "}
            <select
              className={CLASSE_CAMPO}
              style={{ width: "auto" }}
              value={fu.limiteAlunoDia ?? 1}
              onChange={(e) => {
                const limiteAlunoDia = Number(e.target.value);
                setPedido({ titulo: `Até ${limiteAlunoDia} ${limiteAlunoDia === 1 ? "mensagem" : "mensagens"} por dia para cada aluno?`, texto: "Não limita quantos alunos recebem. Conta lembretes e follow-ups ao mesmo aluno. O que passar do limite espera o dia seguinte.", acao: "Salvar limite", fazer: () => salvar({ followups: { limiteAlunoDia } }, "Limite salvo.") });
              }}
            >
              {[1, 2, 3, 4, 5].map((n) => <option key={n} value={n}>{n}</option>)}
            </select>{" "}
            {(fu.limiteAlunoDia ?? 1) === 1 ? "mensagem por dia" : "mensagens por dia"}
          </label>
        )}
      </div>
      <p className="text-xs m-0" style={{ color: "var(--text-secondary)" }}>
        O tempo conta desde que a inscrição entra na situação. Se ela mudar, o que falta não sai.
        {fu.horario ? ` Só sai ${fu.horario.dias.map((d) => DIAS[d]).join(", ")}, das ${fu.horario.inicio} às ${fu.horario.fim}.` : ""}
        {envio.envio !== "direto" && ` Mensagens ao aluno estão paradas: o envio está em "${envio.envio === "sombra" ? "Sombra" : "Pelo CRM"}".`}
      </p>
      {erro && <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{erro}</span>}
      <div role="group" aria-label="Forma de ingresso" className="flex gap-2 flex-wrap">
        {grupos.map((g) => (
          <button key={g} type="button" aria-pressed={g === atual} className={g === atual ? "controle controle-primario" : "controle"} onClick={() => setGrupo(g)}>{NOME_GRUPO[g] ?? g}</button>
        ))}
      </div>
      {temas.filter((t) => t.grupo === atual).map((t) => (
        <CartaoTema key={`${t.id}:${JSON.stringify(t.passos)}`} tema={t} admin={admin} ativo={fu.ativo} envioDireto={envio.envio === "direto"} modelos={modelos.data ?? []} carregandoModelos={modelos.isFetching && !modelos.data} erroModelos={modelos.error ? String((modelos.error as Error).message) : ""} horario={fu.horario} podeTestar={Boolean(bloqueio?.ativo && bloqueio.numero)}
          onSalvar={(passos) => setPedido({ titulo: `Salvar "${t.rotulo}"?`, texto: `${passos.filter((p) => p.ligado).length} de ${passos.length} passo(s) ligado(s). Vale também para quem já está nesta situação.`, acao: "Salvar passos", fazer: () => salvar({ followups: { situacoes: { [t.id]: { passos } } } }, `"${t.rotulo}" salvo.`) })}
          onTestar={(p) => void testar(t, p)} />
      ))}
      <section aria-label="Agenda dos follow-ups" className="flex flex-col gap-2">
        <h4 className="text-sm font-bold m-0">O que vai sair</h4>
        <Tabela legenda="Próximos follow-ups" colunas={[{ chave: "q", titulo: "Quando" }, { chave: "i", titulo: "Inscrição" }, { chave: "o", titulo: "O quê" }]} vazio={fu.ativo ? "Nada agendado." : "Ligue os follow-ups para ver a agenda."}>
          {proximos.slice(0, 30).map((i) => (
            <tr key={i.id}>
              <td>{textoData(Date.parse(i.situacao!.proximo!.em))}</td>
              <td>{i.id}<Sub>{i.situacao!.tag}</Sub></td>
              <td>{i.situacao!.proximo!.quem === "aluno" ? "Mensagem ao aluno" : "Aviso ao atendente"} {i.situacao!.proximo!.passo}/{i.situacao!.proximo!.total}</td>
            </tr>
          ))}
        </Tabela>
      </section>
      {pedido && <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} perigo={pedido.perigo} onConfirmar={pedido.fazer} onCancelar={() => setPedido(null)} />}
    </div>
  );
}

function CartaoTema({ tema, admin, ativo, envioDireto, modelos, carregandoModelos, erroModelos, horario, podeTestar, onSalvar, onTestar }: { tema: Tema; admin: boolean; ativo: boolean; envioDireto: boolean; modelos: ModeloMeta[]; carregandoModelos: boolean; erroModelos: string; horario: ConfigFollowups["horario"]; podeTestar: boolean; onSalvar: (p: PassoFollowup[]) => void; onTestar: (p: PassoFollowup) => void }) {
  const [passos, setPassos] = useState(tema.passos);
  const [agora] = useState(() => Date.now());
  // unidade escolhida: fica fixa enquanto digita (60 minutos não vira 1 hora no meio)
  const [unidades, setUnidades] = useState<Record<string, Unidade>>({});
  const mudou = JSON.stringify(passos) !== JSON.stringify(tema.passos);
  const falta = problema(passos);
  const mudar = (id: string, x: Partial<PassoFollowup>) => setPassos((l) => l.map((p) => (p.id === id ? { ...p, ...x } : p)));
  const criar = (quem: PassoFollowup["quem"]) => setPassos((l) => [...l, { id: novoId([...l, ...tema.passos]), quem, horas: 24, hora: "", ligado: quem === "atendente", modelo: "", previa: "", botaoProva: false, texto: "" }]);
  const ordem = [...passos].sort((a, z) => (saiEm(agora, a) ?? 0) - (saiEm(agora, z) ?? 0));

  return (
    <section aria-label={tema.rotulo} className="flex flex-col gap-3 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <div>
        <h4 className="text-sm font-bold m-0">{tema.rotulo}</h4>
        <Sub>{quandoEntra(tema.id)}</Sub>
        <Sub>Tag no card: {tema.tags.join(" / ")}</Sub>
      </div>
      {!passos.length && <p className="text-xs m-0">Nenhum passo.</p>}
      <ol className="flex flex-col gap-2 m-0 p-0" style={{ listStyle: "none" }}>
        {ordem.map((p, i) => {
          const nome = `${p.quem === "aluno" ? "Mensagem ao aluno" : "Aviso ao atendente"} ${i + 1}`;
          const unidade = unidades[p.id] ?? unidadeDe(p.horas);
          const salvo = tema.passos.some((x) => JSON.stringify(x) === JSON.stringify(p));
          const semTeste = naoTesta(p, salvo, podeTestar);
          return (
            <li key={p.id} aria-label={nome} className="flex flex-col gap-2 p-3 rounded-lg" style={{ border: "1px solid var(--border)", borderLeft: `6px solid ${p.ligado ? "var(--insa-ok)" : "var(--insa-neutral)"}`, background: p.ligado ? "var(--insa-ok-bg)" : "transparent" }}>
              <div className="flex items-center gap-3 flex-wrap">
                <Chave nome={nome} ligado={p.ligado} somenteLer={!admin} onMudar={() => mudar(p.id, { ligado: !p.ligado })} />
                <b className="text-sm">{p.quem === "aluno" ? "💬" : "👤"} {nome}</b>
              </div>
              <span className="text-xs" style={{ color: "var(--text-secondary)" }}>
                {!p.ligado ? "Não vai sair." : `Se entrar agora, sai ${textoData(saiEm(agora, p, horario))}.`}
                {p.ligado && !ativo && " Parado: os follow-ups estão desligados."}
                {p.ligado && ativo && p.quem === "aluno" && !envioDireto && " Parado: o envio não está em Direto."}
              </span>
              {admin && (
                <div className="flex items-center gap-2 flex-wrap text-xs">
                  <select className={CLASSE_CAMPO} style={{ width: "auto" }} aria-label={`Quando · ${nome}`} value={p.horas === 0 ? "agora" : unidade} onChange={(e) => {
                    if (e.target.value === "agora") return mudar(p.id, { horas: 0 });
                    const nova = e.target.value as Unidade;
                    setUnidades((x) => ({ ...x, [p.id]: nova }));
                    mudar(p.id, { horas: EM_HORAS[nova] * (nova === "minutos" && !p.horas ? 10 : Math.max(1, p.horas ? naUnidade(p.horas, unidade) || 1 : 1)) });
                  }}>
                    <option value="agora">Na hora</option>
                    <option value="minutos">Depois de minutos</option>
                    <option value="horas">Depois de horas</option>
                    <option value="dias">Depois de dias</option>
                  </select>
                  {p.horas !== 0 && <input type="number" min={unidade === "horas" ? 0.5 : 1} step="any" className={CLASSE_CAMPO} style={{ width: 80 }} aria-label={`Tempo · ${nome}`} value={Number.isFinite(p.horas) ? naUnidade(p.horas, unidade) : ""} onChange={(e) => {
                    setUnidades((x) => ({ ...x, [p.id]: unidade }));
                    mudar(p.id, { horas: e.target.value === "" || Number(e.target.value) <= 0 ? NaN : Number(e.target.value) * EM_HORAS[unidade] });
                  }} />}
                  <label>às (opcional) <input type="time" className={CLASSE_CAMPO} style={{ width: "auto" }} aria-label={`Horário · ${nome}`} value={p.hora} onChange={(e) => mudar(p.id, { hora: e.target.value })} /></label>
                  {p.quem === "aluno" ? (
                    <>
                      <EscolherModelo rotulo={nome} modelos={modelos} carregando={carregandoModelos} valor={p.modelo} onEscolher={(m) => mudar(p.id, { modelo: m.nome, previa: (m.corpo ?? "").slice(0, 1024) })} />
                      <label><input type="checkbox" checked={p.botaoProva} onChange={(e) => mudar(p.id, { botaoProva: e.target.checked })} /> botão com o link da prova</label>
                    </>
                  ) : (
                    <input className={CLASSE_CAMPO} style={{ maxWidth: 260 }} maxLength={200} aria-label={`Texto · ${nome}`} placeholder={tema.acao || "o que o atendente deve fazer"} value={p.texto} onChange={(e) => mudar(p.id, { texto: e.target.value })} />
                  )}
                  {p.quem === "aluno" && <button type="button" className="controle" disabled={!!semTeste} onClick={() => onTestar(p)} aria-label={`Testar ${nome}`}>Testar</button>}
                  <button type="button" className="controle" onClick={() => setPassos((l) => l.filter((x) => x.id !== p.id))} aria-label={`Remover ${nome}`}>Remover</button>
                  {p.quem === "aluno" && semTeste && <Sub>{semTeste}</Sub>}
                </div>
              )}
              {p.quem === "aluno" && p.previa && !modelos.some((m) => m.nome === p.modelo) && <Balao texto={p.previa} />}
              {p.quem === "atendente" && (
                <p aria-label={`Nota no card · ${nome}`} className="text-xs m-0 p-2 rounded-lg" style={{ background: "var(--insa-warn-bg)", color: "var(--text-primary)" }}>
                  👤 Nota no card: {tema.tags[0]} ({haQuanto(p.horas)}) · {p.texto || tema.acao}
                </p>
              )}
            </li>
          );
        })}
      </ol>
      {admin && (
        <div className="flex items-center gap-2 flex-wrap">
          <button type="button" className="controle" disabled={passos.length >= 12} onClick={() => criar("aluno")}>+ Mensagem ao aluno</button>
          <button type="button" className="controle" disabled={passos.length >= 12} onClick={() => criar("atendente")}>+ Aviso ao atendente</button>
          <button type="button" className="controle controle-primario" disabled={!mudou || !!falta} onClick={() => onSalvar(passos)}>Salvar</button>
          {mudou && <button type="button" className="controle" onClick={() => setPassos(tema.passos)}>Desfazer</button>}
          {falta && <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{falta}</span>}
          {erroModelos && <span className="text-xs" style={{ color: "var(--insa-err)" }}>Modelos não lidos: {erroModelos}</span>}
        </div>
      )}
    </section>
  );
}

/** Chave liga/desliga: cor, posição e palavra dizem o estado. */
function Chave({ nome, ligado, somenteLer, onMudar }: { nome: string; ligado: boolean; somenteLer: boolean; onMudar: () => void }) {
  const texto = <b className="text-xs" style={{ color: ligado ? "var(--insa-ok)" : "var(--text-secondary)" }}>{ligado ? "LIGADO" : "DESLIGADO"}</b>;
  if (somenteLer) return texto;
  return (
    <button type="button" role="switch" aria-checked={ligado} aria-label={nome} onClick={onMudar} className="flex items-center gap-2" style={{ minHeight: 32 }}>
      <span aria-hidden style={{ width: 46, height: 26, borderRadius: 13, padding: 3, display: "inline-flex", justifyContent: ligado ? "flex-end" : "flex-start", background: ligado ? "var(--insa-ok)" : "var(--insa-neutral-bg)", border: `2px solid ${ligado ? "var(--insa-ok)" : "var(--insa-neutral)"}` }}>
        <span style={{ width: 16, height: 16, borderRadius: 8, background: ligado ? "var(--bg-card)" : "var(--insa-neutral)" }} />
      </span>
      {texto}
    </button>
  );
}
