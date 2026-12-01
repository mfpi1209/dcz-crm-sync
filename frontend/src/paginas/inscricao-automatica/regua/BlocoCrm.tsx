import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { CLASSE_CAMPO, Campo } from "../ui/Campo";
import { Selo, type Tom } from "../Selo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { chavesRegua, ESTADO, NOME_MENSAGEM, placeholders, tagDe, vinculoDe } from "./dados";
import type { EventoRegua, ModeloMeta, Regua, RespostaRegua } from "./tipos";

const STATUS_MODELO: Record<string, [Tom, string]> = {
  APPROVED: ["ok", "Aprovado na Meta"],
  PENDING: ["atencao", "Em análise na Meta"],
  IN_APPEAL: ["atencao", "Em recurso na Meta"],
  PAUSED: ["atencao", "Pausado pela Meta"],
  REJECTED: ["erro", "Recusado pela Meta"],
  DISABLED: ["erro", "Desativado pela Meta"],
};

const dataCurta = (iso?: string) => {
  const d = iso ? new Date(iso) : null;
  return d && !Number.isNaN(d.getTime()) ? d.toLocaleString("pt-BR", { dateStyle: "short", timeStyle: "short" }) : "";
};

interface Pedido {
  titulo: string;
  texto: string;
  acao: string;
  perigo?: boolean;
  rodar: () => Promise<string | void>;
}

interface Props {
  regua: Regua;
  evento: EventoRegua;
  /** Preenche modelo, cabeçalho, texto e botão da gaveta com o modelo aprovado escolhido. */
  onUsarModelo: (m: ModeloMeta) => void;
  /** Depois de uma ação no CRM Bwipo: a régua nova chega na resposta. */
  onAtualizada: (regua: Regua, aviso: string) => void;
  onErro: (texto: string) => void;
}

/**
 * "No CRM Bwipo e na Meta": estado da automação e do modelo e as ações (só admin, todas com confirmação).
 * Travas do serviço (regua-crm1.js): automação nova nasce DESLIGADA e automação ligada não é alterada.
 */
export function BlocoCrm({ regua, evento, onUsarModelo, onAtualizada, onErro }: Props) {
  const cliente = useQueryClient();
  const m = evento.mensagem;
  const chave = m?.chave ?? "";
  const [novo, setNovo] = useState(false);
  const [pedido, setPedido] = useState<Pedido | null>(null);

  const modelos = useQuery({
    queryKey: chavesRegua.modelos,
    queryFn: async () => {
      const r = await chamarBruto<{ modelos?: ModeloMeta[] }>("orq/regua/modelos");
      if (!r.ok) throw new Error(`Não consegui ler os modelos: ${erroDe(r)}`);
      return r.modelos ?? [];
    },
    enabled: !!chave,
    staleTime: 60_000,
  });

  if (!m) return null;
  const est = ESTADO[m.estado] ?? ESTADO["sem leitura"];
  const v = vinculoDe(regua, chave);
  const tag = tagDe(regua, chave);
  const ligada = m.estado === "ligada";
  const lista = modelos.data ?? [];
  const atual = lista.find((t) => t.nome === v.modelo);
  const aprovados = lista.filter((t) => t.status === "APPROVED");
  const unica = !!regua.unica;
  const nomeMsg = NOME_MENSAGEM[chave] ?? chave;

  let selModelo = <Selo tom="neutro">Lendo a Meta…</Selo>;
  if (!v.modelo) selModelo = <Selo tom="erro">Sem modelo</Selo>;
  else if (atual) {
    const [tom, rot] = STATUS_MODELO[atual.status ?? ""] ?? (["neutro", atual.status || "?"] as [Tom, string]);
    selModelo = <Selo tom={tom}>{rot}</Selo>;
  } else if (modelos.data) selModelo = <Selo tom="erro">Não achei na Meta</Selo>;
  else if (modelos.isError) selModelo = <></>;

  const auto = m.automacao
    ? `${m.automacao.nome ?? ""}${unica ? " · rota desta mensagem" : ""} · ${m.automacao.ultimoEnvio ? `último envio ${dataCurta(m.automacao.ultimoEnvio.executedAt)}` : "nunca enviou"}`
    : v.automacaoId ? `id ${v.automacaoId}` : "nenhuma ainda";

  const nVars = placeholders(v.previa).length;
  const nEnvio = (v.variaveis ?? []).length;
  const faltaVars = nVars !== nEnvio;
  // com vínculo e sem ler o estado no CRM Bwipo não dá para saber se está ligada: não oferece atualizar
  const semLeitura = !!v.automacaoId && m.estado === "sem leitura";
  const podeSinc = !ligada && !semLeitura && !!v.modelo && !!tag && !faltaVars;
  const porque = ligada ? (unica ? "Esta mensagem está ligada: o painel não altera uma rota ligada. Desligue antes." : "Está ligada: o painel não altera automação ligada. Desligue antes.")
    : semLeitura ? "Não deu para ler no CRM Bwipo se a automação está ligada. Atualizar fica bloqueado até ler."
    : !tag ? "Falta a tag que dispara a mensagem (campo abaixo)."
    : !v.modelo ? "Falta o modelo da Meta."
    : faltaVars ? `O texto tem ${nVars} variável(is) e a régua diz o que vai em ${nEnvio}: ajuste "Variáveis no envio" e salve.`
    : v.automacaoId ? "Grava tag, modelo e botão na automação. O estado dela não muda."
    : 'Cria "tag → modelo → fim" desligada. Nenhum aluno recebe nada até alguém ligar.';
  const aprovadoNaMeta = atual?.status === "APPROVED";

  const executar = (rota: string, corpo: unknown, aviso: (r: Record<string, unknown>) => string) => async () => {
    const r = await chamarBruto<{ regua?: Regua }>(rota, { method: "POST", corpo });
    if (!r.ok) {
      const e = erroDe(r);
      onErro(e);
      return e;
    }
    if (r.regua) cliente.setQueryData<RespostaRegua>(chavesRegua.regua, { ok: true, regua: r.regua });
    onAtualizada(r.regua ?? regua, aviso(r as Record<string, unknown>));
  };

  function sincronizar() {
    setPedido({
      titulo: v.automacaoId ? "Atualizar a automação no CRM Bwipo?" : "Criar a automação no CRM Bwipo?",
      texto: v.automacaoId
        ? `Grava na automação: tag "${tag}" → modelo ${v.modelo} (com o botão e as variáveis da régua). Ela está desligada e continua desligada.`
        : `Cria no CRM Bwipo a automação "${nomeMsg}": tag "${tag}" → modelo ${v.modelo} → fim, DESLIGADA. Nenhum aluno recebe nada até alguém ligar.`,
      acao: v.automacaoId ? "Atualizar" : "Criar desligada",
      rodar: executar(`orq/regua/sincronizar/${chave}`, {}, (r) => (r.acao === "criada" ? "Automação criada no CRM Bwipo, desligada." : "Automação atualizada no CRM Bwipo.")),
    });
  }
  function estado(ativa: boolean) {
    if (unica) {
      setPedido({
        titulo: ativa ? `Ligar a mensagem "${nomeMsg}"?` : `Desligar a mensagem "${nomeMsg}"?`,
        texto: ativa
          ? `A partir de agora, todo aluno cujo card receber a tag "${tag}" recebe o modelo ${v.modelo} no WhatsApp, desde que a régua toda também esteja ligada. Ligue só depois de testar.`
          : `Para de enviar "${nomeMsg}" em até 10 s. As outras mensagens da régua continuam como estão.`,
        acao: ativa ? "Ligar" : "Desligar",
        perigo: ativa,
        rodar: executar(`orq/regua/estado/${chave}`, { ativa }, () => (ativa ? "Mensagem ligada: começa a enviar em até 45 s." : "Mensagem desligada.")),
      });
      return;
    }
    setPedido({
      titulo: ativa ? `Ligar "${nomeMsg}" para valer?` : `Desligar "${nomeMsg}"?`,
      texto: ativa
        ? `A partir de agora, todo aluno cujo card receber a tag "${tag}" recebe o modelo ${v.modelo} no WhatsApp. Ligue só depois de testar.`
        : `Para de enviar "${nomeMsg}" em até 10 s: alunos que receberem a tag "${tag}" deixam de receber a mensagem.`,
      acao: ativa ? "Ligar" : "Desligar",
      perigo: ativa,
      rodar: executar(`orq/regua/estado/${chave}`, { ativa }, () => (ativa ? "Ligada: começa a enviar em até 45 s." : "Desligada.")),
    });
  }

  const botao = "controle";
  return (
    <section aria-label="No CRM Bwipo e na Meta" className="flex flex-col gap-2.5 p-3 rounded-xl" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
      <h5 className="text-[11px] font-bold uppercase tracking-[0.08em]" style={{ color: "var(--text-secondary)" }}>No CRM Bwipo e na Meta</h5>
      <div className="flex items-center gap-2 flex-wrap text-xs">
        <span className="font-semibold w-[72px]">{unica ? "Rota" : "Automação"}</span>
        <Selo tom={est.tom}>{est.rotulo}</Selo>
        <small style={{ color: "var(--text-muted)" }}>{auto}</small>
      </div>
      <div className="flex items-center gap-2 flex-wrap text-xs">
        <span className="font-semibold w-[72px]">Modelo</span>
        {v.modelo && <code>{v.modelo}</code>}
        {selModelo}
        {atual?.motivoRecusa && <small style={{ color: "var(--insa-err)" }}>Motivo da recusa: {atual.motivoRecusa}</small>}
      </div>
      {modelos.isError && <p role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{(modelos.error as Error).message}</p>}
      {aprovados.length > 0 && (
        <Campo rotulo="Usar um modelo aprovado" ajuda="Preenche modelo, cabeçalho, texto e botão abaixo. Depois é só Salvar.">
          <select
            className={CLASSE_CAMPO}
            value=""
            onChange={(e) => {
              const t = aprovados.find((x) => x.nome === e.target.value);
              if (t) onUsarModelo(t);
            }}
          >
            <option value="">— escolher —</option>
            {aprovados.map((t) => <option key={t.nome} value={t.nome}>{t.nome}</option>)}
          </select>
        </Campo>
      )}
      <div className="flex flex-wrap gap-2">
        <button type="button" className={botao} aria-expanded={novo} onClick={() => setNovo((x) => !x)}>
          {novo ? "Fechar modelo novo" : "Criar modelo novo"}
        </button>
        <button type="button" className={botao} disabled={!podeSinc} onClick={sincronizar}>
          {v.automacaoId ? "Atualizar automação no CRM Bwipo" : "Criar automação (desligada)"}
        </button>
        {v.automacaoId && m.estado === "ligada" && <button type="button" className={botao} onClick={() => estado(false)}>{unica ? "Desligar esta mensagem" : "Desligar"}</button>}
        {v.automacaoId && m.estado === "desligada" && (
          <button type="button" className={botao} disabled={!aprovadoNaMeta} title={aprovadoNaMeta ? undefined : "O modelo precisa estar aprovado na Meta"} onClick={() => estado(true)}>
            {unica ? "Ligar esta mensagem…" : "Ligar…"}
          </button>
        )}
      </div>
      <small className="text-[11px]" style={{ color: "var(--text-muted)" }}>{porque}</small>
      {novo && (
        <ModeloNovo
          chave={chave}
          v={v}
          onEnviar={(req) =>
            setPedido({
              titulo: "Enviar o modelo para a Meta?",
              texto: `Cria o modelo ${req.nome} no WhatsApp da empresa e manda para a aprovação da Meta (de minutos a 1 dia). Já fica vinculado a "${nomeMsg}" na régua. Nenhum aluno recebe nada por isso.`,
              acao: "Enviar para a Meta",
              rodar: async () => {
                const erro = await executar("orq/regua/modelos", req, (r) => `Modelo ${String(r.modelo)} enviado: ${r.status === "APPROVED" ? "aprovado" : "em análise na Meta"}.`)();
                if (!erro) {
                  setNovo(false);
                  void cliente.invalidateQueries({ queryKey: chavesRegua.modelos });
                }
                return erro;
              },
            })
          }
        />
      )}
      {pedido && (
        <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} perigo={pedido.perigo} onConfirmar={pedido.rodar} onCancelar={() => setPedido(null)} />
      )}
    </section>
  );
}

interface ReqModelo {
  chave: string;
  nome: string;
  categoria: string;
  corpo: string;
  exemplos: Record<string, string>;
  variaveis: string[];
  cabecalho: string;
  rodape: string;
  botao: { texto: string; url: string; exemplo: string; parametro: string };
}

function ModeloNovo({ chave, v, onEnviar }: { chave: string; v: ReturnType<typeof vinculoDe>; onEnviar: (r: ReqModelo) => void }) {
  const [f, setF] = useState({
    nome: `regua_${chave.toLowerCase()}_v1`,
    categoria: "UTILITY",
    cabecalho: String(v.cabecalho ?? ""),
    corpo: String(v.previa ?? ""),
    rodape: "",
    btexto: String(v.botaoTexto ?? ""),
    burl: "",
    bex: "",
    bparam: String(v.botao ?? ""),
  });
  const [ex, setEx] = useState<Record<string, string>>({});
  const [va, setVa] = useState<Record<string, string>>({});
  const set = (k: keyof typeof f) => (e: { target: { value: string } }) => setF((x) => ({ ...x, [k]: e.target.value }));
  const ks = placeholders(f.corpo);
  const entrada = (k: keyof typeof f, max: number, ph?: string) => (
    <input className={CLASSE_CAMPO} value={f[k]} maxLength={max} placeholder={ph} autoComplete="off" onChange={set(k)} />
  );
  return (
    <div className="flex flex-col gap-2.5 pt-2.5 mt-1" style={{ borderTop: "1px solid var(--border-subtle)" }}>
      <h5 className="text-[11px] font-bold uppercase tracking-[0.08em]" style={{ color: "var(--text-secondary)" }}>Modelo novo para a Meta</h5>
      <Campo rotulo="Nome do modelo" ajuda="Minúsculas, números e _. Não dá para reaproveitar nome de modelo apagado.">{entrada("nome", 512)}</Campo>
      <Campo rotulo="Categoria">
        <select className={CLASSE_CAMPO} value={f.categoria} onChange={set("categoria")}>
          <option value="UTILITY">Utilidade (aviso sobre a inscrição)</option>
          <option value="MARKETING">Marketing</option>
        </select>
      </Campo>
      <Campo rotulo="Cabeçalho (opcional)">{entrada("cabecalho", 60)}</Campo>
      <Campo rotulo="Texto da mensagem" ajuda="Use {{1}}, {{2}}… para o que muda por aluno, sempre com texto em volta.">
        <textarea className={`${CLASSE_CAMPO} h-auto min-h-[110px] py-2 whitespace-pre-wrap`} value={f.corpo} maxLength={1024} onChange={set("corpo")} />
      </Campo>
      {ks.map((k, i) => (
        <div key={k} className="grid grid-cols-[auto_1fr] gap-1.5 items-center">
          <b className="text-xs">{`{{${k}}}`}</b>
          <input className={CLASSE_CAMPO} aria-label={`Exemplo de {{${k}}} para a Meta`} placeholder="exemplo para a Meta (ex.: Ana)" maxLength={200} value={ex[k] ?? ""} onChange={(e) => setEx((x) => ({ ...x, [k]: e.target.value }))} />
          <span />
          <input className={CLASSE_CAMPO} aria-label={`O que vai em {{${k}}} no envio`} placeholder="no envio (ex.: {{contact.name | first}})" maxLength={200} value={va[k] ?? v.variaveis?.[i] ?? ""} onChange={(e) => setVa((x) => ({ ...x, [k]: e.target.value }))} />
        </div>
      ))}
      <Campo rotulo="Rodapé (opcional)">{entrada("rodape", 60)}</Campo>
      <Campo rotulo="Botão com link: texto (opcional)">{entrada("btexto", 25)}</Campo>
      <Campo rotulo="Link do botão" ajuda="Para mudar por aluno, termine o link com {{1}}.">{entrada("burl", 2000, "https://…/{{1}}")}</Campo>
      <Campo rotulo="Link de exemplo (com {{1}})">{entrada("bex", 2000, "https://…/abc123")}</Campo>
      <Campo rotulo="No envio, o {{1}} do link vira">{entrada("bparam", 200, "{{dealCustomFields.codigodolinkdaprova}}")}</Campo>
      <div>
        <button
          type="button"
          className="controle controle-primario"
          onClick={() =>
            onEnviar({
              chave,
              nome: f.nome.trim(),
              categoria: f.categoria,
              corpo: f.corpo.trim(),
              exemplos: Object.fromEntries(ks.map((k) => [k, (ex[k] ?? "").trim()])),
              variaveis: ks.map((k, i) => (va[k] ?? v.variaveis?.[i] ?? "").trim()),
              cabecalho: f.cabecalho.trim(),
              rodape: f.rodape.trim(),
              botao: { texto: f.btexto.trim(), url: f.burl.trim(), exemplo: f.bex.trim(), parametro: f.bparam.trim() },
            })
          }
        >
          Enviar para a Meta…
        </button>
      </div>
    </div>
  );
}
