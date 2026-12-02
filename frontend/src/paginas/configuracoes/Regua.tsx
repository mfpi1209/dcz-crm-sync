import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../api";
import type { Aviso } from "../../fixadas";
import { Janela } from "./Janela";

/**
 * Aba Régua: edição das regras da régua de comunicação com os alunos. Veio da tela Inteligência
 * antiga (static/js/intelligence.js: `_loadCommRules`, `_showRuleModal`, `_saveCommRule`,
 * `_deleteCommRule`, `_toggleRuleEnabled`). Mesmas rotas: GET/POST /api/comm/rules e
 * PUT/DELETE /api/comm/rules/<id>.
 */

export interface Regra {
  id: number;
  name: string;
  description?: string | null;
  audience: string;
  trigger_type: string;
  trigger_days: number;
  channel: string;
  escalation_channel?: string | null;
  escalation_after_days?: number | null;
  message_template?: string | null;
  cooldown_days: number;
  max_per_week: number;
  priority?: number | null;
  enabled: boolean;
}

export interface ListaRegras {
  rules?: Regra[];
}

const AUDIENCIAS: Record<string, string> = { todos: "Todos", calouros: "Calouros", veteranos: "Veteranos", risco: "Em Risco" };
const GATILHOS: Record<string, string> = {
  inatividade: "Inatividade",
  score_baixo: "Score Baixo",
  primeiro_acesso: "1º Acesso",
  queda_score: "Queda de Score",
};
const CANAIS: Record<string, string> = { email: "E-mail", whatsapp: "WhatsApp", ambos: "Ambos" };
const ESCALACAO: Record<string, string> = { "": "Nenhum", whatsapp: "WhatsApp", email: "E-mail", ambos: "Ambos" };

const ICONE_CANAL: Record<string, string> = { email: "mail", whatsapp: "chat", ambos: "forum" };

const VARIAVEIS: { nome: string; texto: string }[] = [
  { nome: "{{nome}}", texto: "Nome completo" },
  { nome: "{{primeiro_nome}}", texto: "Primeiro nome" },
  { nome: "{{curso}}", texto: "Nome do curso" },
  { nome: "{{polo}}", texto: "Nome do polo" },
  { nome: "{{email}}", texto: "E-mail do aluno" },
  { nome: "{{rgm}}", texto: "RGM do aluno" },
  { nome: "{{dias_sem_acesso}}", texto: "Dias sem acesso ao AVA" },
  { nome: "{{score}}", texto: "Score de engajamento" },
];

const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

/** Select sem a opção do valor guardado mostra a primeira (e é essa que a antiga enviava). */
const daLista = (valor: string | null | undefined, opcoes: Record<string, string>, padrao: string) =>
  valor != null && valor in opcoes ? valor : padrao;

const inteiro = (txt: string) => parseInt(txt, 10);

function JanelaRegra({
  regra,
  onFechar,
  onSalvo,
  avisar,
}: {
  regra: Regra | null;
  onFechar: () => void;
  onSalvo: () => void;
  avisar: (a: Aviso) => void;
}) {
  const nova = !regra;
  const [nome, setNome] = useState(regra?.name ?? "");
  const [descricao, setDescricao] = useState(regra?.description ?? "");
  const [audiencia, setAudiencia] = useState(daLista(regra?.audience ?? "todos", AUDIENCIAS, "todos"));
  const [gatilho, setGatilho] = useState(daLista(regra?.trigger_type ?? "inatividade", GATILHOS, "inatividade"));
  const [diasGatilho, setDiasGatilho] = useState(String(regra?.trigger_days ?? 7));
  const [canal, setCanal] = useState(daLista(regra?.channel ?? "email", CANAIS, "email"));
  const [canalEsc, setCanalEsc] = useState(daLista(regra?.escalation_channel ?? "", ESCALACAO, ""));
  const [diasEsc, setDiasEsc] = useState(regra?.escalation_after_days ? String(regra.escalation_after_days) : "");
  const [cooldown, setCooldown] = useState(String(regra?.cooldown_days ?? 3));
  const [maxSemana, setMaxSemana] = useState(String(regra?.max_per_week ?? 2));
  const [prioridade, setPrioridade] = useState(String(regra?.priority ?? 0));
  const [modelo, setModelo] = useState(regra?.message_template ?? "");
  const [ativa, setAtiva] = useState(regra ? regra.enabled : true);
  const [erro, setErro] = useState<string | null>(null);

  const salvar = useMutation({
    mutationFn: (corpo: Record<string, unknown>) =>
      api<{ error?: string }>(regra ? `/api/comm/rules/${regra.id}` : "/api/comm/rules", {
        method: regra ? "PUT" : "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(corpo),
      }),
    onSuccess: (d) => {
      if (d?.error) {
        setErro(`Erro: ${d.error}`);
        return;
      }
      avisar({ tipo: "sucesso", texto: nova ? "Regra criada." : "Regra salva." });
      onSalvo();
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  function enviar() {
    const corpo = {
      name: nome.trim(),
      description: descricao.trim(),
      audience: audiencia,
      trigger_type: gatilho,
      trigger_days: inteiro(diasGatilho) || 7,
      channel: canal,
      escalation_channel: canalEsc || null,
      escalation_after_days: inteiro(diasEsc) || null,
      message_template: modelo.trim(),
      cooldown_days: inteiro(cooldown) || 3,
      max_per_week: inteiro(maxSemana) || 2,
      priority: inteiro(prioridade) || 0,
      enabled: ativa,
    };
    if (!corpo.name) {
      setErro("Nome é obrigatório");
      return;
    }
    if (!corpo.message_template) {
      setErro("Template é obrigatório");
      return;
    }
    setErro(null);
    salvar.mutate(corpo);
  }

  return (
    <Janela
      titulo={nova ? "Nova regra" : "Editar regra"}
      largura="max-w-2xl"
      onFechar={onFechar}
      rodape={
        <>
          <button type="button" className="controle" onClick={onFechar}>Cancelar</button>
          <button type="button" className="controle controle-primario" disabled={salvar.isPending} onClick={enviar}>
            {salvar.isPending ? "Salvando…" : "Salvar"}
          </button>
        </>
      }
    >
      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        <label className="block text-xs md:col-span-2" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Nome</span>
          <input className="controle w-full" value={nome} onChange={(e) => setNome(e.target.value)} />
        </label>
        <label className="block text-xs md:col-span-2" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Descrição</span>
          <input className="controle w-full" value={descricao} onChange={(e) => setDescricao(e.target.value)} />
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Audiência</span>
          <select className="controle w-full" value={audiencia} onChange={(e) => setAudiencia(e.target.value)}>
            {Object.entries(AUDIENCIAS).map(([v, r]) => (
              <option key={v} value={v}>{r}</option>
            ))}
          </select>
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Tipo de gatilho</span>
          <select className="controle w-full" value={gatilho} onChange={(e) => setGatilho(e.target.value)}>
            {Object.entries(GATILHOS).map(([v, r]) => (
              <option key={v} value={v}>{r}</option>
            ))}
          </select>
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Dias do gatilho</span>
          <input type="number" min={1} max={365} className="controle w-full" value={diasGatilho} onChange={(e) => setDiasGatilho(e.target.value)} />
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Canal principal</span>
          <select className="controle w-full" value={canal} onChange={(e) => setCanal(e.target.value)}>
            {Object.entries(CANAIS).map(([v, r]) => (
              <option key={v} value={v}>{r}</option>
            ))}
          </select>
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Canal de escalação</span>
          <select className="controle w-full" value={canalEsc} onChange={(e) => setCanalEsc(e.target.value)}>
            {Object.entries(ESCALACAO).map(([v, r]) => (
              <option key={v} value={v}>{r}</option>
            ))}
          </select>
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Escalar após (dias)</span>
          <input type="number" min={1} max={30} placeholder="—" className="controle w-full" value={diasEsc} onChange={(e) => setDiasEsc(e.target.value)} />
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Cooldown (dias)</span>
          <input type="number" min={1} max={30} className="controle w-full" value={cooldown} onChange={(e) => setCooldown(e.target.value)} />
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Máx. por semana</span>
          <input type="number" min={1} max={10} className="controle w-full" value={maxSemana} onChange={(e) => setMaxSemana(e.target.value)} />
        </label>
        <label className="block text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1 font-medium">Prioridade</span>
          <input type="number" min={0} max={100} className="controle w-full" value={prioridade} onChange={(e) => setPrioridade(e.target.value)} />
        </label>
        <div className="md:col-span-2 text-xs" style={{ color: "var(--text-muted)" }}>
          <label className="block">
            <span className="block mb-1 font-medium">Template da mensagem</span>
            <textarea
              rows={4}
              className="controle w-full h-28"
              placeholder="Olá {{primeiro_nome}}, notamos que..."
              value={modelo}
              onChange={(e) => setModelo(e.target.value)}
            />
          </label>
          <p className="mt-1">Variáveis: {VARIAVEIS.map((v) => v.nome).join(", ")}</p>
        </div>
        <label className="flex items-center gap-2 text-sm">
          <input type="checkbox" checked={ativa} onChange={(e) => setAtiva(e.target.checked)} />
          Regra ativa
        </label>
      </div>
      {erro && (
        <p role="alert" className="mt-4 text-sm" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}
    </Janela>
  );
}

export function Regua({
  dados,
  carregando,
  erroCarga,
  recarregar,
  avisar,
}: {
  dados: ListaRegras | undefined;
  carregando: boolean;
  erroCarga: unknown;
  recarregar: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [janela, setJanela] = useState<{ regra: Regra | null } | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const regras = dados?.rules ?? [];

  const alternar = useMutation({
    // A antiga mandava só `{enabled}`, mas o PUT regrava todas as colunas: o nome ia NULL (500)
    // e o resto voltava ao padrão. Aqui vai a regra inteira (como na lista) com `enabled` trocado.
    mutationFn: ({ r, novo }: { r: Regra; novo: boolean }) =>
      api<{ error?: string }>(`/api/comm/rules/${r.id}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name: r.name,
          description: r.description ?? null,
          audience: r.audience,
          trigger_type: r.trigger_type,
          trigger_days: r.trigger_days,
          channel: r.channel,
          escalation_channel: r.escalation_channel ?? null,
          escalation_after_days: r.escalation_after_days ?? null,
          message_template: r.message_template ?? null,
          cooldown_days: r.cooldown_days,
          max_per_week: r.max_per_week,
          priority: r.priority ?? 0,
          enabled: novo,
        }),
      }),
    onSuccess: (d, v) => {
      if (d?.error) {
        setErro(`Erro: ${d.error}`);
        return;
      }
      setErro(null);
      avisar({ tipo: "sucesso", texto: v.novo ? "Regra ativada." : "Regra desativada." });
      recarregar();
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  const excluir = useMutation({
    mutationFn: (r: Regra) => api<{ error?: string }>(`/api/comm/rules/${r.id}`, { method: "DELETE" }),
    onSuccess: (d) => {
      if (d?.error) {
        setErro(`Erro: ${d.error}`);
        return;
      }
      setErro(null);
      avisar({ tipo: "sucesso", texto: "Regra excluída." });
      recarregar();
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  const ocupado = alternar.isPending || excluir.isPending;

  function pedirExclusao(r: Regra) {
    if (!window.confirm("Excluir esta regra permanentemente?")) return;
    setErro(null);
    excluir.mutate(r);
  }

  return (
    <div className="flex flex-col gap-6">
      <section className="cartao overflow-hidden" aria-label="Régua de comunicação">
        <div className="flex flex-wrap items-center justify-between gap-3 px-5 pt-5 pb-3">
          <div>
            <h2 className="text-sm">Régua de comunicação AVA</h2>
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>Defina regras automáticas de engajamento para alunos</p>
          </div>
          <button type="button" className="controle controle-primario" onClick={() => setJanela({ regra: null })}>
            Nova regra
          </button>
        </div>
        {erro && (
          <p role="alert" className="px-5 pb-3 text-sm" style={{ color: "var(--negativo)" }}>
            {erro}
          </p>
        )}
        {!!erroCarga && (
          <p role="alert" className="px-5 pb-3 text-sm" style={{ color: "var(--negativo)" }}>
            Erro: {textoErro(erroCarga)}
          </p>
        )}
        <div className="overflow-x-auto">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th className="text-left">Situação</th>
                <th className="text-left">Nome</th>
                <th className="text-left">Audiência</th>
                <th className="text-left">Gatilho</th>
                <th className="text-left">Canal</th>
                <th className="text-center">Cooldown</th>
                <th className="text-center">Máx./sem.</th>
                <th className="text-left">Ações</th>
              </tr>
            </thead>
            <tbody>
              {carregando && (
                <tr><td colSpan={8} style={{ color: "var(--text-muted)" }}>Carregando...</td></tr>
              )}
              {!carregando && !erroCarga && regras.length === 0 && (
                <tr><td colSpan={8} style={{ color: "var(--text-muted)" }}>Nenhuma regra configurada</td></tr>
              )}
              {regras.map((r) => (
                <tr key={r.id}>
                  <td>
                    <button
                      type="button"
                      title={r.enabled ? "Desativar" : "Ativar"}
                      aria-label={`${r.enabled ? "Desativar" : "Ativar"} regra ${r.name}`}
                      disabled={ocupado}
                      onClick={() => {
                        setErro(null);
                        alternar.mutate({ r, novo: !r.enabled });
                      }}
                    >
                      <span className="selo" data-tom={r.enabled ? "ok" : "neutral"}>{r.enabled ? "Ativa" : "Inativa"}</span>
                    </button>
                  </td>
                  <td className="font-medium" style={{ color: "var(--text-primary)" }}>{r.name}</td>
                  <td className="text-xs">{AUDIENCIAS[r.audience] || r.audience}</td>
                  <td className="text-xs">{GATILHOS[r.trigger_type] || r.trigger_type} ({r.trigger_days}d)</td>
                  <td>
                    <span className="inline-flex items-center gap-1 text-xs">
                      <span className="material-symbols-outlined text-[16px]" aria-hidden>{ICONE_CANAL[r.channel] || ICONE_CANAL.email}</span>
                      {r.channel}{r.escalation_channel ? ` → ${r.escalation_channel}` : ""}
                    </span>
                  </td>
                  <td className="text-center text-xs">{r.cooldown_days}d</td>
                  <td className="text-center text-xs">{r.max_per_week}</td>
                  <td>
                    <div className="flex gap-1">
                      <button type="button" className="controle" aria-label={`Editar regra ${r.name}`} onClick={() => setJanela({ regra: r })}>
                        Editar
                      </button>
                      <button
                        type="button"
                        className="controle"
                        style={{ color: "var(--negativo)" }}
                        aria-label={`Excluir regra ${r.name}`}
                        disabled={ocupado}
                        onClick={() => pedirExclusao(r)}
                      >
                        Excluir
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="cartao p-5" aria-label="Variáveis de template">
        <h2 className="text-sm mb-2">Variáveis de template</h2>
        <p className="text-xs mb-4" style={{ color: "var(--text-muted)" }}>
          Use estas variáveis nas mensagens para personalizar automaticamente:
        </p>
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
          {VARIAVEIS.map((v) => (
            <div key={v.nome} className="rounded-lg p-3" style={{ background: "var(--surface-variant)" }}>
              <code className="text-xs font-mono" style={{ color: "var(--primary)" }}>{v.nome}</code>
              <p className="text-[11px] mt-1" style={{ color: "var(--text-muted)" }}>{v.texto}</p>
            </div>
          ))}
        </div>
      </section>

      {janela && (
        <JanelaRegra
          // Cada abertura nasce com os dados da regra daquele momento (a antiga lia do cache da lista).
          key={janela.regra?.id ?? "nova"}
          regra={janela.regra}
          avisar={avisar}
          onFechar={() => setJanela(null)}
          onSalvo={() => {
            setJanela(null);
            recarregar();
          }}
        />
      )}
    </div>
  );
}
