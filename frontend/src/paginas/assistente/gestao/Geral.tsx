import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { ErroIA, ia } from "../cliente";
import { AREA, AvisoErro, AvisoOk, Caixa, Campo, Carregando, ENTRADA, ESTILO_AREA, Secao, Selo, textoErro } from "./comum";

/** Aba Geral: configurações do assistente (`ai_settings`), modelo e limites da infraestrutura. */

export type Config = Record<string, unknown>;

export interface RespostaConfig {
  config: Config;
  infra: Record<string, unknown>;
  faltando: string[];
}

interface RespostaModelos {
  modelos: { id: string; owned_by?: string; created?: number | null }[];
  procurados: Record<string, string[]>;
  aviso: string;
}

type TesteModelo = { ok: true; resposta: string; latencia_ms: number } | { ok: false; erro: string };

/** Campos inteiros: chave, rótulo, mínimo e máximo (iguais ao settings_store.py). */
const INTEIROS: { chave: string; rotulo: string; min: number; max: number; ajuda?: string }[] = [
  { chave: "max_output_tokens", rotulo: "Máx. tokens de saída", min: 256, max: 32000 },
  { chave: "max_input_tokens", rotulo: "Máx. tokens de entrada", min: 2000, max: 200000 },
  { chave: "max_tool_calls", rotulo: "Máx. chamadas de ferramenta por resposta", min: 0, max: 30 },
  { chave: "max_tool_rounds", rotulo: "Máx. rodadas de ferramentas", min: 1, max: 10 },
  { chave: "run_timeout_s", rotulo: "Tempo máximo da resposta (s)", min: 10, max: 600 },
  { chave: "history_messages", rotulo: "Mensagens de histórico", min: 2, max: 60 },
  { chave: "summary_trigger_tokens", rotulo: "Resumir a conversa a partir de (tokens)", min: 2000, max: 100000 },
  { chave: "action_ttl_minutes", rotulo: "Validade da ação proposta (min)", min: 1, max: 120 },
  { chave: "rate_per_minute", rotulo: "Perguntas por minuto por usuário", min: 1, max: 120 },
  { chave: "knowledge_top_k", rotulo: "Trechos da base por pergunta", min: 1, max: 20 },
];

const ESFORCO = [
  ["", "Padrão do modelo"],
  ["minimal", "Mínimo"],
  ["low", "Baixo"],
  ["medium", "Médio"],
  ["high", "Alto"],
] as const;

const VERBOSIDADE = [
  ["", "Padrão do modelo"],
  ["low", "Baixa"],
  ["medium", "Média"],
  ["high", "Alta"],
] as const;

const ROTULO_INFRA: Record<string, string> = {
  max_sessoes: "Sessões simultâneas",
  max_geracoes: "Gerações simultâneas",
  max_geracoes_por_usuario: "Gerações por usuário",
  max_mcp: "Chamadas MCP simultâneas",
  max_painel: "Chamadas ao painel simultâneas",
  db_pool_por_processo: "Conexões ao banco por processo",
  timeout_db_s: "Tempo limite do banco (s)",
  timeout_mcp_s: "Tempo limite do MCP (s)",
  timeout_execucao_s: "Tempo limite da execução (s)",
  fila_max: "Tamanho máximo da fila",
  embedding: "Modelo de embedding",
};

type Rascunho = Record<string, string | boolean>;

function paraRascunho(c: Config): Rascunho {
  const r: Rascunho = {};
  for (const [k, v] of Object.entries(c)) {
    if (typeof v === "boolean") r[k] = v;
    else if (v === null || v === undefined) r[k] = "";
    else r[k] = String(v);
  }
  return r;
}

/** Prazo de guarda dos anexos (fica na seção Anexos, não em "Geração e limites"). */
const GUARDA_ANEXOS = { chave: "attachments_retention_days", rotulo: "Dias de guarda dos anexos", min: 1, max: 365 };

const CHAVES_INTEIRAS = new Set([...INTEIROS.map((i) => i.chave), GUARDA_ANEXOS.chave]);

/**
 * Erros por campo do servidor: objeto `{campo: mensagem}` (validação) ou lista de campos
 * (ex.: o teste de imagem ao ligar os anexos), que recebe a mensagem geral.
 */
function errosDoServidor(e: unknown): Record<string, string> {
  if (!(e instanceof ErroIA)) return {};
  const campos = e.corpo?.campos;
  if (Array.isArray(campos)) return Object.fromEntries(campos.filter((c): c is string => typeof c === "string").map((c) => [c, e.message]));
  if (campos && typeof campos === "object") return campos as Record<string, string>;
  return {};
}

/** Valor que vai para o servidor. Inteiro inválido segue como texto para o servidor explicar. */
function paraServidor(chave: string, v: string | boolean): unknown {
  if (typeof v === "boolean") return v;
  if (chave === "temperature") {
    if (v.trim() === "") return null;
    const n = Number(v.replace(",", "."));
    return Number.isFinite(n) ? n : v;
  }
  if (CHAVES_INTEIRAS.has(chave)) {
    const n = Number(v);
    return v.trim() !== "" && Number.isInteger(n) ? n : v;
  }
  return v;
}

/** Só as chaves que mudaram em relação ao que veio do servidor. */
export function mudancas(original: Config, rascunho: Rascunho): Config {
  const out: Config = {};
  for (const [k, v] of Object.entries(rascunho)) {
    if (!(k in original)) continue;
    const novo = paraServidor(k, v);
    const antes = original[k] ?? null;
    if (novo !== antes) out[k] = novo;
  }
  return out;
}

export function Geral() {
  const qc = useQueryClient();
  const q = useQuery({ queryKey: ["ia-admin", "config"], queryFn: () => ia<RespostaConfig>("/api/admin/config") });
  const [rascunho, setRascunho] = useState<Rascunho | null>(null);
  const [errosCampo, setErrosCampo] = useState<Record<string, string>>({});
  const [ok, setOk] = useState<string | null>(null);

  useEffect(() => {
    if (q.data && rascunho === null) setRascunho(paraRascunho(q.data.config));
  }, [q.data, rascunho]);

  const salvar = useMutation({
    mutationFn: (corpo: Config) => ia<{ config: Config }>("/api/admin/config", { method: "PUT", corpo }),
    onSuccess: (r) => {
      setErrosCampo({});
      setOk("Configurações salvas.");
      qc.setQueryData<RespostaConfig>(["ia-admin", "config"], (d) => (d ? { ...d, config: r.config } : d));
      setRascunho(paraRascunho(r.config));
      void qc.invalidateQueries({ queryKey: ["ia-admin", "config"] });
    },
    onError: (e) => {
      setOk(null);
      setErrosCampo(errosDoServidor(e));
    },
  });

  const modelos = useMutation({ mutationFn: () => ia<RespostaModelos>("/api/admin/modelos") });
  const teste = useMutation({
    mutationFn: (corpo: { model: string; reasoning_effort: string }) =>
      ia<TesteModelo>("/api/admin/modelos/testar", { method: "POST", corpo }),
  });

  if (q.isPending) return <Carregando />;
  if (q.isError) return <AvisoErro erro={q.error} />;
  if (!rascunho) return <Carregando />;

  const original = q.data.config;
  const r = rascunho;
  const texto = (k: string) => (typeof r[k] === "string" ? (r[k] as string) : "");
  const mudar = (k: string, v: string | boolean) => {
    setOk(null);
    setRascunho((x) => ({ ...(x as Rascunho), [k]: v }));
  };

  function enviar(e: React.FormEvent) {
    e.preventDefault();
    const corpo = mudancas(original, r);
    if (!Object.keys(corpo).length) {
      setOk("Nada mudou.");
      return;
    }
    salvar.mutate(corpo);
  }

  const listaModelos = modelos.data?.modelos ?? [];

  return (
    <div className="flex flex-col gap-4 max-w-5xl">
      {q.data.faltando.length > 0 && (
        <div role="alert" className="cartao p-4 text-sm" style={{ color: "var(--aviso)" }}>
          <p className="font-semibold flex items-center gap-1">
            <span className="material-symbols-outlined text-[18px]" aria-hidden>warning</span>
            Faltam variáveis de ambiente no serviço:
          </p>
          <ul className="list-disc ml-6 mt-1">
            {q.data.faltando.map((f) => (
              <li key={f}>{f}</li>
            ))}
          </ul>
        </div>
      )}

      <form onSubmit={enviar} className="flex flex-col gap-4" aria-label="Configurações gerais">
        <Secao titulo="Assistente" icone="smart_toy">
          <div className="grid gap-4 px-5 pb-5 md:grid-cols-2">
            <div className="md:col-span-2">
              <Caixa marcado={r.enabled === true} onChange={(v) => mudar("enabled", v)}>
                Assistente ligado para os usuários
              </Caixa>
              {errosCampo.enabled && <p className="text-xs" style={{ color: "var(--negativo)" }}>{errosCampo.enabled}</p>}
            </div>
            <Campo rotulo="Nome do assistente" erro={errosCampo.assistant_name}>
              <input className={ENTRADA} value={texto("assistant_name")} maxLength={60} onChange={(e) => mudar("assistant_name", e.target.value)} />
            </Campo>
            <Campo rotulo="Modelo" erro={errosCampo.model} ajuda="Use um id que exista na conta (verifique abaixo).">
              <input className={ENTRADA} list="ia-modelos" value={texto("model")} onChange={(e) => mudar("model", e.target.value)} />
            </Campo>
            <Campo rotulo="Modelo do resumo" erro={errosCampo.summary_model} ajuda="Vazio = o mesmo modelo.">
              <input className={ENTRADA} list="ia-modelos" value={texto("summary_model")} onChange={(e) => mudar("summary_model", e.target.value)} />
            </Campo>
            <datalist id="ia-modelos">
              {listaModelos.map((m) => (
                <option key={m.id} value={m.id} />
              ))}
            </datalist>
            <div className="flex flex-wrap gap-2 items-end">
              <button type="button" className="controle" disabled={modelos.isPending} onClick={() => modelos.mutate()}>
                <span className="material-symbols-outlined text-[18px]" aria-hidden>travel_explore</span>
                {modelos.isPending ? "Verificando…" : "Verificar modelos disponíveis"}
              </button>
              <button
                type="button"
                className="controle"
                disabled={teste.isPending || !texto("model").trim()}
                onClick={() => teste.mutate({ model: texto("model").trim(), reasoning_effort: texto("reasoning_effort") })}
              >
                <span className="material-symbols-outlined text-[18px]" aria-hidden>science</span>
                {teste.isPending ? "Testando…" : "Testar modelo"}
              </button>
            </div>

            {(modelos.isError || modelos.data) && (
              <div className="md:col-span-2 text-sm flex flex-col gap-1" aria-label="Modelos disponíveis">
                {modelos.isError && <AvisoErro erro={modelos.error} />}
                {modelos.data && (
                  <>
                    <p>
                      {listaModelos.length} modelo(s) na conta. Escolha no campo "Modelo" (a lista aparece ao digitar).
                    </p>
                    {Object.entries(modelos.data.procurados).map(([nome, ids]) => (
                      <p key={nome}>
                        <strong className="capitalize">{nome}</strong>:{" "}
                        {ids.length ? ids.join(", ") : <span style={{ color: "var(--aviso)" }}>não encontrado na conta</span>}
                      </p>
                    ))}
                    <p className="text-xs" style={{ color: "var(--text-muted)" }}>{modelos.data.aviso}</p>
                    <details>
                      <summary className="cursor-pointer text-xs" style={{ color: "var(--primary)" }}>Ver todos os modelos</summary>
                      <ul className="text-xs columns-1 sm:columns-2 md:columns-3 mt-1">
                        {listaModelos.map((m) => (
                          <li key={m.id}>
                            <button type="button" className="underline-offset-2 hover:underline" onClick={() => mudar("model", m.id)}>
                              {m.id}
                            </button>
                          </li>
                        ))}
                      </ul>
                    </details>
                  </>
                )}
              </div>
            )}

            {(teste.isError || teste.data) && (
              <div className="md:col-span-2 text-sm" aria-label="Resultado do teste do modelo">
                {teste.isError && <AvisoErro erro={teste.error} />}
                {teste.data &&
                  (teste.data.ok ? (
                    <p style={{ color: "var(--positivo)" }}>
                      Modelo respondeu em {teste.data.latencia_ms} ms: “{teste.data.resposta}”
                    </p>
                  ) : (
                    <p role="alert" style={{ color: "var(--negativo)" }}>Falhou: {teste.data.erro}</p>
                  ))}
              </div>
            )}
          </div>
        </Secao>

        <Secao titulo="Instruções" icone="description">
          <div className="px-5 pb-5">
            <Campo rotulo="Instruções do sistema" erro={errosCampo.instructions} ajuda={`${texto("instructions").length} de 8000 caracteres.`}>
              <textarea
                className={AREA}
                style={ESTILO_AREA}
                rows={8}
                maxLength={8000}
                value={texto("instructions")}
                onChange={(e) => mudar("instructions", e.target.value)}
              />
            </Campo>
          </div>
        </Secao>

        <Secao titulo="Geração e limites" icone="speed">
          <div className="grid gap-4 px-5 pb-5 sm:grid-cols-2 lg:grid-cols-3">
            <Campo rotulo="Temperatura" erro={errosCampo.temperature} ajuda="0 a 2. Vazio = não envia (padrão do modelo).">
              <input className={ENTRADA} inputMode="decimal" value={texto("temperature")} onChange={(e) => mudar("temperature", e.target.value)} />
            </Campo>
            <Campo rotulo="Esforço de raciocínio" erro={errosCampo.reasoning_effort}>
              <select className={ENTRADA} value={texto("reasoning_effort")} onChange={(e) => mudar("reasoning_effort", e.target.value)}>
                {ESFORCO.map(([v, t]) => (
                  <option key={v} value={v}>{t}</option>
                ))}
              </select>
            </Campo>
            <Campo rotulo="Verbosidade" erro={errosCampo.verbosity}>
              <select className={ENTRADA} value={texto("verbosity")} onChange={(e) => mudar("verbosity", e.target.value)}>
                {VERBOSIDADE.map(([v, t]) => (
                  <option key={v} value={v}>{t}</option>
                ))}
              </select>
            </Campo>
            {INTEIROS.filter((i) => i.chave in original).map((i) => (
              <Campo key={i.chave} rotulo={i.rotulo} erro={errosCampo[i.chave]} ajuda={`${i.min} a ${i.max}`}>
                <input className={ENTRADA} type="number" min={i.min} max={i.max} step={1} value={texto(i.chave)} onChange={(e) => mudar(i.chave, e.target.value)} />
              </Campo>
            ))}
          </div>
        </Secao>

        {"attachments_enabled" in original && (
          <Secao titulo="Anexos" icone="attach_file">
            <div className="grid gap-4 px-5 pb-5 md:grid-cols-2">
              <div className="md:col-span-2 flex flex-col gap-1">
                <Caixa
                  marcado={r.attachments_enabled === true}
                  onChange={(v) => mudar("attachments_enabled", v)}
                  descritoPor={errosCampo.attachments_enabled ? "erro-attachments_enabled" : undefined}
                >
                  Aceitar anexos
                </Caixa>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                  Imagens (PNG, JPG, WEBP) e arquivos (XLSX, CSV, PDF, DOCX, PPTX, TXT, MD, JSON) na pergunta. Ao ligar (ou trocar o
                  modelo com anexos ligados), o serviço manda uma imagem de teste ao modelo e só salva se ele conseguir ler.
                  Desligar esconde o clipe; anexos antigos continuam na conversa, mas não vão mais ao modelo.
                </p>
                {errosCampo.attachments_enabled && (
                  <p id="erro-attachments_enabled" role="alert" className="text-xs" style={{ color: "var(--negativo)" }}>
                    {errosCampo.attachments_enabled}
                  </p>
                )}
              </div>
              {GUARDA_ANEXOS.chave in original && (
                <Campo
                  rotulo={GUARDA_ANEXOS.rotulo}
                  erro={errosCampo[GUARDA_ANEXOS.chave]}
                  ajuda={`${GUARDA_ANEXOS.min} a ${GUARDA_ANEXOS.max}. Depois disso o arquivo e o texto lido dele são apagados e a conversa mostra "expirado".`}
                >
                  <input
                    className={ENTRADA}
                    type="number"
                    min={GUARDA_ANEXOS.min}
                    max={GUARDA_ANEXOS.max}
                    step={1}
                    value={texto(GUARDA_ANEXOS.chave)}
                    onChange={(e) => mudar(GUARDA_ANEXOS.chave, e.target.value)}
                  />
                </Campo>
              )}
            </div>
          </Secao>
        )}

        <div className="flex flex-wrap items-center gap-3">
          <button type="submit" className="controle controle-primario" disabled={salvar.isPending}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>save</span>
            {salvar.isPending ? "Salvando…" : "Salvar configurações"}
          </button>
          <button
            type="button"
            className="controle"
            onClick={() => {
              setRascunho(paraRascunho(original));
              setErrosCampo({});
              setOk(null);
            }}
          >
            Descartar mudanças
          </button>
          <AvisoOk texto={ok} />
        </div>
        {salvar.isError && <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>{textoErro(salvar.error)}</p>}
      </form>

      <Secao titulo="Limites da infraestrutura (somente leitura)" icone="dns">
        <p className="text-xs px-5 pb-2" style={{ color: "var(--text-muted)" }}>
          Definidos nas variáveis de ambiente do serviço. Mudam só com novo deploy.
        </p>
        <dl className="grid gap-x-6 gap-y-2 px-5 pb-5 text-sm sm:grid-cols-2 lg:grid-cols-3">
          {Object.entries(q.data.infra).map(([k, v]) => (
            <div key={k} className="flex justify-between gap-2 border-b py-1" style={{ borderColor: "var(--border-subtle)" }}>
              <dt style={{ color: "var(--text-secondary)" }}>{ROTULO_INFRA[k] ?? k}</dt>
              <dd className="tabular-nums font-semibold">{v === null || v === undefined || v === "" ? <Selo>—</Selo> : String(v)}</dd>
            </div>
          ))}
        </dl>
      </Secao>
    </div>
  );
}
