import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Fragment, useEffect, useState } from "react";
import { ia } from "../cliente";
import { limparRetornoMcp, navegacao, retornoMcp } from "../retornoMcp";
import {
  AvisoErro,
  AvisoOk,
  Caixa,
  Campo,
  Carregando,
  confirmar,
  dataHora,
  ENTRADA,
  PERFIS,
  ROTULO_PERFIL,
  Selo,
  Tabela,
  textoErro,
  Vazio,
} from "./comum";

/** Aba Integrações MCP (só admin): cadastro, teste, catálogo, ferramentas e erros. */

export interface Integracao {
  id: number;
  name: string;
  description: string;
  url: string;
  transport: string;
  auth_type: "none" | "bearer" | "header" | "oauth";
  auth_header_name: string | null;
  active: boolean;
  allowed_profiles: string[];
  max_calls_per_minute: number;
  timeout_s: number;
  deal_url_template: string | null;
  protocol_version?: string | null;
  last_check_at: string | null;
  last_status: string | null;
  last_error: string | null;
  last_latency_ms: number | null;
  catalog_updated_at?: string | null;
  tem_credencial: boolean;
  /** Login OAuth no CRM (ex.: Bwipo): só o estado; os tokens nunca saem do servidor. */
  oauth_conectado?: boolean;
  oauth_conectado_por?: string | null;
  oauth_conectado_em?: string | null;
  oauth_expira_em?: string | null;
  oauth_renovavel?: boolean;
  ferramentas?: { total: number; ligadas: number; revisar: number };
}

export interface Ferramenta {
  id: number;
  integration_id: number;
  name: string;
  title: string | null;
  description: string;
  input_schema: Record<string, unknown> | null;
  classification: Classe;
  classification_auto: Classe;
  enabled: boolean;
  allowed_profiles: string[];
  scope_policy: "sem_garantia" | "livre" | "por_dono";
  owner_arg: string | null;
  owner_result_path: string | null;
  items_path: string | null;
  deal_id_arg: string | null;
  state_tool: string | null;
  state_id_arg: string | null;
  no_comm_side_effects: boolean;
  max_calls_per_run: number;
  needs_review: boolean;
  removed_at: string | null;
  bloqueio: string | null;
  tool_key: string;
  nome_no_modelo?: string;
}

type Classe = "leitura" | "escrita" | "comunicacao_externa";

const CLASSES: { v: Classe; t: string }[] = [
  { v: "leitura", t: "Leitura" },
  { v: "escrita", t: "Escrita" },
  { v: "comunicacao_externa", t: "Comunicação externa" },
];
const ROTULO_CLASSE: Record<string, string> = Object.fromEntries(CLASSES.map((c) => [c.v, c.t]));

const POLITICAS = [
  { v: "sem_garantia", t: "Sem garantia de escopo", ajuda: "Não dá para garantir o escopo: só quem tem nível total usa." },
  { v: "livre", t: "Livre", ajuda: "Não traz dado de cliente nem de consultor (ex.: lista de etapas)." },
  { v: "por_dono", t: "Por dono", ajuda: "O serviço força o dono no argumento e confere o dono em cada item da resposta." },
] as const;

const CHAVE_LISTA = ["ia-admin", "integracoes"];

function comunicacao(f: Ferramenta): boolean {
  return f.classification_auto === "comunicacao_externa" || f.classification === "comunicacao_externa";
}

// ── lista ────────────────────────────────────────────────────────────────
export function Integracoes() {
  const q = useQuery({
    queryKey: CHAVE_LISTA,
    queryFn: () => ia<{ integracoes: Integracao[] }>("/api/admin/integracoes"),
  });
  const [nova, setNova] = useState(false);
  // Volta do login no CRM: guarda o resultado uma vez e limpa a barra de endereço.
  const [retorno, setRetorno] = useState(retornoMcp);
  useEffect(limparRetornoMcp, []);

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      {retorno && (
        <div className="flex items-start gap-2">
          <div className="flex-1 min-w-0">
            {retorno.ok ? (
              <AvisoOk texto="Integração conectada ao CRM. Agora clique em Atualizar catálogo para trazer as ferramentas." />
            ) : (
              <AvisoErro erro={new Error(`Não foi possível conectar ao CRM${retorno.motivo ? `: ${retorno.motivo}` : "."}`)} />
            )}
          </div>
          <button type="button" className="botao-texto" onClick={() => setRetorno(null)} aria-label="Fechar aviso">
            <span className="material-symbols-outlined text-[18px]" aria-hidden>close</span>
          </button>
        </div>
      )}
      <div className="flex flex-wrap items-center gap-2">
        <p className="text-sm mr-auto" style={{ color: "var(--text-muted)" }}>
          Servidores MCP que o assistente pode usar. Ferramenta de comunicação com clientes fica sempre bloqueada.
        </p>
        {!nova && (
          <button type="button" className="controle controle-primario" onClick={() => setNova(true)}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>add</span>
            Nova integração
          </button>
        )}
      </div>
      {nova && <FormIntegracao aoFechar={() => setNova(false)} />}
      {q.isPending && <Carregando />}
      {q.isError && <AvisoErro erro={q.error} />}
      {q.data && !q.data.integracoes.length && !nova && <Vazio texto="Nenhuma integração cadastrada." />}
      {q.data?.integracoes.map((i) => <CartaoIntegracao key={i.id} integ={i} />)}
    </div>
  );
}

function SeloStatus({ i }: { i: Integracao }) {
  if (!i.last_status) return <Selo>Nunca testada</Selo>;
  return i.last_status === "ok" ? <Selo cor="positivo">Conexão ok</Selo> : <Selo cor="negativo">Falha na conexão</Selo>;
}

function CartaoIntegracao({ integ }: { integ: Integracao }) {
  const qc = useQueryClient();
  const [editando, setEditando] = useState(false);
  const [painel, setPainel] = useState<"ferramentas" | "erros" | null>(null);
  const atualizar = () => qc.invalidateQueries({ queryKey: CHAVE_LISTA });

  const testar = useMutation({
    mutationFn: () =>
      ia<{ ok: boolean; erro?: string; latencia_ms: number; ferramentas?: number; versao?: string }>(
        `/api/admin/integracoes/${integ.id}/testar`,
        { method: "POST" },
      ),
    onSettled: atualizar,
  });
  const catalogo = useMutation({
    mutationFn: () =>
      ia<{ novas: number; alteradas: number; removidas: number }>(`/api/admin/integracoes/${integ.id}/catalogo`, { method: "POST" }),
    onSettled: () => {
      void atualizar();
      void qc.invalidateQueries({ queryKey: ["ia-admin", "ferramentas", integ.id] });
    },
  });
  const excluir = useMutation({
    mutationFn: () => ia(`/api/admin/integracoes/${integ.id}`, { method: "DELETE" }),
    onSuccess: atualizar,
  });
  // OAuth: o servidor prepara o login e o navegador vai para a tela de login do CRM.
  const conectar = useMutation({
    mutationFn: () => ia<{ url: string }>(`/api/admin/integracoes/${integ.id}/oauth/iniciar`, { method: "POST" }),
    onSuccess: (r) => navegacao.ir(r.url),
  });
  const desconectar = useMutation({
    mutationFn: () => ia(`/api/admin/integracoes/${integ.id}/oauth/desconectar`, { method: "POST" }),
    onSuccess: atualizar,
  });
  const oauth = integ.auth_type === "oauth";

  const f = integ.ferramentas ?? { total: 0, ligadas: 0, revisar: 0 };

  return (
    <section className="cartao overflow-hidden" aria-label={`Integração ${integ.name}`}>
      <div className="px-5 pt-4 pb-3 flex flex-col gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-base font-semibold mr-1">{integ.name}</h2>
          {integ.active ? <Selo cor="positivo">Ativa</Selo> : <Selo>Inativa</Selo>}
          <SeloStatus i={integ} />
          {f.revisar > 0 && <Selo cor="aviso">{f.revisar} para revisar</Selo>}
        </div>
        {integ.description && <p className="text-sm" style={{ color: "var(--text-secondary)" }}>{integ.description}</p>}
        <p className="text-xs break-all" style={{ color: "var(--text-muted)" }}>
          {integ.url} · autenticação {integ.auth_type}
          {integ.tem_credencial ? " · credencial cadastrada" : ""}
        </p>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Último teste: {dataHora(integ.last_check_at)}
          {integ.last_latency_ms !== null && integ.last_latency_ms !== undefined ? ` · ${integ.last_latency_ms} ms` : ""} · Ferramentas:{" "}
          {f.total} ({f.ligadas} ligadas)
        </p>
        {integ.last_error && (
          <p className="text-xs" style={{ color: "var(--negativo)" }}>
            Último erro: {integ.last_error}
          </p>
        )}
        {oauth && (
          <div className="flex flex-wrap items-center gap-2 text-xs" aria-label="Login no CRM">
            {integ.oauth_conectado ? (
              <>
                <Selo cor="positivo">Conectada ao CRM</Selo>
                <span style={{ color: "var(--text-muted)" }}>
                  por {integ.oauth_conectado_por || "um administrador"} em {dataHora(integ.oauth_conectado_em ?? null)}
                  {integ.oauth_renovavel ? " · renova sozinha" : " · sem renovação: reconecte quando vencer"}
                </span>
              </>
            ) : (
              <Selo cor="aviso">Não conectada: clique em Conectar com o CRM</Selo>
            )}
          </div>
        )}
        <div className="flex flex-wrap gap-2 mt-1">
          {oauth && (
            <button type="button" className="controle controle-primario !h-9" disabled={conectar.isPending} onClick={() => conectar.mutate()}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>login</span>
              {conectar.isPending ? "Abrindo login…" : integ.oauth_conectado ? "Reconectar" : "Conectar com o CRM"}
            </button>
          )}
          {oauth && integ.oauth_conectado && (
            <button
              type="button"
              className="botao-texto"
              disabled={desconectar.isPending}
              onClick={() => {
                if (confirmar("Desconectar do CRM? As ferramentas desta integração param até conectar de novo.")) desconectar.mutate();
              }}
            >
              <span className="material-symbols-outlined text-[18px]" aria-hidden>link_off</span>
              Desconectar
            </button>
          )}
          <button type="button" className="botao-texto" onClick={() => setEditando((v) => !v)}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>edit</span>
            Editar
          </button>
          <button type="button" className="botao-texto" disabled={testar.isPending} onClick={() => testar.mutate()}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>network_check</span>
            {testar.isPending ? "Testando…" : "Testar conexão"}
          </button>
          <button type="button" className="botao-texto" disabled={catalogo.isPending} onClick={() => catalogo.mutate()}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>sync</span>
            {catalogo.isPending ? "Atualizando…" : "Atualizar catálogo"}
          </button>
          <button type="button" className="botao-texto" aria-pressed={painel === "ferramentas"} onClick={() => setPainel((p) => (p === "ferramentas" ? null : "ferramentas"))}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>build</span>
            Ferramentas
          </button>
          <button type="button" className="botao-texto" aria-pressed={painel === "erros"} onClick={() => setPainel((p) => (p === "erros" ? null : "erros"))}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>bug_report</span>
            Erros
          </button>
          <button
            type="button"
            className="botao-texto"
            style={{ color: "var(--negativo)" }}
            disabled={excluir.isPending}
            onClick={() => {
              if (confirmar(`Excluir a integração "${integ.name}"? As ferramentas dela deixam de funcionar.`)) excluir.mutate();
            }}
          >
            <span className="material-symbols-outlined text-[18px]" aria-hidden>delete</span>
            Excluir
          </button>
        </div>
        {testar.isError && <AvisoErro erro={testar.error} />}
        {testar.data &&
          (testar.data.ok ? (
            <AvisoOk texto={`Conectou em ${testar.data.latencia_ms} ms · ${testar.data.ferramentas ?? 0} ferramenta(s) no servidor${testar.data.versao ? ` · protocolo ${testar.data.versao}` : ""}.`} />
          ) : (
            <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
              Falhou ({testar.data.latencia_ms} ms): {testar.data.erro}
            </p>
          ))}
        {catalogo.isError && <AvisoErro erro={catalogo.error} />}
        {catalogo.data && (
          <AvisoOk texto={`Catálogo atualizado: ${catalogo.data.novas} nova(s), ${catalogo.data.alteradas} alterada(s), ${catalogo.data.removidas} removida(s). Ferramentas novas ou alteradas ficam desligadas até revisão.`} />
        )}
        {excluir.isError && <AvisoErro erro={excluir.error} />}
        {conectar.isError && <AvisoErro erro={conectar.error} />}
        {desconectar.isError && <AvisoErro erro={desconectar.error} />}
      </div>
      {editando && (
        <div className="px-5 pb-4">
          <FormIntegracao inicial={integ} aoFechar={() => setEditando(false)} />
        </div>
      )}
      {painel === "ferramentas" && <PainelFerramentas integId={integ.id} />}
      {painel === "erros" && <PainelErros integId={integ.id} />}
    </section>
  );
}

// ── formulário ───────────────────────────────────────────────────────────
interface Form {
  name: string;
  description: string;
  url: string;
  auth_type: "none" | "bearer" | "header" | "oauth";
  auth_header_name: string;
  credencial: string;
  allowed_profiles: string[];
  max_calls_per_minute: string;
  timeout_s: string;
  deal_url_template: string;
  active: boolean;
}

function formDe(i?: Integracao): Form {
  return {
    name: i?.name ?? "",
    description: i?.description ?? "",
    url: i?.url ?? "",
    auth_type: i?.auth_type ?? "bearer",
    auth_header_name: i?.auth_header_name ?? "",
    credencial: "",
    allowed_profiles: i?.allowed_profiles ?? ["admin"],
    max_calls_per_minute: String(i?.max_calls_per_minute ?? 30),
    timeout_s: String(i?.timeout_s ?? 30),
    deal_url_template: i?.deal_url_template ?? "",
    active: i?.active ?? false,
  };
}

function corpoDe(f: Form): Record<string, unknown> {
  const c: Record<string, unknown> = {
    name: f.name.trim(),
    description: f.description,
    url: f.url.trim(),
    transport: "streamable_http",
    auth_type: f.auth_type,
    auth_header_name: f.auth_type === "header" ? f.auth_header_name.trim() : "",
    allowed_profiles: f.allowed_profiles,
    max_calls_per_minute: Number(f.max_calls_per_minute) || 30,
    timeout_s: Number(f.timeout_s) || 30,
    deal_url_template: f.deal_url_template.trim(),
    active: f.active,
  };
  if (f.credencial) c.credencial = f.credencial;
  return c;
}

export function FormIntegracao({ inicial, aoFechar }: { inicial?: Integracao; aoFechar: () => void }) {
  const qc = useQueryClient();
  const [f, setF] = useState<Form>(() => formDe(inicial));
  const mudar = <K extends keyof Form>(k: K, v: Form[K]) => setF((x) => ({ ...x, [k]: v }));

  const salvar = useMutation({
    mutationFn: () => {
      const corpo = corpoDe(f);
      if (!inicial) return ia<Integracao>("/api/admin/integracoes", { method: "POST", corpo });
      // Na edição, só o que mudou (a URL é revalidada no servidor quando vai junto).
      const antes = corpoDe(formDe(inicial));
      const mud: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(corpo)) {
        if (JSON.stringify(v) !== JSON.stringify(antes[k])) mud[k] = v;
      }
      if (!Object.keys(mud).length) return Promise.resolve(inicial);
      return ia<Integracao>(`/api/admin/integracoes/${inicial.id}`, { method: "PATCH", corpo: mud });
    },
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: CHAVE_LISTA });
      aoFechar();
    },
  });

  return (
    <form
      className="cartao p-5 flex flex-col gap-4"
      aria-label={inicial ? `Editar integração ${inicial.name}` : "Nova integração"}
      onSubmit={(e) => {
        e.preventDefault();
        salvar.mutate();
      }}
    >
      <h3 className="text-sm font-semibold">{inicial ? `Editar ${inicial.name}` : "Nova integração MCP"}</h3>
      <div className="grid gap-4 md:grid-cols-2">
        <Campo rotulo="Nome">
          <input className={ENTRADA} required maxLength={80} value={f.name} onChange={(e) => mudar("name", e.target.value)} />
        </Campo>
        <Campo rotulo="URL do servidor MCP" ajuda="HTTPS, transporte streamable HTTP.">
          <input className={ENTRADA} required type="url" value={f.url} onChange={(e) => mudar("url", e.target.value)} />
        </Campo>
        <Campo rotulo="Descrição" className="md:col-span-2">
          <input className={ENTRADA} maxLength={1000} value={f.description} onChange={(e) => mudar("description", e.target.value)} />
        </Campo>
        <Campo rotulo="Transporte">
          <input className={ENTRADA} value="streamable_http" readOnly disabled />
        </Campo>
        <Campo rotulo="Autenticação">
          <select className={ENTRADA} value={f.auth_type} onChange={(e) => mudar("auth_type", e.target.value as Form["auth_type"])}>
            <option value="none">Nenhuma</option>
            <option value="bearer">Bearer (Authorization)</option>
            <option value="header">Cabeçalho próprio</option>
            <option value="oauth">Login no CRM (OAuth)</option>
          </select>
        </Campo>
        {f.auth_type === "header" && (
          <Campo rotulo="Nome do cabeçalho">
            <input className={ENTRADA} maxLength={60} value={f.auth_header_name} onChange={(e) => mudar("auth_header_name", e.target.value)} />
          </Campo>
        )}
        {f.auth_type === "oauth" && (
          <p className="text-xs md:col-span-2" style={{ color: "var(--text-muted)" }}>
            Sem token para colar: depois de salvar, clique em <strong>Conectar com o CRM</strong> e entre com uma conta do CRM
            que enxergue todos os negócios. O acesso fica cifrado no servidor e se renova sozinho; o filtro por dono do
            assistente continua valendo para cada usuário.
          </p>
        )}
        {f.auth_type !== "none" && f.auth_type !== "oauth" && (
          <Campo
            rotulo="Credencial"
            ajuda={inicial?.tem_credencial ? "Credencial cadastrada. Deixe em branco para manter." : "Fica cifrada no servidor e nunca volta para a tela."}
          >
            <input className={ENTRADA} type="password" autoComplete="new-password" value={f.credencial} onChange={(e) => mudar("credencial", e.target.value)} />
          </Campo>
        )}
        <Campo rotulo="Chamadas por minuto">
          <input className={ENTRADA} type="number" min={1} max={600} value={f.max_calls_per_minute} onChange={(e) => mudar("max_calls_per_minute", e.target.value)} />
        </Campo>
        <Campo rotulo="Tempo limite (s)">
          <input className={ENTRADA} type="number" min={1} max={120} value={f.timeout_s} onChange={(e) => mudar("timeout_s", e.target.value)} />
        </Campo>
        <Campo rotulo="Link do negócio" ajuda="https://... com {id} no lugar do número do negócio." className="md:col-span-2">
          <input className={ENTRADA} value={f.deal_url_template} onChange={(e) => mudar("deal_url_template", e.target.value)} />
        </Campo>
        <fieldset className="flex flex-col gap-1">
          <legend className="rotulo mb-1">Perfis que podem usar</legend>
          <div className="flex flex-wrap gap-3">
            {PERFIS.map((p) => (
              <Caixa
                key={p}
                marcado={f.allowed_profiles.includes(p)}
                desligado={p === "admin"}
                onChange={(v) => mudar("allowed_profiles", v ? [...f.allowed_profiles, p] : f.allowed_profiles.filter((x) => x !== p))}
              >
                {ROTULO_PERFIL[p]}
              </Caixa>
            ))}
          </div>
        </fieldset>
        <div className="flex items-end">
          <Caixa marcado={f.active} onChange={(v) => mudar("active", v)}>
            Integração ativa
          </Caixa>
        </div>
      </div>
      {salvar.isError && <AvisoErro erro={salvar.error} />}
      <div className="flex flex-wrap gap-2">
        <button type="submit" className="controle controle-primario" disabled={salvar.isPending}>
          {salvar.isPending ? "Salvando…" : "Salvar"}
        </button>
        <button type="button" className="controle" onClick={aoFechar}>
          Cancelar
        </button>
      </div>
    </form>
  );
}

// ── erros ────────────────────────────────────────────────────────────────
function PainelErros({ integId }: { integId: number }) {
  const q = useQuery({
    queryKey: ["ia-admin", "integracao-erros", integId],
    queryFn: () => ia<{ erros: { at: string; operacao: string; mensagem: string }[] }>(`/api/admin/integracoes/${integId}/erros`),
  });
  return (
    <div className="border-t" style={{ borderColor: "var(--border-subtle)" }}>
      <h3 className="text-sm font-semibold px-5 pt-3">Últimos erros</h3>
      {q.isPending && <div className="px-5"><Carregando /></div>}
      {q.isError && <div className="px-5 pb-3"><AvisoErro erro={q.error} /></div>}
      {q.data && !q.data.erros.length && <Vazio texto="Nenhum erro registrado." />}
      {q.data && q.data.erros.length > 0 && (
        <Tabela rotulo="Erros da integração" alturaMax="320px">
          <thead>
            <tr>
              <th className="text-left">Quando</th>
              <th className="text-left">Operação</th>
              <th className="text-left">Mensagem</th>
            </tr>
          </thead>
          <tbody>
            {q.data.erros.map((e, i) => (
              <tr key={i}>
                <td className="whitespace-nowrap">{dataHora(e.at)}</td>
                <td>{e.operacao}</td>
                <td className="break-words">{e.mensagem}</td>
              </tr>
            ))}
          </tbody>
        </Tabela>
      )}
    </div>
  );
}

// ── ferramentas ──────────────────────────────────────────────────────────
function PainelFerramentas({ integId }: { integId: number }) {
  const qc = useQueryClient();
  const chave = ["ia-admin", "ferramentas", integId];
  const q = useQuery({
    queryKey: chave,
    queryFn: () => ia<{ ferramentas: Ferramenta[] }>(`/api/admin/integracoes/${integId}/ferramentas`),
  });
  const [aberta, setAberta] = useState<number | null>(null);
  const [erro, setErro] = useState<{ id: number; texto: string } | null>(null);

  const alterar = useMutation({
    mutationFn: ({ id, corpo }: { id: number; corpo: Record<string, unknown> }) =>
      ia<Ferramenta>(`/api/admin/integracoes/ferramentas/${id}`, { method: "PATCH", corpo }),
    onMutate: () => setErro(null),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: chave });
      void qc.invalidateQueries({ queryKey: CHAVE_LISTA });
    },
    onError: (e, v) => setErro({ id: v.id, texto: textoErro(e) }),
  });

  return (
    <div className="border-t" style={{ borderColor: "var(--border-subtle)" }}>
      <h3 className="text-sm font-semibold px-5 pt-3">Ferramentas</h3>
      {q.isPending && <div className="px-5"><Carregando /></div>}
      {q.isError && <div className="px-5 pb-3"><AvisoErro erro={q.error} /></div>}
      {q.data && !q.data.ferramentas.length && <Vazio texto='Nenhuma ferramenta. Use "Atualizar catálogo".' />}
      {erro && (
        <div className="px-5 pt-2">
          <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
            {erro.texto}
          </p>
        </div>
      )}
      {q.data && q.data.ferramentas.length > 0 && (
        <Tabela rotulo="Ferramentas da integração">
          <thead>
            <tr>
              <th className="text-left">Ligada</th>
              <th className="text-left">Ferramenta</th>
              <th className="text-left">Classificação</th>
              <th className="text-left">Situação</th>
              <th className="text-left">
                <span className="sr-only">Ações</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {q.data.ferramentas.map((f) => (
              <Fragment key={f.id}>
                <tr className="align-top">
                  <td>
                    <input
                      type="checkbox"
                      aria-label={`Ligar ${f.name}`}
                      checked={f.enabled}
                      disabled={alterar.isPending}
                      onChange={(e) => alterar.mutate({ id: f.id, corpo: { enabled: e.target.checked } })}
                    />
                  </td>
                  <td className="min-w-[220px]">
                    <div className="font-medium break-all">{f.title || f.name}</div>
                    {f.title && <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>{f.name}</div>}
                    <div className="text-xs line-clamp-2" style={{ color: "var(--text-secondary)" }}>{f.description}</div>
                  </td>
                  <td className="whitespace-nowrap">
                    <div>{ROTULO_CLASSE[f.classification] ?? f.classification}</div>
                    <div className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                      automática: {ROTULO_CLASSE[f.classification_auto] ?? f.classification_auto}
                    </div>
                  </td>
                  <td>
                    <div className="flex flex-col gap-1 items-start">
                      {comunicacao(f) ? (
                        <Selo cor="negativo" titulo={f.bloqueio ?? undefined}>
                          <span className="material-symbols-outlined text-[14px]" aria-hidden>block</span>
                          Comunicação com cliente — bloqueada sempre
                        </Selo>
                      ) : f.bloqueio ? (
                        <Selo cor="negativo" titulo={f.bloqueio}>
                          <span className="material-symbols-outlined text-[14px]" aria-hidden>block</span>
                          Bloqueada
                        </Selo>
                      ) : null}
                      {!comunicacao(f) && f.bloqueio && <span className="text-[11px] max-w-[260px]" style={{ color: "var(--negativo)" }}>{f.bloqueio}</span>}
                      {f.needs_review && (
                        <span className="flex flex-wrap items-center gap-1">
                          <Selo cor="aviso">Schema mudou: revisar</Selo>
                          <button
                            type="button"
                            className="text-xs underline"
                            style={{ color: "var(--primary)" }}
                            disabled={alterar.isPending}
                            onClick={() => alterar.mutate({ id: f.id, corpo: { revisada: true } })}
                          >
                            Marcar como revisada
                          </button>
                        </span>
                      )}
                      {f.removed_at && <Selo>Removida do servidor</Selo>}
                      {f.enabled && <Selo cor="positivo">Ligada</Selo>}
                    </div>
                  </td>
                  <td>
                    <button
                      type="button"
                      className="botao-icone"
                      aria-expanded={aberta === f.id}
                      aria-label={`Detalhes de ${f.name}`}
                      onClick={() => setAberta((a) => (a === f.id ? null : f.id))}
                    >
                      <span className="material-symbols-outlined" aria-hidden>{aberta === f.id ? "expand_less" : "expand_more"}</span>
                    </button>
                  </td>
                </tr>
                {aberta === f.id && (
                  <tr>
                    <td colSpan={5}>
                      <EditorFerramenta
                        f={f}
                        salvando={alterar.isPending}
                        aoSalvar={(corpo) => alterar.mutate({ id: f.id, corpo })}
                      />
                    </td>
                  </tr>
                )}
              </Fragment>
            ))}
          </tbody>
        </Tabela>
      )}
    </div>
  );
}

interface FormFerramenta {
  classification: Classe;
  allowed_profiles: string[];
  scope_policy: Ferramenta["scope_policy"];
  owner_arg: string;
  owner_result_path: string;
  items_path: string;
  deal_id_arg: string;
  state_tool: string;
  state_id_arg: string;
  no_comm_side_effects: boolean;
  max_calls_per_run: string;
}

function formFerramenta(f: Ferramenta): FormFerramenta {
  return {
    classification: f.classification,
    allowed_profiles: f.allowed_profiles ?? ["admin"],
    scope_policy: f.scope_policy,
    owner_arg: f.owner_arg ?? "",
    owner_result_path: f.owner_result_path ?? "",
    items_path: f.items_path ?? "",
    deal_id_arg: f.deal_id_arg ?? "",
    state_tool: f.state_tool ?? "",
    state_id_arg: f.state_id_arg ?? "",
    no_comm_side_effects: f.no_comm_side_effects,
    max_calls_per_run: String(f.max_calls_per_run ?? 5),
  };
}

function EditorFerramenta({ f, salvando, aoSalvar }: { f: Ferramenta; salvando: boolean; aoSalvar: (corpo: Record<string, unknown>) => void }) {
  const [form, setForm] = useState<FormFerramenta>(() => formFerramenta(f));
  const [aviso, setAviso] = useState<string | null>(null);
  const mudar = <K extends keyof FormFerramenta>(k: K, v: FormFerramenta[K]) => {
    setAviso(null);
    setForm((x) => ({ ...x, [k]: v }));
  };
  const props = Object.keys(((f.input_schema ?? {}) as { properties?: Record<string, unknown> }).properties ?? {});
  const travada = f.classification_auto === "comunicacao_externa";
  const listaId = `props-${f.id}`;

  function salvar() {
    const antes = formFerramenta(f);
    const corpo: Record<string, unknown> = {};
    for (const k of Object.keys(form) as (keyof FormFerramenta)[]) {
      if (JSON.stringify(form[k]) === JSON.stringify(antes[k])) continue;
      corpo[k] = k === "max_calls_per_run" ? Number(form[k]) : form[k];
    }
    if (!Object.keys(corpo).length) {
      setAviso("Nada mudou.");
      return;
    }
    aoSalvar(corpo);
  }

  const texto = (k: "owner_arg" | "owner_result_path" | "items_path" | "deal_id_arg" | "state_tool" | "state_id_arg", rotulo: string, ajuda: string, lista = false) => (
    <Campo rotulo={rotulo} ajuda={ajuda}>
      <input className={ENTRADA} list={lista ? listaId : undefined} value={form[k]} onChange={(e) => mudar(k, e.target.value)} />
    </Campo>
  );

  return (
    <div className="flex flex-col gap-4 py-2" aria-label={`Configurar ${f.name}`}>
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Chave: <code>{f.tool_key}</code>
        {f.nome_no_modelo ? <> · nome para o modelo: <code>{f.nome_no_modelo}</code></> : null}
      </p>
      <details>
        <summary className="cursor-pointer text-sm" style={{ color: "var(--primary)" }}>Parâmetros (input_schema)</summary>
        <pre className="text-[11px] whitespace-pre-wrap break-all max-h-72 overflow-auto mt-1 p-2 rounded-lg" style={{ background: "var(--bg-elevated)" }}>
          {JSON.stringify(f.input_schema ?? {}, null, 2)}
        </pre>
      </details>
      <datalist id={listaId}>
        {props.map((p) => (
          <option key={p} value={p} />
        ))}
      </datalist>
      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <Campo rotulo="Classificação" ajuda={travada ? "Comunicação com cliente não pode ser reclassificada." : `Automática: ${ROTULO_CLASSE[f.classification_auto]}`}>
          <select className={ENTRADA} value={form.classification} disabled={travada} onChange={(e) => mudar("classification", e.target.value as Classe)}>
            {CLASSES.map((c) => (
              <option key={c.v} value={c.v}>{c.t}</option>
            ))}
          </select>
        </Campo>
        <Campo rotulo="Política de escopo" ajuda={POLITICAS.find((p) => p.v === form.scope_policy)?.ajuda}>
          <select className={ENTRADA} value={form.scope_policy} onChange={(e) => mudar("scope_policy", e.target.value as FormFerramenta["scope_policy"])}>
            {POLITICAS.map((p) => (
              <option key={p.v} value={p.v}>{p.t}</option>
            ))}
          </select>
        </Campo>
        <Campo rotulo="Máx. chamadas por resposta" ajuda="1 a 50">
          <input className={ENTRADA} type="number" min={1} max={50} value={form.max_calls_per_run} onChange={(e) => mudar("max_calls_per_run", e.target.value)} />
        </Campo>
        {texto("owner_arg", "Argumento do dono", "Parâmetro que recebe o dono (política por dono).", true)}
        {texto("owner_result_path", "Caminho do dono na resposta", "Ex.: owner.id")}
        {texto("items_path", "Caminho da lista na resposta", "Ex.: data.items")}
        {texto("deal_id_arg", "Argumento do id do negócio", "Monta o link do negócio.", true)}
        {texto("state_tool", "Ferramenta de leitura do estado", "Lê o estado antes de confirmar uma escrita.")}
        {texto("state_id_arg", "Argumento do id na leitura do estado", "Parâmetro da ferramenta de estado.")}
      </div>
      <fieldset>
        <legend className="rotulo mb-1">Perfis que podem usar</legend>
        <div className="flex flex-wrap gap-3">
          {PERFIS.map((p) => (
            <Caixa
              key={p}
              marcado={form.allowed_profiles.includes(p)}
              desligado={p === "admin"}
              onChange={(v) => mudar("allowed_profiles", v ? [...form.allowed_profiles, p] : form.allowed_profiles.filter((x) => x !== p))}
            >
              {ROTULO_PERFIL[p]}
            </Caixa>
          ))}
        </div>
      </fieldset>
      {form.classification === "escrita" && (
        <Caixa marcado={form.no_comm_side_effects} onChange={(v) => mudar("no_comm_side_effects", v)}>
          Confirmo que esta escrita não dispara mensagem, e-mail, WhatsApp nem automação para o cliente
        </Caixa>
      )}
      <div className="flex flex-wrap items-center gap-2">
        <button type="button" className="controle controle-primario" disabled={salvando} onClick={salvar}>
          {salvando ? "Salvando…" : "Salvar ferramenta"}
        </button>
        {aviso && <span className="text-sm" style={{ color: "var(--text-muted)" }}>{aviso}</span>}
      </div>
    </div>
  );
}

/** Todas as ferramentas de todas as integrações (para as personalizações por usuário). */
export async function todasFerramentas(): Promise<(Ferramenta & { integracao: string })[]> {
  const { integracoes } = await ia<{ integracoes: Integracao[] }>("/api/admin/integracoes");
  const listas = await Promise.all(
    integracoes.map(async (i) => {
      const { ferramentas } = await ia<{ ferramentas: Ferramenta[] }>(`/api/admin/integracoes/${i.id}/ferramentas`);
      return ferramentas.filter((f) => !f.removed_at).map((f) => ({ ...f, integracao: i.name }));
    }),
  );
  return listas.flat();
}

