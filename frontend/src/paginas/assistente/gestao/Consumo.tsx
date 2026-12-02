import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { ia } from "../cliente";
import {
  AvisoErro,
  AvisoOk,
  Campo,
  Carregando,
  confirmar,
  data,
  ENTRADA,
  Indicador,
  num,
  periodoDoMes,
  qs,
  Secao,
  SeletorPeriodo,
  Tabela,
  useNomeUsuario,
  usd,
  Vazio,
  type Periodo,
} from "./comum";

/** Aba Consumo: tokens e custo no período, limites de uso e tarifas oficiais dos modelos. */

export interface RespostaConsumo {
  periodo: Periodo;
  total: {
    entrada: number;
    cache: number;
    saida: number;
    raciocinio: number;
    custo: number;
    sem_tarifa: number;
    perguntas: number;
    usuarios: number;
  };
  por_usuario: { user_id: number; entrada: number; saida: number; custo: number; perguntas: number }[];
  por_equipe: { equipe: string; tokens: number; custo: number; perguntas: number }[];
  por_modelo: { model: string; kind: string; entrada: number; saida: number; custo: number }[];
  por_dia: { dia: string; tokens: number; custo: number }[];
}

interface Limite {
  scope: "global" | "usuario" | "equipe";
  scope_id: string;
  monthly_budget_usd: number | null;
  daily_budget_usd: number | null;
  monthly_requests: number | null;
  daily_requests: number | null;
  monthly_tokens: number | null;
}

interface Tarifa {
  id: number;
  model: string;
  input_per_1m: number;
  cached_input_per_1m: number;
  output_per_1m: number;
  effective_from: string;
  source: string;
}

const ESCOPO: Record<string, string> = { global: "Global", usuario: "Usuário", equipe: "Equipe" };
const TIPO_USO: Record<string, string> = {
  resposta: "Resposta",
  titulo: "Título/teste",
  resumo: "Resumo",
  embedding_busca: "Embedding (busca)",
  embedding_indexacao: "Embedding (indexação)",
};

export function Consumo() {
  const [rascunho, setRascunho] = useState<Periodo>(periodoDoMes);
  const [periodo, setPeriodo] = useState<Periodo>(rascunho);
  const nome = useNomeUsuario(true);
  const q = useQuery({
    queryKey: ["ia-admin", "consumo", periodo.de, periodo.ate],
    queryFn: () => ia<RespostaConsumo>(`/api/admin/consumo${qs({ de: periodo.de, ate: periodo.ate })}`),
  });

  const d = q.data;
  const maxDia = d ? Math.max(1, ...d.por_dia.map((x) => x.tokens)) : 1;

  return (
    <div className="flex flex-col gap-4 max-w-6xl">
      <div className="flex flex-wrap gap-2 items-center">
        <SeletorPeriodo valor={rascunho} onChange={setRascunho} />
        <button type="button" className="controle" onClick={() => setPeriodo({ ...rascunho })}>
          Aplicar
        </button>
      </div>
      {q.isPending && <Carregando />}
      {q.isError && <AvisoErro erro={q.error} />}
      {d && (
        <>
          {d.total.sem_tarifa > 0 && (
            <div role="alert" className="cartao p-4 text-sm" style={{ color: "var(--aviso)" }}>
              {num(d.total.sem_tarifa)} registro(s) de uso sem tarifa cadastrada: o custo abaixo está subestimado. Cadastre a tarifa oficial do
              modelo em "Tarifas".
            </div>
          )}
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            <Indicador rotulo="Perguntas" valor={num(d.total.perguntas)} />
            <Indicador rotulo="Usuários" valor={num(d.total.usuarios)} />
            <Indicador rotulo="Custo" valor={usd(d.total.custo)} />
            <Indicador rotulo="Tokens de entrada" valor={num(d.total.entrada)} contexto={`${num(d.total.cache)} em cache`} />
            <Indicador rotulo="Tokens de saída" valor={num(d.total.saida)} />
            <Indicador rotulo="Tokens de raciocínio" valor={num(d.total.raciocinio)} />
            <Indicador rotulo="Tokens em cache" valor={num(d.total.cache)} />
          </div>

          <Secao titulo="Por dia" icone="calendar_view_day">
            {!d.por_dia.length ? (
              <Vazio texto="Sem uso no período." />
            ) : (
              <Tabela rotulo="Consumo por dia" alturaMax="360px">
                <thead>
                  <tr>
                    <th className="text-left">Dia</th>
                    <th className="w-[40%]"><span className="sr-only">Proporção</span></th>
                    <th className="text-right">Tokens</th>
                    <th className="text-right">Custo</th>
                  </tr>
                </thead>
                <tbody>
                  {d.por_dia.map((x) => (
                    <tr key={x.dia}>
                      <td className="whitespace-nowrap">{data(x.dia)}</td>
                      <td>
                        <div className="h-1.5 rounded-full min-w-[80px]" style={{ background: "var(--bg-elevated)" }} aria-hidden>
                          <div className="h-1.5 rounded-full" style={{ width: `${(x.tokens / maxDia) * 100}%`, background: "var(--primary)" }} />
                        </div>
                      </td>
                      <td className="text-right tabular-nums">{num(x.tokens)}</td>
                      <td className="text-right tabular-nums">{usd(x.custo)}</td>
                    </tr>
                  ))}
                </tbody>
              </Tabela>
            )}
          </Secao>

          <div className="grid gap-4 lg:grid-cols-2">
            <Secao titulo="Por usuário" icone="person">
              {!d.por_usuario.length ? (
                <Vazio texto="Sem uso no período." />
              ) : (
                <Tabela rotulo="Consumo por usuário" alturaMax="360px">
                  <thead>
                    <tr>
                      <th className="text-left">Usuário</th>
                      <th className="text-right">Perguntas</th>
                      <th className="text-right">Entrada</th>
                      <th className="text-right">Saída</th>
                      <th className="text-right">Custo</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.por_usuario.map((x) => (
                      <tr key={x.user_id}>
                        <td className="whitespace-nowrap">{nome(x.user_id)}</td>
                        <td className="text-right tabular-nums">{num(x.perguntas)}</td>
                        <td className="text-right tabular-nums">{num(x.entrada)}</td>
                        <td className="text-right tabular-nums">{num(x.saida)}</td>
                        <td className="text-right tabular-nums">{usd(x.custo)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Tabela>
              )}
            </Secao>
            <Secao titulo="Por equipe" icone="groups">
              {!d.por_equipe.length ? (
                <Vazio texto="Sem uso no período." />
              ) : (
                <Tabela rotulo="Consumo por equipe" alturaMax="360px">
                  <thead>
                    <tr>
                      <th className="text-left">Equipe</th>
                      <th className="text-right">Perguntas</th>
                      <th className="text-right">Tokens</th>
                      <th className="text-right">Custo</th>
                    </tr>
                  </thead>
                  <tbody>
                    {d.por_equipe.map((x) => (
                      <tr key={x.equipe}>
                        <td>{x.equipe}</td>
                        <td className="text-right tabular-nums">{num(x.perguntas)}</td>
                        <td className="text-right tabular-nums">{num(x.tokens)}</td>
                        <td className="text-right tabular-nums">{usd(x.custo)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Tabela>
              )}
            </Secao>
          </div>

          <Secao titulo="Por modelo" icone="memory">
            {!d.por_modelo.length ? (
              <Vazio texto="Sem uso no período." />
            ) : (
              <Tabela rotulo="Consumo por modelo">
                <thead>
                  <tr>
                    <th className="text-left">Modelo</th>
                    <th className="text-left">Uso</th>
                    <th className="text-right">Entrada</th>
                    <th className="text-right">Saída</th>
                    <th className="text-right">Custo</th>
                  </tr>
                </thead>
                <tbody>
                  {d.por_modelo.map((x) => (
                    <tr key={`${x.model}:${x.kind}`}>
                      <td className="break-all">{x.model}</td>
                      <td>{TIPO_USO[x.kind] ?? x.kind}</td>
                      <td className="text-right tabular-nums">{num(x.entrada)}</td>
                      <td className="text-right tabular-nums">{num(x.saida)}</td>
                      <td className="text-right tabular-nums">{usd(x.custo)}</td>
                    </tr>
                  ))}
                </tbody>
              </Tabela>
            )}
          </Secao>
        </>
      )}

      <Limites />
      <Tarifas />
    </div>
  );
}

// ── limites ──────────────────────────────────────────────────────────────
const CAMPOS_LIMITE: { k: keyof Omit<Limite, "scope" | "scope_id">; t: string; decimal?: boolean }[] = [
  { k: "monthly_budget_usd", t: "Orçamento mensal (US$)", decimal: true },
  { k: "daily_budget_usd", t: "Orçamento diário (US$)", decimal: true },
  { k: "monthly_requests", t: "Perguntas por mês" },
  { k: "daily_requests", t: "Perguntas por dia" },
  { k: "monthly_tokens", t: "Tokens por mês" },
];

type FormLimite = { scope: Limite["scope"]; scope_id: string } & Record<(typeof CAMPOS_LIMITE)[number]["k"], string>;

function formVazio(): FormLimite {
  return { scope: "global", scope_id: "", monthly_budget_usd: "", daily_budget_usd: "", monthly_requests: "", daily_requests: "", monthly_tokens: "" };
}

function valorLimite(v: number | null | undefined): string {
  if (v === null || v === undefined) return "—";
  return num(v);
}

function Limites() {
  const qc = useQueryClient();
  const chave = ["ia-admin", "limites"];
  const q = useQuery({ queryKey: chave, queryFn: () => ia<{ limites: Limite[] }>("/api/admin/limites") });
  const [f, setF] = useState<FormLimite>(formVazio);
  const [ok, setOk] = useState<string | null>(null);

  const salvar = useMutation({
    mutationFn: (corpo: Record<string, unknown>) => ia("/api/admin/limites", { method: "PUT", corpo }),
    onSuccess: (_r, corpo) => {
      const vazio = CAMPOS_LIMITE.every((c) => corpo[c.k] === null);
      setOk(vazio ? "Limite removido." : "Limite salvo.");
      setF(formVazio());
      void qc.invalidateQueries({ queryKey: chave });
    },
  });

  function corpoDe(x: FormLimite, limpar = false): Record<string, unknown> {
    const c: Record<string, unknown> = { scope: x.scope, scope_id: x.scope === "global" ? "" : x.scope_id.trim() };
    for (const campo of CAMPOS_LIMITE) {
      const v = x[campo.k].trim().replace(",", ".");
      c[campo.k] = limpar || v === "" ? null : campo.decimal ? Number(v) : Math.trunc(Number(v));
    }
    return c;
  }

  return (
    <Secao titulo="Limites de uso" icone="speed">
      <div className="px-5 pb-5 flex flex-col gap-4">
        {q.isPending && <Carregando />}
        {q.isError && <AvisoErro erro={q.error} />}
        {q.data && !q.data.limites.length && <Vazio texto="Nenhum limite cadastrado." />}
        {q.data && q.data.limites.length > 0 && (
          <Tabela rotulo="Limites cadastrados">
            <thead>
              <tr>
                <th className="text-left">Escopo</th>
                {CAMPOS_LIMITE.map((c) => (
                  <th key={c.k} className="text-right">{c.t}</th>
                ))}
                <th><span className="sr-only">Ações</span></th>
              </tr>
            </thead>
            <tbody>
              {q.data.limites.map((l) => (
                <tr key={`${l.scope}:${l.scope_id}`}>
                  <td className="whitespace-nowrap">
                    {ESCOPO[l.scope] ?? l.scope}
                    {l.scope_id ? ` ${l.scope === "usuario" ? "#" : ""}${l.scope_id}` : ""}
                  </td>
                  {CAMPOS_LIMITE.map((c) => (
                    <td key={c.k} className="text-right tabular-nums">{valorLimite(l[c.k])}</td>
                  ))}
                  <td className="whitespace-nowrap">
                    <button
                      type="button"
                      className="botao-icone"
                      aria-label="Editar limite"
                      onClick={() => {
                        setOk(null);
                        setF({
                          scope: l.scope,
                          scope_id: l.scope_id,
                          ...(Object.fromEntries(CAMPOS_LIMITE.map((c) => [c.k, l[c.k] === null || l[c.k] === undefined ? "" : String(l[c.k])])) as Record<(typeof CAMPOS_LIMITE)[number]["k"], string>),
                        });
                      }}
                    >
                      <span className="material-symbols-outlined" aria-hidden>edit</span>
                    </button>
                    <button
                      type="button"
                      className="botao-icone"
                      aria-label="Remover limite"
                      onClick={() => {
                        if (confirmar("Remover este limite?")) salvar.mutate(corpoDe({ ...formVazio(), scope: l.scope, scope_id: l.scope_id }, true));
                      }}
                    >
                      <span className="material-symbols-outlined" aria-hidden>delete</span>
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}

        <form
          className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4 items-end"
          aria-label="Definir limite"
          onSubmit={(e) => {
            e.preventDefault();
            setOk(null);
            salvar.mutate(corpoDe(f));
          }}
        >
          <Campo rotulo="Escopo">
            <select className={ENTRADA} value={f.scope} onChange={(e) => setF({ ...f, scope: e.target.value as Limite["scope"] })}>
              <option value="global">Global</option>
              <option value="usuario">Usuário</option>
              <option value="equipe">Equipe</option>
            </select>
          </Campo>
          {f.scope !== "global" && (
            <Campo rotulo={f.scope === "usuario" ? "Id do usuário" : "Nome da equipe"}>
              <input className={ENTRADA} value={f.scope_id} inputMode={f.scope === "usuario" ? "numeric" : undefined} onChange={(e) => setF({ ...f, scope_id: e.target.value })} />
            </Campo>
          )}
          {CAMPOS_LIMITE.map((c) => (
            <Campo key={c.k} rotulo={c.t}>
              <input className={ENTRADA} type="number" min={0} step={c.decimal ? "0.01" : 1} value={f[c.k]} onChange={(e) => setF({ ...f, [c.k]: e.target.value })} />
            </Campo>
          ))}
          <div className="flex gap-2">
            <button type="submit" className="controle controle-primario" disabled={salvar.isPending}>
              {salvar.isPending ? "Salvando…" : "Salvar limite"}
            </button>
          </div>
        </form>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Campo vazio = sem limite. Todos vazios removem o limite do escopo.
        </p>
        <AvisoOk texto={ok} />
        {salvar.isError && <AvisoErro erro={salvar.error} />}
      </div>
    </Secao>
  );
}

// ── tarifas ──────────────────────────────────────────────────────────────
function Tarifas() {
  const qc = useQueryClient();
  const chave = ["ia-admin", "tarifas"];
  const q = useQuery({ queryKey: chave, queryFn: () => ia<{ tarifas: Tarifa[]; aviso: string }>("/api/admin/tarifas") });
  const vazio = { model: "", input_per_1m: "", cached_input_per_1m: "", output_per_1m: "", effective_from: "", source: "" };
  const [f, setF] = useState(vazio);
  const [ok, setOk] = useState<string | null>(null);

  const criar = useMutation({
    mutationFn: () =>
      ia("/api/admin/tarifas", {
        method: "POST",
        corpo: {
          model: f.model.trim(),
          input_per_1m: Number(f.input_per_1m.replace(",", ".")),
          cached_input_per_1m: Number((f.cached_input_per_1m || "0").replace(",", ".")),
          output_per_1m: Number(f.output_per_1m.replace(",", ".")),
          effective_from: f.effective_from,
          source: f.source.trim(),
        },
      }),
    onSuccess: () => {
      setOk("Tarifa salva.");
      setF(vazio);
      void qc.invalidateQueries({ queryKey: chave });
    },
  });
  const apagar = useMutation({
    mutationFn: (id: number) => ia(`/api/admin/tarifas/${id}`, { method: "DELETE" }),
    onSuccess: () => {
      setOk("Tarifa apagada.");
      void qc.invalidateQueries({ queryKey: chave });
    },
  });

  return (
    <Secao titulo="Tarifas dos modelos" icone="sell">
      <div className="px-5 pb-5 flex flex-col gap-4">
        {q.data?.aviso && (
          <p className="text-sm" style={{ color: "var(--aviso)" }}>
            {q.data.aviso}
          </p>
        )}
        {q.isPending && <Carregando />}
        {q.isError && <AvisoErro erro={q.error} />}
        {q.data && !q.data.tarifas.length && <Vazio texto="Nenhuma tarifa cadastrada: o custo fica zerado." />}
        {q.data && q.data.tarifas.length > 0 && (
          <Tabela rotulo="Tarifas cadastradas">
            <thead>
              <tr>
                <th className="text-left">Modelo</th>
                <th className="text-right">Entrada / 1M</th>
                <th className="text-right">Cache / 1M</th>
                <th className="text-right">Saída / 1M</th>
                <th className="text-left">Vigência</th>
                <th className="text-left">Fonte</th>
                <th><span className="sr-only">Ações</span></th>
              </tr>
            </thead>
            <tbody>
              {q.data.tarifas.map((t) => (
                <tr key={t.id}>
                  <td className="break-all">{t.model}</td>
                  <td className="text-right tabular-nums">{usd(t.input_per_1m)}</td>
                  <td className="text-right tabular-nums">{usd(t.cached_input_per_1m)}</td>
                  <td className="text-right tabular-nums">{usd(t.output_per_1m)}</td>
                  <td className="whitespace-nowrap">{data(t.effective_from)}</td>
                  <td className="break-all text-xs">{t.source}</td>
                  <td>
                    <button
                      type="button"
                      className="botao-icone"
                      aria-label={`Apagar tarifa de ${t.model}`}
                      disabled={apagar.isPending}
                      onClick={() => {
                        if (confirmar(`Apagar a tarifa de ${t.model} (${data(t.effective_from)})?`)) apagar.mutate(t.id);
                      }}
                    >
                      <span className="material-symbols-outlined" aria-hidden>delete</span>
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </Tabela>
        )}
        <form
          className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3 items-end"
          aria-label="Nova tarifa"
          onSubmit={(e) => {
            e.preventDefault();
            setOk(null);
            criar.mutate();
          }}
        >
          <Campo rotulo="Modelo">
            <input className={ENTRADA} required maxLength={100} value={f.model} onChange={(e) => setF({ ...f, model: e.target.value })} />
          </Campo>
          <Campo rotulo="Entrada (US$ por 1M tokens)">
            <input className={ENTRADA} required type="number" min={0} step="any" value={f.input_per_1m} onChange={(e) => setF({ ...f, input_per_1m: e.target.value })} />
          </Campo>
          <Campo rotulo="Entrada em cache (US$ por 1M)">
            <input className={ENTRADA} type="number" min={0} step="any" value={f.cached_input_per_1m} onChange={(e) => setF({ ...f, cached_input_per_1m: e.target.value })} />
          </Campo>
          <Campo rotulo="Saída (US$ por 1M tokens)">
            <input className={ENTRADA} required type="number" min={0} step="any" value={f.output_per_1m} onChange={(e) => setF({ ...f, output_per_1m: e.target.value })} />
          </Campo>
          <Campo rotulo="Vigente desde">
            <input className={ENTRADA} required type="date" value={f.effective_from} onChange={(e) => setF({ ...f, effective_from: e.target.value })} />
          </Campo>
          <Campo rotulo="Fonte oficial" ajuda="Ex.: página de preços da OpenAI (URL).">
            <input className={ENTRADA} required minLength={3} maxLength={300} value={f.source} onChange={(e) => setF({ ...f, source: e.target.value })} />
          </Campo>
          <div>
            <button type="submit" className="controle controle-primario" disabled={criar.isPending}>
              {criar.isPending ? "Salvando…" : "Cadastrar tarifa"}
            </button>
          </div>
        </form>
        <AvisoOk texto={ok} />
        {criar.isError && <AvisoErro erro={criar.error} />}
        {apagar.isError && <AvisoErro erro={apagar.error} />}
      </div>
    </Secao>
  );
}
