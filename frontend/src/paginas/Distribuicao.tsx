import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";

/**
 * Distribuição (página `distribuicao`). Mesmas chamadas da tela antiga (templates/partials/_distribuicao.html
 * + static/js/distribuicao.js):
 * - `GET /api/distribuicao` (Flask, que repassa o n8n): filas e lista de responsáveis;
 * - webhook n8n `marco_email` com `{action:"get_dist_email"}` (quem recebe distribuição por e-mail; se falhar, vale "ninguém");
 * - salvar: `POST /api/distribuicao` (corpo = lista de linhas) e, junto, o webhook com `{action:"set_dist_email", params:{items}}`.
 * Sem polling. Como a antiga, o salvamento envia só as linhas visíveis no filtro de tipo.
 */
export const ME_API_URL = "https://banco-dev-n8n-eduit.6tqx2r.easypanel.host/webhook/api/marco_email";

interface Linha {
  id: string | number;
  responsavel?: string;
  status?: string;
  almoco?: string;
  final_expediente?: string;
  pausa?: string | number;
  volume?: string | number;
  fila?: string | number;
  ultima_execucao?: string;
  tipo_atendimento?: string;
}
interface Resposta {
  fila_atendimento?: number;
  fila_acolhimento?: number;
  distribuicao?: Linha[];
}
interface ConfigEmail {
  dist_id: string | number;
  distribuir_email?: boolean;
}
/** Valores digitados e ainda não salvos, por id da linha. */
interface Edicao {
  status?: string;
  almoco?: string;
  final_expediente?: string;
  pausa?: string;
  volume?: string;
  tipo_atendimento?: string;
  distribuir_email?: boolean;
}
type Coluna = "fila" | "ultima_execucao" | "tipo_atendimento";

async function meApi<T>(action: string, params: Record<string, unknown> = {}, sinal?: AbortSignal): Promise<T> {
  const r = await fetch(ME_API_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, params }),
    signal: sinal,
  });
  const d = (await r.json()) as { success?: boolean; error?: string; data?: T };
  if (!d.success) throw new Error(d.error || "Erro");
  return d.data as T;
}

const mensagemDe = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");
const num = (v: unknown) => parseInt(String(v ?? ""), 10) || 0;
const fmt = (n: number) => n.toLocaleString("pt-BR");
const COR_AVATAR = ["#6366f1", "#10b981", "#f59e0b", "#f43f5e", "#06b6d4"];

function iniciais(nome?: string) {
  if (!nome) return "??";
  return nome
    .split(" ")
    .map((n) => n[0] ?? "")
    .join("")
    .slice(0, 2)
    .toUpperCase();
}

function Kpi({ rotulo, valor, sub, cor }: { rotulo: string; valor: string; sub: string; cor: string }) {
  return (
    <div className="cartao p-5" style={{ borderLeft: `4px solid ${cor}` }}>
      <p className="rotulo">{rotulo}</p>
      <p className="text-3xl font-bold tabular-nums mt-2">{valor}</p>
      <p className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>{sub}</p>
    </div>
  );
}

export function Distribuicao() {
  const cliente = useQueryClient();
  const [filtro, setFiltro] = useState("Todos");
  const [col, setCol] = useState<Coluna>("fila");
  const [dir, setDir] = useState<"asc" | "desc">("asc");
  const [edicoes, setEdicoes] = useState<Record<string, Edicao>>({});
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erroSalvar, setErroSalvar] = useState<string | null>(null);

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const principal = useQuery({ queryKey: ["distribuicao"], queryFn: () => api<Resposta>("/api/distribuicao") });
  const emails = useQuery({
    queryKey: ["distribuicao-email"],
    // Falhou: segue como a antiga, sem ninguém marcado.
    queryFn: ({ signal }) => meApi<ConfigEmail[]>("get_dist_email", {}, signal).catch(() => [] as ConfigEmail[]),
  });

  const mapaEmail = useMemo(() => {
    const m: Record<string, boolean> = {};
    for (const c of emails.data ?? []) m[String(c.dist_id)] = !!c.distribuir_email;
    return m;
  }, [emails.data]);

  const dados = principal.data?.distribuicao ?? [];
  const carregando = principal.isFetching || emails.isFetching;

  function valor<K extends keyof Edicao>(l: Linha, campo: K): NonNullable<Edicao[K]> | undefined {
    const e = edicoes[String(l.id)]?.[campo];
    if (e !== undefined) return e as NonNullable<Edicao[K]>;
    return undefined;
  }
  const statusDe = (l: Linha) => valor(l, "status") ?? l.status;
  const tipoDe = (l: Linha) => valor(l, "tipo_atendimento") ?? l.tipo_atendimento;
  const emailDe = (l: Linha) => valor(l, "distribuir_email") ?? !!mapaEmail[String(l.id)];

  // Cartões: contam a lista toda, sem o filtro de tipo (como a antiga) e com os valores já salvos.
  const ativos = dados.filter((d) => d.status === "Ativo");
  const emAtend = dados.reduce((a, d) => a + num(d.fila), 0);

  const linhas = useMemo(() => {
    const itens = filtro === "Todos" ? [...dados] : dados.filter((d) => d.tipo_atendimento === filtro);
    itens.sort((a, b) => {
      if (col === "fila") return dir === "asc" ? num(a.fila) - num(b.fila) : num(b.fila) - num(a.fila);
      const c = String(a[col] ?? "").localeCompare(String(b[col] ?? ""), "pt-BR");
      return dir === "asc" ? c : -c;
    });
    return itens;
  }, [dados, filtro, col, dir]);

  function ordenar(c: Coluna) {
    if (c === col) setDir(dir === "asc" ? "desc" : "asc");
    else {
      setCol(c);
      setDir("asc");
    }
  }
  function editar(l: Linha, e: Edicao) {
    setEdicoes((atual) => ({ ...atual, [String(l.id)]: { ...atual[String(l.id)], ...e } }));
  }

  async function atualizar() {
    setEdicoes({});
    setErroSalvar(null);
    await Promise.all([
      cliente.invalidateQueries({ queryKey: ["distribuicao"] }),
      cliente.invalidateQueries({ queryKey: ["distribuicao-email"] }),
    ]);
  }

  const salvar = useMutation({
    mutationFn: async () => {
      const dadosEnvio = linhas.map((l) => ({
        id: l.id,
        status: statusDe(l) ?? "Ativo",
        almoco: valor(l, "almoco") ?? l.almoco ?? "",
        final_expediente: valor(l, "final_expediente") ?? l.final_expediente ?? "",
        pausa: valor(l, "pausa") ?? String(l.pausa ?? ""),
        volume: valor(l, "volume") ?? String(l.volume ?? ""),
        tipo_atendimento: tipoDe(l) ?? "Atendimento",
      }));
      const itensEmail = linhas.map((l) => ({
        dist_id: l.id,
        responsavel: (l.responsavel ?? "").trim(),
        distribuir_email: emailDe(l),
      }));
      const [res] = await Promise.all([
        api<{ ok?: boolean; error?: string }>("/api/distribuicao", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(dadosEnvio),
        }),
        meApi("set_dist_email", { items: itensEmail }),
      ]);
      if (!res.ok) throw new Error(res.error || "desconhecido");
    },
    onSuccess: async () => {
      setErroSalvar(null);
      setAviso({ tipo: "sucesso", texto: "Alterações salvas com sucesso!" });
      await atualizar();
    },
    onError: (e) => setErroSalvar(`Erro ao salvar: ${mensagemDe(e)}`),
  });

  const seta = (c: Coluna) => (col === c ? (dir === "asc" ? " ▲" : " ▼") : "");
  const cabecalho = (c: Coluna, texto: string) => (
    <th scope="col" className="px-3 py-3 text-center">
      <button type="button" className="font-semibold uppercase text-xs" onClick={() => ordenar(c)} aria-label={`Ordenar por ${texto}`}>
        {texto}
        {seta(c)}
      </button>
    </th>
  );

  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>Gestão de responsáveis e filas de atendimento.</p>
      <div className="grid grid-cols-2 lg:grid-cols-5 gap-4">
        <div className="cartao p-5" style={{ borderLeft: "4px solid var(--grafico-2)" }}>
          <p className="rotulo">Fila Principal</p>
          <div className="flex justify-between items-center mt-2 text-sm">
            <span>Captura</span>
            <span className="text-xl font-bold tabular-nums" data-testid="fila-captura">{principal.data ? fmt(principal.data.fila_atendimento ?? 0) : "—"}</span>
          </div>
          <div className="flex justify-between items-center mt-1 text-sm">
            <span>Acolhimento</span>
            <span className="text-xl font-bold tabular-nums" data-testid="fila-acolhimento">{principal.data ? fmt(principal.data.fila_acolhimento ?? 0) : "—"}</span>
          </div>
        </div>
        <Kpi rotulo="Em Atendimento" valor={principal.data ? fmt(emAtend) : "—"} sub="Consultores ativos" cor="var(--grafico-9)" />
        <Kpi rotulo="Ativos Atend." valor={principal.data ? String(ativos.filter((d) => d.tipo_atendimento === "Atendimento").length) : "—"} sub="Disponíveis" cor="var(--grafico-3)" />
        <Kpi rotulo="Ativos Acolh." valor={principal.data ? String(ativos.filter((d) => d.tipo_atendimento === "Acolhimento").length) : "—"} sub="Disponíveis" cor="var(--grafico-4)" />
        <Kpi rotulo="Total Ativos" valor={principal.data ? String(ativos.length) : "—"} sub="Todos os consultores" cor="var(--grafico-6)" />
      </div>

      <div className="cartao p-4 flex flex-wrap items-center justify-between gap-4">
        <div className="flex items-center gap-3">
          <button type="button" className="controle" onClick={atualizar} disabled={carregando || salvar.isPending}>
            {carregando ? "Atualizando..." : "Atualizar"}
          </button>
          <button type="button" className="controle controle-primario" onClick={() => salvar.mutate()} disabled={salvar.isPending || !principal.data}>
            {salvar.isPending ? "Salvando..." : "Salvar Alterações"}
          </button>
        </div>
        <div className="flex items-center gap-3">
          <label className="flex items-center gap-2 text-sm">
            <span className="rotulo">Tipo</span>
            <select className="controle" aria-label="Filtrar por tipo" value={filtro} onChange={(e) => setFiltro(e.target.value)}>
              <option value="Todos">Todos</option>
              <option value="Atendimento">Atendimento</option>
              <option value="Acolhimento">Acolhimento</option>
            </select>
          </label>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>Clique nos cabeçalhos para ordenar</span>
        </div>
      </div>

      {(erroSalvar || principal.error) && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erroSalvar ?? `Erro ao carregar: ${mensagemDe(principal.error)}`}
        </p>
      )}

      <div className="cartao overflow-hidden">
        <div className="px-4 py-3 flex items-center justify-between" style={{ borderBottom: "1px solid var(--border)" }}>
          <h3 className="text-sm font-semibold">Lista de Responsáveis</h3>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>
            {linhas.length} registro{linhas.length !== 1 ? "s" : ""}
          </span>
        </div>
        <div className="overflow-x-auto">
          <table className="tabela-cartao w-full">
            <thead>
              <tr>
                <th scope="col" className="px-4 py-3 text-left">Responsável</th>
                <th scope="col" className="px-3 py-3 text-center">Status</th>
                <th scope="col" className="px-3 py-3 text-center">Almoço</th>
                <th scope="col" className="px-3 py-3 text-center">Fim Exp.</th>
                <th scope="col" className="px-3 py-3 text-center">Pausa</th>
                <th scope="col" className="px-3 py-3 text-center">Volume</th>
                {cabecalho("fila", "Fila")}
                {cabecalho("ultima_execucao", "Últ. Execução")}
                {cabecalho("tipo_atendimento", "Tipo")}
                <th scope="col" className="px-3 py-3 text-center">E-mail</th>
              </tr>
            </thead>
            <tbody>
              {principal.isPending && (
                <tr><td colSpan={10} className="py-10 text-center" style={{ color: "var(--text-secondary)" }}>Carregando dados...</td></tr>
              )}
              {linhas.map((l, i) => {
                const f = num(l.fila);
                const nome = l.responsavel ?? "";
                const ativo = statusDe(l) === "Ativo";
                const corFila = f > 5 ? "var(--negativo)" : f > 0 ? "var(--aviso)" : "var(--positivo)";
                return (
                  <tr key={String(l.id)} data-id={String(l.id)}>
                    <td className="px-4 py-3">
                      <div className="flex items-center gap-3">
                        <span aria-hidden="true" className="inline-flex w-9 h-9 rounded-xl items-center justify-center text-xs font-bold" style={{ background: COR_AVATAR[i % COR_AVATAR.length], color: "var(--texto-sobre-cor)" }}>
                          {iniciais(nome)}
                        </span>
                        <span className="text-sm font-medium">{nome}</span>
                      </div>
                    </td>
                    <td className="px-3 py-3 text-center">
                      <select
                        className="controle"
                        aria-label={`Status de ${nome}`}
                        style={{ color: ativo ? "var(--positivo)" : "var(--negativo)", fontWeight: 600 }}
                        value={statusDe(l) ?? ""}
                        onChange={(e) => editar(l, { status: e.target.value })}
                      >
                        <option value="Ativo">● Ativo</option>
                        <option value="Inativo">● Inativo</option>
                      </select>
                    </td>
                    <td className="px-2 py-2 text-center">
                      <input type="time" className="controle w-[100px]" aria-label={`Almoço de ${nome}`} value={valor(l, "almoco") ?? l.almoco ?? ""} onChange={(e) => editar(l, { almoco: e.target.value })} />
                    </td>
                    <td className="px-2 py-2 text-center">
                      <input type="time" className="controle w-[100px]" aria-label={`Fim do expediente de ${nome}`} value={valor(l, "final_expediente") ?? l.final_expediente ?? ""} onChange={(e) => editar(l, { final_expediente: e.target.value })} />
                    </td>
                    <td className="px-2 py-2 text-center">
                      <input type="number" placeholder="0" className="controle w-16" aria-label={`Pausa de ${nome}`} value={valor(l, "pausa") ?? String(l.pausa ?? "")} onChange={(e) => editar(l, { pausa: e.target.value })} />
                    </td>
                    <td className="px-2 py-2 text-center">
                      <input type="number" placeholder="0" className="controle w-16" aria-label={`Volume de ${nome}`} value={valor(l, "volume") ?? String(l.volume ?? "")} onChange={(e) => editar(l, { volume: e.target.value })} />
                    </td>
                    <td className="px-3 py-3 text-center">
                      <span className="inline-block min-w-[2rem] px-2 py-0.5 rounded-md text-xs font-semibold tabular-nums" style={{ color: corFila, border: `1px solid ${corFila}` }}>
                        {l.fila || "0"}
                      </span>
                    </td>
                    <td className="px-3 py-3 text-center whitespace-nowrap text-xs tabular-nums" style={{ color: "var(--text-secondary)" }}>{l.ultima_execucao || "—"}</td>
                    <td className="px-3 py-3 text-center">
                      <select className="controle" aria-label={`Tipo de ${nome}`} value={tipoDe(l) ?? ""} onChange={(e) => editar(l, { tipo_atendimento: e.target.value })}>
                        <option value="Atendimento">Atendimento</option>
                        <option value="Acolhimento">Acolhimento</option>
                      </select>
                    </td>
                    <td className="px-3 py-3 text-center">
                      <input type="checkbox" aria-label={`Distribuir por e-mail para ${nome}`} checked={emailDe(l)} onChange={(e) => editar(l, { distribuir_email: e.target.checked })} />
                    </td>
                  </tr>
                );
              })}
              {principal.data && linhas.length === 0 && (
                <tr><td colSpan={10} className="py-10 text-center" style={{ color: "var(--text-secondary)" }}>Nenhum responsável encontrado.</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
