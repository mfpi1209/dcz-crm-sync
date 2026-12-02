import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../api";
import type { Aviso } from "../../fixadas";

/**
 * Abas Ciclos e Turmas (as duas têm a mesma forma na antiga: static/js/config.js, `loadCiclos`
 * / `loadTurmas`). Mesmas rotas: GET /api/ciclos|turmas, POST (novo), PUT /<id>, DELETE /<id>
 * e POST /seed. A única diferença é o campo `ano`, que só as turmas têm.
 */

export interface Periodo {
  id: number;
  nivel: string;
  nome: string;
  dt_inicio: string;
  dt_fim: string;
  ano?: number;
}

export type TipoPeriodo = "ciclo" | "turma";

const CONFIG = {
  ciclo: {
    url: "/api/ciclos",
    titulo: "Ciclo",
    vazio: "Nenhum ciclo encontrado",
    adicionar: "Adicionar ciclo manual",
    gerar: "Gerar ciclos padrão",
    exemplo: "Ex: 2026.1",
    confirmar: "Excluir este ciclo?",
    larguraNome: "w-40",
  },
  turma: {
    url: "/api/turmas",
    titulo: "Turma",
    vazio: "Nenhuma turma encontrada",
    adicionar: "Adicionar turma manual",
    gerar: "Gerar turmas padrão",
    exemplo: "Ex: Fevereiro 2026",
    confirmar: "Excluir esta turma?",
    larguraNome: "w-48",
  },
} as const;

const GRAD = "Graduação";
const POS = "Pós-Graduação";

const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

/** Linha editável: os campos começam com o valor do servidor; Salvar manda o que está digitado. */
function Linha({
  tipo,
  p,
  ocupado,
  onSalvar,
  onExcluir,
}: {
  tipo: TipoPeriodo;
  p: Periodo;
  ocupado: boolean;
  onSalvar: (id: number, v: { nome: string; dt_inicio: string; dt_fim: string }) => void;
  onExcluir: (id: number) => void;
}) {
  const [nome, setNome] = useState(p.nome);
  const [inicio, setInicio] = useState(p.dt_inicio);
  const [fim, setFim] = useState(p.dt_fim);
  return (
    <tr>
      <td>
        <input className="controle w-full" aria-label={`Nome do ${CONFIG[tipo].titulo.toLowerCase()}`} value={nome} onChange={(e) => setNome(e.target.value)} />
      </td>
      <td>
        <input type="date" className="controle" aria-label="Início" value={inicio} onChange={(e) => setInicio(e.target.value)} />
      </td>
      <td>
        <input type="date" className="controle" aria-label="Fim" value={fim} onChange={(e) => setFim(e.target.value)} />
      </td>
      {tipo === "turma" && <td style={{ color: "var(--text-muted)" }}>{p.ano}</td>}
      <td>
        <div className="flex items-center gap-1">
          <button
            type="button"
            className="botao-icone"
            title="Salvar"
            aria-label={`Salvar ${p.nome}`}
            disabled={ocupado}
            onClick={() => onSalvar(p.id, { nome: nome.trim(), dt_inicio: inicio, dt_fim: fim })}
          >
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--positivo)" }}>check</span>
          </button>
          <button
            type="button"
            className="botao-icone"
            title="Excluir"
            aria-label={`Excluir ${p.nome}`}
            disabled={ocupado}
            onClick={() => onExcluir(p.id)}
          >
            <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--negativo)" }}>delete</span>
          </button>
        </div>
      </td>
    </tr>
  );
}

export function Periodos({
  tipo,
  dados,
  carregando,
  erroCarga,
  recarregar,
  avisar,
}: {
  tipo: TipoPeriodo;
  dados: Periodo[] | undefined;
  carregando: boolean;
  erroCarga: unknown;
  recarregar: () => void;
  avisar: (a: Aviso) => void;
}) {
  const c = CONFIG[tipo];
  const [aba, setAba] = useState<"grad" | "pos">("grad");
  const [anoSeed, setAnoSeed] = useState("2026");
  const [novoNivel, setNovoNivel] = useState(GRAD);
  const [novoNome, setNovoNome] = useState("");
  const [novoInicio, setNovoInicio] = useState("");
  const [novoFim, setNovoFim] = useState("");
  const [novoAno, setNovoAno] = useState("2026");
  const [erro, setErro] = useState<string | null>(null);

  const nivel = aba === "grad" ? GRAD : POS;
  const lista = (dados ?? [])
    .filter((p) => p.nivel === nivel)
    .sort((a, b) => (a.dt_inicio ?? "").localeCompare(b.dt_inicio ?? ""));

  const acao = useMutation({
    mutationFn: ({ executar }: { executar: () => Promise<void>; prefixo: string }) => executar(),
    onSuccess: () => setErro(null),
    onError: (e, v) => setErro(`${v.prefixo}${textoErro(e)}`),
  });
  const ocupado = acao.isPending;

  function salvar(id: number, v: { nome: string; dt_inicio: string; dt_fim: string }) {
    const corpo: Record<string, unknown> = { nivel, nome: v.nome, dt_inicio: v.dt_inicio, dt_fim: v.dt_fim };
    if (tipo === "turma") corpo.ano = parseInt(v.dt_inicio.substring(0, 4), 10) || 2026;
    acao.mutate({
      prefixo: "Erro ao salvar: ",
      executar: async () => {
        await api(`${c.url}/${id}`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(corpo) });
        recarregar();
      },
    });
  }

  function excluir(id: number) {
    if (!window.confirm(c.confirmar)) return;
    acao.mutate({
      prefixo: "Erro ao excluir: ",
      executar: async () => {
        await api(`${c.url}/${id}`, { method: "DELETE" });
        recarregar();
      },
    });
  }

  function gerarPadrao() {
    const ano = parseInt(anoSeed, 10) || 2026;
    acao.mutate({
      prefixo: "Erro: ",
      executar: async () => {
        const d = await api<{ created: number; ano: number }>(`${c.url}/seed`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ ano }),
        });
        avisar({
          tipo: "sucesso",
          texto: tipo === "ciclo" ? `Ciclos gerados: ${d.created} novos para ${d.ano}` : `Turmas geradas: ${d.created} novas para ${d.ano}`,
        });
        recarregar();
      },
    });
  }

  function criar() {
    const nome = novoNome.trim();
    if (!nome || !novoInicio || !novoFim) {
      setErro("Preencha todos os campos");
      return;
    }
    const corpo: Record<string, unknown> = { nivel: novoNivel, nome, dt_inicio: novoInicio, dt_fim: novoFim };
    if (tipo === "turma") corpo.ano = parseInt(novoAno, 10) || 2026;
    setErro(null);
    acao.mutate({
      prefixo: "Erro: ",
      executar: async () => {
        await api(c.url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(corpo) });
        setNovoNome("");
        setNovoInicio("");
        setNovoFim("");
        recarregar();
      },
    });
  }

  return (
    <div className="flex flex-col gap-6">
      <section className="cartao p-5" aria-label={tipo === "ciclo" ? "Ciclos" : "Turmas"}>
        <div className="flex flex-wrap items-end gap-4 mb-5">
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Ano</span>
            <input type="number" aria-label="Ano dos padrões" className="controle w-28" min={2024} max={2030} value={anoSeed} onChange={(e) => setAnoSeed(e.target.value)} />
          </label>
          <button type="button" className="controle controle-primario" disabled={ocupado} onClick={gerarPadrao}>
            {c.gerar.charAt(0).toUpperCase() + c.gerar.slice(1)}
          </button>
          <button type="button" className="controle" disabled={ocupado} onClick={recarregar}>
            Atualizar
          </button>
        </div>
        <div className="segmentado mb-5" role="group" aria-label="Nível">
          <button type="button" aria-pressed={aba === "grad"} onClick={() => setAba("grad")}>Graduação</button>
          <button type="button" aria-pressed={aba === "pos"} onClick={() => setAba("pos")}>Pós-Graduação</button>
        </div>
        {erro && (
          <p role="alert" className="mb-3 text-sm" style={{ color: "var(--negativo)" }}>
            {erro}
          </p>
        )}
        {!!erroCarga && (
          <p role="alert" className="mb-3 text-sm" style={{ color: "var(--negativo)" }}>
            Não foi possível carregar: {textoErro(erroCarga)}
          </p>
        )}
        <div className="overflow-x-auto">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th className="text-left">{c.titulo}</th>
                <th className="text-left">Início</th>
                <th className="text-left">Fim</th>
                {tipo === "turma" && <th className="text-left">Ano</th>}
                <th className="text-left">Ações</th>
              </tr>
            </thead>
            <tbody>
              {carregando && (
                <tr><td colSpan={tipo === "turma" ? 5 : 4} style={{ color: "var(--text-muted)" }}>Carregando...</td></tr>
              )}
              {!carregando && !erroCarga && lista.length === 0 && (
                <tr><td colSpan={tipo === "turma" ? 5 : 4} style={{ color: "var(--text-muted)" }}>{c.vazio}</td></tr>
              )}
              {lista.map((p) => (
                <Linha
                  key={`${p.id}|${p.nome}|${p.dt_inicio}|${p.dt_fim}`}
                  tipo={tipo}
                  p={p}
                  ocupado={ocupado}
                  onSalvar={salvar}
                  onExcluir={excluir}
                />
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="cartao p-5" aria-label={c.adicionar}>
        <h2 className="text-sm mb-4">{c.adicionar}</h2>
        <div className="flex flex-wrap items-end gap-4">
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Nível</span>
            <select className="controle" value={novoNivel} onChange={(e) => setNovoNivel(e.target.value)}>
              <option value={GRAD}>Graduação</option>
              <option value={POS}>Pós-Graduação</option>
            </select>
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Nome</span>
            <input className={`controle ${c.larguraNome}`} placeholder={c.exemplo} value={novoNome} onChange={(e) => setNovoNome(e.target.value)} />
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Início</span>
            <input type="date" className="controle" value={novoInicio} onChange={(e) => setNovoInicio(e.target.value)} />
          </label>
          <label className="text-xs" style={{ color: "var(--text-muted)" }}>
            <span className="block mb-1.5 font-medium">Fim</span>
            <input type="date" className="controle" value={novoFim} onChange={(e) => setNovoFim(e.target.value)} />
          </label>
          {tipo === "turma" && (
            <label className="text-xs" style={{ color: "var(--text-muted)" }}>
              <span className="block mb-1.5 font-medium">Ano</span>
              <input type="number" aria-label="Ano da nova turma" className="controle w-24" min={2024} max={2030} value={novoAno} onChange={(e) => setNovoAno(e.target.value)} />
            </label>
          )}
          <button type="button" className="controle controle-primario" disabled={ocupado} onClick={criar}>
            Salvar
          </button>
        </div>
      </section>
    </div>
  );
}
