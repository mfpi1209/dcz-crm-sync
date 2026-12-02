import { useEffect, useRef, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { Adicionar } from "./dist-comercial/Adicionar";
import {
  type Pessoa,
  type Snapshots,
  type Turno,
  URL_CARREGAR,
  URL_EXCLUIR,
  URL_MAPA,
  URL_SALVAR,
  URL_SNAPSHOT,
  calcularModo,
  chaveTurno,
  clonar,
  detectarAlteracoes,
  ehNoite,
  enviarJson,
  mapaCompleto,
  payloadSnapshot,
  textoConfirmaModo,
  textoDoErro,
} from "./dist-comercial/base";
import { Regras } from "./dist-comercial/Regras";

/**
 * Distribuição Comercial (página `dist_comercial`). Mesmo fluxo da antiga
 * (templates/partials/_dist_comercial.html + static/js/dist_comercial.js).
 *
 * Ao abrir: `GET /api/dist-comercial/turno-map` e, depois dela, `POST` no webhook `distribuicaocomercial` do n8n
 * (a lista de consultores). Sem atualização periódica. "Atualizar" relê só a lista do n8n.
 *
 * Quem grava, e só por clique:
 * - Salvar: `POST` no webhook `edicao_distrib` do n8n com as alterações (isto muda a distribuição no CRM) e,
 *   se um Turno dia/noite estava pendente, a divisão dia/noite (`PUT turno-map`) e o snapshot (`POST snapshot`);
 * - Adicionar e Excluir consultor: webhooks `criar_consultor` e `excluir_consultor` do n8n;
 * - mover de turno: `PUT turno-map` na hora (a divisão é compartilhada por todos os gestores);
 * - Regras: criar, editar, remover e limpar snapshot (rotas do Flask; não aplicam nada no CRM).
 * Turno dia/noite só muda a tela (fica pendente até Salvar). Nenhuma gravação usa `signal`.
 */

const ROTULO: Record<Turno, string> = { dia: "dia", noite: "noite" };

function Quantidade({ pessoa, aoMudar }: { pessoa: Pessoa; aoMudar: (v: number) => void }) {
  const [texto, setTexto] = useState(String(pessoa.quantidade_leads || 1));
  const noFoco = useRef(texto);
  const confirmar = () => {
    if (texto === noFoco.current) return;
    noFoco.current = texto;
    aoMudar(parseInt(texto, 10) || 1);
  };
  return (
    <input
      type="number"
      className="controle w-20 text-center"
      aria-label={`Quantidade de leads de ${pessoa.nome || pessoa.id}`}
      min={1}
      max={5}
      value={texto}
      onChange={(e) => setTexto(e.target.value)}
      onBlur={confirmar}
      onKeyDown={(e) => {
        if (e.key === "Enter") confirmar();
      }}
    />
  );
}

function Observacao({ pessoa, aoMudar }: { pessoa: Pessoa; aoMudar: (v: string) => void }) {
  const [texto, setTexto] = useState(pessoa.observacao ?? "");
  const noFoco = useRef(texto);
  const confirmar = () => {
    if (texto === noFoco.current) return;
    noFoco.current = texto;
    aoMudar(texto);
  };
  return (
    <input
      type="text"
      className="controle w-full"
      aria-label={`Observação de ${pessoa.nome || pessoa.id}`}
      placeholder="Digite uma observação..."
      value={texto}
      onChange={(e) => setTexto(e.target.value)}
      onBlur={confirmar}
      onKeyDown={(e) => {
        if (e.key === "Enter") confirmar();
      }}
    />
  );
}

export function DistComercial() {
  const [dados, setDadosEstado] = useState<Pessoa[]>([]);
  const [mapa, setMapaEstado] = useState<Record<string, string>>({});
  const [mapaOk, setMapaOk] = useState(true);
  const [carregando, setCarregando] = useState(true);
  const [erroCarga, setErroCarga] = useState(false);
  // Sobe a cada leitura da lista: refaz os campos de texto das linhas (que guardam o que a pessoa digitou).
  const [versao, setVersao] = useState(0);
  const [filtro, setFiltro] = useState("TODOS");
  const [pendente, setPendenteEstado] = useState<Turno | null>(null);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [info, setInfo] = useState<string | null>(null);
  const [salvando, setSalvando] = useState(false);
  const [excluindo, setExcluindo] = useState<number | null>(null);
  const [adicionar, setAdicionar] = useState(false);
  const [regras, setRegras] = useState(false);

  // Espelhos síncronos do estado: as ações assíncronas leem o que está na tela agora, como a antiga (dcState).
  const dadosRef = useRef<Pessoa[]>([]);
  const inicialRef = useRef<Pessoa[]>([]);
  const mapaRef = useRef<Record<string, string>>({});
  const mapaOkRef = useRef(true);
  const pendenteRef = useRef<Turno | null>(null);
  const salvandoRef = useRef(false);
  const excluindoRef = useRef(false);
  const carregandoRef = useRef(false);
  const fila = useRef<Promise<void>>(Promise.resolve());

  const setDados = (v: Pessoa[]) => {
    dadosRef.current = v;
    setDadosEstado(v);
  };
  const setMapa = (v: Record<string, string>) => {
    mapaRef.current = v;
    setMapaEstado(v);
  };
  const setMapaDisponivel = (v: boolean) => {
    mapaOkRef.current = v;
    setMapaOk(v);
  };
  const setPendente = (v: Turno | null) => {
    pendenteRef.current = v;
    setPendenteEstado(v);
  };
  const sucesso = (texto: string) => setAviso({ tipo: "sucesso", texto });
  const limparMensagens = () => {
    setErro(null);
    setInfo(null);
  };

  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  /** Lê a divisão dia/noite. Falhar aqui bloqueia tudo que a reescreve (ela é enviada inteira ao servidor). */
  async function carregarMapa(): Promise<void> {
    try {
      const d = await api<{ map?: Record<string, string> }>(URL_MAPA);
      setMapa(d && d.map ? { ...d.map } : {});
      setMapaDisponivel(true);
    } catch (e) {
      setMapa({});
      setMapaDisponivel(false);
      setErro(`Não foi possível carregar a divisão dia/noite: ${textoDoErro(e)}. Mover de turno, Turno dia/noite e Excluir ficam bloqueados até Atualizar funcionar.`);
    }
  }

  async function carregarDados(): Promise<void> {
    if (carregandoRef.current) return;
    carregandoRef.current = true;
    setCarregando(true);
    try {
      const r = await fetch(URL_CARREGAR, { method: "POST", headers: { "Content-Type": "application/json" } });
      if (!r.ok) throw new Error("Erro ao carregar dados");
      const lista: unknown = await r.json();
      if (!Array.isArray(lista)) throw new Error("Resposta inesperada");
      setDados(lista as Pessoa[]);
      inicialRef.current = clonar(lista as Pessoa[]);
      setErroCarga(false);
      setVersao((v) => v + 1);
      sucesso(`${lista.length} registros carregados com sucesso!`);
    } catch {
      setErroCarga(true);
    } finally {
      carregandoRef.current = false;
      setCarregando(false);
    }
  }

  useEffect(() => {
    void (async () => {
      await carregarMapa();
      await carregarDados();
    })();
    // Só ao abrir a tela (a antiga recarregava ao entrar nela).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  function atualizar() {
    limparMensagens();
    void (async () => {
      if (!mapaOkRef.current) await carregarMapa();
      await carregarDados();
    })();
  }

  /** Envia a divisão dia/noite completa (dia + noite de quem está na lista). Em fila, para não cruzar duas gravações. */
  function persistirMapa(): Promise<void> {
    const completo = mapaCompleto(dadosRef.current, mapaRef.current);
    setMapa(completo);
    const p = fila.current
      .then(() => enviarJson(URL_MAPA, "PUT", { map: completo }))
      .then(
        () => undefined,
        (e) => setErro(`Falha ao salvar a divisão dia/noite no servidor: ${textoDoErro(e)}`),
      );
    fila.current = p;
    return p;
  }

  function alternarTurno(chave: string) {
    if (!chave || !mapaOkRef.current) return;
    const novo = { ...mapaRef.current };
    if (novo[chave] === "noite") delete novo[chave];
    else novo[chave] = "noite";
    setMapa(novo);
    void persistirMapa();
  }

  function mudarPessoa(id: number, campo: "status" | "quantidade_leads" | "observacao", valor: string | number) {
    setDados(dadosRef.current.map((p) => (p.id === id ? { ...p, [campo]: valor } : p)));
  }

  async function aplicarTurno(alvo: Turno) {
    limparMensagens();
    if (!mapaOkRef.current) return;
    if (dadosRef.current.length === 0) {
      setErro("Nenhum consultor carregado. Clique em ATUALIZAR primeiro.");
      return;
    }
    // Snapshot do turno alvo, se houver (se falhar, segue sem ele, como a antiga).
    let snap: Record<string, string> | null = null;
    try {
      const d = await api<{ snapshots?: Snapshots }>(URL_SNAPSHOT);
      const s = d?.snapshots?.[alvo] || null;
      if (s && s.payload && Object.keys(s.payload).length > 0) snap = s.payload;
    } catch {
      snap = null;
    }
    const previa = calcularModo(dadosRef.current, alvo, mapaRef.current, snap);
    if (previa.mudancas.length === 0) {
      setInfo("Todos os consultores ja estao no modo " + alvo.toUpperCase() + ".");
      return;
    }
    if (!window.confirm(textoConfirmaModo(alvo, !!snap, previa))) return;

    const novos = new Map(previa.mudancas.map((m) => [m.pessoa.id, m.novoStatus]));
    setDados(dadosRef.current.map((p) => (novos.has(p.id) ? { ...p, status: novos.get(p.id) } : p)));
    // O próximo Salvar tira o snapshot deste turno.
    setPendente(alvo);
    sucesso(
      "Modo " + alvo.toUpperCase() + " aplicado: " + previa.ativados + " ativado(s), " + previa.inativados +
        " inativado(s). Clique em SALVAR pra persistir e atualizar o snapshot do turno.",
    );
  }

  async function salvarSnapshot(alvo: Turno) {
    const payload = payloadSnapshot(dadosRef.current, mapaRef.current, alvo);
    // Garante a divisão dia/noite completa no servidor antes do snapshot.
    await persistirMapa();
    try {
      const r = await enviarJson(URL_SNAPSHOT, "POST", { turno: alvo, payload });
      const d = (await r.json()) as { count?: number };
      sucesso(
        "Snapshot do turno " + alvo.toUpperCase() + " atualizado (" + (d.count ?? Object.keys(payload).length) +
          " consultor[es]). Regra automatica vai usar esta configuracao.",
      );
    } catch {
      setErro("As alteracoes foram salvas no CRM, mas o snapshot da regra automatica falhou. Tente aplicar o turno novamente.");
    }
  }

  async function salvar() {
    limparMensagens();
    if (salvandoRef.current) return;
    const alteracoes = detectarAlteracoes(dadosRef.current, inicialRef.current);
    if (alteracoes.length === 0) {
      setInfo("Nenhuma alteração detectada");
      return;
    }
    salvandoRef.current = true;
    setSalvando(true);
    try {
      const r = await fetch(URL_SALVAR, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ alteracoes, timestamp: new Date().toISOString() }),
      });
      if (!r.ok) throw new Error("Erro ao salvar");
      inicialRef.current = clonar(dadosRef.current);
      sucesso(`${alteracoes.length} alteração(ões) salva(s) com sucesso!`);
      const alvo = pendenteRef.current;
      if (alvo) {
        await salvarSnapshot(alvo);
        setPendente(null);
      }
    } catch {
      setErro("Erro ao salvar alterações. Tente novamente.");
    } finally {
      salvandoRef.current = false;
      setSalvando(false);
    }
  }

  /** Tira o consultor excluído dos snapshots (se ele estiver em algum). Não impede a exclusão se falhar. */
  async function tirarDosSnapshots(chave: string) {
    if (!chave) return;
    try {
      const d = await api<{ snapshots?: Partial<Snapshots> }>(URL_SNAPSHOT);
      for (const turno of ["dia", "noite"] as Turno[]) {
        const payload = d?.snapshots?.[turno]?.payload ? { ...d.snapshots[turno]!.payload } : null;
        if (!payload || !(chave in payload)) continue;
        delete payload[chave];
        await enviarJson(URL_SNAPSHOT, "POST", { turno, payload });
      }
    } catch (e) {
      setErro(`O consultor foi excluído, mas não saiu dos snapshots: ${textoDoErro(e)}`);
    }
  }

  async function excluir(id: number) {
    limparMensagens();
    if (excluindoRef.current) return;
    if (!mapaOkRef.current) return;
    const pessoa = dadosRef.current.find((p) => Number(p.id) === Number(id));
    if (!pessoa) {
      setErro("Consultor não encontrado na lista");
      return;
    }
    const nome = pessoa.nome || "ID " + (pessoa.id_lead || id);
    if (
      !window.confirm(
        'Excluir "' + nome + '" da distribuição comercial?\n\n' +
          "Isso remove o consultor do painel (cadastro no n8n). " +
          "Não apaga o usuário no Kommo.",
      )
    )
      return;

    excluindoRef.current = true;
    setExcluindo(id);
    try {
      const r = await fetch(URL_EXCLUIR, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: pessoa.id, id_lead: Number(pessoa.id_lead), nome: pessoa.nome || "", timestamp: new Date().toISOString() }),
      });
      if (!r.ok) {
        const texto = await r.text().catch(() => "");
        if (r.status === 404) {
          throw new Error("Webhook excluir_consultor ainda não existe no n8n. Crie o fluxo espelhando criar_consultor (remover a linha do cadastro).");
        }
        throw new Error(texto || "HTTP " + r.status);
      }
      // Limpa a divisão local e os snapshots antes de reler a lista (não deixa id órfão).
      const chave = chaveTurno(pessoa);
      if (chave && mapaRef.current[chave]) {
        const novo = { ...mapaRef.current };
        delete novo[chave];
        setMapa(novo);
      }
      setDados(dadosRef.current.filter((p) => Number(p.id) !== Number(id)));
      inicialRef.current = inicialRef.current.filter((p) => Number(p.id) !== Number(id));
      await persistirMapa();
      await tirarDosSnapshots(chave);
      sucesso(nome + " excluído com sucesso!");
      excluindoRef.current = false;
      setExcluindo(null);
      await carregarDados();
    } catch (e) {
      setErro(e instanceof Error && e.message ? e.message : "Erro ao excluir. Verifique o webhook excluir_consultor no n8n.");
    } finally {
      excluindoRef.current = false;
      setExcluindo(null);
    }
  }

  const visiveis = filtro === "TODOS" ? dados : dados.filter((p) => p.status === filtro);
  const dia = visiveis.filter((p) => !ehNoite(p, mapa));
  const noite = visiveis.filter((p) => ehNoite(p, mapa));

  function tabela(lista: Pessoa[], turno: Turno) {
    return (
      <div className="overflow-x-auto">
        <table className="tabela-cartao">
          <thead>
            <tr>
              <th className="text-left min-w-[14rem]">Nome</th>
              <th className="text-center">Status</th>
              <th className="text-center">Quantidade de leads</th>
              <th className="text-left min-w-[16rem]">Observação</th>
              <th className="text-center">Turno</th>
              <th className="text-center">Ações</th>
            </tr>
          </thead>
          <tbody>
            {lista.map((p) => {
              const ativo = p.status === "ATIVO";
              const nome = p.nome || "—";
              return (
                <tr key={p.id} data-id={p.id} data-turno={turno}>
                  <td>
                    <div className="flex items-center gap-2">
                      <span className="font-semibold">{nome}</span>
                      <span className="selo" data-tom={ativo ? "ok" : "neutral"}>
                        {ativo ? "Ativo" : "Inativo"}
                      </span>
                    </div>
                  </td>
                  <td className="text-center">
                    <select className="controle" aria-label={`Status de ${nome}`} value={p.status === "INATIVO" ? "INATIVO" : "ATIVO"} onChange={(e) => mudarPessoa(p.id, "status", e.target.value)}>
                      <option value="ATIVO">Ativo</option>
                      <option value="INATIVO">Inativo</option>
                    </select>
                  </td>
                  <td className="text-center">
                    <Quantidade key={`q-${versao}-${p.id}`} pessoa={p} aoMudar={(v) => mudarPessoa(p.id, "quantidade_leads", v)} />
                  </td>
                  <td>
                    <Observacao key={`o-${versao}-${p.id}`} pessoa={p} aoMudar={(v) => mudarPessoa(p.id, "observacao", v)} />
                  </td>
                  <td className="text-center">
                    <button type="button" className="controle" title="Mover para o outro turno" disabled={!mapaOk} onClick={() => alternarTurno(chaveTurno(p))}>
                      <span className="material-symbols-outlined" aria-hidden>{turno === "noite" ? "light_mode" : "dark_mode"}</span>
                      {turno === "noite" ? "→ Dia" : "→ Noite"}
                    </button>
                  </td>
                  <td className="text-center">
                    <button
                      type="button"
                      className="controle controle-perigo"
                      title="Excluir consultor da distribuição"
                      disabled={excluindo === p.id || !mapaOk}
                      onClick={() => void excluir(p.id)}
                    >
                      <span className="material-symbols-outlined" aria-hidden>delete</span>
                      Excluir
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    );
  }

  function secao(turno: Turno, lista: Pessoa[]) {
    return (
      <section className="cartao overflow-hidden" data-turno={turno} aria-label={`Consultores — ${turno === "dia" ? "Dia" : "Noite"}`}>
        <div className="px-5 py-3 flex items-center gap-2" style={{ borderBottom: "1px solid var(--border)" }}>
          <span className="material-symbols-outlined" aria-hidden style={{ color: turno === "dia" ? "var(--aviso)" : "var(--primary)" }}>
            {turno === "dia" ? "light_mode" : "dark_mode"}
          </span>
          <h2 className="text-sm font-bold">Consultores — {turno === "dia" ? "Dia" : "Noite"}</h2>
          <span className="selo" data-tom="neutral">
            {lista.length}
          </span>
        </div>
        {lista.length ? (
          tabela(lista, turno)
        ) : (
          <p className="p-5 text-sm" style={{ color: "var(--text-muted)" }}>
            {turno === "dia" ? (
              "Sem consultores no turno do dia com o filtro atual."
            ) : (
              <>
                Sem consultores no turno da noite. Clique em <strong>→ Noite</strong> em qualquer linha do dia pra mover.
              </>
            )}
          </p>
        )}
      </section>
    );
  }

  return (
    <div className="flex flex-col gap-5 max-w-7xl">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex items-center gap-3">
          <span className="selo" data-tom="neutral">
            {dados.length} registros
          </span>
          <label className="flex items-center gap-2 text-sm">
            <span className="rotulo">Filtrar por</span>
            <select className="controle" value={filtro} onChange={(e) => setFiltro(e.target.value)}>
              <option value="TODOS">Todos</option>
              <option value="ATIVO">Ativos</option>
              <option value="INATIVO">Inativos</option>
            </select>
          </label>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button type="button" className="controle" onClick={() => setAdicionar(true)}>
            Adicionar
          </button>
          <button type="button" className="controle" disabled={!mapaOk} title="Ativar todos do Dia e Inativar todos da Noite" onClick={() => void aplicarTurno("dia")}>
            Turno dia
          </button>
          <button type="button" className="controle" disabled={!mapaOk} title="Ativar todos da Noite e Inativar todos do Dia" onClick={() => void aplicarTurno("noite")}>
            Turno noite
          </button>
          <button type="button" className="controle" title="Configurar regras automaticas de troca de turno" onClick={() => setRegras(true)}>
            Regras
          </button>
          <button type="button" className="controle" disabled={carregando} onClick={atualizar}>
            Atualizar
          </button>
          <button type="button" className="controle controle-primario" disabled={salvando} onClick={() => void salvar()}>
            Salvar
          </button>
        </div>
      </div>

      {pendente && (
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Modo {ROTULO[pendente]} aplicado e ainda não salvo: ao clicar em Salvar, o snapshot do turno será atualizado.
        </p>
      )}
      {erro && (
        <div role="alert" className="caixa-aviso" data-tom="bad">
          {erro}
        </div>
      )}
      {info && (
        <div role="status" className="caixa-aviso">
          {info}
        </div>
      )}

      {carregando ? (
        <p role="status" className="text-sm" style={{ color: "var(--text-muted)" }}>
          Carregando dados...
        </p>
      ) : erroCarga ? (
        <div role="alert" className="caixa-aviso" data-tom="bad">
          Erro ao carregar dados. Tente novamente.
        </div>
      ) : visiveis.length === 0 ? (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Nenhum registro encontrado.
        </p>
      ) : (
        <div className="flex flex-col gap-5">
          {secao("dia", dia)}
          {secao("noite", noite)}
        </div>
      )}

      {adicionar && (
        <Adicionar
          dados={dados}
          aoFechar={() => setAdicionar(false)}
          aoCadastrado={(nome) => {
            setAdicionar(false);
            sucesso(`${nome} cadastrado com sucesso!`);
            void carregarDados();
          }}
        />
      )}
      {regras && <Regras aoFechar={() => setRegras(false)} aoSucesso={sucesso} />}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
