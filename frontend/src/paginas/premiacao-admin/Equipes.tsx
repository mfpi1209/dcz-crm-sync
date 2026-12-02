import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import type { Aviso } from "../../fixadas";
import { Janela } from "../configuracoes/Janela";
import {
  type Agente,
  type Campanha,
  type FaixaServidor,
  type LinhaFaixa,
  erroDeLeitura,
  faixasPreenchidas,
  gravar,
  ler,
  linhasDaEquipe,
  presetDoGrupo,
  textoErro,
  useEnvio,
} from "./base";
import { Campo, Erro, Faixas, SeletorCampanha } from "./Pecas";

/** Bloco C (grupos de agentes) e D (PIX diário por equipe) da antiga. */

interface Grupo {
  id: number;
  nome: string;
  membros: number[];
}

const nomeDoAgente = (agentes: Agente[], uid: number) => agentes.find((a) => a.kommo_uid === uid)?.name ?? `#${uid}`;

function JanelaGrupo({
  grupo,
  agentes,
  onFechar,
  onSalvar,
  ocupado,
  erro,
}: {
  grupo: Grupo | null;
  agentes: Agente[];
  onFechar: () => void;
  onSalvar: (nome: string, membros: number[]) => string | null;
  ocupado: boolean;
  erro: string | null;
}) {
  const [nome, setNome] = useState(grupo?.nome ?? "");
  const [marcados, setMarcados] = useState<Set<number>>(() => new Set((grupo?.membros ?? []).map(Number)));
  const [local, setLocal] = useState<string | null>(null);
  return (
    <Janela
      titulo={grupo ? "Editar grupo" : "Novo grupo"}
      largura="max-w-md"
      onFechar={onFechar}
      rodape={
        <button
          type="button"
          className="controle controle-primario"
          disabled={ocupado}
          onClick={() => setLocal(onSalvar(nome, agentes.filter((a) => marcados.has(a.kommo_uid)).map((a) => a.kommo_uid)))}
        >
          Salvar grupo
        </button>
      }
    >
      <Erro texto={local ?? erro} />
      <div className="mb-4">
        <Campo rotulo="Nome do grupo">
          <input className="controle w-full" placeholder="Ex: Time Sênior" aria-label="Nome do grupo" value={nome} onChange={(e) => setNome(e.target.value)} />
        </Campo>
      </div>
      <p className="rotulo mb-2">Membros</p>
      <div className="max-h-48 overflow-y-auto flex flex-col gap-1">
        {agentes.map((a) => (
          <label key={a.kommo_uid} className="flex items-center gap-2 px-2 py-1.5 text-sm cursor-pointer">
            <input
              type="checkbox"
              checked={marcados.has(a.kommo_uid)}
              onChange={(e) =>
                setMarcados((s) => {
                  const n = new Set(s);
                  if (e.target.checked) n.add(a.kommo_uid);
                  else n.delete(a.kommo_uid);
                  return n;
                })
              }
            />
            <span>{a.name}</span>
          </label>
        ))}
      </div>
    </Janela>
  );
}

export function Grupos({
  campanhas,
  agentes,
  cidDiario,
  recarregarDiario,
  avisar,
}: {
  campanhas: Campanha[];
  agentes: Agente[];
  /** Campanha escolhida no bloco do PIX por equipe (se for a mesma, salvar um grupo relê aquela grade). */
  cidDiario: string;
  recarregarDiario: (cid: string) => void;
  avisar: (a: Aviso) => void;
}) {
  const [sel, setSel] = useState("");
  const cid = campanhas.some((c) => String(c.id) === sel) ? sel : "";
  const [janela, setJanela] = useState<{ grupo: Grupo | null } | null>(null);
  const [erroTopo, setErroTopo] = useState<string | null>(null);
  const { ocupado, erro, setErro, enviar } = useEnvio();
  const grupos = useQuery({
    queryKey: ["premiacao", "grupos", cid],
    queryFn: () => ler<{ grupos?: Grupo[] }>(`/api/premiacao/campanhas/${cid}/grupos`),
    enabled: !!cid,
    gcTime: 0,
  });
  const lista = grupos.data?.grupos ?? [];

  function novo() {
    if (!cid) {
      setErro(null);
      setErroTopo("Selecione uma campanha primeiro");
      return;
    }
    setErroTopo(null);
    setErro(null);
    setJanela({ grupo: null });
  }

  function salvar(nomeDigitado: string, membros: number[]): string | null {
    const nome = nomeDigitado.trim();
    if (!nome) return "Nome do grupo é obrigatório";
    const gid = janela?.grupo?.id;
    enviar(async () => {
      if (gid) await gravar(`/api/premiacao/grupos/${gid}`, "PUT", { nome, membros });
      else await gravar(`/api/premiacao/campanhas/${cid}/grupos`, "POST", { nome, membros });
      avisar({ tipo: "sucesso", texto: gid ? "Grupo atualizado!" : "Grupo criado!" });
      setJanela(null);
      await grupos.refetch();
      if (cidDiario === cid) recarregarDiario(cid);
    });
    return null;
  }

  function excluir(g: Grupo) {
    if (!window.confirm("Excluir grupo e suas metas diárias?")) return;
    setErroTopo(null);
    enviar(async () => {
      await gravar(`/api/premiacao/grupos/${g.id}`, "DELETE");
      avisar({ tipo: "sucesso", texto: "Grupo excluído" });
      await grupos.refetch();
    });
  }

  const comGrupo = new Set(lista.flatMap((g) => g.membros));
  const semGrupo = agentes.filter((a) => !comGrupo.has(a.kommo_uid));

  return (
    <section className="cartao p-5" aria-label="Grupos de agentes">
      <h2 className="text-sm mb-4">Grupos de agentes</h2>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <SeletorCampanha rotulo="Campanha dos grupos" valor={cid} campanhas={campanhas} onChange={setSel} />
        <button type="button" className="controle" disabled={ocupado} onClick={novo}>
          Novo grupo
        </button>
      </div>
      <Erro texto={erroTopo} />
      {!janela && <Erro texto={erro} />}
      {!cid && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Selecione uma campanha</p>}
      {cid && grupos.isError && <Erro texto={`Erro ao carregar grupos: ${textoErro(grupos.error)}`} />}
      {cid && grupos.isSuccess && lista.length === 0 && (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhum grupo criado. Crie um grupo e adicione agentes.</p>
      )}
      <div className="flex flex-col gap-3">
        {lista.map((g) => (
          <div key={g.id} className="cartao p-4">
            <div className="flex items-center justify-between mb-2">
              <span className="text-sm" style={{ fontWeight: 700 }}>{g.nome}</span>
              <div className="flex items-center gap-2">
                <button type="button" className="controle" aria-label={`Editar o grupo ${g.nome}`} disabled={ocupado} onClick={() => { setErro(null); setJanela({ grupo: g }); }}>
                  Editar
                </button>
                <button type="button" className="controle controle-perigo" aria-label={`Excluir o grupo ${g.nome}`} disabled={ocupado} onClick={() => excluir(g)}>
                  Excluir
                </button>
              </div>
            </div>
            <div className="flex flex-wrap gap-1">
              {g.membros.map((uid) => (
                <span key={uid} className="selo" data-tom="ok">{nomeDoAgente(agentes, uid)}</span>
              ))}
              {g.membros.length === 0 && <span className="text-xs" style={{ color: "var(--text-muted)" }}>Sem membros</span>}
            </div>
          </div>
        ))}
      </div>
      {cid && grupos.isSuccess && lista.length > 0 && semGrupo.length > 0 && (
        <p className="caixa-aviso mt-3" data-tom="warn">
          <strong>Agentes sem grupo:</strong> {semGrupo.map((a) => a.name).join(", ")}
        </p>
      )}
      {janela && (
        <JanelaGrupo
          key={janela.grupo?.id ?? "novo"}
          grupo={janela.grupo}
          agentes={agentes}
          onFechar={() => setJanela(null)}
          onSalvar={salvar}
          ocupado={ocupado}
          erro={erro}
        />
      )}
    </section>
  );
}

// ---------- PIX diário por equipe ----------

interface EquipePix {
  id: number;
  nome: string;
  membros: number[];
  faixas?: FaixaServidor[];
}

type LinhasEquipes = Record<number, { semana: LinhaFaixa[]; sabado: LinhaFaixa[] }>;

function EditorEquipes({
  cid,
  equipes,
  agentes,
  recarregar,
  avisar,
}: {
  cid: string;
  equipes: EquipePix[];
  agentes: Agente[];
  recarregar: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [linhas, setLinhas] = useState<LinhasEquipes>(() => {
    const ini: LinhasEquipes = {};
    for (const g of equipes) ini[g.id] = linhasDaEquipe(g.faixas ?? [], presetDoGrupo(g.nome));
    return ini;
  });
  const { ocupado, erro, setErro, enviar } = useEnvio();

  function salvar() {
    const faixas: { grupo_id: number; min_matriculas: number; valor: number; apenas_sabado: boolean }[] = [];
    // Só as tabelas das equipes: a antiga varria `[id^="pa-faixas-"]`, que também pegava as do
    // Suporte e mandava `grupo_id: null` (o servidor recusava o PIX inteiro).
    for (const g of equipes) {
      const l = linhas[g.id];
      if (!l) continue;
      for (const f of faixasPreenchidas(l.semana)) faixas.push({ grupo_id: g.id, ...f, apenas_sabado: false });
      for (const f of faixasPreenchidas(l.sabado)) faixas.push({ grupo_id: g.id, ...f, apenas_sabado: true });
    }
    if (!faixas.length) {
      setErro("Preencha ao menos uma faixa");
      return;
    }
    enviar(async () => {
      await gravar(`/api/premiacao/campanhas/${cid}/pix-equipe`, "POST", { faixas });
      avisar({ tipo: "sucesso", texto: "PIX por equipe salvo!" });
      recarregar();
    });
  }

  const mudar = (gid: number, quando: "semana" | "sabado", l: LinhaFaixa[]) => setLinhas((x) => ({ ...x, [gid]: { ...x[gid], [quando]: l } }));

  return (
    <>
      <Erro texto={erro} />
      <div className="flex flex-col gap-4">
        {equipes.map((g) => (
          <div key={g.id} className="cartao p-4">
            <span className="text-sm" style={{ fontWeight: 700 }}>{g.nome}</span>
            <p className="text-xs mt-0.5 mb-2" style={{ color: "var(--text-muted)" }}>PIX conforme matrículas do dia (maior faixa atingida).</p>
            <div className="flex flex-wrap gap-1 mb-3">
              {(g.membros ?? []).map((uid) => (
                <span key={uid} className="selo" data-tom="neutral">{nomeDoAgente(agentes, uid)}</span>
              ))}
              {!(g.membros ?? []).length && (
                <span className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhum agente — atribua na seção Grupos</span>
              )}
            </div>
            <Faixas contexto={g.nome} titulo="Dias úteis (seg–sex)" linhas={linhas[g.id]?.semana ?? []} onChange={(l) => mudar(g.id, "semana", l)} />
            <Faixas contexto={g.nome} titulo="Sábado" linhas={linhas[g.id]?.sabado ?? []} onChange={(l) => mudar(g.id, "sabado", l)} />
          </div>
        ))}
      </div>
      <div className="mt-4">
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={salvar}>
          Salvar PIX diário
        </button>
      </div>
    </>
  );
}

export function PixEquipe({
  campanhas,
  agentes,
  garantirAgentes,
  cid: selecionada,
  setCid,
  avisar,
}: {
  campanhas: Campanha[];
  agentes: Agente[];
  garantirAgentes: () => void;
  cid: string;
  setCid: (v: string) => void;
  avisar: (a: Aviso) => void;
}) {
  const cid = campanhas.some((c) => String(c.id) === selecionada) ? selecionada : "";
  const [erroSalvar, setErroSalvar] = useState<string | null>(null);
  const equipes = useQuery({
    queryKey: ["premiacao", "pix-equipe", cid],
    queryFn: () => ler<{ equipes?: EquipePix[] }>(`/api/premiacao/campanhas/${cid}/pix-equipe`),
    enabled: !!cid,
    gcTime: 0,
  });
  const lista = equipes.data?.equipes ?? [];

  function escolher(v: string) {
    setErroSalvar(null);
    setCid(v);
    if (v && !agentes.length) garantirAgentes();
  }

  return (
    <section className="cartao p-5" aria-label="PIX diário por equipe">
      <h2 className="text-sm mb-1">PIX diário por equipe</h2>
      <p className="text-xs mb-4" style={{ color: "var(--text-muted)" }}>
        Por equipe (Alta Performance, Impulso, etc.): defina faixas de matrículas do dia → valor PIX. Atribua agentes em <strong>Grupos de agentes</strong> acima.
      </p>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <SeletorCampanha rotulo="Campanha do PIX por equipe" valor={cid} campanhas={campanhas} onChange={escolher} />
      </div>
      <Erro texto={erroSalvar} />
      {!cid && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Selecione uma campanha</p>}
      {cid && equipes.isPending && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>}
      {cid && equipes.isError && <Erro texto={erroDeLeitura(equipes.error, "Reinicie o servidor da aplicação")} />}
      {cid && equipes.isSuccess && lista.length === 0 && (
        <p className="text-sm" style={{ color: "var(--aviso)" }}>
          Crie as equipes (ex.: Alta Performance, Impulso) na seção <strong>Grupos de agentes</strong> acima e atribua os agentes.
        </p>
      )}
      {cid && equipes.isSuccess && lista.length > 0 && (
        <EditorEquipes
          key={`${cid}-${equipes.dataUpdatedAt}-${agentes.length}`}
          cid={cid}
          equipes={lista}
          agentes={agentes}
          recarregar={() => void equipes.refetch()}
          avisar={avisar}
        />
      )}
      {/* Sem campanha escolhida o botão da antiga mostrava "Selecione uma campanha". */}
      {!cid && (
        <div className="mt-4">
          <button type="button" className="controle controle-primario" onClick={() => setErroSalvar("Selecione uma campanha")}>
            Salvar PIX diário
          </button>
        </div>
      )}
    </section>
  );
}
