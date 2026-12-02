import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { ErroApi } from "../../api";
import type { Aviso } from "../../fixadas";
import { Janela } from "../configuracoes/Janela";
import {
  type Campanha,
  type FormCampanha,
  corpoCampanha,
  dataBR,
  formDe,
  formVazio,
  gravar,
  ler,
  reais,
  textoErro,
  useEnvio,
} from "./base";
import { Campo, Erro } from "./Pecas";

/** Bloco A da antiga: criar, editar (com as metas por equipe), ativar/desativar e excluir campanhas. */

function CamposCampanha({
  f,
  mudar,
  edicao,
}: {
  f: FormCampanha;
  mudar: (parcial: Partial<FormCampanha>) => void;
  edicao: boolean;
}) {
  const num = (rotulo: string, campo: keyof FormCampanha, passo: number, largura = "w-full", ph = edicao ? "" : "0") => (
    <Campo rotulo={rotulo}>
      <input
        type="number"
        step={passo}
        min={passo === 1 ? 0 : undefined}
        className={`controle ${largura}`}
        placeholder={ph}
        aria-label={`${rotulo} (${campo.startsWith("def") ? "meta em matrículas" : campo.startsWith("t") ? "R$ por matrícula" : "recebimento"})`}
        value={f[campo]}
        onChange={(e) => mudar({ [campo]: e.target.value })}
      />
    </Campo>
  );
  return (
    <>
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 mb-4">
        <Campo rotulo="Nome">
          <input className="controle w-full" aria-label="Nome da campanha" placeholder={edicao ? "" : "Ex: Março 2026"} value={f.nome} onChange={(e) => mudar({ nome: e.target.value })} />
        </Campo>
        <Campo rotulo="Início">
          <input type="date" className="controle w-full" aria-label="Início da campanha" value={f.ini} onChange={(e) => mudar({ ini: e.target.value })} />
        </Campo>
        <Campo rotulo="Fim">
          <input type="date" className="controle w-full" aria-label="Fim da campanha" value={f.fim} onChange={(e) => mudar({ fim: e.target.value })} />
        </Campo>
      </div>
      <p className="rotulo mb-1">{edicao ? "Pré-definição (matrículas)" : "Pré-definição (matrículas) — Dashboard comercial"}</p>
      {!edicao && (
        <p className="text-xs mb-2" style={{ color: "var(--text-muted)" }}>
          Mesmos alvos em quantidade de matrículas para agentes sem linha em &quot;Metas por agente&quot;. Os valores em R$ abaixo são só premiação por faixa.
        </p>
      )}
      <div className="grid grid-cols-3 gap-3 mb-4">
        {num("Intermediária", "defInter", 1, "w-full", edicao ? "" : "—")}
        {num("Meta", "defMeta", 1, "w-full", edicao ? "" : "—")}
        {num("Supermeta", "defSuper", 1, "w-full", edicao ? "" : "—")}
      </div>
      <p className="rotulo mb-1">R$ por matrícula por faixa</p>
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 mb-4">
        {num("Base (abaixo)", "tBase", 0.01)}
        {num("Intermediária", "tInter", 0.01)}
        {num("Meta", "tMeta", 0.01)}
        {num("Supermeta", "tSuper", 0.01)}
      </div>
      <p className="rotulo mb-1">{edicao ? "Recebimentos" : "Regra sobre recebimentos"}</p>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <Campo rotulo="Modo">
          <select className="controle" aria-label="Modo do recebimento" value={f.rModo} onChange={(e) => mudar({ rModo: e.target.value })}>
            <option value="percentual">Percentual</option>
            <option value="fixo">Fixo (R$)</option>
          </select>
        </Campo>
        <Campo rotulo="Valor">
          <input
            type="number"
            step={0.01}
            className="controle w-24"
            placeholder={edicao ? "" : "Ex: 3"}
            aria-label="Valor do recebimento"
            value={f.rValor}
            onChange={(e) => mudar({ rValor: e.target.value })}
          />
        </Campo>
      </div>
    </>
  );
}

interface EquipeMeta {
  grupo_id: number;
  grupo_nome: string;
  meta_intermediaria?: number | null;
  meta?: number | null;
  supermeta?: number | null;
  valor_base?: number | null;
  valor_intermediaria?: number | null;
  valor_meta?: number | null;
  valor_supermeta?: number | null;
}

const CAMPOS_EQUIPE = [
  { campo: "meta_intermediaria", rotulo: "Intermediária", grupo: "metas" },
  { campo: "meta", rotulo: "Meta", grupo: "metas" },
  { campo: "supermeta", rotulo: "Supermeta", grupo: "metas" },
  { campo: "valor_base", rotulo: "Base", grupo: "valores" },
  { campo: "valor_intermediaria", rotulo: "Intermediária", grupo: "valores" },
  { campo: "valor_meta", rotulo: "Meta", grupo: "valores" },
  { campo: "valor_supermeta", rotulo: "Supermeta", grupo: "valores" },
] as const;

type CampoEquipe = (typeof CAMPOS_EQUIPE)[number]["campo"];
type ValoresEquipe = Record<number, Record<CampoEquipe, string>>;

/** Edição de uma campanha; fechar nunca grava. Lê as metas por equipe ao abrir (uma vez). */
function EditarCampanha({
  campanha,
  onFechar,
  onSalvo,
  avisar,
}: {
  campanha: Campanha;
  onFechar: () => void;
  onSalvo: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [f, setF] = useState<FormCampanha>(() => formDe(campanha));
  const [valores, setValores] = useState<ValoresEquipe>({});
  const { ocupado, erro, enviar } = useEnvio();
  const equipes = useQuery({
    queryKey: ["premiacao", "metas-grupo", campanha.id],
    queryFn: () => ler<{ ok?: boolean; grupos?: EquipeMeta[] }>(`/api/premiacao/campanhas/${campanha.id}/metas-grupo`),
    gcTime: 0,
  });
  const grupos = equipes.data?.grupos ?? [];

  useEffect(() => {
    if (!equipes.data) return;
    const v: ValoresEquipe = {};
    for (const g of equipes.data.grupos ?? []) {
      const linha = {} as Record<CampoEquipe, string>;
      for (const { campo } of CAMPOS_EQUIPE) {
        const x = g[campo];
        linha[campo] = x != null ? String(x) : "";
      }
      v[g.grupo_id] = linha;
    }
    setValores(v);
  }, [equipes.data]);

  function salvar() {
    const id = campanha.id;
    enviar(async () => {
      await gravar(`/api/premiacao/campanhas/${id}`, "PUT", corpoCampanha(f));
      let aviso: Aviso = { tipo: "sucesso", texto: "Campanha atualizada!" };
      // Metas por equipe: um erro aqui não desfaz o que a campanha já gravou.
      if (grupos.length > 0) {
        const payload = grupos.map((g) => {
          const linha = valores[g.grupo_id] ?? ({} as Record<CampoEquipe, string>);
          const get = (campo: CampoEquipe) => {
            const t = linha[campo];
            if (t === undefined || t === "") return null;
            const n = parseFloat(t);
            return Number.isNaN(n) ? null : n;
          };
          return {
            grupo_id: g.grupo_id,
            meta_intermediaria: get("meta_intermediaria"),
            meta: get("meta"),
            supermeta: get("supermeta"),
            valor_base: get("valor_base"),
            valor_intermediaria: get("valor_intermediaria"),
            valor_meta: get("valor_meta"),
            valor_supermeta: get("valor_supermeta"),
          };
        });
        try {
          await gravar(`/api/premiacao/campanhas/${id}/metas-grupo`, "POST", { grupos: payload });
        } catch (e) {
          aviso = {
            tipo: "erro",
            // Falha de rede (sem resposta do servidor) fica sem o motivo, como na antiga.
            texto: e instanceof TypeError
              ? "Campanha salva, mas erro ao salvar metas por equipe."
              : "Campanha salva, mas erro ao salvar metas por equipe: " + textoErro(e),
          };
        }
      }
      avisar(aviso);
      onFechar();
      onSalvo();
    });
  }

  return (
    <Janela
      titulo="Editar campanha"
      largura="max-w-2xl"
      onFechar={onFechar}
      rodape={
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={salvar}>
          Salvar alterações
        </button>
      }
    >
      <Erro texto={erro} />
      <CamposCampanha f={f} mudar={(p) => setF((x) => ({ ...x, ...p }))} edicao />
      <p className="rotulo mb-1">Por equipe (sobrescreve o padrão acima)</p>
      <p className="text-xs mb-3" style={{ color: "var(--text-muted)" }}>
        Deixe em branco para usar o valor padrão da campanha acima.
      </p>
      <div className="flex flex-col gap-3 mb-4">
        {equipes.isPending && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando equipes...</p>}
        {equipes.isError && (
          <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
            {equipes.error instanceof ErroApi && equipes.error.message === `Erro ${equipes.error.status}`
              ? `Erro ao carregar equipes (HTTP ${equipes.error.status}).`
              : `Erro ao carregar equipes: ${equipes.error instanceof Error && equipes.error.message === "HTTP 200" ? "sem detalhe" : textoErro(equipes.error)}.`}
          </p>
        )}
        {equipes.isSuccess && grupos.length === 0 && (
          <p className="text-sm" style={{ color: "var(--aviso)" }}>
            Crie equipes em &apos;Grupos de agentes&apos; abaixo para definir metas por equipe.
          </p>
        )}
        {grupos.map((g) => (
          <div key={g.grupo_id} className="cartao p-3">
            <p className="text-sm mb-2" style={{ fontWeight: 700 }}>{g.grupo_nome}</p>
            {(["metas", "valores"] as const).map((bloco) => (
              <div key={bloco} className="mb-2">
                <p className="rotulo mb-1">{bloco === "metas" ? "Metas (matrículas)" : "R$/matrícula por faixa"}</p>
                <div className={`grid gap-2 ${bloco === "metas" ? "grid-cols-3" : "grid-cols-2 sm:grid-cols-4"}`}>
                  {CAMPOS_EQUIPE.filter((c) => c.grupo === bloco).map(({ campo, rotulo }) => (
                    <Campo key={campo} rotulo={rotulo}>
                      <input
                        type="number"
                        min={bloco === "metas" ? 0 : undefined}
                        step={bloco === "metas" ? 1 : 0.01}
                        className="controle w-full"
                        aria-label={`${g.grupo_nome}: ${bloco === "metas" ? "meta" : "R$"} ${rotulo}`}
                        value={valores[g.grupo_id]?.[campo] ?? ""}
                        onChange={(e) =>
                          setValores((v) => ({ ...v, [g.grupo_id]: { ...v[g.grupo_id], [campo]: e.target.value } as Record<CampoEquipe, string> }))
                        }
                      />
                    </Campo>
                  ))}
                </div>
              </div>
            ))}
          </div>
        ))}
      </div>
    </Janela>
  );
}

export function Campanhas({
  campanhas,
  carregando,
  erroCarga,
  recarregar,
  avisar,
}: {
  campanhas: Campanha[];
  carregando: boolean;
  erroCarga: unknown;
  recarregar: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [f, setF] = useState<FormCampanha>(formVazio);
  const [editando, setEditando] = useState<Campanha | null>(null);
  const [erroForm, setErroForm] = useState<string | null>(null);
  const { ocupado, erro, enviar, setErro } = useEnvio();

  function criar() {
    if (!f.nome.trim() || !f.ini || !f.fim) {
      setErro(null);
      setErroForm("Preencha nome e datas");
      return;
    }
    setErroForm(null);
    enviar(async () => {
      await gravar("/api/premiacao/campanhas", "POST", corpoCampanha(f));
      avisar({ tipo: "sucesso", texto: "Campanha criada!" });
      // Limpa tudo menos o modo do recebimento (como a antiga).
      setF((x) => ({ ...formVazio(), rModo: x.rModo }));
      recarregar();
    });
  }

  function alternar(c: Campanha) {
    enviar(async () => {
      await gravar(`/api/premiacao/campanhas/${c.id}`, "PUT", { ativa: !c.ativa });
      recarregar();
    });
  }

  function excluir(c: Campanha) {
    if (!window.confirm("Excluir campanha e todos os dados associados?")) return;
    enviar(async () => {
      await gravar(`/api/premiacao/campanhas/${c.id}`, "DELETE");
      avisar({ tipo: "sucesso", texto: "Campanha excluída" });
      recarregar();
    });
  }

  return (
    <section className="cartao p-5" aria-label="Campanhas de premiação">
      <h2 className="text-sm mb-4">Campanhas de premiação</h2>
      <div className="cartao p-4 mb-5">
        <p className="rotulo mb-3">Nova campanha</p>
        <Erro texto={erroForm} />
        <CamposCampanha f={f} mudar={(p) => setF((x) => ({ ...x, ...p }))} edicao={false} />
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={criar}>
          Criar campanha
        </button>
      </div>
      <Erro texto={erro} />
      {!!erroCarga && <Erro texto={`Não foi possível carregar as campanhas: ${textoErro(erroCarga)}`} />}
      <div className="flex flex-col gap-3">
        {carregando && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>}
        {!carregando && !erroCarga && campanhas.length === 0 && (
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>Nenhuma campanha criada</p>
        )}
        {campanhas.map((c) => {
          const t = c.tiers || {};
          return (
            <div key={c.id} className="cartao p-4 flex flex-col sm:flex-row sm:items-center justify-between gap-3">
              <div className="min-w-0 flex-1">
                <div className="flex items-center gap-2 mb-1">
                  <span className="text-sm truncate" style={{ fontWeight: 700 }}>{c.nome}</span>
                  <span className="selo" data-tom={c.ativa ? "ok" : "neutral"}>{c.ativa ? "Ativa" : "Inativa"}</span>
                </div>
                <p className="text-xs" style={{ color: "var(--text-muted)" }}>
                  {dataBR(c.dt_inicio)} — {dataBR(c.dt_fim)}
                </p>
                <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>
                  Base: {reais(t.base || 0)} · Inter: {reais(t.intermediaria || 0)} · Meta: {reais(t.meta || 0)} · Super: {reais(t.supermeta || 0)}
                </p>
              </div>
              <div className="flex items-center gap-2 shrink-0">
                <button type="button" className="controle" aria-label={`Editar ${c.nome}`} disabled={ocupado} onClick={() => setEditando(c)}>
                  Editar
                </button>
                <button type="button" className="controle" aria-label={`${c.ativa ? "Desativar" : "Ativar"} ${c.nome}`} disabled={ocupado} onClick={() => alternar(c)}>
                  {c.ativa ? "Desativar" : "Ativar"}
                </button>
                <button type="button" className="controle controle-perigo" aria-label={`Excluir ${c.nome}`} disabled={ocupado} onClick={() => excluir(c)}>
                  Excluir
                </button>
              </div>
            </div>
          );
        })}
      </div>
      {editando && (
        <EditarCampanha
          key={editando.id}
          campanha={editando}
          onFechar={() => setEditando(null)}
          onSalvo={recarregar}
          avisar={avisar}
        />
      )}
    </section>
  );
}
