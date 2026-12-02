import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import type { Aviso } from "../../fixadas";
import { type Agente, type Campanha, type LinhaFaixa, type Resposta, faixasPreenchidas, gravar, ler, linhaFaixa, linhasDe, erroDeLeitura, textoErro, useEnvio } from "./base";
import { Campo, Erro, Faixas, SeletorCampanha } from "./Pecas";

/** Bloco B da antiga (metas por agente) e B.1 (meta e PIX do time Suporte Comercial). */

interface MetaAgente {
  kommo_user_id: number;
  meta: number;
  meta_intermediaria: number;
  supermeta: number;
}

type Valores = Record<number, { inter: string; meta: string; sup: string }>;

function TabelaMetas({
  cid,
  agentes,
  metas,
  avisar,
}: {
  cid: string;
  agentes: Agente[];
  metas: MetaAgente[];
  avisar: (a: Aviso) => void;
}) {
  // Valor 0 do servidor aparece como campo vazio (como a antiga).
  const [v, setV] = useState<Valores>(() => {
    const porUid = new Map(metas.map((m) => [m.kommo_user_id, m]));
    const ini: Valores = {};
    for (const a of agentes) {
      const m = porUid.get(a.kommo_uid);
      ini[a.kommo_uid] = {
        inter: m?.meta_intermediaria ? String(m.meta_intermediaria) : "",
        meta: m?.meta ? String(m.meta) : "",
        sup: m?.supermeta ? String(m.supermeta) : "",
      };
    }
    return ini;
  });
  const { ocupado, erro, setErro, enviar } = useEnvio();

  const mudar = (uid: number, campo: "inter" | "meta" | "sup", t: string) =>
    setV((x) => ({ ...x, [uid]: { ...x[uid], [campo]: t } }));

  function salvar() {
    if (!cid) {
      setErro("Selecione uma campanha");
      return;
    }
    const pf = (t: string | undefined) => parseFloat(t || "0");
    // A antiga agrupava num objeto por id: a ordem do corpo é a crescente dos ids.
    const metasCorpo = [...agentes]
      .sort((a, b) => a.kommo_uid - b.kommo_uid)
      .map((a) => ({
        kommo_user_id: a.kommo_uid,
        meta: pf(v[a.kommo_uid]?.meta),
        meta_intermediaria: pf(v[a.kommo_uid]?.inter),
        supermeta: pf(v[a.kommo_uid]?.sup),
      }))
      .filter((m) => m.meta > 0 || m.meta_intermediaria > 0 || m.supermeta > 0);
    if (!metasCorpo.length) {
      setErro("Nenhuma meta preenchida");
      return;
    }
    enviar(async () => {
      const r = await gravar<{ saved?: number }>(`/api/premiacao/campanhas/${cid}/metas`, "POST", { metas: metasCorpo });
      avisar({ tipo: "sucesso", texto: `${r.saved} metas salvas!` });
    });
  }

  return (
    <>
      <Erro texto={erro} />
      <div className="overflow-x-auto">
        <table className="tabela-cartao text-left">
          <thead>
            <tr>
              <th className="text-left">Agente</th>
              <th className="text-center">Intermediária</th>
              <th className="text-center">Meta</th>
              <th className="text-center">Supermeta</th>
            </tr>
          </thead>
          <tbody>
            {agentes.map((a) => (
              <tr key={a.kommo_uid}>
                <td>{a.name}</td>
                {(["inter", "meta", "sup"] as const).map((campo) => (
                  <td key={campo}>
                    <input
                      type="number"
                      min={0}
                      step={1}
                      className="controle w-full text-center"
                      aria-label={`${a.name}: ${campo === "inter" ? "intermediária" : campo === "meta" ? "meta" : "supermeta"}`}
                      value={v[a.kommo_uid]?.[campo] ?? ""}
                      onChange={(e) => mudar(a.kommo_uid, campo, e.target.value)}
                    />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="mt-4">
        <button type="button" className="controle controle-primario" disabled={ocupado} onClick={salvar}>
          Salvar metas
        </button>
      </div>
    </>
  );
}

export function MetasAgente({
  campanhas,
  agentes,
  garantirAgentes,
  avisar,
}: {
  campanhas: Campanha[];
  agentes: Agente[];
  garantirAgentes: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [sel, setSel] = useState("");
  const cid = campanhas.some((c) => String(c.id) === sel) ? sel : "";
  const metas = useQuery({
    queryKey: ["premiacao", "metas", cid],
    queryFn: () => ler<{ metas?: MetaAgente[] }>(`/api/premiacao/campanhas/${cid}/metas`),
    enabled: !!cid,
    gcTime: 0,
  });

  function escolher(v: string) {
    setSel(v);
    // Como a antiga: sem agentes carregados, pede de novo ao escolher.
    if (v && !agentes.length) garantirAgentes();
  }

  return (
    <section className="cartao p-5" aria-label="Metas por agente">
      <h2 className="text-sm mb-4">Metas por agente</h2>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <SeletorCampanha rotulo="Campanha das metas por agente" valor={cid} campanhas={campanhas} onChange={escolher} />
      </div>
      {!cid && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Selecione uma campanha</p>}
      {cid && metas.isError && <Erro texto="Erro ao carregar" />}
      {cid && metas.isSuccess && (
        <TabelaMetas key={`${cid}-${metas.dataUpdatedAt}-${agentes.length}`} cid={cid} agentes={agentes} metas={metas.data.metas ?? []} avisar={avisar} />
      )}
    </section>
  );
}

// ---------- Suporte Comercial ----------

interface DadosPix extends Resposta {
  faixas?: { min_matriculas: number; valor: number; apenas_sabado?: boolean }[];
}

const DICA_404 = "Rota não encontrada — faça deploy/restart do servidor";

function EditorPixSuporte({ cid, dados, recarregar, avisar }: { cid: string; dados: DadosPix; recarregar: () => void; avisar: (a: Aviso) => void }) {
  const faixas = dados.faixas ?? [];
  const mapa = (apenas: boolean) =>
    faixas.filter((f) => !!f.apenas_sabado === apenas).map((f) => ({ min: f.min_matriculas, valor: f.valor }));
  const vazio = () => [linhaFaixa()];
  const [semana, setSemana] = useState<LinhaFaixa[]>(() => (mapa(false).length ? linhasDe(mapa(false)) : vazio()));
  const [sabado, setSabado] = useState<LinhaFaixa[]>(() => (mapa(true).length ? linhasDe(mapa(true)) : vazio()));
  const { ocupado, erro, setErro, enviar } = useEnvio();

  function salvar() {
    const corpo = [
      ...faixasPreenchidas(semana).map((f) => ({ ...f, apenas_sabado: false })),
      ...faixasPreenchidas(sabado).map((f) => ({ ...f, apenas_sabado: true })),
    ];
    if (!corpo.length) {
      setErro("Preencha ao menos uma faixa");
      return;
    }
    enviar(async () => {
      await gravar(`/api/premiacao/campanhas/${cid}/pix-suporte`, "POST", { faixas: corpo });
      avisar({ tipo: "sucesso", texto: "PIX do Suporte salvo!" });
      recarregar();
    });
  }

  return (
    <div className="mt-5 pt-5" style={{ borderTop: "1px solid var(--border)" }}>
      <p className="rotulo mb-1">PIX diário do time</p>
      <p className="text-xs mb-3" style={{ color: "var(--text-muted)" }}>
        Faixas pela <strong>soma dos aceites do time</strong> no dia (todos do Suporte Comercial no Kommo).
      </p>
      <Erro texto={erro} />
      <Faixas contexto="Suporte" titulo="Dias úteis (seg–sex)" linhas={semana} onChange={setSemana} />
      <Faixas contexto="Suporte" titulo="Sábado" linhas={sabado} onChange={setSabado} />
      <button type="button" className="controle controle-primario mt-4" disabled={ocupado} onClick={salvar}>
        Salvar PIX do Suporte
      </button>
    </div>
  );
}

function MetaTime({ cid, meta, avisar }: { cid: string; meta: number | undefined; avisar: (a: Aviso) => void }) {
  const [valor, setValor] = useState(meta && meta > 0 ? String(meta) : "");
  const { ocupado, erro, setErro, enviar } = useEnvio();
  function salvar() {
    const v = parseFloat(valor || "0");
    if (!v || v <= 0) {
      setErro("Informe a meta do time");
      return;
    }
    enviar(async () => {
      const r = await gravar<{ agentes_count?: number }>(`/api/premiacao/campanhas/${cid}/meta-suporte`, "POST", { meta: v });
      avisar({ tipo: "sucesso", texto: `Meta do time salva (${r.agentes_count || 0} agentes no suporte)` });
    });
  }
  return (
    <>
      <Erro texto={erro} />
      <div className="max-w-xs mb-4">
        <Campo rotulo="Meta do time (matrículas)">
          <input type="number" min={0} step={1} className="controle w-full" placeholder="Ex: 120" aria-label="Meta do time (matrículas)" value={valor} onChange={(e) => setValor(e.target.value)} />
        </Campo>
      </div>
      <button type="button" className="controle controle-primario" disabled={ocupado} onClick={salvar}>
        Salvar meta do time
      </button>
    </>
  );
}

export function MetaSuporte({ campanhas, avisar }: { campanhas: Campanha[]; avisar: (a: Aviso) => void }) {
  const [sel, setSel] = useState("");
  const cid = campanhas.some((c) => String(c.id) === sel) ? sel : "";
  const meta = useQuery({
    queryKey: ["premiacao", "meta-suporte", cid],
    queryFn: () => ler<{ meta?: number; agentes_count?: number }>(`/api/premiacao/campanhas/${cid}/meta-suporte`),
    enabled: !!cid,
    gcTime: 0,
  });
  // O PIX só é lido depois que a meta carregou (como a antiga).
  const pix = useQuery({
    queryKey: ["premiacao", "pix-suporte", cid],
    queryFn: () => ler<DadosPix>(`/api/premiacao/campanhas/${cid}/pix-suporte`),
    enabled: !!cid && meta.isSuccess,
    gcTime: 0,
  });

  const n = meta.data?.agentes_count || 0;
  return (
    <section className="cartao p-5" aria-label="Meta unificada do Suporte Comercial">
      <h2 className="text-sm mb-1">Meta unificada — Suporte Comercial</h2>
      <p className="text-xs mb-4" style={{ color: "var(--text-muted)" }}>
        Uma meta para todo o time: soma das matrículas de usuários com categoria <strong>Suporte Comercial</strong> no app (vinculados ao Kommo).
        Exibida em Minha Performance para o time de suporte.
      </p>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <SeletorCampanha rotulo="Campanha do Suporte" valor={cid} campanhas={campanhas} onChange={setSel} />
        {cid && meta.isSuccess && (
          <p className="text-xs pb-2" style={{ color: "var(--text-muted)" }}>
            {n ? `${n} agente(s) Suporte Comercial no app` : "Nenhum usuário com categoria Suporte Comercial e Kommo vinculado"}
          </p>
        )}
      </div>
      {cid && meta.isError && <Erro texto={erroDeLeitura(meta.error, DICA_404) || "Erro ao carregar meta do suporte"} />}
      {cid && !meta.isSuccess && !meta.isError && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>}
      {cid && meta.isSuccess && <MetaTime key={`${cid}-${meta.dataUpdatedAt}`} cid={cid} meta={meta.data.meta} avisar={avisar} />}
      {cid && meta.isSuccess && pix.isPending && <p className="text-sm mt-4" style={{ color: "var(--text-muted)" }}>Carregando PIX...</p>}
      {cid && meta.isSuccess && pix.isError && (
        <div className="mt-4">
          <Erro texto={`Meta OK, mas falha ao carregar PIX do suporte: ${textoErro(pix.error)}`} />
        </div>
      )}
      {cid && meta.isSuccess && pix.isSuccess && (
        <EditorPixSuporte key={`${cid}-${pix.dataUpdatedAt}`} cid={cid} dados={pix.data} recarregar={() => void pix.refetch()} avisar={avisar} />
      )}
    </section>
  );
}
