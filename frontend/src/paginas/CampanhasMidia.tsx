import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";
import { hojeIso } from "../datas";
import { useMe } from "../me";

/**
 * Campanhas (página `campanhas_midia`): Hoje, Funil e Mídia sobre `leads_midia` (banco google_ads).
 * Rotas: GET /api/campanhas-midia/{hoje,funil,midia} e /aceite?data=AAAA-MM-DD (aba Conferência, só admin).
 * Hoje consulta de novo a cada 15 min; as outras abas só ao abrir. Só leitura.
 * Bloco com `disponivel: false` mostra "Indisponível: <motivo>", nunca um zero inventado.
 */

type Serie = Record<string, number[]>;
type Indisponivel = { disponivel: false; motivo: string };
interface Hoje {
  por_hora: Serie;
  por_origem: Record<string, Serie>;
  por_curso: Record<string, Serie>;
  recebidos_por_atendente: { atendente: string; recebidos: number; tocados: number | null }[];
  fila: Indisponivel | { disponivel: true; itens: { atendente: string; leads: number; espera_max_s: number }[] };
  mediana_primeiro_contato: Indisponivel | { disponivel: true; hoje_s: number | null; semanas_anteriores_s: Record<string, number> };
}
interface Etapa { etapa: string; total: number; taxa_desde_anterior: number | null; disponivel: boolean }
interface Semana { semana: string; leads: number; matriculas: number; taxa: number | null }
interface Funil {
  etapas: Etapa[];
  mediana_dias_entre_etapas: Record<string, number>;
  motivos_perda: { etapa: string; origem: string; motivo: string; total: number }[];
  semanas: { maduras: Semana[]; maturando: Semana[] };
}
interface Lado { leads: number; matriculas: number; taxa: number | null }
interface ItemMidia { chave: string; maduras: Lado; maturando: Lado }
interface Midia {
  google: Record<string, ItemMidia[]>;
  meta: Record<string, ItemMidia[]>;
  whatsapp_site: Record<string, ItemMidia[]> & { fonte: string; conversas_com_ref: number } & Record<string, unknown>;
}
interface ItemAceite {
  id: string; titulo: string; valor_painel: number | null; valor_referencia: number | null;
  diferenca_pct: number | null; limite_pct: number; ok: boolean | null; sql: string; fonte: string; motivo: string | null;
}
interface Aceite { dia: string; itens: ItemAceite[] }

const ABAS = ["Hoje", "Funil", "Mídia", "Conferência"] as const;
type Aba = (typeof ABAS)[number];
const SEMANAS = { hoje: "Hoje", "semana_-1": "Há 7 dias", "semana_-2": "Há 14 dias" } as const;
const ROTULO_ETAPA: Record<string, string> = {
  criado: "Criado", primeiro_contato: "Primeiro contato", atendimento: "Atendimento", matricula: "Matrícula",
};
const ROTULO_MEDIANA: Record<string, string> = {
  criado_para_primeiro_contato: "Criado → primeiro contato",
  primeiro_contato_para_atendimento: "Primeiro contato → atendimento",
  criado_para_matricula: "Criado → matrícula",
};
const sub = { color: "var(--text-secondary)" } as const;
const pct = (x: number | null | undefined) => (x == null ? "—" : `${(x * 100).toFixed(1)}%`);
const ultimo = (a?: number[]) => (a && a.length ? a[a.length - 1] : 0);
const minutos = (s: number | null | undefined) => (s == null ? "—" : `${Math.round(s / 60)} min`);

function Secao({ titulo, children, id }: { titulo: string; children: React.ReactNode; id?: string }) {
  return (
    <section className="cartao p-4 flex flex-col gap-3" data-testid={id}>
      <h3 className="text-xs font-bold uppercase" style={sub}>{titulo}</h3>
      {children}
    </section>
  );
}

function Indisp({ motivo }: { motivo: string }) {
  return <p className="text-sm" style={sub}>Indisponível: {motivo}</p>;
}

function TabelaSeries({ titulo, dados }: { titulo: string; dados: Record<string, Serie> }) {
  const chaves = Object.keys(dados);
  return (
    <Secao titulo={titulo}>
      {!chaves.length ? <p className="text-sm" style={sub}>Sem leads hoje.</p> : (
        <table className="w-full text-sm">
          <thead><tr style={sub}><th className="text-left">&nbsp;</th>{Object.values(SEMANAS).map((r) => <th key={r} className="text-right">{r}</th>)}</tr></thead>
          <tbody>
            {chaves.map((c) => (
              <tr key={c}><td>{c}</td>{Object.keys(SEMANAS).map((s) => <td key={s} className="text-right">{ultimo(dados[c][s])}</td>)}</tr>
            ))}
          </tbody>
        </table>
      )}
    </Secao>
  );
}

function AbaHoje() {
  const q = useQuery({ queryKey: ["camp-midia", "hoje"], queryFn: () => api<Hoje & { ok: boolean }>("/api/campanhas-midia/hoje"), refetchInterval: 15 * 60_000 });
  if (q.isError) return <Erro e={q.error} />;
  const d = q.data;
  if (!d) return <p style={sub}>Carregando…</p>;
  return (
    <div className="flex flex-col gap-4">
      <Secao titulo="Hoje comparado">
        <p className="text-xs" style={sub}>Leads acumulados até esta hora, contra a mesma hora no mesmo dia da semana. Atualiza a cada 15 minutos.</p>
        <div className="grid grid-cols-3 gap-4">
          {Object.entries(SEMANAS).map(([s, rotulo]) => (
            <div key={s}>
              <div className="text-[11px] font-bold uppercase" style={sub}>{rotulo}</div>
              <div className="text-3xl font-extrabold" data-testid={s === "hoje" ? "hoje-total" : `hoje-${s}`}>{ultimo(d.por_hora[s])}</div>
            </div>
          ))}
        </div>
      </Secao>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <TabelaSeries titulo="Por origem" dados={d.por_origem} />
        <TabelaSeries titulo="Por curso" dados={d.por_curso} />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Secao titulo="Fila: leads sem primeiro contato agora" id="bloco-fila">
          {d.fila.disponivel ? (
            <table className="w-full text-sm"><tbody>{d.fila.itens.map((i) => (
              <tr key={i.atendente}><td>{i.atendente}</td><td className="text-right">{i.leads}</td><td className="text-right">{minutos(i.espera_max_s)}</td></tr>
            ))}</tbody></table>
          ) : <Indisp motivo={d.fila.motivo} />}
        </Secao>
        <Secao titulo="Mediana até o primeiro contato" id="bloco-mediana">
          {d.mediana_primeiro_contato.disponivel ? (
            <p className="text-sm">Hoje: {minutos(d.mediana_primeiro_contato.hoje_s)} {Object.entries(d.mediana_primeiro_contato.semanas_anteriores_s).map(([s, v]) => ` · ${SEMANAS[s as keyof typeof SEMANAS]}: ${minutos(v)}`)}</p>
          ) : <Indisp motivo={d.mediana_primeiro_contato.motivo} />}
        </Secao>
      </div>
      <Secao titulo="Leads recebidos e já tocados por atendente">
        <table className="w-full text-sm">
          <thead><tr style={sub}><th className="text-left">Atendente</th><th className="text-right">Recebidos</th><th className="text-right">Tocados</th></tr></thead>
          <tbody>{d.recebidos_por_atendente.map((a) => (
            <tr key={a.atendente}><td>{a.atendente}</td><td className="text-right">{a.recebidos}</td><td className="text-right">{a.tocados == null ? "Indisponível" : a.tocados}</td></tr>
          ))}</tbody>
        </table>
      </Secao>
    </div>
  );
}

function TabelaSemanas({ itens, id }: { itens: Semana[]; id: string }) {
  return (
    <table className="w-full text-sm" data-testid={id}>
      <thead><tr style={sub}><th className="text-left">Semana de entrada</th><th className="text-right">Leads</th><th className="text-right">Matrículas</th><th className="text-right">Taxa</th></tr></thead>
      <tbody>{itens.map((s) => (
        <tr key={s.semana}><td>{s.semana}</td><td className="text-right">{s.leads}</td><td className="text-right">{s.matriculas}</td><td className="text-right">{pct(s.taxa)}</td></tr>
      ))}</tbody>
    </table>
  );
}

function AbaFunil() {
  const q = useQuery({ queryKey: ["camp-midia", "funil"], queryFn: () => api<Funil & { ok: boolean }>("/api/campanhas-midia/funil") });
  if (q.isError) return <Erro e={q.error} />;
  const d = q.data;
  if (!d) return <p style={sub}>Carregando…</p>;
  return (
    <div className="flex flex-col gap-4">
      <Secao titulo="Etapas (todos os leads, perdidos inclusive)">
        <table className="w-full text-sm">
          <thead><tr style={sub}><th className="text-left">Etapa</th><th className="text-right">Leads</th><th className="text-right">Da etapa anterior</th></tr></thead>
          <tbody>{d.etapas.map((e) => (
            <tr key={e.etapa} data-testid={`etapa-${e.etapa}`}>
              <td>{ROTULO_ETAPA[e.etapa] ?? e.etapa}</td>
              <td className="text-right">{e.disponivel ? e.total : "Indisponível"}</td>
              <td className="text-right">{e.disponivel ? pct(e.taxa_desde_anterior) : "—"}</td>
            </tr>
          ))}</tbody>
        </table>
      </Secao>
      <Secao titulo="Mediana de dias entre etapas">
        {Object.keys(d.mediana_dias_entre_etapas).length ? (
          <ul className="text-sm">{Object.entries(d.mediana_dias_entre_etapas).map(([k, v]) => <li key={k}>{ROTULO_MEDIANA[k] ?? k}: {v} dias</li>)}</ul>
        ) : <p className="text-sm" style={sub}>Sem dados.</p>}
      </Secao>
      <Secao titulo="Motivos de perda por etapa e origem">
        <table className="w-full text-sm">
          <thead><tr style={sub}><th className="text-left">Etapa</th><th className="text-left">Origem</th><th className="text-left">Motivo</th><th className="text-right">Leads</th></tr></thead>
          <tbody>{d.motivos_perda.map((m, i) => <tr key={i}><td>{m.etapa}</td><td>{m.origem}</td><td>{m.motivo}</td><td className="text-right">{m.total}</td></tr>)}</tbody>
        </table>
      </Secao>
      <Secao titulo="Lead → matrícula por semana de entrada">
        <TabelaSemanas itens={d.semanas.maduras} id="semanas-maduras" />
        <h3 className="text-xs font-bold uppercase mt-2" style={sub}>Ainda maturando</h3>
        <p className="text-xs" style={sub}>Semanas que fecharam há menos de 10 dias: a taxa ainda vai subir.</p>
        <TabelaSemanas itens={d.semanas.maturando} id="semanas-maturando" />
      </Secao>
    </div>
  );
}

function TabelaItens({ titulo, itens }: { titulo: string; itens: ItemMidia[] }) {
  return (
    <Secao titulo={titulo}>
      {!itens.length ? <p className="text-sm" style={sub}>Sem dados.</p> : (
        <table className="w-full text-sm">
          <thead><tr style={sub}>
            <th className="text-left">&nbsp;</th><th className="text-right">Leads</th><th className="text-right">Matrículas</th><th className="text-right">Taxa</th>
            <th className="text-right">Leads (maturando)</th><th className="text-right">Matrículas (maturando)</th>
          </tr></thead>
          <tbody>{itens.map((i) => (
            <tr key={i.chave}><td>{i.chave}</td><td className="text-right">{i.maduras.leads}</td><td className="text-right">{i.maduras.matriculas}</td>
              <td className="text-right">{pct(i.maduras.taxa)}</td><td className="text-right">{i.maturando.leads}</td><td className="text-right">{i.maturando.matriculas}</td></tr>
          ))}</tbody>
        </table>
      )}
    </Secao>
  );
}

const DIMENSOES: [string, string][] = [
  ["por_campanha", "por campanha"], ["por_conjunto", "por conjunto"], ["por_anuncio", "por anúncio"], ["por_ref", "por ref"],
  ["por_curso", "por curso"], ["por_modalidade", "por modalidade"],
];

function BlocoMidia({ titulo, dados }: { titulo: string; dados: Record<string, unknown> }) {
  return (
    <div className="flex flex-col gap-3">
      <h2 className="text-base font-bold">{titulo}</h2>
      {DIMENSOES.filter(([k]) => Array.isArray(dados[k])).map(([k, r]) => (
        <TabelaItens key={k} titulo={`${titulo} ${r}`} itens={dados[k] as ItemMidia[]} />
      ))}
    </div>
  );
}

function AbaMidia() {
  const q = useQuery({ queryKey: ["camp-midia", "midia"], queryFn: () => api<Midia & { ok: boolean }>("/api/campanhas-midia/midia") });
  if (q.isError) return <Erro e={q.error} />;
  const d = q.data;
  if (!d) return <p style={sub}>Carregando…</p>;
  return (
    <div className="flex flex-col gap-6">
      <p className="text-xs" style={sub}>Semanas que fecharam há menos de 10 dias ficam nas colunas "maturando", fora da taxa.</p>
      <BlocoMidia titulo="Google" dados={d.google} />
      <BlocoMidia titulo="Meta" dados={d.meta} />
      <div>
        <BlocoMidia titulo="WhatsApp do site" dados={d.whatsapp_site} />
        <p className="text-xs mt-2" style={sub}>
          {d.whatsapp_site.conversas_com_ref} conversas com ref · fonte: {d.whatsapp_site.fonte}. O ref só chega ao lead quando ele vira matrícula.
        </p>
      </div>
    </div>
  );
}

function AbaConferencia() {
  const [dia, setDia] = useState(() => hojeIso());
  const q = useQuery({ queryKey: ["camp-midia", "aceite", dia], queryFn: () => api<Aceite & { ok: boolean }>(`/api/campanhas-midia/aceite?data=${dia}`) });
  return (
    <div className="flex flex-col gap-4">
      <label className="text-xs font-semibold uppercase" style={sub}>
        Dia <input type="date" className="controle ml-2" value={dia} onChange={(e) => setDia(e.target.value)} />
      </label>
      {q.isError ? <Erro e={q.error} /> : !q.data ? <p style={sub}>Carregando…</p> : q.data.itens.map((i) => (
        <Secao key={i.id} titulo={i.titulo}>
          <p className="text-sm">
            <strong>{i.ok === null ? "Sem veredito" : i.ok ? "OK" : "Fora do limite"}</strong>
            {" · "}painel: {i.valor_painel ?? "—"} · referência: {i.valor_referencia ?? "—"}
            {i.diferenca_pct != null && ` · ${i.diferenca_pct}%`} (limite {i.limite_pct}%)
          </p>
          {i.motivo && <p className="text-xs" style={sub}>{i.motivo}</p>}
          <details><summary className="text-xs cursor-pointer" style={sub}>Consulta de conferência</summary><pre className="text-xs whitespace-pre-wrap">{i.sql}</pre></details>
        </Secao>
      ))}
    </div>
  );
}

function Erro({ e }: { e: unknown }) {
  return <p className="text-sm" style={{ color: "var(--negativo)" }}>{e instanceof Error && e.message ? e.message : "Falha ao carregar"}</p>;
}

export function CampanhasMidia() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [aba, setAba] = useState<Aba>("Hoje");
  const abas = ABAS.filter((a) => a !== "Conferência" || admin);
  return (
    <div className="max-w-7xl flex flex-col gap-5">
      <p className="text-sm" style={sub}>Leads, funil e mídia (Google e Meta) a partir do CRM comercial, por negócio.</p>
      <div className="flex gap-2">
        {abas.map((a) => (
          <button key={a} type="button" className={a === aba ? "controle controle-primario" : "controle"} aria-pressed={a === aba} onClick={() => setAba(a)}>{a}</button>
        ))}
      </div>
      {aba === "Hoje" && <AbaHoje />}
      {aba === "Funil" && <AbaFunil />}
      {aba === "Mídia" && <AbaMidia />}
      {aba === "Conferência" && admin && <AbaConferencia />}
    </div>
  );
}
