import { keepPreviousData, useMutation, useQuery } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { api } from "../api";

/**
 * Buscar Lead / Negócio (página `search`). Mesma API e mesmas regras da tela antiga
 * (templates/partials/_search.html + static/js/search.js): CRM em /api/search e planilha
 * em /api/search-xl. A busca só roda ao enviar o formulário (nada a cada tecla).
 */

type Campos = Record<string, string | number | null | undefined>;
interface ResultadoCrm {
  lead_id?: string | number;
  lead_nome?: string;
  lead_cpf?: string;
  lead_telefone?: string;
  lead_email?: string;
  lead_origem?: string;
  lead_cidade?: string;
  lead_estado?: string;
  negocio_id?: string | number;
  negocio_codigo?: string;
  negocio_status?: string;
  negocio_valor?: string | number | null;
  negocio_criado_em?: string | null;
  negocio_movido_em?: string | null;
  etapa_nome?: string;
  etapa_cor?: string;
  pipeline_nome?: string;
  atendente?: string;
  campos_negocio?: Campos;
  campos_lead?: Campos;
}
type ResultadoXl = Record<string, string | undefined> & { _xl_tipo?: string };
interface Snapshot {
  id: number;
  tipo: string;
  filename: string;
  row_count: number;
  uploaded_at: string;
}
interface RespCrm {
  results?: ResultadoCrm[];
  error?: string;
}
interface RespXl {
  results?: ResultadoXl[];
  snapshot?: Snapshot | null;
}
interface RespSnapshots {
  snapshots?: Snapshot[];
}

const ABREV: Record<string, string> = { matriculados: "Matr", inadimplentes: "Inad", concluintes: "Conc" };
const TIPO_NOME: Record<string, string> = { matriculados: "Matriculados", inadimplentes: "Inadimplentes", concluintes: "Concluintes" };
const STATUS_NEGOCIO: Record<string, string> = { won: "Ganho", in_process: "Em andamento", lost: "Perdido" };
const ROTULOS_XL: Record<string, string> = {
  nome: "Nome", cpf: "CPF", rgm: "RGM", curso: "Curso", polo: "Polo",
  serie: "Série", situacao: "Situação", tipo_matricula: "Tipo Matrícula",
  data_mat: "Data Matrícula", email: "Email", email_acad: "Email Acadêmico",
  fone_cel: "Celular", fone_res: "Fone Res.", fone_com: "Fone Com.",
  negocio: "Negócio", empresa: "Empresa", bairro: "Bairro", cidade: "Cidade",
  sexo: "Sexo", data_nasc: "Data Nasc.", ciclo: "Ciclo",
  valor: "Valor", parcela: "Parcela", vencimento: "Vencimento",
  status_financeiro: "Status Financeiro",
  data_conclusao: "Data Conclusão", periodo: "Período",
  modalidade: "Modalidade", instituicao: "Instituição",
};
const TIPOS_FILTRO = [
  ["", "Todos"],
  ["matriculados", "Matriculados"],
  ["inadimplentes", "Inadimplentes"],
  ["concluintes", "Concluintes"],
  ["acesso_ava", "Acesso AVA"],
  ["sem_rematricula", "Sem Rematrícula"],
];

function dataHora(v?: string | null): string | null {
  if (!v) return null;
  if (/^\d{2}\/\d{2}\/\d{4}/.test(v)) return v;
  const d = new Date(v);
  if (Number.isNaN(d.getTime())) return v;
  return `${d.toLocaleDateString("pt-BR")} ${d.toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" })}`;
}

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function Dado({ rotulo, valor }: { rotulo: string; valor?: string | number | null }) {
  return (
    <div>
      <span className="text-xs" style={{ color: "var(--text-muted)" }}>
        {rotulo}
      </span>
      <p className="truncate">{valor ? String(valor) : "—"}</p>
    </div>
  );
}

function Detalhes({ titulo, campos }: { titulo: string; campos: Campos }) {
  const itens = Object.entries(campos);
  if (!itens.length) return null;
  return (
    <details className="mt-3">
      <summary className="text-xs font-bold cursor-pointer select-none" style={{ color: "var(--text-muted)" }}>
        {titulo} ({itens.length})
      </summary>
      <div className="grid grid-cols-2 md:grid-cols-4 gap-x-6 gap-y-2 text-sm mt-2">
        {itens.map(([k, v]) => (
          <Dado key={k} rotulo={k} valor={v} />
        ))}
      </div>
    </details>
  );
}

function CartaoCrm({ r }: { r: ResultadoCrm }) {
  const status = r.negocio_status ?? "";
  return (
    <div className="cartao p-5" data-crm>
      <div className="flex flex-wrap items-start justify-between gap-3 mb-4">
        <div>
          <h3 className="text-base font-bold">{r.lead_nome || "—"}</h3>
          <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>
            Lead: {r.lead_id ?? ""} · Negócio: {r.negocio_codigo || r.negocio_id || ""}
          </p>
        </div>
        <div className="flex gap-2 flex-wrap text-[10px] font-bold">
          <span className="px-2 py-0.5 rounded-full border">{STATUS_NEGOCIO[status] ?? status}</span>
          {r.etapa_nome && (
            <span
              className="px-2 py-0.5 rounded-full border"
              style={r.etapa_cor ? { background: `${r.etapa_cor}15`, color: r.etapa_cor, borderColor: `${r.etapa_cor}40` } : undefined}
            >
              {r.etapa_nome}
            </span>
          )}
          {r.pipeline_nome && <span className="px-2 py-0.5 rounded-full border">{r.pipeline_nome}</span>}
        </div>
      </div>
      <div className="grid grid-cols-2 md:grid-cols-4 gap-x-6 gap-y-2 text-sm">
        <Dado rotulo="CPF" valor={r.lead_cpf} />
        <Dado rotulo="Telefone" valor={r.lead_telefone} />
        <Dado rotulo="Email" valor={r.lead_email} />
        <Dado rotulo="Origem" valor={r.lead_origem} />
        <Dado rotulo="Cidade" valor={r.lead_cidade} />
        <Dado rotulo="Estado" valor={r.lead_estado} />
        <Dado rotulo="Valor" valor={r.negocio_valor ? `R$ ${Number(r.negocio_valor).toLocaleString("pt-BR")}` : null} />
        <Dado rotulo="Atendente" valor={r.atendente} />
        <Dado rotulo="Criado em" valor={dataHora(r.negocio_criado_em)} />
        <Dado rotulo="Última mov." valor={dataHora(r.negocio_movido_em)} />
      </div>
      <Detalhes titulo="Campos do Negócio" campos={r.campos_negocio ?? {}} />
      <Detalhes titulo="Campos do Lead" campos={r.campos_lead ?? {}} />
    </div>
  );
}

function CartaoXl({ r }: { r: ResultadoXl }) {
  return (
    <div className="cartao p-5" data-xl>
      <div className="flex flex-wrap items-start justify-between gap-3 mb-4">
        <div>
          <h3 className="text-base font-bold">{r.nome || "—"}</h3>
          <p className="text-xs mt-0.5" style={{ color: "var(--text-muted)" }}>
            RGM: {r.rgm || "—"} · CPF: {r.cpf || "—"}
          </p>
        </div>
        <div className="flex gap-2 flex-wrap text-[10px] font-bold">
          {r._xl_tipo && <span className="px-2 py-0.5 rounded-full border">{r._xl_tipo}</span>}
          {r.situacao && <span className="px-2 py-0.5 rounded-full border">{r.situacao}</span>}
          {r.tipo_matricula && <span className="px-2 py-0.5 rounded-full border">{r.tipo_matricula}</span>}
        </div>
      </div>
      <div className="grid grid-cols-2 md:grid-cols-4 gap-x-6 gap-y-2 text-sm">
        {Object.entries(ROTULOS_XL).map(([k, rotulo]) => (r[k] ? <Dado key={k} rotulo={rotulo} valor={r[k]} /> : null))}
      </div>
    </div>
  );
}

interface Busca {
  crm: ResultadoCrm[];
  xl: ResultadoXl[];
  snaps: Snapshot[];
  erro: string | null;
}

export function Buscar() {
  const [cpf, setCpf] = useState("");
  const [rgm, setRgm] = useState("");
  const [telefone, setTelefone] = useState("");
  const [tipo, setTipo] = useState("");
  const [snapshot, setSnapshot] = useState("");

  const snaps = useQuery({
    queryKey: ["xl-snapshots", tipo],
    queryFn: () => api<RespSnapshots>(`/api/xl-snapshots${tipo ? `?tipo=${tipo}` : ""}`),
    retry: false,
    placeholderData: keepPreviousData,
  });

  const buscar = useMutation({
    mutationFn: async (): Promise<Busca> => {
      const params = new URLSearchParams();
      params.set("cpf", cpf.trim());
      params.set("rgm", rgm.trim());
      params.set("telefone", telefone.trim());
      const urlsXl: string[] = [];
      if (snapshot || tipo) {
        const p = new URLSearchParams(params);
        if (snapshot) p.set("snapshot_id", snapshot);
        if (tipo) p.set("tipo", tipo);
        urlsXl.push(`/api/search-xl?${p}`);
      } else {
        for (const t of ["matriculados", "inadimplentes", "concluintes"]) {
          const p = new URLSearchParams(params);
          p.set("tipo", t);
          urlsXl.push(`/api/search-xl?${p}`);
        }
      }
      const [crm, ...xls] = await Promise.all([
        api<RespCrm>(`/api/search?${params}`),
        ...urlsXl.map((u) => api<RespXl>(u)),
      ]);
      const xl: ResultadoXl[] = [];
      const usados: Snapshot[] = [];
      for (const dx of xls) {
        if (dx.results?.length) {
          const nome = dx.snapshot ? TIPO_NOME[dx.snapshot.tipo] || dx.snapshot.tipo : "";
          xl.push(...dx.results.map((r) => ({ ...r, _xl_tipo: nome })));
        }
        if (dx.snapshot) usados.push(dx.snapshot);
      }
      return { crm: crm.results ?? [], xl, snaps: usados, erro: crm.error ?? null };
    },
  });

  function aoEnviar(e: FormEvent) {
    e.preventDefault();
    buscar.mutate();
  }

  const d = buscar.data;
  const plural = (n: number) => `(${n} resultado${n > 1 ? "s" : ""})`;
  const vazio = !!d && !d.crm.length && !d.xl.length;

  return (
    <div className="flex flex-col gap-5 max-w-7xl">
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
        Pesquise por CPF, RGM ou telefone.
      </p>
      <form className="cartao p-5 flex flex-wrap gap-4 items-end" onSubmit={aoEnviar}>
        <label className="text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1">CPF</span>
          <input className="controle w-44" placeholder="000.000.000-00" value={cpf} onChange={(e) => setCpf(e.target.value)} />
        </label>
        <label className="text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1">RGM</span>
          <input className="controle w-36" placeholder="12345678" value={rgm} onChange={(e) => setRgm(e.target.value)} />
        </label>
        <label className="text-xs" style={{ color: "var(--text-muted)" }}>
          <span className="block mb-1">Telefone</span>
          <input className="controle w-40" placeholder="11999998888" value={telefone} onChange={(e) => setTelefone(e.target.value)} />
        </label>
        <button type="submit" className="controle controle-primario" disabled={buscar.isPending}>
          Buscar
        </button>
      </form>

      <div className="flex flex-wrap items-center gap-3 text-xs" style={{ color: "var(--text-muted)" }}>
        <label className="flex items-center gap-2">
          Tipo:
          <select
            className="controle"
            value={tipo}
            onChange={(e) => {
              setTipo(e.target.value);
              setSnapshot("");
            }}
          >
            {TIPOS_FILTRO.map(([v, r]) => (
              <option key={v} value={v}>
                {r}
              </option>
            ))}
          </select>
        </label>
        <label className="flex items-center gap-2">
          Snapshot:
          <select className="controle min-w-[200px]" value={snapshot} onChange={(e) => setSnapshot(e.target.value)}>
            <option value="">Mais recente</option>
            {(snaps.data?.snapshots ?? []).map((s) => (
              <option key={s.id} value={s.id}>
                {`[${ABREV[s.tipo] || s.tipo}] ${s.filename} — ${s.uploaded_at} (${s.row_count.toLocaleString("pt-BR")} linhas)`}
              </option>
            ))}
          </select>
        </label>
        {d && d.snaps.length > 0 && (
          <span className="text-[10px]">{d.snaps.map((s) => `${ABREV[s.tipo] || s.tipo}: ${s.row_count} linhas`).join(" | ")}</span>
        )}
      </div>

      {buscar.isPending && (
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Buscando no CRM e na planilha...
        </p>
      )}
      {buscar.isError && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {textoErro(buscar.error)}
        </p>
      )}
      {d?.erro && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {d.erro}
        </p>
      )}
      {vazio && (
        <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
          Nenhum resultado encontrado no CRM nem na planilha.
        </p>
      )}

      {d && d.xl.length > 0 && (
        <section aria-label="Dados da Planilha" className="flex flex-col gap-3">
          <h2 className="text-sm">
            Dados da Planilha <span className="text-[10px] font-normal">{plural(d.xl.length)}</span>
          </h2>
          {d.xl.map((r, i) => (
            <CartaoXl key={i} r={r} />
          ))}
        </section>
      )}
      {d && d.crm.length > 0 && (
        <section aria-label="Dados do CRM" className="flex flex-col gap-4">
          <h2 className="text-sm">
            Dados do CRM <span className="text-[10px] font-normal">{plural(d.crm.length)}</span>
          </h2>
          {d.crm.map((r, i) => (
            <CartaoCrm key={i} r={r} />
          ))}
        </section>
      )}
    </div>
  );
}
