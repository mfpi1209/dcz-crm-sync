import { useEffect, useState, type ReactNode } from "react";
import { Modal, Vazio } from "../bwipo-comercial/Modal";
import { consultorMatches, fmtNumero, type TotalKommo } from "./calculo";

/** Base do Kommo no navegador. A antiga lia do servidor (KOMMO_WEB_URL); aqui vai o endereço padrão, como nas outras telas. */
export const KOMMO_WEB = "https://admamoeduitcombr.kommo.com";
/** O modal de "Total de leads" da antiga usa este outro endereço, fixo. */
export const KOMMO_TOTAL_WEB = "https://eduitbr.kommo.com";

const urlLead = (base: string, id: unknown) => `${base}/leads/detail/${encodeURIComponent(String(id))}`;

const mudo = { color: "var(--text-muted)" } as const;

function LinkLead({ base, id, seta = true }: { base: string; id: unknown; seta?: boolean }) {
  return (
    <a href={urlLead(base, id)} target="_blank" rel="noopener noreferrer" className="underline" style={{ color: "var(--primary)" }} title="Abrir no Kommo">
      {String(id)}
      {seta ? " ↗" : ""}
    </a>
  );
}

/** GET de leitura da antiga: erro de rede, HTTP fora de 2xx ou `ok: false` viram texto. */
async function lerRota<T extends { ok?: boolean; error?: string }>(url: string, semCache: boolean, sinal: AbortSignal): Promise<T> {
  const r = await fetch(url, { ...(semCache ? { cache: "no-store" as const } : {}), signal: sinal });
  if (!r.ok) throw new Error("HTTP " + r.status);
  const j = (await r.json()) as T;
  if (!j.ok) throw new Error(j.error || "Erro desconhecido");
  return j;
}

function useRota<T extends { ok?: boolean; error?: string }>(url: string, semCache: boolean): { dados: T | null; erro: string | null } {
  const [estado, setEstado] = useState<{ dados: T | null; erro: string | null }>({ dados: null, erro: null });
  useEffect(() => {
    const ctrl = new AbortController();
    lerRota<T>(url, semCache, ctrl.signal)
      .then((dados) => setEstado({ dados, erro: null }))
      .catch((e: unknown) => {
        if (ctrl.signal.aborted) return;
        setEstado({ dados: null, erro: e instanceof Error ? e.message : String(e) });
      });
    return () => ctrl.abort();
    // A janela busca uma vez ao abrir; o endereço já leva o período e o consultor do momento do clique.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  return estado;
}

const enc = encodeURIComponent;

// ── detalhe do consultor ──────────────────────────────────────────────────

interface LeadDetalhe {
  rgm?: string;
  nome?: string;
  lead_id?: number | string | null;
  lead_criado?: string;
  data_recebimento?: string | null;
  data_matricula?: string;
  dias_ate_matricula?: number | null;
  ultima_dist?: string | null;
}
interface Detalhe {
  ok?: boolean;
  error?: string;
  do_periodo: LeadDetalhe[];
  fora_periodo: LeadDetalhe[];
}

function TabelaLeads({ lista }: { lista: LeadDetalhe[] }) {
  if (!lista.length) return <p className="px-4 py-2" style={mudo}>Nenhum lead nesta categoria.</p>;
  const validos = lista.filter((l) => typeof l.dias_ate_matricula === "number" && l.dias_ate_matricula >= 0);
  const media = validos.length ? Math.round(validos.reduce((a, l) => a + (l.dias_ate_matricula as number), 0) / validos.length) : null;
  return (
    <div>
      {media !== null && (
        <p className="px-4 pb-1" style={mudo}>
          Tempo médio de fechamento: <strong style={{ color: "var(--destaque)" }}>{media} dias</strong> (desde que o lead chegou ao consultor)
        </p>
      )}
      <div className="overflow-x-auto">
        <table className="tabela-cartao">
          <thead>
            <tr>
              <th className="text-left">RGM</th>
              <th className="text-left">Nome</th>
              <th className="text-left">Lead ID</th>
              <th className="text-left">Criado</th>
              <th className="text-left">Recebido</th>
              <th className="text-left">Matrícula</th>
              <th className="text-center">Dias p/ fechar</th>
              <th className="text-left">Última dist. n8n</th>
            </tr>
          </thead>
          <tbody>
            {lista.map((l, i) => {
              const dias = l.dias_ate_matricula;
              const cor = typeof dias === "number" && dias >= 0 ? (dias <= 7 ? "var(--positivo)" : dias <= 30 ? "var(--aviso)" : "var(--negativo)") : null;
              let recebido: ReactNode;
              if (l.data_recebimento && l.data_recebimento !== l.lead_criado) {
                recebido = (
                  <>
                    <span className="font-semibold" style={{ color: "var(--destaque)" }}>{l.data_recebimento}</span>
                    <span className="block text-[10px]" style={mudo}>transferido</span>
                  </>
                );
              } else if (l.data_recebimento) recebido = l.data_recebimento;
              else recebido = <span style={mudo}>—</span>;
              return (
                <tr key={`${l.rgm}-${l.lead_id}-${i}`}>
                  <td className="font-semibold">{l.rgm || "—"}</td>
                  <td>{l.nome || "—"}</td>
                  <td>{l.lead_id ? <LinkLead base={KOMMO_WEB} id={l.lead_id} /> : "—"}</td>
                  <td style={mudo}>{l.lead_criado || "—"}</td>
                  <td>{recebido}</td>
                  <td>{l.data_matricula || "—"}</td>
                  <td className="text-center">
                    {cor ? <span className="font-semibold" style={{ color: cor }}>{dias}d</span> : <span style={mudo}>—</span>}
                  </td>
                  <td style={mudo}>{l.ultima_dist ? l.ultima_dist : "Nunca dist."}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/** Clique no cartão de um consultor: GET /api/dist-consultor/detalhe-consultor (uma vez, ao abrir). */
export function ModalDetalhe({ nome, ini, fim, onFechar }: { nome: string; ini: string; fim: string; onFechar: () => void }) {
  const { dados, erro } = useRota<Detalhe>(`/api/dist-consultor/detalhe-consultor?consultor=${enc(nome)}&start_date=${enc(ini)}&end_date=${enc(fim)}`, false);
  const total = dados ? dados.do_periodo.length + dados.fora_periodo.length : 0;
  return (
    <Modal titulo={nome} onFechar={onFechar}>
      {erro ? (
        <Vazio erro>Erro: {erro}</Vazio>
      ) : !dados ? (
        <Vazio>Carregando...</Vazio>
      ) : (
        <div className="py-2">
          <p className="px-4 pt-2 pb-1 font-semibold flex items-center gap-2" style={{ color: "var(--positivo)" }}>
            <span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: "var(--positivo)" }} aria-hidden />
            Desta semana — {dados.do_periodo.length} de {total}
          </p>
          <TabelaLeads lista={dados.do_periodo} />
          <p className="px-4 pt-4 pb-1 font-semibold flex items-center gap-2" style={{ color: "var(--aviso)" }}>
            <span className="inline-block w-2.5 h-2.5 rounded-full" style={{ background: "var(--aviso)" }} aria-hidden />
            Lead antigo — {dados.fora_periodo.length} de {total}
          </p>
          <TabelaLeads lista={dados.fora_periodo} />
        </div>
      )}
    </Modal>
  );
}

// ── "Ver lista": sem origem e sem lead no Kommo ───────────────────────────

export type FiltroSemOrigem = "sem_origem" | "sem_lead";

interface AlunoSemOrigem {
  rgm?: string;
  nome?: string;
  polo?: string;
  nivel?: string;
  data_matricula?: string;
  lead_id?: number | string | null;
  lead_criado?: string;
  responsavel?: string;
  origem_kommo?: string;
  motivo?: string;
  periodo?: string;
}
interface RespSemOrigem {
  ok?: boolean;
  error?: string;
  data: AlunoSemOrigem[];
}

const TITULOS: Record<FiltroSemOrigem, string> = {
  sem_origem: "Sem origem preenchida — lead no Kommo (n8n/campo Origem vazio)",
  sem_lead: "Sem lead no Kommo",
};

/** Lead criado (DD/MM/AAAA) dentro do período; sem data nesse formato, conta como dentro. */
function criadoNoPeriodo(r: AlunoSemOrigem, ini: string, fim: string): boolean {
  const m = String(r.lead_criado || "").trim().match(/^(\d{2})\/(\d{2})\/(\d{4})$/);
  if (!m) return true;
  const iso = `${m[3]}-${m[2]}-${m[1]}`;
  return iso >= ini && iso <= fim;
}

/** GET /api/dist-consultor/sem-origem (uma vez, ao abrir), com o consultor escolhido no filtro. */
export function ModalSemOrigem({ filtro, ini, fim, consultor, onFechar }: { filtro: FiltroSemOrigem; ini: string; fim: string; consultor: string; onFechar: () => void }) {
  let url = `/api/dist-consultor/sem-origem?start_date=${enc(ini)}&end_date=${enc(fim)}`;
  if (consultor) url += `&consultor=${enc(consultor)}`;
  const { dados, erro } = useRota<RespSemOrigem>(url, true);

  let corpo: ReactNode;
  if (erro) corpo = <Vazio erro>Erro: {erro}</Vazio>;
  else if (!dados) corpo = <Vazio>Carregando...</Vazio>;
  else {
    let rows = dados.data;
    if (consultor) rows = rows.filter((r) => consultorMatches(r.responsavel, consultor));
    if (!rows.length) corpo = <Vazio>Nenhum lead sem origem encontrado.</Vazio>;
    else {
      const semKommo = rows.filter((r) => r.motivo === "Sem lead no Kommo");
      const semDist = rows.filter((r) => r.motivo !== "Sem lead no Kommo" && r.periodo !== "fora_periodo" && criadoNoPeriodo(r, ini, fim));
      const lista = filtro === "sem_lead" ? semKommo : semDist;
      corpo = (
        <div className="py-2">
          <p className="px-4 py-2 leading-relaxed" style={mudo}>
            {filtro === "sem_origem" ? (
              <>
                Lead no Kommo com responsável, mas <strong>sem origem de marketing identificada</strong> (n8n/Kommo). Mostrando apenas as matrículas da semana; lead antigo fica fora desta lista.
              </>
            ) : (
              <>
                RGMs matriculados no período <strong>sem nenhum lead vinculado no Kommo</strong>.
              </>
            )}
          </p>
          {!lista.length ? (
            <p className="px-4 py-2" style={mudo}>Nenhum.</p>
          ) : (
            <div className="overflow-x-auto">
              <table className="tabela-cartao">
                <thead>
                  <tr>
                    <th className="text-left">RGM</th>
                    <th className="text-left">Nome</th>
                    <th className="text-left">Polo</th>
                    <th className="text-left">Nível</th>
                    <th className="text-left">Dt. matrícula</th>
                    <th className="text-left">Lead Kommo</th>
                    <th className="text-left">Lead criado</th>
                    <th className="text-left">Responsável</th>
                    <th className="text-left">Origem Kommo</th>
                  </tr>
                </thead>
                <tbody>
                  {lista.map((r, i) => (
                    <tr key={`${r.rgm}-${i}`}>
                      <td className="font-semibold">{r.rgm || "—"}</td>
                      <td>{r.nome || "—"}</td>
                      <td className="text-[11px]">{r.polo || "—"}</td>
                      <td className="text-[11px]">{r.nivel || "—"}</td>
                      <td>{r.data_matricula || "—"}</td>
                      <td>{r.lead_id ? <LinkLead base={KOMMO_WEB} id={r.lead_id} /> : <span style={mudo}>—</span>}</td>
                      <td className="text-[11px]" style={mudo}>{r.lead_criado || "—"}</td>
                      <td className="text-[11px]">{r.responsavel || "—"}</td>
                      <td>
                        {r.origem_kommo && r.origem_kommo !== "—" ? (
                          <span className="font-semibold" style={{ color: "var(--destaque)" }}>{r.origem_kommo}</span>
                        ) : (
                          <span style={mudo}>—</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      );
    }
  }
  return (
    <Modal titulo={TITULOS[filtro]} onFechar={onFechar}>
      {corpo}
    </Modal>
  );
}

// ── "Total de leads": Kommo × n8n (usa o que a tela já carregou) ──────────

function dataHora(v: string | null | undefined): string {
  if (!v) return "—";
  const d = new Date(v);
  return isNaN(d.getTime()) ? "—" : d.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
}

export function ModalTotalKommo({ total, onFechar }: { total: TotalKommo; onFechar: () => void }) {
  const lista = Array.isArray(total.so_kommo) ? total.so_kommo : [];
  const Medida = ({ rotulo, valor, cor }: { rotulo: string; valor: number; cor: string }) => (
    <div className="cartao p-3">
      <p className="rotulo">{rotulo}</p>
      <p className="text-2xl font-bold" style={{ color: cor }}>{fmtNumero(valor)}</p>
    </div>
  );
  return (
    <Modal titulo="Total de leads — Kommo vs. n8n" onFechar={onFechar}>
      <div className="p-4 flex flex-col gap-3">
        <div className="grid grid-cols-3 gap-3">
          <Medida rotulo="Total (Kommo + n8n)" valor={total.total} cor="var(--primary)" />
          <Medida rotulo="Distribuídos (n8n)" valor={total.total_distribuidos} cor="var(--positivo)" />
          <Medida rotulo="Só no Kommo" valor={lista.length} cor="var(--aviso)" />
        </div>
        <p style={{ color: "var(--text-secondary)" }}>
          Leads que aparecem no Kommo mas <b>não foram distribuídos</b> pelo n8n no período (pendentes, sem origem ou em pipeline fora do escopo).
        </p>
        {lista.length ? (
          <div className="overflow-auto max-h-[50vh]" style={{ border: "1px solid var(--border)", borderRadius: 8 }}>
            <table className="tabela-cartao">
              <thead>
                <tr>
                  <th className="text-left">Criado em</th>
                  <th className="text-left">Lead</th>
                  <th className="text-right">Pipeline</th>
                </tr>
              </thead>
              <tbody>
                {lista.map((l) => (
                  <tr key={String(l.id)}>
                    <td>{dataHora(l.created_at)}</td>
                    <td>
                      <a href={urlLead(KOMMO_TOTAL_WEB, l.id)} target="_blank" rel="noopener noreferrer" className="underline" style={{ color: "var(--primary)" }}>
                        {l.name || "Lead #" + l.id}
                      </a>
                    </td>
                    <td className="text-right text-[11px]" style={{ color: "var(--text-secondary)" }}>{l.pipeline_id ?? ""}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="text-center py-6" style={{ color: "var(--text-secondary)" }}>Nenhum lead pendente — está tudo distribuído!</p>
        )}
      </div>
    </Modal>
  );
}
