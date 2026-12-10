import { type ReactNode, useState } from "react";
import { Selo } from "../Selo";
import type { Job } from "../tipos";
import { FORMA_CURTA, NOME_MOTOR, ORIGEM, STATUS_JOB, TIPO_LINK, TRATATIVA, anexosLidos, duracao, linkNegocioCrm, linkSeguro, quando, textoCodigo, textoHistorico } from "./formato";
import { LinhaBoletim, ModalBoletim } from "./Boletim";
import { type Acompanhamento, resultadoProva, textoFollowup } from "./prova";
import { type Coluna, Sub, Tabela } from "./Tabela";

export type AcaoJob =
  | "reprocessar" | "cancelar" | "devolver" | "ignorarBloqueio"
  | "naoVinculou" | "desfazerNaoVinculou" | "reescrever" | "arquivar" | "desarquivar" | "tratar";

/** Inscrição terminada: aceita tratativa e arquivamento. */
export const terminado = (j: Job): boolean => !["na_fila", "executando"].includes(j.status);

const COLUNAS_BASE: Coluna[] = [
  { chave: "recebida", titulo: "Recebida" },
  { chave: "candidato", titulo: "Candidato" },
  { chave: "curso", titulo: "Curso e polo" },
  { chave: "forma", titulo: "Forma de ingresso" },
  { chave: "situacao", titulo: "Situação" },
  { chave: "prova", titulo: "Resultado" },
  { chave: "motor", titulo: "Motor" },
];

/** Quais ações cada inscrição aceita (mesmas regras da tela atual). */
export function acoesDoJob(j: Job, admin: boolean): AcaoJob[] {
  const a: AcaoJob[] = [];
  if (["manual", "falhou", "revisao"].includes(j.status) && j.temPayload) a.push("reprocessar");
  if (["na_fila", "manual"].includes(j.status)) a.push("cancelar");
  if (admin && j.origem === "crm1" && j.dealId && !["na_fila", "executando"].includes(j.status)) a.push("devolver");
  // Marcado "não vinculou": reescrever na loja faz o mesmo que o cadeado, então ele sai.
  if (admin && j.naoVinculou) a.push("reescrever");
  else if (admin && temBloqueioDaLoja(j)) a.push("ignorarBloqueio");
  if (terminado(j)) a.push("tratar");
  if (j.arquivado) a.push("desarquivar");
  else if (terminado(j)) a.push("arquivar");
  return a;
}

/** Pedido da loja desta inscrição: o marcado, o do resultado ou o que bloqueou. */
export const pedidoDaLoja = (j: Job): string => j.naoVinculou?.orderId || j.resultado?.orderId || j.bloqueio?.orderId || "";

/** Pode ser marcada "não vinculou ao SIAA": inscrita com pedido, ou recusada por pedido da loja que bloqueou. */
export function podeMarcarNaoVinculou(j: Job): boolean {
  return (j.status === "sucesso" && !!j.resultado?.orderId) || temBloqueioDaLoja(j);
}

/** Recusada por já haver inscrição na forma, com o pedido da loja que bloqueou identificado. */
export function temBloqueioDaLoja(j: Job): boolean {
  return j.status === "recusado" && j.code === "JA_INSCRITO_FORMA" && !!j.bloqueio?.orderId;
}

const ICONE: Record<AcaoJob, { icone: string; titulo: (id: string) => string }> = {
  reprocessar: { icone: "replay", titulo: (id) => `Inscrever ${id} de novo` },
  cancelar: { icone: "close", titulo: (id) => `Cancelar ${id}` },
  devolver: { icone: "undo", titulo: (id) => `Devolver ${id} ao CRM Bwipo` },
  ignorarBloqueio: { icone: "lock_open", titulo: (id) => `Reprocessar ${id} ignorando o pedido da loja` },
  reescrever: { icone: "edit_note", titulo: (id) => `Reescrever ${id} na loja` },
  arquivar: { icone: "archive", titulo: (id) => `Arquivar ${id}` },
  desarquivar: { icone: "unarchive", titulo: (id) => `Desarquivar ${id}` },
  tratar: { icone: "fact_check", titulo: (id) => `Marcar tratativa de ${id}` },
  naoVinculou: { icone: "", titulo: () => "" },
  desfazerNaoVinculou: { icone: "", titulo: () => "" },
};

/** "Resolvido por Ana em 09/12, 18:00. Nota: conferido no SIAA" */
export function textoTratativa(t: NonNullable<Job["tratativa"]>): string {
  const nome = TRATATIVA[t.estado]?.rotulo ?? "Pendente";
  return `${nome}${t.por ? ` por ${t.por}` : ""}${t.em ? ` em ${quando(t.em)}` : ""}${t.nota ? `. Nota: ${t.nota}` : ""}`;
}

function textoMarcacao(n: NonNullable<Job["naoVinculou"]>): string {
  return `Marcada${n.por ? ` por ${n.por}` : ""}${n.em ? ` em ${quando(n.em)}` : ""}${n.motivo ? `. Motivo: ${n.motivo}` : ""}`;
}

function Linha({
  j,
  compacta,
  acomp,
  acoes,
  onBoletim,
}: {
  j: Job;
  compacta: boolean;
  acomp: Acompanhamento;
  acoes?: { admin: boolean; onAcao: (a: AcaoJob, j: Job) => void };
  onBoletim: (id: string) => void;
}) {
  const r = j.resumo ?? {};
  const res = j.resultado ?? {};
  const s = j.code === "ENSAIO_OK" ? { rotulo: "Ensaio OK (sem pedido)", tom: "ok" as const } : (STATUS_JOB[j.status] ?? { rotulo: j.status, tom: "neutro" as const });
  const polo = res.polo || r.polo || "";
  const poloTitulo = res.polo && r.polo && res.polo !== r.polo ? `Pedido: ${r.polo} · usado: ${res.polo}` : polo;
  const pct = Math.max(0, Math.min(100, Number(j.progresso?.pct) || 0));
  const rp = resultadoProva(j, acomp);
  const fu = textoFollowup(acomp.porJob[j.id]?.situacao);
  const link = linkSeguro(res.linkAluno);
  let motor: ReactNode = j.engine ? (NOME_MOTOR[j.engine] ?? j.engine) : "—";
  if (j.failoverUsado) motor = <>{motor}<Sub>após contingência</Sub></>;

  return (
    <tr>
      <td className="whitespace-nowrap tabular-nums">
        {quando(j.criadoEm)}
        <Sub>
          {`${j.id}`}
          {(j.tentativa ?? 1) > 1 && (
            <span title={textoHistorico(j.historico) || undefined}>{` · tentativa ${j.tentativa}`}</span>
          )}
          {", via "}
          {j.origem === "crm1" && linkNegocioCrm(j.dealId) ? (
            <a
              href={linkNegocioCrm(j.dealId)!}
              target="_blank"
              rel="noopener noreferrer"
              className="underline inline-flex items-center gap-0.5"
              title="Abrir o negócio no CRM Bwipo"
              aria-label={`Abrir o negócio de ${j.id} no CRM Bwipo`}
            >
              CRM Bwipo
              <span className="material-symbols-outlined" aria-hidden style={{ fontSize: 12 }}>open_in_new</span>
            </a>
          ) : (
            (j.origem && ORIGEM[j.origem]) || j.origem || "—"
          )}
        </Sub>
      </td>
      <td>
        {r.primeiroNome || "—"}
        {r.cpf && <Sub>{r.cpf}</Sub>}
      </td>
      <td>
        {r.curso || "—"}
        {polo && (
          <span
            title={poloTitulo}
            className="mt-1 block w-fit max-w-[220px] truncate whitespace-nowrap rounded-md px-1.5 py-0.5 text-[0.68rem] font-semibold"
            style={{ background: "var(--insa-neutral-bg)", color: "var(--insa-neutral)" }}
          >
            {polo}
          </span>
        )}
        {j.naoVinculou && (
          <span className="mt-1 block w-fit">
            <Selo tom="atencao" title={textoMarcacao(j.naoVinculou)}>Não vinculou ao SIAA</Selo>
          </span>
        )}
        {acoes?.admin && (podeMarcarNaoVinculou(j) || j.naoVinculou) && (
          <label className="mt-1 flex w-fit flex-col gap-0.5 text-[0.68rem] font-semibold" style={{ color: "var(--text-muted)" }}>
            Vínculo SIAA
            <select
              className="controle !py-0.5 !text-xs"
              aria-label={`Vínculo SIAA de ${j.id}`}
              value={j.naoVinculou ? "nao" : "vinculou"}
              onChange={(e) => {
                if (e.target.value === "nao" && !j.naoVinculou) acoes.onAcao("naoVinculou", j);
                if (e.target.value === "desfazer") acoes.onAcao("desfazerNaoVinculou", j);
              }}
            >
              {j.naoVinculou ? (
                <>
                  <option value="nao">Não vinculou ao SIAA</option>
                  <option value="desfazer">Desfazer marcação</option>
                </>
              ) : (
                <>
                  <option value="vinculou">Vinculou (padrão)</option>
                  <option value="nao">Não vinculou ao SIAA</option>
                </>
              )}
            </select>
          </label>
        )}
      </td>
      <td>{FORMA_CURTA[r.forma ?? ""] || r.forma || "—"}</td>
      <td>
        <Selo tom={s.tom}>{s.rotulo}</Selo>
        {j.tratativa && TRATATIVA[j.tratativa.estado] && (
          <span className="mt-1 block w-fit">
            <Selo tom={TRATATIVA[j.tratativa.estado].tom} title={textoTratativa(j.tratativa)}>
              {TRATATIVA[j.tratativa.estado].rotulo}
            </Selo>
          </span>
        )}
        {j.modo === "ensaio" && j.code !== "ENSAIO_OK" && <Sub>ensaio</Sub>}
        {j.status === "executando" && j.progresso && (
          <>
            <div
              role="progressbar"
              aria-valuemin={0}
              aria-valuemax={100}
              aria-valuenow={pct}
              aria-label={`Andamento: ${pct}%`}
              className="mt-1 h-1.5 w-24 rounded-full overflow-hidden"
              style={{ background: "var(--insa-neutral-bg)" }}
            >
              <span className="block h-full" style={{ width: `${pct}%`, background: "var(--insa-info)" }} />
            </div>
            <Sub>{`${pct}% · ${j.progresso.etapa || ""}`}</Sub>
          </>
        )}
        {temBloqueioDaLoja(j) && (
          <Sub>{`Bloqueado pelo pedido ${j.bloqueio?.orderId} da loja${j.bloqueio?.inscricaoSIAA ? ` · SIAA ${j.bloqueio.inscricaoSIAA}` : ""}`}</Sub>
        )}
        <LinhaBoletim j={j} />
        {j.code && j.status !== "sucesso" && j.code !== "ENSAIO_OK" && (
          <Sub>
            <span title={j.code}>{`${textoCodigo(j.code)}${j.boletimTentativa ? ` · ${anexosLidos(j.boletimTentativa.anexosLidos)}` : ""}`}</span>
          </Sub>
        )}
      </td>
      <td>
        {rp ? (
          <>
            <Selo tom={rp[0]}>{rp[1]}</Selo>
            {rp[2] && <Sub>{rp[2]}</Sub>}
            {fu && <Sub>{fu}</Sub>}
          </>
        ) : (
          <span style={{ color: "var(--text-muted)" }}>—</span>
        )}
      </td>
      <td>{motor}</td>
      {!compacta && (
        <>
          <td className="tabular-nums">
            {res.inscricaoSIAA || res.numeroInscricao || "—"}
            {link && (
              <Sub>
                <a href={link} target="_blank" rel="noopener noreferrer" className="underline" style={{ color: "var(--primary)" }}>
                  {(res.linkTipo && TIPO_LINK[res.linkTipo]) || "Link do aluno"}
                </a>
              </Sub>
            )}
          </td>
          <td className="tabular-nums">{duracao(j.ms)}</td>
        </>
      )}
      {acoes && (
        <td className="sticky right-0" style={{ background: "var(--bg-card)" }}>
          <div className="flex gap-1 justify-end">
            {j.boletim && (
              <button type="button" className="controle !px-0 w-9 justify-center" title={`Ver boletim de ${j.id}`} aria-label={`Ver boletim de ${j.id}`} onClick={() => onBoletim(j.id)}>
                <span className="material-symbols-outlined" aria-hidden>description</span>
              </button>
            )}
            {acoesDoJob(j, acoes.admin).map((a) => (
              <button
                key={a}
                type="button"
                className="controle !px-0 w-9 justify-center"
                title={ICONE[a].titulo(j.id)}
                aria-label={ICONE[a].titulo(j.id)}
                style={a === "reprocessar" && j.status === "revisao" ? { color: "var(--insa-err)", borderColor: "var(--insa-err)" } : undefined}
                onClick={() => acoes.onAcao(a, j)}
              >
                <span className="material-symbols-outlined" aria-hidden>{ICONE[a].icone}</span>
              </button>
            ))}
          </div>
        </td>
      )}
    </tr>
  );
}

/** "1–20 de 57" e Anterior / Próxima. */
export function Paginacao({ atual, paginas, total, porPagina, onIr }: { atual: number; paginas: number; total: number; porPagina: number; onIr: (p: number) => void }) {
  const ini = (atual - 1) * porPagina + 1;
  const fim = Math.min(atual * porPagina, total);
  return (
    <nav className="flex items-center justify-between gap-2 flex-wrap pt-2" aria-label="Páginas das inscrições">
      <span className="text-sm" style={{ color: "var(--text-secondary)" }} aria-live="polite">
        {ini}–{fim} de {total}
      </span>
      <div className="flex items-center gap-2">
        <button type="button" className="controle" disabled={atual <= 1} onClick={() => onIr(atual - 1)}>
          Anterior
        </button>
        <span className="text-sm" style={{ color: "var(--text-muted)" }}>
          Página {atual} de {paginas}
        </span>
        <button type="button" className="controle" disabled={atual >= paginas} onClick={() => onIr(atual + 1)}>
          Próxima
        </button>
      </div>
    </nav>
  );
}

/** Tabela de inscrições da Visão geral (compacta) e da Fila (completa, com ações). */
export function TabelaJobs({
  jobs,
  compacta = false,
  acomp,
  acoes,
  carregando,
  erro,
  vazio = "Nenhuma inscrição por aqui ainda. Elas aparecem quando a regra do CRM Bwipo dispara.",
  porPagina = 20,
}: {
  jobs: Job[];
  compacta?: boolean;
  acomp: Acompanhamento;
  acoes?: { admin: boolean; onAcao: (a: AcaoJob, j: Job) => void };
  carregando?: boolean;
  erro?: string | null;
  vazio?: string;
  /** Linhas por página; a paginação só aparece com mais de uma página. */
  porPagina?: number;
}) {
  const [boletim, setBoletim] = useState<string | null>(null);
  const [pagina, setPagina] = useState(1);
  const paginas = Math.max(1, Math.ceil(jobs.length / porPagina));
  const atual = Math.min(pagina, paginas);
  const visiveis = jobs.slice((atual - 1) * porPagina, atual * porPagina);
  const colunas: Coluna[] = [...COLUNAS_BASE];
  if (!compacta) colunas.push({ chave: "siaa", titulo: "Nº SIAA" }, { chave: "duracao", titulo: "Duração" });
  if (acoes) colunas.push({ chave: "acoes", titulo: "", rotuloSr: "Ações", fixa: true });
  return (
    <>
      <Tabela legenda="Inscrições" colunas={colunas} vazio={vazio} carregando={carregando} erro={erro}>
        {visiveis.map((j) => (
          <Linha key={j.id} j={j} compacta={compacta} acomp={acomp} acoes={acoes} onBoletim={setBoletim} />
        ))}
      </Tabela>
      {paginas > 1 && <Paginacao atual={atual} paginas={paginas} total={jobs.length} porPagina={porPagina} onIr={setPagina} />}
      {boletim && <ModalBoletim id={boletim} onFechar={() => setBoletim(null)} />}
    </>
  );
}
