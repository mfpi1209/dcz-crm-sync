import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import {
  Abas, Aviso, B, Cartao, type CampoForm, centavos, emReais, Formulario, type Livre, pedirMotivo, req, Selo, Tabela, textoErro, useEnvio,
  valorMetrica,
  nomeMetrica, ComoUsar,
} from "./financeiro/comum";
import { TUTORIAL_FINANCEIRO } from "./financeiro/tutoriais";

/**
 * Financeiro (página `financeiro`, etapas 1 a 4): regras de comissão, calendário, custos,
 * importação do relatório de repasse, pendências, repasses/conciliação, cobertura e métricas.
 * Mesmas rotas de routes/financeiro.py. O servidor confere cada subpermissão
 * (financeiro_consultar|importar|conciliar|regras|reprocessar); a tela só esconde o que não pode.
 * Comissão apurada, reportada e repasse confirmado ficam separados; ausente = desconhecido.
 */

type Aba = "config" | "importacao" | "pendencias" | "repasses" | "cobertura" | "metricas";
type Msg = { texto: string; tom: "ok" | "bad" | "warn" } | null;
type Perm = Record<string, boolean>;

const ABAS: [Aba, string][] = [
  ["config", "Configurações"], ["importacao", "Importação"], ["pendencias", "Pendências"],
  ["repasses", "Repasses e conciliação"], ["cobertura", "Cobertura"], ["metricas", "Métricas"],
];

const tomStatus = (s: string): "ok" | "warn" | "bad" | "neutral" =>
  ({ publicada: "ok", completo: "ok", confirmado: "ok", previa: "warn", rascunho: "warn", parcial: "warn", informado: "warn", erro: "bad", ausente: "bad" } as Record<string, "ok" | "warn" | "bad">)[s] || "neutral";

export function Financeiro() {
  const status = useQuery({ queryKey: ["financeiro", "status"], queryFn: () => req(`${B}/status`) });
  const [aba, setAba] = useState<Aba>("config");
  const [msg, setMsg] = useState<Msg>(null);
  const avisar = (texto: string, tom: "ok" | "bad" | "warn" = "ok") => setMsg({ texto, tom });
  const perm: Perm = status.data?.permissoes || {};

  return (
    <div className="max-w-7xl mx-auto flex flex-col gap-5">
      <header>
        <h1 className="text-2xl font-bold">Financeiro</h1>
        <p className="text-sm" style={{ color: "var(--text-muted)" }}>
          Comissão apurada, comissão reportada e repasse confirmado ficam separados. Dado ausente aparece como desconhecido, nunca como zero.
        </p>
      </header>
      {status.isError && <Aviso tom="bad">{textoErro(status.error)}</Aviso>}
      {status.data && !status.data.instalado && (
        <Aviso>O módulo financeiro ainda não foi instalado neste banco (FINANCEIRO_ENABLED=1 ou instalação pelo admin).</Aviso>
      )}
      {msg && <Aviso tom={msg.tom}>{msg.texto}</Aviso>}
      {status.data?.instalado && (
        <>
          <Abas abas={ABAS} atual={aba} aoTrocar={(a) => { setAba(a); setMsg(null); }} rotulo="Seções do financeiro" />
          <ComoUsar pagina={TUTORIAL_FINANCEIRO} aba={aba} nomeAba={ABAS.find(([k]) => k === aba)?.[1]} />
          {aba === "config" && <Configuracoes perm={perm} parametros={status.data.parametros || {}} avisar={avisar} recarregarStatus={() => status.refetch()} />}
          {aba === "importacao" && <Importacao perm={perm} avisar={avisar} />}
          {aba === "pendencias" && <Pendencias perm={perm} avisar={avisar} />}
          {aba === "repasses" && <Repasses perm={perm} avisar={avisar} />}
          {aba === "cobertura" && <Cobertura perm={perm} avisar={avisar} />}
          {aba === "metricas" && <Metricas perm={perm} avisar={avisar} />}
        </>
      )}
    </div>
  );
}

export type PropsAba = { perm: Perm; avisar: (t: string, tom?: "ok" | "bad" | "warn") => void };

const S1 = "1. A regra", S2 = "2. Quando vale", S3 = "3. Para quais pagamentos (em branco = todos)", S4 = "4. Desempate e registro";
const CAMPOS_REGRA: CampoForm[] = [
  { secao: S1, nome: "nome", rotulo: "Nome", obrigatorio: true, dica: "ex.: EAD 30%" },
  { secao: S1, nome: "percentual", rotulo: "Comissão da Eduit (%)", tipo: "number", passo: "0.01", obrigatorio: true, dica: "30" },
  { secao: S1, nome: "chave", rotulo: "Chave da regra", dica: "vazio = regra nova",
    ajuda: "Para nova versão de uma regra que já existe, use o botão Nova versão na tabela." },
  { secao: S2, nome: "vigencia_desde_sempre", rotulo: "Vale desde sempre?", opcoes: [["", "não, a partir de uma data"], ["1", "sim, sem data de início"]] },
  { secao: S2, nome: "vigencia_inicio", rotulo: "A partir de", tipo: "date" },
  { secao: S2, nome: "vigencia_fim", rotulo: "Até (opcional)", tipo: "date", ajuda: "Em branco = sem data para acabar." },
  { secao: S2, nome: "criterio_temporal", rotulo: "Qual data conta", opcoes: [["pagamento", "data do pagamento do aluno"], ["competencia", "mês de competência"]] },
  { secao: S3, nome: "e_categoria_comissao", rotulo: "Categoria no relatório", dica: "Padrão; POLO DE OFERTA",
    ajuda: "Como aparece na Descrição Comissão do relatório. Várias: separe com ;" },
  { secao: S3, nome: "rubricas", rotulo: "Tipos de cobrança", dica: "* (todas)", ajuda: "ex.: MENSALIDADE, MATRICULA. * = todas." },
  { secao: S3, nome: "e_instituicao_codigo", rotulo: "Instituição (código)", dica: "ex.: 18" },
  { secao: S3, nome: "e_nivel", rotulo: "Nível" },
  { secao: S3, nome: "e_modalidade", rotulo: "Modalidade" },
  { secao: S3, nome: "e_curso", rotulo: "Curso" },
  { secao: S3, nome: "e_polo", rotulo: "Polo" },
  { secao: S4, nome: "excecao", rotulo: "É exceção?", opcoes: [["", "não"], ["1", "sim (passa na frente)"]] },
  { secao: S4, nome: "prioridade", rotulo: "Prioridade", tipo: "number", padrao: "0", ajuda: "Maior ganha quando duas regras servem." },
  { secao: S4, nome: "motivo", rotulo: "Motivo da mudança", ajuda: "Fica registrado no histórico." },
];
const NOME_ESCOPO: Record<string, string> = {
  categoria_comissao: "Categoria", instituicao_codigo: "Instituição", nivel: "Nível", modalidade: "Modalidade", curso: "Curso", polo: "Polo",
};
const dataBr = (s?: string | null) => (s ? String(s).slice(0, 10).split("-").reverse().join("/") : "");
const pct = (v: unknown) => `${Number(v).toLocaleString("pt-BR", { maximumFractionDigits: 2 })}%`;

function EscopoRegra({ r }: { r: Livre }) {
  const itens = Object.entries((r.escopo || {}) as Record<string, string | string[]>);
  const rub = (r.rubricas || []) as string[];
  return (
    <div className="flex flex-col gap-1">
      {itens.length === 0 && <span style={{ color: "var(--text-muted)" }}>todos os pagamentos</span>}
      {itens.map(([k, v]) => (
        <div key={k} className="flex flex-wrap items-center gap-1">
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>{NOME_ESCOPO[k] || k}:</span>
          {(Array.isArray(v) ? v : [v]).map((x) => <Selo key={x} tom="neutral">{x}</Selo>)}
        </div>
      ))}
      <span className="text-xs" style={{ color: "var(--text-muted)" }}>
        Cobranças: {rub.length === 0 ? "não configurado" : rub.includes("*") ? "todas" : rub.join(", ")}
        {r.criterio_temporal === "competencia" ? " · conta o mês de competência" : ""}
        {r.excecao ? " · exceção" : ""}{Number(r.prioridade) ? ` · prioridade ${r.prioridade}` : ""}
      </span>
    </div>
  );
}
const camposTurma = (turmas: Livre[]): CampoForm[] => [
  { nome: "chave", rotulo: "Turma", obrigatorio: true,
    opcoes: [["", "escolha"], ...turmas.map((t) => [String(t.chave), `${t.codigo_turma} (${t.nivel})`] as [string, string])] },
  { nome: "primeiro_pagamento", rotulo: "Data do 1º pagamento", tipo: "date", obrigatorio: true },
  { nome: "periodicidade", rotulo: "Periodicidade", opcoes: [["mensal", "mensal"], ["semestral", "semestral"]] },
  { nome: "motivo", rotulo: "Motivo (obrigatório)", obrigatorio: true },
];
/** 1º pagamento da turma, com edição na própria linha. */
function PrimeiroPagamento({ t, pode, ocupado, salvar }: {
  t: Livre; pode: boolean; ocupado: boolean; salvar: (data: string) => void;
}) {
  const [editando, setEditando] = useState(false);
  const [valor, setValor] = useState("");
  const atual = t.primeiro_pagamento ? dataBr(t.primeiro_pagamento)
    : t.primeira_competencia ? `mês ${String(t.primeira_competencia).slice(5, 7)}/${String(t.primeira_competencia).slice(0, 4)}` : null;
  if (editando) return (
    <span className="flex items-center gap-2">
      <input type="date" aria-label={`Data do 1º pagamento de ${t.codigo_turma}`} value={valor} onChange={(e) => setValor(e.target.value)} />
      <button type="button" className="controle" disabled={ocupado || !valor} onClick={() => { salvar(valor); setEditando(false); }}>Salvar</button>
      <button type="button" className="controle" onClick={() => setEditando(false)}>Cancelar</button>
    </span>
  );
  return (
    <span className="flex items-center gap-2">
      {atual ?? <Selo tom="warn">não informado</Selo>}
      {pode && <button type="button" className="controle" disabled={ocupado} aria-label={`Editar 1º pagamento de ${t.codigo_turma}`}
        onClick={() => { setValor(t.primeiro_pagamento ? String(t.primeiro_pagamento).slice(0, 10) : ""); setEditando(true); }}>Editar</button>}
    </span>
  );
}
/** Corrige valor/competência de um custo: o antigo fica inativo e entra o corrigido (auditado). */
function EditarCusto({ c, ocupado, salvar, desativar }: {
  c: Livre; ocupado: boolean; salvar: (valor: string, competencia: string) => void; desativar: () => void;
}) {
  const [editando, setEditando] = useState(false);
  const [valor, setValor] = useState("");
  const [comp, setComp] = useState("");
  const midiaMes = c.fonte === "midia_mensal";
  if (editando) return (
    <span className="flex flex-wrap items-center gap-2">
      {!midiaMes && <input type="month" aria-label={`Competência do custo ${c.id}`} value={comp} onChange={(e) => setComp(e.target.value)} />}
      <input inputMode="decimal" aria-label={`Valor do custo ${c.id}`} value={valor} onChange={(e) => setValor(e.target.value)} style={{ width: "8rem" }} />
      <button type="button" className="controle" disabled={ocupado || !valor.trim()} onClick={() => { salvar(valor, comp); setEditando(false); }}>Salvar</button>
      <button type="button" className="controle" onClick={() => setEditando(false)}>Cancelar</button>
    </span>
  );
  return (
    <span className="flex gap-1">
      <button type="button" className="controle" disabled={ocupado} aria-label={`Editar custo ${c.id}`} onClick={() => {
        setValor(emReais(c.valor_centavos)?.toFixed(2).replace(".", ",") ?? "");
        setComp(String(c.competencia).slice(0, 7));
        setEditando(true);
      }}>Editar</button>
      <button type="button" className="controle" disabled={ocupado} onClick={desativar}>Desativar</button>
    </span>
  );
}
const CAMPOS_CUSTO: CampoForm[] = [
  { nome: "competencia", rotulo: "Competência", tipo: "month", obrigatorio: true },
  { nome: "data", rotulo: "Data", tipo: "date" },
  { nome: "classe", rotulo: "Classe", opcoes: [["midia_google", "Mídia Google"], ["midia_meta", "Mídia Meta"], ["midia_outros", "Mídia outros"],
    ["equipe_comercial", "Equipe comercial"], ["comissao_captacao", "Comissão interna de captação"], ["ferramentas", "Ferramentas"],
    ["atendimento_pos_venda", "Atendimento pós-venda"], ["outros", "Outros"]] },
  { nome: "natureza", rotulo: "Natureza", opcoes: [["aquisicao_direto", "Aquisição direto"], ["aquisicao_indireto", "Aquisição indireto"],
    ["recorrente", "Recorrente (manutenção)"], ["outros", "Outros"]] },
  { nome: "valor", rotulo: "Valor (R$)", obrigatorio: true },
  { nome: "canal", rotulo: "Canal" },
  { nome: "campanha", rotulo: "Campanha" },
  { nome: "rateio_metodo", rotulo: "Rateio", opcoes: ["nenhum", "matriculas_validas", "canal", "polo", "modalidade", "manual"].map((v) => [v, v]) },
  { nome: "descricao", rotulo: "Descrição" },
];

/** so: "custos" = só gasto de mídia e custos (área Receitas e despesas); "config" = o resto (Administração). */
export function Configuracoes({ perm, parametros, avisar, recarregarStatus, so }: PropsAba & { parametros: Livre; recarregarStatus: () => void; so?: "custos" | "config" }) {
  const formMidia = useRef<HTMLDivElement | null>(null);
  const q = useQuery({
    queryKey: ["financeiro", "config"],
    queryFn: async () => {
      const [rg, tu, cu] = await Promise.all([req(`${B}/regras`), req(`${B}/turmas`), req(`${B}/custos`)]);
      return { regras: rg.data as Livre[], turmas: tu.data as Livre[], custos: cu.data as Livre[] };
    },
  });
  const enviar = useEnvio(avisar);
  const [ocupado, setOcupado] = useState(false);
  const rodar = async (fn: () => Promise<unknown>, ok?: string) => {
    setOcupado(true);
    const deu = await enviar(fn, ok);
    setOcupado(false);
    if (deu) q.refetch();
    return deu;
  };
  const comMotivo = (fn: (m: string) => Promise<unknown>, ok?: string, texto?: string) => {
    const m = pedirMotivo(texto);
    if (!m) return avisar("Operação cancelada: motivo obrigatório.", "warn");
    rodar(() => fn(m), ok);
  };

  const formRegra = useRef<HTMLDetailsElement>(null);
  /** Abre o formulário já com a chave da regra: o rascunho salvo vira a próxima versão dela. */
  function novaVersao(chave: string) {
    const el = formRegra.current;
    if (!el) return;
    el.open = true;
    const campo = el.querySelector<HTMLInputElement>('input[name="chave"]');
    if (campo) campo.value = chave;
    el.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  async function simular(id: number) {
    try {
      const s = (await req(`${B}/regras/${id}/simular`, undefined, "POST")).data;
      avisar(`${s.erros.length ? `Bloqueios: ${s.erros.join(" ")} · ` : ""}Pagamentos que passam a usar esta regra: ${s.pagamentos_afetados} · `
        + `lançamentos que mudam: ${s.lancamentos_que_mudam} · ficam sem regra: ${s.ficam_sem_regra} · `
        + `apurado ${centavos(s.apurado_atual_centavos)} → ${centavos(s.apurado_simulado_centavos)}`, s.erros.length ? "warn" : "ok");
    } catch (e) { avisar(textoErro(e), "bad"); }
  }

  if (q.isError) return <Aviso tom="bad">{textoErro(q.error)}</Aviso>;
  const d = q.data;
  return (
    <div className="flex flex-col gap-5">
      {so !== "custos" && <>
      <Cartao titulo="Regras de comissão" nota="Quanto a Eduit ganha de cada pagamento. Toda regra nasce como rascunho: Simule para ver o impacto e só então Publique.">
        <Tabela linhas={d?.regras || []} vazio={q.isLoading ? "Carregando…" : "Nenhuma regra."} colunas={[
          ["Regra", (r) => (
            <div className="flex flex-col">
              <b>{r.nome}</b>
              <span className="text-xs" style={{ color: "var(--text-muted)" }}>{r.chave} · versão {r.revisao}</span>
            </div>)],
          ["Comissão", (r) => <b className="text-base">{pct(r.percentual)}</b>],
          ["Vale para", (r) => <EscopoRegra r={r} />],
          ["Período", (r) => (r.vigencia_inicio || r.vigencia_desde_sempre)
            ? (r.vigencia_desde_sempre ? (r.vigencia_fim ? `até ${dataBr(r.vigencia_fim)}` : "sempre")
              : `${dataBr(r.vigencia_inicio)} ${r.vigencia_fim ? `a ${dataBr(r.vigencia_fim)}` : "em diante"}`)
            : <Selo tom="warn">sem período</Selo>],
          ["Status", (r) => <Selo tom={tomStatus(r.status)}>{r.status}</Selo>],
          ["", (r) => !perm.financeiro_regras ? null : (
            <div className="flex flex-wrap gap-1 justify-end">
              {r.status === "rascunho" && <>
                <button type="button" className="controle" onClick={() => simular(r.id)}>Simular</button>
                <button type="button" className="controle controle-primario" onClick={() => comMotivo((m) => req(`${B}/regras/${r.id}/publicar`, { motivo: m }),
                  "Regra publicada. Reprocesse as comissões para aplicar ao histórico.")}>Publicar</button>
              </>}
              {r.status === "publicada" && <>
                <button type="button" className="controle" onClick={() => novaVersao(r.chave)}>Nova versão</button>
                <button type="button" className="controle" onClick={() => comMotivo((m) => req(`${B}/regras/${r.id}/arquivar`, { motivo: m }), "Regra arquivada.")}>Arquivar</button>
              </>}
            </div>
          )],
        ]} />
        {perm.financeiro_regras && (
          <details ref={formRegra} className="mt-2">
            <summary className="cursor-pointer controle inline-flex">+ Nova regra</summary>
            <div className="mt-3">
          <Formulario campos={CAMPOS_REGRA} botao="Salvar rascunho" ocupado={ocupado} aoEnviar={async (v, f) => {
            const escopo: Livre = {};
            const corpo: Livre = {};
            Object.entries(v).forEach(([k, x]) => {
              if (k.startsWith("e_")) {
                const lista = x.split(";").map((s) => s.trim()).filter(Boolean);
                escopo[k.slice(2)] = lista.length > 1 ? lista : lista[0];
              } else corpo[k] = x;
            });
            const ok = await rodar(() => req(`${B}/regras`, {
              ...corpo, escopo, excecao: !!v.excecao, vigencia_desde_sempre: !!v.vigencia_desde_sempre,
              rubricas: (v.rubricas || "").split(",").map((s) => s.trim()).filter(Boolean),
            }), "Rascunho salvo.");
            if (ok) f.reset();
          }} />
            </div>
          </details>
        )}
      </Cartao>

      <Cartao titulo="Calendário acadêmico (turmas do Dashboard Comercial)" nota='As turmas e ciclos são os mesmos do Dashboard Comercial: a matrícula de graduação ou pós entra na turma cuja janela (início → fim da entrada) contém a data de confirmação, de preferência do mesmo nível. Para criar ou mudar datas, edite no Dashboard Comercial e clique em Atualizar turmas. Aqui só se informa a data do 1º pagamento de cada turma: o mês dela é o da parcela 1 e cada parcela seguinte soma um mês.'>
        {perm.financeiro_regras && (
          <div className="flex flex-col gap-3">
            <div>
              <button type="button" className="controle" disabled={ocupado} onClick={async () => {
                let r: Livre | null = null;
                const ok = await rodar(async () => { r = (await req(`${B}/turmas/comercial`, {})).data as Livre; });
                const x = r as Livre | null;
                if (ok && x) avisar(x.aviso ? String(x.aviso) : `${x.turmas} turmas do comercial (${x.criadas} novas, ${x.revisadas} alteradas, ${x.removidas} removidas). ${x.matriculas_vinculadas} matrículas religadas.`, "ok");
              }}>Atualizar turmas do Dashboard Comercial</button>
            </div>
            {(d?.turmas || []).length > 0 && (
              <details>
                <summary className="cursor-pointer text-sm">Informar a data do 1º pagamento de uma turma</summary>
                <div className="mt-2">
                  <Formulario campos={camposTurma(d?.turmas || [])} botao="Salvar" ocupado={ocupado} aoEnviar={async (v, f) => {
                    let impacto: Livre | null = null;
                    const ok = await rodar(async () => { impacto = (await req(`${B}/turmas`, v)).data?.impacto; });
                    if (ok) {
                      f.reset();
                      const i = impacto as Livre | null;
                      avisar(`Turma revisada. ${i?.matriculas_vinculadas ?? 0} matrículas nela: reprocesse para aplicar.`, "ok");
                    }
                  }} />
                </div>
              </details>
            )}
          </div>
        )}
        <Tabela linhas={d?.turmas || []} chave={(t) => String(t.chave)} vazio={q.isLoading ? "Carregando…" : "Nenhuma turma. Clique em Atualizar turmas do Dashboard Comercial."} colunas={[
          ["Ciclo · turma", (t) => t.codigo_turma], ["Nível", (t) => t.nivel],
          ["Entrada", (t) => `${t.inicio_aulas} → ${t.fim_previsto || "?"}`], ["Revisão", (t) => `r${t.revisao}`],
          ["1º pagamento", (t) => <PrimeiroPagamento t={t} pode={!!perm.financeiro_regras} ocupado={ocupado}
            salvar={(data) => comMotivo((motivo) => req(`${B}/turmas`, { chave: t.chave, primeiro_pagamento: data, motivo }),
              "Data do 1º pagamento salva. Reprocesse para aplicar às cobranças.", "Motivo da alteração do 1º pagamento:")} />],
        ]} />
      </Cartao>

      </>}
      {so !== "config" && <>
      <Cartao titulo="Gasto de mídia do mês"
        nota="O total gasto no mês em cada plataforma, como aparece no Google Ads e no Gerenciador de Anúncios do Meta. Deixe em branco a plataforma que não souber (não vira zero). Lançar o mesmo mês de novo substitui o anterior. É isso que libera o CAC de mídia do mês.">
        {perm.financeiro_regras ? (<div ref={formMidia} className="flex flex-col gap-3">
          <SugestaoMidia aoUsar={(mesV, meta) => {
            const set = (n: string, x: string) => { const el = formMidia.current?.querySelector<HTMLInputElement>(`input[name="${n}"]`); if (el) el.value = x; };
            set("competencia", mesV); if (meta) set("meta", meta.replace(".", ","));
          }} />
          <Formulario botao="Lançar gasto do mês" ocupado={ocupado} campos={[
            { nome: "competencia", rotulo: "Mês", tipo: "month", obrigatorio: true },
            { nome: "google", rotulo: "Google Ads (R$)" },
            { nome: "meta", rotulo: "Meta (R$)" },
            { nome: "outros", rotulo: "Outras mídias (R$)" },
          ]} aoEnviar={async (v, f) => {
            if (await rodar(() => req(`${B}/custos/midia-mes`, v), "Gasto de mídia lançado.")) f.reset();
          }} /></div>
        ) : <Aviso tom="warn">Lançar custos exige a permissão de regras do financeiro.</Aviso>}
      </Cartao>

      <Cartao titulo="Custos de aquisição e manutenção">
        {perm.financeiro_regras && (
          <Formulario campos={CAMPOS_CUSTO} botao="Lançar custo" ocupado={ocupado} aoEnviar={async (v, f) => {
            if (await rodar(() => req(`${B}/custos`, v), "Custo lançado.")) f.reset();
          }} />
        )}
        <Tabela linhas={d?.custos || []} vazio={q.isLoading ? "Carregando…" : "Nenhum custo."} colunas={[
          ["Competência", (c) => String(c.competencia).slice(0, 7)], ["Classe", (c) => c.classe], ["Natureza", (c) => c.natureza],
          ["Canal/campanha", (c) => [c.canal, c.campanha].filter(Boolean).join(" · ")], ["Valor", (c) => centavos(c.valor_centavos)],
          ["Rateio", (c) => c.rateio_metodo], ["Fonte", (c) => c.fonte],
          ["", (c) => perm.financeiro_regras ? (
            <EditarCusto c={c} ocupado={ocupado}
              salvar={(valor, competencia) => comMotivo((m) => req(`${B}/custos/${c.id}/editar`, { valor, competencia, motivo: m }),
                "Custo corrigido.", "Motivo da correção do custo:")}
              desativar={() => comMotivo((m) => req(`${B}/custos/${c.id}/desativar`, { motivo: m }), "Custo desativado.")} />
          ) : null],
        ]} />
      </Cartao>

      </>}
      {so !== "custos" && <>
      <Cartao titulo="Parâmetros e bases">
        <ul className="text-sm flex flex-col gap-1">
          {Object.entries(parametros).map(([k, v]) => (
            <li key={k} className="flex flex-wrap items-center gap-2">
              <b>{k}</b>: <code className="text-xs">{JSON.stringify(v)}</code>
              {perm.financeiro_regras && (
                <button type="button" className="controle" onClick={() => {
                  const novo = window.prompt(`Novo valor (JSON) para ${k}:`);
                  if (novo === null) return;
                  let valor: unknown;
                  try { valor = JSON.parse(novo); } catch { return avisar("Valor inválido: use JSON.", "bad"); }
                  comMotivo(async (m) => { await req(`${B}/parametros`, { chave: k, valor, motivo: m }, "PUT"); recarregarStatus(); }, "Parâmetro alterado.");
                }}>alterar</button>
              )}
            </li>
          ))}
        </ul>
        <div className="flex flex-wrap gap-2">
          <button type="button" className="controle" disabled={ocupado} onClick={() => rodar(async () => {
            const r = await req(`${B}/matriculas/sincronizar`, undefined, "POST");
            avisar(`Matrículas: ${JSON.stringify(r.data)}`);
          })}>Sincronizar matrículas (painel)</button>
          <button type="button" className="controle" disabled={ocupado} onClick={() => rodar(async () => {
            const r = await req(`${B}/atribuicao/gerar`, {});
            avisar(`Atribuição: ${JSON.stringify(r.data)}`);
          })}>Gerar atribuição (Bwipo)</button>
          {perm.financeiro_reprocessar !== false && (
            <button type="button" className="controle" disabled={ocupado} onClick={() => comMotivo(async (m) => {
              const r = await req(`${B}/reprocessar/comissoes`, { motivo: m });
              avisar(`Reprocessado: ${JSON.stringify(r.data)}`);
            })}>Reprocessar comissões</button>
          )}
        </div>
      </Cartao>
      </>}
    </div>
  );
}

export function Importacao({ perm, avisar }: PropsAba) {
  const q = useQuery({ queryKey: ["financeiro", "importacoes"], queryFn: async () => (await req(`${B}/importacoes`)).data as Livre[] });
  const andando = (q.data || []).some((i) => ["processando", "publicando"].includes(i.status));
  // Enquanto a prévia/publicação roda em thread no servidor, atualiza a cada 4 s (como a antiga).
  useEffect(() => {
    if (!andando) return;
    const t = setInterval(() => q.refetch(), 4000);
    return () => clearInterval(t);
  }, [andando, q]);
  const enviar = useEnvio(avisar);

  return (
    <div className="grid gap-4">
    <Cartao titulo="Relatório de repasse da instituição"
      nota="Envie o .zip exportado do portal (lê a aba Comissão Detalhado de cada planilha) ou um .xlsx/.csv. A prévia mostra linhas válidas, duplicadas, já importadas e inválidas. Nada é somado antes de publicar; arquivo repetido não altera saldos.">
      {perm.financeiro_importar && (
        <form className="flex flex-wrap items-end gap-3" onSubmit={async (e) => {
          e.preventDefault();
          const f = e.currentTarget;
          if (await enviar(() => req(`${B}/importacoes/previa`, new FormData(f)), "Prévia em processamento.")) { f.reset(); q.refetch(); }
        }}>
          <label className="flex flex-col gap-1"><span className="rotulo">Arquivo</span>
            <input type="file" name="arquivo" accept=".zip,.xlsx,.csv" required className="text-sm" /></label>
          <label className="flex flex-col gap-1"><span className="rotulo">Escopo declarado</span>
            <input name="escopo" className="controle" placeholder="ex.: relatório geral até set/26" /></label>
          <button type="submit" className="controle controle-primario">Gerar prévia</button>
        </form>
      )}
      {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
      <Tabela linhas={q.data || []} vazio={q.isLoading ? "Carregando…" : "Nenhuma importação."} colunas={[
        ["Lote", (i) => `#${i.id}`], ["Arquivo", (i) => i.arquivo_nome],
        ["Status", (i) => <Selo tom={tomStatus(i.status)}>{i.status}</Selo>],
        ["Período (pagamento)", (i) => i.periodo_inicio ? `${i.periodo_inicio} → ${i.periodo_fim}` : ""],
        ["Linhas", (i) => <ResumoLinhas t={i.totais || {}} />],
        ["Resumo", (i) => <ResumoLote t={i.totais || {}} erros={i.erros || []} />],
        ["", (i) => perm.financeiro_importar && i.status === "previa" ? (
          <div className="flex gap-1">
            <button type="button" className="controle controle-primario" onClick={async () => {
              if (!window.confirm("Publicar este lote? Pagamentos novos entram; repetidos são ignorados.")) return;
              if (await enviar(() => req(`${B}/importacoes/${i.id}/publicar`, undefined, "POST"), "Publicação iniciada.")) q.refetch();
            }}>Publicar</button>
            <button type="button" className="controle" onClick={async () => {
              const m = pedirMotivo();
              if (!m) return avisar("Operação cancelada: motivo obrigatório.", "warn");
              if (await enviar(() => req(`${B}/importacoes/${i.id}/descartar`, { motivo: m }), "Lote descartado.")) q.refetch();
            }}>Descartar</button>
          </div>
        ) : null],
      ]} />
    </Cartao>
    {perm.financeiro_importar && <HistoricoMatriculas avisar={avisar} />}
    </div>
  );
}

/** Histórico de matrículas antigas: confere primeiro (nada gravado) e só grava com confirmação e motivo. */
function HistoricoMatriculas({ avisar }: { avisar: PropsAba["avisar"] }) {
  const enviar = useEnvio(avisar);
  const [previa, setPrevia] = useState<Livre | null>(null);
  const form = useRef<HTMLFormElement>(null);
  const mandar = async (confirmar: boolean) => {
    if (!form.current) return;
    const fd = new FormData(form.current);
    if (confirmar) {
      const m = pedirMotivo();
      if (!m) return avisar("Operação cancelada: motivo obrigatório.", "warn");
      fd.set("confirmar", "1");
      fd.set("motivo", m);
    }
    let r: Livre | null = null;
    const ok = await enviar(async () => { r = (await req(`${B}/matriculas/historico`, fd)).data as Livre; },
      confirmar ? "Histórico gravado." : undefined);
    if (ok) setPrevia(r);
  };
  return (
    <Cartao titulo="Histórico de matrículas antigas"
      nota="Para ligar os pagamentos de veteranos (RGM fora do painel do SIAA). Aceita o período que você tiver; não precisa de seis meses completos. Colunas obrigatórias: RGM e DATA MATRICULA; opcionais: INSTITUICAO, SITUACAO, POLO, CURSO, NIVEL, MODALIDADE. Só acrescenta RGM novo: nunca altera matrícula que já está na base.">
      <form ref={form} className="flex flex-wrap items-end gap-3" onSubmit={(e) => { e.preventDefault(); mandar(false); }}>
        <label className="flex flex-col gap-1"><span className="rotulo">Arquivo (.xlsx ou .csv)</span>
          <input type="file" name="arquivo" accept=".xlsx,.csv" required className="text-sm" onChange={() => setPrevia(null)} /></label>
        <button type="submit" className="controle">Conferir</button>
        {previa && previa.gravadas === undefined && Number(previa.novas) > 0 && (
          <button type="button" className="controle controle-primario" onClick={() => mandar(true)}>
            Gravar {n(previa.novas)} matrículas</button>
        )}
      </form>
      {previa && (
        <ul className="mt-3 grid gap-1 text-sm">
          <li>Linhas no arquivo: <strong>{n(previa.linhas)}</strong> · válidas {n(previa.validas)} · repetidas no arquivo {n(previa.repetidas_no_arquivo)}</li>
          <li>Já na base (ficam como estão): {n(previa.ja_na_base)} · <strong>novas: {n(previa.novas)}</strong></li>
          <li>Pagamentos sem matrícula que passam a ter: <strong>{n(previa.pagamentos_sem_matricula_que_ligam)}</strong></li>
          {Object.keys(previa.invalidas || {}).length > 0 && (
            <li style={{ color: "var(--danger)" }}>Inválidas: {Object.entries(previa.invalidas).map(([k, v]) => `${k}: ${n(v)}`).join(" · ")}</li>
          )}
          {previa.gravadas !== undefined && <li><Selo tom="ok">gravadas {n(previa.gravadas)}</Selo> · religados {n(previa.revinculo?.religados)}</li>}
        </ul>
      )}
    </Cartao>
  );
}

const NATUREZA_TXT: Record<string, string> = {
  pagamento: "Pagamentos", cancelamento: "Cancelamentos", baixa_sem_valor: "Baixas sem valor", isencao: "Isenções", estorno: "Estornos",
};
const n = (v: unknown) => Number(v || 0).toLocaleString("pt-BR");
const apagado = { color: "var(--text-muted)" };

/** Linhas do lote: o total e só os contadores que não são zero (inválidas em destaque). */
function ResumoLinhas({ t }: { t: Livre }) {
  if (t.linhas === undefined) return null;
  const partes = ([["válidas", t.validas], ["já importadas", t.ja_importadas], ["duplicadas", t.duplicadas_arquivo]] as [string, number][])
    .filter(([k, v]) => Number(v) > 0 && !(k === "válidas" && v === t.linhas));
  return (
    <div className="flex flex-col gap-0.5 whitespace-nowrap">
      <b className="tabular-nums">{n(t.linhas)} linhas</b>
      {Number(t.linhas) > 0 && t.validas === t.linhas && <span className="text-xs" style={apagado}>todas válidas</span>}
      {partes.map(([k, v]) => <span key={k} className="text-xs tabular-nums" style={apagado}>{n(v)} {k}</span>)}
      {Number(t.invalidas) > 0 && <Selo tom="bad">{n(t.invalidas)} inválidas</Selo>}
    </div>
  );
}

/** Resumo do lote: comissão e valor pago em destaque, conferência do .zip num selo e o detalhe por tipo recolhido. */
function ResumoLote({ t, erros }: { t: Livre; erros: string[] }) {
  const p = t.publicacao;
  const arquivos: Livre[] = t.arquivos || [];
  const confere = arquivos.every((a) => a.confere !== false);
  return (
    <div className="flex flex-col gap-1 min-w-[16rem]">
      {p ? (
        <span>Comissão reportada <b className="tabular-nums">{centavos(p.comissao_reportada)}</b>
          <span className="text-xs" style={apagado}> · {n(p.pagamentos_novos)} novos · {n(p.pendencias)} pendências</span></span>
      ) : t.valor_comissao !== undefined && (
        <span>Comissão <b className="tabular-nums">{centavos(t.valor_comissao)}</b>
          <span className="text-xs" style={apagado}> · pago pelos alunos {centavos(t.valor_pago)}</span></span>
      )}
      <div className="flex flex-wrap gap-1">
        {arquivos.length > 1 && <Selo tom={confere ? "ok" : "warn"}>{arquivos.length} planilhas · {confere ? "totais conferem" : "total diferente"}</Selo>}
        {t.aviso && <Selo tom="warn" titulo={t.aviso}>{t.aviso.length > 70 ? `${t.aviso.slice(0, 70)}…` : t.aviso}</Selo>}
        {erros.length > 0 && <Selo tom="bad">{erros.join("; ")}</Selo>}
      </div>
      {t.por_natureza && (
        <details className="text-xs" style={apagado}>
          <summary className="cursor-pointer">Por tipo de baixa</summary>
          <ul className="mt-1 flex flex-col gap-0.5">
            {Object.entries(t.por_natureza as Livre).map(([k, v]) => (
              <li key={k}>{NATUREZA_TXT[k] || k}: {n(v.linhas)}{Number(v.valor_pago) ? ` · pago ${centavos(v.valor_pago)} · comissão ${centavos(v.valor_comissao)}` : " · sem valor"}</li>
            ))}
          </ul>
        </details>
      )}
    </div>
  );
}

export function Pendencias({ perm, avisar }: PropsAba) {
  const [tipo, setTipo] = useState("");
  const q = useQuery({
    queryKey: ["financeiro", "pendencias", tipo],
    queryFn: async () => (await req(`${B}/pendencias${tipo ? `?tipo=${encodeURIComponent(tipo)}` : ""}`)).data as Livre,
  });
  const enviar = useEnvio(avisar);
  async function resolver(id: number, descartar: boolean) {
    const mid = descartar ? "" : window.prompt("ID da matrícula para vincular (vazio = só registrar a resolução):");
    if (mid === null) return;
    const r = pedirMotivo(descartar ? "Por que descartar?" : "Como foi resolvida?");
    if (!r) return avisar("Operação cancelada: motivo obrigatório.", "warn");
    if (await enviar(() => req(`${B}/pendencias/${id}/resolver`, {
      resolucao: r, acao: descartar ? "descartada" : "resolvida", matricula_id: mid ? Number(mid) : null,
    }), "Pendência atualizada.")) q.refetch();
  }
  return (
    <Cartao titulo="Pendências">
      {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
      <div className="flex flex-wrap gap-2">
        {tipo && <button type="button" className="controle" onClick={() => setTipo("")}>Todas</button>}
        {(q.data?.resumo || []).map((x: Livre) => (
          <button key={`${x.tipo}-${x.status}`} type="button" className={x.tipo === tipo ? "controle controle-primario" : "controle"} onClick={() => setTipo(x.tipo)}>
            {x.tipo} · {x.status}: {x.n}
          </button>
        ))}
      </div>
      <Tabela linhas={(q.data?.itens || []) as Livre[]} vazio={q.isLoading ? "Carregando…" : "Sem pendências."} colunas={[
        ["#", (p) => p.id], ["Tipo", (p) => <Selo tom="warn">{p.tipo}</Selo>], ["RGM / inst.", (p) => `${p.rgm ?? ""} / ${p.instituicao_codigo ?? ""}`],
        ["Pagamento", (p) => p.data_pagamento ? `${p.data_pagamento} · ${centavos(p.valor_recebido_centavos)} · ${p.rubrica ?? ""}` : ""],
        ["Detalhes", (p) => <code className="text-xs" style={{ color: "var(--text-muted)" }}>{JSON.stringify(p.detalhes)}</code>],
        ["", (p) => perm.financeiro_conciliar ? (
          <div className="flex gap-1">
            <button type="button" className="controle" onClick={() => resolver(p.id, false)}>Resolver</button>
            <button type="button" className="controle" onClick={() => resolver(p.id, true)}>Descartar</button>
          </div>
        ) : null],
      ]} />
    </Cartao>
  );
}

export function Repasses({ perm, avisar }: PropsAba) {
  const q = useQuery({
    queryKey: ["financeiro", "repasses"],
    queryFn: async () => {
      const [r, c] = await Promise.all([req(`${B}/repasses`), req(`${B}/conciliacao`)]);
      return { repasses: r.data as Livre[], conciliacao: c.data as Livre[] };
    },
  });
  const enviar = useEnvio(avisar);
  const motivoOu = (t?: string) => {
    const m = pedirMotivo(t);
    if (!m) avisar("Operação cancelada: motivo obrigatório.", "warn");
    return m;
  };
  async function sugerir(id: number) {
    try {
      const s = (await req(`${B}/repasses/${id}/sugestao`)).data;
      if (!s.sugestao.length) return avisar("Nenhum lançamento com saldo no período.", "warn");
      const total = s.sugestao.reduce((a: number, x: Livre) => a + Number(x.valor_centavos), 0);
      if (!window.confirm(`${s.aviso}\nAlocar ${s.sugestao.length} lançamentos (${centavos(total)}). Saldo restante ${centavos(s.saldo_restante)}. Confirmar?`)) return;
      const m = motivoOu();
      if (!m) return;
      if (await enviar(() => req(`${B}/repasses/${id}/alocar`, { itens: s.sugestao, motivo: m }), "Repasse alocado.")) q.refetch();
    } catch (e) { avisar(textoErro(e), "bad"); }
  }
  return (
    <div className="flex flex-col gap-5">
      <Cartao titulo="Repasses recebidos pela Eduit (caixa) — opcional"
        nota="Não é preciso registrar nada aqui: LTV e payback usam a comissão reportada no relatório como estimativa de entrada. Registre um repasse só se quiser conferir o que de fato caiu na conta; o mês com repasse marcado passa a usar o caixa.">
        <details>
        <summary className="cursor-pointer text-sm" style={{ color: "var(--text-muted)" }}>
          Registrar ou ver repasses ({(q.data?.repasses || []).length})
        </summary>
        <div className="mt-3 flex flex-col gap-3">
        {perm.financeiro_conciliar && (
          <Formulario botao="Registrar" campos={[
            { nome: "data_recebimento", rotulo: "Data do recebimento", tipo: "date", obrigatorio: true },
            { nome: "valor", rotulo: "Valor (R$)", obrigatorio: true },
            { nome: "periodo_inicio", rotulo: "Período de referência — início", tipo: "date" },
            { nome: "periodo_fim", rotulo: "— fim", tipo: "date" },
            { nome: "documento", rotulo: "Documento" },
            { nome: "observacao", rotulo: "Observação" },
          ]} aoEnviar={async (v, f) => { if (await enviar(() => req(`${B}/repasses`, v), "Repasse registrado.")) { f.reset(); q.refetch(); } }} />
        )}
        {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
        <Tabela linhas={q.data?.repasses || []} vazio={q.isLoading ? "Carregando…" : "Nenhum repasse."} colunas={[
          ["#", (x) => x.id], ["Recebido em", (x) => x.data_recebimento], ["Valor", (x) => centavos(x.valor_centavos)], ["Alocado", (x) => (
            <span className="flex flex-col">
              <span>{centavos(x.alocado_centavos)}</span>
              {x.situacao === "cancelado" ? null : Number(x.falta_alocar_centavos) > 0
                ? <span className="text-xs" style={{ color: "var(--aviso)" }}>falta alocar {centavos(x.falta_alocar_centavos)}</span>
                : <span className="text-xs" style={{ color: "var(--positivo)" }}>todo alocado</span>}
            </span>)],
          ["Período", (x) => x.periodo_inicio ? `${x.periodo_inicio} → ${x.periodo_fim || "?"}` : ""], ["Documento", (x) => x.documento],
          ["Situação", (x) => <Selo tom={tomStatus(x.situacao)}>{x.situacao}</Selo>],
          ["", (x) => !perm.financeiro_conciliar ? null : (
            <div className="flex gap-1">
              {x.situacao === "informado" && (
                <button type="button" className="controle" onClick={async () => {
                  const m = motivoOu("Comprovante / conferência do caixa:");
                  if (m && await enviar(() => req(`${B}/repasses/${x.id}/confirmar`, { motivo: m }), "Caixa confirmado.")) q.refetch();
                }}>Confirmar caixa</button>
              )}
              {x.situacao !== "cancelado" && Number(x.falta_alocar_centavos) > 0 && (
                <button type="button" className="controle" onClick={() => sugerir(x.id)}>Sugerir alocação</button>
              )}
              {x.situacao !== "cancelado" && Number(x.alocado_centavos) === 0 && (
                <button type="button" className="controle" aria-label={`Cancelar repasse ${x.id}`} onClick={async () => {
                  if (!window.confirm(`Cancelar o repasse #${x.id} de ${centavos(x.valor_centavos)}? Ele sai das contas, mas fica no histórico.`)) return;
                  const m = motivoOu("Motivo do cancelamento:");
                  if (m && await enviar(() => req(`${B}/repasses/${x.id}/cancelar`, { motivo: m }), "Repasse cancelado.")) q.refetch();
                }}>Cancelar</button>
              )}
            </div>
          )],
        ]} />
        </div>
        </details>
      </Cartao>
      <Cartao titulo="Conciliação por mês do pagamento"
        nota="Uma linha por mês em que os alunos pagaram. Compara a comissão que a instituição reportou, a que o painel calculou pelas regras e o que já chegou no caixa. Saldo a repassar alto em mês antigo = dinheiro que ainda não chegou.">
        <Tabela linhas={q.data?.conciliacao || []} vazio={q.isLoading ? "Carregando…" : "Sem dados."} colunas={[
          ["Mês", (x) => x.mes], ["Recebido do aluno", (x) => centavos(x.recebido_aluno)], ["Comissão apurada", (x) => centavos(x.comissao_apurada)],
          ["Comissão reportada", (x) => centavos(x.comissao_reportada)], ["Repasse alocado (caixa)", (x) => centavos(x.repasse_alocado)],
          ["Saldo a repassar (estimado)", (x) => centavos(x.saldo_a_repassar_estimado)], ["Sem apuração", (x) => x.sem_apuracao],
        ]} />
      </Cartao>
    </div>
  );
}

export function Cobertura({ perm, avisar }: PropsAba) {
  const q = useQuery({ queryKey: ["financeiro", "cobertura"], queryFn: async () => (await req(`${B}/cobertura`)).data as Livre[] });
  const enviar = useEnvio(avisar);
  return (
    <Cartao titulo="Cobertura das fontes" nota='Mês sem marcação = desconhecido. "Completo" só depois de conferir os totais com a fonte.'>
      {(perm.financeiro_conciliar || perm.financeiro_regras) && (
        <Formulario botao="Marcar" campos={[
          { nome: "fonte", rotulo: "Fonte", opcoes: ["relatorio_repasse", "repasses_eduit", "custos_midia", "custos_aquisicao", "custos_recorrentes", "base_matriculas"].map((v) => [v, v]) },
          { nome: "competencia", rotulo: "Competência", tipo: "month", obrigatorio: true },
          { nome: "status", rotulo: "Status", opcoes: [["ausente", "ausente"], ["parcial", "parcial"], ["completo", "completo"]] },
          { nome: "observacao", rotulo: "Conferência / observação" },
        ]} aoEnviar={async (v) => { if (await enviar(() => req(`${B}/cobertura`, v), "Cobertura marcada.")) q.refetch(); }} />
      )}
      {q.isError && <Aviso tom="bad">{textoErro(q.error)}</Aviso>}
      <Tabela linhas={q.data || []} vazio={q.isLoading ? "Carregando…" : "Nenhuma marcação."} colunas={[
        ["Fonte", (x) => x.fonte], ["Competência", (x) => String(x.competencia).slice(0, 7)],
        ["Status", (x) => <Selo tom={tomStatus(x.status)}>{x.status}</Selo>], ["Observação", (x) => x.observacao],
        ["Validado", (x) => [x.validado_por, (x.validado_em || "").slice(0, 10)].filter(Boolean).join(" · ")],
      ]} />
    </Cartao>
  );
}

export function Metricas({ perm, avisar }: PropsAba) {
  const [r, setR] = useState<Livre | null>(null);
  const [ocupado, setOcupado] = useState(false);
  async function calcular(v: Record<string, string>, gravar: boolean) {
    if (!v.coorte) return avisar("Informe a coorte.", "bad");
    setOcupado(true);
    try {
      const x = gravar ? await req(`${B}/metricas/reprocessar`, v) : await req(`${B}/metricas?${new URLSearchParams(v)}`);
      setR(x.data);
    } catch (e) { avisar(textoErro(e), "bad"); }
    setOcupado(false);
  }
  const fmt = (m: Livre) => (
    <span className="flex flex-wrap items-center gap-1">
      {nuloOuValor(m)}
      {m?.motivo && <span className="text-xs" style={{ color: "var(--text-muted)" }}>{m.motivo}</span>}
      {m && m.valor !== null && m.valor !== undefined && <Selo tom={m.cobertura === "validado" ? "ok" : "warn"}>{m.cobertura}</Selo>}
    </span>
  );
  const [ultimo, setUltimo] = useState<Record<string, string>>({});
  return (
    <Cartao titulo="Métricas da coorte">
      <Formulario botao="Calcular" ocupado={ocupado} campos={[
        { nome: "coorte", rotulo: "Coorte (mês da confirmação)", tipo: "month", obrigatorio: true },
        { nome: "data_corte", rotulo: "Data de corte", tipo: "date" },
        { nome: "polo", rotulo: "Polo" }, { nome: "curso", rotulo: "Curso" }, { nome: "modalidade", rotulo: "Modalidade" }, { nome: "nivel", rotulo: "Nível" },
        { nome: "canal", rotulo: "Canal", opcoes: [["", "todos"], ["google", "google"], ["meta", "meta"], ["outra", "outra"], ["nao_atribuido", "nao_atribuido"]] },
      ]} aoEnviar={(v) => { setUltimo(v); return calcular(v, false); }}
        extra={perm.financeiro_reprocessar !== false && (
          <button type="button" className="controle" disabled={ocupado || !ultimo.coorte} onClick={() => calcular(ultimo, true)}
            title="Calcule antes; grava a versão com os mesmos filtros">Calcular e gravar versão</button>
        )} />
      {r && (
        <div className="flex flex-col gap-3">
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>
            Relógio: {r.relogio} · corte {r.data_corte} · motor {r.motor_versao}{r.calculo_id ? ` · versão gravada #${r.calculo_id}` : ""}
          </p>
          <p className="text-sm">Matrículas válidas: <b>{r.matriculas_validas}</b> {Object.keys(r.matriculas_por_canal || {}).length
            ? <> · por canal: {Object.entries(r.matriculas_por_canal as Record<string, number>).map(([c, q]) => `${c} ${q}`).join(" · ")}</>
            : <span style={{ color: "var(--text-muted)" }}> · sem canal (rode "Gerar atribuição" em Configurações)</span>}</p>
          {(r.avisos || []).map((a: string) => <p key={a} className="text-xs" style={{ color: "var(--text-muted)" }}>• {a}</p>)}
          <Tabela linhas={Object.entries(r.indicadores as Livre)} colunas={[["Indicador", (e) => nomeMetrica(e[0])], ["Valor", (e) => fmt(e[1])]]} />
          <h3 className="font-semibold">Série da coorte</h3>
          <Tabela linhas={(r.serie || []) as Livre[]} colunas={[
            ["Mês", (s) => s.mes], ["Entrada (caixa ou comissão reportada)", (s) => centavos(s.repasse_centavos)], ["Custo recorrente", (s) => centavos(s.custo_recorrente_centavos)],
            ["Permanência acadêmica", (s) => fmt(s.permanencia_academica)], ["Pagantes observados", (s) => fmt(s.pagantes_observados)],
            ["Permanência financeira", (s) => fmt(s.permanencia_financeira)],
          ]} />
        </div>
      )}
    </Cartao>
  );
}

function nuloOuValor(m: Livre | null | undefined) {
  if (!m) return "";
  if (m.valor === null || m.valor === undefined) {
    return <Selo tom="warn">{m.status === "nao_atingiu" ? "não atingiu" : m.status === "indisponivel" ? "indisponível" : m.status}</Selo>;
  }
  return valorMetrica(m);
}


/** Consulta o gasto de mídia que as integrações já trazem (hoje: Meta, via webhook de campanhas) para conferir
 * e copiar para o lançamento. Não grava nada: quem lança confere com a fatura. Google traz leads, não gasto. */
function SugestaoMidia({ aoUsar }: { aoUsar: (mes: string, meta: string | null) => void }) {
  const [mesV, setMes] = useState("");
  const [r, setR] = useState<Livre | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  return (
    <details className="text-sm">
      <summary className="cursor-pointer">Buscar o gasto nas integrações do painel</summary>
      <div className="flex flex-wrap items-end gap-2 mt-2">
        <label className="flex flex-col gap-1"><span className="rotulo">Mês</span>
          <input type="month" className="controle" value={mesV} onChange={(e) => setMes(e.target.value)} /></label>
        <button type="button" className="controle" disabled={!mesV} onClick={async () => {
          setErro(null); setR(null);
          try { setR((await req(`${B}/custos/midia-sugestao?competencia=${mesV}`)).data); } catch (e) { setErro(textoErro(e)); }
        }}>Consultar</button>
        {r && <button type="button" className="controle" disabled={!r.meta} onClick={() => aoUsar(mesV, r.meta)}>Usar no formulário</button>}
      </div>
      {erro && <p role="alert" style={{ color: "var(--negativo)" }}>{erro}</p>}
      {r && (
        <ul className="mt-2 text-xs list-disc pl-5" role="status">
          <li>Meta: {r.meta ? `R$ ${String(r.meta).replace(".", ",")} (${r.fontes?.meta})` : "sem valor nas integrações"}</li>
          <li>Google: informe pela fatura do Google Ads.</li>
          {(r.observacoes || []).map((o: string) => <li key={o}>{o}</li>)}
        </ul>
      )}
    </details>
  );
}
