import { useState } from "react";
import { Selo } from "../Selo";
import { Bloco, CfAutomacoes, CfCheck, CfEtapa, CfTexto, Grade, SubTitulo } from "./campos";
import { useCfg } from "./contexto";
import { ler } from "./rascunho";

const ETAPAS: [string, string, string][] = [
  ["inscrito", "Inscrito", "Inscrição concluída (nº SIAA no campo, pedido na nota)."],
  ["pendencia", "Pendência", "Regra da loja: já inscrito, CPF inválido, polo sem vaga."],
  ["manual", "Inscrição manual", "Falha técnica ou automação desligada: o humano faz."],
  ["revisao", "Conferir inscrição", "Pode ter pedido sem SIAA: conferir antes de refazer."],
];
const CAMPOS: [string, string, string][] = [
  ["numeroInscricao", "Campo do nº de inscrição SIAA", "Ex.: nro_da_inscricao (Nro. da Inscrição). Só no inscrito."],
  ["situacao", "Campo da situação", "Ex.: situacao. Recebe 'Inscrito pela automação', 'Pendência: …', 'Inscrição manual: …' ou 'Conferir: …'."],
  ["polo", "Campo do polo usado", "Ex.: polo. O polo em que a inscrição foi feita (útil quando veio pelo CEP)."],
  ["cursoNaoEncontrado", "Campo do curso não encontrado", "Ex.: curso_nao_encontrado. Quando o curso não existe ou é ambíguo."],
];
const TAGS: [string, string, string][] = [
  ["inscrito", "Tag quando inscrito", "Ex.: Inscrição Feita."],
  ["pendencia", "Tag na pendência", "Opcional."],
  ["manual", "Tag na inscrição manual", "Opcional. Ex.: Erro - Inscrição."],
  ["revisao", "Tag no conferir", "Opcional."],
];

/** Formas de ingresso (processos) com fase e tag próprias no retorno (crm1.retorno.porForma). */
export const FORMAS_RETORNO: [string, string][] = [
  ["multipla", "Vestibular Múltipla Escolha"],
  ["redacao", "Vestibular Redação"],
  ["enem", "ENEM"],
  ["enemSemNota", "ENEM sem nota"],
  ["pos", "Pós-graduação"],
  ["segunda", "Segunda Graduação"],
  ["transferencia", "Transferência"],
];
const DESFECHOS_FORMA: [string, string, string][] = [
  ...ETAPAS,
  ["naoIniciou", "Não iniciada", "Dados faltando, fila cheia ou disparo repetido: a inscrição nem começou."],
];

/** Quantos campos a forma tem preenchidos (fase + tag). */
function preenchidos(cfg: unknown, forma: string): number {
  return DESFECHOS_FORMA.reduce((n, [k]) => n + (String(ler(cfg, `crm1.retorno.porForma.${forma}.etapas.${k}`) ?? "").trim() ? 1 : 0) + (String(ler(cfg, `crm1.retorno.porForma.${forma}.tags.${k}`) ?? "").trim() ? 1 : 0), 0);
}

/** Fase de saída e tag por forma de ingresso: vazio = vale o padrão do bloco acima. */
function RetornoPorForma() {
  const { cfg, fases } = useCfg();
  const [forma, setForma] = useState("enem");
  const nomeFase = (id: string) => (id ? fases.find((f) => f.id === id)?.nome || `id ${id}` : "");
  return (
    <Bloco
      titulo="Fase e tags por forma de ingresso"
      descricao="Cada processo pode sair para a sua fase e com a sua tag ao concluir a inscrição ou ao dar erro (ex.: ENEM e Segunda Graduação em funis diferentes). Campo vazio = vale o padrão do Retorno acima; a tag da forma substitui a padrão."
    >
      <div className="flex flex-wrap gap-2" role="group" aria-label="Forma de ingresso">
        {FORMAS_RETORNO.map(([k, nome]) => {
          const n = preenchidos(cfg, k);
          const ativo = k === forma;
          return (
            <button
              key={k}
              type="button"
              aria-pressed={ativo}
              onClick={() => setForma(k)}
              className="text-sm px-3 py-1.5 rounded-full border cursor-pointer"
              style={{ borderColor: ativo ? "var(--primary)" : "var(--border)", background: ativo ? "var(--bg-elevated)" : "transparent", color: "var(--text-primary)", fontWeight: ativo ? 600 : 400 }}
            >
              {nome}
              {n > 0 && <span style={{ color: "var(--text-muted)" }}>{` · ${n}`}</span>}
            </button>
          );
        })}
      </div>
      <SubTitulo>Fase de saída</SubTitulo>
      <Grade>
        {DESFECHOS_FORMA.map(([k, rotulo, ajuda]) => {
          const padrao = nomeFase(String(ler(cfg, `crm1.retorno.etapas.${k}`) ?? ""));
          return <CfEtapa key={`${forma}-e-${k}`} rotulo={`"${rotulo}"`} caminho={`crm1.retorno.porForma.${forma}.etapas.${k}`} vazio={`— padrão: ${padrao || "não move"} —`} ajuda={ajuda} />;
        })}
      </Grade>
      <SubTitulo>Tag</SubTitulo>
      <Grade>
        {DESFECHOS_FORMA.map(([k, rotulo]) => {
          const padrao = String(ler(cfg, `crm1.retorno.tags.${k}`) ?? "").trim();
          return <CfTexto key={`${forma}-t-${k}`} rotulo={`Tag em "${rotulo}"`} caminho={`crm1.retorno.porForma.${forma}.tags.${k}`} tipo="txtcru" placeholder={`vazio = padrão (${padrao || "nenhuma"})`} />;
        })}
      </Grade>
    </Bloco>
  );
}

/** Seção 2: endereço, automações da inscrição e retorno ao CRM Bwipo. */
export function SecaoIntegracao() {
  const { original, segredos } = useCfg();
  // o campo do link do aluno vem com a versão nova do serviço; sem ele, a tela não o inventa
  const temLinkAluno = Object.prototype.hasOwnProperty.call((ler(original, "crm1.retorno.campos") as object) ?? {}, "linkAluno");
  // fase/tag por forma vem com a versão nova do serviço; sem ela, o bloco não aparece
  const temPorForma = Boolean(ler(original, "crm1.retorno.porForma"));
  return (
    <div className="flex flex-col gap-4">
      <Bloco
        titulo="CRM Bwipo"
        descricao="A regra do CRM Bwipo chama este serviço; ao desligar, o serviço desativa essas automações no CRM Bwipo."
        selos={
          <>
            <Selo tom={segredos.crm1Token ? "ok" : "atencao"} title="Credencial CRM1_TOKEN, no .env do servidor; nunca no painel.">
              {segredos.crm1Token ? "Token definido" : "Falta o token"}
            </Selo>
            <Selo tom={segredos.webhookSegredo ? "ok" : "atencao"} title="Segredo WEBHOOK_SEGREDO, no .env do servidor; nunca no painel.">
              {segredos.webhookSegredo ? "Segredo do webhook definido" : "Falta o segredo do webhook"}
            </Selo>
          </>
        }
      >
        <Grade>
          <CfTexto rotulo="Endereço do CRM Bwipo" caminho="crm1.baseUrl" inputType="url" placeholder="https://crm1.suaempresa.com.br" largo />
          <CfAutomacoes rotulo="Automações da inscrição" caminho="crm1.automacaoIds" ajuda="As que o serviço desliga no CRM Bwipo quando a inscrição automática se desliga." />
        </Grade>
      </Bloco>

      <Bloco
        titulo="Retorno ao CRM Bwipo"
        descricao="Cada negócio que veio do CRM Bwipo volta para lá com o resultado: preenche os campos do negócio, ganha nota e tag e, se você configurar, muda de etapa."
      >
        <Grade>
          <CfCheck rotulo="Devolver os negócios ao CRM Bwipo" caminho="crm1.retorno.ativo" ajuda="Desligado: o resultado fica só neste painel." />
        </Grade>
        <SubTitulo>Etapa por resultado</SubTitulo>
        <Grade>
          {ETAPAS.map(([k, rotulo, ajuda]) => (
            <CfEtapa key={k} rotulo={`Etapa para "${rotulo}"`} caminho={`crm1.retorno.etapas.${k}`} ajuda={ajuda} />
          ))}
          <CfEtapa rotulo="Etapa que dispara a automação" caminho="crm1.retorno.etapaGatilho" vazio="— escolha a etapa —" ajuda="Nenhuma etapa de retorno pode ser esta: o negócio entraria em loop." />
          <CfTexto rotulo="Tag em todos os negócios devolvidos" caminho="crm1.retorno.tag" tipo="txtcru" />
        </Grade>
        <SubTitulo>Campos do negócio</SubTitulo>
        <Grade>
          {CAMPOS.map(([k, rotulo, ajuda]) => (
            <CfTexto key={k} rotulo={rotulo} caminho={`crm1.retorno.campos.${k}`} placeholder="vazio = não preenche" ajuda={ajuda} />
          ))}
          {temLinkAluno && (
            <CfTexto rotulo="Campo do link para o aluno" caminho="crm1.retorno.campos.linkAluno" placeholder="vazio = não preenche" ajuda="Ex.: link_do_aluno. Link da prova, do pagamento ou do envio de documentos, conforme a forma. Só no inscrito." />
          )}
        </Grade>
        {!temLinkAluno && (
          <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
            O campo do link para o aluno aparece aqui quando o serviço de inscrição for atualizado.
          </p>
        )}
        <SubTitulo>Tags por resultado</SubTitulo>
        <Grade>
          {TAGS.map(([k, rotulo, ajuda]) => (
            <CfTexto key={k} rotulo={rotulo} caminho={`crm1.retorno.tags.${k}`} tipo="txtcru" placeholder="vazio = nenhuma" ajuda={ajuda} />
          ))}
        </Grade>
      </Bloco>
      {temPorForma && <RetornoPorForma />}
    </div>
  );
}
