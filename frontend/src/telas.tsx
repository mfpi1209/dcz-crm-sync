import { type ComponentType, lazy } from "react";
import { AgendamentoTela } from "./paginas/Agendamento";
import { AjustesMatricula } from "./paginas/AjustesMatricula";
import { Avisos } from "./paginas/Avisos";
import { Ativacoes } from "./paginas/Ativacoes";
import { BwipoSync } from "./paginas/BwipoSync";
import { BwipoComercial } from "./paginas/BwipoComercial";
import { Buscar } from "./paginas/Buscar";
import { CompararCursos, InfoCursos, LocalizacaoPolos, RecomendacaoCursos } from "./paginas/Ferramentas";
import { KommoDispatcher } from "./paginas/KommoDispatcher";
import { LeadsInscricao } from "./paginas/LeadsInscricao";
import { LeadsParados } from "./paginas/LeadsParados";
import { LeadsPromotores } from "./paginas/LeadsPromotores";
import { Logs } from "./paginas/Logs";
import { MeusChamadosTi } from "./paginas/MeusChamadosTi";
import { Perfil } from "./paginas/Perfil";
import { Pipeline } from "./paginas/Pipeline";
import { Repasse } from "./paginas/Repasse";
import { Sync } from "./paginas/Sync";
import { TrackerTarefas } from "./paginas/TrackerTarefas";
import { Clicks } from "./paginas/Clicks";
import { CadastroLeads } from "./paginas/CadastroLeads";
import { ComercialDashboard } from "./paginas/ComercialDashboard";
import { SiaaSessao } from "./paginas/SiaaSessao";
import { UsoDoDashboard } from "./paginas/UsoDoDashboard";

// Telas com gráfico carregam sob demanda: levam o chart.js, que fica num pedaço separado
// do pacote principal. O App.tsx põe cada tela num Suspense e num ErroTela.
const Inadimplencia = lazy(() => import("./paginas/Inadimplencia").then((m) => ({ default: m.Inadimplencia })));
const MotorAtivacoes = lazy(() => import("./paginas/MotorAtivacoes").then((m) => ({ default: m.MotorAtivacoes })));
const MateriasAlunos = lazy(() => import("./paginas/MateriasAlunos").then((m) => ({ default: m.MateriasAlunos })));
const DisparadorWhatsapp = lazy(() => import("./paginas/DisparadorWhatsapp").then((m) => ({ default: m.DisparadorWhatsapp })));
const Simulador = lazy(() => import("./paginas/Simulador").then((m) => ({ default: m.Simulador })));
const SimuladorAcademico = lazy(() => import("./paginas/SimuladorAcademico").then((m) => ({ default: m.SimuladorAcademico })));
const MatchInadimplentes = lazy(() => import("./paginas/MatchInadimplentes").then((m) => ({ default: m.MatchInadimplentes })));
const AprovacaoPremiacoes = lazy(() => import("./paginas/AprovacaoPremiacoes").then((m) => ({ default: m.AprovacaoPremiacoes })));
const AcademicoInteracoes = lazy(() => import("./paginas/AcademicoInteracoes").then((m) => ({ default: m.AcademicoInteracoes })));
const Distribuicao = lazy(() => import("./paginas/Distribuicao").then((m) => ({ default: m.Distribuicao })));
// 10/12: redesenho do financeiro: as três rotas abrem o mesmo módulo, cada uma na sua área.
const FinModulo = () => import("./paginas/financeiro/Modulo");
const FinanceiroVisao = lazy(() => FinModulo().then((m) => ({ default: () => <m.ModuloFinanceiro area="visao" /> })));
const FinanceiroSim = lazy(() => FinModulo().then((m) => ({ default: () => <m.ModuloFinanceiro area="simuladores" /> })));
const Captacao = lazy(() => import("./paginas/Captacao").then((m) => ({ default: m.Captacao })));
const Feedback = lazy(() => import("./paginas/Feedback").then((m) => ({ default: m.Feedback })));
const KommoSync = lazy(() => import("./paginas/KommoSync").then((m) => ({ default: m.KommoSync })));
const MeusAtendimentos = lazy(() => import("./paginas/MeusAtendimentos").then((m) => ({ default: m.MeusAtendimentos })));
const IaComercial = lazy(() => import("./paginas/IaComercial").then((m) => ({ default: m.IaComercial })));
const CampanhasMidia = lazy(() => import("./paginas/CampanhasMidia").then((m) => ({ default: m.CampanhasMidia })));
const CampanhasMeta = lazy(() => import("./paginas/CampanhasMeta").then((m) => ({ default: m.CampanhasMeta })));
const PremiacoesInternas = lazy(() => import("./paginas/PremiacoesInternas").then((m) => ({ default: m.PremiacoesInternas })));
const SiaaConsulta = lazy(() => import("./paginas/SiaaConsulta").then((m) => ({ default: m.SiaaConsulta })));
const Intelligence = lazy(() => import("./paginas/Intelligence").then((m) => ({ default: m.Intelligence })));
const Update = lazy(() => import("./paginas/Update").then((m) => ({ default: m.Update })));
const Rematricula = lazy(() => import("./paginas/Rematricula").then((m) => ({ default: m.Rematricula })));
const Recadastros = lazy(() => import("./paginas/Recadastros").then((m) => ({ default: m.Recadastros })));
const Dashboard = lazy(() => import("./paginas/Dashboard").then((m) => ({ default: m.Dashboard })));
// Tela grande (muitos blocos de escrita): também sob demanda, fora do pacote principal.
const PrecosBwipo = lazy(() => import("./paginas/PrecosBwipo").then((m) => ({ default: m.PrecosBwipo })));
// Só admin, uso raro: também sob demanda.
const TelasAposentadas = lazy(() => import("./paginas/TelasAposentadas").then((m) => ({ default: m.TelasAposentadas })));
const AssistenteIA = lazy(() => import("./paginas/AssistenteIA").then((m) => ({ default: m.AssistenteIA })));
// MCP externo (08/12/2026): telas novas, só com MCP_ENABLED=1 (o menu esconde sem a flag).
const McpGestao = lazy(() => import("./paginas/McpGestao").then((m) => ({ default: m.McpGestao })));
const McpConexoes = lazy(() => import("./paginas/McpConexoes").then((m) => ({ default: m.McpConexoes })));
const MinhaPerformance = lazy(() => import("./paginas/MinhaPerformance").then((m) => ({ default: m.MinhaPerformance })));
// Tela grande (renovação, agenda, históricos): também sob demanda.
const ConexaoSiaa = lazy(() => import("./paginas/ConexaoSiaa").then((m) => ({ default: m.ConexaoSiaa })));
// Editor de texto do post (barra, listas, histórico próprio): também sob demanda.
const SubirBlog = lazy(() => import("./paginas/SubirBlog").then((m) => ({ default: m.SubirBlog })));
// Tela com três gráficos e vários painéis: também sob demanda (leva o chart.js).
const DistConsultor = lazy(() => import("./paginas/DistConsultor").then((m) => ({ default: m.DistConsultor })));
// Usuários, permissões e régua (modais grandes): também sob demanda, fora do pacote principal.
const Configuracoes = lazy(() => import("./paginas/Configuracoes").then((m) => ({ default: m.Configuracoes })));

// Tela com painel de números, três visões e o ajuste de afiliados: também sob demanda.
const Inscricao = lazy(() => import("./paginas/Inscricao").then((m) => ({ default: m.Inscricao })));

// Tela com muitos blocos de gravação (campanhas, metas, grupos, PIX): também sob demanda.
const PremiacaoAdmin = lazy(() => import("./paginas/PremiacaoAdmin").then((m) => ({ default: m.PremiacaoAdmin })));

// Fila de chamados (lista, Kanban e janela com checklist): também sob demanda.
const ChamadosTi = lazy(() => import("./paginas/ChamadosTi").then((m) => ({ default: m.ChamadosTi })));

// Abrir chamado (formulário de TI e briefing de Marketing): também sob demanda.
const SolicitacoesTi = lazy(() => import("./paginas/SolicitacoesTi").then((m) => ({ default: m.SolicitacoesTi })));

// Turnos e regras de distribuição de leads (tabela, janelas e régua de 24 h): também sob demanda.
const DistComercial = lazy(() => import("./paginas/DistComercial").then((m) => ({ default: m.DistComercial })));

// Dashboard do quiz vocacional (sete visões e gráficos, leitura direta do Supabase): também sob demanda (leva o chart.js).
const Vocacional = lazy(() => import("./paginas/Vocacional").then((m) => ({ default: m.Vocacional })));

// Upload Comercial (Match & Merge): grava no CRM, com polling do pipeline e da execução; também sob demanda.
const MatchMerge = lazy(() => import("./paginas/MatchMerge").then((m) => ({ default: m.MatchMerge })));

const InscricaoAutomatica = lazy(() =>
  import("./paginas/inscricao-automatica/InscricaoAutomatica").then((m) => ({ default: m.InscricaoAutomatica })),
);

/**
 * Telas já migradas para o front novo: chave = mesmo nome da página no painel
 * (helpers.ALL_PAGES). Enquanto uma tela não está aqui, o menu leva ao painel atual.
 *
 * Para migrar uma tela: criar o componente em src/paginas/ e registrar aqui.
 * A permissão continua no servidor; a rota só aparece para quem tem a página no /api/me.
 */
export const TELAS_NOVAS: Record<string, ComponentType> = {
  page_views: UsoDoDashboard, // etapa 3 (27/11): piloto
  repasse: Repasse, // 28/11: no menu antigo, o link só troca depois da aprovação
  bwipo_comercial: BwipoComercial, // 28/11: idem, aguarda aprovação
  minha_performance: MinhaPerformance, // 28/11: idem
  dashboard: Dashboard, // 28/11: idem; supervisores (comercial e acadêmico) desde 01/12
  inadimplencia: Inadimplencia, // 28/11: idem, aguarda aprovação
  precos_bwipo: PrecosBwipo, // 28/11: idem; aguarda aprovação; grava no CRM, sites e IA só por clique
  comparar_cursos: CompararCursos, // 28/11: ferramentas em iframe (static/eduit/app.html)
  recomendacao_cursos: RecomendacaoCursos,
  localizacao_polos: LocalizacaoPolos,
  info_cursos: InfoCursos,
  conexao_siaa: ConexaoSiaa, // aguarda aprovação
  subir_blog: SubirBlog, // 02/12: aguarda aprovação; grava no site público só por clique
  dist_consultor: DistConsultor, // 02/12: aguarda aprovação; só o "Atualizar lead" (admin) grava, por clique
  config: Configuracoes, // 02/12: aguarda aprovação; grava ciclos, turmas, usuários e régua só por clique
  inscricao: Inscricao, // 02/12: aguarda aprovação; grava só o percentual de afiliados, por clique
  premiacao_admin: PremiacaoAdmin, // 02/12: aguarda aprovação; grava campanhas, metas, grupos, PIX e recebimentos só por clique
  chamados_ti: ChamadosTi, // 02/12: aguarda aprovação; muda status, quadro e responsável só por clique ou ao arrastar o cartão (TI e Marketing)
  solicitacoes_ti: SolicitacoesTi, // 02/12: aguarda aprovação; grava o chamado (TI ou Marketing) só ao clicar em Enviar

  dist_comercial: DistComercial, // 02/12: aguarda aprovação; grava a distribuição no CRM (n8n) e as regras de turno só por clique
  vocacional: Vocacional, // 02/12: aguarda aprovação; só lê (Supabase, chave pública), não grava nada
  match_merge: MatchMerge, // 02/12: aguarda aprovação; grava no CRM — testar junto com o usuário

  schedule: AgendamentoTela, // 30/11: aguarda aprovação
  logs: Logs, // 30/11: aguarda aprovação
  pipeline: Pipeline, // 30/11: aguarda aprovação
  sync: Sync, // 30/11: aguarda aprovação
  ajustes_matricula: AjustesMatricula, // 30/11: aguarda aprovação
  profile: Perfil, // 30/11: aguarda aprovação
  meus_chamados_ti: MeusChamadosTi, // 30/11: aguarda aprovação
  leads_inscricao: LeadsInscricao, // 30/11: aguarda aprovação
  search: Buscar, // 30/11: aguarda aprovação
  leads_parados: LeadsParados, // 30/11: aguarda aprovação
  ativacoes: Ativacoes, // 30/11: aguarda aprovação
  kommo_dispatcher: KommoDispatcher, // 30/11: aguarda aprovação
  tracker_tarefas: TrackerTarefas, // 30/11: aguarda aprovação
  avisos: Avisos, // 30/11: aguarda aprovação
  leads_promotores: LeadsPromotores, // 30/11: aguarda aprovação
  recadastros: Recadastros, // 30/11: aguarda aprovação
  bwipo_sync: BwipoSync, // 30/11: aguarda aprovação
  materias_alunos: MateriasAlunos, // 01/12: aguarda aprovação
  match_inadimplentes: MatchInadimplentes, // 01/12: aguarda aprovação
  disparador_whatsapp: DisparadorWhatsapp, // 01/12: aguarda aprovação
  update: Update, // 01/12: aguarda aprovação
  aprovacao_premiacoes: AprovacaoPremiacoes, // 01/12: aguarda aprovação
  feedback: Feedback, // 01/12: aguarda aprovação
  clicks: Clicks, // 01/12: aguarda aprovação
  motor_ativacoes: MotorAtivacoes, // 01/12: aguarda aprovação
  cadastro_leads: CadastroLeads, // 01/12: aguarda aprovação
  comercial_dashboard: ComercialDashboard, // 01/12: aguarda aprovação
  siaa_sessao: SiaaSessao, // 01/12: aguarda aprovação
  siaa_consulta: SiaaConsulta, // 01/12: aguarda aprovação
  intelligence: Intelligence, // 01/12: aguarda aprovação
  rematricula: Rematricula, // 01/12: aguarda aprovação
  academico_interacoes: AcademicoInteracoes, // 01/12: aguarda aprovação
  distribuicao: Distribuicao, // 01/12: aguarda aprovação
  captacao: Captacao, // 01/12: aguarda aprovação
  // 09/12: módulo financeiro (etapas 1 a 6), só no front novo.
  financeiro: FinanceiroVisao,
  financeiro_dashboards: FinanceiroVisao,
  financeiro_simulador: FinanceiroSim,
  kommo_sync: KommoSync, // 01/12: aguarda aprovação
  meus_atendimentos: MeusAtendimentos, // 01/12: aguarda aprovação
  ia_comercial: IaComercial, // 01/12: aguarda aprovação
  "meta-campaigns": CampanhasMeta, // 01/12: aguarda aprovação
  campanhas_midia: CampanhasMidia, // 08/12: tela nova (Hoje, Funil, Mídia sobre leads_midia no google_ads)
  premiacoes_internas: PremiacoesInternas, // 01/12: aguarda aprovação
  assistente_ia: AssistenteIA, // 30/11: tela nova (não existe no painel antigo)
  mcp_gestao: McpGestao, // 08/12: tela nova, só admin (Gerenciamento MCP)
  mcp_conexoes: McpConexoes, // 08/12: tela nova, todo usuário logado (Minhas conexões MCP)
  inscricao_automatica: InscricaoAutomatica, // as 7 abas já estão aqui (desenvolvida no /app/ desde 30/11); aguarda aprovação
  telas_aposentadas: TelasAposentadas, // 02/12: tela nova (não é migração)
  simulador_comercial: Simulador, // 04/12: iframe do app do Treinamento, como na antiga
  simulador_academico: SimuladorAcademico, // 08/12: irmã acadêmica, outra página do mesmo serviço
};

/** Telas que ocupam a área de conteúdo inteira, sem padding (ex.: ferramentas em iframe). */
export const TELAS_CHEIAS: ReadonlySet<string> = new Set([
  "comparar_cursos",
  "recomendacao_cursos",
  "localizacao_polos",
  "info_cursos",
  "disparador_whatsapp",
  "simulador_comercial",
  "simulador_academico",
]);

export const NOMES_TELAS_NOVAS: ReadonlySet<string> = new Set(Object.keys(TELAS_NOVAS));
