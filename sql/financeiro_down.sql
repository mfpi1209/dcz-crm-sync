-- Reverte sql/financeiro_up.sql. Só para desenvolvimento/homologação.
-- Apaga apenas as tabelas fin_* criadas pelo módulo financeiro.
DROP TRIGGER IF EXISTS trg_fin_checa_alocacao ON fin_conciliacoes_repasse;
DROP FUNCTION IF EXISTS fin_checa_alocacao();
DROP TABLE IF EXISTS fin_fechamento_mes, fin_metas, fin_cenarios, fin_calculos_versoes, fin_cobertura, fin_pendencias, fin_atribuicoes, fin_custos,
    fin_conciliacoes_repasse, fin_repasses_recebidos, fin_lancamentos_comissao, fin_pagamentos_aluno,
    fin_cobrancas, fin_linhas_importadas, fin_importacoes, fin_regras_comissao, fin_eventos_academicos,
    fin_matriculas, fin_turmas_calendario, fin_alunos, fin_parametros, fin_auditoria;
