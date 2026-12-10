-- Módulo financeiro (etapas 1 a 4). Idempotente: pode rodar mais de uma vez.
-- Só tabelas novas com prefixo fin_. Não altera nenhuma tabela existente.
-- Reversão: sql/financeiro_down.sql. Valores em centavos (BIGINT), nunca float.

CREATE TABLE IF NOT EXISTS fin_auditoria (
    id          BIGSERIAL PRIMARY KEY,
    usuario     TEXT NOT NULL,
    entidade    TEXT NOT NULL,
    entidade_id TEXT,
    acao        TEXT NOT NULL,
    motivo      TEXT,
    antes       JSONB,
    depois      JSONB,
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fin_aud_ent ON fin_auditoria (entidade, entidade_id);

CREATE TABLE IF NOT EXISTS fin_parametros (
    chave         TEXT PRIMARY KEY,
    valor         JSONB,
    atualizado_por TEXT,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fin_alunos (
    id             BIGSERIAL PRIMARY KEY,
    cpf_hash       TEXT UNIQUE,          -- sha256 do CPF; o CPF aberto não é guardado
    cpf_mascarado  TEXT,                 -- ***.456.789-**
    chaves_externas JSONB NOT NULL DEFAULT '{}'::jsonb,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fin_turmas_calendario (
    id                   BIGSERIAL PRIMARY KEY,
    chave                TEXT NOT NULL,        -- id lógico, igual em todas as revisões
    revisao              INTEGER NOT NULL,
    vigente              BOOLEAN NOT NULL DEFAULT TRUE,
    instituicao_codigo   TEXT,
    nivel                TEXT NOT NULL,
    modalidade           TEXT NOT NULL,
    curso                TEXT,
    polo                 TEXT,
    codigo_turma         TEXT NOT NULL,
    inicio_aulas         DATE NOT NULL,
    fim_previsto         DATE,
    primeira_competencia DATE,                 -- 1º dia do mês; NULL = desconhecida
    periodicidade        TEXT NOT NULL DEFAULT 'mensal' CHECK (periodicidade IN ('mensal','semestral')),
    criado_por           TEXT NOT NULL,
    criado_em            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    motivo               TEXT,
    UNIQUE (chave, revisao),
    CHECK (fim_previsto IS NULL OR fim_previsto >= inicio_aulas)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_turma_vigente ON fin_turmas_calendario (chave) WHERE vigente;

CREATE TABLE IF NOT EXISTS fin_matriculas (
    id                 BIGSERIAL PRIMARY KEY,
    instituicao_codigo TEXT,                   -- NULL = instituição ainda não comprovada
    rgm                TEXT NOT NULL,
    aluno_id           BIGINT REFERENCES fin_alunos(id),
    data_confirmacao   DATE,
    data_inicio        DATE,
    curso              TEXT,
    modalidade         TEXT,
    nivel              TEXT,
    polo               TEXT,
    ciclo              TEXT,
    turma_codigo       TEXT,
    turma_chave        TEXT,                   -- vínculo ao calendário (regra ou decisão manual)
    canal              TEXT,
    bwipo_deal_id      TEXT,
    situacao           TEXT,
    data_cancelamento  DATE,
    data_conclusao     DATE,
    valida             BOOLEAN NOT NULL DEFAULT TRUE,   -- FALSE só para teste/duplicata comprovada
    motivo_invalida    TEXT,
    fonte              TEXT NOT NULL,
    criado_em          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_matricula ON fin_matriculas (COALESCE(instituicao_codigo, ''), rgm);
CREATE INDEX IF NOT EXISTS idx_fin_matr_rgm ON fin_matriculas (rgm);
CREATE INDEX IF NOT EXISTS idx_fin_matr_conf ON fin_matriculas (data_confirmacao);

CREATE TABLE IF NOT EXISTS fin_eventos_academicos (
    id            BIGSERIAL PRIMARY KEY,
    matricula_id  BIGINT NOT NULL REFERENCES fin_matriculas(id),
    tipo          TEXT NOT NULL CHECK (tipo IN ('ativa','trancada','cancelada','reativada','concluida','transferida','outro')),
    data_vigencia DATE NOT NULL,
    fonte         TEXT NOT NULL,
    importacao_id BIGINT,
    criado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (matricula_id, tipo, data_vigencia, fonte)
);

CREATE TABLE IF NOT EXISTS fin_regras_comissao (
    id                BIGSERIAL PRIMARY KEY,
    chave             TEXT NOT NULL,
    revisao           INTEGER NOT NULL,
    nome              TEXT NOT NULL,
    escopo            JSONB NOT NULL DEFAULT '{}'::jsonb,
    rubricas          TEXT[] NOT NULL DEFAULT '{}',
    base_calculo      TEXT NOT NULL DEFAULT 'valor_recebido',
    percentual        NUMERIC(7,4) NOT NULL CHECK (percentual >= 0 AND percentual <= 100),
    vigencia_inicio   DATE,
    vigencia_fim      DATE,
    vigencia_desde_sempre BOOLEAN NOT NULL DEFAULT FALSE,   -- confirmado pelo negócio: sem data de início
    prioridade        INTEGER NOT NULL DEFAULT 0,
    excecao           BOOLEAN NOT NULL DEFAULT FALSE,
    criterio_temporal TEXT NOT NULL DEFAULT 'pagamento' CHECK (criterio_temporal IN ('pagamento','competencia')),
    status            TEXT NOT NULL DEFAULT 'rascunho' CHECK (status IN ('rascunho','publicada','arquivada')),
    criado_por        TEXT NOT NULL,
    criado_em         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    publicado_por     TEXT,
    publicado_em      TIMESTAMPTZ,
    motivo            TEXT,
    UNIQUE (chave, revisao),
    CHECK (vigencia_fim IS NULL OR vigencia_inicio IS NULL OR vigencia_fim >= vigencia_inicio),
    CHECK (NOT vigencia_desde_sempre OR vigencia_inicio IS NULL)
);

CREATE TABLE IF NOT EXISTS fin_importacoes (
    id                 BIGSERIAL PRIMARY KEY,
    fonte              TEXT NOT NULL,
    formato            TEXT NOT NULL,
    mapeamento_versao  TEXT NOT NULL,
    arquivo_nome       TEXT,
    arquivo_hash       TEXT NOT NULL,
    periodo_inicio     DATE,
    periodo_fim        DATE,
    escopo             JSONB NOT NULL DEFAULT '{}'::jsonb,
    status             TEXT NOT NULL DEFAULT 'processando'
                       CHECK (status IN ('processando','previa','publicando','publicada','descartada','erro')),
    totais             JSONB NOT NULL DEFAULT '{}'::jsonb,
    erros              JSONB NOT NULL DEFAULT '[]'::jsonb,
    mapeamento         JSONB NOT NULL DEFAULT '{}'::jsonb,
    criado_por         TEXT NOT NULL,
    criado_em          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    publicado_por      TEXT,
    publicado_em       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_fin_imp_hash ON fin_importacoes (arquivo_hash);

CREATE TABLE IF NOT EXISTS fin_linhas_importadas (
    id            BIGSERIAL PRIMARY KEY,
    importacao_id BIGINT NOT NULL REFERENCES fin_importacoes(id),
    n_linha       INTEGER NOT NULL,
    chave_evento  TEXT,
    status        TEXT NOT NULL CHECK (status IN ('valida','duplicada_arquivo','ja_importada','invalida')),
    dados_brutos  JSONB NOT NULL,      -- PII: só a permissão de importar lê
    normalizado   JSONB,
    erro          TEXT,
    UNIQUE (importacao_id, n_linha)
);
CREATE INDEX IF NOT EXISTS idx_fin_lin_chave ON fin_linhas_importadas (chave_evento);

CREATE TABLE IF NOT EXISTS fin_cobrancas (
    id                    BIGSERIAL PRIMARY KEY,
    fonte                 TEXT NOT NULL,
    id_fonte              TEXT NOT NULL,          -- instituição|rgm|título
    matricula_id          BIGINT REFERENCES fin_matriculas(id),
    titulo                TEXT,
    rubrica               TEXT,
    parcela               INTEGER,
    total_parcelas        INTEGER,
    competencia           DATE,                   -- NULL = desconhecida (nunca inventada)
    vencimento            DATE,
    valor_devido_centavos BIGINT,                 -- NULL = desconhecido, diferente de 0
    status                TEXT,
    criado_em             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (fonte, id_fonte)
);
CREATE INDEX IF NOT EXISTS idx_fin_cob_matr ON fin_cobrancas (matricula_id, competencia);

CREATE TABLE IF NOT EXISTS fin_pagamentos_aluno (
    id                      BIGSERIAL PRIMARY KEY,
    chave_evento            TEXT NOT NULL UNIQUE,   -- idempotência: arquivo repetido não duplica
    fonte                   TEXT NOT NULL,
    importacao_id           BIGINT NOT NULL REFERENCES fin_importacoes(id),
    linha_id                BIGINT REFERENCES fin_linhas_importadas(id),
    matricula_id            BIGINT REFERENCES fin_matriculas(id),
    vinculo                 TEXT,                   -- exato | rgm_escopo | manual | NULL
    cobranca_id             BIGINT REFERENCES fin_cobrancas(id),
    instituicao_codigo      TEXT,
    rgm                     TEXT,
    data_pagamento          DATE,
    valor_recebido_centavos BIGINT NOT NULL CHECK (valor_recebido_centavos >= 0),
    competencia             DATE,
    rubrica                 TEXT,
    tipo_pagamento          TEXT,
    natureza                TEXT NOT NULL CHECK (natureza IN ('pagamento','cancelamento','isencao','estorno','ajuste','baixa_sem_valor')),
    categoria_comissao      TEXT,
    substituido_por         BIGINT REFERENCES fin_pagamentos_aluno(id),
    criado_em               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fin_pag_matr ON fin_pagamentos_aluno (matricula_id, data_pagamento);
CREATE INDEX IF NOT EXISTS idx_fin_pag_data ON fin_pagamentos_aluno (data_pagamento);
CREATE INDEX IF NOT EXISTS idx_fin_pag_cobranca ON fin_pagamentos_aluno (cobranca_id) WHERE cobranca_id IS NOT NULL;
-- 10/12/2026: a mesma baixa sem o valor da comissão (comissão revisada num relatório posterior não entra de novo)
ALTER TABLE fin_pagamentos_aluno ADD COLUMN IF NOT EXISTS chave_base TEXT;
CREATE INDEX IF NOT EXISTS idx_fin_pag_chave_base ON fin_pagamentos_aluno (chave_base);

CREATE TABLE IF NOT EXISTS fin_lancamentos_comissao (
    id             BIGSERIAL PRIMARY KEY,
    pagamento_id   BIGINT REFERENCES fin_pagamentos_aluno(id),
    matricula_id   BIGINT REFERENCES fin_matriculas(id),
    tipo           TEXT NOT NULL CHECK (tipo IN ('apurada','reportada')),
    valor_centavos BIGINT NOT NULL CHECK (valor_centavos >= 0),
    percentual     NUMERIC(7,4),
    regra_id       BIGINT REFERENCES fin_regras_comissao(id),   -- revisão exata usada
    competencia    DATE,
    data_referencia DATE,
    fonte          TEXT NOT NULL,
    importacao_id  BIGINT REFERENCES fin_importacoes(id),
    calculo_versao TEXT,
    vigente        BOOLEAN NOT NULL DEFAULT TRUE,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_lanc_vigente ON fin_lancamentos_comissao (pagamento_id, tipo) WHERE vigente;
CREATE INDEX IF NOT EXISTS idx_fin_lanc_matr ON fin_lancamentos_comissao (matricula_id);

CREATE TABLE IF NOT EXISTS fin_repasses_recebidos (
    id               BIGSERIAL PRIMARY KEY,
    data_recebimento DATE NOT NULL,             -- data real do caixa
    periodo_inicio   DATE,
    periodo_fim      DATE,
    documento        TEXT,
    valor_centavos   BIGINT NOT NULL CHECK (valor_centavos > 0),
    situacao         TEXT NOT NULL DEFAULT 'informado' CHECK (situacao IN ('informado','confirmado','cancelado')),
    fonte            TEXT NOT NULL DEFAULT 'manual',
    observacao       TEXT,
    criado_por       TEXT NOT NULL,
    criado_em        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmado_por   TEXT,
    confirmado_em    TIMESTAMPTZ
);
-- 10/12/2026: repasse cancelado não bloqueia relançar o mesmo documento.
DROP INDEX IF EXISTS uq_fin_repasse_doc;
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_repasse_doc_ativo ON fin_repasses_recebidos (fonte, documento)
    WHERE documento IS NOT NULL AND situacao <> 'cancelado';

CREATE TABLE IF NOT EXISTS fin_conciliacoes_repasse (
    id             BIGSERIAL PRIMARY KEY,
    repasse_id     BIGINT NOT NULL REFERENCES fin_repasses_recebidos(id),
    lancamento_id  BIGINT NOT NULL REFERENCES fin_lancamentos_comissao(id),
    valor_centavos BIGINT NOT NULL CHECK (valor_centavos > 0),
    ativo          BOOLEAN NOT NULL DEFAULT TRUE,
    motivo         TEXT,
    criado_por     TEXT NOT NULL,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fin_conc_rep ON fin_conciliacoes_repasse (repasse_id) WHERE ativo;
CREATE INDEX IF NOT EXISTS idx_fin_conc_lanc ON fin_conciliacoes_repasse (lancamento_id) WHERE ativo;

-- Integridade contra dupla apropriação: a soma alocada não passa do repasse nem do lançamento.
CREATE OR REPLACE FUNCTION fin_checa_alocacao() RETURNS trigger AS $$
DECLARE
    tot_rep BIGINT; val_rep BIGINT; tot_lanc BIGINT; val_lanc BIGINT;
BEGIN
    IF NOT NEW.ativo THEN RETURN NEW; END IF;
    SELECT valor_centavos INTO val_rep FROM fin_repasses_recebidos WHERE id = NEW.repasse_id FOR UPDATE;
    SELECT valor_centavos INTO val_lanc FROM fin_lancamentos_comissao WHERE id = NEW.lancamento_id FOR UPDATE;
    SELECT COALESCE(SUM(valor_centavos), 0) INTO tot_rep FROM fin_conciliacoes_repasse
     WHERE repasse_id = NEW.repasse_id AND ativo AND id <> NEW.id;
    SELECT COALESCE(SUM(valor_centavos), 0) INTO tot_lanc FROM fin_conciliacoes_repasse
     WHERE lancamento_id = NEW.lancamento_id AND ativo AND id <> NEW.id;
    IF tot_rep + NEW.valor_centavos > val_rep THEN
        RAISE EXCEPTION 'fin: alocacao acima do saldo do repasse %', NEW.repasse_id;
    END IF;
    IF tot_lanc + NEW.valor_centavos > val_lanc THEN
        RAISE EXCEPTION 'fin: alocacao acima do saldo do lancamento %', NEW.lancamento_id;
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS trg_fin_checa_alocacao ON fin_conciliacoes_repasse;
CREATE TRIGGER trg_fin_checa_alocacao BEFORE INSERT OR UPDATE ON fin_conciliacoes_repasse
    FOR EACH ROW EXECUTE FUNCTION fin_checa_alocacao();

CREATE TABLE IF NOT EXISTS fin_custos (
    id             BIGSERIAL PRIMARY KEY,
    data           DATE,
    competencia    DATE NOT NULL,                -- 1º dia do mês
    classe         TEXT NOT NULL CHECK (classe IN ('midia_google','midia_meta','midia_outros','equipe_comercial',
                                                   'comissao_captacao','ferramentas','atendimento_pos_venda','outros')),
    natureza       TEXT NOT NULL CHECK (natureza IN ('aquisicao_direto','aquisicao_indireto','recorrente','outros')),
    canal          TEXT,
    campanha       TEXT,
    campanha_id    TEXT,
    valor_centavos BIGINT NOT NULL CHECK (valor_centavos >= 0),
    fonte          TEXT NOT NULL DEFAULT 'manual',
    id_externo     TEXT,
    rateio_metodo  TEXT NOT NULL DEFAULT 'nenhum'
                   CHECK (rateio_metodo IN ('nenhum','matriculas_validas','canal','polo','modalidade','manual')),
    escopo         JSONB NOT NULL DEFAULT '{}'::jsonb,
    descricao      TEXT,
    ativo          BOOLEAN NOT NULL DEFAULT TRUE,
    criado_por     TEXT NOT NULL,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_custo_ext ON fin_custos (fonte, id_externo) WHERE id_externo IS NOT NULL AND ativo;
CREATE INDEX IF NOT EXISTS idx_fin_custo_comp ON fin_custos (competencia, classe);

CREATE TABLE IF NOT EXISTS fin_atribuicoes (
    id            BIGSERIAL PRIMARY KEY,
    matricula_id  BIGINT NOT NULL REFERENCES fin_matriculas(id),
    revisao       INTEGER NOT NULL,
    vigente       BOOLEAN NOT NULL DEFAULT TRUE,
    modelo        TEXT NOT NULL,
    modelo_versao TEXT NOT NULL,
    canal         TEXT NOT NULL,                 -- google | meta | outra | nao_atribuido
    campanha      TEXT,
    tracking      JSONB NOT NULL DEFAULT '{}'::jsonb,
    janela_dias   INTEGER,
    confianca     TEXT NOT NULL CHECK (confianca IN ('validado','parcial','indisponivel')),
    origem        TEXT NOT NULL,
    criado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (matricula_id, revisao)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_atrib_vigente ON fin_atribuicoes (matricula_id) WHERE vigente;

CREATE TABLE IF NOT EXISTS fin_pendencias (
    id            BIGSERIAL PRIMARY KEY,
    tipo          TEXT NOT NULL,
    entidade      TEXT NOT NULL,
    entidade_id   TEXT,
    importacao_id BIGINT REFERENCES fin_importacoes(id),
    detalhes      JSONB NOT NULL DEFAULT '{}'::jsonb,
    candidatos    JSONB NOT NULL DEFAULT '[]'::jsonb,
    confianca     TEXT,
    status        TEXT NOT NULL DEFAULT 'aberta' CHECK (status IN ('aberta','resolvida','descartada')),
    resolucao     TEXT,
    resolvido_por TEXT,
    resolvido_em  TIMESTAMPTZ,
    criado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fin_pend_aberta ON fin_pendencias (tipo, entidade, entidade_id) WHERE status = 'aberta';
CREATE INDEX IF NOT EXISTS idx_fin_pend_tipo ON fin_pendencias (status, tipo);

CREATE TABLE IF NOT EXISTS fin_cobertura (
    id            BIGSERIAL PRIMARY KEY,
    fonte         TEXT NOT NULL,
    competencia   DATE NOT NULL,
    escopo        JSONB NOT NULL DEFAULT '{}'::jsonb,
    escopo_chave  TEXT NOT NULL DEFAULT '',
    status        TEXT NOT NULL CHECK (status IN ('ausente','parcial','completo')),
    observacao    TEXT,
    importacao_id BIGINT REFERENCES fin_importacoes(id),
    validado_por  TEXT,
    validado_em   TIMESTAMPTZ,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (fonte, competencia, escopo_chave)
);

CREATE TABLE IF NOT EXISTS fin_calculos_versoes (
    id            BIGSERIAL PRIMARY KEY,
    motor_versao  TEXT NOT NULL,
    regras_versao JSONB NOT NULL DEFAULT '{}'::jsonb,
    filtros       JSONB NOT NULL DEFAULT '{}'::jsonb,
    data_corte    DATE NOT NULL,
    lotes         JSONB NOT NULL DEFAULT '[]'::jsonb,
    resultado     JSONB NOT NULL DEFAULT '{}'::jsonb,
    criado_por    TEXT NOT NULL,
    criado_em     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Regras confirmadas pelo Raphael em 08/12/2026 e já PUBLICADAS: a Eduit recebe 30% no EAD
-- (categorias Padrão / POLO DE OFERTA) e 25% nos demais (Coworking Graduacao / CEB), sobre
-- todas as rubricas ('*'), e "desde sempre foi essa regra" (vigência sem data de início).
-- "Sem Repasse" fica fora da base (parâmetro categorias_fora_da_base); matrícula 2027/1 aguarda valor.
INSERT INTO fin_regras_comissao (chave, revisao, nome, escopo, rubricas, percentual, vigencia_desde_sempre, status,
                                 criado_por, publicado_por, publicado_em, motivo)
SELECT 'ead-30', 1, 'EAD (Padrão / Polo de oferta) 30%',
       '{"categoria_comissao": ["Padrão", "POLO DE OFERTA", "Padrão - PROUNI", "POLO DE OFERTA - PROUNI"]}'::jsonb,
       '{*}', 30, TRUE, 'publicada', 'migracao', 'migracao', NOW(),
       'Confirmado pelo Raphael em 08/12/2026: 30% do EAD, desde sempre'
WHERE NOT EXISTS (SELECT 1 FROM fin_regras_comissao WHERE chave = 'ead-30');
INSERT INTO fin_regras_comissao (chave, revisao, nome, escopo, rubricas, percentual, vigencia_desde_sempre, status,
                                 criado_por, publicado_por, publicado_em, motivo)
SELECT 'outros-25', 1, 'Demais (Coworking / CEB) 25%',
       '{"categoria_comissao": ["Coworking Graduacao", "CEB", "Coworking Graduacao - PROUNI", "CEB - PROUNI"]}'::jsonb,
       '{*}', 25, TRUE, 'publicada', 'migracao', 'migracao', NOW(),
       'Confirmado pelo Raphael em 08/12/2026: 25% dos demais, desde sempre'
WHERE NOT EXISTS (SELECT 1 FROM fin_regras_comissao WHERE chave = 'outros-25');

-- ── Etapa 6: planejamento e simulação (09/12/2026) ─────────────────────────
-- Cenários são PROJEÇÕES a partir de premissas; nunca se misturam com o realizado.
CREATE TABLE IF NOT EXISTS fin_cenarios (
    id               BIGSERIAL PRIMARY KEY,
    nome             TEXT NOT NULL,
    descricao        TEXT,
    premissas        JSONB NOT NULL,              -- como digitadas (dinheiro em reais) + origem de cada campo
    distribuicao     JSONB,
    resumo           JSONB NOT NULL DEFAULT '{}'::jsonb,   -- indicadores projetados na última gravação
    simulador_versao TEXT NOT NULL,
    motor_versao     TEXT NOT NULL,
    revisao          INTEGER NOT NULL DEFAULT 1,
    arquivado        BOOLEAN NOT NULL DEFAULT FALSE,
    criado_por       TEXT NOT NULL,
    criado_em        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_por   TEXT,
    atualizado_em    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fin_cenarios_ativos ON fin_cenarios (arquivado, atualizado_em DESC);

CREATE TABLE IF NOT EXISTS fin_metas (
    id             BIGSERIAL PRIMARY KEY,
    nome           TEXT NOT NULL,
    indicador      TEXT NOT NULL,
    sentido        TEXT NOT NULL CHECK (sentido IN ('minimo','maximo')),
    valor_alvo     NUMERIC(18,4) NOT NULL,
    periodo_inicio DATE NOT NULL,                 -- 1º dia do mês (coorte inicial)
    periodo_fim    DATE NOT NULL,                 -- 1º dia do mês (coorte final)
    escopo         JSONB NOT NULL DEFAULT '{}'::jsonb,   -- filtros do painel (polo, canal...)
    cenario_id     BIGINT REFERENCES fin_cenarios(id),
    observacao     TEXT,
    ativo          BOOLEAN NOT NULL DEFAULT TRUE,
    criado_por     TEXT NOT NULL,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (periodo_fim >= periodo_inicio)
);
CREATE INDEX IF NOT EXISTS idx_fin_metas_ativas ON fin_metas (ativo, periodo_inicio);

-- Data do 1º pagamento da turma (a 1ª competência passa a ser o mês dela).
ALTER TABLE fin_turmas_calendario ADD COLUMN IF NOT EXISTS primeiro_pagamento DATE;

-- 10/12/2026: fechamento financeiro mensal. Sem linha = provisório. Foto dos valores no momento da conferência.
CREATE TABLE IF NOT EXISTS fin_fechamento_mes (
    competencia        DATE PRIMARY KEY,               -- 1º dia do mês (mês do pagamento do aluno)
    status             TEXT NOT NULL CHECK (status IN ('conferido','reaberto')),
    checklist          JSONB NOT NULL DEFAULT '[]'::jsonb,
    repasse_centavos   BIGINT,
    despesas_centavos  BIGINT,
    resultado_centavos BIGINT,
    conferido_por      TEXT NOT NULL,
    conferido_em       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    motivo             TEXT
);
