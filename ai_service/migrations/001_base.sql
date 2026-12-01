-- Assistente IA: estrutura base (banco dcz_ai, separado do dcz_sync).
-- Usuários e equipes NÃO são copiados: user_id = app_users.id do painel,
-- equipe = nome do grupo da Premiação (premiacao_grupo.nome), resolvido no painel.
-- Só criação: nada aqui altera tabelas existentes do painel.

CREATE TABLE IF NOT EXISTS ai_settings (
    key         TEXT PRIMARY KEY,
    value       JSONB NOT NULL,
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ai_conversations (
    id            BIGSERIAL PRIMARY KEY,
    user_id       INTEGER NOT NULL,
    title         TEXT NOT NULL DEFAULT 'Nova conversa',
    summary       TEXT,
    summary_upto  BIGINT,
    summary_scopes JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at    TIMESTAMPTZ,
    deleted_by    INTEGER,
    CONSTRAINT ai_conv_title_len CHECK (char_length(title) <= 200)
);
CREATE INDEX IF NOT EXISTS idx_ai_conv_user ON ai_conversations (user_id, updated_at DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_ai_conv_updated ON ai_conversations (updated_at DESC);

CREATE TABLE IF NOT EXISTS ai_messages (
    id               BIGSERIAL PRIMARY KEY,
    conversation_id  BIGINT NOT NULL REFERENCES ai_conversations(id) ON DELETE CASCADE,
    user_id          INTEGER NOT NULL,
    role             TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
    content          TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'ok' CHECK (status IN ('ok', 'gerando', 'erro', 'cancelada', 'fila')),
    error            TEXT,
    run_id           UUID,
    sources          JSONB NOT NULL DEFAULT '[]'::jsonb,
    scopes           JSONB NOT NULL DEFAULT '[]'::jsonb,
    tools_used       JSONB NOT NULL DEFAULT '[]'::jsonb,
    actions          JSONB NOT NULL DEFAULT '[]'::jsonb,
    ungrounded       BOOLEAN NOT NULL DEFAULT FALSE,
    model            TEXT,
    input_tokens     INTEGER NOT NULL DEFAULT 0,
    output_tokens    INTEGER NOT NULL DEFAULT 0,
    latency_ms       INTEGER,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at     TIMESTAMPTZ,
    heartbeat_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_ai_msg_conv ON ai_messages (conversation_id, id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_ai_msg_run ON ai_messages (run_id) WHERE run_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_ai_msg_gerando ON ai_messages (status) WHERE status IN ('gerando', 'fila');
CREATE INDEX IF NOT EXISTS idx_ai_msg_fts ON ai_messages USING GIN (to_tsvector('portuguese', content));

-- Permissões do assistente: matriz por perfil e personalização por usuário.
-- nivel: total | equipe | proprio | bloqueado. Nunca amplia o que o painel/CRM permite.
CREATE TABLE IF NOT EXISTS ai_role_permissions (
    perfil      TEXT NOT NULL CHECK (perfil IN ('admin', 'coordenador', 'consultor')),
    recurso     TEXT NOT NULL,
    nivel       TEXT NOT NULL CHECK (nivel IN ('total', 'equipe', 'proprio', 'bloqueado')),
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (perfil, recurso)
);

CREATE TABLE IF NOT EXISTS ai_user_permissions (
    user_id     INTEGER NOT NULL,
    recurso     TEXT NOT NULL,
    nivel       TEXT NOT NULL CHECK (nivel IN ('total', 'equipe', 'proprio', 'bloqueado')),
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, recurso)
);

-- Perfil do usuário no assistente (sem linha = deduzido do painel) e equipes que coordena.
CREATE TABLE IF NOT EXISTS ai_user_profiles (
    user_id     INTEGER PRIMARY KEY,
    perfil      TEXT NOT NULL CHECK (perfil IN ('admin', 'coordenador', 'consultor')),
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ai_user_teams (
    user_id     INTEGER NOT NULL,
    equipe      TEXT NOT NULL,
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, equipe)
);

-- Base de conhecimento ------------------------------------------------------
CREATE TABLE IF NOT EXISTS ai_knowledge_documents (
    id              BIGSERIAL PRIMARY KEY,
    title           TEXT NOT NULL CHECK (char_length(title) BETWEEN 1 AND 200),
    description     TEXT NOT NULL DEFAULT '',
    category        TEXT NOT NULL DEFAULT 'Geral',
    source_type     TEXT NOT NULL CHECK (source_type IN
                       ('texto', 'pdf', 'docx', 'planilha', 'txt', 'markdown', 'link', 'dados')),
    source_ref      TEXT,
    original_name   TEXT,
    mime            TEXT,
    size_bytes      INTEGER,
    author_id       INTEGER NOT NULL,
    author_name     TEXT NOT NULL DEFAULT '',
    owner_team      TEXT,
    version         INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL DEFAULT 'rascunho' CHECK (status IN
                       ('rascunho', 'aguardando_indexacao', 'indexando', 'publicado', 'inativo', 'erro')),
    index_error     TEXT,
    indexed_version INTEGER,
    publish_requested BOOLEAN NOT NULL DEFAULT FALSE,
    valid_until     DATE,
    content_hash    TEXT,
    index_attempts  INTEGER NOT NULL DEFAULT 0,
    index_started_at TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,
    deleted_at      TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_ai_kdoc_status ON ai_knowledge_documents (status) WHERE deleted_at IS NULL;

-- Conteúdo original de cada versão (texto extraído e, quando houver, o arquivo).
CREATE TABLE IF NOT EXISTS ai_knowledge_versions (
    doc_id        BIGINT NOT NULL REFERENCES ai_knowledge_documents(id) ON DELETE CASCADE,
    version       INTEGER NOT NULL,
    content       TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    file_bytes    BYTEA,
    created_by    INTEGER NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (doc_id, version)
);

-- Quem vê: kind = todos | perfil | equipe | usuario. Sem linha = ninguém além de admin.
CREATE TABLE IF NOT EXISTS ai_knowledge_permissions (
    doc_id  BIGINT NOT NULL REFERENCES ai_knowledge_documents(id) ON DELETE CASCADE,
    kind    TEXT NOT NULL CHECK (kind IN ('todos', 'perfil', 'equipe', 'usuario')),
    value   TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (doc_id, kind, value)
);

CREATE TABLE IF NOT EXISTS ai_knowledge_chunks (
    id            BIGSERIAL PRIMARY KEY,
    doc_id        BIGINT NOT NULL REFERENCES ai_knowledge_documents(id) ON DELETE CASCADE,
    version       INTEGER NOT NULL,
    ord           INTEGER NOT NULL,
    content       TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    embedding     REAL[],
    tsv           TSVECTOR GENERATED ALWAYS AS (to_tsvector('portuguese', content)) STORED,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (doc_id, version, ord)
);
CREATE INDEX IF NOT EXISTS idx_ai_kchunk_doc ON ai_knowledge_chunks (doc_id, version);
CREATE INDEX IF NOT EXISTS idx_ai_kchunk_tsv ON ai_knowledge_chunks USING GIN (tsv);

-- Integrações MCP ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ai_integrations (
    id                BIGSERIAL PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE CHECK (char_length(name) BETWEEN 1 AND 80),
    description       TEXT NOT NULL DEFAULT '',
    url               TEXT NOT NULL,
    transport         TEXT NOT NULL DEFAULT 'streamable_http' CHECK (transport IN ('streamable_http')),
    auth_type         TEXT NOT NULL DEFAULT 'bearer' CHECK (auth_type IN ('none', 'bearer', 'header')),
    auth_header_name  TEXT,
    credentials_enc   TEXT,
    active            BOOLEAN NOT NULL DEFAULT FALSE,
    allowed_profiles  TEXT[] NOT NULL DEFAULT ARRAY['admin']::TEXT[],
    max_calls_per_minute INTEGER NOT NULL DEFAULT 30 CHECK (max_calls_per_minute BETWEEN 1 AND 600),
    timeout_s         INTEGER NOT NULL DEFAULT 30 CHECK (timeout_s BETWEEN 1 AND 120),
    -- Link do negócio: {id} vira o id do negócio (ex.: https://comercialcruzeiro.bwipo.com/deals/{id}).
    deal_url_template TEXT,
    protocol_version  TEXT,
    server_info       JSONB,
    last_check_at     TIMESTAMPTZ,
    last_status       TEXT,
    last_error        TEXT,
    last_latency_ms   INTEGER,
    catalog_updated_at TIMESTAMPTZ,
    created_by        INTEGER,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ai_integration_errors (
    id              BIGSERIAL PRIMARY KEY,
    integration_id  BIGINT NOT NULL REFERENCES ai_integrations(id) ON DELETE CASCADE,
    at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    operation       TEXT NOT NULL,
    message         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ai_interr ON ai_integration_errors (integration_id, at DESC);

CREATE TABLE IF NOT EXISTS ai_integration_tools (
    id                  BIGSERIAL PRIMARY KEY,
    integration_id      BIGINT NOT NULL REFERENCES ai_integrations(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    title               TEXT,
    description         TEXT NOT NULL DEFAULT '',
    input_schema        JSONB NOT NULL DEFAULT '{}'::jsonb,
    annotations         JSONB NOT NULL DEFAULT '{}'::jsonb,
    schema_hash         TEXT NOT NULL,
    classification      TEXT NOT NULL CHECK (classification IN ('leitura', 'escrita', 'comunicacao_externa')),
    classification_auto TEXT NOT NULL CHECK (classification_auto IN ('leitura', 'escrita', 'comunicacao_externa')),
    enabled             BOOLEAN NOT NULL DEFAULT FALSE,
    allowed_profiles    TEXT[] NOT NULL DEFAULT ARRAY['admin']::TEXT[],
    -- sem_garantia: não dá para garantir escopo -> só quem tem nível "total".
    -- livre: não traz dado de cliente/consultor (ex.: lista de etapas).
    -- por_dono: o serviço força o dono no argumento e confere o dono em cada item da resposta.
    scope_policy        TEXT NOT NULL DEFAULT 'sem_garantia' CHECK (scope_policy IN ('sem_garantia', 'livre', 'por_dono')),
    owner_arg           TEXT,
    owner_result_path   TEXT,
    items_path          TEXT,
    deal_id_arg         TEXT,
    state_tool          TEXT,
    state_id_arg        TEXT,
    -- O admin atesta que a escrita não dispara comunicação com cliente. Sem isso, escrita fica bloqueada.
    no_comm_side_effects BOOLEAN NOT NULL DEFAULT FALSE,
    max_calls_per_run   INTEGER NOT NULL DEFAULT 5 CHECK (max_calls_per_run BETWEEN 1 AND 50),
    needs_review        BOOLEAN NOT NULL DEFAULT FALSE,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    removed_at          TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (integration_id, name)
);

-- Ferramenta por usuário: liga/desliga individual sem ampliar o perfil.
CREATE TABLE IF NOT EXISTS ai_user_tool_permissions (
    user_id     INTEGER NOT NULL,
    tool_key    TEXT NOT NULL,
    allowed     BOOLEAN NOT NULL,
    updated_by  INTEGER,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, tool_key)
);

-- Consumo e limites ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ai_model_prices (
    id                   BIGSERIAL PRIMARY KEY,
    model                TEXT NOT NULL,
    input_per_1m         NUMERIC(12, 6) NOT NULL CHECK (input_per_1m >= 0),
    cached_input_per_1m  NUMERIC(12, 6) NOT NULL DEFAULT 0 CHECK (cached_input_per_1m >= 0),
    output_per_1m        NUMERIC(12, 6) NOT NULL CHECK (output_per_1m >= 0),
    effective_from       DATE NOT NULL,
    source               TEXT NOT NULL,
    created_by           INTEGER,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (model, effective_from)
);

CREATE TABLE IF NOT EXISTS ai_usage (
    id                   BIGSERIAL PRIMARY KEY,
    user_id              INTEGER NOT NULL,
    equipe               TEXT,
    conversation_id      BIGINT,
    message_id           BIGINT,
    run_id               UUID,
    kind                 TEXT NOT NULL CHECK (kind IN ('resposta', 'resumo', 'titulo', 'teste_modelo', 'embedding_busca', 'embedding_indexacao')),
    model                TEXT NOT NULL,
    input_tokens         INTEGER NOT NULL DEFAULT 0,
    cached_input_tokens  INTEGER NOT NULL DEFAULT 0,
    output_tokens        INTEGER NOT NULL DEFAULT 0,
    reasoning_tokens     INTEGER NOT NULL DEFAULT 0,
    cost_usd             NUMERIC(14, 6),
    price_id             BIGINT REFERENCES ai_model_prices(id),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_ai_usage_at ON ai_usage (created_at);
CREATE INDEX IF NOT EXISTS idx_ai_usage_user ON ai_usage (user_id, created_at);

-- scope: global (scope_id '') | usuario (app_users.id) | equipe (nome do grupo).
CREATE TABLE IF NOT EXISTS ai_usage_limits (
    scope               TEXT NOT NULL CHECK (scope IN ('global', 'usuario', 'equipe')),
    scope_id            TEXT NOT NULL DEFAULT '',
    monthly_budget_usd  NUMERIC(12, 2),
    daily_budget_usd    NUMERIC(12, 2),
    monthly_requests    INTEGER,
    daily_requests      INTEGER,
    monthly_tokens      BIGINT,
    updated_by          INTEGER,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (scope, scope_id)
);

-- Ações no CRM -----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ai_pending_actions (
    id               UUID PRIMARY KEY,
    user_id          INTEGER NOT NULL,
    conversation_id  BIGINT NOT NULL REFERENCES ai_conversations(id) ON DELETE CASCADE,
    message_id       BIGINT,
    integration_id   BIGINT NOT NULL REFERENCES ai_integrations(id) ON DELETE CASCADE,
    tool_name        TEXT NOT NULL,
    args             JSONB NOT NULL,
    args_hash        TEXT NOT NULL,
    deal_id          TEXT,
    deal_url         TEXT,
    state_hash       TEXT,
    before_values    JSONB NOT NULL DEFAULT '{}'::jsonb,
    after_values     JSONB NOT NULL DEFAULT '{}'::jsonb,
    summary          TEXT NOT NULL DEFAULT '',
    consequences     TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'pendente' CHECK (status IN
                        ('pendente', 'executando', 'executada', 'falhou', 'expirada', 'cancelada', 'reconfirmar')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ NOT NULL,
    decided_at       TIMESTAMPTZ,
    executed_at      TIMESTAMPTZ,
    result           JSONB,
    error            TEXT
);
-- Uma proposta ativa por (usuário, ferramenta, parâmetros): evita duplicidade.
CREATE UNIQUE INDEX IF NOT EXISTS idx_ai_pact_unica ON ai_pending_actions (user_id, tool_name, args_hash)
    WHERE status IN ('pendente', 'executando');
CREATE INDEX IF NOT EXISTS idx_ai_pact_user ON ai_pending_actions (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ai_tool_executions (
    id               BIGSERIAL PRIMARY KEY,
    run_id           UUID,
    user_id          INTEGER NOT NULL,
    conversation_id  BIGINT,
    message_id       BIGINT,
    source           TEXT NOT NULL CHECK (source IN ('painel', 'mcp', 'conhecimento', 'sistema')),
    integration_id   BIGINT,
    tool_name        TEXT NOT NULL,
    args             JSONB NOT NULL DEFAULT '{}'::jsonb,
    status           TEXT NOT NULL CHECK (status IN ('ok', 'negado', 'erro', 'bloqueado', 'timeout', 'proposta')),
    detail           TEXT,
    duration_ms      INTEGER,
    result_chars     INTEGER,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_ai_toolex_at ON ai_tool_executions (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ai_toolex_user ON ai_tool_executions (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ai_audit_logs (
    id           BIGSERIAL PRIMARY KEY,
    at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    actor_id     INTEGER,
    actor_name   TEXT NOT NULL DEFAULT '',
    action       TEXT NOT NULL,
    target_type  TEXT,
    target_id    TEXT,
    details      JSONB NOT NULL DEFAULT '{}'::jsonb,
    ip           TEXT
);
CREATE INDEX IF NOT EXISTS idx_ai_audit_at ON ai_audit_logs (at DESC);
CREATE INDEX IF NOT EXISTS idx_ai_audit_action ON ai_audit_logs (action, at DESC);
CREATE INDEX IF NOT EXISTS idx_ai_audit_actor ON ai_audit_logs (actor_id, at DESC);

CREATE TABLE IF NOT EXISTS ai_feedback (
    id          BIGSERIAL PRIMARY KEY,
    message_id  BIGINT NOT NULL REFERENCES ai_messages(id) ON DELETE CASCADE,
    user_id     INTEGER NOT NULL,
    rating      SMALLINT NOT NULL CHECK (rating IN (-1, 1)),
    comment     TEXT NOT NULL DEFAULT '' CHECK (char_length(comment) <= 2000),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (message_id, user_id)
);

CREATE TABLE IF NOT EXISTS ai_knowledge_gaps (
    id               BIGSERIAL PRIMARY KEY,
    user_id          INTEGER NOT NULL,
    conversation_id  BIGINT REFERENCES ai_conversations(id) ON DELETE SET NULL,
    message_id       BIGINT,
    question         TEXT NOT NULL,
    reason           TEXT NOT NULL CHECK (reason IN ('sem_fundamento', 'avaliacao_negativa', 'busca_vazia')),
    detail           TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'aberta' CHECK (status IN ('aberta', 'resolvida', 'ignorada')),
    resolved_by      INTEGER,
    resolved_doc_id  BIGINT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_ai_gaps_status ON ai_knowledge_gaps (status, created_at DESC);
