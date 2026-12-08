-- MCP externo (08/12/2026): banco próprio `dcz_mcp`. Nada aqui toca nas tabelas do painel nem do assistente.
-- Usuário = app_users.id do painel (sem cópia de usuários). Equipe = nome do grupo da Premiação.

CREATE TABLE IF NOT EXISTS mcp_settings (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL,
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Liberação individual (bloqueado por padrão: sem linha = sem acesso).
CREATE TABLE IF NOT EXISTS mcp_user_access (
    user_id BIGINT PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    perfil TEXT CHECK (perfil IN ('admin', 'gestao', 'consultor')),
    automacao BOOLEAN NOT NULL DEFAULT FALSE,
    observacao TEXT NOT NULL DEFAULT '',
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS mcp_profile_permissions (
    perfil TEXT NOT NULL CHECK (perfil IN ('admin', 'gestao', 'consultor')),
    recurso TEXT NOT NULL,
    acao TEXT NOT NULL CHECK (acao IN ('leitura', 'escrita')),
    nivel TEXT NOT NULL CHECK (nivel IN ('bloqueado', 'proprio', 'equipe', 'total')),
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (perfil, recurso, acao)
);

CREATE TABLE IF NOT EXISTS mcp_user_permissions (
    user_id BIGINT NOT NULL,
    recurso TEXT NOT NULL,
    acao TEXT NOT NULL CHECK (acao IN ('leitura', 'escrita')),
    nivel TEXT NOT NULL CHECK (nivel IN ('bloqueado', 'proprio', 'equipe', 'total')),
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, recurso, acao)
);

-- Gestor → equipes que gerencia (membros vêm da Premiação, pelo gateway do painel).
CREATE TABLE IF NOT EXISTS mcp_manager_teams (
    user_id BIGINT NOT NULL,
    equipe TEXT NOT NULL,
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, equipe)
);

-- Ferramenta ligada/desligada. Sem linha = padrão do catálogo (leitura ligada, escrita desligada).
CREATE TABLE IF NOT EXISTS mcp_tool_settings (
    tool TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL,
    exigir_confirmacao BOOLEAN NOT NULL DEFAULT FALSE,
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS mcp_user_tool_permissions (
    user_id BIGINT NOT NULL,
    tool TEXT NOT NULL,
    allowed BOOLEAN NOT NULL,
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, tool)
);

-- Clientes OAuth (registro dinâmico, documento de metadados ou cadastro manual).
CREATE TABLE IF NOT EXISTS mcp_clients (
    client_id TEXT PRIMARY KEY,
    tipo TEXT NOT NULL CHECK (tipo IN ('dcr', 'cimd', 'estatico')),
    nome TEXT NOT NULL DEFAULT '',
    redirect_uris TEXT[] NOT NULL,
    plataforma TEXT NOT NULL DEFAULT 'outro',
    status TEXT NOT NULL DEFAULT 'ativo' CHECK (status IN ('ativo', 'bloqueado')),
    metadata JSONB NOT NULL DEFAULT '{}',
    registrado_ip TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMPTZ,
    cimd_buscado_em TIMESTAMPTZ
);

-- Regras por cliente externo: alvo = 'plataforma:<p>' ou 'cliente:<client_id>'; recurso '*' = todos.
CREATE TABLE IF NOT EXISTS mcp_client_rules (
    id BIGSERIAL PRIMARY KEY,
    alvo TEXT NOT NULL,
    recurso TEXT NOT NULL,
    leitura BOOLEAN NOT NULL,
    escrita BOOLEAN NOT NULL,
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (alvo, recurso)
);

-- Exposição de dados por categoria: alvo = 'global', 'plataforma:<p>' ou 'cliente:<id>'.
CREATE TABLE IF NOT EXISTS mcp_privacy_rules (
    id BIGSERIAL PRIMARY KEY,
    alvo TEXT NOT NULL,
    categoria TEXT NOT NULL,
    modo TEXT NOT NULL CHECK (modo IN ('completo', 'mascarado', 'bloqueado')),
    updated_by BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (alvo, categoria)
);

-- Restrições da base de conhecimento só para o MCP (o assistente continua vendo).
CREATE TABLE IF NOT EXISTS mcp_kb_rules (
    id BIGSERIAL PRIMARY KEY,
    tipo TEXT NOT NULL CHECK (tipo IN ('categoria', 'documento')),
    valor TEXT NOT NULL,
    created_by BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tipo, valor)
);

-- Conexões (uma por autorização OAuth ou credencial de automação). Tokens opacos só como hash.
CREATE TABLE IF NOT EXISTS mcp_sessions (
    id UUID PRIMARY KEY,
    user_id BIGINT NOT NULL,
    client_id TEXT NOT NULL,
    plataforma TEXT NOT NULL DEFAULT 'outro',
    tipo TEXT NOT NULL CHECK (tipo IN ('oauth', 'automacao')),
    escopos TEXT[] NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ultimo_uso_em TIMESTAMPTZ,
    ultimo_ip TEXT,
    expira_em TIMESTAMPTZ NOT NULL,
    revogada_em TIMESTAMPTZ,
    revogada_por BIGINT,
    motivo_revogacao TEXT
);
CREATE INDEX IF NOT EXISTS idx_mcp_sessions_user ON mcp_sessions (user_id) WHERE revogada_em IS NULL;

CREATE TABLE IF NOT EXISTS mcp_tokens (
    hash TEXT PRIMARY KEY,
    session_id UUID NOT NULL REFERENCES mcp_sessions(id) ON DELETE CASCADE,
    tipo TEXT NOT NULL CHECK (tipo IN ('acesso', 'renovacao', 'automacao')),
    expira_em TIMESTAMPTZ NOT NULL,
    usado_em TIMESTAMPTZ,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_mcp_tokens_sessao ON mcp_tokens (session_id);

-- Credenciais de automação (n8n): só ADMIN da equipe de TI; escopo próprio (lista de ferramentas).
CREATE TABLE IF NOT EXISTS mcp_automation_credentials (
    id UUID PRIMARY KEY,
    session_id UUID NOT NULL UNIQUE REFERENCES mcp_sessions(id) ON DELETE CASCADE,
    owner_user_id BIGINT NOT NULL,
    nome TEXT NOT NULL,
    prefixo TEXT NOT NULL,
    ferramentas TEXT[] NOT NULL,
    ips TEXT[] NOT NULL DEFAULT '{}',
    criado_por BIGINT NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Ações que pedem confirmação do operador (e privilégios, que pedem confirmação reforçada no painel).
CREATE TABLE IF NOT EXISTS mcp_pending_actions (
    id UUID PRIMARY KEY,
    user_id BIGINT NOT NULL,
    session_id UUID,
    client_id TEXT,
    plataforma TEXT,
    tool TEXT NOT NULL,
    risco TEXT NOT NULL,
    args JSONB NOT NULL,
    args_hash TEXT NOT NULL,
    estado_hash TEXT,
    previa JSONB NOT NULL DEFAULT '{}',
    status TEXT NOT NULL CHECK (status IN ('pendente', 'executando', 'executada', 'falhou', 'cancelada',
                                           'expirada', 'estado_mudou', 'negada')),
    codigo TEXT NOT NULL,
    so_admin_confirma BOOLEAN NOT NULL DEFAULT FALSE,
    exige_outro_admin BOOLEAN NOT NULL DEFAULT FALSE,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expira_em TIMESTAMPTZ NOT NULL,
    confirmado_por BIGINT,
    confirmado_em TIMESTAMPTZ,
    resultado JSONB,
    erro TEXT,
    finalizado_em TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_mcp_pend_dedupe ON mcp_pending_actions (user_id, tool, args_hash)
    WHERE status = 'pendente';
CREATE INDEX IF NOT EXISTS idx_mcp_pend_user ON mcp_pending_actions (user_id, criado_em DESC);

-- Auditoria: parâmetros já sanitizados; nunca o conteúdo pessoal devolvido (só tamanhos e contagens).
CREATE TABLE IF NOT EXISTS mcp_audit (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    evento TEXT NOT NULL,
    user_id BIGINT,
    ator_id BIGINT,
    client_id TEXT,
    plataforma TEXT,
    session_id UUID,
    ferramenta TEXT,
    parametros JSONB,
    escopo TEXT,
    status TEXT NOT NULL,
    motivo TEXT,
    duracao_ms INT,
    resultado_meta JSONB,
    ip TEXT
);
CREATE INDEX IF NOT EXISTS idx_mcp_audit_ts ON mcp_audit (ts DESC);
CREATE INDEX IF NOT EXISTS idx_mcp_audit_user ON mcp_audit (user_id, ts DESC);
CREATE INDEX IF NOT EXISTS idx_mcp_audit_ferramenta ON mcp_audit (ferramenta, ts DESC);

-- Padrões seguros: serviço ativo; cliente desconhecido só lê; contato e documento mascarados.
INSERT INTO mcp_settings (key, value) VALUES ('ativo', 'true') ON CONFLICT DO NOTHING;
INSERT INTO mcp_client_rules (alvo, recurso, leitura, escrita) VALUES ('plataforma:outro', '*', TRUE, FALSE)
    ON CONFLICT DO NOTHING;
INSERT INTO mcp_privacy_rules (alvo, categoria, modo) VALUES
    ('global', 'nome', 'completo'), ('global', 'telefone', 'mascarado'), ('global', 'email', 'mascarado'),
    ('global', 'documento', 'mascarado'), ('global', 'rgm', 'completo'), ('global', 'academico', 'completo'),
    ('global', 'financeiro', 'completo'), ('global', 'bancario', 'mascarado'), ('global', 'sensivel', 'bloqueado')
    ON CONFLICT DO NOTHING;
