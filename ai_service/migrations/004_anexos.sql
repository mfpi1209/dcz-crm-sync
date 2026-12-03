-- Anexos do chat (imagens e documentos). Blobs ficam em tabela própria para a listagem não carregar bytes.
CREATE TABLE IF NOT EXISTS ai_attachments (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id          INT NOT NULL,
    conversation_id  BIGINT NULL REFERENCES ai_conversations(id) ON DELETE CASCADE,
    tipo             TEXT NOT NULL CHECK (tipo IN ('imagem', 'arquivo')),
    nome             TEXT NOT NULL DEFAULT '',
    mime             TEXT NOT NULL DEFAULT '',
    tamanho          INT NOT NULL DEFAULT 0,
    sha256           TEXT NOT NULL DEFAULT '',
    formato          TEXT NOT NULL DEFAULT '',
    texto_extraido   TEXT,
    caracteres       INT,
    linhas           INT,
    truncado         BOOLEAN NOT NULL DEFAULT FALSE,
    largura          INT,
    altura           INT,
    criado_em        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expira_em        TIMESTAMPTZ NOT NULL,
    apagado_em       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_ai_att_user ON ai_attachments (user_id, criado_em);
CREATE INDEX IF NOT EXISTS idx_ai_att_expira ON ai_attachments (expira_em) WHERE apagado_em IS NULL;

CREATE TABLE IF NOT EXISTS ai_attachment_blobs (
    attachment_id  UUID PRIMARY KEY REFERENCES ai_attachments(id) ON DELETE CASCADE,
    original       BYTEA NOT NULL,
    para_modelo    BYTEA
);

CREATE TABLE IF NOT EXISTS ai_message_attachments (
    message_id     BIGINT NOT NULL REFERENCES ai_messages(id) ON DELETE CASCADE,
    attachment_id  UUID NOT NULL REFERENCES ai_attachments(id) ON DELETE CASCADE,
    ordem          SMALLINT NOT NULL DEFAULT 0,
    PRIMARY KEY (message_id, attachment_id)
);
