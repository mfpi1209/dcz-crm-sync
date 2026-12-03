-- Análise de planilhas grandes: estado do preparo no worker, perfil das colunas e origem do anexo.
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS analise TEXT NULL
    CHECK (analise IN ('pendente', 'preparando', 'pronta', 'erro'));
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS analise_erro TEXT;
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS analise_em TIMESTAMPTZ;
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS perfil JSONB;
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS conteudo_hash TEXT;
ALTER TABLE ai_attachments ADD COLUMN IF NOT EXISTS origem TEXT NOT NULL DEFAULT 'usuario'
    CHECK (origem IN ('usuario', 'gerado'));
CREATE INDEX IF NOT EXISTS idx_ai_att_analise ON ai_attachments (analise) WHERE analise IN ('pendente', 'preparando');
