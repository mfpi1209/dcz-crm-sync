-- requires: vector
-- Só roda se a extensão pgvector estiver disponível no servidor. Sem ela, a busca usa
-- a coluna REAL[] (similaridade calculada no serviço) + busca textual. Ver docs/assistente-ia.
CREATE EXTENSION IF NOT EXISTS vector;
ALTER TABLE ai_knowledge_chunks ADD COLUMN IF NOT EXISTS embedding_vec vector(1536);
CREATE INDEX IF NOT EXISTS idx_ai_kchunk_vec ON ai_knowledge_chunks
    USING hnsw (embedding_vec vector_cosine_ops);
