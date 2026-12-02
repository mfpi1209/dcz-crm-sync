-- MCP com login OAuth 2.1 (01/12/2026): o MCP do Bwipo não aceita token de API, só OAuth
-- (authorization code + PKCE, registro dinâmico de cliente, refresh token).
-- Tokens e segredo do cliente ficam cifrados (Fernet, chave fora do banco). Só criação de colunas.
ALTER TABLE ai_integrations DROP CONSTRAINT IF EXISTS ai_integrations_auth_type_check;
ALTER TABLE ai_integrations ADD CONSTRAINT ai_integrations_auth_type_check
    CHECK (auth_type IN ('none', 'bearer', 'header', 'oauth'));

ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_client_id TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_client_secret_enc TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_redirect_uri TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_access_enc TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_refresh_enc TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_expires_at TIMESTAMPTZ;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_scope TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_connected_by INTEGER;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_connected_by_name TEXT;
ALTER TABLE ai_integrations ADD COLUMN IF NOT EXISTS oauth_connected_at TIMESTAMPTZ;
