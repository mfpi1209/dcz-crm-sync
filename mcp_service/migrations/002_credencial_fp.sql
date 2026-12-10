-- Revisão de segurança (08/12/2026): impressão da senha do painel no momento da conexão.
-- Se a senha mudar no painel (troca ou redefinição pelo admin), a conexão é revogada na próxima chamada.
ALTER TABLE mcp_sessions ADD COLUMN IF NOT EXISTS credencial_fp TEXT;
