-- Ferramentas de análise de planilha: execução registrada com a origem própria 'planilha'.
ALTER TABLE ai_tool_executions DROP CONSTRAINT IF EXISTS ai_tool_executions_source_check;
ALTER TABLE ai_tool_executions ADD CONSTRAINT ai_tool_executions_source_check
    CHECK (source IN ('painel', 'mcp', 'conhecimento', 'sistema', 'planilha'));
