# MCP externo — relatório de testes (08/12/2026)

Máquina de desenvolvimento (Windows), sem acesso a produção. Postgres real descartável (pgserver), Redis
simulado (fakeredis com Lua), painel, base de conhecimento e plataformas simulados. Nenhum banco, API ou
painel de produção foi tocado.

## Como rodar

```
cd mcp_service
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\python -m pytest -q
```
Painel: `python -m pytest tests/test_mcp_externo.py tests/test_ci_workflow.py -q` (venv do painel).
Assistente: `cd ai_service; .venv\Scripts\python -m pytest tests/test_interno_mcp.py -q`.
Front: `cd frontend; npx vitest run src/paginas/mcp src/paginas/McpConexoes.test.tsx --maxWorkers=2`.

## Resultados

| Suíte | Resultado | Observação |
|---|---|---|
| `mcp_service` (pytest) | **80 passando** | OAuth 17, permissões 17, ações 12, privacidade 8, infraestrutura e carga 15, catálogo 2, regressão da revisão de segurança 10 |
| Painel, suíte completa (pytest) | **2615 passando, 45 pulados**, 1 falha corrigida depois (`test_repasse_sem_taxa_para_quem_nao_e_admin`: o mock reaproveitava o mesmo dicionário) | os afetados rodados de novo: 1701 passando (`test_mcp_externo` 19, navegação, front novo, permissão de rotas, assistente, CI) |
| `ai_service`, suíte completa | **306 passando** (inclui os 4 novos de `test_interno_mcp.py`) | o Assistente IA continua igual |
| Front (Vitest) | **1488 passando em 105 arquivos**; `tsc --noEmit` sem erros; `npm run build` ok | 44 testes novos das telas do MCP |
| Provas de conceito da revisão de segurança | 12 de 13 passaram a falhar (defeito fechado) | a 13ª liga o proxy confiável na própria prova; ver `SEGURANCA.md`, M1 |

Defeitos achados pelos testes durante o desenvolvimento e corrigidos: revogação por reuso da renovação desfeita junto
com a transação; telefone confundido com CPF; corrida no semáforo do Redis (3 chamadas simultâneas ao painel com
limite 2) → Lua atômico; limite de registro dinâmico por IP baixo demais.

## O que cada exigência da especificação tem de teste

| Exigência | Testes |
|---|---|
| Isolamento entre consultores | `test_permissoes::test_isolamento_entre_consultores`, `test_mcp_externo::test_gateway_aplica_escopo_e_tira_pii_e_segredos` |
| Isolamento entre equipes | `test_permissoes::test_isolamento_entre_equipes_e_gestor` (gestor sem equipe cai para "próprio") |
| Acesso global do ADMIN | `test_permissoes::test_admin_total` |
| Acesso indevido | `test_permissoes::test_consultor_nao_ve_agregados_da_empresa`, `test_mcp_externo::test_gateway_confere_ferramenta_recurso_e_nivel_do_token`, `test_gateway_agregado_exige_total` |
| Revogação imediata | `test_permissoes::test_revogacao_imediata_ao_remover_acesso`, `test_mudanca_de_permissao_vale_na_hora`, `test_ferramenta_desligada_e_cliente_bloqueado`, `test_oauth::test_revogacao_rfc7009_vale_na_hora`, `test_infra::test_automacao_perde_valor_quando_dono_perde_automacao` |
| Tokens expirados / forjados / reaproveitados | `test_oauth::test_token_vencido`, `test_atestado_forjado_ou_de_outro_pedido`, `test_pkce_errado_e_codigo_de_uso_unico`, `test_renovacao_rotativa_e_reuso_revoga`, `test_renovacao_de_outro_cliente_recusada`, `test_mcp_externo::test_tokens_cruzados_com_o_servico` |
| Manipulação de parâmetros | `test_permissoes::test_parametro_manipulado_nao_amplia_escopo` (campos extras, SQL na data, página fora do limite, RGM de outro), `test_catalogo::test_regras_fixas_do_catalogo` (schemas estritos) |
| Vazamento de dados pessoais | `test_privacidade` (7 unitários + ponta a ponta), `test_infra::test_auditoria_registra_e_nao_guarda_token`, `test_infra::test_base_de_conhecimento` |
| Cache entre usuários | `test_infra::test_cache_isolado_por_usuario` |
| Confirmação de ações e idempotência | `test_acoes` (pendente, só o solicitante confirma, código na destrutiva, estado mudou, expirada, permissão revalidada, conexão revogada, confirmar duas vezes não repete, pedido repetido não duplica, operacional sem repetir) |
| Elevação de privilégio | `test_acoes::test_privilegio_para_si_exige_outro_admin`, `test_consultor_nao_propoe_privilegio`, `test_permissoes::test_perfil_admin_no_mcp_exige_admin_no_painel`, `test_personalizacao_nao_passa_do_teto`, `test_token_mcp_nao_acessa_a_api_de_gestao`, `test_confirmacao_reforcada_para_ampliar` |
| Restrição do n8n | `test_oauth::test_n8n_nao_conecta_por_oauth`, `test_infra::test_credencial_de_automacao`, `test_automacao_so_admin_de_ti`, `test_automacao_com_lista_de_ips` |
| Compatibilidade MCP | `test_oauth::test_descoberta`, `test_sem_token_401_com_resource_metadata`, `test_infra::test_protocolo_2026_e_legado` (2026-07-28 e 2025-06-18, Origin), `test_ferramentas_tem_schema_estrito`, `test_oauth::test_cimd_bloqueia_endereco_interno`, `test_plataformas` |
| Login do painel no OAuth | `test_mcp_externo` (sem sessão, com sessão, senha de outra pessoa, nonce, força bruta, "Entrar como", emergência, troca de senha, negar, cabeçalhos anti-iframe) |
| Estabilidade do painel e carga | `test_infra::test_concorrencia_muitos_usuarios` (20 usuários × 5 chamadas: o painel nunca recebe mais de 2 ao mesmo tempo), `test_painel_ocupado_nao_sobrecarrega`, `test_painel_fora_do_ar`, `test_limite_por_usuario` |
| Estabilidade do Assistente IA | suíte completa do `ai_service` + `tests/test_assistente_ia.py` (o refactor de `membros_das_equipes`) |
| Desligamento emergencial | `test_infra::test_desligamento_emergencial` |

## Não coberto aqui (depende do ambiente real)

- Conexão ponta a ponta com ChatGPT, Claude, Gemini, Cursor e n8n reais: precisa do domínio público HTTPS (seção 7 do README).
- Latência do painel real com o MCP em uso: rodar `mcp_service/scripts/carga.py` no piloto, fora do horário de pico, com `--painel https://<painel>/health`.
- Redis real com vários processos: o semáforo é um script Lua atômico (testado no fakeredis com Lua); conferir no piloto com `MCP_WEB_WORKERS=2`.
