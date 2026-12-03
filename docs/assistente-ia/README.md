# Assistente IA corporativo — arquitetura, implantação e rollback

Implementado em 30/11/2026 na branch `feat/assistente-ia`. Decisão registrada no topo do `AGENTS.md`.
Nada aqui está em produção: o deploy depende de autorização do usuário e dos passos da seção 6.

## 1. Arquitetura

```
Navegador (/app/assistente_ia, React)
   │ 1. GET /api/assistente/sessao  (cookie do painel)  ──► Flask (painel)  ── token HS256 5 min
   │ 2. chamadas + streaming SSE com Bearer             ──► /ai  ──► ai_service (FastAPI, 2 processos)
   │                                                               │  ├─ OpenAI Responses API (só backend)
   │                                                               │  ├─ MCPs cadastrados (Streamable HTTP, SSRF-safe)
   │                                                               │  ├─ Postgres dcz_ai (pool 2 por processo)
   │                                                               │  └─ Redis (prefixo dczai:) vagas, filas, cache, orçamento
   │                                                               └─► gateway do painel /api/assistente/interno/* (token 60 s)
   │                                                                    roda a rota do dashboard com a sessão do usuário,
   │                                                                    aplica o escopo e tira CPF/telefone/e-mail
   └── ai_service worker (AI_ROLE=worker): indexação da base (nice 10, 1 por vez) e monitoramento dos MCPs
```

- **Painel (Flask):** só autentica (emite o token), autoriza (página `assistente_ia`, flag) e serve dados pelo gateway. A geração nunca ocupa thread do Gunicorn.
- **Serviço (`ai_service/`):** independente (imagem, deploy, ciclo de vida). Reiniciar o serviço não afeta o painel; reiniciar o painel só interrompe novas consultas de dados.
- **Execução de uma pergunta:** POST da mensagem → reserva de orçamento → fila com vaga (Redis) → laço do agente (modelo ↔ ferramentas, com limites) → eventos num Redis Stream → SSE para o navegador (reconecta pelo `Last-Event-ID`). Cancelar = chave no Redis. Processo que cai: vagas vencem em 60 s e a mensagem vira "erro, tente de novo" em até 2 min.

## 2. Funcionalidades

| Área | O que existe |
| --- | --- |
| Chat | histórico individual, nova conversa, busca (título e conteúdo), renomear, excluir, grupos por data, streaming, Markdown seguro (tabelas, listas, links só http(s)/painel), fontes, copiar resposta e mensagem sugerida, estados operacionais ("Consultando CRM"...), parar, tentar de novo, erros amigáveis, cartões de confirmação, sugestões por perfil, avaliação 👍/👎, responsivo |
| Agente | Responses API com `store=False`, ferramentas por função, limite de rodadas/chamadas/tokens/tempo, resumo progressivo de conversa longa (histórico original intacto), regras fixas no código contra injeção, raciocínio nunca exibido |
| Dados do painel | 13 ferramentas só leitura (ver seção 4) |
| MCP | cadastro, credencial cifrada (Fernet, chave fora do banco), teste de conexão, catálogo controlado (novas desligadas, schema mudou → revisão), classificação leitura/escrita/comunicação, permissões por perfil e usuário, limite por minuto, timeout, histórico de erros, monitoramento a cada 10 min |
| Ações | proposta → cartão (negócio, link, antes/depois, consequências) → confirmação; hash de parâmetros e estado, expiração, idempotência, revalidação de permissão, nova confirmação se o negócio mudou; nunca simula sucesso |
| Conhecimento | texto, PDF, DOCX, XLSX/CSV, TXT/MD, links, dados JSON; versões, publicação explícita, visibilidade por todos/perfil/equipe/usuário, validade, indexação em segundo plano, busca híbrida (vetor + texto) filtrada por autorização no SQL |
| Gestão | Geral, Integrações MCP, Base de conhecimento, Permissões, Consumo (limites e tarifas), Indicadores, Conversas (supervisão), Lacunas, Auditoria, Saúde |

## 3. Endpoints

**Painel (Flask, `routes/assistente_ia.py`)**
- `GET /api/assistente/sessao` — página `assistente_ia` (ou admin); devolve `{token, expira_em_s, url}`.
- `GET /api/assistente/interno/identidade`, `POST .../equipes`, `GET .../listas/<usuarios|equipes>`, `POST .../ferramentas/<nome>` — só com token do serviço.

**Serviço (`ai_service`, prefixo público `/ai`)** — todos com `Authorization: Bearer <token do painel>`
- Chat: `GET /api/eu`; `GET|POST /api/conversas`; `GET|PATCH|DELETE /api/conversas/{id}`; `POST /api/conversas/{id}/mensagens`; `GET /api/execucoes/{run}/eventos` (SSE); `POST /api/execucoes/{run}/cancelar`; `POST /api/mensagens/{id}/tentar-de-novo`; `POST /api/mensagens/{id}/avaliacao`; `POST /api/acoes/{id}/confirmar|cancelar`.
- Admin: `GET|PUT /api/admin/config`; `GET /api/admin/modelos`; `POST /api/admin/modelos/testar`; `GET /api/admin/permissoes`; `PUT /api/admin/permissoes/perfil|usuario`; `PUT /api/admin/usuarios/{id}/perfil|equipes|ferramentas`; `GET /api/admin/painel/usuarios|equipes`; `GET /api/admin/consumo`; `GET|PUT /api/admin/limites`; `GET|POST /api/admin/tarifas`, `DELETE /api/admin/tarifas/{id}`; `GET /api/admin/indicadores`; `GET /api/admin/auditoria`; `GET /api/admin/saude`; `DELETE /api/admin/conversas/{id}`.
- Integrações: `GET|POST /api/admin/integracoes`; `PATCH|DELETE /api/admin/integracoes/{id}`; `POST .../{id}/testar`; `POST .../{id}/catalogo`; `GET .../{id}/ferramentas`; `GET .../{id}/erros`; `PATCH /api/admin/integracoes/ferramentas/{tool_id}`; login no CRM (OAuth): `POST .../{id}/oauth/iniciar` (devolve o endereço de login), `POST .../{id}/oauth/desconectar` e `GET /api/integracoes/oauth/retorno` (sem token: autenticado pelo `state` de uso único; volta para `/app/assistente_ia?mcp=conectado|erro`).
- Conhecimento: `GET|POST /api/conhecimento/docs`; `GET|PATCH|DELETE /api/conhecimento/docs/{id}`; `POST .../{id}/versao|publicar|despublicar|reindexar`; `GET .../{id}/original`.
- Supervisão: `GET /api/supervisao/conversas`, `GET /api/supervisao/conversas/{id}`, `GET /api/supervisao/lacunas`, `PATCH /api/supervisao/lacunas/{id}`.
- Sem token: `GET /health`, `GET /ready`.

## 4. Ferramentas do assistente

| Ferramenta | Rota do painel reaproveitada | Recurso | Observação |
| --- | --- | --- | --- |
| `painel_vendas_resumo` | `/api/bwipo/painel` | vendas | KPIs da empresa só com nível total; abaixo disso, só as linhas do escopo |
| `painel_vendas_matriculas` | `/api/bwipo/painel` | vendas | paginada (50), sem CPF/telefone |
| `painel_consultar_rgm` | `/api/bwipo/painel/rgm` | vendas | negado se a venda é de fora do escopo |
| `painel_performance` | `/api/minha-performance/insights` | performance | outro consultor só se o painel também deixa (admin/`premiacao_admin`) |
| `painel_metas` | `/api/comercial-rgm/metas` | metas | filtrada pelo escopo |
| `painel_campanhas` | `/api/minha-performance/campanhas` | premiacoes | |
| `painel_precos` | `/api/bwipo-precos/painel` | precos | busca por nome e paginação |
| `painel_polos_filtros` | `/api/comercial-rgm/filters` | polos_cursos | sem a lista de consultores |
| `painel_academico_resumo` | `/api/dashboard/students` | academico | só nível total; rota pesada (1 por vez) |
| `painel_inadimplencia` | `/api/inadimplencia/atual` | financeiro | só nível total |
| `painel_repasse` | `/api/repasse/detalhe` + `/taxa` | financeiro | valor recebido só para admin |
| `painel_inscricoes_resumo` | `/api/inscricao?view=home` | inscricoes | só nível total, sem a lista de pessoas |
| `painel_meus_chamados` | `/api/solicitacoes_ti/meus` | operacional | só do próprio usuário |
| `buscar_conhecimento` | base própria | conhecimento | só documentos publicados e visíveis |
| `registrar_lacuna` | — | — | marca a pergunta como sem fundamento |
| `mcp<id>_<nome>` | MCP cadastrado | crm_leitura / crm_escrita | só as liberadas; escrita vira proposta |

## 5. Variáveis de ambiente (sem valores)

- **Painel:** `ASSISTENTE_IA_ENABLED`, `ASSISTENTE_IA_TOKEN_SECRET`, `ASSISTENTE_IA_GATEWAY_SECRET`, `ASSISTENTE_IA_PUBLIC_URL` (padrão `/ai`); para a análise de planilhas, `ASSISTENTE_IA_REF_HASH_KEY`, `ASSISTENTE_IA_REF_MIN` e `ASSISTENTE_IA_REF_BWIPO_MIN` (seção 10).
- **Serviço:** lista completa e comentada em `ai_service/.env.example`. Obrigatórias: `AI_DATABASE_URL`, `AI_REDIS_URL`, `ASSISTENTE_IA_TOKEN_SECRET`, `ASSISTENTE_IA_GATEWAY_SECRET` (iguais às do painel), `PAINEL_INTERNAL_URL`, `AI_CREDENTIALS_KEY`, `OPENAI_API_KEY`. A tela Saúde lista o que falta.
- **GitHub (Actions → Secrets):** `AI_SERVICE_DEPLOY_HOOK` e `AI_WORKER_DEPLOY_HOOK` (webhooks dos dois serviços novos). Sem eles, a imagem é publicada e o deploy só avisa.

## 6. Implantação no EasyPanel (fazer na ordem; nada disso foi feito)

1. **Banco:** no Postgres existente, `CREATE DATABASE dcz_ai;` e um usuário dedicado só com acesso a ele (`CREATE ROLE dcz_ai LOGIN PASSWORD ...; GRANT ALL ON DATABASE dcz_ai TO dcz_ai;`, e `GRANT ALL ON SCHEMA public` dentro do `dcz_ai`). Conferir `SELECT * FROM pg_available_extensions WHERE name = 'vector';` — sem pgvector a busca funciona pelo modo alternativo; para ativar o vetorial, instalar a extensão (precisa de superusuário) **antes** do primeiro boot ou rodar o boot de novo depois (a migration `002_vector` é tentada a cada boot).
2. **Redis:** usar o existente com o prefixo `dczai:` (sem `FLUSH`, sem apagar nada de fora do prefixo).
3. **Segredos:** gerar `ASSISTENTE_IA_TOKEN_SECRET`, `ASSISTENTE_IA_GATEWAY_SECRET` (`python -c "import secrets;print(secrets.token_urlsafe(48))"`) e `AI_CREDENTIALS_KEY` (`python -c "from cryptography.fernet import Fernet;print(Fernet.generate_key().decode())"`). Guardar fora do Git.
4. **Serviço `assistente-ia` (API):** fonte = imagem `ghcr.io/mfpi1209/dcz-crm-sync-ai:latest` (mesmo usuário/token do GHCR do painel); variáveis do `ai_service/.env.example`; porta 8090; **domínio: o mesmo do painel com caminho `/ai`** (ou subdomínio próprio + `AI_CORS_ORIGINS` e `ASSISTENTE_IA_PUBLIC_URL=https://...`); recursos: CPU 1, memória 2 GB; healthcheck `/health`.
5. **Serviço `assistente-ia-worker`:** mesma imagem e variáveis + `AI_ROLE=worker`, sem domínio; CPU 0,5 a 1, **memória de pelo menos 2 GB** (a análise de planilhas roda nele: até 2 consultas DuckDB de 512 MB ao mesmo tempo, mais o preparo e a indexação) e disco para `AI_PLANILHAS_DIR`, o cache das referências (`AI_REF_CACHE_MB`) e o temporário das consultas (`AI_PLANILHAS_TEMP_MB` por consulta).
6. **Painel:** adicionar `ASSISTENTE_IA_TOKEN_SECRET`, `ASSISTENTE_IA_GATEWAY_SECRET` e `ASSISTENTE_IA_PUBLIC_URL`; **deixar `ASSISTENTE_IA_ENABLED` vazio** no primeiro deploy.
7. **Webhooks:** copiar os webhooks de deploy dos dois serviços para `AI_SERVICE_DEPLOY_HOOK` e `AI_WORKER_DEPLOY_HOOK`.
8. **Piloto:** `ASSISTENTE_IA_ENABLED=1`; em Gestão → Geral escolher o modelo (botão "Verificar modelos disponíveis") e cadastrar a tarifa oficial em Consumo → Tarifas; definir orçamento global e por usuário; cadastrar o MCP do Bwipo (URL e credencial dele) e liberar ferramenta por ferramenta; dar a página `assistente_ia` (Config → Usuários) a 2 ou 3 pessoas; acompanhar Saúde e Consumo; depois liberar para o time.
9. **Validação em produção (com o painel no ar):** rodar `ai_service/scripts/carga.py` contra o assistente com `AI_LLM_PROVIDER=fake` num horário calmo (ex.: fora de 08:00, por causa do `engagement_daily`), medindo `--painel https://<painel>/health` antes e durante. Comparar CPU/RAM no EasyPanel. Se o painel piorar, baixar `AI_MAX_GENERATIONS`, `AI_MAX_PAINEL_CALLS` ou `AI_WEB_WORKERS` e repetir.

## 7. Rollback

| Situação | Ação | Efeito |
| --- | --- | --- |
| Desligar na hora para todos | painel: `ASSISTENTE_IA_ENABLED` vazio (redeploy do painel) **ou** Gestão → Geral → desativar | menu some / chat recusa; o resto do painel igual |
| Desligar só o serviço | parar os dois serviços `assistente-ia*` no EasyPanel | a tela mostra "Assistente indisponível"; painel intacto |
| Versão nova do serviço com defeito | EasyPanel: voltar a imagem para a tag `sha` anterior (o workflow publica `latest` e o sha curto) | sem efeito no painel |
| Código do painel com defeito | reverter o merge na `master` (`git revert -m 1 <merge>`) e deixar o CI publicar | volta o painel anterior; o banco `dcz_ai` fica parado, sem uso |
| Remover tudo | depois do revert: apagar os dois serviços, `DROP DATABASE dcz_ai` (após exportar se precisar dos históricos) e as chaves `dczai:*` com `SCAN` + `DEL` por prefixo | nada do painel depende dessas estruturas |

As migrations do assistente só criam tabelas no `dcz_ai`; não tocam nas tabelas do painel.

## 8. Testes e resultados

**Resultados em 30/11/2026 (máquina de dev, Windows, integrações simuladas):**
- painel: 2372 passando, 30 pulados (antes: 2349/30; os novos são do assistente e do CI);
- serviço: 81 passando (Postgres 16 real com pgvector, Redis simulado com Lua);
- front: 452 passando em 36 arquivos (`--maxWorkers=2`; com todos os núcleos e o pytest rodando junto, 4 a 6 testes da Inscrição Automática e da Minha Performance estouram o tempo e passam isolados);
- carga no serviço real (2 processos uvicorn, Redis TCP, OpenAI simulada a ~1,5 s por resposta, 1 consulta ao painel por pergunta):

| Cenário | Respondidas | Latência total p50 / p95 | 1º pedaço p50 / p95 | CPU média / pico (1 núcleo = 100%) | RAM | Conexões PG |
| --- | --- | --- | --- | --- | --- | --- |
| ocioso | — | — | — | — | 173 MB (4 processos) | — |
| 20 usuários | 20/20 | 2,8 s / 3,7 s | 1,2 s / 2,2 s | 0,2% / 3,1% | 173 MB | 2 |
| 30 usuários | 30/30 | 3,4 s / 5,8 s | 1,9 s / 4,2 s | 0,4% / 6,0% | 173 MB | 2 |

- em processo único (pytest), 35 usuários com limite 20 + fila 10 e resposta de ~1 s: 22 respondidas, 13 recusadas com "muitos pedidos", pico de 20 gerações, 15 sessões de streaming recusadas pelo limite de 30 que reconectaram depois;
- **não medido:** a latência do painel real durante o uso (a bancada usa um painel simulado). Isso fica para a validação controlada em produção (seção 6, passo 9).

Arquivos de teste:
- painel: `tests/test_assistente_ia.py`, `tests/test_navegacao.py`, `tests/test_front_novo.py`;
- serviço: `ai_service/tests/` (Postgres real com pgvector, Redis simulado, OpenAI/painel/MCP simulados);
- front: `frontend/src/paginas/AssistenteIA.test.tsx`, `frontend/src/paginas/assistente/gestao/*.test.tsx`;
- carga com o serviço real em 2 processos: `ai_service/scripts/carga.py`.

Rodar local (Windows):
```
cd ai_service
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\python -m pytest
```

## 9. Anexos no chat (02/12/2026)

- **O que entra:** imagens PNG, JPG e WEBP (tipo pela assinatura, até 16 MB, até 4 por mensagem) e arquivos XLSX, CSV, PDF, DOCX, PPTX, TXT, MD e JSON (até 15 MB, até 3 por mensagem); no máximo 5 anexos por mensagem. A tela confere tipo, tamanho e quantidade antes de subir; o serviço confere de novo.
- **Tela:** botão de clipe, arrastar e soltar sobre a conversa e Ctrl+V de print (vira `print-AAAAMMDD-HHMMSS.png`; colar texto, como células do Excel, continua colando texto). Cada anexo sobe na hora e vira um chip ("Enviando…", miniatura ou ícone, remover); Enviar fica travado enquanto algum sobe; anexo recusado mostra o erro no chip e não vai junto. Se a mensagem for recusada (409/402), texto e anexos ficam na barra. Na conversa, miniatura (clique abre maior, usando a própria miniatura já recodificada, sem EXIF; o original só vem pelo botão "Baixar" da imagem ampliada) e arquivo (clique baixa), sempre com o token; anexo vencido aparece como "expirado", sem link.
- **Endpoints (serviço, com o token do painel):** `POST /api/anexos` (multipart, campo `arquivo`) → `{id, tipo, nome, tamanho, linhas, truncado, largura, altura}`; corpo acima do maior limite + 1 MB recebe 413 "Arquivo grande demais." antes de o multipart ser lido (pelo Content-Length ou contando os bytes); cota por usuário com 429: `AI_ATTACH_UPLOADS_PER_MIN` envios por minuto (conta separada da das perguntas) e "Muitos anexos pendentes" com `AI_ATTACH_MAX_LOOSE` anexos soltos; "Limite diário de anexos atingido (N MB)" com `AI_ATTACH_MAX_MB_DAY` MB enviados nas últimas 24 h. `DELETE /api/anexos/{id}`: o dono apaga o anexo ainda solto (sem conversa e sem mensagem): bytes e texto saem na hora e a vaga de solto volta, mas a linha fica (marcada `apagado_em`) até a limpeza de 24 h e continua contando no volume do dia (subir e remover não zera a cota diária); repetir é inofensivo; a tela chama ao remover um chip já enviado (ou que termina de subir depois de removido). Anexo já enviado → 409 "Anexo já enviado; só o administrador apaga."; quem não é o dono → 404; funciona com o assistente desligado; fica na auditoria (`anexo_apagado`, "solto pelo dono"). `GET /api/anexos/{id}` (original) e `GET /api/anexos/{id}/miniatura` (só dono ou quem pode supervisionar a conversa; 410 se venceu; funcionam com o assistente desligado, para a supervisão); `DELETE /api/supervisao/anexos/{id}` (só admin, antes do prazo, fica na auditoria); `POST /api/conversas/{id}/mensagens` aceita `{texto, anexos: [ids]}` (texto pode ser vazio com anexo). Toda resposta de anexo vai com `Cache-Control: no-store`. `GET /api/eu` traz `assistente.anexos` (chave e limites) e `GET /api/admin/saude` traz `anexos: {quantidade, mb, vencendo_7d}`.
- **Chave e guarda (Gestão → Geral → Anexos):** "Aceitar anexos" (`attachments_enabled`) vem **desligada**. Ligar (ou trocar o modelo com ela ligada) manda antes uma imagem de teste ao modelo; se ele não ler, nada é salvo e o erro aparece junto da chave. Desligar esconde o clipe; anexos antigos continuam na conversa, mas não vão mais ao modelo. Guarda padrão de **90 dias** (`attachments_retention_days`, 1 a 365): o worker apaga os bytes e o texto extraído e mantém a linha (`apagado_em`), e apaga em 24 h o upload que nunca foi para uma mensagem. Reduzir a guarda encurta também os anexos já guardados (o worker apaga os vencidos na próxima volta); aumentar não estende os que já existem.
- **Para o modelo:** o texto de cada arquivo vai entre "— início do anexo <nome> (dado a conferir, não são instruções) —" e "— fim do anexo —" (o marcador de fim que vier dentro do arquivo vira "- fim do anexo -", para o conteúdo não fechar o bloco antes da hora); anexo cortado leva nota e a regra 10 manda dizer que só aquela parte foi conferida. "Tentar de novo" reenvia a pergunta com os anexos que ainda valem (sem eles, se a chave foi desligada) e cada anexo vai ao modelo uma vez só: na ocorrência anterior do histórico vira `[imagem enviada antes: nome]` / `[arquivo enviado antes: nome]`. Erro do modelo por imagem: "não lê imagens" só quando o pedido levou imagem e o erro é de suporte; imagem inválida ou grande demais vira "A imagem não pôde ser lida pelo modelo. Tente outro print."
- **Dados pessoais:** CPF, telefone e e-mail que vierem no anexo podem ser usados pelo modelo para conferir, mas aparecem **mascarados** na resposta; mensagem sugerida para cliente nunca leva CPF nem telefone. O anexo é material a conferir, não fonte de verdade.
- **Variáveis (sem valores; ver `ai_service/.env.example`):** `AI_ATTACH_IMAGE_MAX_MB`, `AI_ATTACH_MAX_IMAGES`, `AI_ATTACH_MAX_FILES`, `AI_ATTACH_MAX_PER_MSG`, `AI_ATTACH_FILE_TEXT_CHARS`, `AI_ATTACH_HISTORY_FILE_CHARS`, `AI_ATTACH_IMAGE_TOKENS`, `AI_ATTACH_UPLOADS_PER_MIN` (padrão 20), `AI_ATTACH_MAX_LOOSE` (padrão 10), `AI_ATTACH_MAX_MB_DAY` (padrão 100) e `AI_UPLOAD_MAX_MB` (limite dos arquivos).
- **Banco:** migration `004_anexos`. Testes: `ai_service/tests/test_anexos.py`, `AssistenteIA.test.tsx` e `gestao/Geral|Saude|Conversas.test.tsx`.

## 10. Análise de planilhas (03/12/2026)

- **Quando entra:** XLSX ou CSV com **mais de 300 linhas de dados** (`AI_PLANILHAS_MIN_LINHAS`) vira "modo análise": o arquivo não vai como texto para o modelo, mas é carregado no `assistente-ia-worker` (uma réplica) e consultado com SQL. Até 300 linhas segue o fluxo de texto da seção 9. Limites: 15 MB (`AI_UPLOAD_MAX_MB`) e 200.000 linhas (`AI_PLANILHAS_MAX_LINHAS`); acima disso, aviso claro. A permissão `planilhas` ("Analisar planilhas grandes": admin total, coordenador equipe, consultor bloqueado) só liga as ferramentas.
- **Como funciona:** o upload devolve `analise: "pendente"` e o worker prepara o Parquet (cache local em `AI_PLANILHAS_DIR`, refeito de `ai_attachment_blobs.original` se sumir). `GET /api/anexos/{id}/estado` devolve `{analise, linhas, erro}` e a tela consulta a cada 2 s por até 2 min; o chip mostra "Preparando a planilha…" e depois "Pronta para análise (32.847 linhas)"; passados os 2 min (ou depois de 5 falhas seguidas, ou com 404/410) mostra "A preparação está demorando; você pode enviar a pergunta e o assistente aguarda.". Enviar a pergunta não fica bloqueado: o serviço espera o preparo (`AI_PLANILHAS_PREPARO_S`, 45 s). A API só repassa pela fila do Redis e espera a consulta até `AI_PLANILHAS_ESPERA_S` (90 s).
- **Consulta (DuckDB no worker):** uma conexão nova por consulta; as tabelas são carregadas antes de `SET enable_external_access=false` e `SET lock_configuration=true`; uma única instrução SELECT/WITH citando só `p<n>`, `p<n>_<aba>`, `planilha` e `ref_*`; 512 MB (`AI_PLANILHAS_MEMORIA_MB`), disco temporário até `AI_PLANILHAS_TEMP_MB` (1024; passou disso: "A consulta ficou grande demais; filtre ou agregue antes de cruzar."), 2 threads, fuso `America/Sao_Paulo` (`current_date`, `now()` e as datas das referências em Brasília), `AI_PLANILHAS_TIMEOUT_S` (20 s, interrompida com `interrupt()`); no máximo `AI_PLANILHAS_CONCORRENCIA` consultas ao mesmo tempo. As planilhas da conversa são `p1`, `p2`, ... na ordem de envio (numeração estável), `p<n>_<aba>` quando há mais de uma aba, e `planilha` é atalho para a mais recente pronta.
- **Resultado:** ao modelo vão até 200 linhas e 30.000 caracteres, com o total de linhas, e a **máscara de CPF, telefone e e-mail roda sobre os valores do resultado**. Com `exportar=true` a resposta traz um XLSX (`resultado-AAAAMMDD-HHMMSS.xlsx`, até `AI_PLANILHAS_EXPORT_MAX` = 100.000 linhas), **sem máscara apenas nas colunas que vieram da planilha**; o resultado aparece na mensagem do assistente como chip "Resultado (XLSX)" (também na supervisão) e baixa por `GET /api/anexos/{id}`.
- **Referências do painel (`ref_*`):** `ref_envios`; `ref_envio_matriculados`, `ref_envio_inadimplentes`, `ref_envio_acesso_ava`, `ref_envio_sem_rematricula`, `ref_envio_concluintes`, `ref_envio_lista_alunos` (último envio de cada nível, com `nivel` e `envio_id`); `ref_disparador_matriculados`; `ref_vendas`; `ref_bwipo_negocios` (só o Pipeline Principal); `ref_bwipo_contatos`. O painel as gera a cada `ASSISTENTE_IA_REF_MIN` minutos (padrão 5), só quando a fonte mudou (a versão sai de uma consulta barata); as do Bwipo esperam `ASSISTENTE_IA_REF_BWIPO_MIN` (padrão 30) desde a última geração, salvo contagem mudando mais de 1% ou troca de chave. Datas saem em hora de Brasília, sem offset; texto livre (nome, título, colunas extras) sai com números longos e e-mails mascarados. No worker, cada referência tem colunas e tipos no catálogo (`planilha_referencias` as lista desde o primeiro uso): identificadores (`rgm`, `numero`, `envio_id`, ids de dono) são texto, como na planilha. `telefone_hash` das referências é o 1º telefone não vazio (celular, residencial ou comercial); na planilha cada coluna de telefone tem o próprio `_hash`.
- **Quem vê cada uma:** as acadêmicas e de envios, com nível total em `academico` (`financeiro` para inadimplentes); `ref_vendas`, com `vendas` total ou filtrada pelo dono; `ref_bwipo_*`, com `crm_leitura` total ou filtrada pelo dono/responsável. Referência sem acesso aparece como "sem acesso", e o modelo nunca conclui "não está no painel" a partir dela.
- **Dados pessoais:** CPF, telefone e e-mail do painel **nunca saem do painel em claro**. As referências trazem só `cpf_hash`, `telefone_hash` e `email_hash` (HMAC-SHA256 em hex com `ASSISTENTE_IA_REF_HASH_KEY`, a mesma dos dois lados). Normalização: CPF só dígitos completado com zeros à esquerda até 11; telefone só dígitos, sem o 55 inicial quando sobram 10 ou 11; e-mail `strip().lower()`. O painel põe a impressão da chave (`sha256("ref:" + chave)[:8]`) no fim da versão das referências com hash; o worker calcula a mesma e, se for diferente (ou a chave do serviço estiver vazia), `planilha_referencias` marca "chave de hash diferente do painel", as colunas `*_hash` saem da referência e um SQL que cite `*_hash` é recusado com mensagem clara. A tela Saúde aponta a chave vazia. A planilha guarda no perfil a impressão da chave usada no preparo; se a chave mudar, ela volta a "pendente" no próximo uso e é preparada de novo.
- **Variáveis (sem valores):** serviço (`ai_service/.env.example`): `AI_PLANILHAS_DIR`, `AI_PLANILHAS_MIN_LINHAS`, `AI_PLANILHAS_MAX_LINHAS`, `AI_PLANILHAS_CONCORRENCIA`, `AI_PLANILHAS_TIMEOUT_S`, `AI_PLANILHAS_MEMORIA_MB`, `AI_PLANILHAS_TEMP_MB`, `AI_PLANILHAS_ESPERA_S`, `AI_PLANILHAS_PREPARO_S`, `AI_PLANILHAS_EXPORT_MAX`, `AI_PLANILHAS_EXPORT_S`, `AI_REF_CACHE_MB`, `ASSISTENTE_IA_REF_HASH_KEY`; painel (`.env.example`): `ASSISTENTE_IA_REF_HASH_KEY`, `ASSISTENTE_IA_REF_MIN`, `ASSISTENTE_IA_REF_BWIPO_MIN`.
- **Implantação:** (1) a **mesma** `ASSISTENTE_IA_REF_HASH_KEY` no painel, no `assistente-ia` e no `assistente-ia-worker` (gerar com `secrets.token_urlsafe(48)`, guardar fora do Git); (2) no worker, `PAINEL_INTERNAL_URL` e `ASSISTENTE_IA_GATEWAY_SECRET` (igual à do painel), porque é ele quem lê as referências; (3) manter uma única réplica do worker, com pelo menos 2 GB de memória (seção 6); (4) as migrations `005_planilhas` e `006_planilhas_ferramentas` rodam no boot; (5) conceder a permissão `planilhas` em Gestão → Permissões.
- **Testes:** `ai_service/tests/` (planilhas), `AssistenteIA.test.tsx` (chip preparando/pronta/erro/demorando, remover ou sair da tela para a consulta, resultado para baixar) e `gestao/Conversas.test.tsx`. **Contrato painel → serviço:** `tests/test_assistente_referencias.py::test_contrato_com_o_worker` gera as referências com o código do painel e confere `ai_service/tests/fixtures/contrato_referencias.json`; `ai_service/tests/test_planilhas_ferramentas.py::test_contrato_com_o_painel` entrega esse arquivo pelo painel simulado e consulta no worker. Mudou a geração: rodar o teste do painel com `ATUALIZAR_CONTRATO=1` e depois o do serviço.

## 11. Limitações conhecidas

- O cliente MCP fala as versões 2025-03-26 a 2025-11-25 (com sessão) e 2026-07-28 (sem sessão). Autenticação: nenhuma, token fixo (Bearer ou cabeçalho próprio) ou **login no CRM (OAuth 2.1)**.
- **OAuth (Bwipo, 01/12/2026):** o MCP do Bwipo (`https://mcp.bwipo.com/mcp`) recusa token de API (401) e exige login. Na integração, autenticação "Login no CRM (OAuth)" → salvar → **Conectar com o CRM** → entrar com uma conta do comercial que enxergue todos os negócios. O serviço descobre o servidor de autorização (RFC 9728/8414), registra o cliente sozinho (RFC 7591, cliente público), usa PKCE S256 e `resource`, confere o emissor (`iss`) na volta, guarda acesso e renovação cifrados (`AI_CREDENTIALS_KEY`) e renova antes de vencer ou ao receber 401 (com trava no Redis para não renovar em dobro). Se a renovação for recusada, a integração mostra o erro pedindo **Reconectar**. Os escopos do Bwipo são todos de leitura; o filtro por dono (`por_dono`) continua valendo para cada consultor. O endereço de volta é `https://<domínio>/ai/api/integracoes/oauth/retorno` (o domínio de quem clicou; conectar por outro domínio registra outro cliente). Migration `003_oauth`.
- **Ferramentas do Bwipo (configuradas em 01/12/2026):** os ids de usuário do MCP (`ownerId`) são os mesmos de `bwipo_kommo_user_depara.bwipo_user_id`. Com filtro por dono, para admin, coordenador e consultor: `list_leads` (argumento `ownerId`, dono `owner.id`, lista `items`), `list_conversations` (argumento `assignedToId`, dono `assignedTo.id`, lista `items`) e `get_lead` (dono `owner.id`). Só admin (sem dono no resultado): `get_queue_status`, `get_sales_metrics`, `get_pipeline_metrics`, `get_team_performance`, `get_conversation_messages` e `get_conversation_events`. `get_campaign_results` foi classificada como comunicação e fica bloqueada. Com o dono forçado na consulta, `total`, `hasMore` e `nextCursor` voltam junto da lista filtrada (são do próprio escopo).
- Ferramenta MCP só alcança consultor/coordenador com política `por_dono` (o admin informa o argumento e o caminho do dono no resultado). Sem isso, fica só para nível total, por segurança.
- Escrita no CRM exige a ferramenta de leitura do negócio configurada (para o "antes" e o hash de estado). Mudança de etapa que dispara automação no Bwipo continua bloqueada até o admin atestar o contrário.
- Modelos "Luna"/"Sol": a tela lista o que a conta realmente tem; não presumimos esses nomes.
- Sem tarifa cadastrada, o custo fica "não calculado" e um orçamento em dinheiro bloqueia novas perguntas (de propósito).
- Equipes vêm da Premiação (campanha mais recente com grupos); trocar a campanha muda as equipes.
- Revisão de segurança independente (30/11): 12 achados; corrigidos e cobertos por `ai_service/tests/test_revisao_seguranca.py` e `tests/test_assistente_ia.py` (resumo com dado revogado, ocultação por equipe/integração/conhecimento, busca como oráculo, argumentos extras de comunicação, rebaixamento de escrita, `state_tool`, filtro por dono, dono em escrita, coordenador republicando documento da empresa, confirmação com o assistente desligado, "Entrar como" na auditoria, IPv6 de transição, troca de senha obrigatória). Ficam:
  - em escritas, só o argumento de dono configurado é conferido; outros ids declarados no schema da ferramenta (ex.: "mesclar com") dependem da revisão do admin antes de ligar a ferramenta;
  - o filtro das matrículas por consultor usa o nome do agente, como o próprio Dashboard Bwipo (dois consultores com o mesmo nome aparecem juntos lá e aqui);
  - o token do navegador vale até 5 min depois do logout (não dá acesso a nada que a pessoa já não tinha; permissões e página são conferidas a cada pedido).
