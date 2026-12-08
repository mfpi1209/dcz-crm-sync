# MCP externo do painel — arquitetura, implantação, conexão e rollback

Implementado em 08/12/2026 na branch `feat/mcp-externo`. Decisão registrada no topo do `AGENTS.md`.
**Nada aqui está em produção.** O deploy depende de autorização do usuário e dos passos da seção 6.

Outros documentos desta pasta:
- `CATALOGO.md`: catálogo das ferramentas e matriz de cobertura das 173 funcionalidades do painel;
- `TESTES.md`: relatório de testes;
- `SEGURANCA.md`: revisão de segurança independente e o que foi corrigido.

## 1. Arquitetura

```
ChatGPT / Claude / Gemini / Cursor / Claude Code / n8n
   │  Streamable HTTP (POST /mcp) + Authorization: Bearer <token opaco>
   ▼
mcp_service (FastAPI + SDK oficial `mcp` 2.3, uvicorn, sem estado, N processos)
   ├─ /.well-known/oauth-protected-resource[/mcp]   (RFC 9728)
   ├─ /.well-known/oauth-authorization-server       (RFC 8414; S256, CIMD e DCR)
   ├─ /oauth/authorize → painel /mcp/autorizar (login e senha DO PAINEL) → /oauth/retorno → código
   ├─ /oauth/token (PKCE, acesso 1 h + renovação rotativa 30 d), /oauth/register (RFC 7591), /oauth/revoke (RFC 7009)
   ├─ /admin/api/*  ← tela Gerenciamento MCP e Minhas conexões (token de 5 min emitido pelo painel)
   ├─ Postgres próprio `dcz_mcp` (permissões, clientes, sessões, ações pendentes, auditoria)
   ├─ Redis (prefixo dczmcp:) limites, vagas, cache isolado, revogação imediata, desligamento emergencial
   ├─► painel /api/mcp/interno/*  (token HS256 de 60 s; roda AS MESMAS rotas com a sessão do usuário)
   └─► assistente-ia /api/interno/mcp/conhecimento/*  (base de conhecimento do assistente, sem cópia)
```

- **Serviço independente** (`mcp_service/`): imagem `ghcr.io/<repo>-mcp`, deploy próprio, feature flag própria (`MCP_SERVICE_ENABLED`) e desligamento emergencial (tela Saúde, vale na hora). O painel não importa nada dele.
- **Painel** (`routes/mcp_externo.py`): tela de login/consentimento do OAuth, token da tela de gestão e gateway interno. Flag `MCP_ENABLED=1`; sem ela tudo responde 404 e o painel é o mesmo de antes.
- **Regras de negócio reaproveitadas, sem cálculo duplicado:** as leituras são as funções do gateway do Assistente IA (`routes/assistente_ia.FERRAMENTAS`) e as escritas chamam as rotas existentes do painel com a sessão do próprio usuário (mesmas regras, números e permissões do painel). Nada de SQL livre, comando ou proxy genérico: só as ferramentas do catálogo.
- **Proteção do painel (1 worker, 4 threads):** no máximo `MCP_MAX_PAINEL_CALLS` (2) pedidos do MCP ao painel ao mesmo tempo, somando todos os processos (semáforo atômico no Redis); espera curta e "painel ocupado" no lugar de fila. Cache de 60 s nas leituras.
- **Protocolo:** as duas eras no mesmo endpoint (2026-07-28 sem sessão; 2025-03-26 a 2025-11-25 com `initialize`), sem estado e com JSON. `tools/list` traz só o que a pessoa pode usar por aquela conexão (`cacheScope: private`). Proteção contra DNS rebinding (Host e Origin conferidos).

## 2. Autenticação

1. O cliente recebe 401 com `resource_metadata` e descobre o servidor de autorização.
2. Registro do cliente: documento de metadados (CIMD, preferido pela especificação: Claude e ChatGPT), registro dinâmico (Cursor, n8n, Claude Code) ou cadastro manual. Só clientes públicos (PKCE S256, sem segredo). Endereços de retorno: https, ou http só em localhost.
3. `/oauth/authorize` confere cliente, endereço de retorno, PKCE, `resource` e escopos (`painel.leitura`, `painel.escrita`) e manda o navegador ao painel com um pedido assinado.
4. Em `/mcp/autorizar` a pessoa confirma com **o login e a senha do painel** (mesma conferência do `/login`, com o hash de sempre). A senha nunca sai do painel. Logada, confirma só a senha (e ela precisa ser do usuário logado). Recusados: login de emergência, sessão "Entrar como" e troca de senha pendente. 5 erros em 15 min por IP + usuário = bloqueio de 15 min.
5. O painel devolve por POST um atestado de uso único (2 min). O serviço confere a liberação individual no MCP, o cliente e a plataforma, e devolve o código (uso único, 5 min) com `iss` (RFC 9207).
6. Token opaco: o banco guarda só o hash. Renovação rotativa; renovação reutilizada = a conexão inteira é revogada (possível roubo). Teto de 90 dias por conexão.
7. **Revogação efetiva:** revogar conexão, bloquear cliente, tirar a liberação do usuário, tirar a automação ou acionar o desligamento emergencial valem na próxima chamada, em todos os processos (Redis + banco). Toda chamada confere de novo a liberação e as permissões.
8. **n8n:** não conecta por OAuth (cliente classificado como n8n recebe `access_denied`). Só com **credencial de automação** criada por um ADMIN da equipe de TI (papel admin no painel, perfil admin no MCP, categoria com "TI" — `MCP_AUTOMACAO_CATEGORIAS` — e "automação" liberada), com confirmação reforçada, lista própria de ferramentas, validade (até 180 dias), IPs permitidos opcionais e revogação. A credencial aparece uma vez e só o hash fica guardado. Se o dono perde a automação ou o acesso, ela para na hora.

## 3. Permissões

Independentes do Assistente IA (botão "Importar do Assistente IA" traz as atuais como sugestão; aplica só leitura).
- **Perfis:** ADMIN (papel admin no painel), Gestão (categoria com supervisor/coordenador/gerente/gestor) e Consultor; troca individual (perfil admin exige admin no painel).
- **Níveis:** bloqueado, próprio, equipe, total. **Teto:** consultor ≤ próprio e gestão ≤ equipe em dado pessoal; recursos de sistema (automações, administração do MCP) só ADMIN; escrita nunca passa do nível de leitura.
- **Equipe:** gestor → equipes em `mcp_manager_teams`; membros vêm da Premiação (`premiacao_grupo`), como no Assistente. Gestor sem equipe cadastrada cai para "próprio".
- **Por usuário:** liberação individual (sem liberação, ninguém entra), personalização de nível por recurso e ação, ferramenta ligada/desligada por pessoa.
- **Por cliente externo:** regras por plataforma (`chatgpt`, `claude`, `gemini`, `cursor`, `local`, `n8n`, `outro`) ou por cliente, por recurso, leitura e escrita separadas. A plataforma só é reconhecida pelo endereço de retorno **oficial e exato** (ChatGPT, Claude, Cursor) ou por ser só loopback (`local`); todo o resto é `outro` — inclusive Gemini, até o admin reclassificar o cliente (com confirmação). Padrão: `outro` só lê. Para bloquear de vez clientes desconhecidos: regra `plataforma:outro` / `*` sem leitura.
- **Personalização de ferramenta só restringe:** desligada no catálogo = desligada para todos.
- **Trocar ou redefinir a senha no painel** derruba as conexões MCP da pessoa (impressão da senha conferida a cada chamada; até 60 s).
- **Ferramentas de escrita nascem desligadas.** Riscos: consulta e operacional executam direto; sensível pede confirmação do próprio operador no painel; destrutiva pede o código; privilégio (mudar permissões/sessões pelo MCP) só um ADMIN confirma em Gerenciamento MCP, e outro ADMIN se a mudança é para o próprio solicitante. Nenhuma ferramenta MCP confirma ações.
- **Confirmação:** ação pendente com solicitante, conexão, prévia antes/depois, hash do estado original, código e validade (15 min); troca atômica `pendente → executando`, permissões conferidas de novo, estado comparado (mudou = não executa), resultado real gravado. Pedido repetido não duplica; confirmar duas vezes não executa duas vezes.
- **Mudanças de privilégio, credenciais e políticas na tela** exigem digitar `CONFIRMAR` (o servidor confere). Tirar acesso não precisa.

## 4. Proteção de dados (LGPD)

Camada central (`mcp_service/app/privacy.py`) aplicada a resultados (inclusive objetos aninhados e textos livres), erros, auditoria e logs; o gateway do painel já tira segredos, CPF, telefone e e-mail das ferramentas que não precisam deles.
- Senhas, tokens, chaves e credenciais: sempre removidos (também dentro de textos).
- CPF/RG/documentos: no máximo mascarados (`***.456.789-**`). Dados bancários e cartão: no máximo mascarados.
- Dados sensíveis (saúde, deficiência, religião, origem racial, biometria...): bloqueados por padrão.
- Nome, telefone, e-mail, RGM, acadêmico e financeiro: conforme a política (global → recurso → plataforma → cliente). Telefone e e-mail completos só em ferramenta que precisa (hoje só `vendas_contatos`) **e** com a política liberada; padrão: mascarados.
- Auditoria: parâmetros sanitizados com a política mais restrita; do resultado, só tamanho e contagens. Retenção de 180 dias (`MCP_AUDITORIA_DIAS`).
- **Mascarar não é conformidade integral com a LGPD.** Antes de liberar dados pessoais a clientes externos, a organização precisa definir base legal e finalidade, avaliar o tratamento por terceiros (OpenAI, Anthropic, Google guardam o que o modelo recebe conforme os termos de cada plano) e atualizar o registro de operações e, se for o caso, o aviso aos titulares.

## 5. Variáveis de ambiente (sem valores)

- **Painel:** `MCP_ENABLED`, `MCP_GATEWAY_SECRET`, `MCP_PANEL_TOKEN_SECRET`, `MCP_PUBLIC_URL` (endereço público do serviço), `MCP_ADMIN_PUBLIC_URL` (opcional; padrão = `MCP_PUBLIC_URL`).
- **Serviço:** lista comentada em `mcp_service/.env.example`. Obrigatórias: `MCP_SERVICE_ENABLED`, `MCP_DATABASE_URL`, `MCP_REDIS_URL`, `MCP_PUBLIC_URL`, `PAINEL_PUBLIC_URL`, `PAINEL_INTERNAL_URL`, `MCP_GATEWAY_SECRET`, `MCP_PANEL_TOKEN_SECRET` (as duas iguais às do painel e diferentes entre si), `MCP_ADMIN_ORIGINS`. Base de conhecimento: `MCP_AI_SERVICE_URL` e `MCP_KB_SECRET`.
- **Assistente IA:** `AI_MCP_KB_SECRET` (igual a `MCP_KB_SECRET`). Vazia = rota da base para o MCP desligada (404).
- **GitHub (Actions → Secrets):** `MCP_SERVICE_DEPLOY_HOOK` (webhook do serviço novo). Sem ele, a imagem é publicada e o deploy só avisa.

## 6. Implantação no EasyPanel (fazer na ordem; nada disso foi feito)

1. **Banco:** no Postgres existente, `CREATE DATABASE dcz_mcp;` e um usuário só com acesso a ele. As migrations rodam no boot do serviço e só criam tabelas `mcp_*` nesse banco. (Opcional: um usuário só leitura no `dcz_ai` para `MCP_AI_DATABASE_URL`.)
2. **Redis:** o existente, com o prefixo `dczmcp:` (sem `FLUSH`).
3. **Segredos:** gerar três (`python -c "import secrets;print(secrets.token_urlsafe(48))"`): `MCP_GATEWAY_SECRET`, `MCP_PANEL_TOKEN_SECRET`, `MCP_KB_SECRET`. Guardar fora do Git.
4. **Proxy confiável:** em `MCP_FORWARDED_IPS`, o IP ou a rede do proxy do EasyPanel (Traefik), nunca `*` (senão o cliente escolhe o próprio IP pelo `X-Forwarded-For`). Sem a variável, vale `127.0.0.1` e todo mundo aparece com o IP do proxy.
5. **Serviço `mcp-externo`:** imagem `ghcr.io/mfpi1209/dcz-crm-sync-mcp:latest`; variáveis do `.env.example`; porta 8095; **domínio próprio com HTTPS e certificado público** (ex.: `mcp.<domínio>`; exigido por Claude, ChatGPT e Gemini); CPU 0,5, memória 512 MB; healthcheck `/health`. Com mais de 1 processo (`MCP_WEB_WORKERS`) não precisa de sessão fixa (o serviço é sem estado).
6. **Painel:** adicionar `MCP_GATEWAY_SECRET`, `MCP_PANEL_TOKEN_SECRET`, `MCP_PUBLIC_URL`; **deixar `MCP_ENABLED` vazio** no primeiro deploy. Assistente IA: `AI_MCP_KB_SECRET`.
7. **Webhook:** copiar o webhook de deploy do serviço para `MCP_SERVICE_DEPLOY_HOOK`.
8. **Piloto:** `MCP_ENABLED=1` no painel e `MCP_SERVICE_ENABLED=1` no serviço → Gerenciamento MCP → Saúde (tudo "ok") → liberar 1 ou 2 pessoas em Usuários e acessos → conectar pelo Claude ou ChatGPT → conferir Auditoria e a latência do painel. Escritas continuam desligadas até o ADMIN ligar uma por uma.

## 7. Conexão por plataforma

Endereço: `https://<domínio do MCP>/mcp`. Situação de cada plataforma em 12/2026 (fontes oficiais e guias; **conferir no ambiente real antes de anunciar** — sem domínio público, nenhuma foi testada ponta a ponta nesta entrega):

| Plataforma | Como conectar | Autenticação | Observações |
|---|---|---|---|
| ChatGPT | Configurações → Aplicativos e conectores → modo de desenvolvedor → criar conector com a URL | OAuth (CIMD ou DCR, PKCE S256) | Modo de desenvolvedor em planos pagos; em contas de empresa, o admin libera. Varia por região/plano. |
| Claude (web, Desktop, celular) | Configurações → Conectores → Adicionar conector personalizado | OAuth (identidade publicada da Anthropic via CIMD, ou DCR) | Planos pagos; em organizações, o dono habilita. Chamadas vêm dos servidores da Anthropic (não da máquina do usuário). |
| Claude Code | `claude mcp add --transport http painel-eduit <url>` e `/mcp` → Autenticar | OAuth (DCR/CIMD, retorno em localhost) | — |
| Gemini | Enterprise/Business: admin do Workspace cadastra o servidor; app Gemini: "app personalizado" em Apps conectados; Gemini CLI: `settings.json` | OAuth | No app, o Google limita por tipo de conta e país; Enterprise exige HTTPS com certificado público. |
| Cursor | `mcp.json` com `{"url": "<url>"}` | OAuth (DCR) | — |
| n8n | MCP Client Tool → HTTP Streamable → Bearer com a credencial de automação | Credencial de automação (só ADMIN de TI) | OAuth do n8n é recusado de propósito. |

Testado aqui no protocolo (com o SDK real): descoberta (401 + PRM + metadados do AS), DCR, CIMD (com bloqueio de endereço interno), PKCE, `resource`, `iss`, renovação rotativa, revogação, as duas eras do protocolo e Origin/Host.

## 8. Rollback

| Situação | Ação | Efeito |
|---|---|---|
| Parar tudo na hora | Gerenciamento MCP → Saúde → **Desligar (emergência)**, ou `MCP_SERVICE_ENABLED` vazio | /mcp responde 503, login recusado; painel e assistente iguais |
| Tirar do painel | `MCP_ENABLED` vazio (redeploy do painel) | telas somem, gateway e login respondem 404 |
| Um usuário/cliente | revogar conexões, tirar a liberação ou bloquear o cliente | vale na próxima chamada |
| Versão do serviço com defeito | EasyPanel: voltar a imagem para a tag `sha` anterior | sem efeito no painel |
| Código do painel com defeito | reverter o merge na `master` (`git revert -m 1 <merge>`) | volta o painel anterior; `dcz_mcp` fica parado |
| Remover tudo | depois do revert: apagar o serviço, `DROP DATABASE dcz_mcp` (exportar a auditoria antes) e as chaves `dczmcp:*` com `SCAN` + `DEL` | nada do painel depende disso |

## 9. Limitações conhecidas

- Cobertura: 24 das 173 funcionalidades (16 completas, 8 parciais), todas de leitura salvo 5 escritas que nascem desligadas. O resto tem motivo registrado em `CATALOGO.md` (comunicação com cliente, escrita em sistema externo, configuração, rota pesada, lista nominal, arquivo).
- A base de conhecimento depende do Assistente IA ligado (`ASSISTENTE_IA_ENABLED`), porque o usuário é carregado pelo gateway dele; a busca é só textual (sem custo de modelo).
- Plataformas não testadas ponta a ponta (precisam do domínio público). Validar cada uma no piloto.
- O filtro das matrículas por consultor usa o nome do agente, como o próprio Dashboard Bwipo (herdado do gateway do Assistente).
- Brechas de permissão pré-existentes do painel (seção 3 de `CATALOGO.md`) não foram corrigidas aqui; o MCP não as expõe.
