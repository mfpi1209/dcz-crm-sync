# MCP externo — revisão de segurança independente (08/12/2026)

Revisão feita por um agente separado, que recebeu só o código e os requisitos (sem as conclusões de quem
implementou), sobre o commit `4bde261`. Somente leitura; provas de conceito escritas fora do repositório e
rodadas contra o Postgres descartável e o Redis simulado. Nenhum acesso a produção.

Resultado: **nenhum achado crítico** (nada dá acesso sem autenticação). 1 alto, 7 médios, 9 baixos e 7
informativos; 13 provados com teste. Depois das correções, 12 das 13 provas passaram a falhar (defeito
fechado). A 13ª (`X-Forwarded-For`) liga o proxy confiável na própria prova; a correção é de implantação
(abaixo). Os achados viraram testes permanentes em `mcp_service/tests/test_revisao_seguranca.py`.

## Achados e o que foi feito

| # | Severidade | Achado | Situação |
|---|---|---|---|
| A1 | Alto | Plataforma deduzida pelo domínio do endereço de retorno (ex.: `script.google.com` virava "gemini") escapava da regra "cliente desconhecido só lê", e a tela mostrava o rótulo falso | **Corrigido.** Plataforma só por endereço de retorno oficial e exato (ChatGPT, Claude, Cursor) ou só loopback ("local"); todo o resto é "outro" (só leitura por padrão). O admin pode reclassificar um cliente, com confirmação reforçada. A tela de consentimento mostra "não verificada" e o domínio de volta em destaque. |
| M1 | Médio | `--forwarded-allow-ips "*"` deixava o cliente escolher o IP (credencial n8n com lista de IPs, limites por IP) | **Corrigido no padrão:** `MCP_FORWARDED_IPS` padrão `127.0.0.1`. **Na implantação:** informar o IP/rede do proxy do EasyPanel (Traefik) em `MCP_FORWARDED_IPS`; sem isso, todos os clientes aparecem com o IP do proxy (limites por IP viram um só balde e a lista de IPs da automação não funciona). No painel, o limite de tentativas do `/mcp/autorizar` passou a usar o último item do `X-Forwarded-For` (o que o proxy acrescenta). |
| M2 | Médio | Ação pendente podia ser confirmada com o desligamento emergencial ligado | **Corrigido:** `confirmar` confere `servico_ativo()` e responde 503. |
| M3 | Médio | Timeout devolvia a vaga do painel enquanto o gunicorn ainda processava; períodos sem teto | **Corrigido:** em timeout a vaga fica presa até vencer (`manter_em`); períodos com datas reais, início ≤ fim, até 400 dias, entre 2015 e o próximo ano. |
| M4 | Médio | Furos na camada LGPD: campo liberado não varria as outras categorias, `aluno_cpf` não era documento, chaves técnicas desligavam a varredura, atalho do `*`, briefing com chaves livres na auditoria | **Corrigido:** varredura das outras categorias sempre; `(^|_)cpf`; chaves técnicas varrem segredos, e-mail e CPF formatado; documento só é considerado mascarado no formato exato; `briefing` com campos fechados. |
| M5 | Médio | Trocar/redefinir a senha no painel não derrubava as conexões (até 90 dias) | **Corrigido:** o painel informa uma impressão do hash da senha (`credencial_fp`, nunca o hash); a conexão guarda a do momento do login (migration `002_credencial_fp`); se mudar, a conexão é revogada na próxima chamada, renovação ou confirmação (até 60 s pelo cache da identidade). |
| M6 | Médio | "Equipe de TI" conferida por pedaço de texto ("Marketing", "Ativações" passavam) | **Corrigido:** palavra inteira. |
| M7 | Médio | "n8n só por credencial" é heurística no OAuth (nome ou host) | **Mitigado:** com A1, um n8n que se registra com outro nome vira "outro" (só leitura por padrão). Não é garantia técnica: para bloquear de vez clientes desconhecidos, o admin cria a regra `plataforma:outro` / `*` sem leitura. Registrado no README. |
| B1 | Baixo | Redirecionamento aberto via registro dinâmico (erros do `/oauth/authorize` voltavam ao endereço do cliente) | **Corrigido:** erro antes do login vira página (RFC 9700 §4.11.2). |
| B2 | Baixo | Desligar no catálogo não valia para quem tinha "permitir" individual | **Corrigido:** a personalização individual só restringe; a API recusa "permitir" e o banco não liga nada. Tela ajustada. |
| B3 | Baixo | SSRF cego no documento de metadados por troca de DNS; sem `trust_env=False`; timeout por leitura | **Corrigido:** conexão no IP já validado (SNI e Host do nome), sem proxy do ambiente, tempo total de 8 s e teto de 500 clientes novos por dia. |
| B4 | Baixo | Identidade do painel em cache de 60 s (admin rebaixado continuava admin por até 60 s) | **Corrigido** na API de gestão e nas ferramentas só de admin (identidade fresca). Nas demais ferramentas o cache continua (o painel confere a permissão de novo em cada rota). |
| B5 | Baixo | Código emitido antes de bloquear o cliente ainda virava token | **Corrigido:** token e renovação conferem o status do cliente. |
| B6 | Baixo | No repasse, taxa + repasse por aluno revelavam o valor recebido (só de admin) | **Corrigido** no gateway do MCP: sem `taxa_pct` para quem não é admin. (O Assistente IA tem o mesmo comportamento e não foi mudado aqui.) |
| B7 | Baixo | Escopo de vendas filtrado pelo nome do agente (homônimos) | **Não corrigido** (herdado do Dashboard Bwipo e do Assistente). Registrado nas limitações. |
| B8 | Baixo | Limite de tentativas em memória e por processo | Mantido (o `/login` do painel não tem limite nenhum); IP corrigido em M1. |
| B9 | Baixo | Itens de `rgms` e `briefing` sem limite | **Corrigido:** RGM de 8 dígitos por item; briefing fechado. |
| I1 | Info | O código de confirmação não aparecia em lugar nenhum (ações destrutivas/privilégio não eram confirmáveis) | **Corrigido:** o código aparece só na tela do painel (para o solicitante nas destrutivas; para o admin nos pedidos de privilégio), nunca para o cliente MCP. |
| I2 | Info | Ação presa em "executando" depois de queda | **Corrigido:** depois de 10 min vira "falhou" com a orientação de conferir no painel antes de pedir de novo. |
| I3 | Info | Duas renovações simultâneas com o mesmo token revogam a conexão | Mantido de propósito (detecção de reuso); o cliente conecta de novo. |
| I4 | Info | `redirect_uri` opcional no `/oauth/token` | **Corrigido:** obrigatório e igual ao do pedido. |
| I5 | Info | Tracebacks e logs do uvicorn fora do filtro de dados | **Corrigido.** |
| I6 | Info | Token do gateway reapresentável por 60 s; `PAINEL_INTERNAL_URL` em http | Aceito: rede interna do EasyPanel. |
| I7 | Info | Cabeçalho JWT não-dicionário gera 500 na cópia do painel | Sem impacto de segurança; não mudado (arquivo do Assistente). |

## O que a revisão conferiu e achou correto

Audiências e segredos dos tokens; recusa de login de emergência e "Entrar como"; senha sempre exigida e do
usuário da sessão; nonce contra CSRF e anti-iframe no consentimento; atestado, pedido e código de uso único;
PKCE só S256; renovação rotativa com reuso detectado; revogação imediata (Redis + banco, sem Redis nega);
bypass do `require_auth` restrito; teto de perfil, sistema só admin, escrita ≤ leitura; escrita desligada
por padrão; confirmação atômica e revalidada; sem IDOR na API de gestão; cache isolado; SQL parametrizado;
sem SQL livre, comando ou proxy genérico; 401 com `resource_metadata`, Origin/Host e corpo limitado; base de
conhecimento filtrada no SQL antes do limite.

## Pré-existente no painel (fora do MCP, não corrigido)

Achados do inventário: `POST /api/comercial-rgm/metas` aceita `minha_performance` e grava meta de qualquer
consultor; `POST /api/comm/callback` exige sessão de admin; rotas de Minha Performance, Repasse e
`dist-consultor` só checam login (restringem ao usuário). O MCP não expõe nenhuma delas como escrita.
