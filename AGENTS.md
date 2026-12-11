# AGENTS.md — dcz-crm-sync

Este arquivo registra decisões técnicas tomadas em conjunto com agentes Opus, para que execuções futuras (qualquer modelo) sigam o que já foi acordado sem refazer trade-offs.

## Decisões técnicas

### 2026-12-11 — Campanhas: investimento da Meta (gasto, custo por lead e por matrícula)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** puxar da API da Meta (token `ads_read` da BM) o que dá sobre as campanhas e cruzar com leads e matrículas: tabela, colunas na aba Campanhas e card/gráfico no Dashboard. Sem job de "últimos 3 dias".
- **Regra:** `services/meta_ads.py` copia da Marketing API (Graph, `META_GRAPH_VERSION`, padrão v27.0) os insights por **dia × anúncio** para `meta_ads_insights` (banco google_ads): gasto, impressões, alcance, cliques, cliques no link, conversas iniciadas (`onsite_conversion.messaging_conversation_started_7d`) e leads da Meta (`lead`), com ids e nomes de anúncio, conjunto e campanha. Job `meta_ads` (worker) de hora em hora: busca do último dia gravado até hoje (sem nada gravado, desde 01/10/2026, em blocos de 31 dias). Variáveis: `META_ADS_TOKEN` (só no EasyPanel/.env, enviado no cabeçalho Authorization, nunca em log), `META_AD_ACCOUNT_ID` (padrão `act_346197375123077`, aceita lista), `META_ADS_JOB=0` desliga. Sem token o job nem agenda e as telas escondem o investimento.
  - **Aba Campanhas (Meta):** card "Investimento no período" e colunas Gasto, Custo/lead, Custo/matrícula em Campanha, Conjunto e Anúncio. Anúncio liga por `meta_ad_id`; conjunto e campanha, pelo nome. Custo/lead = gasto do período ÷ leads do período (maduros + maturando). Custo/matrícula = gasto das semanas maduras ÷ matrículas delas. O que gastou e não trouxe lead entra com "sem lead". Anúncio mostra o nome (busca acha por nome ou id).
  - **Dashboard:** card "Investimento Meta hoje" (contra ontem, custo por lead do dia) e métricas "Investimento Meta" e "Custo por lead Meta" no gráfico Evolução (`evolucao[].gasto_meta` e `leads_meta`).
- **O que não muda:** leads, matrículas e conversão (o gasto só é somado ao lado). Campanha renomeada na Meta depois do clique pode não casar pelo nome.
### 2026-12-11 — Avaliação Acadêmica: erro dos Resultados visível (EasyPanel esconde 502/503)
- **Pedido:** supervisor clicava em Resultados e via "Service is not reachable".
- **Regra:** o proxy do EasyPanel troca qualquer 502/503 do painel por essa página e esconde o motivo. A central de Resultados acadêmica agora devolve o erro (URL/senha não configurada, senha diferente, simulador fora) como página comum (200); as APIs JSON dela usam 424. Não usar 502/503 em rota do painel que vai dentro de iframe.
- **O que não muda:** rotas da Avaliação Comercial.

### 2026-12-11 — Avaliação Acadêmica: Resultados na mesma aba + liberação por categoria
- **Pedido:** Resultados abria outra aba (e dava erro); liberar a aba para o time Acadêmico e Resultados para Supervisor Acadêmico.
- **Regra:** Resultados abre em um 2º iframe na mesma aba (botão "Voltar ao simulador"; o treino em andamento fica montado). A categoria `Acadêmico` ganha `simulador_academico`; `Supervisor Acadêmico` ganha também `simulador_academico_supervisor` (`navegacao.paginas_por_categoria`, aplicado em `carregar_usuario` e `tem_alguma_pagina`). Admin segue vendo tudo; checkbox continua valendo para outras categorias.
- **O que não muda:** a Avaliação Comercial e as demais permissões.

### 2026-12-10 — Aba Avaliação Acadêmica (serviço próprio: repo treinamento_acad)
- **Modelos usados:** Claude Sonnet 5.5 (aba) e Claude Opus 5.5 (serviço separado).
- **Pedido:** aba irmã da Avaliação Comercial, no grupo Acadêmico. O simulador acadêmico é um app próprio (repo privado `gustavonb011/treinamento_acad`, mesmo modelo do Treinamento comercial, com SQLite no volume do serviço); não usa o banco do painel nem o do Treinamento comercial.
- **Regra:** página `simulador_academico` e permissão sem tela `simulador_academico_supervisor` ("Avaliação Acadêmica · Resultados"). `GET /api/simulador/academico/url` devolve `{url, avaliacao, resultados}` com `avaliacao = <SIMULADOR_ACADEMICO_URL>/05_avaliacao_academica.html?painel=1`. Resultados: `/simulador/academico/resultados` e o repasse `/simulador/academico/api/supervisor/*`, com a senha `SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD` (igual à `SUPERVISOR_PASSWORD` do serviço acadêmico). As permissões de resultados das duas áreas não se misturam. As rotas e respostas da comercial ficaram como estão (o bloco acadêmico é separado, no fim de `routes/simulador.py`); a tela acadêmica vive em `frontend/src/paginas/SimuladorAcademico.tsx`, sem tocar em `Simulador.tsx`.
- **Variáveis novas:** `SIMULADOR_ACADEMICO_URL` (sem padrão: vazia, a aba mostra o iframe vazio) e `SIMULADOR_ACADEMICO_SUPERVISOR_PASSWORD`.
- **O que não muda:** a Avaliação Comercial (`SIMULADOR_URL`, `SIMULADOR_SUPERVISOR_PASSWORD`, `/simulador/resultados`).

### 2026-12-11 — Campanhas: Orgânico aberto por onde a pessoa entrou
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** mostrar alguma informação dentro de Orgânico, como foi feito com Google Ads e Outras.
- **Regra:** `/funil` devolve `organico_detalhe` (no máximo 15 linhas) com os leads de `origem_lead = 'organico'` da janela, agrupados por `_ENTRADA_ORGANICO`, nesta ordem: Comercial/Comercial 2 vira "Indicação de consultor" (orgânico não tem campanha); depois o site do formulário (`_site_por(contact_source)`, ou o `contact_source` cru); com `ref` preenchido vira "WhatsApp do site (sem campanha)"; depois "página: <domínio do referrer>", depois "CRM: <origem_bruta>" e, por último, "(sem informação)". A linha abre no mesmo accordion da tabela de atribuição.
- **O que não muda:** o total de Orgânico e a regra de atribuição. Os formulários orgânicos só passaram a gravar a origem no começo de dezembro, então outubro e novembro caem quase todos em "(sem informação)".

### 2026-12-11 — Campanhas: detalhe de Google Ads e Outras em accordion; Outras com o site
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (Mikami):** abrir o detalhe com um clique (accordion) e mostrar o site também nas fontes de Outras (ex.: chatgpt.com).
- **Regra:** as sub-linhas começam fechadas. Clicar em "Google Ads" ou "Outras" abre e fecha (`aria-expanded`). `outras_detalhe` agora agrupa por fonte **e** site (`_SITE`) e traz `site` em cada linha, mostrado como "chatgpt.com · Cruzeiro EAD". O Google continua só por site.

### 2026-12-10 — Campanhas: Google Ads aberto por site no Detalhamento
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** fazer com o Google Ads o mesmo que foi feito com "Outras": mostrar os sites.
- **Regra:** `/funil` devolve `google_detalhe` (no máximo 15 linhas): os leads com `origem_lead = 'google'` criados na janela, agrupados pelo `_SITE` (a mesma regra da aba Campanhas: formulário, utm_source, referrer; Comercial com campanha não vira indicação). Cada linha traz as matrículas desses leads. Aparece em sub-linhas "↳" abaixo de Google Ads. Junto com Outras, usa a função genérica `_detalhe_origem(origem, expr)`.

### 2026-12-10 — Campanhas: "Outras" aberto pela fonte real; bloco "Recadastro" no Rastreio
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** mostrar o que "Outras" é de verdade no quadro "Matrículas por canal" (Detalhamento) e renomear "Formulários por site" para "Recadastro".
- **Regra:** `/funil` devolve `outras_detalhe` (no máximo 15 linhas): os leads com `origem_lead = 'outras'` criados na janela, agrupados pela fonte. A fonte é o `utm_source` em minúsculas (chatgpt.com, bing…); sem ele, `utm_medium:`, `utm_content:`, `utm_term:` ou `anúncio:` com o valor; senão "(sem detalhe)". Cada linha traz os leads e as matrículas **desses leads** (RGMs distintos). Aparece em sub-linhas "↳" abaixo de Outras. As matrículas de Outras na linha principal continuam pelo último toque, então a soma das sub-linhas pode ser diferente.
- **O que não muda:** a classificação em Outras e as outras abas.

### 2026-12-10 — Campanhas: Dashboard sem "Leads por dia" e sem "Matrículas por origem"
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** tirar esses dois blocos do Dashboard.
- **Regra:** os dois cards saíram. A rota `/hoje` não devolve mais `matriculas_por_origem` (a consulta foi retirada). O `por_dia` continua, porque alimenta o card "Leads no mês (D-30)". A série diária fica na Evolução.

### 2026-12-10 — Campanhas: mês anterior, indicação só sem campanha e ajustes de leitura
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** Dashboard com "Mês anterior" no lugar de "Ano anterior". No Detalhamento: renomear "Matrículas por canal que converteu" para "Matrículas por canal", tirar o quadro "Funil" e deixar claro que cada barra é de leads POR semana. Na aba Campanhas, só a seta na conversão, sem o texto "acima/perto/abaixo da média". No Rastreio, o gráfico de formulários e WhatsApp em barras horizontais. "Indicação de consultor" aparecia em campanhas do Meta.
- **Regra (indicação):** é indicação só o negócio criado pelo Comercial/Comercial 2 (contact_source `comercial%`) **sem campanha**. Se a origem é google, meta ou outras, o contact_source é ignorado e o site sai do utm_source ou do referrer (senão "(sem site)"). Ver `_COMERCIAL_COM_CAMPANHA` em `_SITE`.
- **Mês anterior:** `/hoje` devolve `mes_anterior` (mesmo dia do mês anterior; dia 31 cai no último dia do mês; até a mesma hora quando é hoje), no lugar de `ano_anterior`. Antes de 01/10/2026 vem `disponivel: false`.
- **Detalhamento:** cada semana aparece como "28/09 a 04/10", com o cabeçalho "Leads que entraram na semana · em verde, os que já se matricularam" e o texto "N leads na semana · M matrículas".
- **Campanhas:** a seta ↑/–/↓ continua e o significado ficou no `title` e no `aria-label`.
- **Rastreio:** `BarrasEmpilhadas` ganhou `horizontal` (`indexAxis: "y"`). A altura cresce com o número de semanas ou meses.

### 2026-12-10 — Campanhas: abas renomeadas
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** Hoje vira **Dashboard**, Funil vira **Detalhamento** e Mídia vira **Campanhas**.
- **O que não muda:** rotas (`/hoje`, `/funil`, `/midia`), arquivos (`AbaHoje`, `AbaFunil`, `AbaMidia`) e o conteúdo das abas. Só o nome que aparece na tela.

### 2026-12-10 — Campanhas: Evolução por dia no Hoje e barra proporcional nas semanas do Funil
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o gráfico do Hoje tem que ser de leads **por dia**, não acumulado ao longo do dia, seguindo a referência "Evolução" (métrica, granularidade, atual × período anterior). As barras de leads × matrículas das semanas no Funil estavam erradas: as matrículas apareciam quase do tamanho dos leads.
- **Hoje:** a rota `/hoje` devolve `evolucao` (uma linha por dia desde 01/10/2026 até o dia mostrado). Os leads contam pelo dia de entrada em BRT e as matrículas pelo `matricula_em`, como RGMs distintos. O card "Evolução" (`Evolucao.tsx`) substitui o gráfico acumulado por hora e os botões Acumulado/Por hora. Métricas: Leads, Matrículas, Leads × Matrículas (dois painéis com o mouse sincronizado e eixo de largura fixa, para os pontos ficarem alinhados) e Conversão (matrículas ÷ leads do mesmo período, não por coorte). Granularidade: Dia (30), Semana (12) ou Mês (12), agrupada no navegador. O período anterior são os N períodos imediatamente antes, tracejados; antes de 01/10/2026 não há dado e a linha some. Quadros de resumo: total, média e pico, com a variação contra o período anterior. Os KPIs do topo (hoje × ontem até a mesma hora) continuam.
- **Funil:** cada semana virou uma barra só, todas na mesma escala. O comprimento é o total de leads da semana e o trecho verde no começo é a fatia que se matriculou. Saíram as duas barras com escalas próprias, que enganavam.
- **O que não muda:** "Leads por dia (30 dias)" por origem, maturação de 10 dias, cache de 3 min.

### 2026-12-10 — Campanhas: segunda rodada da Mikami (Hoje, Funil, Mídia, Rastreio, aba Cursos e atendentes)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** reorganizar as abas de Campanhas conforme a lista da Mikami.
- **Hoje:** a variação fica dentro do card "Ontem". Novos cards "Leads no mês (D-30)" (soma do `por_dia`) e "Ano anterior": a rota `/hoje` devolve `ano_anterior` (mesmo dia um ano antes, até a mesma hora). Antes de 01/10/2027 volta `disponivel: false`, porque o `leads_midia` começa em 01/10/2026. Saíram "Diferença", "Origem dos leads de hoje" e "Origem: hoje × ontem". Entrou "Matrículas por origem" (`matriculas_por_origem`: RGMs com `matricula_em` no dia, pela `origem_ultima`; sem ela, a `origem_lead`). "Conversão por canal" e "Google Ads por site" vieram da Mídia (`Conversao.tsx`, lendo `/midia` sem datas).
- **Cursos e atendentes:** aba nova com os cards de cursos mais procurados e leads por atendente que saíram do Hoje. Usa a mesma rota `/hoje` e tem o seu próprio seletor de dia.
- **Funil:** o quadro "Matrículas por canal que converteu" ganhou "Leads gerados" (`leads_por_origem`, pela origem do lead, criados no período) e "Conversão" (matrículas ÷ leads da mesma origem). As definições são diferentes (último toque × origem do lead), então a conversão de um canal pode passar de 100%; o texto do card avisa. O gráfico de barras das semanas virou linhas (barra de leads e barra de matrículas, cada uma na sua escala, mais a conversão), com destaque e dica ao passar o mouse.
- **Mídia:** "Comercial", "Comercial 2" e "Comercial Cruzeiro" (contact_source `comercial%`) viram **"Indicação de consultor"**, não site (`_site_por`). As campanhas do Google e do Meta trazem `site` (o de mais leads) e `sites` (quantos), mostrados na coluna Site como "Cruzeiro EAD +1". A dimensão Site saiu do seletor.
- **Rastreio:** filtro Todos, Só campanha e Só orgânico (`&tipo=campanha|organico`, aplicado no servidor aos formulários e aos cliques; clique sem utm nem ref = orgânico). Também vale a chave do cache. Não há mais visão diária: o gráfico agrupa por semana (começa na segunda) ou por mês no navegador. Formulários e cliques no WhatsApp ficaram num quadro só, em 4 séries: formulário e WhatsApp, cada um com campanha e orgânico. Saíram "Matrículas pelo último toque", "Por campanha", as colunas "Com campanha" e "Matrículas" do quadro por site, e "Qualidade do rastreio" (a resposta não traz mais `por_campanha` nem `qualidade`). "Quantos toques até a matrícula" continua e não sofre o filtro.
- **O que não muda:** regra de rastro e orgânico, maturação de 10 dias, rotas e caches de 3 min.

### 2026-12-10 — Financeiro: comparar ciclos, fechamento mensal, permanência por turma e conciliação parcial
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** comparar até três ciclos; margem, despesas, comissão reportada, resultado mensal e acumulado por ciclo; fechamento mensal com checklist (provisório × conferido); permanência financeira de verdade, pelas turmas e ciclos reais do Dashboard Comercial; conciliação parcial sem duplicar nem sumir receita; separar reportada, recebido e estimado; cobertura nas comparações. Histórico de 6 meses de repasses **não** é obrigatório.
- **Conciliação parcial:** a estimativa (comissão reportada ainda não recebida) agora desconta só o valor conciliado do pagamento (`GREATEST(reportada − conciliado, 0)`); antes, qualquer conciliação tirava o pagamento inteiro e a diferença sumia. No resumo de conciliação, o que foi conciliado em lançamento reprocessado (não vigente) continua contando, uma vez, pelo pagamento.
- **Resultado do mês:** cada mês traz `repasse_centavos` (comissão reportada), `repasse_recebido_centavos` (conciliado com caixa confirmado, pelo mês do pagamento), `repasse_a_receber_centavos`, `caixa_no_mes_centavos`, `margem_pct` (resultado ÷ reportada) e `fechamento` (provisorio | conferido | alterado_apos_fechamento). Total do período avisa quando há meses incompletos.
- **Fechamento:** tabela `fin_fechamento_mes` (sem linha = provisório). `POST /api/financeiro/fechamento/fechar|reabrir` (permissão de regras, motivo, auditoria). Obrigatório: relatório importado, mídia Google+Meta lançada, outras despesas lançadas. Repasse recebido é opcional. A foto dos valores fica gravada; se algo mudar depois, o mês aparece "mudou após conferir".
- **Comparar ciclos:** `GET /api/financeiro/ciclos/comparar?ciclos=a,b,c` (máx. 3, ciclos do `ciclos_comercial`). Alinha pelo mês do ciclo. O acumulado para no primeiro mês incompleto. A coluna "comparável" soma só os N primeiros meses completos em todos os ciclos.
- **Permanência financeira:** esperada pelo calendário da turma a partir do 1º pagamento (semestral a cada 6 meses). O `fim_previsto` da turma do Dashboard Comercial é o fim da janela de entrada, não do curso: não encerra a cobrança; paga = pagamento com competência da parcela no mês (rematrícula conta). Cancelada/transferida continua esperada (é a perda); concluída sai. Matrícula sem turma/1º pagamento fica fora da base, com cobertura parcial. Nova tabela "Permanência financeira por turma". A comparação "Semestres" virou "Ciclos": o ciclo da coorte vem do cadastro real; sem ciclo cadastrado, cai no semestre.
- **O que não muda:** visual e estrutura do módulo; resultado = comissão reportada − despesas; nulo continua desconhecido (nunca zero).

### 2026-12-10 — Financeiro: editar custo e cancelar repasse
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** "tudo q eu colocar tem como excluir ou editar?". Faltavam Editar nos custos e Cancelar no repasse lançado.
- **Editar custo** (`POST /api/financeiro/custos/<id>/editar`, permissão de regras, motivo obrigatório): corrige valor e/ou competência. Nada é sobrescrito: o custo antigo fica inativo, entra um novo com os mesmos dados e a correção, e a auditoria grava antes/depois. Gasto de mídia do mês (`fonte = midia_mensal`) corrige só o valor; trocar o mês é relançar no Gasto de mídia do mês.
- **Cancelar repasse** (`POST /api/financeiro/repasses/<id>/cancelar`, permissão de conciliar, motivo obrigatório): situação vira `cancelado` (já prevista no schema) e sai das contas, que só leem `confirmado`. Com alocação ativa não cancela: desfazer a conciliação antes. O índice único de documento passou a ignorar cancelados (`uq_fin_repasse_doc_ativo`), para relançar o mesmo documento certo.
- **O que não muda:** Desativar custo continua; nada é apagado de verdade no módulo.

### 2026-12-10 — Avaliação Comercial vira o portal "Academia de Polos" (Trilha comercial + Simulações completas + Supervisão)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** juntar na aba Avaliação Comercial a trilha de 5 dias ("Academia Comercial", que estava num site do ChatGPT) e o simulador do Treinamento, **com o visual e as funções iguais** ao portal "Academia de Polos" que o GPT publicou (`academia-de-polos-cruzeiro…chatgpt.site` e `/supervisao.html`).
- **Decisão (com o usuário):** a trilha passa a morar no **repo Treinamento** (serviço `treinmento`, branch `trilha-comercial`), não no painel. O servidor da trilha no ChatGPT não era acessível e foi refeito lá (`trilha/`, `trilha.py`): progresso por nome + navegador no SQLite, liberação dos dias pelo supervisor e "Atendimento com IA" usando a mesma `OPENAI_API_KEY` da AV03. O painel **não** ganhou chave da OpenAI.
- **Portal no painel (`templates/simulador/academia.html` e `academia_supervisao.html`):** cópia do HTML/CSS do site do GPT, servida pelo painel (mesma origem), para a Supervisão abrir sem senha.
  - `GET /simulador/academia` (`simulador_comercial`): cartões **Trilha comercial** ("Acessar treinamento" abre a trilha dentro do portal, com "Abrir trilha em outra aba") e **Simulações completas** ("Acessar simulador" abre a AV03 em outra aba). "Supervisão" no topo só com `simulador_comercial_supervisor`; sem ela, aparece "Cruzeiro do Sul".
  - `GET /simulador/academia/supervisao` (`simulador_comercial_supervisor`): cartões **Progresso da trilha** (`/simulador/resultados?parte=trilha`) e **Resultados das simulações** (`?parte=simulacoes`), em outra aba como no GPT. Saíram as frases "use as credenciais…": no painel não pede senha.
- **Tela (`Simulador.tsx`):** só o iframe de `/simulador/academia` ("Abrir em nova aba" abre o portal). As abas da primeira versão deste dia saíram.
- **Rota (`routes/simulador.py`):** `GET /api/simulador/url` devolve também `trilha` = `<SIMULADOR_URL>/trilha/?nome=<nome do login>` e `academia`. O nome só preenche o campo quando ele está vazio: não é identificação segura. A central repassa também `GET /api/supervisor/trilha` e `POST /api/supervisor/trilha-release`, troca `src="/trilha/` pelo endereço do serviço e troca "Voltar à central" por "Voltar à Supervisão".
- **O que não muda:** permissões, `SIMULADOR_URL`, `SIMULADOR_SUPERVISOR_PASSWORD` e a AV03. O progresso feito no site do ChatGPT **não** foi migrado. O painel da trilha do GPT (`/supervisao`, com login do ChatGPT) não pôde ser visto; o "Progresso da trilha" é o da central do Treinamento.
- **Deploy:** primeiro o merge da `trilha-comercial` na `main` do Treinamento (rebuild do `treinmento`), depois o painel.
- **Testes:** `tests/test_simulador_url.py` (portal, supervisão com/sem permissão, nome na URL, repasse da trilha) e `Simulador.test.tsx`. No Treinamento: `tests/test_trilha.py`.

### 2026-12-10 — Todas as telas ocupam a largura toda (zoom reduzido)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** com zoom reduzido, as telas ficavam presas à esquerda com espaço vazio ao lado (Dashboard, Campanhas e as outras).
- **Regra:** a largura é da estrutura, não de cada página. Uma regra em `estilo.css` (`.tela-entra :is(.max-w-4xl … .max-w-7xl):not([role="dialog"])`) tira esses limites dentro da área de conteúdo, inclusive nas sub-telas. Modais (`role="dialog"`) e limites pequenos (campos, colunas, avisos `max-w-xl`) ficam como estão.
- **Página nova:** não precisa de `max-w-*` no container; se puser 4xl a 7xl, a regra anula.
### 2026-12-10 — Consultor interno: consultor que só existe no Bwipo ganha um número no lugar do Kommo ID
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** criar logins para consultores novos. Quem não tem conta no Kommo não tinha o que pôr no campo "Kommo user ID", e sem ele a Minha Performance, as metas, as equipes e o PIX não enxergam a pessoa. Em 10/12, 7 consultoras do Bwipo com vendas estavam sem vínculo (Thalyta 53 negócios, Marina 45, Ariadne 38, Luana 38, Jaqueline 37, Dayane 35, Karolaine 35).
- **Por que não usar o ID do Bwipo no campo:** o ID do Bwipo é texto de 25 caracteres (`cmu2t8ad7…`), e o `kommo_user_id` é inteiro no `app_users` e em mais 10 tabelas. Trocar o número de quem já existe faria a pessoa perder o histórico (em 10/12: 21.766 vendas com dono do Kommo, 210 metas de campanha, 93 membros de equipe, 193 decisões de conflito, 14.264 linhas de `kommo_leads_dia`).
- **Regra (`services/consultor_interno.py`):** tabela `consultor_interno (id BIGINT PK, bwipo_user_id UNIQUE, nome, email, criado_em, criado_por)`, criada na primeira criação. Os números começam em **900.000.000**; os IDs do Kommo vão de 8,2 a 15,4 milhões, e o `integer` do Postgres comporta até 2,1 bilhões. O usuário do Bwipo é ligado ao número em `bwipo_kommo_user_depara` com `match_type = 'interno'`. O `_rebuild_user_depara` (sync de agentes) **não sobrescreve** `interno`, como já não sobrescrevia `manual`. Quem já está ligado a um consultor é recusado. Criar de novo devolve o mesmo número. `LOCK TABLE` impede dois cliques de gerar o mesmo número. A leitura (`listar`, `nomes`) usa `to_regclass` e devolve vazio sem a tabela.
- **Rota:** `POST /api/bwipo/painel/consultor-interno {bwipo_user_id}` (só admin). Resposta `{ok, id, nome, novo}`, ou 400 com a mensagem. Remonta a `bwipo_painel_base`.
- **Onde o interno aparece:** Editar consultores (`/api/bwipo/painel/consultores`, campo `interno`; "Interno #N" no lugar de "Kommo #N"; botão "Criar consultor interno" nos responsáveis do Bwipo sem consultor). Lista de agentes da Minha Performance e da Premiação (`/api/minha-performance/agentes`, `_com_internos`). Cálculo da meta diária. Nome exibido (`_kommo_user_display_name`). Nome do dono da venda (`_fetch_kommo_user_names`, resolvido antes da API do Kommo, que nunca é chamada para interno). O campo "Kommo user ID" do cadastro de usuário ganhou uma dica.
- **Uso:** Dashboard Comercial Bwipo → Mais ferramentas → Editar consultores → "Criar consultor interno" no responsável → colocar o número no campo "Kommo user ID" do login da pessoa.
- **O que não muda:** quem já tem Kommo ID; a ordem do dono da venda (manual > Bwipo tombado > Kommo > Bwipo > Admin). O interno entra pelo passo "dono no Bwipo", como já entrava pelo nome. O ranking do Dashboard do Supervisor continua lendo só o Kommo e não mostra interno.
- **Conferido:** o SQL rodou no Postgres de produção dentro de uma transação desfeita (ROLLBACK): a Thalyta recebeu 900000000, a segunda chamada devolveu o mesmo número e a Rahi (ligada ao Kommo 15352480) foi recusada; nada ficou gravado.
- **Testes:** `tests/test_consultor_interno.py` (18) e `tests/test_consultor_interno_js.py` (harness `tests/js/consultor_interno_harness.js`).

### 2026-12-10 — Campanhas: orgânico só sem NENHUM rastro
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** validar os números com a regra do comercial: sem nada de rastro = orgânico; qualquer informação de rastro = pago.
- **Validação:** Rastreio de 04/12 a 10/12 (13:06) bateu exato com o Supabase `campanhas_google` (3.370 formulários, 765 recadastros, 2.917 pessoas, 3.089 com campanha). Nenhum formulário orgânico desde 01/10 tinha outro campo de rastro. O fluxo `tracking-whatsapp` copia utm/gclid do clique para o contato, então WhatsApp com ref segue o clique e sem ref fica orgânico.
- **Regra:** além de utm_source, utm_campaign, gclid, fbclid e ctwa, contam como rastro utm_medium, utm_content, utm_term e os nomes de anúncio resolvidos (lead) e pt_utm_medium (clique). Com rastro que não é Google nem Meta = Outras (pago), inclusive no negócio do SIAA (SIAA salvo vira o canal pago quando o rastro aparece). Referrer e o nome do formulário (contact_source) não são rastro. `chatgpt.com` e `ig` continuam pagos (Outras/Meta).
- **O que não muda:** Google/Meta como antes; pendente continua "Aguardando origem" até o contato ser lido.

### 2026-12-10 — Campanhas: escolher a data, gráficos explicados e tela na largura toda
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (Mikami):** escolher a data que quer ver; não entendeu "Leads acumulados por hora" nem "Conversão por semana de entrada do lead"; com zoom reduzido sobrava espaço vazio ao lado.
- **Datas:** Hoje aceita `?dia=` (dia passado = dia inteiro contra o dia anterior; sem fila nem atualização automática). Funil, Mídia e Rastreio aceitam `?ini=&fim=` (cada um opcional; presos entre 01/10/2026 e hoje; invertidos, trocam). Sem datas, o padrão de antes (12 semanas / 30 dias). Cache por combinação de datas. Matrículas continuam contadas até hoje.
- **Mídia com datas:** o corte maduras × maturando continua o mesmo (10 dias após o fim da semana); com datas escolhidas, um dos lados pode vir `null` e a tela avisa.
- **Gráficos:** o de Hoje virou "Leads acumulados ao longo do dia" com explicação e a opção "Por hora" (leads de cada hora, derivado do acumulado no front). O do Funil virou "Conversão dos leads de cada semana" com explicação do que é a barra e por que as recentes ficam claras.
- **Largura:** a página Campanhas usa a largura toda (saiu o `max-w-7xl`, que deixava a tela presa à esquerda).

### 2026-12-10 — Campanhas: Hoje compara com ontem, leads por dia, conversão por canal e Google por site
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (Mikami):** trocar "Média das 2 semanas" pela comparação com o dia anterior; gráfico de leads por dia; separar o Google Ads por site; mostrar lead × matrícula × % de cada canal ("o volume do Google sempre vai ser maior, precisamos da taxa de conversão de cada canal").
- **Hoje:** base de comparação = **ontem no mesmo horário** (série acumulada `ontem`). As linhas do gráfico são Hoje, Ontem e Há 7 dias (`semana_-1`, tracejada); `semana_-2` saiu. KPI "Ontem", variação e diferença contra ontem; origens e cursos também. Novo `por_dia` (30 dias, hoje até agora, por `origem_lead`, cancelados fora) em barras empilhadas com a ordem e a cor fixas das origens.
- **Mídia:** `midia()` devolve `por_canal` (todas as origens, mesmas semanas maduras do topo). Dois cartões acima do seletor de canal: "Conversão por canal" e "Google Ads por site", com leads, matrículas, conversão e total. A barra mostra a conversão, não o volume.
- **Site:** nomes amigáveis (Cruzeiro EAD, Eduit, ead.eduit, soead) pelo `contact_source`, depois `utm_source`, depois domínio do referrer; `ead.eduit` é testado antes de Eduit.
- **O que não muda:** período maduro de 10 dias, atribuição e cache de 3 min das rotas.

### 2026-12-10 — Financeiro / Visão geral: filtro de ciclo no resultado do mês do repasse
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** filtro de ciclo; no ciclo 2026/2 aparecem os meses de repasse dele, no 2026/1 os dele, e assim por diante.
- **Regra:** os ciclos são os do Dashboard Comercial (`ciclos_comercial`, `dt_inicio`/`dt_fim`; `painel.ciclos_comerciais`). O ciclo é uma **janela de meses do repasse** (mês do pagamento do aluno dentro do ciclo); **não** filtra alunos que entraram naquele ciclo. `GET /api/financeiro/mes?ciclo=<nome>&mes=` devolve a série com os meses do ciclo, o `total` (repasse e despesas somam o que existe; resultado soma só os meses completos, com repasse e despesa; `meses_completos` diz quantos) e `ciclos`. Sem `mes` (ou mês fora do ciclo), abre no último mês do ciclo que já tem relatório. Sem ciclo, continua com os 6 meses até o mês.
- **Nome padronizado:** `normaliza.rotulo_ciclo` mostra todo ciclo como `AAAA/S` ('26.1', '2026.1', '26/1' → '2026/1'; outro formato fica como veio). Vale no filtro (`rotulo`; o valor enviado continua o `nome` original) e no código das turmas do calendário (`2026/2 · Agosto`). Na primeira "Atualizar turmas" depois disso, cada turma cujo nome mudou ganha uma revisão (a data do 1º pagamento é mantida). O cadastro do Dashboard Comercial não é alterado.
- **Tela:** select "Ciclo" (padrão "últimos 6 meses") antes de "Repasse de"; com ciclo, ◀ ▶ e o campo de mês ficam presos ao ciclo, aparece a faixa "Total do ciclo" e o gráfico vira "Meses do ciclo <nome>".
- **Testes:** `tests/test_financeiro_pg.py::test_resultado_por_ciclo_soma_os_meses_do_ciclo`, `frontend/src/paginas/financeiro/Modulo.test.tsx` ("filtro de ciclo pede os meses do ciclo e mostra o total dele").
### 2026-12-10 — Financeiro: data do 1º pagamento de cada turma
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** informar a data completa do 1º pagamento de cada turma, no lugar do mês ("1ª competência").
- **Regra:** nova coluna `fin_turmas_calendario.primeiro_pagamento DATE` (`ALTER ... ADD COLUMN IF NOT EXISTS` em `sql/financeiro_up.sql`). Em `salvar_turma`, quando ela vem, a `primeira_competencia` passa a ser o mês dela (o cálculo da competência de cada parcela continua igual: 1ª competência + parcela − 1). A data é carregada nas revisões feitas por "Atualizar turmas do Dashboard Comercial". Na tela, o campo é "Data do 1º pagamento" (obrigatório no formulário) e a coluna "1º pagamento" mostra dd/mm/aaaa com um botão Editar em cada linha (abre a data na própria linha e pede o motivo ao salvar); uma turma antiga que só tem o mês aparece como "mês MM/AAAA".
- **O que não muda:** revisão com motivo e auditoria; `primeira_competencia` continua no banco e na API.
- **Testes:** `tests/test_financeiro_pg.py::test_turma_vem_do_dashboard_comercial`.
### 2026-12-10 — Financeiro / Visão geral: filtro principal = mês do repasse
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o filtro que importa é o mês do repasse ("repasse de novembro → o resultado"); o filtro de coorte de matrículas fica em segundo plano.
- **Regra:** mês do repasse = **mês do pagamento do aluno** (como vem o relatório da instituição), não a data em que o dinheiro caiu. `GET /api/financeiro/mes?mes=AAAA-MM` (`painel.resultado_mes`, cache de 5 min): repasse = comissão reportada vigente dos pagamentos do mês; despesas = `fin_custos` ativos com competência no mês; resultado = repasse − despesas; alunos pagantes = RGMs distintos; matrículas novas = confirmadas no mês; 6 meses de série. Escopo empresa toda (sem filtros de polo/curso). Sem relatório → repasse nulo; sem despesa lançada → despesas e resultado nulos (nunca zero); sem mídia lançada → aviso de despesas incompletas. Sem `mes`, abre no último mês com relatório.
- **Tela:** a Visão geral abre no cartão "Resultado do repasse de <mês>" (◀ ▶, Último repasse, Recalcular). A análise por coorte (barra Matrículas de/até, Dados até, Canal, Mais filtros e os indicadores CAC/LTV/permanência/payback) fica num bloco recolhido e só calcula quando aberto. Vida útil, Rentabilidade e Marketing seguem com a barra de coorte no topo.
- **Testes:** `tests/test_financeiro_pg.py::test_resultado_do_mes_do_repasse`, `frontend/src/paginas/financeiro/Modulo.test.tsx` ("visão geral abre no resultado do mês do repasse…").
### 2026-12-10 — Campanhas: aba Rastreio sobre o Supabase `campanhas_google`
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** uma página com todo o rastreio dos leads dos sites (Cruzeiro EAD, Eduit, ead.eduit, soead): o que veio de campanha, o que é orgânico (sem rastro = orgânico), recadastros e qual canal levou a matrícula.
- **Fonte:** o n8n `criacao_lead_preco_v3_csv` grava **uma linha por formulário** em `campanhas_google` (lead novo e recadastro, `recadastro = true`), com utm, gclid, telefone e, desde 08/12/2026, `origem`. O `id_lead` vinha vazio no lead novo (corrigido no n8n em 10/12 para o id do negócio); a ligação com o CRM é pelo **telefone** (`phone_norm`, igual a `leads_midia.telefone_norm`).
- **Cópia:** job `entradas_site` (worker, a cada 5 min, `ENTRADAS_SITE_JOB=0` desliga) copia só as linhas novas (id maior que o último) para `entradas_site` no banco google_ads, a partir de 01/10/2026. Usa a chave pública do Supabase que já estava em `services/google_ads_insights.py`. A tela nunca chama o Supabase.
- **Classificação:** canal pelo mesmo `bwipo_campanhas.origem` (gclid ou "google" no utm_source → Google; ig/meta → Meta; outra utm → Outras; nada → Orgânico). Site pela `origem` do formulário; sem ela, pela conta no `utm_source` (google_cruzeiroead, google_eduit). UTM repetida (`a,a`) é corrigida e contada na qualidade.
- **Atribuição** (`rastreio_painel.atribuir`): matrículas com `matricula_em` no período; toques da pessoa = formulários (qualquer data desde 01/10) + negócios do CRM com origem (pega WhatsApp/Meta, que não passam pelo formulário). Negócio criado até 10 min depois de um formulário é o próprio formulário. A matrícula vai para o último toque até o fim do dia dela.
- **Não muda:** abas Funil e Mídia seguem sobre `leads_midia`.
- **Cliques no WhatsApp (mesmo dia):** o n8n `whatsapp-clique` grava cada clique no botão em `whatsapp_clique` (banco google_ads: ref, página, utm ou `pt_utm_*`, gclid/gbraid/wbraid, fbclid/fbc) e, quando a pessoa manda mensagem, o ref em `ref-falou`. A aba lê as duas direto (sem cópia), checa as colunas no `information_schema` e mostra "Indisponível" se a tabela não existir. Canal pela mesma regra do formulário (fbc/fbclid sem gclid = Meta); site pela conta no utm_source. O clique **não tem telefone**: só entra na atribuição de matrícula se `ref-falou` tiver `contact_id` (o webhook `tracking-whatsapp` recebe `contactId`, mas hoje grava só o ref). Com a coluna, o painel usa sozinho.

### 2026-12-10 — Campanhas: site pela origem do formulário e negócio reativado em outra fila
- **Modelo usado:** Claude Opus 5.5.
- **Contexto (n8n da Cruzeiro, fluxo `criacao_lead_preco_v3_csv`):** o webhook recebe `origem` (form-cruzeiro, form-eduit...), `utm_*` e `gclid`. Lead novo: cria contato + negócio em "Sem resposta" com `trackedInfo` (utm e gclid) e `contact.source = origem`. Lead que já existe e está em fase fria: o negócio é **movido para outra fila** (outro pipeline), ganha nota, e a campanha da reentrada vai só para o Supabase (`campanhas_google` com `recadastro = true`). Não envia `fbclid` nem a URL da página.
- **Site:** `contact_source` entrou em `CHAVES_MIDIA` (gravado na criação, nunca sobrescrito). `_SITE` usa primeiro `contact_source` e só depois o domínio do `referrer`. O front nomeia `form-cruzeiro` e `form-eduit`; o resto aparece como veio.
- **Reativação:** `ler_fonte` lê negócios de todos os pipelines (flag `principal`); `sincronizar` só cria linha nova a partir do Principal, mas continua atualizando (matrícula, status, fila) a linha que já existe quando o negócio vai para outra fila. Antes, essas matrículas paravam de ser vistas.
- **Pendente (resolvido no mesmo dia pela aba Rastreio):** campanha da reentrada só existia no Supabase `campanhas_google`.

### 2026-12-10 — Campanhas: rastro do formulário que chega depois da criação do lead
- **Modelo usado:** Claude Opus 5.5.
- **Contexto:** o n8n da Cruzeiro cria o lead do formulário em "Sem resposta", manda a ativação e só depois grava campanha/gclid nas informações rastreadas do contato. O coletor (`bwipo_contact_ads`, a cada 5 min) lia o contato uma vez só: se passasse antes do n8n, o lead virava "orgânico" para sempre.
- **Regra:** `_pendentes` relê contato coletado **sem nenhum rastro** (utm_source, utm_campaign, gclid, fbclid, ctwa_clid, ad_source_id vazios) a cada `RELER_SEM_RASTRO_MIN` (20) min, até `_MAX_TENTATIVAS`, enquanto o negócio tem menos de `JANELA_RASTRO_HORAS` (48) h. Em `leads_midia`, `origem_lead = 'organico'` pode virar a campanha se o rastro chegar dentro dessas 48 h (a jornada recomeça com o canal certo). Depois da janela, a origem fica e o canal novo vai só para o último toque.
- **Não muda:** origem de campanha (google, meta, outras, siaa) nunca é trocada; leads antigos já classificados como orgânico fora da janela não são reclassificados.

### 2026-12-10 — Campanhas: matrícula creditada ao último canal (último toque) e jornada de canais
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (Mikami):** a matrícula tem que ser do canal que converteu, o último por onde a pessoa entrou, e não da primeira entrada; mostrar % de matrículas por origem e por quantos canais a pessoa passou.
- **Regra:** a origem da entrada (`origem_lead`, `utm_*`) continua gravada na criação e nunca sobrescrita. Novas colunas em `leads_midia`: `origem_ultima` (canal atual do contato, recalculado a cada sync), `canais_vistos` (sequência `google>meta`, sem repetir em seguida) e `ultimo_toque_em`. As três **congelam quando o negócio já tem matrícula**.
- **Atribuição** (`leads_midia_painel.atribuicao`, dentro de `funil`): por RGM, pega o negócio mais recente com matrícula; a jornada é a origem de cada negócio do mesmo `contact_id` até ele, mais `canais_vistos`. O último canal leva a matrícula; a tela mostra também quantas iriam para cada canal pelo primeiro toque, faixas 1 / 2 / 3+ canais e os caminhos mais comuns.
- **Limite:** `bwipo_contact_ads` guarda uma linha por contato, regravada a cada negócio novo. Entradas que viram negócio novo contam desde 01/10/2026; nova entrada no mesmo negócio só é vista a partir de 10/12/2026 (antes não havia histórico). Se o CRM não atualizar as UTMs do contato numa nova entrada, o último toque fica igual ao primeiro.
- **Não muda:** aba Mídia continua creditando a campanha do negócio que tem o RGM; regra dos 10 dias. Funil passa a dizer desde quando conta (`desde`) e "1 dia" no singular.

### 2026-12-10 — Campanhas, aba Mídia: período na tela e dimensão Site
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** dizer na tela qual prazo entra na conta e de qual site são as campanhas.
- **Período:** `leads_midia_painel.periodo(hoje)` vai na resposta de `/api/campanhas-midia/midia` (`periodo`). Corte pela **data de entrada do lead**: maduras = do início da janela de 12 semanas (nunca antes de 01/10/2026, início da `leads_midia`) até o domingo da última semana fechada há 10 dias; matrículas desses leads contam **até hoje**; maturando = dia seguinte até hoje. A faixa aparece no topo da aba.
- **Site:** `referrer` (de `bwipo_contact_ads`) entrou em `CHAVES_MIDIA`: gravado na criação, nunca sobrescrito; a coluna é criada com `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` e o job preenche as linhas antigas na próxima rodada. Site = domínio do referrer sem esquema e sem `www` (`_SITE`, regex no SQL); sem domínio → `(sem site)`. Dimensão `por_site` no Google e no Meta; não no WhatsApp do site.
- **Não muda:** regra dos 10 dias, contagem de matrícula por RGM distinto, demais dimensões.

### 2026-12-10 — Inadimplência / Histórico: valores só para admin
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** só admin vê o Histórico completo; os demais veem só quantidades (cartões Devendo, Pagaram, Saíram do curso, Sem matrícula e o bloco "Alunos devendo"), sem nenhum valor do que a empresa ganha.
- **Regra:** no servidor, `GET /api/inadimplencia/historico/resumo` tira para quem não é admin todo campo de valor (`valor*`, `repasse*`, `media_por_aluno`, `base_valor`, `pct_recuperado_valor`, `pagou_sem_comissao`, `pct_repasse_especulado`) e devolve `completo: false`; a lista de alunos e o CSV (`/historico/alunos`) passam a ser só admin (`@so_admin`). Admin = papel `admin` ou login de emergência, como em `permissoes.tem_alguma_pagina`. A tela segue o `completo`: sem ele, esconde o cartão Repasse recuperado, os valores do cartão Devendo, as notas de repasse, os blocos Repasse em aberto e % recuperado, a tabela por competência, a lista de alunos e o Apagar última rodada.
- **O que não muda:** aba Atual; admin vê tudo como antes; upload das planilhas (página `update`).
- **Testes:** `tests/test_inad_historico_rotas.py` (`test_resumo_sem_valores_para_quem_nao_e_admin`, `test_lista_de_alunos_e_exportacao_so_admin`), `frontend/src/paginas/Inadimplencia.test.tsx` ("quem não é admin vê só quantidades").

### 2026-12-10 — Financeiro: turma e ciclo = os do Dashboard Comercial (substitui o cadastro por ciclo do #269)
- **Pedido:** a data da turma é a janela de **entrada** (início e fim), não o início das aulas. Usar de base a mesma turma e ciclo do Dashboard Comercial.
- **Regra:** `sincronizar_turmas_comerciais` espelha `turmas_comercial` + `ciclos_comercial` em `fin_turmas_calendario` (chave `com-<id>`, `codigo_turma` = "26.1 · Março", `inicio_aulas`/`fim_previsto` = início/fim da entrada). Mudou nome, nível ou data: nova revisão, mantendo a 1ª competência informada no Financeiro. Turma apagada no comercial deixa de valer. Registros `ciclo-*` do #269 deixam de valer.
- **Vínculo:** `vincular_turmas_comerciais` liga graduação e pós pela data de confirmação, preferindo o mesmo nível; sem turma do nível, vale a da data (igual a `_resolve_turma` do comercial). Vínculo manual não é tocado.
- **Quando roda:** botão "Atualizar turmas do Dashboard Comercial" (`POST /api/financeiro/turmas/comercial`, P_REG) e no fim de `sincronizar_matriculas`.
- **No Financeiro só se informa** a 1ª competência de cobrança de uma turma (revisão com motivo). A duração média do planejamento ignora as turmas `com-`/`ciclo-` (janela de entrada não é duração de curso).
- **Não muda:** tabela (sem migração), turmas manuais antigas, `_competencia`.

### 2026-12-10 — Campanhas: acesso da Vanessa Mikami pelo código
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** liberar a página Campanhas (`campanhas_midia`) para `mikami@eduit.com.br`.
- **Regra:** `db.CAMPANHAS_MIDIA_ALLOWLIST` + `_ensure_campanhas_midia_page()` no boot (`app.py`): grava `campanhas_midia` em `user_permissions` para quem tem o login na lista (`username` ou `email_cruzeiro`). **Só concede, nunca revoga**: tirar alguém da lista não remove o acesso, e isso se faz na tela de Configurações.
- **Não muda:** a aba Conferência (`/api/campanhas-midia/aceite`) continua só admin. Para outros usuários, a tela de Permissões segue sendo o caminho.

### 2026-12-10 — Financeiro: turma = ciclo (calendário igual para graduação e pós)
- **Pedido:** o calendário acadêmico não deve ter curso nem polo (são só filtros). A turma é por data, pelo ciclo, com a mesma regra para todos de graduação e pós.
- **Regra:** `salvar_turma` com `ciclo` (AAAA/1 ou AAAA/2) grava a chave fixa `ciclo-AAAA/N` com nível/modalidade `todos` e sem curso/polo. Salvar o mesmo ciclo de novo = revisão (exige motivo).
- **Vínculo automático:** `vincular_turmas_por_ciclo` liga `fin_matriculas.turma_chave` pela coluna `ciclo` para nível que contém "gradua" (Graduação e Pós-Graduação). Roda ao salvar o ciclo e no fim de `sincronizar_matriculas`. Vínculo manual (`vincular_turma`) nunca é sobrescrito.
- **Não muda:** tabela `fin_turmas_calendario` (sem migração), turmas antigas por curso/nível continuam valendo, `_competencia` e a permanência financeira leem a turma como antes.

### 2026-12-10 — Financeiro: revisão pós-#267 (executivo, três relógios, central de preparação)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** evoluir o módulo aprovado (sem reconstruir): visão executiva enxuta, vida útil por semestre e mesma maturidade, simuladores com cenários, central de preparação, marketing por 6 dimensões, correções de datas do caixa. Relatório em `docs/financeiro_v2.md`.
- **Caixa pela data do recebimento:** `fatos.caixa` é somado por `date_trunc(fin_repasses_recebidos.data_recebimento)`, não mais pelo mês do pagamento do aluno. Payback e LTV realizado usam esse relógio.
- **Duplicidade pela conciliação:** mês só com relatório (estimado) soma o caixa recebido nele + a comissão reportada **ainda não conciliada** (`fatos.pendente`, pelo mês do pagamento). Baixa conciliada até o corte sai da estimativa. Mês com extrato conferido = só caixa. Mês sem nada, mas com caixa conciliado, = caixa parcial. Nada é puxado para trás.
- **Três relógios na tela:** `painel.relogios` (global) separa comissão por mês de pagamento, por competência (`l.competencia`, hoje vazia nos relatórios) e caixa por data de recebimento (conciliado e total).
- **Semestre:** `painel.semestre_de` = jan–jun .1, jul–dez .2 pelo mês da confirmação. `semestres()` só tem Mi quando todas as coortes do semestre chegaram em Mi.
- **Central de preparação:** `GET /api/financeiro/preparacao` (só leitura). Repasses (extrato) são **opcionais**: sem eles LTV e payback ficam "estimado". `GET /api/financeiro/custos/midia-sugestao` (P_REG) lê `meta_campaigns` e **não grava**. Google não tem gasto integrado.
- **Simulação rápida:** `rapida(orc, cac, ltv, horizonte_meses=24, meta_ltv_cac=3)` devolve os cenários conservador (CAC +20%, LTV −15%), base e otimista (CAC −15%, LTV +15%). As respostas do front usam número de sequência (resposta velha é ignorada).
- **Front:** padrão dos filtros = último mês fechado. CSV leva `dim`. Filtro ativo aparece como etiqueta removível. Selo novo "reportado".
- **Não muda:** rotas, permissões, regras versionadas, `FINANCEIRO_USUARIOS`, o caso obrigatório da rápida.

### 2026-12-10 — Financeiro: redesenho em 7 áreas (Inteligência Financeira)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** redesenho completo do módulo (navegação, visual claro/escuro, simuladores) e correção dos itens da auditoria. Sem merge e sem deploy até aprovação visual. Relatório em `docs/financeiro_redesenho.md`.
- **Uma página só:** `frontend/src/paginas/financeiro/Modulo.tsx`. As rotas `financeiro`, `financeiro_dashboards` e `financeiro_simulador` continuam (permissões iguais) e abrem o módulo na área certa. No menu viram **um item só**, "Inteligência Financeira", que aponta para a primeira das três que a pessoa tem (`GRUPOS_FUNDIDOS` em `frontend/src/menu.ts`); `?area=` guarda a área. Área sem permissão some da barra.
- **Caixa por mês de pagamento:** o gráfico "por mês de pagamento" soma o repasse pelo mês em que **o aluno pagou** (antes misturava reportada estimada com caixa conciliado de outro mês). Com filtro de segmento ele ignora o filtro e mostra o selo "todos os segmentos" (`escopo_por_mes_pagamento`).
- **Comissão revisada:** `fin_pagamentos_aluno.chave_base` = chave do evento **sem** o valor da comissão. Linha nova com a mesma base e outro valor não entra como pagamento novo: vira `ja_importada` + pendência `comissao_revisada`. A chave de idempotência antiga não muda.
- **Simulação rápida:** `POST /api/financeiro/simulador/rapida` (P_SIM), `simulador.rapida`: matrículas = orçamento ÷ CAC (para baixo), contribuição = matrículas × LTV. Caso obrigatório: 75.000 / 120 / 430 → 625, 268.750, 193.750, 3,58x.
- **Simulador avançado:** mudar premissa marca o resultado como desatualizado e recalcula em 800 ms (AbortController; resposta velha descartada). "Usar histórico" limpa premissa que veio de histórico anterior e ficou sem base (o que foi digitado à mão fica).
- **Lote preso:** no boot, lote em `processando`/`publicando` vira `erro` com nota (só no boot: não há job concorrente com 1 worker).
- **Front sem fórmula continua:** cascata (`de`/`ate`), comparação (`variacao_pct`), payback de referência e acumulados vêm prontos de `painel.py`. Desconhecido = "sem dados" com o motivo, nunca zero; gráfico todo nulo mostra aviso em vez de eixo vazio.
- **Não muda:** regras de comissão, versionamento, auditoria, permissões e a trava `FINANCEIRO_USUARIOS`.

### 2026-12-09 — Inadimplência / Histórico: repasse em aberto (especulação) e repasse recuperado (planilha de comissão)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** na aba Histórico, os valores passam a ser de repasse da faculdade para a empresa. "Valor em aberto" vira **Repasse em aberto** = valor em aberto × 30% (fixo, com aviso de especulação; `PCT_REPASSE_ESPECULADO` em `routes/inad_historico.py`). "Valor recuperado" vira **Repasse recuperado**, com o valor real da planilha "Comissão Detalhado" (colunas RGM Aluno, Nr. Titulo, Tipo Titulo, Data Pgto, Tipo Pgto., Descrição Comissão, Valor Pago, Valor Comissão).
- **Regra do repasse recuperado (`services/inad_historico.repasse_recuperado`):** só alunos `pagou` (evasão fora). A planilha não diz qual mensalidade foi paga, então: quem saiu de uma lista pagou aquele mês; quem saiu de várias pagou todas. Cada pagamento (Valor Comissão > 0, até a data da rodada) só se divide entre os meses cujo **corte da inadimplência** é anterior à data dele, na proporção da dívida. Corte = dia 25 da competência, ou a segunda-feira seguinte se o 25 cai no fim de semana (`corte_inadimplencia`; regra da empresa: passou do dia 25, está inadimplente). Não é a data do relatório de base: quem pagou entre o dia 25 e a base ainda aparece no relatório por causa da compensação, mas já pagava em atraso (em nov/2026 isso trouxe ~235 alunos e ~R\$ 18 mil). Teto por mês = dívida × % real do aluno (coluna J), para a mensalidade corrente paga junto não virar recuperado. Quem pagou sem comissão na planilha conta em `pagou_sem_comissao`.
- **Dados:** card "Comissão (repasse)" no Upload Acadêmico (`POST /api/inadimplencia/historico/comissao`, página `update`); tabela `inad_hist_comissao` (sem nome do aluno; chave única evita duplicar no reenvio). O repasse é recalculado no upload da comissão e no de cada rodada (`inad_hist_resumo.repasse_recuperado`/`pagou_sem_comissao`), nunca na leitura. A planilha é mensal (fim do mês, com os pagamentos do mês); com a primeira (pagamentos de nov/2026) o repasse recuperado ficou em R$ 160.005,36 e novembro zerado (base 30/11).
- **O que não muda:** aba Atual, contagens de alunos e % do Histórico.
- **Testes:** `tests/test_inad_historico_nucleo.py` (repasse), `test_inad_historico_db.py` (comissão e recálculo), `test_inad_historico_rotas.py` (upload e resumo), `frontend/src/paginas/Inadimplencia.test.tsx` e `Update.test.tsx`.

### 2026-12-09 — Financeiro: piloto liberado só por login (FINANCEIRO_USUARIOS)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** liberar o módulo financeiro só para uma conta.
- **Regra:** `permissoes.financeiro_liberado()` lê `FINANCEIRO_USUARIOS` (logins separados por vírgula, sem diferença de maiúsculas). Fora da lista, **inclusive admin e login de emergência**, o menu (`navegacao.carregar_usuario`, `/api/me`) não mostra nenhuma página `financeiro*` e o blueprint responde 403 a qualquer `/api/financeiro/*`. Variável vazia = ninguém.
- **Não muda:** `FINANCEIRO_ENABLED=1` continua sendo o que cria as tabelas. Para abrir a mais gente: acrescente o login na variável e reinicie; para encerrar o piloto, remova a trava no código.

### 2026-12-09 — Financeiro: homologação etapa 7 (auditoria, correções, histórico de matrículas)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** homologação final do módulo (etapas 1–6), sem deploy e sem tocar produção. Relatório em `docs/financeiro_etapa7_homologacao.md`.
- **Aba Métricas = Dashboards:** `repo.metricas_coorte` delega a `painel.carregar/coortes` (rateio, corte, pagantes e custo recorrente iguais). Só a inadimplência é calculada à parte. De 13,6 s para 0,2 s.
- **Mídia lançada à mão:** cobertura `custos_midia` só fica **completa** com Google **e** Meta no mês; um só = parcial (o outro não vira zero). "Outros" em branco = não houve.
- **Permanência:** a situação acadêmica é **foto do dia do sync** (o SIAA não dá data de saída). Corte anterior ao primeiro sync = desconhecido, nunca "ativo". Não datar o evento na matrícula.
- **Repasse** só pode ser alocado na comissão do tipo `repasse_aloca_em` vigente (antes dava para alocar na apurada e na reportada do mesmo pagamento).
- **Importação:** comissão negativa vira erro da linha na prévia. Reprocessar desativa as versões antigas num UPDATE só. Índice `idx_fin_pag_cobranca`.
- **Segurança:** marcar cobertura de `custos_*` exige `financeiro_regras`; CSV prefixa `'` em texto que começa com `= + - @`; parâmetros inválidos dão 400.
- **Histórico de matrículas** (`financeiro/historico.py`, `POST /api/financeiro/matriculas/historico`, card na aba Importação): prévia sem gravar; gravar exige motivo; só acrescenta RGM novo (fonte `historico`), nunca altera o que está na base; situação do arquivo não gera evento acadêmico; religa os pagamentos sem matrícula. Aceita qualquer período.
- **Não muda:** chave de idempotência dos pagamentos (inclui o valor da comissão), estimativa por mês de pagamento e lote preso em `publicando` ficam como pendências no relatório.

### 2026-12-09 — Financeiro: tutorial "Como usar" em cada página e aba; aba Métricas igual aos dashboards
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** tutorial bem explicado em cada página para quem for operar.
- **Regra:** bloco recolhível `ComoUsar` (`frontend/src/paginas/financeiro/comum.tsx`) logo abaixo das abas das três páginas; muda com a aba aberta (para que serve, passo a passo, atenção, rotina da página). Os textos ficam só em `frontend/src/paginas/financeiro/tutoriais.tsx`: para corrigir uma explicação, edite ali. Teste garante que toda aba tem tutorial; aba nova precisa de texto novo.
- **Aba Métricas:** `repo.metricas_coorte` passou a usar a mesma entrada dos dashboards (caixa conferido > comissão reportada como estimativa > lacuna) e mostra os nomes dos indicadores em português (`NOMES_METRICA`, agora no `comum.tsx`).

### 2026-12-09 — Financeiro: gasto de mídia lançado à mão, por mês
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o painel não guarda gasto de mídia (conferido na produção, só leitura: nenhuma tabela com gasto no banco principal; `meta_campaigns` do webhook nunca foi criada; o banco `google_ads` só tem leads/matrículas). O usuário escolheu lançar à mão, por mês.
- **Regra:** bloco "Gasto de mídia do mês" em Configurações → `POST /api/financeiro/custos/midia-mes` (`repo.lancar_midia_mes`, permissão `financeiro_regras`): um valor por plataforma (Google, Meta, outras), total do mês. Cria custos `midia_google|midia_meta|midia_outros`, natureza `aquisicao_direto`, fonte `midia_mensal`, sem rateio, e marca a cobertura `custos_midia` do mês como completa com quem lançou. Relançar o mesmo mês substitui (o anterior fica inativo). Plataforma em branco não é lançada (desconhecido ≠ zero).
- **O que não muda:** o CAC de mídia continua dependendo da atribuição de cada matrícula ("Gerar atribuição", último toque no Bwipo). Importar o relatório das plataformas ou ligar nas APIs fica para depois, se for pedido.

### 2026-12-09 — Financeiro: comissão reportada vale como entrada estimada; instituição 140 fora da base
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** não registrar repasse em caixa todo mês; usar a comissão do relatório da instituição como o que a Eduit recebe. E: "Instituição 140 a gente não recebe nada".
- **Regra (entrada):** `painel.entradas` monta a entrada por mês: caixa conferido quando o mês tem cobertura `repasses_eduit`; senão a comissão reportada, quando o mês tem cobertura `relatorio_repasse`; sem nenhuma das duas, lacuna (desconhecido, nunca zero). LTV, payback, margem e resultado com entrada estimada saem com `natureza = "estimativa"`, `base = "comissao_reportada"` e cobertura no máximo `parcial`; o total separa `repasse_caixa` (só caixa) de `entradas_estimadas`. O registro de repasse continua na tela, recolhido e marcado como opcional.
- **Regra (cobertura):** a publicação marca como coberto só o mês com pelo menos 5% dos pagamentos do arquivo (`repositorio.meses_cobertos`, `MIN_FRACAO_MES_COBERTO`). Pagamento atrasado de meses antigos não faz o mês parecer coberto (puxaria o LTV estimado para baixo).
- **Regra (140):** parâmetro `instituicoes_fora_da_base = ["140"]` (Cruzeiro do Sul – Cursos Livres EAD). Na importação o pagamento fica registrado, sem comissão reportada/apurada e sem pendência. O `reprocessar_comissoes` retira (vigente = FALSE, nada apagado) a comissão dos lotes publicados antes da regra e fecha as pendências deles.
- **O que não muda:** a prévia e a conferência do zip seguem somando a comissão de todas as instituições (é o que bate com o "Total Comissão" do arquivo). Com só 2 relatórios (out e nov/2026), turmas de matrícula anteriores a outubro ficam com LTV indisponível (lacuna em M0).

### 2026-12-09 — Financeiro: importação aceita o .zip do portal (aba "Comissão Detalhado")
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o relatório vem do portal como `.zip` com um `.xlsx` por polo; vale a segunda aba, "Comissão Detalhado".
- **Regra:** `importador.ler_arquivo_conferido` abre o zip em memória (sem extrair em disco; até 500 planilhas e 300 MB descompactados; ignora `__MACOSX` e o que não for .xlsx/.xlsm/.csv), lê em cada planilha a aba "Comissão Detalhado" (senão a 1ª), acha o cabeçalho nas 30 primeiras linhas (vem depois do logo, do título e do "Total Comissão"), casa as colunas pelo nome e junta tudo com a coluna "Arquivo de origem" (vai para o `bruto` da linha, não entra na chave do evento). Planilha sem as colunas obrigatórias derruba a prévia com o nome do arquivo.
- **Conferência:** a soma de Valor Comissão de cada planilha é comparada ao "Total Comissão" do topo (tolerância de 1 centavo); diferença vira `totais.aviso` e cada arquivo fica em `totais.arquivos` com `confere`.
- **O que não muda:** colunas, normalização e `chave_evento` são os do formato de 08/12 (RGM decimal vira inteiro; data às 21h = dia seguinte). O mesmo pagamento em duas planilhas ou em dois lotes conta uma vez.
- **Conferido com o arquivo real (09/12):** 32 planilhas, 28.977 linhas válidas, pagamentos de 02/03 a 01/12/2026, os 32 totais batem. Comparado ao "repase geral.xlsx": nenhum pagamento em comum (mesmos alunos, outras parcelas).

### 2026-12-09 — Módulo financeiro: as três telas ficam só no front novo (React, `/app/`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** as telas das etapas 1 a 6 tinham sido feitas no layout antigo (Jinja + JS em `static/`), numa branch anterior ao front novo. Refazer no layout novo, reaproveitando o backend.
- **Regra:** `financeiro`, `financeiro_dashboards` e `financeiro_simulador` estão em `navegacao.TELAS_FRONT_NOVO` e em `TELAS_NOVAS` (`frontend/src/telas.tsx`, carregadas sob demanda porque usam chart.js). O painel antigo só redireciona para `/app/<tela>`; não existem `_financeiro*.html` nem `financeiro*.js` em `static/`. O grupo do menu é `financeiro` (ícone `account_balance`). As 5 subpermissões (`financeiro_consultar|importar|conciliar|regras|reprocessar`) não são telas: aparecem só na edição de permissões, no grupo Financeiro.
- **Front:** `frontend/src/paginas/Financeiro.tsx`, `FinanceiroDashboards.tsx`, `FinanceiroSimulador.tsx` e as peças comuns em `paginas/financeiro/comum.tsx` (selo de natureza realizado/estimativa/projeção/indisponível/manual, tabela, gráfico com no máximo 3 séries, detalhe da métrica). Nenhuma fórmula nas telas: a única divisão é centavos → reais na formatação, no `comum.tsx` (`tests/test_financeiro_rotas.py::test_front_sem_formula`).
- **O que não muda:** rotas, permissões no servidor, motor, simulador e contrato das métricas são os mesmos das entradas abaixo. Nulo continua indisponível/desconhecido, nunca zero.

### 2026-12-09 — Módulo financeiro, etapa 6: Planejamento e Simulação
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** validar as etapas 1 a 5 e criar a seção de planejamento: simulador de investimento/CAC/matrículas, projeção mensal, payback e caixa, CAC máximo pelas metas, permanência, cenários, distribuição do investimento, metas, e salvar/comparar/exportar. Premissas do histórico ou manuais. Sem deploy.
- **Onde está:** `financeiro/simulador.py` (puro, sem banco), `financeiro/planejamento.py` (sugestões do histórico, cenários, metas, CSV), rotas `/api/financeiro/simulador/*` e `/api/financeiro/metas*`, página `financeiro_simulador`. Relatório e prints em `docs/financeiro_etapa6_simulador.md`.
- **Regra:** o simulador não cria fórmula de indicador. LTV, CAC, LTV/CAC, payback, margem e resultado vêm de `metricas.py`, aplicados a uma coorte de referência de 100 matrículas. Tudo o que ele devolve é `natureza = projecao`, e o realizado nunca se mistura com a projeção. Premissa ausente fica em branco e torna o indicador indisponível, com o motivo; nunca vira zero.
- **Sugestão do histórico:** cada campo leva um selo (realizado, estimativa ou indisponível). Custos recorrentes fixos não têm fonte e entram sempre manualmente. O simulador funciona só com premissas manuais e não precisa de 6 meses de histórico.
- **Tabelas novas:** `fin_cenarios` (premissas, resumo, revisão, arquivado, auditoria) e `fin_metas`.
- **Permissão:** `financeiro_simulador` grava cenários e metas. `financeiro_consultar` lê. O acompanhamento de metas aceita também `financeiro_dashboards`. A promoção de `financeiro_*` para a página `financeiro` exclui `financeiro_simulador`, como já excluía `financeiro_dashboards`.
- **A validar com o Raphael:**
  - padrões dos cenários: conservador = CAC +20%, permanência −5 p.p., volume −10%; otimista = CAC −10%, permanência +3 p.p., volume +10%;
  - custo recorrente contado por pagante;
  - CAC máximo pela margem = LTVc × (1 − margem mínima);
  - mensalidade sugerida = recebido ÷ meses pagos (estimativa);
  - na distribuição, uma linha sem CAC deixa matrículas e resultado indisponíveis.
- **Não muda:** etapas 1 a 5, Repasse, permissões existentes.

### 2026-12-08 — Módulo financeiro, etapa 5: Dashboards Gerenciais
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** revisar as etapas 1 a 4 e criar 8 visões gerenciais (executiva, CAC, permanência, LTV/margem, payback, canal/campanha/anúncio, rentabilidade, qualidade), com filtros, exportação e permissão. Sem projeções e sem deploy.
- **Onde está:** `financeiro/painel.py` (agregação, rateio, cache de 5 min), rotas `GET /api/financeiro/dash/<visao>[/exportar]`, página `financeiro_dashboards` (`frontend/src/paginas/FinanceiroDashboards.tsx`). Relatório e prints em `docs/financeiro_etapa5_dashboards.md`.
- **Regra:** fórmula só em `metricas.py`. O painel agrega e o front só exibe (há um teste no JS). Nulo nunca vira zero. Selos: realizado, parcial, indisponível, não atingiu.
- **Permissão:** `financeiro_dashboards` (só leitura); quem tem `financeiro_consultar` também vê.
- **Rateio:** mídia por canal; aquisição proporcional às matrículas do mês que casam com o escopo; custo com `rateio_metodo = nenhum` entra só no total sem filtro (nos segmentos fica indisponível); recorrente sempre rateado.
- **Recorte:** a data de corte é uma foto, então matrícula confirmada depois do corte fica fora.
- **Corrigido junto:** a conciliação mostrava "fora da base" como desconhecido num mês com linhas (agora é 0); o payback indeterminado informa o custo no detalhe.
- **A validar com o Raphael:** custo sem cobertura conferida = indisponível; LTV exige cobertura de caixa em todos os meses até o corte.
- **Não muda:** etapas 1–4, Repasse, permissões existentes.

### 2026-12-08 — Módulo financeiro (etapas 1 a 4): fundação de CAC, LTV e payback
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** implementar as etapas 1–4 da `Especificacao_Modulo_Financeiro_Eduit_v1.md` (dados, configurações, importação/conciliação, motor de cálculo), sem deploy e sem depender de histórico.
- **Onde está:** `financeiro/` (lógica pura + `repositorio.py`), `routes/financeiro.py`, `sql/financeiro_up.sql` / `financeiro_down.sql`, página `financeiro` (`frontend/src/paginas/Financeiro.tsx`). Relatório em `docs/financeiro_etapas_1a4.md`.
- **Tabelas:** só novas, prefixo `fin_` (19). Nenhuma tabela existente muda. Dinheiro em centavos (BIGINT); nulo = desconhecido, nunca zero.
- **Instalação:** `db._ensure_financeiro_tables` só roda com `FINANCEIRO_ENABLED=1`; o merge sozinho não cria nada no banco. Admin pode instalar por `POST /api/financeiro/instalar`.
- **Reuso:** matrículas vêm de `bwipo_painel_base` (modalidade do último upload de `comercial_recebimentos`); atribuição do `bwipo_contact_ads` com `services.bwipo_campanhas.origem()` (último toque do contato, confiança parcial). O Repasse dos consultores (`routes/repasse.py`) não muda.
- **Permissões:** `financeiro_consultar|importar|conciliar|regras|reprocessar`, independentes, com `@exige_pagina` em cada rota; qualquer sub mostra a página `financeiro` (promoção em `_nav_load_user_data`).
- **Regras:** nascem rascunho; publicar exige vigência e rubricas; ordem exceção > prioridade > especificidade; empate ou ausência = pendência, nunca 0%. Escopo aceita lista de valores; rubrica `*` = todas.
- **Confirmado pelo Raphael (08/12/2026):**
  - **O que a Eduit recebe é o "Valor Comissão" do relatório.** O repasse quita a comissão reportada (`repasse_aloca_em = reportada`). Os 30%/25% calculados servem de conferência.
  - **30% no EAD, 25% nos demais**, pela categoria da descrição da comissão: `ead-30` = Padrão / POLO DE OFERTA (+ PROUNI); `outros-25` = Coworking Graduacao / CEB (+ PROUNI). "Desde sempre foi essa regra": as duas regras já nascem **publicadas** na migração, com `vigencia_desde_sempre = TRUE` (vigência sem data de início; não se inventa data). Regra nova precisa de início **ou** "desde sempre", nunca os dois.
  - **Todas as rubricas geram valor** (`*`), menos a **matrícula de 2027/1**, que fica como pendência `valor_a_definir` até se saber o valor (parâmetro `aguardando_definicao`, ciclo lido do nº do título `271xx/xx`).
  - **"Sem Repasse" fica fora da base:** são acordos a que a Eduit não tem direito ou isenções da própria Cruzeiro. Sem comissão e sem pendência (parâmetro `categorias_fora_da_base`).
  - **Data do pagamento:** o arredondamento do serial `.875` é irrelevante para o negócio. Mantido.
  - **Saída e meses pagos:** RGM que some do relatório SIAA conta como TRANSFERIDO (saída), igual ao painel; cancelado também. Quem saiu conta só os meses que pagou (mês com Valor Comissão > 0). Quem saiu sem nunca pagar é **evasão sem pagamento**: zero meses, não gerou valor. Métricas `meses_pagos_medio` (com distribuição), `evasao_sem_pagamento` e `nunca_pagaram`; mês sem relatório deixa o valor como observado (cobertura parcial). Trancado também conta como saída.
- **Relatório real com essas regras:** comissão apurada R$ 1.539.114,56 × reportada R$ 1.539.079,38 (diferença de R$ 35,18 em 18 linhas → `valor_divergente`: Técnico 10%, uma linha 100%, Coworking/CEB PROUNI reportados a 30%). Fora da base: 1.204 pagamentos (R$ 222.687,52).
- **Importação:** relatório de repasse da instituição (formato do "repase geral.xlsx"). Chave de idempotência = hash dos campos da baixa (a fonte não tem id de evento); prévia e publicação em thread. Data Pgto serial `.875` é arredondada para o dia seguinte (meia-noite UTC exibida em BRT).
- **Não muda:** Repasse, Premiação/recebimentos, Bwipo, permissões existentes.
- **Testes:** `test_financeiro_motor.py` (33), `test_financeiro_rotas.py`, `test_financeiro_pg.py` (Postgres descartável via `FINANCEIRO_TEST_DSN`, banco `*_teste`; `FINANCEIRO_ARQUIVO_REAL` importa o relatório real duas vezes).
### 2026-12-09 — Inadimplência: aba Histórico (recuperação das mensalidades antigas)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** acompanhar quem pagou fatura de competência antiga. Uma vez por mês, subir as planilhas "Alunos com mensalidade em aberto" atualizadas de todas as competências e ver, rodada a rodada, alunos devendo, valor em aberto, % recuperado e quem pagou × saiu do curso (cruzando com o Matriculados).
- **Regra:** card novo "Inadimplentes – Histórico" no Upload Acadêmico (`POST /api/inadimplencia/historico/upload`) e seletor **Atual | Histórico** na tela Inadimplência. Rodada = dia do upload (BRT); mesma competência no mesmo dia substitui; competência pela coluna Vencimento (≥ 90%), um arquivo por vez. Cada aluno (RGM) é comparado com a rodada anterior da mesma competência e com o último Matriculados no momento do upload: `devendo`, `pagou` (saiu e está EM CURSO), `saiu` (outra situação), `sem_matricula` (RGM fora do Matriculados), `entrou`. Quem saiu continua listado nas rodadas seguintes (`mudou=False`) para o % ser acumulado. % recuperado só sobre a base (1ª rodada); o % do valor usa o valor da 1ª rodada, porque o Valor da planilha cresce com juros (~33% de agosto para dezembro, medido em 09/12). Tudo é calculado e gravado no upload; a tela só lê `inad_hist_resumo`/`inad_hist_aluno`. Sem CPF, telefone nem e-mail no histórico. Só a última rodada pode ser apagada (admin).
- **Banco:** `inad_hist_rodada`, `inad_hist_arquivo`, `inad_hist_aluno`, `inad_hist_resumo` (`services/inad_historico_db.criar_tabelas`, chamado no boot por `db._ensure_inad_hist_tables`). Criadas em produção em 09/12; a primeira rodada real (09/12/2026, agosto a dezembro) foi enviada no mesmo dia.
- **Base vinda da aba Atual (pedido do usuário no mesmo dia, depois da aprovação):** quando uma competência entra no Histórico pela primeira vez, o **último relatório da aba Atual dentro do próprio mês da competência** (como o mês fechou; se não houver, o último antes da rodada), com data anterior à rodada, (`xl_snapshots` tipo `inadimplentes`, `nivel` = competência; `services/inad_historico_db.base_da_atual`) vira uma rodada própria, na data desse relatório, com o arquivo "Aba Atual (relatório #id)". Essa rodada é a base do % recuperado. Sem relatório anterior na Atual, a primeira rodada do Histórico continua sendo a base. A Atual só é lida, nunca alterada. Primeira versão usava o último relatório antes da rodada (outubro e novembro ficavam com base de 08/12, um dia antes); trocado no mesmo dia a pedido do usuário. Em 09/12, com a regra final: agosto base 31/08 (3.834 alunos), setembro 30/09 (4.223), outubro 31/10 (4.544), novembro 30/11 (5.255); dezembro sem base. Resultado: 5.185 pagaram, 681 saíram do curso, 40 sem matrícula, R$ 1.481.267,74 recuperados (agosto 44,9% dos alunos, setembro 35,9%, outubro 25,7%, novembro 14,8%). As rodadas foram refeitas (cópia das anteriores fora do Git).
- **O que não muda:** a aba Atual (tela, rotas `/api/inadimplencia/*`, `xl_snapshots`/`xl_rows`, card Inadimplentes). As planilhas do Histórico não entram na Atual, nem o contrário.
- **Teste local:** `scripts/painel_local.ps1` (`AGENDADOR=nenhum`, `DEV_SKIP_AUTH=1`, `.env` do checkout principal). Testes de banco com `INAD_HIST_TEST_BANCO=1` rodam num schema temporário apagado no fim. `INAD_HIST_PERMITIR_DATA=1` (data de rodada manual) é só para teste e nunca com o banco de produção.
- **Testes:** `tests/test_inad_historico_nucleo.py`, `tests/test_inad_historico_db.py`, `tests/test_inad_historico_rotas.py`, `frontend/src/paginas/Inadimplencia.test.tsx` (seletor e Histórico), `frontend/src/paginas/Update.test.tsx` (card).

### 2026-12-09 — MCP: unidade no nome dos campos (R$ × quantidade) em premiação, metas e repasse; leads novos e tipo de matrícula
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** depois do erro dos "perdidos em R$", garantir que o ChatGPT não confunda dinheiro com quantidade em nenhum dado do MCP; e garantir que o MCP alcance, **sem filtro novo no painel**, os leads novos da home e as matrículas por tipo.
- **Regra (só no MCP, `routes/mcp_externo.py`, por cima das funções do Assistente IA):** `performance_consultor` renomeia premiação, faixas, PIX diário e o bloco "hoje" com sufixo de unidade (`_em_reais`, `_matriculas`, `_qtd`, `_dias`, `_percentual`) e traz `legenda` (ex.: `premiacao_total_acumulada_em_reais`; `valor_recebido_dos_alunos_em_reais` é base do bônus, não prêmio). `repasse_consultor`: `repasse_total_em_reais`, `repasse_em_reais`, `taxa_de_repasse_percentual`. `metas_consultar` ganha legenda: metas são quantidades, não R$.
- **Acesso sem filtro novo:** `leads_novos` (nova ferramenta, só acesso total) lê as rotas que a home já usa (`/api/kommo/new-leads-today`, `/api/kommo/yesterday-summary`): leads criados hoje/ontem/anteontem no Pipeline Principal e ganhos de ontem no Bwipo (não são matrículas). `vendas_matriculas` aceita `tipo` (mesma coluna "tipo" que a tela do consultor já busca) e o total exato sai em `paginacao.total`.
- **O que não muda:** números, rotas do painel, telas e o Assistente IA (o filtro `tipo` é opcional e só se aplica quando passado).
- **Testes:** `tests/test_mcp_externo.py` (`test_premiacao_com_unidade_no_nome`, `test_leads_novos_reaproveita_a_home`, `test_metas_avisam_que_sao_quantidades`, `test_lista_de_matriculas_filtra_por_tipo_com_total_exato`, repasse).

### 2026-12-09 — MCP: resumo de vendas com nomes claros e legenda
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** no teste real, o ChatGPT leu `aberto` (2.856) como "matrículas em aberto" e `perdido` (104) como "R$ 104". Os números estavam certos: `aberto`/`perdido` são a QUANTIDADE de negócios em aberto/perdidos na carteira ATUAL do Pipeline Principal (não dependem do período).
- **Regra:** só no MCP (`routes/mcp_externo.t_vendas_resumo`, por cima da função do Assistente IA), os mesmos números saem com nomes autoexplicativos (`indicadores`: `negocios_em_aberto_na_carteira`, `negocios_perdidos_na_carteira`, `valor_medio_do_negocio_em_reais`, `media_de_matriculas_por_dia_com_venda`...; ranking: `conversao_percentual`, `matriculas_de_pos`...) e uma `legenda` com o significado de cada um. `sem_data` (sempre 0) sai. A descrição da ferramenta no `mcp_service` avisa que o único valor em reais é o valor médio do negócio.
- **O que não muda:** números, rota `/api/bwipo/painel`, Assistente IA e painel.
- **Testes:** `tests/test_mcp_externo.py::test_resumo_de_vendas_com_nomes_claros_e_legenda`.

### 2026-12-09 — MCP e Assistente IA: polos vêm do painel Bwipo
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** no primeiro teste real pelo ChatGPT, `polos_niveis_ciclos` devolveu níveis e ciclos, mas nenhum polo. A ferramenta (a mesma do Assistente IA, `assistente_ia.t_polos_filtros`) chama `/api/comercial-rgm/filters`, que lê os polos de `comercial_rgm_atual`, a tabela do Dashboard Comercial antigo (Kommo), que deixou de ser alimentada com a troca para o Bwipo.
- **Regra:** a ferramenta continua chamando a rota (níveis e ciclos), mas os polos vêm de `bwipo_painel_base` (tabela pronta do dashboard atual, `SELECT DISTINCT polo`, mesma `normalize_polo_display`). Se essa leitura falhar, fica o que a rota trouxe. Vale para o MCP e para o Assistente IA.
- **O que não muda:** a rota `/api/comercial-rgm/filters` e as telas antigas que a usam.
- **Testes:** `tests/test_mcp_externo.py::test_polos_vem_do_painel_bwipo`.

### 2026-12-08 — eduit.com.br Pós: ofertas com as mesmas durações da planilha e curso abre na menor mensalidade
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** Terapia Cognitivo Comportamental (e outras 240 ofertas) não atualizava o preço: o site tinha só a oferta "12 Meses" e a planilha só 6 e 9 meses. Como a atualização casa nome **e** duração (decisão de 02/12), a oferta ia para "Fora da planilha".
- **Pedido:** o site fica igual à planilha (curso com 6 e 9 meses na planilha mostra as duas opções no card; curso com 12 na planilha continua com 12), com o valor mais indicado na exibição, e a atualização de preços passa a usar a mesma regra.
- **Regra (`services/site_eduit_precos.py`, `planejar_pos` + `aplicar_pos`):** por curso, as durações-alvo são as que a planilha tem (`DURACOES_POS` = 6, 9, 12, 18, 24, preço pela coluna/canal escolhido). Oferta com duração que a planilha não tem (ou ilegível) é **regravada** como uma duração que falta; o que ainda faltar é **criado** (chave "<nome> - N Meses", duração "N Meses", PARCELAS da planilha, modalidade/formação da primeira oferta). O curso mostra a **duração de menor mensalidade; empate fica com a maior** (`duracao_exibida`): `cursos.duracao`/`cursos.preco` seguem essa oferta, e ela fica com o **menor id**, porque o site (`CourseDetailPage`, `offers[0]`) abre na primeira oferta; por isso as linhas podem trocar de conteúdo entre si. **Nada é apagado:** curso com mais ofertas que durações na planilha só tem o preço das que casam atualizado, e as demais voltam em `sem_preco`. Tudo numa transação.
- **Rota:** `POST /api/atualizar_site_eduit_pos_canais` passa também `_eduit_pos_parcelas_de` (PARCELAS por nome + duração, mesmo índice do preço). Resposta ganha `ajustes` (texto de cada oferta regravada/criada e da duração exibida); as duas telas logam "Durações como na planilha: …".
- **Dados acertados em 08/12** (script avulso, mesma regra, coluna PREÇO SIAA, que é a que o site usa): 255 cursos, 243 ofertas regravadas, 196 criadas, 180 reordenadas; backup em `backups/eduit_pos_backup_20261208.json` e `backups/eduit_pos_backup_ordem_20261208.json` (fora do Git). Depois disso a regra nova contra o banco real dá 539 iguais e nenhuma mudança. Ficaram fora 6 cursos que não estão na planilha e a oferta com duração "#N/D".
- **Não muda:** Graduação do eduit.com.br (`planejar`/`aplicar`), sites Wix, CRM e IA. Parcelas de oferta que já tem a duração certa não são mexidas.
- **Testes:** `tests/test_site_eduit_pos.py` (regra, transação, rota de parcelas) e `frontend/src/paginas/PrecosBwipo.test.tsx` ("as durações ajustadas como na planilha aparecem no log").

### 2026-12-08 — Campanhas (Google + Meta): tabela `leads_midia` no banco `google_ads`
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** página nova dentro do menu de campanhas (que passa a se chamar "Campanhas") com as telas Hoje (15 min), Funil (semanal) e Mídia (semanal), lendo só o banco `google_ads`. Spec: `docs/superpowers/specs/2026-12-08-campanhas-midia-design.md`; plano: `docs/superpowers/plans/2026-12-08-campanhas-midia.md`.
- **Regra:**
  - Tabela `leads_midia` no `google_ads` (`services/leads_midia.py`): uma linha por negócio do Pipeline Principal do Bwipo desde 01/10/2026, chave = número do negócio. Job `leads_midia` (worker, a cada 10 min, `LEADS_MIDIA_JOB=0` desliga) relê TODOS os negócios desde 01/10 (exclusão, matrícula do SIAA e origem coletada depois não mudam `bwipo_deals.synced_at`) e só regrava o que mudou; copia `bwipo_deals` + `bwipo_contact_ads` + `bwipo_painel_base` (dcz_sync) e `matriculas_google` (google_ads, `matricula_id` = RGM) para ela. As telas leem só a `leads_midia`; nada chama a API do Bwipo na leitura.
  - Origem e chaves de mídia são gravadas na criação e nunca sobrescritas; o segundo toque vai em colunas `*_2`. Nada é apagado: `cancelado` + `cancelado_motivo` (negócio excluído no Bwipo). Toda contagem exclui `cancelado`. Dia e hora sempre em America/Sao_Paulo.
  - O Bwipo não entrega primeiro contato, entrada em atendimento nem departamento: as colunas existem vazias e fila, mediana de primeiro contato e as taxas que dependem delas respondem "Indisponível" (nunca zero). Modalidade = `nivel` (grad/pos) da `matriculas_google`, só quando o lead tem matrícula.
  - Semana de entrada "ainda maturando" = último dia da semana há menos de 10 dias; aparece separada e fica fora da taxa madura.
  - `origem_lead`: `meta`/`google` pelo anúncio; `siaa` se o campo `origem` do negócio cita SIAA; sem sinal de mídia = `organico`; resto = `outras`; `pendente` enquanto o contato não foi coletado em `bwipo_contact_ads`.
  - Rotas `GET /api/campanhas-midia/{hoje,funil,midia,aceite}` (`routes/campanhas_midia.py`, página `campanhas_midia`, cache de 3 min). Aceite: aba Conferência (admin) com uma consulta por item; itens sem fonte de referência confirmada ficam "Sem veredito".
- **Não muda:** Dashboard Comercial, crédito de venda, a tela e as rotas de `meta-campaigns`. Nenhuma tabela existente do `google_ads` é alterada (só leitura).
- **Em aberto:** colunas de `whatsapp_clique`/`ref-falou`; fonte das "conversas iniciadas no Meta" e dos "formulários do Google Ads" para o aceite; confirmar as escolhas de origem/modalidade/maturação acima. Env: nenhuma variável nova (usa `DB_*` e `GOOGLE_ADS_DB_NAME`); o usuário de `DB_USER` precisa de `CREATE` no schema `public` do `google_ads`.

### 2026-12-08 — MCP externo do painel (`mcp_service/`): ChatGPT, Claude, Gemini, Cursor e n8n com OAuth do próprio painel
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** servidor MCP corporativo para clientes externos consultarem e executarem funções do painel, respeitando permissões definidas pelo ADMIN, sem duplicar os MCPs do Bwipo. Branch `feat/mcp-externo`, sem deploy nem merge sem autorização. Recomeço do zero (o MCP local de 26/11 não foi reaproveitado). Manual: `docs/mcp-externo/README.md`; catálogo e matriz de cobertura: `docs/mcp-externo/CATALOGO.md`; testes: `docs/mcp-externo/TESTES.md`; revisão de segurança: `docs/mcp-externo/SEGURANCA.md`.
- **Arquitetura (decisões):**
  - **Serviço próprio** `mcp_service/` (FastAPI + SDK oficial `mcp` 2.3, servidor de baixo nível, Streamable HTTP sem estado e JSON, as duas eras do protocolo), banco próprio `dcz_mcp`, Redis com prefixo `dczmcp:`, imagem `ghcr.io/<repo>-mcp`, jobs de CI próprios (`mcp-servico-testes`/`mcp-servico-deploy`) que não travam o deploy do painel. Flag do serviço `MCP_SERVICE_ENABLED`; flag do painel `MCP_ENABLED`; desligamento emergencial na tela (Redis + banco, vale na hora).
  - **O próprio serviço é o servidor de autorização OAuth 2.1** (PKCE S256 obrigatório, `resource`, `iss`, CIMD preferido e DCR como alternativa, só clientes públicos, tokens opacos com só o hash no banco, renovação rotativa com detecção de reuso). **O login é a tela `/mcp/autorizar` do painel** (`routes/mcp_externo.py`), com o `_db_auth` de sempre: a senha nunca sai do painel; o painel devolve um atestado assinado de uso único por POST. Recusados: login de emergência, "Entrar como" e troca de senha pendente. Não usamos AS externo porque o usuário é o do painel.
  - **Dados só pelo gateway** `/api/mcp/interno/*` (token HS256 de 60 s, segredo e audiência próprios, diferentes dos do Assistente IA), que **reaproveita as funções de `routes/assistente_ia.FERRAMENTAS`** e roda as rotas do painel com a sessão do usuário. Escritas = as mesmas rotas do painel (abrir chamado, mini-sync, creditar/desfazer venda, Incremental do Bwipo). `membros_das_equipes` saiu do corpo da rota do assistente para uma função (mesmo resultado) e é usada pelos dois.
  - **Base de conhecimento do Assistente IA, sem cópia:** rotas `ai_service/app/routers/interno_mcp.py` (`AI_MCP_KB_SECRET`), busca só textual (`buscar_texto`, sem custo de modelo) e leitura paginada (`ler_publicado`), com a mesma visibilidade no SQL mais as restrições do MCP (`mcp_kb_rules`).
  - **Proteção do painel:** no máximo `MCP_MAX_PAINEL_CALLS` (2) pedidos do MCP ao painel ao mesmo tempo, com semáforo atômico (Lua) no Redis; limites por usuário/cliente/global; cache de 60 s isolado por usuário + escopo + versão das permissões + política de privacidade.
- **Permissões:** independentes do assistente (importação como sugestão: só leitura). Perfis admin/gestão/consultor, níveis bloqueado/próprio/equipe/total, leitura e escrita separadas, teto hierárquico, liberação individual obrigatória, personalização por usuário e por ferramenta, regras por plataforma/cliente (padrão: cliente desconhecido só lê). Equipe = `mcp_manager_teams` + membros da Premiação. Escrita nasce desligada. Riscos: consulta/operacional direto; sensível → o solicitante confirma no painel; destrutiva → com código; privilégio → só ADMIN confirma em Gerenciamento MCP, outro ADMIN se for para o próprio solicitante. Nenhuma ferramenta MCP confirma ações. Mudanças de privilégio/credencial/política na tela exigem digitar `CONFIRMAR`.
- **n8n:** só por credencial de automação (ADMIN do painel + perfil admin + categoria TI + "automação" liberada), com lista de ferramentas, validade, IPs e revogação; OAuth de cliente classificado como n8n é recusado.
- **LGPD:** camada central `mcp_service/app/privacy.py` (resultados, textos, erros, auditoria, logs): segredos sempre fora, documentos e bancários no máximo mascarados, sensíveis bloqueados por padrão, contato completo só em ferramenta que precisa e com política liberada. Mascarar não é conformidade integral (README, seção 4).
- **Não muda:** nenhuma rota, job, sync ou tela existente do painel; o Assistente IA continua igual (só ganhou as rotas internas da base para o MCP, desligadas sem `AI_MCP_KB_SECRET`). Com `MCP_ENABLED` vazio o painel é o mesmo.
- **Bugs achados pelos testes e corrigidos antes do commit:** revogação por reuso da renovação era desfeita junto com a transação; telefone de 11 dígitos virava "CPF" na varredura; semáforo do Redis admitia 3 em vez de 2 (corrida) → Lua atômico; limite de registro dinâmico por IP baixo demais para plataformas com poucos IPs de saída (agora `MCP_DCR_MAX_IP_HORA`).
- **Revisão de segurança independente (`docs/mcp-externo/SEGURANCA.md`):** sem achado crítico; 1 alto, 7 médios, 9 baixos. Corrigidos: plataforma só por endereço de retorno oficial e exato (o resto é `outro`, só leitura; antes `script.google.com` virava "gemini"); `MCP_FORWARDED_IPS` padrão `127.0.0.1` (nunca `*`); confirmação respeita o desligamento emergencial; vaga do painel presa em timeout e períodos de até 400 dias; furos da camada LGPD; **troca/redefinição de senha no painel derruba as conexões** (impressão `credencial_fp` na identidade do gateway, migration `002`); "TI" por palavra inteira; sem redirecionamento aberto no `/oauth/authorize`; **personalização de ferramenta só restringe**; CIMD conecta no IP validado; cliente bloqueado não troca código; repasse sem a taxa para não-admin; código de confirmação mostrado só na tela do painel. Ficou: escopo de vendas pelo nome do agente (herdado).
- **Implantação real (08/12):** banco = schema `mcp` no banco `postgres` do serviço Postgres `banco` do EasyPanel (usuário `mcp_app` só com esse schema; URL com `?search_path=mcp`, sem mudar código); Redis = `redis-assistente` com o prefixo `dczmcp:`. Correção pós-deploy: o filtro de proteção dos logs apagava os argumentos do `uvicorn.access` ("Logging error" a cada pedido); agora só o caminho passa pela proteção. URL do Redis/banco sem o esquema certo aparece em Saúde e no log do boot; aspas coladas no valor são tiradas.
- **Testes:** `mcp_service/tests/` (Postgres real descartável + Redis falso + painel simulado; `test_revisao_seguranca.py` guarda os achados), `tests/test_mcp_externo.py` (painel), `ai_service/tests/test_interno_mcp.py`, `tests/test_ci_workflow.py` e os do front (`frontend/src/paginas/mcp/`). Contrato painel ↔ serviço: `mcp_service/tests/fixtures/contrato_painel.json` (gerar com `ATUALIZAR_CONTRATO=1` no teste do painel).

### 2026-12-07 — Atualizar do funil da home dispara o Incremental do Bwipo
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** "Novos leads hoje" (e o ganho de ontem) saem do espelho `bwipo_deals` desde 02/10, e o espelho só andava com o botão Incremental. Em 07/12 às 16h50 a home mostrava 234 (último Incremental às 12h25) e o Bwipo, 465.
- **Pedido:** o Atualizar do funil também atualiza o espelho.
- **Regra:** `POST /api/kommo/funnel-espelho` chama `bwipo_sync.disparar_incremental()`, que só começa a thread do Incremental (mesmo `_run_sync` e mesmo `_sync_lock` do botão) e responde na hora. Não começa outro se já há sync rodando (`em_andamento`) ou se o último terminou há menos de 60 s (`recente`, `INCREMENTAL_INTERVALO_MIN_S`). `GET` devolve `rodando` e `ultimo`. O funil (`dashboard/Funil.tsx`) pergunta a cada 3 s, até 3 min, mostra "Buscando leads novos no Bwipo…" e, quando termina, força funil, leads de hoje e ontem uma vez. Permissão: `dashboard` ou `kommo_sync`, como o `funnel-live`.
- **O que não muda:** continua sem cron de sync (decisão de 23/09); o botão Incremental/Full segue igual. Os cartões das etapas continuam ao vivo.

### 2026-12-07 — Dashboard Comercial Bwipo: "Mais ferramentas" retrátil (Upload e as ferramentas da tela antiga)
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** depois da troca do painel (04/12), o link "Mais na tela atual" (`/#bwipo_comercial`) voltava para o `/app/`, então Upload, Metas, Editar consultores, Sync Kommo, Histórico, Congelar, Novo ciclo, Nova turma, Ver turmas e Solicitações ficaram sem acesso. O relatório de Matriculados parou de entrar (o último foi o de 03/12).
- **Pedido:** deixar essas ferramentas escondidas e retráteis, para expandir quando precisar.
- **Regra:** o botão "Mais ferramentas" (`bwipo-comercial/MaisFerramentas.tsx`) começa fechado e lembra a escolha (`localStorage` `bwipo_mais_ferramentas`). Aberto, mostra o **Upload** já no front novo (mesma rota `POST /api/comercial-rgm/upload`, .csv/.xlsx/.xlsm; depois busca o painel e o `snapshot-info` de novo) e links para as demais, que abrem **numa aba nova** em `/?antigo=1&ferramenta=<id>#bwipo_comercial`. A tela antiga (`bwcAbrirFerramentaDaUrl` em `static/js/bwipo_comercial.js`) abre a ferramenta uma vez e tira o `ferramenta` da URL. O `?antigo=1` vale só para aquela aba. "Editar consultores" só aparece para admin, como na antiga.
- **O que não muda:** as ferramentas continuam no código antigo; portar cada uma para o front novo é outro passo. Upload Acadêmico → Matriculados continua sendo outro caminho para o mesmo relatório.

### 2026-12-07 — Avaliação Comercial (antes Simulador comercial): só a Avaliação 03 e Resultados sem senha
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a aba passa a se chamar **Avaliação Comercial**; mostra só o simulador de atendimento (Avaliação 03), sem as avaliações 01, 02 e 04 e sem o botão Início; Resultados abre sem pedir usuário e senha para quem está logado no painel.
- **Regra:** a página continua `simulador_comercial` (só muda o nome exibido). O iframe e o "Abrir em nova aba" apontam para `<SIMULADOR_URL>/03_simulacoes_completas.html` (`GET /api/simulador/url` devolve `avaliacao`). Resultados abre `/simulador/resultados` (`routes/simulador.py`): o painel busca a `supervisor.html` do serviço e repassa as chamadas dela (`/api/supervisor/results`, `/release`, `/import`) com a senha do supervisor, que fica só no servidor (**`SIMULADOR_SUPERVISOR_PASSWORD`**, igual à `SUPERVISOR_PASSWORD` do serviço treinmento). Quem vê: permissão sem tela `simulador_comercial_supervisor` ("Avaliação Comercial · Resultados"); admin sempre. Sem a variável, a central responde 503 com aviso, nunca pede login.
- **O que não muda:** o simulador segue no serviço treinmento (repo Treinamento); o painel não guarda resultados. O texto "primeira mensalidade" no lugar de "taxa de matrícula/inscrição" é mudança do repo Treinamento, não do painel.

### 2026-12-04 — Troca do painel: o painel abre no front novo (`/app/`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** passo 3 do plano (seção 4 de `docs/superpowers/plans/2026-12-02-fases-finais-front-novo.md`): o painel inteiro passa a abrir no front novo; as telas antigas ficam no código para voltar se precisar.
- **Como funciona:** `navegacao.TELAS_FRONT_NOVO` (espelho de `TELAS_NOVAS` do `telas.tsx`; teste confere) vai para o template como `nav_telas_front_novo`. Um script no começo do `<head>` do `index.html` (antes de carregar o resto) manda `/` e `/#<tela>` para `/app/<tela>` quando a tela está no front novo; sem hash ou sem permissão, vai para a página inicial da pessoa. `navigate()` e `navigateVoc()` (`static/js/utils.js`) fazem o mesmo nos cliques dentro do painel antigo (`minha_performance` leva `?uid=`). Apelidos de sempre: `comercial_rgm` → `bwipo_comercial`, `inscricao` → `inscricao_automatica`.
- **Fica no painel antigo só a Atualizar Preço** (`atualizar_preco`). Ela foi aposentada no PR 253 (entrada abaixo): as seções da IA da Pós e da Educação Corporativa foram para Preços dos cursos, e o menu novo esconde a tela como as outras aposentadas. O endereço `/#atualizar_preco` continua abrindo a tela antiga para quem precisar.
- **Simulador comercial no front novo** (`/app/simulador_comercial`, `paginas/Simulador.tsx`): o simulador é um app próprio (serviço Treinamento) e a tela, como a antiga, só o mostra num iframe, com os mesmos atalhos (Resultados = `/supervisor.html`, Abrir em nova aba, Início). O endereço vem de `GET /api/simulador/url` (`routes/simulador.py`, `@exige_pagina("simulador_comercial")`), que lê `SIMULADOR_URL` como o partial antigo. Aparece dentro do painel porque o `ALLOW_FRAME_FROM` do serviço já tem os dois domínios do painel (o `/app/` é o mesmo domínio).
- **Emergência:** `/?antigo=1` faz a aba inteira usar as telas antigas (guarda `painel_antigo` no `sessionStorage`); `/?antigo=0` desliga. O erro de carregamento do front novo agora aponta para `/?antigo=1` ("Abrir o painel antigo"), porque `/` voltaria ao `/app/`.
- **Front novo:** `/app/` (Início) vai direto para a página inicial da pessoa quando ela está no front novo; se não, mostra o atalho para ela e "Suas telas". A marca do menu leva a `/app/` ("Início") em vez de `/` ("Painel atual").
- **Escolha de implementação:** o plano dizia "todos os links do menu passam a abrir `/app/<tela>`". Em vez de reescrever os ~60 links do `_sidebar.html`, o redirecionamento fica no `navigate()`: o menu antigo continua intacto e a emergência `?antigo=1` funciona inteira (com links reescritos, ela levaria de volta ao `/app/` a cada clique).
- **Não muda:** rotas, permissões, login, telas antigas (código e endpoints), `telas_aposentadas`.
- **Testes:** `tests/test_front_novo.py` perdeu os 54 `test_<tela>_migrado_mas_menu_antigo_ainda_na_tela_antiga` (guardavam o estado antes da troca) e ganhou 13: lista igual ao `telas.tsx`, só a Atualizar Preço fora, e o script do `<head>` rodado no Node (`skip` sem Node) com hash, sem hash, sem permissão, apelido, inicial no painel antigo, `antigo=1`/`antigo=0` e `?uid=`. Front: `menu.test.tsx` (início vai para a inicial; inicial no painel antigo mostra o atalho; link de emergência); `casca.test.tsx` e `BuscaTelas.test.tsx` usam inicial no painel antigo para `/` não abrir tela. Simulador: `tests/test_simulador_url.py` e `Simulador.test.tsx`.

### 2026-12-04 — IA da Pós e Educação Corporativa em Preços dos cursos; Atualizar Preço aposentada
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** "migrar tudo", isto é, tirar a última tela que ainda dependia do painel antigo. Pela decisão de 02/12, a Atualizar Preço **não vira tela nova**: só as seções que não existiam em Preços dos cursos vieram para `/app/precos_bwipo`. Kommo e os sites sem canal (`atualizar_wix`, `wix2`, `wix3`, `wix3_pos`) **não vieram**.
- **O que veio** (`frontend/src/paginas/precos-bwipo/IaPos.tsx`): cartão **IA da Pós** (abas IA `documents_precos` e Salesbot `cursos_salesbot_pos_nome`) e cartão **Educação Corporativa** (`documents_corporativa`, mapeamento campo ↔ canal). Mesmas rotas de `routes/atualizar_preco_app.py` (`listar_canais_pos`, `preview_pos_canal`, `atualizar_pos_canal`, `preview_salesbot_pos_canal`, `atualizar_salesbot_pos_canal`, `listar_campos_corporativa`, `listar_canais_corporativa`, `preview_corporativa_canais`, `atualizar_corporativa_canais`), mesmos campos do formulário, mesmas confirmações e mensagens. Servidor não mudou; as rotas já aceitavam `atualizar_preco` **ou** `precos_bwipo` (`_so_precos` no `app.py`).
- **Regras do fluxo (não afrouxar):** Atualizar só depois de um Verificar bem-sucedido; trocar canal, mapeamento ou planilha trava o Atualizar de novo; depois de gravar, trava até verificar outra vez; tudo desligado enquanto há pedido em andamento. A planilha é copiada em memória ao ser escolhida (o `materializeFile` da antiga), para Verificar e Atualizar mandarem os mesmos bytes. A antiga tinha furos aqui (o botão Atualizar voltava a ligar depois de gravar).
- **Diferenças de propósito:** erro ao ler canais/campos aparece na tela (a antiga só escrevia no console); `ultimo_erro` entra na mensagem; sem arrastar-e-soltar (o seletor de arquivo do front novo é só clique).
- **Atualizar Preço aposentada** (o de 02/12: sai dos menus, endereço e permissão ficam, volta pela página Telas aposentadas): `PADRAO_APOSENTADAS`/`TITULOS`, semente do `schema.sql` e guard `nav_aposentada` na sidebar antiga. Ninguém perde acesso: o boot já dá `precos_bwipo` a quem tem `atualizar_preco` (`db._ensure_precos_bwipo_page`).
- **Testes:** `IaPos.test.tsx` (fluxo, campos enviados, confirmações, travas, erros, mapeamento) e `tests/test_telas_aposentadas.py`. **Gravação real testada com o usuário em 04/12:** 1 curso de cada (IA da Pós, Salesbot Pós, Corporativa) gravado pela tela e restaurado idêntico em seguida. Achados do servidor, já existentes na tela antiga e não mudados: preço arredondado para reais inteiros (`_fmt_valor_int`, perde centavos); a IA da Pós reescreve o `content` com a modalidade (" EAD") sem recalcular o embedding; o casamento de nomes do Salesbot Pós é solto.

### 2026-12-04 — IA Comercial aposentada e leitura pública da `mensagens_ia` fechada
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** aposentar a IA Comercial e fechar o RLS (escolhido no lugar de levar a leitura para o servidor). A `mensagens_ia` (Supabase `fcwuhwedretyomtrbgzb`) não recebe mensagens desde 30/07/2026, e a tela lia do navegador com a chave anônima: qualquer um com a chave lia as conversas do agente.
- **Aposentar = o de 02/12** (sai dos menus; código, rota `/app/ia_comercial` e permissão ficam; volta pela página Telas aposentadas): `ia_comercial` entrou em `PADRAO_APOSENTADAS`/`TITULOS` (`telas_aposentadas.py`) e na semente do `schema.sql`. O boot semeia com `ON CONFLICT DO NOTHING`.
- **Sidebar antiga:** os links de `ia_comercial` e de `kommo_dispatcher` não checavam `nav_aposentada` (o de `kommo_dispatcher` ficou assim desde 03/12); agora checam. A semente do `schema.sql` também ganhou `kommo_dispatcher`, que faltava.
- **RLS (feito em 04/12):** estava **desligado**, sem política; ligado com `ENABLE ROW LEVEL SECURITY` e nenhuma política (a chave pública devolve `[]`). No mesmo dia, o resto do projeto: 26 tabelas com RLS ligado e 36 views com `security_invoker` (listas em `_rls_fechado_20261204` e `_views_fechadas_20261204`); só os cursos da Captação seguem legíveis pela chave pública (política só de SELECT). Ficaram abertas 3 tabelas de um processo fora do painel (`kommo_event_sync_runs`, `kommo_consultor_eventos`, `ia_aceites_eventos`). Detalhes e desfazer no roteiro. Roteiro em `docs/rls-ia-comercial.md` (diagnóstico, fechar só o SELECT público da `mensagens_ia`, conferir, desfazer), rodado pelo usuário no SQL Editor. Captação e Cadastro de Leads usam outras tabelas do mesmo projeto e **não mudam**.
- **Tela:** o erro de leitura agora diz que a leitura pública foi fechada em 04/12 e que, para voltar a usar, o caminho é ler pelo servidor (como `routes/vocacional.py`), **não** reabrir o RLS.
- **Testes:** `tests/test_telas_aposentadas.py` (padrão e sidebar antiga: os dois links somem quando aposentados) e `IaComercial.test.tsx` (texto do erro).

### 2026-12-04 — Varredura das telas novas: resposta em branco do n8n, total Kommo e nome do ciclo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** varrer as 63 telas do front novo (painel da master local, sem jobs) e corrigir o que aparecesse. Nenhuma quebrou; os problemas eram de dados e integrações, e acontecem também na tela antiga.
- **n8n sem resultado = corpo em branco** (200, sem `[]`). As telas tratavam como erro. `frontend/src/n8n.ts` (`jsonDoN8n(r, vazio)`): em branco devolve o valor vazio; texto que não é JSON continua erro. Usado em Feedback, Dashboard Atendimentos e Leads · Promotores; Distribuição Consultor trata o branco como `[]`. **Telas antigas não mudaram** (vão sair com o painel antigo).
- **`GET /api/distribuicao`:** n8n em branco agora responde 502 com a causa ("resposta vazia, verifique se o fluxo está ativo"). **Não devolver `{}`**: a tela mostraria a configuração vazia e um "Salvar" apagaria a de verdade. Em 04/12 os webhooks da Distribuição (`/webhook/api/distribuicao`) e do Feedback responderam em branco mesmo em períodos longos: conferir no n8n se os fluxos estão ativos.
- **`/api/dist-consultor/total-kommo`:** dava 500 (`text = integer`): `distribuicao_por_consultor.id_lead` virou texto (ids do Bwipo). Agora compara como texto. O Kommo não recebe leads desde 01/10/2026, então o "total Kommo" de períodos novos é 0.
- **Dado corrigido no banco (`ciclos_comercial`, id 7):** a descrição estava gravada com acentuação corrompida ("1Âº Semestre 2027"); virou "1º Semestre 2027". `UPDATE` de uma linha, com o valor antigo no `WHERE`.
- **Achados sem correção aqui:** "Atualizar Preço" e "Simulador comercial" ainda abrem o painel antigo (migrar ou aposentar antes de tirá-lo); Feedback, Atendimentos, Promotores, Distribuição Consultor e Distribuição chamam o n8n direto do navegador (para separar back e front, passar pelo servidor).

### 2026-12-03 — Vocacional lê o Supabase do quiz pelo servidor (fim da chave no navegador)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** etapa 1 da separação de back e front: levar as leituras do Vocacional para o servidor, para depois fechar no RLS a leitura pública dos leads do quiz (nome, telefone, e-mail).
- **Rota:** `GET /api/vocacional/pagina?tabela=sessoes|eventos|leads|campanhas&desde=<ISO com fuso>&offset=<N>` (`routes/vocacional.py`), com `@exige_pagina("vocacional")`. Devolve **uma página de 1000 linhas**; a tela pede a próxima enquanto vier cheia. O servidor monta o endereço: a tela não escolhe tabela, colunas nem filtro livre (tabela fora da lista, offset inválido ou data sem fuso = 400, sem chamar o Supabase). Erro do Supabase = 502 `Erro ao buscar <tabela>: <status>`, sem a chave.
- **Chaves:** quiz = `SUPABASE_VOCACIONAL_URL` / `SUPABASE_VOCACIONAL_KEY` (chave **secreta**, só no `.env` e no EasyPanel). Campanhas = `campanhas_meta` no projeto de campanhas, com a chave que o servidor já usava (`routes.dashboard.SUPABASE_GOOGLE_*`), **só as colunas `telefone,data_criacao,novo_ganho_perdido`** (as únicas que as duas telas usam).
- **Por que página a página e não tudo num pedido:** 15 dias = ~20 mil eventos, "Tudo" = ~780 mil. Um pedido por página leva ~0,5 s (campanhas ~0,7 s) e não prende as 4 threads do gunicorn. As telas leem o quiz numa fila (sessões → eventos → leads) e as campanhas noutra, em paralelo: no máximo 2 pedidos por vez por usuário. Sem cache no servidor: cada abertura relê, como antes.
- **Limite de 2 vagas (pedido do usuário em 03/12):** somando todos os usuários, a rota atende no máximo 2 pedidos ao mesmo tempo (`threading.BoundedSemaphore(2)`, sem bloquear). Ocupado = **429** na hora, com `Retry-After: 1`; as duas telas esperam 1 s e pedem a mesma página de novo (até 120 vezes). Assim sobram sempre 2 das 4 threads para o login e o resto do painel. Teste de carga local (servidor de 4 threads, 3 pessoas abrindo juntas): sem o limite, o `/login` chegou a 1,4 s. O uso é baixo (7 acessos de 2 pessoas em 30 dias), mas o limite fica. Semáforo por processo: com mais de 1 worker, o limite vale por worker.
- **As duas telas mudaram:** a nova (`frontend/src/paginas/Vocacional.tsx`) e a antiga (`templates/partials/_vocacional.html`, que ainda é a do menu). Nenhuma das duas tem mais URL nem chave do Supabase. As contas não mudaram.
- **RLS fechado em 04/12/2026** (depois do deploy do PR 246, rodado pelo usuário no SQL Editor do Supabase do quiz): removidas as políticas `anon_select_sessions`, `anon_select_events`, `anon_select_leads` **e `anon_update_leads`** (com a leitura aberta, qualquer um com a chave pública alterava os leads). Ficaram só `anon_insert_sessions`, `anon_insert_events` e `anon_insert_leads`. Antes de fechar: nenhum dos últimos 1.000 leads/sessões tinha sido alterado depois de criado, e `quiz_profile`/`recommended_course` estão vazios desde 23/10 (o quiz só grava). Conferido depois: a chave pública lê `[]` nas três tabelas e, em 18 min, chegaram 5 sessões, 72 eventos e 4 leads novos. Para desfazer: o usuário guardou os `CREATE POLICY` gerados pelo passo 1 de `docs/rls-vocacional-quiz.md`. **Não recriar leitura para `anon`**: quem precisar ler usa o servidor (`/api/vocacional/pagina`).
- **Fora deste passo:** IA Comercial, Captação e Cadastro de Leads ainda leem o Supabase direto do navegador (mesmo modelo de correção, depois).

### 2026-12-03 — Assistente IA: análise de planilhas grandes
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** analisar planilhas XLSX/CSV com dezenas de milhares de linhas (e cruzá-las com dados do painel) sem mandar o arquivo ao modelo, e devolver o resultado em tela e em XLSX.
- **Regra:**
  - Planilha com mais de 300 linhas de dados (`AI_PLANILHAS_MIN_LINHAS`), até 15 MB e 200.000 linhas, vira Parquet no `assistente-ia-worker` e é consultada com SQL (DuckDB). Sandbox do lado do worker: uma conexão nova por consulta, tabelas carregadas antes de `SET enable_external_access=false` e `SET lock_configuration=true`, uma única instrução SELECT/WITH, 512 MB, 2 threads, 20 s e no máximo 2 consultas simultâneas.
  - Numeração estável: `p1..pn` na ordem de envio (`p<n>_<aba>` com várias abas); `planilha` é a mais recente pronta.
  - O gateway do painel **continua sem mandar CPF, telefone ou e-mail em claro**: as referências `ref_*` trazem `cpf_hash`, `telefone_hash` e `email_hash` (HMAC-SHA256 com `ASSISTENTE_IA_REF_HASH_KEY`, a mesma no painel, no `assistente-ia` e no `assistente-ia-worker`). Cada referência segue o nível de permissão do usuário; sem acesso aparece como "sem acesso" e o modelo não conclui "não está no painel".
  - Ao modelo vão resultados mascarados (até 200 linhas e 30.000 caracteres, com o total); a exportação XLSX (`exportar=true`, até 100.000 linhas) só deixa sem máscara as colunas que vieram da planilha.
  - Permissão nova `planilhas` ("Analisar planilhas grandes": admin total, coordenador equipe, consultor bloqueado), que só liga as ferramentas.
  - Tela: o chip da planilha mostra "Preparando a planilha…" e depois "Pronta para análise (N linhas)" (consulta a cada 2 s por até 2 min; não trava o envio); a resposta do assistente mostra o chip "Resultado (XLSX)", também na supervisão.
  - Implantação: mesma `ASSISTENTE_IA_REF_HASH_KEY` nos três lugares; `PAINEL_INTERNAL_URL` e `ASSISTENTE_IA_GATEWAY_SECRET` no worker; migrations 005 e 006 rodam no boot; worker com uma réplica e **pelo menos 2 GB de memória**.
  - Revisão final: datas das referências saem em hora de Brasília **sem offset** (o DuckDB não lê offset sem pytz, e pytz não entra) e a consulta roda em `America/Sao_Paulo`; identificadores das referências (`rgm`, `numero`, `envio_id`, ids de dono, `*_hash`) são texto, como na planilha; o worker confere a impressão da chave de hash do painel (sufixo `|xxxxxxxx` da versão) e, diferente ou vazia, recusa os `*_hash` em vez de dizer "não encontrado"; disco temporário de cada consulta limitado (`AI_PLANILHAS_TEMP_MB`, 1024); as referências do Bwipo são refeitas no máximo a cada `ASSISTENTE_IA_REF_BWIPO_MIN` (30 min), salvo contagem mudando mais de 1%; e-mails em texto livre do painel viram `***@***`.
- **O que não muda:** planilha de até 300 linhas e os demais anexos seguem o fluxo de texto de 02/12; o painel não envia dado pessoal em claro ao serviço; permissões da supervisão e a auditoria.
- **Testes:** `ai_service/tests/` (planilhas e anexos), `frontend/src/paginas/AssistenteIA.test.tsx` e `gestao/Conversas.test.tsx`. Detalhes em `docs/assistente-ia/README.md` (seção 10).

### 2026-12-03 — Espelho Bwipo: Incremental parte do início do último sync bom; funil do Sync Bwipo ao vivo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (usuário, 03/12):** o Sync Bwipo mostrava números diferentes do Kanban (ex.: 5.003 × ~1.900 em Aguardando Resposta); o Sync Comercial estava certo.
- **Causa:** o Sync Comercial pergunta o total de cada etapa à API; o Sync Bwipo contava o espelho `bwipo_deals`, que estava errado em 3.890 negócios (3.792 nunca rebaixados depois de mudar). O filtro `updatedSince` da API está correto. O defeito era o ponto de partida do Incremental: `_last_sync_at` usava o maior `last_sync_at` entre `deals` e `run`, e `run` era gravado no **início** e na **falha** do sync → sync interrompido (erro, cancelar, deploy) adiantava o ponto; e partir do **fim** do sync perdia o que mudou durante ele. Havia ainda um piso de 7 dias que descartava mudanças. Último Full: 23/09.
- **Regra nova:** ponto próprio `deals_ponto` (`PONTO_INCREMENTAL`) = hora em que **começou** o último sync que terminou bem; gravado só no sucesso. Falha/cancelamento não mexem nele. Sem ponto, ou mais de 7 dias (`DIAS_MAX_INCREMENTAL`) desde ele → Full (antes, piso silencioso). A linha `run` continua só para mostrar status/erro na tela.
- **Full mais robusto:** `_sync_contacts` e `_sync_deals` confirmam no banco **por página** (antes uma transação só: em 03/12 o banco derrubou a conexão e tudo foi desfeito). A marcação de apagados continua só no fim de um Full completo.
- **Funil do Sync Bwipo ao vivo:** `/api/bwipo/funnel` mantém o formato, mas os totais vêm de `deal_total({"stageId": ...})` e os novos de hoje de `count_created_between`, contados em segundo plano com cache de 2 min (`_funil_cache`); o request nunca espera a API. Sem cache, responde com o espelho e `fonte: "espelho"`. Vale para a tela antiga e a nova sem mudar o front.
- **Sync Comercial (`kommo_sync`) continua no menu** (decisão do usuário em 03/12: "vamos continuar com as 2 pags por enquanto"). Status, leads por etapa, mudanças recentes e os botões de sync dele ainda leem/baixam do Kommo; só o funil é Bwipo ao vivo.
- **Reparo de 03/12:** recarga completa dos negócios do espelho com commit por página (script fora do repo), apagados conferidos 1 a 1 na API, e `deals_ponto` gravado com o início da recarga.
- **O que não muda:** o espelho continua não vendo mudança só em campo personalizado (não altera `updatedAt`) nem negócio apagado sem Full — ver `docs/pendencia-match-merge-indice-bwipo.md`. O espelho segue alimentando Dashboard Comercial, dono da venda e evasão.

### 2026-12-03 — Configurações só de admin; nota do chamado não some ao mudar de fase; Kommo Dispatcher aposentado
- **Modelo usado:** Claude Opus 5.5.
- **Pedido (usuário, 03/12):** "as config é só admin"; e a nota do chamado não pode sumir quando a fase muda.
- **Config:** `config` entrou em `navegacao.SO_ADMIN` (menu antigo, menu novo e `/app/config`). No servidor, `permissoes.tem_alguma_pagina` **descarta as páginas de `SO_ADMIN` para quem não é admin**, mesmo gravadas em `user_permissions`. Rota que exige só `config` (turmas, ciclos e CRUD) passa a ser só de admin; rota que aceita `config` **ou** outra página (`logs`, `schedule`) segue valendo pela outra. Vale para todas as páginas de `SO_ADMIN`, que já eram escondidas no menu.
- **Nota do chamado:** `PUT` de status grava `status_nota = COALESCE(%s, status_nota)`. Sem nota nova (vazia vira `None`), a nota anterior fica no card; o histórico (`ti_chamado_evento`) continua guardando cada uma.
- **Kommo Dispatcher aposentado** (o Kommo foi desligado): entrou em `telas_aposentadas.PADRAO_APOSENTADAS`; sai dos dois menus no próximo boot e o admin traz de volta em `/app/telas_aposentadas`. Código e rotas continuam.
- **O que não muda:** a aba Usuários já era só admin no front; o texto da nota nova continua indo no aviso para quem abriu o chamado.

### 2026-12-02 — Follow-ups: mensagens prontas e respostas rápidas do CRM na escolha da mensagem
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** além dos modelos da Meta, listar as mensagens prontas do CRM, com a lista organizada.
- `EscolherModelo` virou `EscolherMensagem` (`Balao` em arquivo próprio): três tipos (Modelos da Meta, Mensagens prontas, Respostas rápidas) com contagem, agrupados por categoria; as que não servem ficam recolhidas, com o motivo. A busca olha os três.
- **Dados:** `GET orq/regua/modelos` passou a devolver `prontas` e `prontasErro`. Sem `prontas` (serviço antigo), a tela pede para atualizar o serviço.
- **O passo guarda uma cópia do texto** (`previa`) e a origem (`pronta`). Mudou no CRM: a tela avisa e oferece atualizar; não muda sozinho.
- **Texto livre:** só sai até 24 h depois da última mensagem do aluno (o serviço confere antes). Sem botão da prova. Só preenche o nome do aluno; com arquivo ou outro campo, não serve.
- **Mensagens da Régua (03/12):** no cartão "Envio das mensagens", cada mensagem tem "Trocar mensagem", com as mesmas três listas (`MensagemDaRegua.tsx`). A pronta vai em `regua.mensagens.<chave>.pronta` e `prontaTexto`, e só vale nos modos Direto e Teste: a automação do CRM só manda modelo da Meta. O modelo da Meta continua guardado e sai quando passou das 24 h. Mensagem cujo botão leva o link (prova, redação) não aceita pronta.

### 2026-12-03 — Match & Merge (Upload Comercial) só com o Bwipo, no front novo (`/app/match_merge`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido (decisão do usuário em 03/12):** o Kommo não é mais usado; o CRM comercial é o Bwipo (org Comercial Cruzeiro). O Match & Merge trabalha **só com o Bwipo** e **nenhum código dele cita o Kommo** (tela antiga, tela nova, rotas e `match_merge_lib.py`). Junto: migração da tela para o front novo (`frontend/src/paginas/MatchMerge.tsx` + `paginas/match-merge/`: `base.ts`, `Previa.tsx`; `lazy` em `telas.tsx`), trava de permissão nas duas rotas que gravam e validação do limite. **Grava no Bwipo:** quem publica deve testar junto com o usuário, nunca sozinho. O menu antigo continua na tela antiga (`_sidebar.html` e `TELAS_APROVADAS` intocados; `match_merge` em `TELAS_NOVAS` com `// 02/12: aguarda aprovação; grava no CRM — testar junto com o usuário`).
- **Destino único = Bwipo.** `routes/match_merge.py` não escolhe mais CRM: `_parse_crm_dest`, `MM_ALLOW_BWIPO_UI`, `bwipo_ui_enabled`, `use_bwipo_crm`, `set_upload_crm`, a recusa "Novo CRM não está liberado" e o `bwipo_ui` do `data-corte` saíram. Um `crm` no corpo é **ignorado** (tela antiga em cache não quebra). `crm` não aparece mais em `process`, `status` nem `preview`. Sem `BWIPO_CRM_TOKEN` (o mesmo de `services/bwipo_crm.py`), `process` e `execute` respondem **503 `BWIPO_CRM_TOKEN não configurado`** e nada roda. Nunca o token do CRM acadêmico.
- **Como grava:** `process` = `match_merge_lib.run_pipeline` (lê só: índice do Bwipo + SIAA no `dcz_sync`); `execute` = `match_merge_lib.executar_acoes` → `services/bwipo_match.executar_acoes_bwipo` (`PUT /api/deals/{id}/custom-fields`, `PUT` de etapa no deal, `POST /api/contacts` + `POST /api/deals` para NOVO; ver o código para o detalhe de cada ação).
- **O que saiu do código do Match & Merge:**
  - `match_merge_lib.py`: todo o caminho Kommo (match por SQL no `kommo_sync`, `KommoApiClient`, `executar_acoes` via API v4, verificação/filtro de pipeline pela API do Kommo, órfão 60d, duplicata por RG, janela de 7 dias, `DATA_CORTE_NOVO_OVERRIDE`, auto-decisão de UNIFICAR, `get_kommo_conn`, `KOMMO_*`). O pipeline permitido é só o Pipeline Principal (`SYNTHETIC_PIPE_VENDAS`). A chave `situacao_kommo` virou `situacao_bwipo` (coluna "Sit. Bwipo" na prévia e no CSV); `data_inscr_kommo` virou `data_inscr_iso`.
  - Rotas `execute-unificar-lote` e `unif-status`, e os campos `auto_*` e `UNIFICAR_AUTO/MANUAL` da prévia.
  - **`kommo_merge.py`, `routes/kommo_merge_route.py` (`/api/kommo/merge*`), o blueprint no `app.py`, as 3 entradas dele em `permissoes.py` e o script `test_merge.py`:** só o Match & Merge os usava (`git grep` confirmou), e a unificação nunca funcionou na tela antiga (o HTML não tem a janela; o botão estourava erro de JS antes de enviar).
  - Telas: seletor "Destino", banner "Novo CRM (teste local)", `localStorage` `mm_crm_dest_v1`, links `kommo.com`, JS/HTML de unificar/merge.
- **UNIFICAR:** o `gerar_acoes` ainda detecta CPF duplicado no Bwipo e a prévia mostra a linha UNIFICAR com os ids (link para cada negócio), **só como aviso**: `executar_acoes_bwipo` conta como ignorada e não unifica nada. Não está nos filtros da prévia nem do Executar.
- **Permissão (servidor):** todas as rotas do Match & Merge, **incluindo `mm_process` e `mm_execute`** (que antes passavam só porque a regex de "checagem própria" aceitava o `, 403` da recusa do Novo CRM), exigem a página `match_merge` em `permissoes.PAGINAS_POR_ENDPOINT` (mapa agora com 167 endpoints, 13 livres). Sem a página: 403; com: passa. Teste em `tests/test_match_merge_bwipo.py`.
- **Limite do Executar:** o servidor recusa `limit` 0, negativo ou não inteiro com **400** (`Limite precisa ser maior que zero` / `Limite inválido`); vazio ou `null` = sem limite. A validação vem antes de olhar o resultado. As duas telas validam igual antes de pedir a confirmação (a nova mostra o erro em vermelho; a antiga, no texto de status). Antes, `0` executava tudo e `-3` executava tudo menos 3.
- **Tela nova — leituras ao abrir (3, como a antiga):** `GET upload-info`, `GET status`, `GET data-corte`. Se `status.running`: botão Processar travado e leitura do andamento; senão, se `has_result`: `GET preview?page=1&per_page=100&filtro=`.
- **Escrita → rota → corpo → confirmação (todas só por clique, botão travado até a resposta, sem `signal`; sair da tela não cancela nada no servidor):**

| Botão | Rota | Corpo (exato) | Confirmação |
| --- | --- | --- | --- |
| Escolher/soltar arquivos (Candidatos ou Matriculados) | `POST /api/match-merge/upload` | multipart: `files` (um por arquivo, na ordem), `tipo`, `nivel` (o do seletor na hora) | nenhuma |
| Limpar | `POST /api/match-merge/clear-uploads` | sem corpo | `Limpar todos os uploads e resultados?` |
| Processar | `POST /api/match-merge/process` | JSON `{"nivel":"grad ou pos"}` | nenhuma (o servidor devolve 400 sem arquivos, 503 sem token) |
| Executar | `POST /api/match-merge/execute` | JSON `{"filtro":"<ação ou vazio>","limit":<inteiro > 0 ou null>}` | `Executar atualizações no Bwipo[ (FILTRO)][ — limite N]?` |

  - Só existe Executar depois que a prévia foi carregada. Cancelar a confirmação não chama a API. Limite 0/negativo: erro na tela, sem confirmação e sem chamar o servidor.
  - **Leitura do andamento (só enquanto roda; para ao terminar, ao dar erro de início e ao sair da tela):** Processar: a cada **1,5 s** `GET logs?since=N` e `GET status`; ao terminar com resultado, "Concluído!" e `GET preview`; sem resultado, "Erro no pipeline.". Executar: `GET exec-status?since=N` **logo depois do POST** e a cada **1 s**; ao terminar, `Concluído: N OK, N erros, N ignorados` ou `Erro: <result.error>`.
  - **Prévia:** filtro, Anterior e Próximo mudam só a leitura; **Exportar CSV** = navegação para `/api/match-merge/preview/export?filtro=F`. Links de negócio: `https://comercialcruzeiro.bwipo.com/pipeline?deal=<id>`.
- **Pontos estranhos da antiga mantidos:** o filtro do Executar é independente do da prévia; "Ações" no topo mostra o total filtrado e os cartões por tipo, o geral; trocar o filtro mantém o número da página; a leitura imediata do `exec-status` pode (raramente) ver `running=false` antes da thread começar; upload não filtra extensão no navegador (o servidor descarta); `nivel` do Processar é o do seletor na hora do clique.
- **Achado (não corrigido):** o estado (`_running`, `_result`, `_exec_*`) vive na memória do processo; com mais de 1 worker quebra (já registrado em 27/11).
- **Diferenças de propósito da tela nova:** erros aparecem na tela em vermelho; **Limpar com erro** mantém a prévia; área de envio travada durante o upload; aviso (toast) de sucesso; rótulos em sentença normal, cores por variáveis CSS, número `pt-BR`, links com `rel="noopener noreferrer"`; texto do log e da prévia só como texto (a antiga montava a tabela com `innerHTML`).
- **Testes:** `MatchMerge.test.tsx` (leituras; prévia sem HTML e sem "Kommo" na tela nem no código-fonte da tela; UNIFICAR só aviso; upload; Limpar; Processar com `{nivel}` mesmo com destino antigo no navegador; Executar com confirmação `no Bwipo`, corpo `{filtro, limit}`, limite 0/-3 recusado, polling, erros) e `tests/test_match_merge_bwipo.py` (destino sempre Bwipo mesmo com `crm:"kommo"`, 503 sem token, 403 sem a página, 400 com limite inválido, CSV, nenhum "kommo" nos arquivos do Match & Merge); `test_match_merge_migrado_mas_menu_antigo_ainda_na_tela_antiga` em `test_front_novo.py`.
- **Não muda:** o resto do painel (dono da venda, repasse, conversão, `comercial_rgm`, `kommo_lib`, sync) continua lendo o `kommo_sync` por regra de negócio. Dentro do Match & Merge sobram dois pontos que leem o espelho do histórico, por regra de negócio e não por destino: `services/bwipo_match.py` (NOVO no Bwipo herda o responsável do lead da mesma pessoa no `kommo_sync`; sem ele, Admin Sistema) e o `KOMMO_PG_*` dele. `services/bwipo_crm.py` e `services/bwipo_match.py` não foram reescritos além disso.
### 2026-12-02 — Assistente IA: anexos no chat (imagens e documentos)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** anexar imagens e documentos à pergunta do Assistente IA (clipe, arrastar e soltar, colar print com Ctrl+V), ver os anexos na conversa e na supervisão, e o admin ligar/desligar e definir a guarda.
- **Regra:**
  - Imagem PNG/JPG/WEBP pela assinatura, até 16 MB, até 4 por mensagem; recodificada com Pillow para o modelo (lado maior 2048 px, sem EXIF, JPEG ou PNG com transparência). Arquivo XLSX, CSV, PDF, DOCX, PPTX, TXT, MD, JSON até 15 MB (`AI_UPLOAD_MAX_MB`), até 3 por mensagem; no máximo 5 anexos. Limites nas variáveis `AI_ATTACH_*`.
  - Bytes no `dcz_ai` (migration `004_anexos`), não em disco nem em serviço à parte. Guarda padrão de 90 dias (`attachments_retention_days`); ao vencer, o worker apaga bytes e `texto_extraido` e mantém a linha com `apagado_em` (a conversa mostra "expirado"). Upload solto há mais de 24 h é apagado.
  - Chave "Aceitar anexos" (`attachments_enabled`) desligada por padrão. Ligar (ou trocar o modelo com ela ligada) roda antes um teste com uma imagem 8x8 no modelo; se ele não ler, o `PUT /api/admin/config` volta 400 com `campos: ["attachments_enabled"]` e a tela mostra o erro junto da chave.
  - Quem vê: o dono e quem pode supervisionar a conversa (regras de `sup_abrir`). Só admin apaga antes do prazo (`DELETE /api/supervisao/anexos/{id}`, na auditoria). Respostas de anexo com `Cache-Control: no-store`.
  - CPF, telefone e e-mail do anexo podem ser usados para conferir, mas aparecem mascarados na resposta. Anexo é material a conferir, não fonte de verdade.
  - Teto de entrada padrão passou de 24.000 para 40.000 tokens; imagem estimada em 1.500. Corte para caber: histórico mais antigo, texto de arquivo do histórico, texto de arquivo da mensagem atual; a pergunta atual e as imagens dela nunca saem.
  - Tela (`frontend/src/paginas/assistente/Anexos.tsx`, `Chat.tsx`, `Mensagem.tsx`): o clipe só aparece com `eu.assistente.anexos.ligado`; cada anexo sobe na hora; Enviar travado enquanto algum sobe; anexo recusado mostra o erro no chip e não vai junto; print colado vira `print-AAAAMMDD-HHMMSS.png` (colar texto, como células do Excel que trazem imagem junto, continua colando texto); recusa da mensagem (409/402) mantém texto e anexos. Miniatura da barra vem do próprio arquivo (URL local); a da conversa vem de `GET /api/anexos/{id}/miniatura` com o token; toda URL local é liberada ao remover/enviar/sair.
- **O que não muda:** pergunta sem anexo manda o mesmo corpo de antes (`{texto}`); desligar a chave não apaga nada (anexos antigos seguem na conversa, mas não vão mais ao modelo); permissões da supervisão e a auditoria de abertura de conversa (apagar anexo na supervisão não relê a conversa).
- **Testes:** `ai_service/tests/test_anexos.py`; `frontend/src/paginas/AssistenteIA.test.tsx` (colar print, tipo/tamanho na tela, envio travado, recusa mantém, sem clipe com a chave desligada, miniatura/arquivo/expirado) e `gestao/Geral.test.tsx`, `Saude.test.tsx`, `Conversas.test.tsx`.

### 2026-12-03 — Simulador comercial: a aba mostra o serviço próprio do EasyPanel
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o treinamento (avaliações 01–04, AV03 com IA) tem serviço próprio no EasyPanel, `treinmento` (`https://banco-treinmento.6tqx2r.easypanel.host`, código em `github.com/luanvillasboas14/Treinamento`). O painel deixa de embutir o simulador e passa só a mostrar esse serviço.
- **Agora:** aba **Simulador comercial** no grupo Comercial (página `simulador_comercial`), iframe para `app.config["SIMULADOR_URL"]` (variável `SIMULADOR_URL`; padrão o endereço acima), carregado ao abrir a aba. Botões "Resultados" (abre `/supervisor.html` do serviço, com a senha do supervisor dele) e "Abrir em nova aba".
- **Para aparecer dentro do painel:** o serviço `treinmento` precisa de `ALLOW_FRAME_FROM=https://banco-dcz-crm-sync.6tqx2r.easypanel.host` (o `server.py` dele manda `X-Frame-Options: SAMEORIGIN` sem essa variável). Sem ela, o quadro fica bloqueado e vale "Abrir em nova aba".
- **Saiu do painel (estava na master desde 02/12):** `routes/simulador_comercial.py`, a pasta `simulador_comercial/` (páginas, base, prompts e `simulador_ia.py`), a permissão `simulador_comercial_supervisor` e a variável `SIMULADOR_OPENAI_API_KEY` (a chave da IA fica no serviço `treinmento`, como `OPENAI_API_KEY`). A tabela `simulador_tentativas` no `dcz_sync`, se tiver sido criada, ficou sem uso: os resultados vão para o SQLite do serviço.
- **Ajustes de 02–03/12 no simulador embutido** (Enter, datas, filas, IA do candidato) foram descartados por decisão do usuário: vale o que está no repo Treinamento.

### 2026-12-02 — Telas aposentadas: Feedback Comercial, Macro Email e Dashboard Comercial (antigo) saem do menu, com lugar para recuperar
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** aposentar as três telas da Fase C (`auditoria_comercial`, `macro_email`, `comercial_rgm`), pouco usadas, mas com um espaço no painel para recuperá-las sem deploy.
- **O que "aposentar" faz:** a tela sai dos dois menus (sidebar antiga, menu novo, Fixadas/Mais usadas e a busca de telas). **Não faz:** apagar código, tirar permissão ou fechar rota. O endereço (`/#<tela>`) continua abrindo para quem tem a página; `Menu.pode`/`nav_can` não mudam (também decidem acesso).
- **Tabela `telas_aposentadas`** (`pagina` PK, `aposentada`, `alterado_em`, `alterado_por`): criada no boot por `telas_aposentadas._ensure_telas_aposentadas_table` (chamada no `app.py`) e em `schema.sql`. Semeia as três com `INSERT ... ON CONFLICT (pagina) DO NOTHING`: uma tela restaurada não volta a ser aposentada no próximo boot.
- **Módulo `telas_aposentadas.py`:** `paginas_aposentadas()` lê com cache em memória (TTL 60 s); `definir(pagina, aposentada, usuario)` grava e invalida o cache na hora; `listar()` lê a tabela sem cache. Banco fora do ar: o menu segue, valendo o padrão (as três) por 15 s, com aviso no log. `tests/conftest.py` tira o banco desse módulo nos testes.
- **Rotas (só admin, `so_admin`):** `GET /api/telas-aposentadas` → `{ok, telas:[{pagina, titulo, aposentada, alterado_em, alterado_por}]}`; `POST /api/telas-aposentadas/<pagina>` com `{aposentada: bool}`. Só aceita página de `helpers.ALL_PAGES` (400 senão) e recusa a própria `telas_aposentadas` (a página de recuperação nunca sai do menu).
- **Menu antigo:** o Jinja ganhou `nav_aposentada(p)` (contexto do `app.py`); os links de `macro_email` e `auditoria_comercial` na sidebar só aparecem se não estiverem aposentados (`comercial_rgm` já não tinha link). Link "Telas aposentadas" (`/app/telas_aposentadas`) em Sistema > Geral, só admin.
- **Menu novo:** `/api/me` devolve `nav.aposentadas: string[]`; `montarMenu` (`frontend/src/menu.ts`) esconde essas páginas de grupos, avulsas, fixadas e busca. `RETIRADAS_DO_MENU` (`inscricao`) segue como estava.
- **Página nova `telas_aposentadas`** (`/app/telas_aposentadas`, tela nova, não é migração): em `ALL_PAGES`, `SO_ADMIN`, grupos `sistema` e `sistema_geral`, `TITULOS`, ícone e `TELAS_NOVAS`. Lista título, situação, quando e quem mudou, "Abrir" e "Voltar ao menu"/"Aposentar" (confirmação, travado enquanto envia, erro na tela, toast, relê só a lista). Não está em `TELAS_APROVADAS` nem nas listas de permissões por usuário (admin vê tudo, como `siaa_sessao`).
- **Não muda:** código e rotas das três telas; `/api/comercial-rgm/*` (Minha Performance usa); permissões gravadas dos usuários; os testes de paridade do menu (`test_navegacao.py`) só ganharam `telas_aposentadas` no que é admin-only e no grupo Sistema.
- **Limite conhecido:** usuário com só uma tela aposentada num grupo pode ver o cabeçalho do grupo vazio na sidebar antiga (o menu novo esconde o grupo).
- **Testes:** `tests/test_telas_aposentadas.py`, `src/paginas/TelasAposentadas.test.tsx`, `menu.test.tsx` e `BuscaTelas.test.tsx`.

### 2026-12-02 — Vocacional no front novo (`/app/vocacional`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar o dashboard do quiz vocacional (`templates/partials/_vocacional.html`, página `vocacional`, 7 sub-abas no menu antigo) com os mesmos dados, contas, filtros e textos. Nenhuma rota Python muda e nenhuma foi criada: a antiga já falava direto do navegador com o Supabase, e a nova também.
- **Tela nova (`frontend/src/paginas/Vocacional.tsx` + `paginas/vocacional/`: `calculo.ts` (contas puras), `Paginas.tsx` (as 7 visões), `Graficos.tsx` (chart.js: linha, barras e rosca), `Periodo.tsx` (seletor de período); `lazy` em `telas.tsx`):**
  - **Só lê, nunca grava.** Ao abrir, 4 leituras em paralelo, em páginas de 1000 linhas (`select=*&limit=1000&offset=N&order=...`, mesmo endereço da antiga): `vocacional_sessions`, `vocacional_events` e `vocacional_leads` no projeto `rpasqowtwtwnxsbaexsb` (com `created_at=gte.<início do período, ISO>` quando o período tem início; ordem `created_at.asc`) e `campanhas_meta` no projeto `vtlbndvcgajcoajhcnnx` (todas as linhas, ordem `data_criacao.asc`). Sem polling.
  - Trocar de aba ou de filtro (fonte, campanha, categoria) não busca de novo. Trocar o período só busca de novo se o início ficar mais antigo do que o carregado (ou virar "Tudo"), igual à antiga. "Atualizar" refaz as 4 leituras (na antiga, equivale a entrar de novo na tela).
  - **Chaves do Supabase:** as duas são `sb_publishable_...` (chave pública nova do Supabase, equivalente à `anon`, só com o que o RLS permite; não é JWT e não tem `role` para decodificar; `sb_secret_`/`service_role` seriam o perigo e **não** aparecem). Ficam como constantes em `Vocacional.tsx`, o mesmo padrão de `CadastroLeads.tsx`/`Captacao.tsx`. A tela antiga já as servia no HTML. Quem tem essas chaves lê as tabelas do quiz (nome e telefone dos leads) e a `campanhas_meta` sem login: **risco que já existia**; o conserto certo é RLS no Supabase (decisão do usuário), não código.
  - **Quem vê o quê:** a rota `/app/vocacional` só abre para quem tem a página `vocacional` no `/api/me` (`helpers.ALL_PAGES`, seção `vocacional` em `navegacao.py`). As 7 sub-abas compartilham essa permissão. Não há checagem por perfil dentro da tela (como na antiga); o Supabase não passa pelo Flask, então o servidor não barra a leitura.
  - As 7 visões viram 7 botões dentro da tela (o menu novo tem uma entrada só, "Vocacional"): visão geral do funil, análise de tráfego, comportamento no quiz, conversão de leads, interesse em cursos, funil por canal e status comercial. Mesmas métricas, tabelas, taxas, limites de cor (30%/15% de lead, 50%/25% de abandono, 60%/30% entre etapas) e textos de "Sem dados".
- **Pontos estranhos da antiga mantidos:**
  - o dia dos gráficos e o "Leads hoje" usam os 10 primeiros caracteres do `created_at` (data UTC), não o dia de Brasília;
  - "Taxa de lead" do cartão é leads ÷ visitantes e a da faixa de taxas é leads ÷ quiz completos;
  - média de palavras com ponto decimal (`2.5`), taxas com vírgula;
  - o gráfico "Cliques: após quiz e direto" soma **todo** clique em curso em "Após quiz" (a antiga tinha dois ramos iguais) e põe os cliques diretos numa barra só ("Direto (sem quiz)");
  - o status comercial casa o telefone (sem DDI, com nono dígito) com a planilha de campanhas mais recente e usa os eventos de todo o carregado, não só os do período;
  - o telefone do detalhamento só é formatado quando tem exatamente 11 dígitos (a mesma expressão da antiga);
  - leads de uma sessão sem evento `lead_form_submit` não contam; só o primeiro lead por sessão;
  - a tabela "Leads por campanha" que a antiga calculava mas não tinha na página continua de fora.
- **Diferenças de propósito:**
  - cores só por variáveis do tema (`--grafico-N`, `--positivo`, `--negativo`, `--primary`); os tons de marca (Google azul, Meta rosa) e os degradês viraram cores do tema;
  - o seletor de período usa atalhos, "Incluir hoje" e dois campos de data (no lugar dos dois calendários clicáveis), com Cancelar e Aplicar; datas invertidas são trocadas; o rótulo do período personalizado mostra início e fim mesmo com um dia só;
  - a antiga, a cada clique numa sub-aba do menu, recarregava as 4 tabelas e **repetia as opções** dos filtros; a nova lê uma vez ao abrir e as opções não repetem;
  - erro de leitura aparece na tela (a antiga só mostrava na visão geral e engolia no console quando era ao trocar o período), com o mesmo texto `Erro ao buscar <tabela>: <status>`; se a releitura do período falhar, os dados anteriores continuam e o aviso aparece;
  - status que não seja ganho/perdido/novo (valor estranho na planilha) mostra o próprio texto em vez de "undefined" e fica de fora das contagens por status, como já ficava;
  - texto vindo do quiz (campanha, nome, curso) é escrito como texto, nunca como HTML (a antiga montava tudo com `innerHTML`);
  - fonte do Google e ícones externos da antiga não são carregados; os ícones são os Material Symbols que o front novo já usa.
- **Testes:** `Vocacional.test.tsx` (leituras com os endereços e a chave, sem escrita; paginação com `offset`; KPIs, tabelas e gráficos das 7 visões contra um conjunto de dados de exemplo; filtros sem nova leitura; período com e sem releitura; Cancelar; Atualizar; erro na tela; texto sem HTML) e `test_vocacional_migrado_mas_menu_antigo_ainda_na_tela_antiga` (o menu antigo continua apontando para a tela antiga).

### 2026-12-02 — Distribuição Comercial no front novo (`/app/dist_comercial`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela de turnos e distribuição de leads (`templates/partials/_dist_comercial.html` + `static/js/dist_comercial.js`, página `dist_comercial`) com as mesmas chamadas, confirmações, validações, corpos e mensagens. Nenhuma rota Python muda e nenhuma rota nova foi criada (`routes/dist_comercial_schedule.py`). O menu antigo continua na tela antiga (`_sidebar.html` e `TELAS_APROVADAS` intocados; `dist_comercial` em `TELAS_NOVAS` com `// 02/12: aguarda aprovação`). As decisões de 07/07 (turnos, snapshot, regras em janela, botão Turno respeitando o snapshot) seguem valendo.
- **Tela nova (`frontend/src/paginas/DistComercial.tsx` + `paginas/dist-comercial/`: `base.ts` (endereços, tipos e contas puras), `Regras.tsx`, `Adicionar.tsx`; `lazy` em `telas.tsx`; classes `.dcom-*` no `estilo.css`):**
  - **Leituras (iguais às da antiga, sem atualização periódica):** ao abrir, `GET /api/dist-comercial/turno-map` e, depois, `POST` no webhook n8n `distribuicaocomercial` (a lista). "Atualizar" relê só a lista do n8n. A janela de Regras lê, ao abrir, `GET rules`, `GET snapshot` e `GET apply-log?limit=20`; o botão Turno dia/noite lê `GET snapshot` antes da confirmação.
  - **Escritas (todas por clique; nenhuma usa `signal`; botões travados contra envio duplo):**
    - **Salvar (grava no CRM):** `POST` n8n `edicao_distrib` com `{alteracoes: [{id_lead, nome, campo, valorAnterior, valorNovo, status}], timestamp}`; sem alterações, só avisa "Nenhuma alteração detectada". Se um Turno dia/noite estava pendente, depois do sucesso: `PUT turno-map` `{map}` (completo) e `POST snapshot` `{turno, payload}` do turno.
    - **Adicionar consultor (grava no n8n/CRM):** `POST` n8n `criar_consultor` com `{nome, id_lead, status, quantidade_leads (1 a 5), observacao, timestamp}`. Validações: "Informe o nome do consultor", "ID Kommo inválido", "Este ID Kommo já está cadastrado no painel".
    - **Excluir consultor (grava no n8n/CRM):** confirmação da antiga; `POST` n8n `excluir_consultor` com `{id, id_lead, nome, timestamp}`; depois `PUT turno-map` sem ele, `GET snapshot` + `POST snapshot` para cada turno em que ele aparece, e relê a lista.
    - **Mover de turno:** `PUT turno-map` na hora, com o mapa dia+noite de quem está na lista (a divisão é compartilhada por todos os gestores).
    - **Turno dia/noite:** não grava; só muda status na tela (com a confirmação da antiga) e deixa o snapshot pendente para o próximo Salvar.
    - **Regras:** criar `POST rules` `{hora_inicio, hora_fim, turno_alvo, enabled: true}`; editar `PATCH rules/<id>` só com o campo mudado; remover (confirmação) `DELETE rules/<id>`; limpar snapshot (confirmação) `DELETE snapshot/<turno>`. Nada aqui aplica turno no CRM (quem aplica é o job do servidor; `POST apply/<turno>` não é chamado pela tela).
  - **Quem vê o quê:** a rota `/app/dist_comercial` só abre para quem tem a página no `/api/me`; as rotas do Flask exigem a página `dist_comercial` (admin passa). Os webhooks do n8n não passam pelo Flask (como na antiga) e não têm checagem de permissão.
- **Pontos estranhos da antiga mantidos:**
  - a divisão dia/noite é enviada **inteira** a cada mudança (quem não está na lista sai do mapa);
  - Atualizar descarta edições não salvas sem perguntar; o Turno pendente continua pendente depois disso (o próximo Salvar com qualquer alteração tira o snapshot dele);
  - o sucesso de excluir é logo substituído pelo aviso "N registros carregados com sucesso!";
  - Salvar com snapshot falhando: o CRM já foi alterado e o Turno deixa de estar pendente;
  - campos de quantidade e observação só valem ao sair do campo ou Enter (como o `onchange`); a quantidade na edição não é limitada a 1–5 (só no Adicionar); o marcador "Agora" da régua usa o relógio do navegador;
  - textos de confirmação e de alguns avisos continuam sem acento (iguais aos da antiga).
- **Diferenças de propósito:**
  - **sem a divisão dia/noite carregada** (falha do `GET turno-map`), a antiga seguia com mapa vazio e o próximo "mover" apagava a divisão de todos no servidor. Agora o erro aparece na tela e mover, Turno dia/noite e Excluir ficam bloqueados; Atualizar tenta ler a divisão de novo (única chamada a mais, só nesse caso);
  - erros que a antiga só mostrava em aviso, ou engolia no console (falha ao gravar a divisão, ao limpar snapshot na exclusão, ao ler regras/snapshots/histórico), aparecem na tela; ler snapshots com erro não mostra mais "Nunca criado";
  - a gravação da divisão agora checa a resposta do servidor (a antiga ignorava 4xx/5xx) e as gravações seguidas saem em fila, para não se cruzarem;
  - "Adicionar regra" é um formulário na janela (turno, início e fim, com os mesmos padrões 17:00–22:00 e 07:00–17:00) no lugar de três `prompt()`; a mensagem do servidor para erro vem do corpo (`error`), em vez de `http NNN`;
  - avisos informativos ("Todos os consultores ja estao no modo…", "Nenhuma alteração detectada", "Snapshot removido.") ficam na tela e sucessos no aviso flutuante; rótulos em sentença normal; cores por variável CSS; sem o título repetido.
- **Testes:** `frontend/src/paginas/DistComercial.test.tsx` (contas puras; carga com URLs e ordem exatas e sem escrita; erro do n8n e divisão bloqueada; mover de turno; Turno com confirmação exata e sem gravar; Salvar com corpo exato, sem alteração, falha e duplo clique; Turno + Salvar com mapa e snapshot; Adicionar com validações, cancelar, corpo e erro; Excluir com cancelar, sequência de gravações e 404; Regras: leituras, criar, erro do servidor, editar, remover e limpar snapshot com confirmação, erro de leitura); `tests/test_front_novo.py::test_dist_comercial_migrado_mas_menu_antigo_ainda_na_tela_antiga`. Os testes de menu, busca e casca (`menu.test.tsx`, `BuscaTelas.test.tsx`, `casca.test.tsx`), que usavam Distribuição Comercial como exemplo de tela antiga, passaram a usar Feedback Comercial (`auditoria_comercial`).

### 2026-12-02 — Abrir chamado (Solicitações TI) no front novo (`/app/solicitacoes_ti`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar o formulário de abertura de chamado (`templates/partials/_solicitacoes_ti.html` + `static/js/solicitacoes_ti.js`, página `solicitacoes_ti`) com os mesmos campos, validações, corpo e mensagens. Nenhuma rota Python muda e nenhuma rota nova foi criada. O menu antigo continua apontando para a tela antiga (`_sidebar.html` e `TELAS_APROVADAS` intocados) até a aprovação.
- **Tela nova (`frontend/src/paginas/SolicitacoesTi.tsx` + `paginas/solicitacoes-ti/briefing.ts`: campos do briefing de Marketing e regras puras; `lazy` em `telas.tsx`; classes `.sti-*` no `estilo.css`):**
  - **Chamadas (iguais às da antiga, sem atualização periódica):** ao abrir, `GET /api/solicitacoes_ti/config` e `GET /api/solicitacoes_ti/meus?limit=8` (os "Meus recentes"); depois de um envio com sucesso, relê só os recentes. Nada a mais.
  - **Envio (só ao clicar em Enviar ou Enter no formulário; botão desligado enquanto envia, com trava extra contra clique duplo; sem `signal`):** `POST /api/solicitacoes_ti/submit`, **JSON** (não há anexo nem multipart): `{departamento, solicitante, setor, categoria, urgencia, titulo, descricao, observacoes}` e, em Marketing, `briefing`. Textos aparados; `observacoes` vai vazio em Marketing.
  - **Briefing (Marketing):** chaves do que a pessoa marcou/digitou (aparadas, sem vazios) + `bandeira`, `publico_alvo`, `tem_telefone` (sempre enviado, `false` sem telefone) e `telefone_contato` (só com "Sim, deve conter" e preenchido). Campos por formato (Imagem, Vídeo, UX / UI, E-book, Brinde) e as regras de quando aparecem espelham a antiga; as opções vêm do config. Clicar de novo na opção marcada a desmarca. Trocar o formato ou o departamento zera o briefing e a categoria (os outros campos ficam).
  - **Validações (sem chamar a API):** "Preencha todos os campos obrigatórios (marcados com *)." (nome, setor, categoria, título, descrição) e, em Marketing, "Preencha bandeira / empresa e público-alvo.". Os campos continuam com `required` (o navegador avisa antes quando vazios).
  - **Quem pode abrir:** quem decide é o servidor. Pela navegação, o item só aparece para admin e para as categorias de `CHAMADOS_ABRIR_CATEGORIAS` (Supervisor Comercial, Supervisor Acadêmico, Marketing); no front novo a rota só abre para quem tem a página no `/api/me` (senão, "Voltar ao início"). Como na antiga, a tela **não esconde o formulário por conta própria** (ignora `pode_abrir` do config): quem chega sem direito vê o formulário e, ao enviar, o 403 do servidor ("Abertura de chamado liberada apenas para ...") aparece na tela.
  - **Resultado:** erro do servidor (`message`) na tela, em caixa de atenção; falha de rede "Falha de rede ao enviar. Tente novamente."; resposta sem mensagem "Erro HTTP <status>.". Sucesso: cartão "Chamado enviado com sucesso!" com "Protocolo: CH-xxxxx" e aviso flutuante "Chamado CH-xxxxx enviado!". "Abrir novo chamado" limpa título, descrição, observações, público-alvo, bandeira, telefone e briefing e mantém nome, setor, categoria, prioridade e departamento.
  - **Links:** "Criar tarefa" e o "+" da Fila de chamados e "Abrir novo chamado" de Meus chamados (antes `/#solicitacoes_ti`) passam a usar `item()` do menu, que leva a `/app/solicitacoes_ti` por ela estar em `TELAS_NOVAS`. Só o href mudou; o teste de Meus chamados foi ajustado de `/#solicitacoes_ti` para `/app/solicitacoes_ti`.
- **Pontos estranhos da antiga mantidos:**
  - o formulário aparece para quem não pode abrir; só o envio é recusado (403);
  - o setor é uma lista fixa na tela (não vem do config);
  - campos do briefing que ficaram escondidos (por exemplo, o link do roteiro depois de trocar para "Não") continuam no briefing enviado; o servidor descarta o que não é do formato;
  - trocar de departamento (mesmo clicando no que já está marcado) zera a categoria, mas não título, descrição, setor, bandeira nem público-alvo;
  - "Abrir novo chamado" mantém a categoria e o setor do chamado anterior;
  - em Marketing o botão diz "Enviar solicitação" e em TI "Enviar chamado de TI".
- **Diferenças de propósito:**
  - falha ao ler o config ou os recentes agora aparece na tela (a antiga só registrava no console e deixava o formulário sem categorias);
  - o rótulo do formato da peça (Marketing) ganhou o `*` (o campo é obrigatório e a antiga não marcava);
  - rótulos em sentença normal (a antiga usava caixa alta e iniciais maiúsculas); sem o título "Abertura de Chamado" repetido dentro do cartão;
  - cores por variável CSS no lugar de hex fixos (a prioridade Crítica não pulsa mais) e os cartões de "Meus recentes" são links para Meus chamados (a antiga usava `navigate`);
  - 401 no envio leva ao login (a antiga só mostrava "Não autenticado");
  - o aviso flutuante de sucesso sem protocolo diz "Chamado enviado!" (a antiga deixava dois espaços).
- **Testes:** `frontend/src/paginas/SolicitacoesTi.test.tsx` (carga com URLs exatas e sem escrita, nome padrão, erro de leitura na tela, rota só para quem tem a página, validações sem chamar a API, corpo exato do envio em TI e em Marketing, botão travado e sem envio duplo, protocolo e recentes relidos, "Abrir novo chamado", 403 do servidor, 400, resposta sem corpo e falha de rede, regras puras do briefing); `tests/test_front_novo.py::test_solicitacoes_ti_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-02 — Fila de chamados TI e Marketing no front novo (`/app/chamados_ti`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a Fila de chamados (`templates/partials/_chamados_ti.html` + `static/js/chamados_ti.js`, página `chamados_ti`) com os mesmos dados, regras de quem vê e muda o quê, confirmações, corpos e mensagens. Nenhuma rota Python muda e nenhuma rota nova foi criada (`routes/solicitacoes_ti.py`). O menu antigo continua na tela antiga (`chamados_ti` em `TELAS_NOVAS` com `// 02/12: aguarda aprovação`; fora de `TELAS_APROVADAS`).
- **Tela nova (`frontend/src/paginas/ChamadosTi.tsx` + `paginas/chamados-ti/`: `base.ts` (tipos, `chamar`, regras puras), `Ficha.tsx` (janela do chamado); `lazy` em `telas.tsx`; `Briefing` de `MeusChamadosTi.tsx` passou a ser exportado, sem mudar o comportamento dela):**
  - **TI × Marketing:** é a mesma tela. `chamados_ti` mostra a fila de TI e `chamados_marketing` (só permissão, abre a mesma página) a de Marketing; quem escopa é o servidor (`fila_departamentos`, `abertos_por_departamento`, `departamentos_exclusivos`, `is_admin`, `user_id` vêm na resposta da lista). Com duas filas aparecem as abas "Todas as filas (soma)", "TI (n)", "Marketing (n)"; com uma só a aba some e o subtítulo vira "Fila de X · altere o status conforme o andamento". Os tipos do filtro seguem a fila (TI: Erros/Bugs, Processos Novos, Ideias Novas; Marketing: Imagem, Vídeo, UX / UI, E-book, Brinde); trocar de fila zera o tipo que deixou de existir.
  - **Quem muda o status** (espelha `_pode_alterar_status`, só para decidir o que mostrar; o servidor decide de verdade): admin sempre; fila exclusiva (Marketing) só o responsável; chamado livre é de quem pegar (mexer nele no servidor já o assume); outras filas, qualquer operador. No cartão do Kanban, quem não pode não arrasta e não vê o seletor de fase. Na janela, `can_manage`, `can_assumir`, `can_liberar`, `sou_responsavel` e `is_admin` vêm de `GET /chamados/<id>`.
  - **Chamadas (iguais às da antiga, sem atualização periódica):** ao abrir e a cada filtro, `GET /api/solicitacoes_ti/chamados?status=<abertos|todos|fase>[&urgencia][&setor][&categoria][&departamento][&q]&limit=150` (a busca espera 250 ms; os filtros de responsável e prazo são do navegador e não chamam a API). Abrir um chamado: `GET /api/solicitacoes_ti/chamados/<id>`. Fases: Novo Ticket, A Fazer, Em Produção, Pausado, Concluído; abas Abertos (4 primeiras), Todos e uma por fase; os cinco números do topo seguem o escopo do servidor e clicar neles escolhe a aba.
  - **Escritas (só por clique ou ao arrastar o cartão; botão desligado enquanto envia; sem `signal`):**
    - Mudar fase no Kanban (arrastar para outra coluna, ou o seletor "Mudar fase de ..." no cartão, caminho novo por clique/teclado): `PATCH /chamados/<id>/status` `{"status": <fase>, "nota": ""}`, sem confirmação. Sucesso: aviso com a mensagem do servidor ("Status atualizado.") e relê só a lista. Erro: texto na tela e o cartão fica onde estava (a antiga movia o cartão antes e o devolvia).
    - Salvar alterações (janela): `PATCH /chamados/<id>/quadro` `{"link_demanda": <aparado>, "observacoes": <aparado>, "checklist": [{"id","texto","feito"}]}` e, só se a fase escolhida mudou, `PATCH /chamados/<id>/status` `{"status": <fase>, "nota": ""}`. Se o quadro falha, o status não é enviado. Se o quadro grava e o status é recusado, mostra o motivo, relê chamado e lista. Sucesso: "Alterações salvas." e relê chamado e lista. Link (500) e observação (300) com os mesmos limites; checklist: marcar, remover e "Adicionar" (180).
    - Puxar chamado `POST /chamados/<id>/assumir` e Devolver à fila / Liberar (admin) `POST /chamados/<id>/liberar`, sem corpo e sem confirmação. Erro (por exemplo 409, outra pessoa puxou antes): mostra o motivo, fecha a janela e relê a lista.
    - Excluir (só admin) `DELETE /chamados/<id>` com `confirm("Excluir este chamado? Essa ação não volta.")`; cancelar não chama a API. Copiar usa a área de transferência (não grava).
  - **Erros:** a antiga mostrava a mensagem do servidor também no 403 ("Chamado é de fulano — só o responsável altera o status."). O `api()` comum troca o 403 por um texto genérico, então esta tela usa `chamar()` (mesmo 401 → login) para manter a mensagem do servidor. Erro na tela; sucesso no aviso flutuante. Descrição, notas e briefing são texto puro (sem HTML).
- **Pontos estranhos da antiga mantidos:**
  - mudar a fase (arrastar ou salvar) envia sempre `nota: ""`, e o servidor grava `status_nota = NULL`: a nota do cartão some a cada mudança de fase;
  - o campo "Prazo de entrega" só existe em Marketing (`prazo_desejado`); em TI o cartão mostra "Sem prazo";
  - mexer num chamado livre da fila de Marketing o atribui a quem mexeu (regra do servidor, `patch_status`);
  - a busca do servidor olha protocolo, título, solicitante e descrição, mas o campo diz só "protocolo, título ou solicitante";
  - o filtro de responsável lista só quem aparece nos chamados já carregados (até 150).
- **Diferenças de propósito:**
  - fase pelo seletor do cartão (além de arrastar), para quem usa teclado ou toque; o corpo enviado é o mesmo;
  - o visual do cartão e das abas usa as classes do front novo e cores por variável CSS (as cores das fases viraram variáveis);
  - erros que a antiga mostrava em aviso flutuante (mudar fase, salvar, puxar, excluir) agora aparecem como texto na tela ou na janela; o aviso flutuante ficou só para sucesso;
  - abrir um chamado com erro mostra a janela com o motivo (a antiga só avisava e não abria);
  - "Criar tarefa" e o "+" das colunas viram links para `/#solicitacoes_ti` (a antiga chamava `navigate`).
- **Testes:** `frontend/src/paginas/ChamadosTi.test.tsx` (carga e URLs exatas, TI × Marketing, filtros no navegador, Kanban por arrastar e por seletor com corpo exato, regra de quem pode mudar, salvar quadro + status, falhas parciais, puxar/devolver, excluir com e sem confirmação, erros na tela, badge de prazo) e `test_chamados_ti_migrado_mas_menu_antigo_ainda_na_tela_antiga` em `tests/test_front_novo.py`.

### 2026-12-02 — Premiação (admin) no front novo (`/app/premiacao_admin`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Premiação (`templates/partials/_premiacao_admin.html` + `static/js/premiacao_admin.js`, página `premiacao_admin`) com os mesmos dados, confirmações, validações, corpos e mensagens. **Sensível:** campanhas, metas, grupos e faixas de PIX alimentam a Minha Performance e o que os consultores recebem. Nenhuma rota Python muda e nenhuma rota nova foi criada (`routes/minha_performance.py`).
- **Tela nova (`frontend/src/paginas/PremiacaoAdmin.tsx` + `paginas/premiacao-admin/`: `base.ts` (corpos e contas), `Campanhas.tsx` (criar, editar com equipes, ativar, excluir), `Metas.tsx` (metas por agente e meta/PIX do Suporte), `Equipes.tsx` (grupos e PIX por equipe), `Vinculos.tsx` (unificar campanhas e upload de recebimentos), `Pecas.tsx`; `lazy` em `telas.tsx`):**
  - **Quem vê o quê:** a página segue a permissão do menu e a antiga mostrava os sete blocos para todo mundo com a página. O servidor decide: campanhas (leitura), agentes, metas por agente, meta e PIX do Suporte aceitam admin **ou** quem tem `premiacao_admin`; criar/editar/excluir campanha, vínculos, grupos, PIX por equipe, metas por equipe e o upload de recebimentos são **só admin** (`_is_admin`). Não-admin com a página vê todos os blocos e o erro do servidor onde a rota recusa.
  - **Quando cada chamada acontece (igual à antiga):** ao abrir, `GET /api/premiacao/campanhas` e `GET /api/minha-performance/agentes` e, depois que as duas respondem, `GET /api/premiacao/campanha-links` (uma vez). Cada bloco lê **só ao escolher a campanha nele**: metas (`/campanhas/<id>/metas`; se os agentes vieram vazios, relê os agentes), Suporte (`meta-suporte` e, só depois que ela carrega, `pix-suporte`), grupos (`/grupos`), PIX por equipe (`pix-equipe`; também relê agentes se vazios) e, ao clicar em Editar, `metas-grupo` (uma vez). Salvar relê só a lista dele (campanhas após criar/ativar/excluir/editar; vínculos após vincular/desvincular; grupos após salvar/excluir grupo, e a grade do PIX por equipe se for a mesma campanha; PIX do Suporte após salvar o PIX). Sem atualização periódica.
  - **Escritas (todas só por clique, botão desligado enquanto envia, sem `signal`):**
    - Criar `POST /api/premiacao/campanhas` e editar `PUT /api/premiacao/campanhas/<id>` com `{nome (aparado), dt_inicio, dt_fim, tiers, receb_regras, metas_padrao}`: faixas só se > 0; regra de recebimento só se valor > 0 (sempre `tier: "qualquer"`); metas padrão só as preenchidas e numéricas. Criar valida "Preencha nome e datas" (a edição, como a antiga, não valida). Depois do PUT da edição, `POST /campanhas/<id>/metas-grupo` com `{grupos: [{grupo_id, meta_intermediaria, meta, supermeta, valor_base, valor_intermediaria, valor_meta, valor_supermeta}]}` (vazio = `null`), só se a lista de equipes carregou com equipes.
    - Ativar/desativar `PUT /campanhas/<id>` `{ativa: !ativa}` (sem confirmação). Excluir `DELETE` com `confirm("Excluir campanha e todos os dados associados?")`.
    - Metas por agente `POST /campanhas/<id>/metas` `{metas: [{kommo_user_id, meta, meta_intermediaria, supermeta}]}` só com quem tem algum valor > 0, em ordem crescente de id (a antiga agrupava num objeto). "Nenhuma meta preenchida" sem corpo.
    - Suporte: `POST /campanhas/<id>/meta-suporte` `{meta}` ("Informe a meta do time" se vazio ou <= 0) e `POST /campanhas/<id>/pix-suporte` `{faixas: [{min_matriculas, valor, apenas_sabado}]}` (dias úteis, depois sábado; "Preencha ao menos uma faixa").
    - Grupos: `POST /campanhas/<id>/grupos` ou `PUT /api/premiacao/grupos/<id>` `{nome (aparado), membros}` (membros na ordem da lista de agentes; "Nome do grupo é obrigatório"); `DELETE /api/premiacao/grupos/<id>` com `confirm("Excluir grupo e suas metas diárias?")`.
    - PIX por equipe `POST /campanhas/<id>/pix-equipe` `{faixas: [{grupo_id, min_matriculas, valor, apenas_sabado}]}`; equipes "Alta..." e "Impulso..." começam com as faixas padrão da antiga quando o servidor não tem faixas daquele tipo.
    - Vínculos `POST /api/premiacao/campanha-links` `{campanha_a_id, campanha_b_id}` (inteiros; "Selecione duas campanhas diferentes."); `DELETE /campanha-links/<id>` com `confirm("Desvincular estas campanhas?")`.
    - Upload `POST /api/recebimentos/upload` (multipart `file` + `mes_ref`); resultado "Upload concluído: N linhas importadas", motivo do servidor ou "Erro de conexão".
- **Diferenças de propósito:**
  - **defeito da antiga corrigido só no front:** "Salvar PIX Diário" varria `[id^="pa-faixas-"]`, que também casa as tabelas do **Suporte** (`pa-faixas-suporte-sem/-sab`); com o Suporte preenchido o corpo levava `grupo_id: null` e o servidor recusava o PIX por equipe inteiro (`int(None)`). A tela nova só envia as tabelas das equipes;
  - **upload:** a antiga enviava no instante em que o arquivo era escolhido; agora escolher não envia: há o botão "Enviar CSV" (recebimentos entram na base de repasse);
  - erros de gravação, que a antiga ignorava em silêncio (ativar/desativar, excluir campanha, grupo, vínculo) ou mostrava em `alert()`, aparecem na tela; sucesso vai para o aviso flutuante. Sucessos que eram mudos (vincular e desvincular) agora avisam ("Campanhas vinculadas"/"Campanhas desvinculadas"); o toast de erro do Suporte e o "warning" viraram texto na tela;
  - na edição, se salvar as metas por equipe falha, o aviso de erro **não é mais sobrescrito** pelo "Campanha atualizada!" (a antiga mostrava os dois e o segundo apagava o primeiro); a campanha já está salva e a janela fecha, como antes;
  - erro de leitura dos agentes ganha texto na tela; não-admin vê o erro do servidor nos blocos só de admin (a antiga mostrava "Nenhum vínculo ativo." e "Nenhum grupo criado" como se estivesse vazio);
  - mensagens de 404 sem corpo ("Rota não encontrada — faça deploy/restart do servidor", "Reinicie o servidor da aplicação") mantidas; outras respostas sem corpo viram "Erro <status>" (a antiga: "Resposta inválida (HTTP n)");
  - se a campanha escolhida some da lista (excluída), o bloco volta a "Selecione uma campanha" (a antiga mantinha a grade velha);
  - rótulos em sentença normal, sem título da tela, visual novo; HTML sem `innerHTML` (nomes de campanha, grupo e agente são texto).
- **Pontos estranhos da antiga mantidos:**
  - a edição não valida nome e datas (campos vazios vão para o servidor, que recusa);
  - a edição guarda **só a primeira** regra de recebimento e sempre com `tier: "qualquer"`;
  - as metas por agente **substituem** todas as da campanha (o servidor apaga e regrava): agente que não está na lista de agentes (sem lead no Kommo) perde a meta ao salvar; a mesma regra de substituição vale para o PIX do Suporte e o PIX por equipe;
  - valor 0 do servidor aparece como campo vazio nas metas por agente e nos valores por faixa;
  - o preset "Alta"/"Impulso" aparece como se estivesse salvo e vai no corpo ao salvar, mesmo que o servidor não tenha aquelas faixas;
  - os vínculos não são relidos ao excluir uma campanha (a lista pode mostrar um vínculo antigo até recarregar);
  - o agente sem cadastro aparece como `#<id>`; "Agentes sem grupo" só aparece se a campanha tem ao menos um grupo.
- **Menu antigo:** continua na tela antiga até a aprovação (`TELAS_APROVADAS` e `_sidebar.html` não mudam; `// 02/12: aguarda aprovação`). Teste `test_premiacao_admin_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Testes:** `paginas/PremiacaoAdmin.test.tsx` (40): abertura (rotas e quantidade de leituras, vazios, erro e não-admin); criar (validação, corpo e ordem das chaves, limpar, erro); editar (valores da lista, equipes, corpos do PUT e do POST das equipes, falha das equipes, sem equipes, erro de leitura, fechar não grava); ativar/desativar; excluir (cancelar não chama); sem envio duplo; metas por agente (ordem por id, zeradas fora, agentes relidos); Suporte (ordem das leituras, meta, PIX, validações, 404, falha só do PIX); grupos (leitura, novo, validação, editar, excluir, relê a grade do PIX); PIX por equipe (preset, sem as faixas do Suporte, validações, erro); vínculos (validação, corpo, erro, confirmação); upload (não envia ao escolher, FormData, recusa, rede).

### 2026-12-02 — Preços no CRM: cota "Valor SIAA" (valor cheio, 0% de desconto) na Graduação e na Pós
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** poder subir também o valor cheio (PREÇO SIAA) como uma cota chamada "Valor SIAA", com 0% de desconto.
- **Regra (`routes/bwipo_precos.py`):** cota opcional com o id `SIAA_COTA = "__SIAA__"` (o mesmo "Preço SIAA" dos sites e da IA) e o nome `"Valor SIAA"`. Não é canal da planilha: `_linha_siaa` monta a linha a partir do PREÇO SIAA do curso (desconto 0, final = PREÇO SIAA). `_rows_para_subir` a coloca por último quando escolhida; a cota que já existir no CRM com o nome "Valor SIAA" é atualizada (`_pick_option` casa pelo nome), não duplicada.
- **Onde aparece:** as prévias (`/preview` e `/pos/preview`) acrescentam o canal ao fim de `canais` (e, na Graduação, a cada `linhas[].cotas`). `/aplicar` e `/pos/aplicar` aceitam o id junto com os canais da planilha (global ou por curso).
- **Fica de fora do histórico:** `parse_workbook`/`parse_pos_workbook` não mudam, então `bwipo_preco_item` só guarda os canais da planilha; `canais_aplicados` do snapshot registra `__SIAA__` quando ela sobe.
- **Telas:** na Graduação entra no "+" das cotas (não vem sugerida); na Pós aparece entre as cotas, **desmarcada**. Nos seletores de canal do site e da IA ela não é repetida (já existe a opção "Preço SIAA (sem desconto)"): `_bpSemValorSiaa` na antiga e `semValorSiaa` no front novo.
- **Testes:** `tests/test_bwipo_precos_valor_siaa.py` e `PrecosBwipo.test.tsx` ("cota Valor SIAA").

### 2026-12-02 — Follow-ups da Inscrição Automática: tempo em minutos e motivo do Testar travado
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** poder usar minutos, além de horas e dias, e entender por que o Testar não habilita.
- **Regra:** o passo continua guardado em horas (`horas`, fração para minutos); a tela mostra a maior unidade inteira e mantém a unidade escolhida enquanto a pessoa digita. Mínimo de 1 minuto. O Testar travado mostra o motivo ao lado.
- **Formas separadas:** Múltipla, Redação, Transferência e Segunda têm abas e passos próprios (vêm do serviço). O que estava salvo junto é herdado, com a mensagem ao aluno desligada até salvar em cada forma.
- **Não muda:** o teste só sai com passo salvo, modelo escolhido e negócio de teste no bloqueio. A precisão depende da rodada do serviço (`inscricao-completa`).

### 2026-12-02 — Sites Wix da Pós: o log diz quantos já estavam iguais e o que não casou
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** Site Cruzeiro + Preço SIAA + `valorSite` fechava com "0 atualizados", e parecia que a atualização não funcionava.
- **Causa (conferida lendo o Wix fora do painel, com Python 3.14 local):** não era defeito. Dos 575 itens, 574 casavam com a planilha e já tinham o Preço SIAA no `valorSite`; só "Ciências Jurídicas" não está na planilha. O `mix` e os canais com desconto mudariam quase todos os itens, e Eduit-ead / Eduit New mudariam 573 / 274 com o Preço SIAA.
- **Agora:** `_atualizar_pos_canais_core` devolve também `iguais` (item que casou e já estava com o valor) e `nao_encontrados` ("curso (duração)" sem preço na planilha). As duas telas mostram "Fechou. N atualizados, M já iguais à planilha." e a lista do que não casou.
- **Cuidado aprendido:** não chamar a prévia do Wix (`/api/preview_wix*_pos_canais`) em produção para diagnóstico: ela lê todos os itens do Wix dentro do request e, em 02/12, deixou o painel sem responder até o reinício. Para investigar, ler o Wix localmente com Python 3.14 (o `.pyc` de `atualizar_preco_app` só carrega nele).
- **Testes:** `tests/test_site_eduit_pos.py::test_core_wix_pos_conta_iguais_e_nao_encontrados` (roda com Python 3.14, como os outros de `atualizar_preco_app`) e `PrecosBwipo.test.tsx`.

### 2026-12-02 — Site eduit.com.br também na Pós (preços dos cursos)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a Pós da tela de preços não tinha o site www.eduit.com.br, que a Graduação já tinha.
- **Banco do site (`site_anhanguera`):** 280 cursos `tipo = 'pos'` e 350 ofertas, uma por duração (`curso_ofertas.chave` = "Curso - 6 Meses", `duracao` = "6 Meses"). O site mostra `cursos.preco` e `cursos.duracao`.
- **Regra (`services/site_eduit_precos.py`):** `planejar_pos` casa cada oferta por `cursos.titulo` + meses da oferta (`meses_oferta`: pela `duracao`, ou pelo fim da chave quando a duração vem suja, ex. "R$ 170"). O preço vai para `curso_ofertas.valor`; `cursos.preco` só muda pela oferta da duração que o curso mostra (`preco_curso`). Gravação na mesma transação de `aplicar` (que agora só grava `cursos.preco` quando `preco_curso` não é falso; a Graduação não muda).
- **Índice de preço (`routes/atualizar_preco_app.py`, `_eduit_pos_preco_de`):** o mesmo dos sites Wix de Pós (`_build_wix_pos_canal_index` + `_pos_price_lookup`: nome exato, canônico e aproximado), **sem** o fallback "duração única" dos Wix: no eduit.com.br a duração aparece ao lado do preço, e oferta de 12 meses não pode levar preço de 6.
- **Rotas:** `GET /api/listar_campos_site_eduit_pos` (um campo, `valor`) e `POST /api/atualizar_site_eduit_pos_canais` (`file` + `mapping`, mesmo formato das rotas Wix de Pós). Resposta: `atualizados`, `iguais`, `linhas`, `sem_preco` (oferta cuja duração/curso não está na planilha) e `sem_duracao`.
- **Telas:** "eduit.com.br" entra nos sites da Pós na antiga (`_bpPosSites`, select `bp-pos-site`) e no front novo (`SITES_POS`); o log mostra cada troca, o que ficou fora da planilha e oferta sem duração legível.
- **Conferido com dados reais (só leitura, planilha de 02/12, Preço SIAA):** 100 ofertas trocam (29 mudam também `cursos.preco`), 2 iguais, 247 fora da planilha (243 de 12 meses: o site ainda mostra 12 meses para a maioria dos cursos, e a planilha traz 6 e 9) e 1 oferta com chave "#N/D".
- **Não muda:** Graduação no eduit.com.br, sites Wix, CRM e IA.
- **Testes:** `tests/test_site_eduit_pos.py` (os dois testes de rota só rodam com Python 3.14, como os outros de `atualizar_preco_app`) e `frontend/src/paginas/PrecosBwipo.test.tsx` ("Pós no eduit.com.br").

### 2026-12-02 — Atualizar Preço não migra: IA da Pós e Educação Corporativa vão para a Preços dos cursos
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o usuário notou que Atualizar Preço (`atualizar_preco`) e Preços dos cursos (`precos_bwipo`) fazem quase a mesma coisa, e a Preços dos cursos é a que se usa hoje.
- **Comparação (chamadas das duas telas na master):** as duas fazem os sites por canal (Graduação e Pós) e a IA da Graduação; só a Preços dos cursos faz o Bwipo, o histórico, as duplicatas e o site Eduit. Só a Atualizar Preço faz a **IA da Pós** (Supabase + Salesbot), a **Educação Corporativa** (Supabase), o **Kommo** e os **sites sem canal** (`atualizar_wix`, `wix2`, `wix3`, `wix3_pos`).
- **Regra (escolhida pelo usuário, que confirmou que IA da Pós e Educação Corporativa continuam em uso):** a tela Atualizar Preço **não** é migrada para o `/app/`. A IA da Pós e a Educação Corporativa entram como seções novas em `/app/precos_bwipo`, com as mesmas rotas, confirmações, validações e mensagens da antiga. Kommo (o comercial saiu do Kommo) e sites sem canal (substituídos pela versão por canal) não vão. Na troca final, a Atualizar Preço sai do menu.
- **Não muda:** nenhuma rota de `routes/atualizar_preco_app.py` (a Preços dos cursos usa várias); a tela antiga continua no menu antigo até a troca final; a permissão `atualizar_preco` continua liberando as rotas de preço (`_exige_pagina("atualizar_preco", "precos_bwipo")`).
- **Plano:** linha da Atualizar Preço na tabela da seção 2 de `docs/superpowers/plans/2026-12-02-fases-finais-front-novo.md`.

### 2026-12-02 — Inscrição no front novo (`/app/inscricao`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Inscrição (`templates/partials/_inscricao.html` + `static/js/inscricao.js`, página `inscricao`) com os mesmos números, filtros, mensagens e a única escrita (percentual de afiliados). Nenhuma rota Python muda e nenhuma rota nova foi criada. Fora do escopo: `inscricao_regua.js`/`_inscricao_automatica.html` (Inscrição Automática, outra frente) e `leads_inscricao`.
- **Tela nova (`frontend/src/paginas/Inscricao.tsx`, `lazy` em `telas.tsx`):**
  - **Quem vê o quê:** a antiga não diferencia papéis; a página `inscricao` segue só a permissão do servidor (`exige_pagina`). A página já estava fora do menu (`RETIRADAS_DO_MENU` em `menu.ts`): continua acessível pelo endereço para quem tem a permissão.
  - **Quando cada chamada acontece (igual à antiga):** ao abrir, `GET /api/inscricao?view=home&from=<hoje-7>&to=<hoje>` (datas em UTC, como `toISOString`) e `GET /api/inscricao/afiliados` (uma vez). Depois, `GET /api/inscricao` a cada **Aplicar** (mesmo repetido), Erros, clique num código de erro, clique no cartão de afiliados, Voltar (Home), × do filtro e Anterior/Próximo; `limit=200&offset=N` só em `errors`/`afiliados`, `error_code` só em `errors`, `q` só em `search`. Sem polling; Salvar não relê nada.
  - **Escrita (única):** `PATCH /api/inscricao/afiliados` com `{valor}` (inteiro 0 a 100, `parseInt`), sem confirmação (a antiga não tinha), só por clique, botão desligado enquanto envia, sem `signal`. Fora de 0 a 100 ou vazio: "Informe um valor entre 0 e 100" e nada é enviado. Barra e campo andam juntos. Sucesso vai para o aviso flutuante ("Salvo ✓"); erro fica na tela ("Erro: <texto do servidor>").
  - **Aplicar:** com 8 dígitos ou mais no campo CPF/telefone vai para a busca (`view=search&q=`); texto com menos de 8 dígitos mostra o aviso e não chama; vazio volta à home. Datas dos campos entram em Aplicar e nas trocas de visão; a paginação usa as datas da última consulta.
  - Textos da antiga mantidos (vazios, "Falha ao carregar", "Erro de rede: ... Verifique sua conexão e tente novamente.", chips Erros/Filtro/Nesta página/Limit/Offset). Links do lead só se a URL for http(s). Nada via `innerHTML`.
- **Diferenças de propósito:**
  - erro de leitura dos afiliados continua "Erro ao carregar", mas agora como alerta visível; o aviso de erro da consulta tem botão de fechar como o banner antigo;
  - o aviso "Salvo ✓" sumia do texto em 4 s; agora é o Toast (4 s);
  - visual novo (cartões, selos, barras em variáveis CSS, rótulos em sentença normal; sem repetir o título nem o cabeçalho "Monitoramento em tempo real");
  - enquanto carrega, o resultado anterior some (a antiga o mantinha sob a sobreposição); uma consulta que falha não deixa o selo de visão antigo na tela.
- **Pontos estranhos da antiga mantidos:**
  - a data "inicial" do período aparece **um dia antes** em fuso atrás do UTC (o servidor manda `T00:00:00.000Z` e a tela formata no fuso do navegador);
  - o botão "Erros" só existe na home; nas outras visões aparece "Voltar (Home)"; Aplicar a partir de Erros/Afiliados volta à home (ou busca);
  - "Próximo" fica ativo quando a página veio cheia (`rows >= limit`), mesmo sem mais linhas;
  - o código "Sem código" é enviado como filtro literal (é como o servidor agrupa os erros sem código);
  - a busca ignora as datas (o servidor não filtra por período em `search`), embora a tela as envie.
- **Menu antigo:** continua na tela antiga até a aprovação (`TELAS_APROVADAS` e `_sidebar.html` não mudam; `// 02/12: aguarda aprovação`). Teste `test_inscricao_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Testes:** `paginas/Inscricao.test.tsx` (12): abertura (uma leitura de cada, parâmetros, números, link), afiliados lidos, Aplicar com datas e repetição, busca (8 dígitos, menos de 8, Enter, Voltar), Erros com paginação, filtro por código e ×, visão de afiliados, erro de leitura na tela e fechar, falha nos afiliados, salvar (validação, PATCH com o corpo, nada relido, erro), vazios.

### 2026-12-02 — Configurações no front novo (`/app/config`), com a edição das regras da régua
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Configurações (`templates/partials/_config.html` + `static/js/config.js`), com as abas Ciclos, Turmas, Usuários e Régua, com os mesmos dados, confirmações, validações, corpos e mensagens. **A edição das regras da régua saiu da Inteligência antiga** (`static/js/intelligence.js`: `_loadCommRules`, `_showRuleModal`, `_saveCommRule`, `_deleteCommRule`, `_toggleRuleEnabled`, que a entrada da Inteligência deixou para esta tela) **e veio para a aba Régua daqui**. A tela Inteligência já migrada não mudou. Nenhuma rota Python muda e nenhuma rota nova foi criada: a lista de páginas do editor de permissões já vem no `all_pages` do `GET /api/users`.
- **Tela nova (`frontend/src/paginas/Configuracoes.tsx` + `paginas/configuracoes/`: `Periodos.tsx` (Ciclos e Turmas), `Usuarios.tsx`, `EditorPermissoes.tsx`, `permissoes.ts` (rótulos, grupos e presets), `Regua.tsx`, `Janela.tsx`):**
  - **Quem vê o quê:** a página `config` segue a permissão do menu (`/api/me`). A aba **Usuários só aparece para admin** (`nav.is_admin`, como o `nav_is_admin` do Jinja) e `/api/users` nunca é chamado por não-admin; Ciclos, Turmas e Régua aparecem para quem tem a página. O servidor continua conferindo tudo (`exige_pagina("config")` nas escritas de ciclos/turmas; admin em `/api/users`).
  - **Quando cada aba lê (igual à antiga):** ao abrir, `GET /api/ciclos` e `GET /api/turmas` (uma vez cada); ao **clicar** numa aba, só a rota dela (inclusive Ciclos e Turmas, que relêem); Usuários (`GET /api/users`) e Régua (`GET /api/comm/rules`) só leem no clique. Depois de cada escrita relê só a lista da aba. Sem atualização periódica (a antiga não tinha).
  - **Escritas, todas só por clique, com o corpo da antiga (nenhum campo a mais ou a menos), botão travado enquanto envia e sem `signal`:**
    - Ciclos: `POST /api/ciclos/seed {ano}` ("Gerar ciclos padrão", sem confirmação; ano vazio = 2026), `POST /api/ciclos {nivel, nome, dt_inicio, dt_fim}`, `PUT /api/ciclos/<id> {nivel, nome, dt_inicio, dt_fim}` (nível da aba aberta, nome sem espaços nas pontas), `DELETE /api/ciclos/<id>` com `confirm("Excluir este ciclo?")`. Turmas: o mesmo em `/api/turmas`, com `ano` no corpo (no Salvar da linha vem dos 4 primeiros dígitos do início, ou 2026; no novo vem do campo) e `confirm("Excluir esta turma?")`. "Preencha todos os campos" se faltar nome, início ou fim (não chama a API).
    - Usuários: `POST /api/users {username, password, role, pages, kommo_user_id, email_cruzeiro, categoria}`; `PUT /api/users/<id> {username, role, pages, kommo_user_id, email_cruzeiro, categoria}` + `password` só se digitada; `DELETE /api/users/<id>` com `confirm('Excluir o usuário "<nome>"?')`; `POST /api/users/<id>/entrar-como` (sem corpo) com `confirm('Entrar como "<nome>"? Você verá o painel como esta pessoa até clicar em "Voltar para o admin".')`, depois vai para o `redirect` devolvido (ou `/`); `POST /api/users/import-kommo` (sem corpo e sem confirmação, como a antiga). `pages` é a lista das caixas **que aparecem na tela, na ordem da tela** (páginas do usuário sem caixa não vão, como na antiga). Cancelar, X, Esc e clique fora fecham a janela sem gravar.
    - Régua: `POST /api/comm/rules` e `PUT /api/comm/rules/<id>` com `{name, description, audience, trigger_type, trigger_days, channel, escalation_channel, escalation_after_days, message_template, cooldown_days, max_per_week, priority, enabled}` (textos aparados; mesmos padrões da antiga: dias do gatilho 7, cooldown 3, máx. por semana 2, prioridade 0, escalação `null`); ligar/desligar `PUT /api/comm/rules/<id>` com a regra inteira (como veio da lista) e `enabled` trocado, sem confirmação; `DELETE` com `confirm("Excluir esta regra permanentemente?")`. Validações: "Nome é obrigatório" e "Template é obrigatório".
  - **Editor de permissões:** mesmos grupos e ordem, "Marcar tudo", "Limpar seleção", marcar o grupo, o Disparador WhatsApp com as abas individuais recolhíveis (abre se alguma estiver marcada), "Inclui" do Vocacional, grupo "Outras" para páginas sem grupo e os 7 presets de categoria (substituem as marcadas e avisam "Preset "X" aplicado (N páginas marcadas)."; sem categoria: "Selecione uma categoria antes de aplicar o preset."). Nível administrador esconde as caixas.
  - HTML sem `innerHTML`/`dangerouslySetInnerHTML`; nomes, e-mails e regras vindos do servidor são texto.
- **Diferenças de propósito:**
  - erro (leitura ou gravação) aparece na tela, com o texto do servidor; a antiga ignorava em silêncio os erros de ciclos/turmas. Sucesso vai para o aviso flutuante (Toast); a antiga não avisava ao salvar/excluir ciclo, turma, regra nem ao editar usuário: agora há "Usuário atualizado" e "Regra criada./salva./ativada./desativada./excluída.";
  - validações que a antiga mostrava como aviso amarelo (`toast(..., 'warning')`) ficam como texto de erro na tela ou na janela;
  - enquanto uma gravação roda, os botões de gravar da aba ficam desligados (a antiga permitia clique duplo);
  - 403 mostra o aviso padrão do front novo ("Você não tem permissão para esta tela.");
  - a linha de ciclo/turma só reinicia os campos quando o servidor muda aquela linha (a antiga reconstruía a tabela inteira e perdia as edições não salvas das outras linhas);
  - o ícone do canal na régua usa ícones do menu novo; modais, tabelas e cores seguem o visual novo (variáveis CSS, rótulos em sentença normal, sem repetir o título);
  - "Entrar como": o "Voltar para o admin" continua na faixa do painel antigo (`_entrar_como.html`); a tela nova só troca de usuário e vai para o `redirect`.
- **Pontos estranhos da antiga mantidos:**
  - **ligar/desligar a regra: a antiga mandava só `{enabled}`**, mas `PUT /api/comm/rules/<id>` regrava todas as colunas com `b.get(...)`: sem `name` o `UPDATE` grava `NULL` (erro 500 com `name NOT NULL`) e o resto volta ao padrão. **Corrigido só na tela nova, sem mexer na rota:** o botão manda a regra inteira que veio do `GET /api/comm/rules` com `enabled` trocado (revisão do Opus). A antiga continua com o defeito até a troca do menu;
  - o formulário de Novo usuário abre com **todas as páginas marcadas**; o nível administrador só esconde as caixas e o corpo continua levando as marcadas (o servidor troca por todas as páginas para admin);
  - ao trocar o nível para administrador na edição, todas as caixas ficam marcadas (e continuam marcadas se voltar para outro nível);
  - "Preset" na janela de um administrador só avisa (as caixas estão travadas);
  - Kommo user ID usa `parseInt` (`12abc` vira 12); a senha do Novo usuário não é aparada; só e-mail vira o login;
  - Ciclos e Turmas relêem a cada clique na própria aba; `loadSchedules`/`loadLogFiles` do mesmo JS antigo pertencem às telas Agendamento e Logs (já migradas) e não têm elementos nesta tela, por isso não entraram;
  - rótulos, grupos e presets (`PAGE_LABELS`, `PAGE_GROUPS_CONFIG`, `CATEGORY_PRESETS`) são cópia do JS antigo: página nova precisa ser acrescentada em `paginas/configuracoes/permissoes.ts` (senão aparece em "Outras", com o nome técnico).
- **Menu antigo:** continua na tela antiga até a aprovação (`TELAS_APROVADAS` e `_sidebar.html` não mudam; `// 02/12: aguarda aprovação`). Teste `test_config_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Testes:** `paginas/Configuracoes.test.tsx` (40: rota e quantidade de leituras de cada aba; salvar, excluir, gerar e adicionar de ciclos e turmas com o corpo exato e a confirmação; criar, editar e apagar usuário com o corpo exato, `pages` na ordem da tela, senha só quando digitada, admin, presets, marcar tudo e por grupo, entrar como, importar do Kommo, cancelar e Esc sem chamada, erros na janela e na tela; régua: criar, editar, ligar/desligar, apagar, validações e erros; não-admin sem a aba Usuários e sem `/api/users`; sem a página `config` nada é lido) e `paginas/configuracoes/permissoes.test.ts` (4: ordem, "Outras", Disparador, presets).

### 2026-12-02 — Distribuição Consultor no front novo (`/app/dist_consultor`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Distribuição Consultor (`templates/partials/_dist_consultor.html` + `static/js/dist_consultor.js`, 1.668 linhas) para o front novo, com os mesmos números, filtros e regras de quem vê o quê. Nenhuma rota Python muda e nenhuma rota nova foi criada (`routes/comercial_rgm.py`); a permissão segue como está (página `dist_consultor` no menu; `kommo-sync-lead` aceita `comercial_rgm`, `bwipo_comercial` ou `dist_consultor`).
- **Tela nova (`frontend/src/paginas/DistConsultor.tsx` + `paginas/dist-consultor/`: `calculo.ts` com as contas, `Graficos.tsx`, `Modais.tsx`):**
  - **Quem vê o quê:** `GET /api/dist-consultor/me` uma vez ao abrir. Admin vê tudo e escolhe o consultor; os demais têm o filtro travado no próprio nome (a tela filtra também as linhas do n8n por esse nome; o servidor ignora o `consultor` do pedido e força o do login). "Atualizar lead" só aparece para admin.
  - **Quando cada chamada acontece (igual à antiga):** ao abrir e em "Atualizar" (depois do `/me`): POST no webhook do n8n (`start_date`, `end_date`; se não vier 2xx, GET no mesmo endereço) e, só se o webhook respondeu, em paralelo `fechadas-periodo`, `matriculas-por-origem` e `total-kommo` do período, sem `consultor`. Ao escolher um consultor no filtro (ou para quem não é admin, logo depois de carregar): `matriculas-por-origem` daquele consultor, com `_ts` e limite de 20 s, uma vez por consulta. Só por clique: cartão do consultor (`detalhe-consultor`), "Ver lista" (`sem-origem`, com o consultor do filtro) e "Atualizar lead". O card "Total de leads" abre Kommo × n8n com o que já foi carregado, sem chamada. Os atalhos de período só trocam as datas (não consultam). Sem atualização automática (a antiga também não tinha). Tela lazy (leva o chart.js).
  - **Escrita (única):** "Atualizar lead" (admin) `POST /api/comercial-rgm/kommo-sync-lead` com `{lead_id}` (ID tem prioridade, `parseInt`) ou `{rgm}` (só dígitos, 8); sem confirmação (a antiga não tinha); só por clique, botão desligado enquanto envia, sem `signal`. Mensagens da antiga: "ID do lead inválido.", "Informe o ID do lead ou um RGM com 8 dígitos.", "Buscando lead no Kommo e atualizando a base...", 409 com `lead_ids` mostra os botões "Lead #N" (cada um grava com `{lead_id}`), erro do servidor na tela; sucesso no aviso flutuante ("OK — Lead #N · RGM: x · pipeline · status. Recarregando dashboard...") e recarrega tudo como o "Atualizar".
  - **Números:** leads e média do topo vêm do `total-kommo` quando não há filtro (média = total ÷ dias do período digitado agora); matrículas por consultor, por origem ou do `fechadas-periodo`, conforme o filtro; conversão = vendas do n8n ÷ leads do n8n. Linhas de resumo do n8n (sem `dia`) são ignoradas; "Kamilly" e "Kamily" são o mesmo consultor.
  - **Gráficos** (barras por consultor, pizza por origem, barras empilhadas por dia e origem; só aparece com dias): cores `--grafico-*` do tema e legenda com `labels.color` lido do tema (no escuro ficava ilegível).
- **Diferenças de propósito:**
  - a antiga entrava em **laço de pedidos** em `matriculas-por-origem?consultor=` quando o consultor não tinha matrícula (lista vazia) ou o pedido falhava (cada `render()` pedia de novo). A nova pede **uma vez** por consultor e por consulta; lista vazia mostra a tabela só com os leads, e o erro aparece na tabela ("Erro ao carregar matrículas por origem: …");
  - a trava "resposta maior que o total do consultor" (ignora o agregado geral devolvido no lugar do individual) antes deixava a tabela em "Carregando…" para sempre; agora mostra "A resposta trouxe mais matrículas do que o total do consultor e foi ignorada." (texto novo). A exceção da Kamily vale também na tabela (a antiga a descartava ali e pedia de novo);
  - o link de leads do Kommo usa o endereço fixo `https://admamoeduitcombr.kommo.com` como as outras telas (a antiga lia `KOMMO_WEB_URL` do servidor via Jinja; se o ambiente usar outro endereço, o link da tela nova difere);
  - sucesso do "Atualizar lead" no aviso flutuante (na antiga ficava na caixa do painel); o painel só aparece depois do `/me` responder (a antiga o mostrava por instantes antes);
  - rótulos em sentença normal ("Total de leads", "Taxa de conversão"…), sem o título da tela e sem emoji nos avisos; HTML sem `innerHTML` (nomes e origens vindos do n8n/Kommo são texto);
  - a tela guarda os resultados só enquanto aberta (a antiga mantinha o DOM): ao voltar, consulta de novo.
- **Pontos estranhos da antiga mantidos:**
  - se o `/me` falhar, vale "não admin sem nome": sem filtro no n8n (o Python continua forçando o ACL do login);
  - o webhook do n8n é chamado direto do navegador (sem rota do Flask); se falhar, o Python **nem é chamado**, e os números do Python da consulta anterior continuam na tela (só as linhas do n8n zeram);
  - falha de rede em qualquer dos três pedidos do Python derruba os três (só vai ao console); resposta não-2xx ou `ok: false` de um deles é ignorada;
  - datas lidas dos campos **na hora** do clique (cartão, "Ver lista", consultor) e da média; mudar a data sem "Atualizar" faz esses pedidos usarem as datas novas;
  - o modal "Total de leads" usa `https://eduitbr.kommo.com` (outro endereço que o resto da tela);
  - "Ver lista" filtra por responsável no cliente, e "Sem origem preenchida" só mostra matrículas da semana (lead criado dentro do período, `periodo` ≠ `fora_periodo`);
  - não confirma o "Atualizar lead" e aceita ID como `12abc` (`parseInt`).
- **Menu antigo:** continua na tela antiga até a aprovação (`TELAS_APROVADAS` e `_sidebar.html` não mudam; `// 02/12: aguarda aprovação`).
- **Testes:** `paginas/DistConsultor.test.tsx` (26: leitura do formato do n8n e do resumo; abrir com uma chamada de cada rota e os números; gráficos com cores do tema; filtro de consultor com pedido único, sem laço com lista vazia e com erro na tela; filtro de origem sem chamada; atalhos de período e "Atualizar"; webhook com POST→GET e erro sem Python; retorno sem linhas; modais de total, detalhe e "Ver lista" (com consultor); visão de consultor travado e `/me` falho; "Atualizar lead": validações, corpo `{lead_id}` e `{rgm}`, sem envio duplo, 409, erro do servidor, Fechar) e `tests/test_front_novo.py::test_dist_consultor_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-02 — Subir Blog no front novo (`/app/subir_blog`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Subir Blog (`templates/partials/_subir_blog.html`, 2.050 linhas com o JS inline) para o front novo, com os mesmos dados, confirmações, validações, corpos e mensagens. Nenhuma rota Python muda (`routes/blog_posts.py`); a permissão segue `can_access_subir_blog` (admin ou página `subir_blog`), conferida pelo servidor em todas as rotas.
- **Tela nova (`frontend/src/paginas/SubirBlog.tsx` + `paginas/subir-blog/`):**
  - **Lê só ao abrir** (e depois de gravar): `GET /api/blog/posts` (publicados + as categorias, que entram uma vez só) e `GET /api/blog/scheduled`. Sem atualização periódica (a antiga também não tinha). Tela lazy (pedaço `SubirBlog` à parte).
  - **Escreve só por clique**, com o mesmo corpo da antiga (`title, summary, content, category, tags, date, read_time, image, is_featured, author_name, author_role`): Publicar agora `POST /api/blog/posts`; Salvar alterações `PUT /api/blog/posts/<id>` (id com `encodeURIComponent`); programado + Publicar agora `POST /api/blog/scheduled/<id>/publish` com o formulário; Agendar `POST /api/blog/scheduled` e Salvar agendamento `PUT /api/blog/scheduled/<id>` (corpo + `date` do dia escolhido + `scheduled_at` `AAAA-MM-DDTHH:MM`); apagar `DELETE` em cada um; capa `POST /api/blog/upload-image` (multipart, campo `file`). Nenhuma escrita leva `signal`.
  - **Confirmações como na antiga:** só apagar pergunta (`Apagar o post "<id>"?` / `Apagar o post programado #<n>?`, "Essa ação não pode ser desfeita."); publicar, salvar, agendar e apagar rascunho **não** perguntam (a janela "Quando publicar?" é o passo do agendamento; Cancelar não grava). O link do editor usa `prompt("URL do link:")`.
  - **Validações do cliente iguais:** "Escolha a data e a hora.", "O horário precisa ser no futuro." (dentro da janela), "Nada para salvar no rascunho.", "Use um link que comece com http://, https:// ou mailto:."; link do Google Imagens (`/imgres?imgurl=`) vira o link direto, prévia só para `https://...(jpg|jpeg|png|webp|gif)`. O resto (título, resumo, categoria, tags, imagem https) é validado pelo servidor e o erro aparece na tela.
  - **Mensagens:** erro e andamento ("Carregando post...") na tela (caixa acima do formulário; erro do agendamento dentro da janela); sucesso no aviso flutuante (Toast). Textos iguais aos da antiga ("Post publicado! Slug: …", "Post atualizado: … (destaque)", "Post apagado: …", "Post programado apagado.", "Post programado para …", "Agendamento atualizado. Publica em …", "Rascunho salvo neste navegador.", "Rascunho retomado.", "Erro ao publicar/salvar/apagar/carregar…", "Erro no upload: …").
  - **Editor de texto** (`subir-blog/editor.ts` + `EditorBlog.tsx`): porta do editor da antiga (`contenteditable` fora do React): negrito/itálico/sublinhado, H1/H2, tópicos, lista numerada, citação, link, A− / A+, histórico próprio de desfazer/refazer (200 passos), Enter/sair de lista, atalhos (Ctrl+Z/Y/K/B/I/U, Ctrl+Alt+1/2, Ctrl+Shift+7/8, Ctrl+[ e ]), colar limpo (só P, DIV, BR, B, STRONG, I, EM, U, H1–H3, UL, OL, LI, BLOCKQUOTE, A e SPAN de tamanho; sem imagem/estilo/script; link limpo como o `sbCleanHref`), junção de parágrafos vazios ao enviar. Contagem de palavras e tempo de leitura automático (~200 palavras/min, até o usuário editar o campo).
  - **Rascunhos neste navegador:** mesmas chaves e mesmo formato do `localStorage` (`sb_blog_autosave_v1`, `sb_blog_drafts_v1`, até 20): dá para retomar na tela nova um rascunho feito na antiga e vice-versa. Salvamento automático 800 ms depois de digitar; oferta "Retomar/Descartar" ao abrir; Salvar rascunho, Rascunhos (retomar/apagar), Limpar.
  - **Capa:** clicar ou soltar uma imagem em qualquer ponto da tela (listener no `document` enquanto a tela está aberta), envio para `/api/blog/upload-image`, URL volta para o campo com prévia.
- **HTML sem `innerHTML`/`dangerouslySetInnerHTML` (pré-visualização):** a antiga não tem pré-visualização do HTML do post (só da capa), então não há nada a renderizar fora do editor. O conteúdo entra no editor por `nosDeHtml` (DOMParser, que não executa nada; depois remove `script, style, iframe, object, embed, link, meta, base, frame, frameset, applet, noscript, template`, atributos `on*` e URLs `javascript:`/`vbscript:`/`data:text/html`; só então traz os nós para a página) e sai por `htmlDe` (serializador próprio com o escape do navegador). A antiga fazia `editor.innerHTML = conteudo` cru, então um post do servidor com `<img onerror>` executava; a nova não executa. Atributos e marcas fora dessa lista continuam como estavam (um post antigo com imagem ou tabela não perde nada ao ser editado).
- **Diferenças de propósito:**
  - sucesso vai para o aviso flutuante; na antiga, depois de publicar/agendar a mensagem de sucesso era escondida na hora pelo `sbLimpar()` (o usuário via só o formulário zerado);
  - enquanto uma gravação (publicar, salvar, agendar, apagar) está em andamento, Publicar, Agendar e os ícones de editar/apagar da lista ficam desligados (a antiga só desligava o Publicar); dois envios de capa ao mesmo tempo não acontecem (o segundo é ignorado);
  - 403 mostra o aviso padrão do front novo ("Você não tem permissão para esta tela.") em vez do "Sem permissão" do servidor;
  - painel de programados mostra "Carregando..." antes da resposta (a antiga mostrava "Nenhum post programado." até chegar);
  - o formulário não sobrevive a sair da tela (a antiga mantinha o DOM): ao sair com salvamento automático pendente a tela grava o rascunho na hora, e ao voltar oferece "Retomar";
  - conteúdo do servidor/rascunho passa pela limpeza acima antes de entrar no editor;
  - os botões da barra do editor são `<button aria-pressed>`, as etiquetas de tag são botões (a antiga usava `<span onclick>`), e o visual segue o tema novo (cores só por variáveis).
- **Pontos estranhos da antiga mantidos:**
  - publicar/salvar/agendar **não pedem confirmação**; só apagar pergunta;
  - apagar rascunho não pergunta;
  - o Limpar (e Cancelar edição) **não volta** a categoria principal ao padrão (o `<select>` não é tocado);
  - clicar numa etiqueta de tag não dispara o salvamento automático (só o próximo campo digitado);
  - retomar rascunho/autosave **não restaura** a data original do post nem o horário agendado (não estão no formato do rascunho): um post publicado retomado de rascunho vai com a data de hoje no PUT;
  - o slug mostrado ao editar é `<id> (não muda)`, mas digitar no título troca o texto para o slug do título novo (o id real nunca muda);
  - a data do post novo é sempre a de hoje (local do navegador); no PUT a data original é preservada;
  - `is_featured` nunca é marcado pela tela: novo post vai `false`, edição devolve o valor que veio do servidor (o servidor tira o destaque dos outros);
  - o tempo de leitura automático só vale até o usuário editar o campo (aí "trava" até o Limpar);
  - lista de publicados e de programados relidas depois de qualquer gravação (publicar/agendar relê as duas; apagar programado relê só a dele);
  - tamanho da fonte em passos fixos (12 a 36 px) com `span[data-sb-size]`.
- **Menu antigo:** continua na tela antiga até a aprovação (`TELAS_APROVADAS` e `_sidebar.html` não mudam; `// 02/12: aguarda aprovação`).
- **Testes:** `paginas/SubirBlog.test.tsx` (33: listas e contagens, erro e 403 nas listas, slug/palavras/tempo, painéis recolhíveis; publicar com corpo exato, erro, sem envio duplo, destaque; link do Google Imagens; editar publicado com PUT exato, id com barra codificado, erro ao carregar, cancelar edição; apagar com cancelar sem chamada, confirmar com texto exato, apagar o que está em edição, erro ao apagar, apagar programado; programado: Publicar agora com corpo exato, Agendar com validações/cancelar/POST exato/erro na janela, Salvar agendamento com PUT; capa por arquivo, erro e soltar na tela; rascunhos: salvar, listar/retomar/apagar, oferta ao abrir, autosave em 800 ms, rascunho some ao publicar; conteúdo com script/`onerror` não executa; barra: negrito, link, lista on/off, desfazer) e `paginas/subir-blog/regras.test.ts` (12). `tests/test_front_novo.py::test_subir_blog_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-02 — Preços no CRM: a subida não apaga mais a grade curricular do curso
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a grade curricular sumiu de boa parte dos cursos de Graduação. Às 10h24 de 02/12, a subida de preços de Graduação regravou 113 cursos e apagou a grade de todos.
- **Causa:** `_apply_prices`/`_apply_prices_pos` montavam o PUT a partir de `_list_products()`. A lista do CRM traz o `courseConfig` só com nível, modalidade, semestre e grau, sem grade e sem cotas. O PUT de `/api/products/:id` regrava o curso inteiro, e `gradeUrl` nulo apaga a grade.
- **Regra:** antes de cada PUT, `_detalhe_produto` lê o produto inteiro (`GET /api/products/:id`). A grade (`gradeUrl`, `gradeFileName`, `gradeMime`) e as cotas que já estão no curso voltam iguais. Sem o detalhe, o produto não sobe e entra como erro no resultado. Na Pós, `classes` e `organizationId` ficam fora do `course`, porque `classes` no PUT apaga e recria as turmas.
- **Efeito nas cotas da Graduação:** antes, como a lista não tinha cotas, a Graduação subia só as cotas escolhidas na tela. Agora as cotas que já estão no curso ficam, e as escolhidas são atualizadas ou somadas (o que o código e os testes já previam).
- **Não muda:** criação de produto novo, sites e IA.
- **Testes:** `tests/test_bwipo_precos_grade.py`. Os testes de preço existentes já montam o produto completo e trocam `_detalhe_produto` pelo próprio produto.

### 2026-12-02 — Plano: manutenção do backend e Fase 5 (backend em TypeScript) registradas
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o usuário perguntou pela Fase 5 (backend) e pediu para acrescentá-la ao plano.
- **O que mudou:** `docs/superpowers/plans/2026-12-02-fases-finais-front-novo.md` ganhou a seção 5 (manutenção do backend sem reescrever: rota lenta `/api/comercial-rgm/data` com opções A/B, `--workers 2`, checagem de admin no resolver conflito do Bwipo, bug do `"null"` no lote de inadimplentes, segredos) e a seção 6 (Fase 5: só se as medições mostrarem gargalo no Python; até 02/12 o gargalo medido é entrega/consulta, não a linguagem; reavaliar depois da troca final, serviço por serviço, decisão do arquiteto).
- **Não muda:** nenhum código.

### 2026-12-02 — Preços dos cursos no front novo: atualizada com as mudanças da tela antiga
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** a branch `feat/front-precos-bwipo` ficou para trás; trazer para `/app/precos_bwipo` o que mudou na tela antiga desde `57d398d` (commits 9ed1a56 "Preço SIAA sem cota" e 9afc4fb "nome do produto pós" em `precos_bwipo.js`, `_precos_bwipo.html` e `routes/bwipo_precos.py`). Rotas e permissão não mudam; nenhuma chamada nova, nenhum polling novo (o da Pós segue a cada 2 s, parando ao sair).
- **Trazido da antiga:**
  - **Sem cota (Graduação):** caixa "Sem cota (só o Preço SIAA)" no bloco "Cotas de todos os cursos" (só depois de ler a planilha). Marcada, o "Aplicar no CRM" usa a confirmação própria, manda `canais=[]`, `por_curso={}` e `sem_cota=1`, e não exige cota escolhida. As cotas ficam esmaecidas. "Só gravar histórico" ignora a caixa (mesmos `canais` e `por_curso` de antes, sem `sem_cota`). Sem a caixa marcada o corpo é o de antes, sem a chave.
  - **Sem cota (Pós):** mesma caixa ao lado das cotas da Pós; marcada, desliga as cotas, a confirmação lista "nenhuma (só o PREÇO SIAA; as cotas do CRM ficam como estão)" e o corpo leva `canais=[]` e `sem_cota=1` (também em "Testar em 1 produto", junto de `so_sku`).
  - **Nome do produto da Pós:** a leitura registra no log quantos produtos terão o nome corrigido pela coluna CURSOS, com exemplos (`renomear`, `renomear_exemplos`); no acompanhamento da subida, o produto renomeado aparece como `atualizado; nome: "antes" → "depois"`.
  - **Tipos:** `resumo.sem_cota`, `renomear`, `renomear_exemplos`, `nome` e `nome_antes`.
- **Revisão:** comparei rotas, confirmações, validações, chamadas, erros na tela e ausência de `innerHTML` com a antiga atual. Nada a corrigir além do que veio da antiga.
- **Testes:** `PrecosBwipo.test.tsx` ganhou 7 (caixa só após a planilha; Graduação sem cota com corpo exato e log; cancelar não grava e sem cota não bloqueia; histórico ignora a caixa; corpo sem a chave quando desmarcada; Pós sem cota e "Testar em 1 produto" com corpo exato, cancelar sem gravar; renomeação no log). Os testes existentes não mudaram.
- **Não muda:** `TELAS_APROVADAS` e o menu antigo (`// aguarda aprovação`).

### 2026-11-28 — Fase 4: Preços dos cursos / Bwipo no front novo (`/app/precos_bwipo`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a tela de preços (`_precos_bwipo.html` + `precos_bwipo.js`) para o front novo, com os mesmos dados, corpos, confirmações e mensagens. Nenhuma rota Python muda (`routes/bwipo_precos.py`, `routes/atualizar_preco_app.py`).
- **Tela nova (`frontend/src/paginas/PrecosBwipo.tsx` + `paginas/precos-bwipo/`):**
  - **leitura automática só do painel:** `GET /api/bwipo-precos/painel` ao abrir (sem `?canal`, o servidor usa o Balcão Estratégico), ao trocar a cota do histórico (`?canal=`) e depois de Aplicar/Só gravar histórico, sempre com `?canal=<cota do seletor>` (a do usuário ou a padrão, como o `bpPainel` lia `sel.value`). Enquanto a cota nova carrega, os indicadores ficam em "—" e o histórico em "Carregando…" (sem mostrar os números da cota anterior com o rótulo da nova). Indicadores (mais barato, mais caro, igual), histórico com cota, filtro, busca e ordenação no navegador (`regras.ts`, mesmas contas do `bpFiltrar`);
  - **Graduação** (`Graduacao.tsx`): planilha → `POST /preview`; cotas sugeridas (Estratégico e Mar Aberto) removíveis, + para todos e + só num curso (mesmo `canais`/`por_curso` no `POST /aplicar`); Aplicar no CRM e Só gravar histórico; sites (Cruzeiro, Eduit-ead, Eduit New, eduit.com.br) com canal do site; Atualizar a IA (`/api/atualizar_grad_canal` e depois `/api/atualizar_salesbot_canal`, a segunda roda mesmo se a primeira der erro HTTP ou responder 200 com corpo que não é JSON, que vale `{}` como no `res.json().catch(() => ({}))`); Preço SIAA (`__SIAA__`) no site e na IA; resumo da planilha (`resumoPlanilha`, cópia do `bpInsights`) e lista de cursos com busca;
  - **Pós** (`Pos.tsx`): `POST /pos/preview`, cotas marcadas, Testar em 1 produto (`so_sku`) e Aplicar Pós no CRM com o acompanhamento do job a cada 2 s (`?desde=`), que para ao sair da tela (AbortController só nas consultas de acompanhamento: nenhuma escrita leva `signal`, então sair da tela não cancela um POST já enviado); cada planilha de Pós lida volta os campos do site ao padrão (todos marcados, Mix desmarcado), mesmo com o cache por site; sites da Pós com os campos de `/api/listar_campos_wix*_pos` (Mix desmarcado) e `mapping` campo × canal;
  - **Duplicatas** (`Duplicatas.tsx`): Procurar só no clique; Apagar com a mesma confirmação, `{"ids": [...]}` em texto (como o `value` dos checkboxes antigos) e nova procura depois;
  - **Log** igual ao `bpLog` (hora, alvo, texto, ok/erro/info); situação da Graduação e nota da Pós como na antiga.
  - **Escritas:** todas só por clique, com o mesmo `confirm`, mesmo corpo e mesmas mensagens; os botões do bloco ficam desligados durante a execução (Graduação e Pós separados, como `_bpBotoes`/`_bpPosBotoes`).
  - **403 numa ação:** o log e a situação mostram o aviso padrão do front novo ("Você não tem permissão para esta tela.", do `api()`), não o texto do servidor.
  - **Carga:** a tela entra com `lazy` em `telas.tsx` (pedaço `PrecosBwipo` à parte, ~39 kB).
  - **Quem vê:** não há modo admin; o servidor libera admin ou quem tem a página `precos_bwipo` (as rotas de site e IA aceitam `atualizar_preco` ou `precos_bwipo`). Usuário comum com a página vê a mesma tela.
- **Diferenças de propósito:**
  - escolher outra planilha (Graduação ou Pós) apaga a leitura anterior até a nova chegar; se a nova falhar, nada fica liberado (a antiga mantinha a leitura velha com o arquivo novo, e na Pós deixava os botões travados);
  - os seletores de arquivo ficam desligados enquanto o bloco grava;
  - os campos dos sites da Pós são lidos uma vez por site (cache do TanStack; a antiga relia a cada planilha), mas as marcas voltam ao padrão a cada planilha, como na antiga;
  - erro do painel aparece no histórico (a antiga ignorava); erro ao ler os campos da Pós aparece no lugar dos campos; erro de rede vira mensagem na situação/log (a antiga deixava "Lendo…" parado);
  - o menu de cotas abre logo abaixo do + e fecha com Esc ou clique fora; cores por variáveis do tema (verde/vermelho do log, selos Criar/Pular/Atualizar);
  - o subtítulo fica numa linha discreta (o título está na barra de cima).
- **Não reproduzido:** nada da tela antiga ficou de fora.
- **Menu antigo:** o item continua na tela antiga até o usuário aprovar (`TELAS_APROVADAS` segue só `page_views`).
- **Testes:** `paginas/PrecosBwipo.test.tsx` (47: inclui IA com 200 não-JSON, campos da Pós ao padrão após outra planilha, POST da Pós sem `signal`, troca de cota sem dados antigos e releitura com `?canal=` depois de gravar; painel e histórico com URLs exatas, ordenação/filtro/busca, vazio, erro, 403, usuário comum, sem a página; preview, cotas e menu, cursos, resumo com os números da antiga; Aplicar/histórico com corpo `FormData` exato, cancelar, sem cota, erro e botões desligados; sites e eduit com SIAA; IA → Salesbot e IA com erro; Pós com preview, job em 2 s com `desde`, teste em 1 produto, 409, perda do acompanhamento, sair da tela, site da Pós; duplicatas com procurar, apagar, cancelar, vazio e erro). A espera do acompanhamento passa por `precos-bwipo/relogio.ts`, trocado nos testes. `MinhaPerformance.test.tsx`: a primeira abertura espera até 5 s (o pacote lazy passava de 1 s com a suíte inteira em paralelo; asserções iguais). `tests/test_front_novo.py::test_precos_bwipo_migrado_mas_menu_antigo_ainda_na_tela_antiga`. Total no vitest: 337.

### 2026-12-02 — Conexão SIAA no front novo: atualizada com as mudanças da tela antiga
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** a branch `feat/front-conexao-siaa` ficou para trás; trazer para `/app/conexao_siaa` o que mudou na tela antiga desde `57d398d` (commits 74623b4, d871f46, 7075b00 em `conexao_siaa.js`, `_conexao_siaa.html` e `routes/conexao_siaa.py`). Servidor, rotas e permissão (`SO_ADMIN`) não mudam; a tela nova não chama nada a mais.
- **Trazido da antiga:**
  - **Inscrições na renovação:** `MODULOS_RENOVACAO` passa a ter os três módulos; `MODULOS_PADRAO` (Acadêmico e Financeiro) é o que vale para execução antiga sem `modulos_solicitados`. A tabela "Resultado por módulo" mostra Inscrições só se a execução a tem; o histórico de renovações ganhou a coluna Inscrições (traço quando não há) e 10 colunas; "Renovar agora" e "Liberar nova tentativa" aceitam `inscricoes` nos alvos e no corpo (`modulos`). Rótulo novo da etapa `coleta_inscricoes`.
  - **Funções habilitadas** (`status.funcoes`): três linhas (Repetição automática, Espaçamento de pings em falhas, Renovação automática de Inscrições) com Ativada/Desativada; sem o campo, "Não informado", nunca "Desativada".
  - **Visão por módulo** (`episodio.modulos_visao`): tabela Módulo, Situação, Última falha, Próxima (tentativa de login e verificação/ping), Tentativas; sem o campo (API antiga), continua a tabela de `modulos_estado`. Linha "Tentativas automáticas no episódio" a partir de `episodio.repeticao`.
  - **Textos:** motivos `aguardando_repeticao`, `confirmando_recuperacao`, `orcamento_esgotado`; erros de login (`tela_desconhecida`, `desafio_expirado`, `transacao_invalida`, `credencial_rejeitada`, `conta_bloqueada`, `codigo_rejeitado`, `solicitacao_negada`); bloqueio `orcamento_esgotado`.
  - **Padrões de página:** histórico de renovações abre com 10 por vez (era 25) e o de verificações com 25 (era 50), como o HTML da antiga.
- **Revisão:** comparei rotas, confirmações, validações, polling (5 leituras a cada 30 s, parado ao sair), erros na tela e ausência de `innerHTML` com a antiga atual. Nada a corrigir além do que veio da antiga.
- **Testes:** `ConexaoSiaa.test.tsx` passou de 40 para 50 (10 novos: funções com e sem o campo, visão por módulo com URLs/textos, repetição ativa e desativada, queda para a tabela antiga, coluna e linha de Inscrições, Renovar agora com Inscrições com cancelar sem gravar e corpo exato, Liberar só Inscrições, motivo novo). Os limites padrão (25 e 10) entraram nas URLs exatas dos testes existentes.
- **Não muda:** `TELAS_APROVADAS` e o menu antigo; a tela só aparece em `/app/conexao_siaa` (`// aguarda aprovação`).

### 2026-11-28 — Fase 4: Conexão SIAA no front novo (`/app/conexao_siaa`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a Conexão SIAA (só admin; `_conexao_siaa.html` + `conexao_siaa.js`) para o front novo, com os mesmos dados, regras, confirmações e mensagens. `routes/conexao_siaa.py` não muda (a tela usa as mesmas 12 rotas `/api/conexao-siaa/*` que a antiga chamava).
- **Tela nova (`frontend/src/paginas/ConexaoSiaa.tsx` + `paginas/conexao-siaa/`, carregada sob demanda em `telas.tsx`):**
  - **leitura:** status (módulos Acadêmico/Financeiro/Inscrições, worker, agenda, pausa, chamadas fora da agenda), incidentes e avisos, status da renovação, histórico de renovações (`limite` 25, "Carregar mais" com `antes`) e histórico de verificações (`modulo`, `limite` 50, "Carregar mais"). Rótulos e contas (duração, intervalo, situação por módulo sem inventar falha, resultado parcial, alvos) copiados para `conexao-siaa/formato.ts`, com teste;
  - **polling:** as mesmas 5 leituras a cada 30 s (`POLL_MS`, o `CS_POLL_MS` da antiga), parado com a aba escondida (padrão do TanStack) e ao sair da tela. Lista que recebeu "Carregar mais" sai do polling (como `paginou`). O polling nunca escreve;
  - **Atualizar:** relê só as 5 consultas desta tela, cada uma pela chave exata; os dois históricos voltam à 1ª página;
  - **escritas (só por clique, com o mesmo `confirm()` e as mesmas mensagens):** pausa manual (`POST /pausa-manual {ativa, motivo, versao}`), agenda (`PUT /agenda`, mesma validação, mesmo corpo, proposta 5–8 só gravada no Aleatório, aviso de versão alterada com "Recarregar a agenda"), renovação: ativar/desativar (`PUT /renovacao/config`), suspender/retomar (`POST /renovacao/suspensao`), Renovar agora (`POST /renovacao/solicitar` com `pedido_id` de 32 hex, `confirmacao: "substituir_sessoes"` e os `modulos` mostrados na confirmação; reaproveita o `pedido_id` por até 2 min quando a resposta foi ambígua — rede, 502, 504; 200 × 201 com as mensagens da antiga) e liberar nova tentativa (`POST /renovacao/liberar`). 409 traduzido pelo código como na antiga, e os dados relidos;
  - **diagnóstico:** `GET /diagnostico?periodo=` só por clique, baixa o JSON com o nome do `Content-Disposition`.
  - **Credenciais:** a tela antiga não tem campos de usuário/senha do SIAA (ficam na session-api); a nova também não.
- **`api.ts`:** ganhou `apiResposta()` (mesmas regras de 401/403/erro do `api()`, que passou a usá-la), para as escritas que precisam do status (200 × 201, 409) e para o download do diagnóstico.
- **Respostas fora do formato (como o `csFetch`):** erro sem JSON, ou 200 com corpo que não é JSON, mostra "Resposta inesperada do painel."; sem resposta, "Sem conexão com o painel.". Só o "Atualizado há…" anda de 1 em 1 s (componente `Frescor`, isolado para não re-renderizar as tabelas); os outros "há …" andam a cada releitura, como na antiga. As escritas da renovação têm trava síncrona contra clique duplo.
- **Estilo:** `estilo.css` ganhou `.selo[data-tom]`, `.caixa-aviso[data-tom]` e `.controle-perigo`, só com variáveis de cor (temas claro e escuro).
- **Quem vê o quê:** a página é `SO_ADMIN`; a tela confere `me.role === "admin"` e, se não for, mostra o aviso de permissão sem chamar nenhuma rota `/api/conexao-siaa/*`.
- **Diferenças de propósito:**
  - o título "Conexão SIAA" não se repete (a barra de cima já mostra); a explicação curta fica como dica ao lado do Atualizar;
  - mensagens da pausa manual ficam no próprio cartão (na antiga, o aviso de 409 ia para o alerta geral e era apagado logo em seguida pela releitura do status);
  - erro do histórico de verificações aparece no próprio cartão (a antiga usava o alerta geral do topo); erro do histórico de renovações aparece na tabela (a antiga não mostrava nada);
  - falha de uma releitura automática: o status mantém os cartões e mostra a caixa de erro no topo mesmo com dados (como o alerta da antiga); incidentes trocam a linha de informação pela mensagem; os dois históricos mantêm as linhas e só mostram o erro quando não há dados;
  - dias da semana em bloco segmentado, selos e caixas no visual novo.
- **Não reproduzido:** nada da tela antiga ficou de fora.
- **Menu antigo:** o item continua na tela antiga até o usuário aprovar (`TELAS_APROVADAS` segue só `page_views`).
- **Testes:** `paginas/ConexaoSiaa.test.tsx` (40: respostas sem JSON na leitura, na escrita, em 200 e no diagnóstico, clique duplo no Renovar agora, carga com as 5 URLs exatas e nenhuma escrita, cartões e avisos por módulo, inscrições manual, worker/agenda/pausa, título não repetido, erro 502, 403, modo comum sem chamadas, Atualizar, polling de 30 s com pausa do histórico paginado e parada ao desmontar, pausa com confirmação/corpo/409, agenda com corpo exato/validações/aleatório/personalizado/409/versão alterada, renovação com confirmações e corpos exatos, 201 × 200, 409, `pedido_id` reaproveitado após 504, Renovar desligado com execução ativa, liberar, históricos com URLs exatas e vazio/erro, incidentes, diagnóstico e as regras de `formato.ts`), `api.test.ts` (`apiResposta`) e `tests/test_front_novo.py::test_conexao_siaa_migrada_mas_menu_antigo_ainda_na_tela_antiga`. No Windows, a suíte inteira em paralelo tem tropeços de tempo (findBy de 1 s) já existentes em Inadimplência, Minha Performance, Bwipo e Repasse; com `--no-file-parallelism` passam todos.

### 2026-12-01 — Fase 4: Inteligência no front novo (`/app/intelligence`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `intelligence` (`_intelligence.html` + `intelligence.js`). A edição das regras da régua (`_loadCommRules`, `_showRuleModal`... no mesmo JS) é da tela de Configurações e **não** entrou aqui.
- **Mesmas rotas e permissão `intelligence` (o 403 vira o aviso do front):** `GET /api/upload/info`, `/api/snapshots/compare?tipo&periodo`, `/api/snapshots/crossref?tipo_a=matriculados&tipo_b=...` (inadimplentes, acesso_ava, sem_rematricula, concluintes e, para os alertas, inadimplentes com `nivel=Graduação` e `Pós-Graduação`), `/api/engagement/scores?per_page=1[&nivel]`, `/api/comm/log?limit=30&channel=` e `/api/comm/queue?limit=100`. Gravam: `POST /api/engagement/recalculate` ("Recalcular") e `POST /api/comm/evaluate` ("Avaliar Régua"), sem corpo e sem confirmação, como a antiga. Exportações CSV por link `GET` em nova aba. Sem polling.
- **Menos chamadas que a antiga:** crossref 6 em vez de 9 (os alertas reaproveitam os cartões) e escores 1 vez em vez de 2 (cartões e gráfico usavam a mesma rota). Ao abrir são 11 chamadas.
- **Regras mantidas (em `paginas/intelligence/calculo.ts`):** alertas de inadimplência por graduação e pós (gravidade alta acima de 20%, média acima de 10%); o alerta geral só vale se não há pós com inadimplentes e não há graduação; "sem registro no AVA" alta acima de 30%, média acima de 15%; "constam como sem rematrícula" é sempre alta; Pendentes/Enviados/Falhas contam só as 100 mais recentes da fila; preview da mensagem cortado em 80 caracteres; percentuais com ponto decimal (`toFixed`).
- **Pontos estranhos mantidos:** "Total Enviados" é das últimas 100 da fila, não do histórico; "Avaliar Régua" roda em segundo plano e recarrega só o log 3 s depois; o canal desconhecido aparece como E-mail.
- **Diferenças de propósito:** trocar tipo ou período refaz só a comparação (a antiga recarregava tudo); "Atualizar" recarrega tudo; erro de cada bloco aparece no próprio bloco (a antiga engolia erro de escores, log e dos cruzamentos dos alertas, e mostrava "Sem dados"); alertas de Recalcular/Avaliar com erro ou aviso ficam na tela, sucesso vai para o toast; "Recalcular" fica desabilitado enquanto roda; rosca com cores e legenda do tema (legível no escuro); texto do servidor sempre como texto; log e fila não ficam em cache depois de sair da tela.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Intelligence.test.tsx` (21) e `test_intelligence_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Consulta SIAA no front novo (`/app/siaa_consulta`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `siaa_consulta` (`_siaa_consulta.html`, JS dentro do próprio partial). Só admin (`navegacao.SO_ADMIN`; a rota também exige).
- **Mesma rota (só leitura):** `GET /api/siaa/aluno/<rgm>` (última captura guardada) e `GET /api/siaa/aluno/<rgm>?refresh=1` (consulta o SIAA ao vivo, pode levar ~60 s), só pelo botão "Consultar SIAA agora". Ao abrir não chama nada; uma chamada por clique (Buscar/Enter ou botão). RGM validado antes: 5 a 15 dígitos.
- **Dado do aluno:** fica só no estado da tela. Não vai para o cache de consultas, storage, log, URL nem toast, e some ao sair. Texto do servidor sempre como texto (a antiga escapava por `innerHTML`).
- **Regras mantidas (em `paginas/siaa-consulta/calculo.ts`):** referência do título `AASMM/CC` (semestre 2 soma 6 ao mês); lista ordenada pela referência (sem referência vai para o fim); buckets de pagamento das mensalidades (até dia 10 inclui pagamento antecipado e o mês seguinte até dia 10 com "sem atraso"; 11 a 25; resto); "Vencidos" abre sozinho só se há título e `tem === true`.
- **Pontos estranhos mantidos:** o selo "SIAA ONLINE" aparece em cima e no rodapé; o botão "Consultar SIAA agora" só aparece depois da primeira resposta que não seja erro; "Pagos" sempre mostra os 3 buckets, mesmo zerados; a consulta ao vivo não pede confirmação.
- **Diferenças de propósito:** botões desabilitados e resposta velha ignorada enquanto consulta (a antiga deixava clicar de novo e disparar outra consulta ao SIAA); quando o servidor "preserva" a captura (SIAA em manutenção), a mensagem dele aparece (a antiga ignorava); erro do servidor na tela, sem `console.error`; as sanfonas voltam ao padrão a cada nova consulta (a antiga mantinha a classe aberta).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/SiaaConsulta.test.tsx` (12) e `test_siaa_consulta_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-02 — Inscrição automática: "Matriculado" também no vestibular
- **Modelo usado:** Claude Opus 5.5.
- **Problema:** a loja pulou de inscrito para matriculado entre duas consultas e o painel ficou em "Abriu a prova, aguardando nota".
- **Tela:** `ui/prova.ts` mostra "Matriculado" (código 5) e os outros estados finais com o nome da loja.
- **Testes:** `ui/prova.test.ts`.

### 2026-12-02 — Inscrição automática: teste de leitura do boletim do ENEM
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** testar a leitura da foto sem criar inscrição.
- **Proxy:** `GET orq/regua/boletim-teste` para operar; `POST` só admin. Roda em segundo plano (a leitura passa dos 60 s do proxy).
- **Tela:** Régua → Regras, no cartão "Envio das mensagens" (`TesteBoletim.tsx`), só com negócio no bloqueio. Só lê: não inscreve e não grava.
- **Follow-ups (mesmo PR):** chave liga/desliga visível, "Na hora" no lugar de 0 horas, explicação de cada tema, busca e prévia do modelo (`EscolherModelo.tsx`).
- **Testes:** `TesteBoletim.test.tsx` e `tests/test_inscricao_auto.py`.

### 2026-12-02 — Inscrição automática: aba Follow-ups na Régua
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** follow-ups em aba própria, com controle de quando sai cada mensagem e várias mensagens por tema.
- **Tela:** Régua → Follow-ups (`regua/Followups.tsx`, contas em `regua/passos.ts`): temas por forma, passos ao aluno e ao atendente, tempo, hora marcada, modelo da Meta sem variável, ligar, testar, limite por dia e agenda. Substitui `CartaoFollowups`.
- **Rotas:** as mesmas (`PUT orq/regua`, `POST orq/regua/testar`, `GET orq/acompanhamento`).
- **Testes:** `regua/Followups.test.tsx`.

### 2026-12-02 — Inscrição automática: envio das mensagens da régua pelo serviço
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o serviço decide as mensagens; o CRM só dispara e registra. Testar cada mensagem num negócio de teste.
- **Proxy:** `GET orq/regua/envios` para operar; `POST orq/regua/(testar|reenviar|bloqueio)` só admin.
- **Tela:** Régua → Regras: cartão "Envio das mensagens" (`CartaoEnvio.tsx`): modo (Pelo CRM, Sombra, Direto), bloqueio por negócio (fechado por padrão: só o negócio definido recebe; liberar todos pede confirmação), chave por mensagem, "Testar no negócio" (prévia com o final do telefone, depois confirmação) e últimos envios. Some com serviço antigo.
- **Testes:** `CartaoEnvio.test.tsx` e `tests/test_inscricao_auto.py`.

### 2026-12-02 — Front novo: plano das fases finais e setup global dos testes do front
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** registrar o que falta migrar e o escopo das próximas fases, para qualquer máquina continuar; e acabar com os timeouts intermitentes dos testes do front.
- **Plano:** `docs/superpowers/plans/2026-12-02-fases-finais-front-novo.md` (o que falta, por fase e por uso; regras de migração; troca final do painel inteiro; pendências que não são migração). Regra do usuário: migrar **todas** as telas antes de trocar o menu, e trocar tudo de uma vez.
- **Testes do front:** `frontend/src/teste-setup.ts` (em `test.setupFiles` do `vite.config.ts`) define `configure({ asyncUtilTimeout: 5000 })`: com a suíte em paralelo o jsdom fica lento e o 1 s padrão do `findBy*`/`waitFor` estourava sem motivo. Saiu o `{ timeout: 5000 }` avulso do `Dashboard.test.tsx`; `Inadimplencia.test.tsx` passa a esperar os dados finais do gráfico antes de capturar (era uma corrida).
- **Não muda:** nenhuma tela, rota ou regra; menu antigo intacto.

### 2026-12-01 — Preços da Pós: o nome do produto no CRM vem da coluna CURSOS (acento e maiúsculas)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** os produtos de Pós estavam no CRM sem acento e em caixa alta (ex.: "ADMINISTRACAO DE RECURSOS HUMANOS"). A subida de Pós mandava de volta o nome que já estava no CRM, então nunca corrigia.
- **Regra (escolhida pelo usuário: "cada palavra"):** `nome_curso_pos` monta o nome a partir de CURSOS: maiúscula no começo de cada palavra; conectivos minúsculos (`_CONECTIVOS_POS`: a, o, de, da, do, e, em, na, no, com, para, por…); siglas em maiúsculas (`_SIGLAS_POS`: MBA, TEA, IA, BI, ESG, EJA, TED, CDO, CIO, DPO…; `_SIGLAS_POS_ESCRITA`: IoT, DevOps). Palavra depois de " - " volta a ser a primeira. Ex.: "Mba Em Chief Data Officer (Cdo)" → "MBA em Chief Data Officer (CDO)".
- **Troca só a parte do curso:** `nome_produto_pos` compara o nome do CRM com CURSOS sem acento e sem caixa. Igual → nome novo; começa pelo curso → nome novo + o resto que já estava no CRM; diferente → não mexe.
- **Onde vale:** `_apply_prices_pos` (com e sem cota, inclusive "Testar em 1 produto"). O resultado leva `nome`/`nome_antes` quando trocou, e a prévia (`/pos/preview`) devolve `renomear` e até 5 exemplos, que a tela mostra no log antes de subir.
- **Não muda:** Graduação, sites e IA. Sigla nova que aparecer na planilha precisa entrar em `_SIGLAS_POS`.
- **Testes:** `tests/test_bwipo_precos_nome_pos.py`. Os nomes de produto dos testes de Pós existentes passaram a usar o nome já corrigido.

### 2026-12-01 — Assistente IA: login OAuth no MCP do Bwipo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** ligar o assistente ao MCP do Bwipo (`https://mcp.bwipo.com/mcp`), que recusa token de API (401) e só aceita login OAuth.
- **Regra:** nova autenticação `oauth` nas integrações MCP (`ai_service/app/mcp/oauth.py`, migration `003_oauth`). Só admin conecta, pelo botão "Conectar com o CRM" na aba Integrações MCP. Descoberta RFC 9728/8414, registro dinâmico RFC 7591 como cliente público, PKCE S256, `resource`, `state` de uso único no Redis (10 min) e conferência do `iss`. Acesso e renovação ficam cifrados com `AI_CREDENTIALS_KEY` e nunca saem do servidor (a API só mostra conectado/por quem/quando). Renova 60 s antes de vencer ou ao receber 401, uma vez, com trava no Redis; renovação recusada vira erro "Reconectar".
- **Conta usada:** uma conta do comercial que enxergue todos os negócios; cada consultor continua limitado pelo filtro `por_dono` das ferramentas. Os escopos do Bwipo são todos de leitura.
- **O que não muda:** token fixo (Bearer/cabeçalho) continua valendo para outros MCPs; comunicação com cliente segue bloqueada sempre; o retorno (`GET /ai/api/integracoes/oauth/retorno`) não usa o token do painel, só o `state`.
- **Testes:** `ai_service/tests/test_oauth.py` (servidor de autorização e MCP simulados), `Integracoes.test.tsx` e `Gestao.test.tsx`.

### 2026-12-01 — Fase 4: Premiações Internas (gestor) no front novo (`/app/premiacoes_internas`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `premiacoes_internas` (`_premiacoes_internas.html` + `premiacoes_internas.js`), o lado do gestor. A decisão do aprovador já estava em `aprovacao_premiacoes`; a nova reaproveita `mesRotulo` dela.
- **Mesmas rotas:** `GET /api/premiacoes-internas/lotes?mes&setor&status&q` (mês atual já preenchido ao abrir; busca com 350 ms de atraso), `GET .../lotes/<id>`, `POST .../lotes`, `PUT .../lotes/<id>`, `DELETE .../lotes/<id>` (só rascunho), `POST .../lotes/<id>/enviar` e `GET .../usuarios-disponiveis` (uma vez ao abrir a tela; se falhar, o combobox fica vazio). Sem polling. Permissões e validações continuam no Flask (gestor comum só vê os lotes dele, admin vê todos; auto-decisão e estados inválidos voltam 403/409); a tela só repassa a mensagem, inclusive a lista `detalhes` de validação.
- **Regras mantidas:** editável só em `rascunho` e `ajuste_solicitado`; fora disso abre em leitura, com o aviso "não pode ser editado" e sem botões de gravar; ao digitar o nome de um usuário da lista, vincula `app_user_id`, email e sugere o cargo (a categoria do usuário) se estiver vazio; nome fora da lista fica sem vínculo e com aviso; "Auto-premiação" preenche com o gestor logado (`/api/me`); o setor do lote vale para colaboradores sem setor; enviar pede confirmação, cria o lote antes se ainda não existe e manda o corpo com `save_before_submit: true`; excluir pede confirmação.
- **Pontos estranhos mantidos:** a coluna "Colaboradores" da lista mostra sempre "—" (a API da lista não traz a contagem); desmarcar Auto-premiação não limpa o que foi preenchido; o `PUT`/`POST` mandam `app_user_id` nulo para nome sem vínculo, e o servidor aceita; o cargo sugerido não é trocado se o gestor já digitou outro.
- **Diferenças de propósito:** erros do servidor (salvar, enviar, carregar o lote) ficam dentro do modal e o modal não fecha (a antiga usava toast, e fechava ao falhar ao carregar o lote); sucesso vai para o toast; os botões ficam desabilitados enquanto grava (a antiga permitia clique duplo e criaria dois lotes); se o envio falha depois de criar o lote, o próximo clique reaproveita o lote criado (como a antiga, que guardava o id); excluir com erro mostra o texto na tela; o valor do colaborador é guardado como texto enquanto se digita e convertido para número ao gravar.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/PremiacoesInternas.test.tsx` (19) e `test_premiacoes_internas_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Campanhas Meta no front novo (`/app/meta-campaigns`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `meta-campaigns` (Campaign Performance; `_meta_campaigns.html` + `meta_campaigns.js`). A chave tem hífen e é a mesma em `helpers.ALL_PAGES`, `navegacao.py`, `titulos.ts` e `TELAS_NOVAS` (entre aspas); o regex de `_telas_novas()` em `tests/test_front_novo.py` passou a aceitar chave entre aspas.
- **Mesmas rotas (só leitura):** `GET /api/meta/campaigns?from&to`, `/api/google/campaigns?from&to` e `/api/sem-campanha/leads?from&to`. Origem "Todos" chama as três juntas; "Apenas Meta/Google/Sem Campanha" chama só a escolhida. Consulta ao abrir (hoje a hoje), ao trocar origem ou data, nos atalhos (Hoje, 7 dias, Mês) e em "Atualizar". Sem polling. Formato, campanha e busca filtram na tela, sem chamar a API.
- **Regras mantidas (em `paginas/campanhas-meta/calculo.ts`):** campanhas com o mesmo `utm_campaign` são somadas; total = novos + ganhos + perdidos (leads criados no período); conversão = matrículas / leads para campanhas Google, ganhos / total para as demais; a pizza de Total não inclui Sem Campanha (as de Ganhos e Perdidos incluem; os cartões somam todas as origens); o gráfico de origens só existe com "Todos" e 2 ou mais origens com dados e só desenha com o bloco aberto; o card Vendas Google soma só as campanhas visíveis e só existe com os insights do Google; status por origem ("sem dados" não é erro, "coletando origem de N contatos" vem do `pendentes`).
- **Pontos estranhos mantidos:** percentuais com ponto decimal (`toFixed`, ex.: "13.9%") ao lado de números com vírgula nos insights; os filtros de formato e campanha voltam para "Todos" a cada nova carga (as listas são refeitas); o tipo "OTHER" só aparece quando o nome da campanha está vazio (qualquer outro nome sem palavra-chave é IMAGE); o bloco "Detalhe por campanha" começa recolhido.
- **Diferenças de propósito:** erro de uma origem aparece na tela (linha de alerta "Meta: mensagem do servidor"; a antiga só mostrava "erro" na linha de status e o resto no console) e as outras origens seguem; 403 mostra a mensagem do front; o ícone do formato na tabela saiu (fica o texto do tipo); a tabela some enquanto carrega, como a antiga, mas os cartões mantêm os números anteriores; cores das pizzas e barras vêm do tema (claro e escuro).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/CampanhasMeta.test.tsx` (17) e `test_meta_campaigns_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: IA Comercial no front novo (`/app/ia_comercial`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `ia_comercial` (`_ia_comercial.html` + `ia_comercial.js` + a tabela de preços de `openai_pricing.js`).
- **Sem rota do Flask:** como a antiga, o navegador lê direto o Supabase (REST, tabela `mensagens_ia`, mesma chave anônima pública que já ia na página antiga e já está em `Captacao.tsx`): `select=...&created_at=gte.<ini>T00:00:00&created_at=lte.<fim>T23:59:59.999&order=created_at.desc&limit=500`. Uma consulta ao abrir, uma por troca de atalho (Hoje, 7, 15, 30 dias) ou de data, e uma no "Atualizar". Sem polling.
- **Regras mantidas (em `paginas/ia-comercial/calculo.ts`):** custo em reais = tokens de entrada e saída × preço do modelo (US$ por milhão) × 5,5, somando orquestrador, reescrita de query, embeddings e tools auxiliares (modelo fora da tabela custa zero); janela de 500 mensagens; erros agrupados pela primeira linha com números e `EX-...` trocados (top 5 grupos), banner só com erros das últimas 24h; tópicos e tools contam `tool_calls` como lista ou como `{calls: [...]}`; acima de 14 dias o gráfico agrupa em blocos de `ceil(dias/14)` dias.
- **Pontos estranhos mantidos:** o câmbio e os preços são fixos no código (atualizar a tabela quando a OpenAI mudar); a "janela" é de 500 linhas mais recentes (o total de mensagens para nesse número); "Tópicos" no centro da rosca conta tópicos distintos, não chamadas; o `tool_calls` com nome desconhecido aparece com o nome cru.
- **Diferenças de propósito:** erro do Supabase fica na tela e zera os números (a antiga usava toast); trocar a data durante uma consulta agora vale a última (a antiga ignorava cliques enquanto carregava); "hoje" e os atalhos usam a data local (a antiga usava `toISOString`, que vira o dia seguinte depois das 21h no Brasil); corrigido o plural "mensagems" da antiga; cores das séries, rosca e barras vêm das variáveis do tema (`--grafico-N`), com legenda própria; o modal de execução fecha também com Esc.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/IaComercial.test.tsx` (14) e `test_ia_comercial_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Meus Atendimentos no front novo (`/app/meus_atendimentos`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `meus_atendimentos` (`_meus_atendimentos.html` + `meus_atendimentos.js`), a home do acadêmico.
- **Mesmas rotas:** `GET /api/meus-atendimentos/me` (uma vez; se falhar, vale "não admin"), `GET /api/meus-atendimentos?start&end&topN=5[&consultor]` do período e, em paralelo, do período anterior de mesmo tamanho (se o anterior falhar, é ignorado). Roda ao abrir, nos atalhos (7, 15, 30 dias), em "Aplicar" e ao trocar o consultor (espera 180 ms, só admin e supervisor acadêmico). Sem polling, como a antiga. Rotas Python não mudaram; o servidor segue forçando o consultor de quem não é admin.
- **Regras mantidas (em `paginas/meus-atendimentos/calculo.ts`):** nomes unificados (`FB_CANON`, ex.: "felipe" vira "Felipe Guimarães"); nota de produtividade = volume por dia contra 15 (peso 0,4) + tempo de resposta (10 até 5 min, zera em 30 min; peso 0,3) + nota média (0,3), com pesos renormalizados; "dia" = hoje se o período inclui hoje (0 se não há ponto), senão o último ponto da série; o gráfico preenche com zero os dias sem dado; o erro do servidor usa `hint` antes de `error`.
- **Pontos estranhos mantidos:** números com ponto decimal (`toFixed`, ex.: "8.50", "+12.5%"); o atalho de período continua marcado depois de "Aplicar" com outras datas; o rótulo do card ainda diz "Total de atendimentos do mês" mas soma o período e compara com o "período anterior"; a faixa de feedback só aparece se o n8n mandar algum texto.
- **Diferenças de propósito:** o período anterior agora termina na véspera do início também em BRT (a antiga lia `new Date("AAAA-MM-DD")` em UTC e recuava um dia a mais no fuso do Brasil); erro de carga fica na tela; cores do tema no gráfico e na legenda; o gradiente de fundo do gráfico saiu.
- **Dashboard:** o acadêmico com a página `meus_atendimentos` agora é levado a `/app/meus_atendimentos` (mesma regra: categoria Acadêmico e página no `/api/me`; sem a página, atalhos). Os testes de menu, busca e casca, que usavam Meus Atendimentos como exemplo de tela antiga, passaram a usar Distribuição Comercial.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/MeusAtendimentos.test.tsx` (12), o teste do Dashboard ajustado e `test_meus_atendimentos_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Sync Comercial no front novo (`/app/kommo_sync`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `kommo_sync` (`_kommo_sync.html` + `kommo_sync.js`).
- **Mesmas rotas:** `GET /api/kommo/funnel-live` (`?force=1` só no "Atualizar Live"), `/api/kommo/status`, `/leads-by-stage`, `/recent-changes?hours=`, `POST /api/kommo/sync` `{mode}` (Full Sync com a mesma confirmação), `GET /api/kommo/task/<id>` a cada 1,5 s só enquanto a tarefa roda (único polling, igual à antiga; para ao terminar, dar erro, cancelar ou sair) e `POST /api/kommo/sync/cancel` `{task_id}`. Rotas Python não mudaram.
- **Tela nova:** `frontend/src/paginas/KommoSync.tsx`, `lazy`, em `TELAS_NOVAS`. Reaproveita `EtapasDestaque` e `VisualFunil` do Dashboard e um gráfico de barras com cores do tema (`kommo-sync/GraficoAtividade.tsx`).
- **Pontos estranhos mantidos:** o funil não faz polling de "aquecendo" (a antiga também não; fica a mensagem e o usuário clica em Atualizar Live); o status das entidades usa `success`/`error` (o Bwipo usa `completed`); "Ganhos" conta `status_id = 142` no período; o sync concluído recarrega também o funil.
- **Diferenças de propósito:** trocar o período refaz só as mudanças recentes (a antiga refazia tudo, funil incluso); erros do servidor (funil, status, tarefa, iniciar, cancelar) ficam na tela (a antiga mandava o funil e o carregamento para o console) e o sucesso vai para o toast; a barra de progresso some ao terminar e o erro da tarefa aparece como alerta.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/KommoSync.test.tsx` (12) e `test_kommo_sync_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Captação Externa no front novo (`/app/captacao`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `captacao` (`_captacao.html` + `captacao.js`).
- **Mesmas chamadas:** ao abrir, uma consulta por tabela de cursos no Supabase (`cursos_salesbot_nome` e `cursos_salesbot_pos_nome`, `select=content&order=content.asc`, chave anônima pública que já ia na página antiga; falha = curso livre). Ao finalizar, o mesmo corpo vai em paralelo para `POST /api/captacao/lead` (Flask, sem `exige_pagina`, como antes) e para o webhook n8n `leads_captacao_externa`; basta uma das duas dar certo. Sem polling.
- **Regras mantidas:** só o ensino médio é validado no front (e ano, se "Sim"); nome e contato são `required`; máscara do celular; Pós esconde grau/ingresso/Semipresencial e manda ingresso "Pós-Graduação"; campos vazios vão como `---`; modo Candidato manda `tipo=candidato` e `promotor=---`. O grau escolhido continua sendo enviado se o usuário trocar para Pós depois (a antiga também só escondia o campo).
- **Tela nova:** `frontend/src/paginas/Captacao.tsx`, `lazy`, em `TELAS_NOVAS`. Usuário vem do `/api/me` (a antiga lia `body.dataset.username`).
- **Diferenças de propósito:** erro de validação e de envio ficam na tela (a antiga usava `alert`; o erro do Flask é anexado à mensagem); o resumo atualiza também ao escolher o ingresso (a antiga não atualizava); sucesso vai para o toast do painel.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Captacao.test.tsx` (13) e `test_captacao_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Distribuição no front novo (`/app/distribuicao`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `distribuicao` (`_distribuicao.html` + `distribuicao.js`; o resto do arquivo JS é de upload e já está no `Update`).
- **Mesmas chamadas:** `GET /api/distribuicao` e o webhook n8n `marco_email` com `{action:"get_dist_email"}` (se falhar, ninguém marcado, como antes). Salvar: `POST /api/distribuicao` (lista de `{id,status,almoco,final_expediente,pausa,volume,tipo_atendimento}`) e, em paralelo, `{action:"set_dist_email", params:{items:[{dist_id,responsavel,distribuir_email}]}}`. Sem polling. O servidor segue exigindo a página só no POST.
- **Pontos estranhos mantidos:** o salvamento envia só as linhas visíveis no filtro de tipo (a antiga lia o DOM); os cartões contam a lista inteira, sem o filtro; o salvar não pede confirmação; se o Flask grava e o n8n de e-mail falha, aparece erro e a lista não recarrega.
- **Tela nova:** `frontend/src/paginas/Distribuicao.tsx`, `lazy`, em `TELAS_NOVAS`. Cores do tema.
- **Diferenças de propósito:** o que foi digitado agora sobrevive a trocar filtro ou ordem (a antiga relia a lista e perdia); "Atualizar" e o sucesso do salvar descartam edições e consultam de novo; erro do GET aparece na tela (a antiga mostrava lista vazia); erros do salvar ficam na tela e o sucesso vai para o toast (a antiga usava `alert`).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Distribuicao.test.tsx` (11) e `test_distribuicao_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Interações Acadêmicas no front novo (`/app/academico_interacoes`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `academico_interacoes` (`_academico_interacoes.html`, JS inline).
- **Mesmas rotas:** `GET /api/academico-interacoes/resumo[?de&ate]` (ao abrir e em Filtrar/Limpar/Atualizar), `POST .../ligacao` `{telefone,status}`, `GET .../atender-preview?telefone=`, `POST .../atender` `{telefone,rgm}` e `POST .../claims` `{telefones}` a cada 8 s (único polling, igual à antiga: só com a aba visível e a tela aberta, falha silenciosa, para ao sair). Rotas Python não mudaram (só exigem sessão).
- **Regras mantidas:** quem já atendeu sai da lista na próxima carga, mas quem foi marcado agora fica (e pode ser desfeito); "não atendido" continua na lista e conta em "Falta ligar"; ordem meus, de outros, sem dono, data decrescente; a aba do CRM é aberta de forma síncrona no clique (antes do `await`) para o navegador não bloquear; 409 ou aba bloqueada caem num link "Abrir lead no CRM".
- **Tela nova:** `frontend/src/paginas/AcademicoInteracoes.tsx`, `lazy`, em `TELAS_NOVAS`.
- **Diferenças de propósito:** erro ao registrar ligação fica na tela e o sucesso vai para o toast (a antiga usava `alert`); resposta atrasada do preview/atribuição é ignorada se o modal já foi fechado; textos do servidor nunca via innerHTML.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/AcademicoInteracoes.test.tsx` (20) e `test_academico_interacoes_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: pacote principal e `AprovacaoPremiacoes` em `lazy`
- **Modelo usado:** Claude Sonnet 5.5.
- **Regra:** o `index-*.js` estava em 472 kB (limite 500). Todas as telas novas deste lote e a `AprovacaoPremiacoes` passaram a `lazy()` em `telas.tsx`. Meta: `index-*.js` abaixo de 470 kB.

### 2026-12-01 — Fase 4: Feedback acadêmico no front novo (`/app/feedback`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `feedback` (`_feedback.html` + `feedback.js`).
- **Sem rota do Flask:** como a antiga, o navegador faz `GET` direto no webhook do n8n (`.../webhook/feedback`): `?start&end&topN=5[&consultor]` e, nos exemplos, `?consultor&tipo&start&end`. Fetch puro (sem sessão). Período máximo de 16 dias; abre com os últimos 16 dias e uma consulta. Só consulta no "Buscar", ao abrir um consultor ou ao voltar.
- **Regras repetidas:** união de nomes (acento/caixa/grafias fixas), exclusão de "Não informado"/NaN/robôs, nota de produtividade (volume em raiz + tempo contra a mediana) e nota geral, em `paginas/feedback/calculo.ts`.
- **Tela nova:** `frontend/src/paginas/Feedback.tsx`, `lazy` (chart.js em `feedback/GraficoDia.tsx`, dois eixos, legenda e eixos legíveis no escuro com cores do tema), em `TELAS_NOVAS`.
- **Diferenças de propósito:** texto do n8n (análise, pontos, exemplos) agora sempre como texto, só quebra de linha e **negrito** (a antiga usava innerHTML); erro do webhook fica na tela (a antiga usava um toast de 5 s); o consultor escolhido continua na lista mesmo se a resposta não o trouxer; sair da tela cancela a consulta. Ficou de fora o modal "Nova Regra" que vinha solto no HTML (sem código que o abra).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Feedback.test.tsx` (9) e `test_feedback_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Central de Aprovação de Premiações no front novo (`/app/aprovacao_premiacoes`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `aprovacao_premiacoes` (`_aprovacao_premiacoes.html` + `aprovacao_premiacoes.js`).
- **Mesmas rotas:** `GET /api/premiacoes-internas/aprovacao/pendentes?mes&setor&q&incluir_decididos=1` (mesma ordem), `GET .../lotes/<id>` e `POST .../lotes/<id>/decidir` com `{decisao, justificativa}`. Rotas Python não mudaram; o servidor segue exigindo a página.
- **Regras:** reprovar e pedir ajuste exigem justificativa (sem ela não chama o servidor); aprovar aceita comentário opcional; cancelar a decisão não grava; só lote `aguardando_aprovacao` tem ações. Busca por texto com 350 ms de atraso, como a antiga. Sem polling.
- **Tela nova:** `frontend/src/paginas/AprovacaoPremiacoes.tsx`, em `TELAS_NOVAS`. Cores do tema.
- **Diferenças de propósito:** falha ao abrir o lote ou ao decidir fica no modal (a antiga usava toast e, ao abrir, fechava o modal); sucesso vai para o toast; texto do servidor nunca via innerHTML; a lista é refeita pelo cache do React Query depois da decisão.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/AprovacaoPremiacoes.test.tsx` (15) e `test_aprovacao_premiacoes_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Upload Acadêmico no front novo (`/app/update`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `update` (`_update.html` + `update.js`).
- **Mesmas rotas e campos:** `GET /api/upload/info` (ao abrir e depois de cada envio), `POST /api/upload` (`file`, `tipo`, e `subtipo` em Sem Rematrícula), `POST /api/upload-batch` (`files`, `tipo=inadimplentes`, `nivel`) e `POST /api/upload-folder` (`{tipo}`). Rotas Python não mudaram; o servidor exige a página `update`. Mesmas validações de extensão (`.xlsx/.xlsm/.zip`; Sem Rematrícula só `.xlsx/.xlsm`) e mesmas mensagens.
- **Fidelidade:** o arquivo é lido na memória antes do envio (como a antiga, por causa do OneDrive). O lote manda `nivel` como o texto `"null"`, exatamente como a antiga (`FormData.append('nivel', null)`); não corrigido de propósito para não mudar o que o servidor grava.
- **Tela nova:** `frontend/src/paginas/Update.tsx`, `lazy`, em `TELAS_NOVAS`. Seis cartões, arrastar e soltar e clique.
- **Diferenças de propósito:** o resultado (sucesso, aviso ou erro) fica no cartão até o próximo envio (a antiga o escondia em 3 s) e o sucesso também vai para o toast; falha ao ler `/api/upload/info` aparece na tela (a antiga ignorava); a barra de progresso mostra só as etapas (lendo, enviando, pronto), como a antiga.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Update.test.tsx` (12) e `test_update_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Rematrícula no front novo (`/app/rematricula`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `rematricula` (`_rematricula.html` + `rematricula.js`). É página própria (`helpers.ALL_PAGES` e menu Acadêmico).
- **Mesmas rotas:** `GET /api/dashboard/ciclos-distinct?tipo=rematricula` (uma vez, limite de 45 s) e `GET /api/dashboard/timeline?granularity=month|day&scope=rematricula[&nivel][&ciclo][&from][&to]` (mesma ordem de parâmetros). Ciclo: o salvo em `dash_ciclo_v2` (mesma chave do Dashboard) vale se ainda existe; senão o mais recente. O ciclo aplicado é gravado na mesma chave. Clique num mês abre os dias dele (`from`/`to` do mês); Voltar retorna. Nível Pós-Graduação troca o rótulo para "Veteranos". Total, média por dia com dado e pico saem da série diária.
- **Tela nova:** `frontend/src/paginas/Rematricula.tsx` + `rematricula/Evolucao.tsx` (usa `dashboard/Grafico.tsx`, chart.js sob demanda: a tela é `lazy`, pacote principal não cresce). Cores do tema, redesenho ao trocar tema, sem legenda do chart.js.
- **Não migrado:** a seção "Fila SIAA — campanha" (iframe do Disparador) já vem com `hidden` na antiga ("oculto; reativar removendo class hidden"). Fica de fora, junto com a montagem da URL no Jinja.
- **Diferenças de propósito:** a antiga chamava os gráficos duas vezes ao abrir (uma com o ciclo salvo, outra depois do select pronto); a nova espera os ciclos e consulta uma vez. Erros dos ciclos e das séries aparecem na tela (a antiga só no console). Sair da tela cancela consultas em andamento. O gráfico não tem preenchimento sob a linha.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Rematricula.test.tsx` (9) e `test_rematricula_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Atualizar sessão SIAA no front novo (`/app/siaa_sessao`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `siaa_sessao` (`_siaa_sessao.html`, JS inline), que lida com cookies/cURL do SIAA. Sem nada novo exposto.
- **Mesmas rotas e campos:** `POST /siaa-sessao/testar` e `POST /siaa-sessao/salvar` com `{module, cookie}` (`academico`, `financeiro`, `inscricoes`). As rotas Python não mudaram. Mesmas mensagens e estados (VIVO, MORTO, EXPIRADA, SIAA FORA, INCONCLUSIVO, SALVO, SALVO SEM CONFIRMAR). "Testar todos"/"Salvar todos" enviam só os campos preenchidos, em paralelo, como antes. Ao abrir não chama nada.
- **Segredos:** o texto colado só vai no corpo do POST. Não vai para log, URL, toast, storage nem para o React Query. Em Consulta de inscrições (cURL) o campo é limpo ao salvar (como na antiga). Nada do que o servidor devolve é mostrado além do que a antiga mostrava.
- **Permissão:** só admin (o servidor devolve 403 para os outros). Quem não é admin vê o aviso de sem permissão e a tela não chama nada.
- **Tela nova:** `frontend/src/paginas/SiaaSessao.tsx`, em `TELAS_NOVAS`. Textos do servidor sempre como texto, nunca innerHTML. Cores do tema.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/SiaaSessao.test.tsx` (10) e `test_siaa_sessao_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Dashboard de Atendimentos (IA vs Salesbot) no front novo (`/app/comercial_dashboard`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `comercial_dashboard` (`_comercial_dashboard.html`, JS inline).
- **Sem rota do Flask:** como a antiga, o navegador faz `POST` direto no webhook do n8n (`.../webhook/dahsab2`) com `{"dataInicio","dataFim"}`. Fetch puro, sem o `api()`.
- **Tela nova:** `frontend/src/paginas/ComercialDashboard.tsx`, em `TELAS_NOVAS`. Ao abrir: período de 1 mês até hoje e uma consulta (igual à antiga); "Atualizar Dados" consulta de novo; sem data, avisa e não chama. A função `processar` repete a regra antiga (filtro por `data_matricula`; IA por `teste_AB`/`canal` = IA; Salesbot por `SALESBOT` ou canal contendo `SALES`; matrícula = item com `id_lead` ou `RGM`; taxas com divisão segura).
- **Diferenças de propósito:** o erro fica na tela até a próxima consulta (a antiga sumia em 5 s); o carregamento é uma linha de status, sem overlay de tela cheia; cores do tema; sair da tela cancela a consulta.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/ComercialDashboard.test.tsx` (6) e `test_comercial_dashboard_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Cadastro de Leads no front novo (`/app/cadastro_leads`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `cadastro_leads` (`_cadastro_leads.html`, JS inline).
- **Sem rota do Flask:** como a antiga, o navegador lê os consultores do Supabase (`distribuicao_comercial`, `select=id_lead,nome&order=nome.asc`, chave anônima pública que já ia na página antiga) e faz `POST` direto no webhook do n8n com `{nome, celular, radioGroup1, tipo}`. Usa `fetch` puro, sem o `api()`.
- **Tela nova:** `frontend/src/paginas/CadastroLeads.tsx`, em `TELAS_NOVAS`. Mesmas validações e mensagens (nome, celular, consultor, origem; sem chamada se faltar algo). Consultores repetidos ou sem id/nome ficam fora. Ao abrir, uma só consulta de consultores.
- **Diferenças de propósito:** sucesso vai para o toast (a antiga usava a linha de feedback); o erro do envio fica na tela e o que foi digitado é mantido; nomes dos consultores nunca passam por innerHTML; sair da tela cancela a consulta de consultores.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/CadastroLeads.test.tsx` (6) e `test_cadastro_leads_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Preços no CRM: opção "Sem cota (só o Preço SIAA)" na Graduação e na Pós
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** subir a base de preço no CRM sem mexer nas cotas, tanto na Graduação quanto na Pós.
- **Regra:** com `sem_cota=1` (`/api/bwipo-precos/aplicar` e `/api/bwipo-precos/pos/aplicar`), o produto recebe só o PREÇO SIAA (`price`). As cotas que já estão no produto ficam com o canal e o desconto delas; só o `price` de cada uma acompanha o PREÇO SIAA (o mesmo que já acontecia com as cotas não escolhidas). `course.channel` e `course.discountPercent` ficam como estão no CRM. Nenhuma cota é criada.
- **Produto que não existe:** sem cota não cria produto. Na Graduação, o curso novo vira "pulado"; na Pós, nada muda (a Pós nunca cria).
- **Histórico:** a subida sem cota grava `canais_aplicados = ["Preço SIAA (sem cota)"]` (`SEM_COTA_ROTULO`) e o resumo leva `sem_cota: true`.
- **Tela:** caixa "Sem cota (só o Preço SIAA)" abaixo de "Cotas de todos os cursos" (Graduação) e ao lado das cotas da Pós. Marcada, as cotas escolhidas são ignoradas.
- **Não muda:** a subida com cota, "Testar em 1 produto", "Só gravar histórico", sites e IA.
- **Testes:** `tests/test_bwipo_precos_sem_cota.py`.

### 2026-12-01 — Fase 4: Clicks (QR Codes) no front novo (`/app/clicks`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `clicks` (`_clicks.html` + `clicks.js`).
- **Sem rota do Flask:** a antiga faz `POST` direto do navegador no webhook do n8n (`.../webhook/clicks_shortio`) com `{"start_date","end_date"}`. A nova faz o mesmo `fetch` (constante `CLICKS_WEBHOOK_URL`), sem o `api()` (que trataria 401/403 como sessão do painel). A permissão é só a página `clicks` no `/api/me`; o servidor não enforça nada aqui, como antes.
- **Tela nova:** `frontend/src/paginas/Clicks.tsx`, em `TELAS_NOVAS`. Calendário em duas colunas (início e término), "Incluir hoje" marcado por padrão (preenche o que faltar com hoje), Aplicar/Cancelar. Mesmas validações (sem período; início maior que fim), sem chamada nesses casos. Resposta em lista, `data`, `result` ou `rows`; texto puro vira "Nenhum dado encontrado". Filtro por campanha, resumo e tabela só no navegador.
- **Diferenças de propósito:** erros ficam na tela e o sucesso vai para o toast (a antiga usava a mesma caixa); nomes de campanha nunca passam por innerHTML (a antiga os injetava); Escape fecha o calendário; sair da tela cancela a consulta em andamento.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Clicks.test.tsx` (11) e `test_clicks_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: painéis do Supervisor Comercial e do Supervisor Acadêmico no Dashboard do front novo
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** trocar o aviso "painel não migrado" do `Dashboard.tsx` pelos dois painéis (`_dashboard_supervisor*.html` + `dashboard_supervisor*.js`), com a mesma regra de categoria do `loadDashboard` (`supervisor comercial` → Comercial; `supervisor acadêmico`/`academico` → Acadêmico). As demais categorias não mudaram.
- **Componentes:** `frontend/src/paginas/dashboard-supervisor/` (`Comercial.tsx`, `Academico.tsx`, `GraficoBarras.tsx`, `tipos.ts`), carregados com `lazy()` só para essas categorias (pedaços próprios de ~14 kB; o `index` não cresce). `GraficoLinha` ganhou `tracejada`, `semPontos` e `maxRotulos`; o funil do Dashboard (`VisualFunil`) foi exportado e reaproveitado.
- **Comercial:** `GET /api/dashboard/supervisor` e `GET /api/kommo/funnel-live` juntos ao abrir e a cada "Aplicar" (com `dt_ini`/`dt_fim`; sem datas na abertura, o servidor escolhe pela campanha). As datas dos campos passam a ser as do período devolvido. KPIs com variação, gráfico de leads e vendas com o comparativo de um ano atrás (tracejado), médias, funil, ranking, totais e atalhos. Sem atualização periódica.
- **Acadêmico:** `ciclos-distinct` uma vez; depois `students`, `lista-alunos/latest`, `distribuicao` e `timeline` (mesmas URLs e ordem de parâmetros). Ciclo salvo em `localStorage["dsa_ciclo_v2"]` (vale se ainda existe, senão o mais recente). Trocar o ciclo aplica na hora; o nível só vale no "Aplicar" (como a antiga). A granularidade busca só a evolução.
- **Diferenças de propósito:** erros do servidor aparecem na tela (a antiga só no console); funil "aquecendo" mostra aviso sem insistir (a antiga ficava em "Carregando funil..."); sem snapshot, o cabeçalho diz "Sem snapshot" (a antiga ficava em "Carregando..."); a tabela de polos do acadêmico não é clicável (na antiga o clique chamava um filtro que só existe na home); sem o preenchimento sob as linhas do gráfico; variações com vírgula (`+12,3%`); texto do servidor (nome do consultor etc.) nunca via innerHTML; cores vêm das variáveis `--grafico-*` e o gráfico redesenha ao trocar o tema. A evolução usa os totais de `novos` como "Calouros", como a antiga (sem somar regresso/recompra).
- **Testes:** `frontend/src/paginas/DashboardSupervisor.test.tsx` (21) e os dois testes de "quem vê o quê" do `Dashboard.test.tsx` (agora conferem o painel certo e que a home não é chamada).
### 2026-12-01 — Fase 4: Disparador WhatsApp no front novo (`/app/disparador_whatsapp`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `disparador_whatsapp`, que é só um iframe para o app externo (`tool_whatsapp_alunos`).
- **Por que um endpoint:** a URL do iframe levava usuário, role, categoria, consultores (admin e Supervisor Acadêmico) e abas permitidas, montada no Jinja. O front novo não renderiza Jinja. Nasceu `GET /api/disparador-whatsapp/url` → `{"url": "..."}`, protegido pela página `disparador_whatsapp` (mesma checagem das outras rotas do blueprint). Devolve só o que o navegador já recebia no HTML; nenhum segredo (a `WHATSAPP_TOOL_API_KEY` continua só no proxy).
- **Função única:** `montar_url_disparador()` em `routes/disparador_whatsapp.py` (e `url_disparador_do_usuario()` para o usuário logado). O partial `_disparador_whatsapp.html` chama `disparador_whatsapp_url()` (context processor), então a tela antiga e a nova nunca divergem. `whatsapp_tool_base_url()` também foi para esse módulo (o `app.py` importa). A função reproduz byte a byte o Jinja antigo (mesma ordem, `urlencode` do Jinja, `tojson` do Flask).
- **Prova:** `tests/test_disparador_whatsapp_url.py` guarda o bloco Jinja antigo e compara a string com a da função em 8 perfis (admin, Supervisor Acadêmico, comum com e sem abas, e-mail, acentos e caracteres especiais).
- **Tela nova:** `frontend/src/paginas/DisparadorWhatsapp.tsx`, tela cheia (`TELAS_CHEIAS`), em `TELAS_NOVAS`. Busca a URL uma vez, usa `FerramentaIframe` (agora aceita `allow` e `referrerPolicy`) e tem "Recarregar" (recria o iframe, sem buscar a URL de novo). Erro do servidor aparece na tela.
- **Repo do Disparador:** não muda. Os parâmetros lidos em `meuPainelApi.ts` são os mesmos.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/DisparadorWhatsapp.test.tsx` (5), `tests/test_disparador_whatsapp_url.py` (12) e `test_disparador_whatsapp_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Match Inadimplentes no front novo (`/app/match_inadimplentes`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `match_inadimplentes` (`_match_inadimplentes.html`, JS inline) com a mesma API. Só admin (o servidor também exige).
- **Tela nova:** `frontend/src/paginas/MatchInadimplentes.tsx`, registrada em `TELAS_NOVAS`. Ao abrir não chama API. Os três arquivos (Inadimplentes SIAA .xlsx, Matriculados .xlsx, Leads DataCrazy .csv) e o filtro (Ambos, Pós, Graduação) vão em `POST /api/match-inadimplentes` (o servidor só cruza, não grava). "Exportar XLSX" é o mesmo POST com `export=xlsx` e baixa o arquivo (nome do `content-disposition`). Busca e paginação (25 por página) são no navegador, como na antiga. Mesma validação de "Envie os arquivos: ...".
- **Diferenças de propósito:** quem não é admin vê o aviso de sem permissão e a tela não chama a API. Enquanto reprocessa, o resultado anterior some (a antiga mantinha as linhas atrás do esqueleto); o Exportar fica travado nesse intervalo. Cores seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/MatchInadimplentes.test.tsx` (7) e `test_match_inadimplentes_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Motor de Ativações no front novo (`/app/motor_ativacoes`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `motor_ativacoes` (`_motor_ativacoes.html` + `motor_ativacoes.js`) com os blocos de resultados (`motor_resultados.js`) e de reprise (`motor_reprise.js`). A tela liga e desliga um motor que envia mensagens a alunos: nenhuma ação nova, mesmas confirmações, mesmas travas.
- **Tela nova:** `frontend/src/paginas/MotorAtivacoes.tsx` mais `paginas/motor-ativacoes/` (`Resultados.tsx`, `Reprise.tsx`, `comum.tsx`), registrada em `TELAS_NOVAS`. Ao abrir lê `GET /api/motor/estado`, `/api/motor/diario?limit=120`, `/api/motor/resultados` e `/api/motor/reprise/rodadas`. Estado e diário repetem a cada 30 s (mesmo intervalo; o TanStack Query para ao sair da tela e pausa com a aba escondida). Resultados lê de novo só ao trocar o ciclo (`?ciclo=`) ou depois de instalar.
- **Ações (só gravam com o clique):** Instalar (confirmação; `POST /api/motor/instalar`, corpo `{}`), Ligar (confirmação), Desligar e Liberar parada (sem confirmação, como na antiga), Parada geral (pergunta o motivo; cancelar não grava) — todas `POST /api/motor/controle` com `{acao, motivo}` — e Aprovar plano (`POST /api/motor/plano/aprovar`, `{etiqueta}`): plano simulado pede confirmação, plano real pede a etiqueta do dia e etiqueta vazia ou cancelada não grava. Os textos das confirmações são os da antiga. Quem pode é decidido só pelo servidor (`_gate`: admin ou página `motor_ativacoes`; instalar só admin): a tela mostra a recusa do servidor.
- **Reprise:** o bloco só aparece se `/reprise/rodadas` diz `configurada` e traz rodadas. A reprise (`POST /api/motor/reprise`) só calcula: não lê nem grava no banco e não envia nada; roda ao abrir com o padrão (como a antiga) e de novo em "Refazer a rodada" e "Voltar ao padrão". O gráfico é o mesmo, em SVG, com dica ao passar o mouse e o "filme" do dia.
- **Diferenças de propósito:** erros das ações e das leituras ficam na tela, sucesso vai para o toast (a antiga usava toast para tudo). Textos do servidor nunca passam por innerHTML (a antiga montava HTML com valores sem escapar em alguns pontos). O filme do gráfico toca ao clicar em "Refazer a rodada" ou "Assistir de novo"; ao abrir a tela o gráfico já aparece inteiro (a antiga tocava sozinha se o gráfico estivesse visível). Botões ficam travados durante a chamada. Cores seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/MotorAtivacoes.test.tsx` (21) e `test_motor_ativacoes_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Fase 4: Matérias dos Alunos no front novo (`/app/materias_alunos`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `materias_alunos` (`_materias_alunos.html`, JS inline) com a mesma API. Só admin (o servidor também exige).
- **Tela nova:** `frontend/src/paginas/MateriasAlunos.tsx`, registrada em `TELAS_NOVAS`. Ao abrir lê `GET /api/materias-alunos/status`. "Analisar" envia a planilha e os filtros (`POST /preview`, só conta). "Iniciar processamento" pede a mesma confirmação ("Iniciar processamento em lote? O intervalo entre alunos é 15s.") e só então faz `POST /start`. "Cancelar" pede confirmação e faz `POST /cancel`. Mesmas validações de arquivo e datas. Polling de 3 s só enquanto há job rodando, como na antiga; para ao terminar e ao sair da tela. Sessão do SIAA expirada mostra o aviso e o link `/#siaa_sessao` (tela ainda não migrada).
- **Diferenças de propósito:** quem não é admin vê o aviso de sem permissão e a tela não chama a API (a antiga chamava e falhava). Erro ao cancelar aparece na tela e o cancelamento pedido avisa no toast (a antiga ignorava). Textos do servidor não passam por innerHTML. Sem `console.log`. Cores seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/MateriasAlunos.test.tsx` (13) e `test_materias_alunos_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Sync Bwipo no front novo (`/app/bwipo_sync`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `bwipo_sync` (`_bwipo_sync.html` + `static/js/bwipo_sync.js`). A `bwipo_comercial` não foi tocada.
- **Tela nova:** `frontend/src/paginas/BwipoSync.tsx`, registrada em `TELAS_NOVAS`. Ao abrir lê `GET /api/bwipo/status`, `/api/bwipo/funnel`, `/api/bwipo/recent-changes?hours=<6|24|48|168>` e `/api/bwipo/depara` (as mesmas 4 da antiga). "Atualizar" refaz as 4; trocar o período refaz só as mudanças recentes (a antiga refazia as 4). "Sync Incremental" e "Full Sync" fazem `POST /api/bwipo/sync` com `{mode}`; o Full pede a confirmação da antiga. Depois lê `GET /api/bwipo/task/<id>` na hora e a cada 1,5 s (mesmo intervalo), parando ao concluir, dar erro ou sair da tela (a antiga nunca parava de ler se o usuário saísse). "Cancelar" é `POST /api/bwipo/sync/cancel` com `{task_id}`. A busca do depara é `GET /api/bwipo/depara?q=` e "Vincular" é `POST /api/bwipo/depara` com `{kommo_lead_id, bwipo_deal_id, kommo_name}`, sem confirmação (como na antiga), repetindo a busca depois.
- **Diferenças de propósito:** erros do servidor ficam na tela (a antiga usava toast, ou ignorava resposta com `ok: false`); sucesso vai para o toast. Textos do Bwipo e do Kommo são escapados. Cores seguem o front novo. A tarefa em andamento não é retomada ao reabrir a tela (a antiga também não).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/BwipoSync.test.tsx` (10) e `test_bwipo_sync_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Recadastros no front novo (`/app/recadastros`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `recadastros` (`_recadastros.html` + `static/js/recadastros.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/Recadastros.tsx` (carregada sob demanda, por causa do chart.js) e `paginas/recadastros/GraficoRosca.tsx`, registrada em `TELAS_NOVAS`. Só leitura. Lê `GET /api/recadastros?from=&to=` ao abrir (hoje a hoje) e a cada "Atualizar". Sem polling. Mesmos cartões (total, origens, maior origem), rosca com percentual na legenda e na dica, e tabela de detalhamento. `status` ERROR ou TIMEOUT do servidor aparece como erro na tela. Mesmas formas de resposta aceitas (`data`, `rows`, `result`, `results`).
- **Diferenças de propósito:** "hoje" é a data de Brasília (a antiga usava a data UTC, que virava o dia seguinte à noite). Sem registros, o aviso aparece em texto simples (a antiga usava a caixa de erro). Nomes de origem são escapados. Cores seguem o front novo (a rosca mantém as cores antigas).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Recadastros.test.tsx` (7) e `test_recadastros_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Leads · Promotores no front novo (`/app/leads_promotores`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `leads_promotores` (`_leads_promotores.html` + `static/js/leads_promotores.js`).
- **Tela nova:** `frontend/src/paginas/LeadsPromotores.tsx`, registrada em `TELAS_NOVAS`. Como na antiga, o navegador chama direto o webhook do n8n (`POST`, corpo `{start_date, end_date}`); não passa pelo Flask. Consulta ao abrir (dia 1 do mês até hoje, hora de Brasília) e a cada "Buscar" (uma chamada por clique). Valida datas vazias e inicial maior que final sem chamar o webhook. O filtro de promotor é local e refaz os cartões e a tabela. Aceita as mesmas formas de resposta (lista, `json` do n8n, `data`, `result`, `rows`).
- **Diferenças de propósito:** o erro do webhook (HTTP ou não-JSON) aparece na tela com a resposta recebida, como na antiga. Nomes vindos do webhook são escapados (a antiga usava innerHTML). Cores seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/LeadsPromotores.test.tsx` (9) e `test_leads_promotores_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Avisos no front novo (`/app/avisos`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `avisos` (`_avisos.html` + `static/js/avisos.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/Avisos.tsx`, registrada em `TELAS_NOVAS`. Abas Não lidos (`GET /api/avisos/nao-lidos`), Todos (`GET /api/avisos`) e, só para admin, Gerenciar (`GET /api/avisos/admin` e `/api/avisos/usuarios`). "Marcar como lido" é `POST /api/avisos/<id>/lido` e "Marcar todos" é `POST /api/avisos/marcar-todos-lidos`. Admin cria (`POST /api/avisos`), edita (`PUT /api/avisos/<id>`) e desativa (`DELETE`, com a confirmação "Desativar este aviso?"). Corpo: titulo, corpo, prioridade, target_role "todos", target_user_ids, expires_at. Mesmas validações (título e corpo; ao menos um destinatário).
- **Sino:** o sino da barra de cima agora leva a `/app/avisos` (link do React Router). A lista de não lidos usa a mesma query do sino (`avisos-nao-lidos`): uma chamada só, e marcar como lido atualiza a contagem do sino.
- **Diferenças de propósito:** erros do servidor ficam na tela (a antiga usava toast); sucesso vai para o toast. "Editar" usa a lista já carregada (a antiga buscava `/api/avisos/admin` de novo). Textos do servidor não passam por innerHTML (a antiga montava HTML sem escapar). Cores seguem o front novo.
- **Apoio de teste:** `abrirTela` deixa a tela responder `/api/avisos/nao-lidos` (antes era sempre `{count:0}`).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Avisos.test.tsx` (9), ajuste em `casca.test.tsx` (link do sino) e `test_avisos_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Tracker de Tarefas - TI no front novo (`/app/tracker_tarefas`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `tracker_tarefas` (`_tracker_tarefas.html` + `static/js/tracker_tarefas.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/TrackerTarefas.tsx`, registrada em `TELAS_NOVAS`. Lista `GET /api/tracker-tarefas` (ordenada pela data de início, mais nova primeiro). Cria com `POST`, edita com `PATCH /api/tracker-tarefas/<id>` (corpo: data_inicio, responsavel, descricao, mes, data_final, status, com trim) e exclui com `DELETE /api/tracker-tarefas/<id>`, com a confirmação "Excluir a tarefa #<id>?". Descrição é obrigatória. Filtros de mês e responsável são locais e refazem os totais. O servidor só aceita admin (403 para os demais).
- **Diferenças de propósito:** erro do servidor aparece na tela e a edição fica aberta; sucesso vai para o toast (a antiga usava um aviso verde). Quem não é admin vê o aviso de sem permissão e "Nova tarefa" fica travado (a antiga abria a tela e só falhava ao gravar). Cores seguem o front novo.
- **Testes:** `frontend/src/paginas/TrackerTarefas.test.tsx` (11) e `test_tracker_tarefas_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.

### 2026-11-30 — Fase 4: Kommo Dispatcher no front novo (`/app/kommo_dispatcher`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `kommo_dispatcher` (`_kommo_dispatcher.html` + `static/js/kommo_dispatcher.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/KommoDispatcher.tsx`, registrada em `TELAS_NOVAS`. Só leitura. Lê `GET /api/kommo-dispatcher/stats` ao abrir e a cada 10 s (mesmo intervalo da antiga; o TanStack Query para ao sair da tela e pausa com a aba escondida). Mesmos cartões, fila n8n, token, rate limit, camadas de polling e tabelas (30 dispatches, 30 mensagens, 20 chats). Permissão só no servidor (página `kommo_dispatcher`).
- **Diferenças de propósito:** com erro, o selo mostra o motivo e a tela guarda os últimos dados (como a antiga). Os textos vindos do Kommo agora são escapados (a antiga montava HTML sem escapar). Cores seguem o front novo.
- **Testes:** `frontend/src/paginas/KommoDispatcher.test.tsx` (7) e `test_kommo_dispatcher_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.

### 2026-11-30 — Fase 4: Ativações Acadêmicas no front novo (`/app/ativacoes`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `ativacoes` (`_ativacoes.html` + `static/js/ativacoes.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/Ativacoes.tsx`, registrada em `TELAS_NOVAS`. Só leitura. Ao abrir (hoje a amanhã) e em "Atualizar" lê `GET /api/ativacoes/dados?data_inicio=&data_fim=` e, depois, o mesmo para o período anterior de igual tamanho (2 chamadas, como na antiga; falha no anterior é ignorada). Mesmos totais, tabelas, selos de variação e comparativo. Permissão só no servidor (página `ativacoes`).
- **Diferenças de propósito:** o erro mostra a mensagem do servidor (a antiga mostrava "HTTP 502"). Cores seguem o front novo.
- **Testes:** `frontend/src/paginas/Ativacoes.test.tsx` (9) e `test_ativacoes_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.

### 2026-11-30 — Fase 4: Leads parados no front novo (`/app/leads_parados`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `leads_parados` (`_leads_parados.html` + `static/js/leads_parados.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/LeadsParados.tsx`, registrada em `TELAS_NOVAS`. Lista `GET /api/leads-parados?horas=<1|2|3|4|6|12|24>` (começa em 1). O filtro de consultor é local (sem nova chamada), com tempo médio e total do que está na tela. "Distribuir" faz `POST /api/leads-parados/distribuir` com `{leads:[{lead_id, contact_id, responsible_user_id}]}` dos marcados. A antiga não pedia confirmação; a nova também não. Permissão só no servidor (página `leads_parados`).
- **Diferenças de propósito:** o `alert()` virou mensagem na tela (sem seleção e erro ao distribuir; a seleção fica) e o sucesso virou toast "Concluído! (N leads)". A lista recarrega logo após o sucesso (a antiga esperava 4 s; o servidor só responde depois do n8n). Cores seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/LeadsParados.test.tsx` (9) e `test_leads_parados_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Buscar no front novo (`/app/search`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `search` (`_search.html` + `static/js/search.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/Buscar.tsx`, registrada em `TELAS_NOVAS`. Só leitura. Ao abrir (e ao trocar o tipo) lê `GET /api/xl-snapshots[?tipo=]`. Ao enviar o formulário (nunca a cada tecla) chama `GET /api/search?cpf=&rgm=&telefone=` e a planilha: uma chamada `/api/search-xl` se houver tipo ou snapshot (com `snapshot_id` e `tipo`), senão três (matriculados, inadimplentes, concluintes). Mesmos campos, rótulos e cartões.
- **Diferenças de propósito:** erro do servidor (CRM ou planilha, inclusive 500) aparece na tela e a busca não mostra resultado parcial (a antiga seguia com o que viesse). A lista de snapshots mantém a anterior enquanto a nova carrega. Cores dos selos seguem o front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Buscar.test.tsx` (7) e `test_search_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Leads em Inscrição Automática no front novo (`/app/leads_inscricao`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `leads_inscricao` (`_leads_inscricao.html` + `static/js/leads_inscricao.js`).
- **Tela nova:** `frontend/src/paginas/LeadsInscricao.tsx`, registrada em `TELAS_NOVAS`. Como na antiga, o navegador chama direto o webhook do n8n (`POST`, corpo `{origem, consultor_nome, responsible_user_id}`); não passa pelo Flask. Mesma lista fixa de consultores. Pré-seleciona o consultor pelo `kommo_user_id` do `/api/me` (sem listar sozinha). Links dos leads vão ao Kommo em outra aba.
- **Diferenças de propósito:** "Atualizar lista" usa o `/api/me` em cache (a antiga buscava de novo). A mensagem de erro não manda mais olhar o console. Cores e ícones seguem o front novo.
- **Apoio de teste:** `abrirTela` ganhou o 5º parâmetro opcional `extraMe` (campos a somar ao `/api/me` falso).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/LeadsInscricao.test.tsx` (6) e `test_leads_inscricao_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Meus chamados (TI e Marketing) no front novo (`/app/meus_chamados_ti`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `meus_chamados_ti` (`_meus_chamados_ti.html` + `static/js/meus_chamados_ti.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/MeusChamadosTi.tsx`, registrada em `TELAS_NOVAS`. Lista `GET /api/solicitacoes_ti/meus?status=&q=&departamento=&limit=80` (abas Abertos, Todos, Concluídos; filtro de departamento; busca com espera de 250 ms). O detalhe é `GET /api/solicitacoes_ti/meus/<id>`, com andamento e, no Marketing, o briefing (mesmos rótulos do `solicitacoes_ti.js`). Só leitura: não grava nada. Quem vê o quê é decidido pelo servidor (só os chamados do usuário ou da fila que ele pode ver).
- **Diferenças de propósito:** erro do servidor (lista e detalhe) aparece na tela; a antiga mandava um toast só no detalhe e ignorava erro na lista. "Abrir novo chamado" é link para `/#solicitacoes_ti` (a tela ainda está no painel atual); trocar para `/app/solicitacoes_ti` quando migrar. Os selos usam cores do front novo no lugar das classes `sti-*`.
- **Apoio de teste:** `abrirTela` ganhou o 4º parâmetro opcional `paginasDoUsuario`, para testar a rota sem a página no `/api/me`.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/MeusChamadosTi.test.tsx` (8) e `test_meus_chamados_ti_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Meu Perfil no front novo (`/app/profile`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `profile` (`_profile.html` + `static/js/profile.js`).
- **Tela nova:** `frontend/src/paginas/Perfil.tsx`, registrada em `TELAS_NOVAS`. Só leitura, com os dados do `GET /api/me` (usuário, função, ID, Kommo, categoria). Não tem troca de senha própria: "Trocar minha senha" e "Sair da conta" são links para `/trocar-senha` e `/logout`, como na antiga. Não grava nada no servidor.
- **Tema:** os botões claro/escuro usam a mesma chave `eduit-theme` do painel atual (`aplicarTema`, agora exportado de `BarraTopo.tsx`). O botão de tema da barra de cima passou a acompanhar a classe do `<html>`, para não ficar com o ícone velho.
- **Diferenças de propósito:** se o `/api/me` falhar, a tela mostra o erro (a antiga abria um perfil vazio de "viewer"). Os cartões "Conta ativa" e "Status da conta" (texto fixo) não foram repetidos.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Perfil.test.tsx` (6) e `test_profile_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Ajustes de Matrícula no front novo (`/app/ajustes_matricula`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `ajustes_matricula` (`_ajustes_matricula.html` + `static/js/ajustes_matricula.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/AjustesMatricula.tsx`, registrada em `TELAS_NOVAS`. Lista `GET /api/ajustes-matricula[?status=<s>]` (filtro por status; os totais contam a lista filtrada, como na antiga). Salvar a revisão é `PUT /api/ajustes-matricula/<id>` com `{status, resposta_admin}`. Rotas e permissões do servidor não mudam (só admin).
- **Permissão:** só admin vê status e resposta e o botão Salvar. Quem não é admin vê o detalhe sem os campos.
- **Diferenças de propósito:** erro do servidor aparece na tela (lista e diálogo; o diálogo não fecha ao falhar). Os `alert()` de "Aprovado..." viraram toast.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/AjustesMatricula.test.tsx` (8) e `test_ajustes_matricula_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Sync/Delta CRM Acadêmico (aviso) no front novo (`/app/sync`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `sync`, que hoje é só o aviso de descontinuado (`_sync.html`).
- **Tela nova:** `frontend/src/paginas/Sync.tsx`, registrada em `TELAS_NOVAS`. Mesmo texto e mesmo botão "Ir para Sync/Delta CRM Comercial". Não chama API.
- **Diferenças de propósito:** o botão é um link para `/#kommo_sync` (o Sync Comercial ainda está no painel atual), no lugar do `navigate('kommo_sync')`. Trocar para `/app/kommo_sync` quando essa tela migrar.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Sync.test.tsx` (2) e `test_sync_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Atualização CRM Acadêmico (aviso) no front novo (`/app/pipeline`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela `pipeline`, que hoje é só o aviso de descontinuado (`_pipeline.html`).
- **Tela nova:** `frontend/src/paginas/Pipeline.tsx` (com `paginas/descontinuadas/AvisoDescontinuado.tsx`, usado também pelo Sync), registrada em `TELAS_NOVAS`. Mesmo texto. Não chama API.
- **Diferenças de propósito:** nenhuma. O ícone e o cartão seguem os tokens do front novo.
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Pipeline.test.tsx` (1) e `test_pipeline_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Logs / Relatórios no front novo (`/app/logs`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar Logs / Relatórios (`_logs.html` + `loadLogFiles`/`viewLogFile` em `static/js/config.js`) com a mesma API.
- **Tela nova:** `frontend/src/paginas/Logs.tsx`, registrada em `TELAS_NOVAS` (`logs`). Lista `GET /api/logs`. Abre o arquivo em `GET /api/logs/view/<pasta>/<arquivo>?tail=<n>` (100, 200, 500, 1000 ou 0 = todas; começa em 200). "Baixar" abre `/api/logs/download/<pasta>/<arquivo>` em outra aba. A tela só lê; não grava nada.
- **Diferenças de propósito:** erro do servidor aparece na tela (lista e painel do arquivo). Os cartões "Estado da Sincronização" e "Últimos Negócios" são fixos, como na antiga (o JS antigo nunca os preenchia).
- **Menu antigo:** não mudou. Fora de `TELAS_APROVADAS` até a aprovação.
- **Testes:** `frontend/src/paginas/Logs.test.tsx` (8) e `test_logs_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-30 — Fase 4: Agendamento no front novo (`/app/schedule`)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar a tela Agendamento (`_schedule.html` + `loadSchedules` em `static/js/config.js`) para o front novo, com a mesma API e as mesmas regras.
- **Tela nova:** `frontend/src/paginas/Agendamento.tsx`, registrada em `TELAS_NOVAS` (`schedule`). Lê `GET /api/schedules`. Ativar/desativar é `POST /api/schedules/<id>/toggle`. Excluir é `DELETE /api/schedules/<id>`, com a confirmação "Excluir este agendamento?". Rotas e permissões do servidor não mudam.
- **Diferenças de propósito:** erro do servidor aparece na tela (a antiga só ia ao console no carregamento). Sucesso vai para o toast (a antiga não avisava). O formulário "Novo agendamento" segue travado, com o aviso de DataCrazy desativado.
- **Menu antigo:** não mudou. A tela fica fora de `TELAS_APROVADAS` até o usuário aprovar.
- **Testes:** `frontend/src/paginas/Agendamento.test.tsx` (8) e `test_schedule_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-12-01 — Polos novos do SIAA: São Mateus, Cidade Ademar e Vila Gustavo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a planilha de matriculados passou a trazer (desde 30/11) `9205 - POLO SP_SÃO MATEUS (MATEO BEI)`, `9206 - POLO SP_CIDADE ADEMAR` e `9207 - POLO SP_VILA GUSTAVO (JD. BRASIL)`. O usuário criou as alternativas no campo Polo dos CRMs comercial e acadêmico: **"Sao mateus"**, **"Cidade Ademar"** e **"Vila Gustavo"**.
- **Regra:** no que vai para o CRM, o nome é o da alternativa cadastrada (`POLOS_NOVOS_CRM` em `match_merge_lib.py`, usado por `normalizar_polo_procvs` e por `limpar_polo_display`). Na tela do painel o nome leva acento: "São Mateus" (`helpers.normalize_polo_display`, `static/js/utils.js` e `frontend/.../dashboard/formato.ts`, que repetem a mesma regra).
- **Polo fora do mapa no Upload Comercial:** antes ia para o CRM com código e prefixo (`limpar_nome`: "9205 - Polo Sp_são Mateus (mateo Bei)"). Agora passa por `limpar_polo_display` ("9999 - POLO SP_X (Y)" → "X"). Só muda o caminho de polo desconhecido.
- **Não muda:** os nomes dos polos que já existiam, o filtro de empresas do Match & Merge (só 7 e 12; Cursos Livres continua fora) e o campo "Polo de inscrição" (lista fechada no Bwipo, mexida no próprio CRM).
- **Se a alternativa for renomeada no CRM** (ex.: para "São Mateus"), trocar o valor em `POLOS_NOVOS_CRM` e em `POLOS_NOVOS_CRM` do Disparador (`server/utils/novoCrmStageRules.js`).
- **Testes:** `tests/test_polos_novos.py` e `frontend/src/paginas/dashboard/formato.test.ts`. Conferido com `Matriculados_unificados_01-12-2026.xlsx`: os 24 polos saem com nome limpo no Upload Comercial.

### 2026-11-30 — Assistente IA corporativo: serviço separado (`ai_service/`), gateway no painel e tela no front novo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** assistente com OpenAI (Responses API), MCP do CRM Bwipo, dados do painel e base de conhecimento própria, para ~20 consultores + coordenadores + admins, com permissões, confirmação de ações, proibição de comunicação com clientes, consumo limitado e supervisão. Especificação completa e manual de implantação: `docs/assistente-ia/README.md`. Recomeço do zero: a branch local `feat/mcp` (MCP antigo, apagado em 26/11) **não** foi reaproveitada.
- **Arquitetura (decisões):**
  - **Serviço próprio** em `ai_service/` (FastAPI + asyncpg + Redis), com Dockerfile, dependências, migrations e testes próprios, imagem `ghcr.io/<repo>-ai` e deploy independente (dois serviços no EasyPanel com a mesma imagem: `AI_ROLE=web` e `AI_ROLE=worker`). O painel não importa nada dele.
  - **O navegador fala direto com o serviço** (`/ai` no mesmo domínio), com um token HS256 de 5 min emitido pelo Flask (`GET /api/assistente/sessao`). A geração (streaming SSE, até 120 s) nunca ocupa uma das 4 threads do Gunicorn.
  - **Dados do painel só pelo gateway** `/api/assistente/interno/*` (`routes/assistente_ia.py`): token de 60 s do serviço; o gateway roda a **mesma rota do dashboard com a sessão do próprio usuário** (`app.full_dispatch_request` num contexto de teste) e só então aplica o escopo do assistente e tira CPF/telefone/e-mail. Números iguais aos dos dashboards e as permissões do painel continuam valendo. No máximo 2 chamadas do assistente ao painel ao mesmo tempo (semáforo no Redis; sem Redis, 1 por processo). O `require_auth` libera só o prefixo `/api/assistente/interno/`; cada rota confere o token.
  - **Front:** React + TS no front novo (`/app/assistente_ia`), não Jinja: o padrão atual de tela nova. Item "Assistente IA" no grupo Ferramentas dos dois menus (no antigo o link já é `/app/assistente_ia`, por isso entra em `TELAS_APROVADAS`).
  - **Banco:** `dcz_ai` separado (criado à mão no servidor existente). `pgvector` é opcional: a migration `002_vector` só roda se a extensão existir; sem ela a busca usa `REAL[]` + similaridade no serviço + busca textual. O CLAUDE.md registra que o Postgres próprio **não tinha** `vector`: conferir antes do deploy.
  - **Usuários e equipes não são copiados:** `user_id` = `app_users.id`; equipe = nome do grupo da Premiação (`premiacao_grupo`, campanha mais recente com grupos). Não existia ligação coordenador → equipe: o admin define em Gestão → Permissões (`ai_user_teams`). Coordenador sem equipe cadastrada cai para "próprio".
- **Permissões:** perfil deduzido (admin do painel → admin; categoria com "supervisor/coordenador/gerente/gestor" → coordenador; resto → consultor), com troca individual (perfil admin no assistente exige admin no painel). Matriz por recurso com 4 níveis e **teto do perfil** (consultor ≤ próprio, coordenador ≤ equipe em dado pessoal). Conferida antes de buscar dados, de novo antes de executar ação e ao mostrar respostas antigas (resposta com dado revogado fica oculta). Mudança de permissão vale na hora (versão no Redis).
- **Feature flag:** `ASSISTENTE_IA_ENABLED=1` no painel (sem ela: menu esconde a tela até do admin, sessão e gateway respondem 404). No serviço, `AI_SERVICE_ENABLED` e o "Ativado" da Gestão → Geral.
- **Regras absolutas no código (não só no prompt):** ferramenta MCP classificada como comunicação com cliente nunca liga (nem reclassificando, nem forçando no banco); escrita só liga com o admin atestando que não dispara comunicação e com a ferramenta de leitura do negócio configurada; escrita vira proposta com cartão de confirmação (hash dos parâmetros e do estado do negócio, expiração, troca atômica `pendente → executando`).
- **Pré-existente, NÃO corrigido aqui (anotado para o usuário):** `/api/comercial-rgm/data` e `/metas` mostram todos os consultores a quem tem `minha_performance`; `?suporte_equipe=1` em `/api/minha-performance*` devolve o suporte para qualquer usuário; `/api/repasse/agentes` mostra todos a não admin sem `kommo_user_id`. O gateway do assistente filtra esses casos antes de responder.
- **Não muda:** nenhuma rota, job, sync, SIAA ou disparador existente. Com a flag desligada, o painel é o mesmo.
- **Testes:** `tests/test_assistente_ia.py` (painel); `ai_service/tests/` (pytest com Postgres real + fakeredis); `frontend/src/paginas/AssistenteIA.test.tsx` e `paginas/assistente/gestao/*.test.tsx`. Ajustados para a tela nova: `tests/test_navegacao.py` (referência congelada conhece `assistente_ia` com a flag) e `tests/test_front_novo.py` (`TELAS_APROVADAS`).

### 2026-11-30 — Inscrição - Automática passa a abrir no Front novo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** etapa 6 da migração, aprovada pelo executivo. As 7 abas já estavam no Front novo (#185, #187, #189).
- **Onde:** `_sidebar.html` leva a `/app/inscricao_automatica`, como a "Uso do Dashboard". O link do aviso de desligamento (`inscricao_avisos.py`) aponta para `/app/inscricao_automatica/visao-geral`.
- **Volta atrás:** a tela antiga continua no código e abre em `/#inscricao_automatica`. Para voltar, basta restaurar o link do menu. A remoção definitiva fica para depois de um período de uso.

### 2026-11-30 — Inscrição - Automática: etapas e automações do crm1 escolhidas pelo nome
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o executivo achou ruim configurar com CUID. Etapas (filas) e automações (mensagens) do crm1 passam a ser escolhidas pelo nome.
- **Onde:**
  - Configuração (`static/js/inscricao_automatica.js`): `cfFase` (etapas de retorno, etapa gatilho e etapa ao falhar o link, agrupadas por funil) e `cfAutomacoes` (automações da inscrição, marcáveis, com "ligada/desligada").
  - Gaveta da régua (`static/js/inscricao_regua.js`): campo `automacao`.
  - Fonte: `GET orq/regua` → `fasesCrm1` e `automacoesCrm1`. O serviço lê o crm1 com cache de 60 s; a lista de automações vem de `GET /api/integrations/inscricao/regua/automacoes?lista=1` (caiovpinheiro/backend_crm1#326).
- **Reserva:** sem a lista (crm1 fora ou rota ainda não publicada), os campos voltam a pedir o id. Um id salvo que não existe mais aparece como "Não encontrada no crm1 (id …)" e não é apagado sozinho.
### 2026-11-30 — Régua: mensagem própria para ENEM sem nota
- **Modelo usado:** Claude Sonnet.
- **Pedido:** o aluno de ENEM sem nota (tag "Inscrito - ENEM sem nota") ficava sem mensagem, porque a régua ligava a forma à mensagem `enem` (tag "Inscrito - ENEM") e o gatilho `tag_added` do crm1 é por nome exato.
- **Onde:** `static/js/inscricao_regua.js`: `enemSemNota` em `NOME_MENSAGEM` ("Confirmação do ENEM sem nota") e em `TAG_DA_MENSAGEM` (`crm1.retorno.tagsForma.enemSemNota`). A simulação e a lista seguem a `mensagem` que o serviço devolve por forma.
- **Compatível:** com o serviço antigo (sem `enemSemNota` em `regua.mensagens`) nada muda nem gera erro: a forma continua apontando para `enem`. Serviço novo: mfpi1209/inscricao-completa#34.

### 2026-11-30 — Inscrição - Automática: configuração do link da prova (loja instável e short.io)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** configurar no painel o que acontece quando a loja falha no clique do aluno (inclusive mover o negócio de etapa) e o prazo de expiração e de exclusão dos links curtos, para não precisar limpar o short.io na mão.
- **Onde:** Configuração da página "Inscrição - Automática" → bloco **Link da prova** (`static/js/inscricao_automatica.js`). Grava pelo mesmo `PUT orq/config` (só admin, com histórico). Campos:
  - `prova.tentativas`, `prova.intervaloMs`, `prova.fallbackCrm1`, `prova.tagFalha` e `prova.etapaFalha` (nota, tag e etapa uma vez por inscrição);
  - `shortio.vidaDias` (expira: o link continua existindo e contando na conta);
  - `shortio.excluiDias` (`ttl`: o short.io apaga de vez; mínimo de 7 dias);
  - `shortio.urlExpirada`.
- **Compatível:** o bloco só aparece quando o serviço já devolve `shortio.excluiDias` (mfpi1209/inscricao-completa#33). Antes disso, a página fica como está.
- **Links antigos:** não mudam. Para apagá-los, use `scripts/shortio-apagar.js` do serviço (ensaio por padrão).

### 2026-11-30 — Inscrição - Automática desligada/religada vira Aviso do painel
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o alerta aos gestores (que o serviço manda por WhatsApp quando a inscrição automática se desliga sozinha) também deve aparecer nos Avisos do painel.
- **Como:** `inscricao_avisos.py`, no mesmo molde de `siaa_avisos.py`. O job `inscricao_avisos` (worker, a cada 60 s) lê `GET {INSCRICAO_API_URL}/api/orq/eventos` com `X-Painel-Token`, papel operar e só leitura, e transforma cada evento `automacao_desligada` em um aviso **urgente**. O corpo junta o motivo, quem desligou, os últimos códigos de erro, o resultado da regra no crm1 e o do WhatsApp aos gestores.
- **Religada:** quando chega o `automacao_ligada` seguinte, o mesmo aviso é reescrito como "religada", com prioridade normal, expiração em 7 dias e o resultado de reativar a regra no crm1. A leitura de cada pessoa é mantida.
- **Travas:**
  - chave `em#id` do evento + `pg_advisory_xact_lock`, para não duplicar;
  - só desligamentos das últimas 24 h viram aviso novo, para não despejar histórico;
  - destinatários exclusivos: por padrão os mesmos do SIAA (`INSCRICAO_AVISOS_DESTINATARIOS`, separados por vírgula, troca a lista). Lista vazia nunca vira aviso para todos;
  - serviço fora do ar ou resposta inesperada: nada muda;
  - textos escapados e lista branca de campos.
- **Liga/desliga:** ligado por padrão; `INSCRICAO_AVISOS=0` desliga. Não depende da trava `ALERTA_GESTORES` do serviço nem do crm1.
- **Testes:** `tests/test_inscricao_avisos.py`. A conferência foi feita com eventos gerados pelo código real do serviço (`automacao.js` + `alertas.js`).

### 2026-11-30 — Crédito de venda: rematrícula de Pós série 1 com Ganho no Bwipo conta como venda
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o RGM 50861140 (Rahi Costa, Bwipo #116846, Ganho, matrícula 25/11) aparecia com dono no Dashboard Bwipo, mas fora do ranking e da Minha Performance. O SIAA marca como **REMATRICULA** o curso novo de Pós de quem já tinha RGM, e a venda só contava NOVA MATRICULA, RECOMPRA e RETORNO. O usuário aprovou passar a contar esse caso.
- **Regra:** conta como venda, além dos três tipos, a linha com `tipo_matricula = REMATRICULA` **e** `serie = 1` **e** negócio/nível de Pós **e** RGM com negócio **Ganho no Pipeline Principal** do Bwipo (`bwipo_deals` + `bwipo_stages.is_won`, sem excluídos).
- **Não muda:** rematrícula de graduação continua fora (em novembro eram 41, todas da série 2 em diante e nenhuma com Ganho). Dono da venda, evasão e corte do repasse seguem as regras de sempre.
- **Onde:** `routes/comercial_rgm.py` → `_tipo_venda_sql(alias)` (fragmento SQL único, sem `%` nem chaves) usado em `_crgm_periodo_data` (base do ranking, `bwipo_painel_base` e Matrículas Oficiais), `_crgm_ciclo_dominant_prefix`, `_count_snap` e no card do RGM (`crgm_rgm_atribuicao`); `routes/minha_performance.py` no caminho de reserva (Kommo) de `_fetch_agent_matriculas`. Ficam como estavam os filtros das tabelas antigas do Kommo (`comercial_rgm_atual`, `mm_matriculados`) e o Match & Merge.
- **Conferência com dados reais (só leitura):** 01–30/11 passou de 1.386 para 1.390 RGMs (os 4 casos de Pós série 1 com Ganho, incluindo o 50861140; nenhum perdido); 01–18/10 ficou idêntico (928), então o caso de referência da Sabrina não muda.
- **Testes:** `tests/test_venda_rematricula_pos.py`.

### 2026-11-30 — Inscrição - Automática: régua cria automação e modelo no crm1 (gaveta "No crm1 e na Meta")
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** entrega 5 da régua: criar e editar as automações do crm1 e os modelos da Meta pela própria régua, "por enquanto só em teste".
- **Onde:** gaveta de edição de cada mensagem (aba Régua → Regras e mensagens → Editar), bloco **No crm1 e na Meta**, só para admin:
  - status da automação (ligada / desligada / falta, último envio) e do modelo na Meta (aprovado, em análise, recusado com o motivo);
  - **Usar um modelo aprovado** preenche modelo, cabeçalho, texto e botão; o Salvar continua sendo o `PUT orq/regua`;
  - **Criar modelo novo** → `POST orq/regua/modelos` (vai para a aprovação da Meta e já fica vinculado à mensagem), com exemplo e "o que vai no envio" para cada `{{n}}` e botão de link com `{{1}}`;
  - **Criar automação (desligada)** / **Atualizar automação no crm1** → `POST orq/regua/sincronizar/<mensagem>`;
  - **Ligar… / Desligar** → `POST orq/regua/estado/<mensagem>`; "Ligar" só com o modelo aprovado.
  - campos novos: **Variáveis no envio** (uma por linha) e **Canal do WhatsApp** (`regua.canalId`; vazio = todos, como a "Prova liberada").
- **Travas:** no serviço (`regua-crm1.js`) a automação nova nasce desligada e **automação ligada não é alterada** (409); no painel cada ação passa por `confirmar` com o efeito por extenso, e sincronizar fica bloqueado se o número de `{{n}}` do texto não bate com as variáveis no envio.
- **Proxy:** `GET orq/regua/modelos` (operar, lenta); `POST orq/regua/modelos` e `POST orq/regua/(sincronizar|estado)/<mensagem>` (admin, lentas).
- **Depende de:** rotas de integração do crm1 (`/api/integrations/inscricao/regua/*`, caiovpinheiro/backend_crm1#326) e da versão do serviço com `regua-crm1.js`. Sem elas, as ações devolvem o erro do serviço (404/502) e nada muda.
- **Simulação sem ler o crm1:** mensagem com estado `sem leitura` (automação vinculada, mas o crm1 não respondeu) aparece no celular como balão com o texto do modelo, tracejado e marcado "Não confirmado: o painel não leu o crm1"; o veredito a conta à parte ("+ N sem confirmar"), nunca em "Recebe N mensagens".
- **Testes:** `tests/test_inscricao_auto.py` (rotas novas e papel; varredura das rotas lê também `executar('<rota>')`; as ações no crm1 só saem por `confirmar`).
- **Correção junto:** o `close` da gaveta só limpa a edição se ela não foi reaberta (o evento chega depois e apagava a edição nova).

### 2026-11-28 — Inscrição - Automática: aba "Régua" (régua de comunicação viva e simulada)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** uma página na Inscrição - Automática que mostre, passo a passo, toda a comunicação com o aluno (fases do crm1, notas, tags, mensagens do WhatsApp e tempos), editável e "viva" numa simulação.
- **Dados:** `GET orq/regua` do serviço de inscrição (repo `inscricao-completa`, `packages/orquestrador/src/regua.js`): fases e eventos com as notas **geradas pelo código real** do serviço, tags, fase do crm1 de cada desfecho, mensagens ao aluno (modelo, texto, botão) e o estado de cada automação no crm1 (ligada / desligada / falta / sem leitura), cenários `{evento, min}` com os prazos da configuração. `?renovar=1` relê o crm1 (cache de 60 s no serviço).
- **Proxy (`routes/inscricao_auto.py`):** `GET orq/regua` para operar; `PUT orq/regua` só admin (tags, fases, prazos e `regua.mensagens`; o serviço valida e registra no histórico da configuração).
- **Tela:** nova aba de cima "Régua" (grupo `regua`, 7 abas agora), seção `insa-sec-regua` em `_inscricao_automatica.html`, JS em arquivo próprio `static/js/inscricao_regua.js` (`window.insaRegua`), carregado antes de `inscricao_automatica.js`, que o registra em `PAINEIS` e chama `ligar({ chamar, confirmar, ehAdmin, erroDe })`.
  - **Simulação "e se…"** (refeita a pedido: a 1ª versão, com cenários fixos, raias por fase e texto demais, ficou confusa): botões para forma de ingresso, como foi a inscrição (deu certo, loja recusou, falha técnica, dados faltando, já inscrito), quando o aluno abre a prova (30 min, 1 h, 6 h, 2 dias, nunca) e o resultado. A linha do tempo é calculada no navegador com os prazos da configuração (`acompanhamento`: lembrete, rodada rápida, reconsulta da Redação; prova de 60 min; janela de 14 dias) e os textos/tags/fases do `GET orq/regua`.
  - **trilha do aluno** (estilo mapa de metrô, 3ª rodada a pedido): uma parada por momento, com o tempo à esquerda ("+1 h 3 min"), uma bolinha com ícone (verde = o aluno recebe mensagem, vermelho = devia receber e não recebe, amarelo = automação desligada) e o título curto ("Inscrito", "Abre a prova", "Aprovado"); embaixo do título, os itens com o ícone da faixa (celular = aluno, quadro = card no crm1, engrenagem = serviço). Esperas de 30 min ou mais aparecem como trecho tracejado ("1 d de espera"). Clicar num item abre o detalhe (fase, tags, Situação, nota, texto da mensagem) logo abaixo da parada;
  - **celular ao vivo** à direita (fixo na rolagem): balões das mensagens que chegam e avisos das que não chegam, acompanhando o "ver acontecendo";
  - **comparar dois cenários**: dois blocos de "e se…" (o B começa igual ao A, trocando a abertura da prova) e duas trilhas lado a lado com o resumo de cada uma; o "ver acontecendo" anda nas duas pelo mesmo relógio. No modo comparar o celular sai;
  - resumo por trilha: quantas mensagens o aluno recebe, quais faltam e o tempo do formulário ao fim;
  - "Ver acontecendo" revela um momento a cada 1,6 s; "Próximo momento" e "Ver tudo";
  - "Regras e mensagens": tabela (quando, o que muda no card, mensagem com estado) com "Editar" só para admin: gaveta lateral (`<dialog>`) com tag, fase (lista do crm1, ou id quando não lido), prazo do lembrete e o vínculo da mensagem (automação, modelo, cabeçalho, texto, botão, atraso). Salvar manda só o que mudou e confirma pelo `confirmar` da página;
  - a régua carrega só ao abrir a aba (o ciclo de 5 s não recarrega); `inscricaoAutoSair` para o "ver acontecendo".
- **Não faz (próxima entrega):** criar/editar a automação e o modelo da Meta pelo painel; depende das rotas de integração do crm1 (`/api/integrations/inscricao/regua/*`, PR caiovpinheiro/backend_crm1#326).
- **Testes:** `tests/test_inscricao_auto.py` (62): rotas novas por papel, 7 grupos e `PAINEIS`, rotas chamadas pelos dois JS liberadas, ordem dos scripts e carga só ao abrir.

### 2026-11-28 — Fase 4: Dashboard Comercial Bwipo no front novo (`/app/bwipo_comercial`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar o dashboard comercial oficial (`_bwipo_comercial.html` + `bwipo_comercial.js`) para o front novo, com os mesmos números. As rotas `/api/bwipo/painel*` de `routes/bwipo_sync.py` não mudam; venda, dono da venda, evasão e conflitos continuam no servidor.
- **Tela nova (`frontend/src/paginas/BwipoComercial.tsx` + `paginas/bwipo-comercial/`):**
  - filtros numa linha: ciclo e turma comerciais (só preenchem De/Até e o nível, e já buscam, como `bwcCicloChanged`/`bwcTurmaChanged`), polo, nível, agente, De–Até e **Atualizar**. Polo, nível, agente e datas mexem num rascunho até o Atualizar; Atualizar sem mudança busca o painel de novo;
  - período inicial: meta/campanha mais recente (`/api/comercial-rgm/metas?categoria=matriculas` + `/api/premiacao/campanhas-periodos`), senão do dia 1 até hoje;
  - nenhuma consulta da tela tenta de novo sozinha (`retry: false`; produção usaria 2 novas tentativas, `tentarDeNovo` em `api.ts`);
  - `GET /api/bwipo/painel` só na abertura, no Atualizar, no ciclo/turma e depois de uma ação que grava (como a antiga). A cada resposta: YTD (`/extras`, mesmos parâmetros) e `POST /conflitos` (RGMs do recorte + período). Sem novas tentativas automáticas nessas rotas; `signal` do TanStack em todas as consultas;
  - destaque (matrículas, em curso, RGM fora do padrão, YTD), evasão com chips e lista, fora do padrão com prefixos e lista, conflitos com "Creditar para" e Desfazer, média diária, ticket, vs 6 meses e vs 1 ano;
  - matrículas por dia (clique filtra ranking, evasão e fora pelo dia; "limpar"), ranking (mesma conta do `_bwcRankingRows` ao filtrar dia), matrículas por agente (15 primeiros) e por polo;
  - detalhe do agente (CPF/telefone de `POST /contatos`, busca, CSV igual, Contagem), Consultar RGM (candidatos, fixar, Atualizar do candidato pelo mini-sync, desfazer, contar venda), Atualizar lead (`POST /mini-sync`: número do card ou RGM de 8 dígitos, escolha quando há vários), Duplicatas, Sem data, Diagnóstico e Sync agentes (admin);
  - confirmações e mensagens iguais às da antiga (fixar, desfazer, contar/deixar de contar). Mini-sync não tinha confirmação e continua sem.
  - **Quem vê o quê:** admin = `me.role === "admin"` (como `body[data-role]`). Só admin vê Contar venda/Deixar de contar e Sync agentes; o usuário comum nunca chama `contar-venda`, `sync-agentes`, `consultores` nem `meta-agente`.
- **Diferenças de propósito:**
  - gráficos em colunas/barras de CSS (sem `chart.js`): por dia em colunas clicáveis (era linha), por agente em barras proporcionais;
  - conflito sem decisão ganha a opção "Escolha o consultor" no seletor (na antiga, o primeiro consultor da lista não podia ser escolhido sem antes trocar);
  - avisos "Sincronizando…" viram estado do botão; erros e sucessos vão para o toast do front novo;
  - período de fallback com a data local (a antiga usava `toISOString`, que vira o dia depois das 21h);
  - Ver Performance abre `/#minha_performance` sem o consultor pré-selecionado;
  - o atalho "Atualizar" ao lado da busca de RGM no ranking saiu (repetia o "Atualizar lead"); o botão "Atualizar lead" fica na linha de ferramentas.
- **Não reproduzido (fica na tela atual; o botão "Mais na tela atual" abre `/#bwipo_comercial`):** Metas (modal de metas e meta do consultor), Editar consultores (nome, ocultar, excluir, tombamento, depara Bwipo), Upload, Sync Kommo, Histórico, Congelar, + Novo ciclo, + Nova turma, Ver turmas e Solicitações (com o selo de pendentes). São painéis do Comercial antigo (`comercial_rgm.js`) que a antiga só reaproveitava, ou editores grandes; ficam para uma etapa própria. Nenhum número da tela depende deles.
- **Menu antigo:** o item continua na tela antiga até o usuário aprovar (`TELAS_APROVADAS` segue só `page_views`).
- **Testes:** `paginas/BwipoComercial.test.tsx` (37: formato, carga e período, números, título, erro/403/vazio, filtros e URLs exatas, ciclo/turma, ranking e dia, polos, evasão, fora do padrão, conflitos com confirmação e corpos, consultar RGM, mini-sync, detalhe do agente, duplicatas, sem data, diagnóstico, sync agentes, modo comum, contagem exata do painel/extras/conflitos depois de gravar e uma chamada só em erro 500 com a regra de novas tentativas de produção) e `tests/test_front_novo.py::test_bwipo_comercial_migrado_mas_menu_antigo_ainda_na_tela_antiga`.

### 2026-11-28 — Fase 4: Minha Performance no front novo (`/app/minha_performance`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a Minha Performance (home dos consultores) para o front novo, com os mesmos dados, números e regras de quem vê o quê da antiga (`_minha_performance.html` + `minha_performance.js`). `routes/minha_performance.py` não muda.
- **Tela nova (`frontend/src/paginas/MinhaPerformance.tsx` + `paginas/minha-performance/`):**
  - **quem vê o quê (igual à antiga):** consultor vê o próprio `kommo_user_id` (sem vínculo: aviso, nenhuma busca); login do Suporte Comercial sem Premiação vê a equipe (`suporte_equipe=1`); admin ou quem tem `premiacao_admin` escolhe a equipe, o suporte individual ou os demais agentes e começa na equipe. Só esses chamam `/api/minha-performance/agentes`. `?uid=` abre direto num consultor (o `navigateToPerformance` da antiga);
  - **filtros numa linha:** consultor, Voltar ao meu painel, campanha (com Ativa/Histórica), abas Performance × Minhas matrículas e Atualizar à direita;
  - **insights (~1 s):** só ao abrir, trocar consultor ou campanha, e no Atualizar (que refaz só insights e histórico). Na visão de suporte, a mesma mescla da antiga com `/api/comercial-rgm/data` (e o período de meta mais recente quando o da campanha não tem vendas) e o calendário pelo gráfico por dia (`formato.ts`, funções puras com teste);
  - **Performance:** saldo, potencial, nível, matrículas, dias e medidor; níveis de meta; PIX do dia; ranking; conquistas; desbloqueie; momentum com minigráficos; sequência e heatmap; calendário; progresso por faixa; resumo financeiro; timeline; campanhas anteriores. Na visão de suporte: painel do time (meta, KPIs, matrículas por dia), PIX e calendário, como na antiga;
  - **Minhas matrículas:** período padrão = meta mais recente (ou mês corrente); De/Até só valem no Filtrar (Limpar e Aplicar meta também buscam); oficiais com pílulas, busca, marca de fora do padrão e "Contar venda/Desfazer" só admin; minha lista com adicionar (oficiais, sync Bwipo com escolha no 409, manual), editar e excluir, com as mesmas validações e mensagens; solicitações de ajuste com lista e envio.
  - **Gráficos:** `chart.js` 4.4.7 (a versão do painel antigo, só barras, linhas e área), com textos e grade nas cores do tema (`corCss`) e refeitos ao trocar o tema (`useTema` observa a classe do `<html>`). A tela é carregada sob demanda (`lazy` em `telas.tsx`), para o chart.js não pesar no pacote principal.
- **Telas sob demanda (`App.tsx`):** toda tela vai num `Suspense` dentro de `componentes/ErroTela.tsx` (error boundary com `key` da rota). Se o pacote da tela não carregar (ex.: deploy novo), aparece "Não deu para abrir esta tela." com Recarregar, e o menu continua. As próximas telas com `lazy` só se registram em `TELAS_NOVAS`.
- **Diferenças de propósito:**
  - medidor do saldo e anel do PIX viraram número + barra (mesmos números e textos); sem contagem animada, confete nem brilho;
  - a mensagem do saldo vem com HTML do servidor: só `<br>` e negrito viram elementos, o resto fica texto (a antiga usava `innerHTML`);
  - calendário: a dica do dia vai no `title` (sem o balão flutuante);
  - `alert`/`confirm`: erros de validação e de servidor aparecem no próprio formulário; avisos de sucesso no toast; excluir continua com `confirm`;
  - erro do servidor aparece na tela (a antiga mostrava "Erro ao carregar dados." ou "Nenhuma campanha ativa" para um 400 de agente não vinculado);
  - a lista de campanhas é lida uma vez (a antiga relia a cada troca);
  - trocar consultor ou campanha fecha a aba Minhas matrículas e a desmonta: ao reabrir, o De/Até, a busca e as pílulas voltam ao período padrão (a antiga mantinha as datas digitadas no DOM); a aba escondida não busca nada;
  - selo da fila de aceites do PIX e posição no quadro do ranking sem medalha seguem a antiga.
- **Menu antigo:** o item continua na tela antiga até o usuário aprovar (`TELAS_APROVADAS` segue só `page_views`).
- **Testes:** `paginas/MinhaPerformance.test.tsx` (37; inclui os casos negativos: `?uid=` ignorado para consultor e suporte, Premiação sem admin não conta venda, Desfazer com DELETE, aba escondida sem busca, tema dos gráficos) e `componentes/ErroTela.test.tsx` (1): regras puras, consultor (URLs exatas, números de cada bloco, troca de campanha, Atualizar, sem vínculo, sem campanha, erro), admin/Premiação/suporte (equipe por padrão, mescla do Comercial e o recuo de período, escolher e voltar, `?uid=`, suporte sem a lista de agentes) e Minhas matrículas (período padrão, contagens, Filtrar/Limpar/Aplicar meta, contar venda, adicionar com validações, erro ao salvar, sync Bwipo, editar/excluir, ajustes, erro da lista). `chart.js` é trocado por um falso nos testes para conferir os dados dos gráficos. Total no vitest: 158.

### 2026-11-28 — Fase 4: Dashboard (home) no front novo (`/app/dashboard`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a home de quem não é comercial (`_dashboard.html` + `dashboard.js`) para o front novo, no visual novo, com os mesmos números. As rotas de `routes/dashboard.py`, `kommo_sync.py` e `upload.py` não mudam.
- **Tela nova (`frontend/src/paginas/Dashboard.tsx` + `paginas/dashboard/`):**
  - **Quem vê o quê (pela categoria do `/api/me`, como o `loadDashboard`):** supervisor comercial e supervisor acadêmico veem um aviso com link para `/#dashboard` (painel deles não migrado) e a tela não busca nada da home; acadêmico vai direto para Meus Atendimentos se tiver a página, senão vê os 4 atalhos; os demais, o Dashboard Acadêmico. As rotas são todas da página `dashboard`, sem modo admin.
  - **Funil de vendas:** `funnel-live` + `new-leads-today` ao abrir; ao terminar o funil, `yesterday-summary` (ou `funnel-yesterday`). KPIs (novos hoje, ganho ontem com leads e tendência, total, aceites com delta, conversão), etapas em destaque, visualização em barras com Perdidos. Funil "aquecendo": pergunta de novo sem forçar em 4 s e depois a cada 5 s, até 30 vezes (como `_dashPollFunnelWarm`); limite de 2 min por pedido; aviso de demora aos 8 s. "Atualizar" força (`?force=1`) só funil, leads de hoje e ontem. Não há atualização periódica (a antiga também não tinha).
  - **Fonte de dados** (`/api/dashboard`), **matrículas por tipo** (Total, Novos = calouros+regresso+recompra com sub-cartões, Rematrículas/Veteranos, "!" com a regra), **situação** (cartões clicáveis, select no cabeçalho, transferências recebidas sob demanda), **saúde financeira** (só com `has_data`; cartões levam à Inadimplência), **polo** (nomes canônicos por `nomePolo`, cópia de `normalizePoloDisplay`), **nível**, **turma/ciclo**, **evolução** (chart.js, agregado/detalhado, clique no mês abre os dias) e **comparação de ciclos**.
  - **Filtros:** ciclo (salvo em `localStorage["dash_ciclo_v2"]`; vale se ainda existe, senão o mais recente), nível e situação aplicam na hora, como na antiga; Limpar volta ao ciclo mais recente e zera o resto.
  - **Servidor:** `/api/dashboard/students` é chamada uma vez por combinação de filtros (abertura = 1 chamada). Os blocos buscam um de cada vez, como o `_stuRefreshFiltered`: alunos → evolução → saúde → ciclos. Nenhuma consulta da tela tenta de novo sozinha. Todos os pedidos usam o `signal` do TanStack Query.
  - **chart.js 4.4.7** (versão exata do painel antigo), registrado só com `LineController`, `LineElement`, `PointElement`, `CategoryScale`, `LinearScale` e `Tooltip`. Cores das séries e da grade vêm das variáveis `--grafico-*` de `estilo.css`, lidas na hora; o gráfico redesenha ao trocar o tema. Novas variáveis: `--positivo`, `--negativo`, `--aviso`, `--destaque`, `--fundo-positivo`, `--texto-sobre-cor`, `--funil-<etapa>`.
  - **Carga sob demanda:** `telas.tsx` registra o Dashboard com `lazy()` e `App.tsx` envolve a tela em `Suspense` ("Carregando…"), para o chart.js sair do bundle principal (build de 28/11: `index` 261 kB / 82 kB gzip; pedaço `Dashboard` 203 kB / 66 kB gzip, com o chart.js).
- **Diferenças de propósito:**
  - período (De/Até) só vale no "Aplicar" (a antiga buscava a cada data mexida, refazendo a rota pesada);
  - trocar qualquer filtro fecha o mês aberto no gráfico (a antiga ficava na granularidade diária sem o mês, um estado quebrado);
  - os ciclos buscam de novo quando o nível muda por qualquer caminho, inclusive o clique em Graduação/Pós (a antiga só no `applyDashboardFilters` e mostrava ciclos do nível anterior); com o mesmo nível não buscam de novo; a saúde financeira não busca de novo quando só o período muda (a rota não usa período);
  - `new-leads-today` vai uma vez na abertura (a antiga chamava duas);
  - na abertura, `/api/dashboard`, funil, leads de hoje e `ciclos-distinct` saem juntos (a antiga esperava o `/api/dashboard` antes dos outros); a cadeia pesada (alunos → evolução → saúde → ciclos) continua um bloco por vez;
  - "Atualizar" e "Tentar novamente" ficam desligados enquanto o funil aquece (a antiga os religava e deixava forçar no meio das tentativas);
  - erros do servidor aparecem na tela (fonte, alunos, evolução, saúde, ciclos, transferências); a antiga deixava em branco ou só no console;
  - sem a animação de contagem dos números e sem o selo de filtros do cabeçalho (os selects já mostram; a barra "Filtrando por" e a legenda do gráfico continuam); conversão com vírgula (`25,0%`).
- **Não reproduzido:** os painéis de supervisor comercial e acadêmico (`_dashboard_supervisor*.html`, `dashboard_supervisor*.js`): ficam no painel atual, com link na tela nova.
- **Menu antigo:** o item Dashboard do `_sidebar.html` continua na tela antiga até a aprovação; `tests/test_front_novo.py` ganhou `test_dashboard_migrado_mas_menu_antigo_ainda_na_tela_antiga`.
- **Testes:** `paginas/Dashboard.test.tsx` (46: inclui desistir após as tentativas, sair da tela no aquecimento e gráfico destruído ao sair/trocar o tema; chart.js falso que guarda a configuração do gráfico). `menu.test.tsx` usava `dashboard` como exemplo de tela não migrada; passou a usar Avisos.

### 2026-11-28 — Fase 4: Inadimplência no front novo (`/app/inadimplencia`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a tela Inadimplência (`_inadimplencia.html` + `inadimplencia.js`) para o front novo, com os mesmos números. As rotas de `routes/inadimplencia.py` não mudam.
- **Tela nova (`frontend/src/paginas/Inadimplencia.tsx` + `paginas/inadimplencia/`):**
  - filtros numa linha (competência, últimos meses, data inicial e final), Limpar e **Aplicar** à direita. Só um filtro vale por vez, com as regras da antiga: trocar meses limpa competência e datas, trocar competência limpa as datas, trocar data limpa a competência; no Aplicar, datas > competência > meses;
  - buscas iguais ao `loadInadimplencia`: `list`, `atual`, `comparar` (ou `comparar-periodo` com competência), `evolucao` e `reincidencia` (sem a competência), com os mesmos parâmetros e na mesma ordem; havendo snapshots, `evolucao-por-mes`. `competencias` busca na abertura e depois de apagar. Os pedidos usam o `signal` do TanStack Query;
  - indicadores (taxa atual, inadimplentes com a variação "vs 7d" do `/comparar` sem competência, em curso);
  - "Comparar 2 datas" (abre com o resultado automático; Comparar usa as datas do cartão e não manda a que estiver vazia; elas começam em 7 dias atrás e hoje em UTC, como a antiga), reincidência (4 faixas e o resumo), evolução (linha, botões 7d/30d/90d/Tudo que refazem só a evolução com `days=N&recent_months=all`; Aplicar desliga o botão), comparativo por competência (barras, campo Dia só redesenha; quando falta o dia, a barra fica mais clara e o rótulo ganha "(últ.)" em cinza; sem datas, o Dia fica vazio) e histórico;
  - **única escrita:** Apagar no histórico, com o mesmo `confirm` ("Apagar snapshot X?\nEsta ação não pode ser desfeita.") e o mesmo `alert("Erro: …")`; depois recarrega a tela toda, competências inclusive.
- **Gráficos:** `chart.js` 4.4.7 exato (o mesmo do painel antigo), registrado só com linha, barras, escalas, preenchimento e tooltip (`paginas/inadimplencia/grafico.ts`). As cores vêm das variáveis `--grafico-*` de `estilo.css` (claro e escuro), e os gráficos se redesenham quando o tema muda. A tela é carregada sob demanda (`lazy` em `telas.tsx`, `Suspense` em `App.tsx`), então o chart.js fica num pedaço à parte e não pesa no pacote principal.
- **Quem vê:** todas as rotas exigem só a página `inadimplencia` (não há modo admin na antiga nem no servidor); usuário comum com a página vê a mesma tela, Apagar inclusive.
- **Diferenças de propósito:**
  - os filtros de cima só buscam no Aplicar (a antiga buscava a cada troca de select ou data, e digitar uma data disparava várias buscas com a reincidência, que é pesada). Aplicar com os mesmos filtros busca de novo, como a antiga;
  - o comparativo por competência busca assim que a lista chega (a antiga esperava as cinco rotas);
  - competências buscam só na abertura e depois de apagar (a antiga buscava de novo a cada Aplicar e Limpar);
  - os botões 7d/30d/90d/Tudo não põem o Aplicar em "Aplicando…" (só a evolução busca);
  - erro do servidor aparece na tela: na lista (no lugar do vazio), na comparação, nos gráficos e no resumo da reincidência (a antiga só escrevia no console);
  - sem snapshots, os indicadores mostram "—" (a antiga deixava os números da busca anterior);
  - o aviso de data sem upload usa ícone no lugar do "⚠"; filtros sobem para a primeira linha e os indicadores ficam abaixo.
- **Menu antigo:** o item continua na tela antiga até a aprovação (`TELAS_APROVADAS` segue `{"page_views"}`).
- **Testes:** `paginas/Inadimplencia.test.tsx` (37: inclui datas vazias no Comparar, troca de tema, saída da tela e faixa sem "Aplicando…"), com `chart.js` falso que guarda a configuração de cada gráfico (rótulos, valores, tooltips e marcas "(últ.)").

### 2026-11-28 — Fase 4: Ferramentas em iframe no front novo (comparar_cursos, recomendacao_cursos, localizacao_polos, info_cursos)
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** migrar as 4 telas de ferramentas (`_ferramentas.html` + `ferramentas.js`). Nenhuma rota Python muda.
- **Antigo → novo:** cada tela antiga é um iframe cujo `src` é `/static/eduit/app.html#<hash>` (fixo no JS, sem servidor nem variável de ambiente): `comparar`, `recomendacao`, `localizacao`, `informacoes-cursos`. A nova usa exatamente os mesmos endereços (`paginas/Ferramentas.tsx`).
- **Componente reutilizável (`paginas/ferramentas/FerramentaIframe.tsx`):** iframe com `title` acessível, sobreposição discreta "Carregando…" até o `load` (volta ao trocar a URL) e, sem URL, aviso amigável em cartão (sem iframe).
- **Tela cheia:** `telas.tsx` exporta `TELAS_CHEIAS`; nessas telas a `Estrutura` tira o padding do `main` e dá à coluna `h-dvh`, então o iframe encosta nas bordas e a altura é a janela menos a barra de cima (a antiga usava `calc(100vh - 56px)`).
- **Diferenças de propósito:** fundo do iframe e da sobreposição seguem o tema (a antiga fixava `#0f172a`); a antiga mantinha o iframe montado enquanto escondido (guardava o estado ao trocar de aba) e a nova remonta e recarrega a cada visita; o estado "não configurada" é do componente (hoje as 4 URLs são fixas, então não aparece na prática).
- **Menu antigo:** os links do `_sidebar.html` continuam como estão, até aprovação.
- **Testes:** `paginas/Ferramentas.test.tsx` (10): URL e `title` de cada tela, carregando → carregado, permissão, nenhuma rota extra além da casca, tela cheia, sem URL, troca de URL.

### 2026-11-28 — Fase 4: Repasse no front novo (`/app/repasse`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** migrar a tela Repasse para o front novo, no visual novo, com os mesmos números e o mesmo comportamento da antiga (`_repasse.html` + `repasse.js`). As APIs de `routes/repasse.py` não mudam.
- **Tela nova (`frontend/src/paginas/Repasse.tsx` + `paginas/repasse/`):**
  - filtros numa linha (ciclo, turma dependente do ciclo, tipo com "Mensalidade" por padrão, taxa), Limpar, Atualizar e **Buscar** à direita;
  - **Buscar explícito:** os selects mexem num rascunho; só o Buscar aplica (a rota de agentes é pesada, sem cache, e produção tem 1 worker com 4 threads). A primeira busca é automática. Buscar e Atualizar buscam de novo só agentes, planilha e matriculados (como o `repLoad`), nunca filtros nem taxa; os pedidos usam o `signal` do TanStack Query para cancelar o que ficou velho;
  - **Limpar** (como o `repReset`): filtros de cima ao padrão e aplicados, busca de consultor limpa, e planilha e matriculados recriados (busca, página, pagamento, mês, dia, nível e tipo "NOVA MATRICULA");
  - KPIs (Recebido e Consultores só admin), cartões de consultor no lugar do carrossel (iniciais, selo "1", alunos, barra, recebido só admin, repasse) com busca no cliente; clique abre o detalhe (RGM, tipo, turma, ciclo, valor recebido só admin, repasse) com busca;
  - admin: planilha e matriculados paginados (50) com busca de 300 ms, filtros próprios dos matriculados e links CSV com os mesmos parâmetros;
  - consultor: abre direto no próprio detalhe, banner "Seus dados", sem planilha, matriculados e CSV, taxa só leitura.
- **Diferenças de propósito:**
  - a primeira busca é automática (a antiga esperava o Buscar); depois, só o Buscar aplica, e ele fecha o detalhe, como o `repLoad`;
  - cartões em grade no lugar do carrossel (sem as setas);
  - taxa inválida mostra aviso na tela (não `alert`) e os números ficam com a última taxa válida; "Taxa salva." aparece ao lado do campo (não no toast);
  - matriculados: `ciclo_mat` só vai depois de escolhido (antes, o servidor usa o mais recente e a tela o mostra); mês ou nível que some das opções sai do filtro;
  - CSV por link: se o servidor falhar, aparece a resposta dele (a antiga dava `alert`);
  - erro do servidor aparece na tela e dentro da planilha, dos matriculados e do detalhe.
- **Taxa:** o repasse continua calculado no navegador (valor × taxa), e muda na hora em que se digita; "Salvar taxa" (ou Enter) faz `PUT {taxa}` só para admin.
- **Menu antigo:** o item Repasse do `_sidebar.html` **continua** na tela antiga até o usuário aprovar. `tests/test_front_novo.py` passou a checar o link novo só para `TELAS_APROVADAS` (hoje `page_views`); ao aprovar uma tela, ela entra nessa lista no mesmo PR que troca o link.
- **Testes:** `paginas/Repasse.test.tsx` (27). Os testes do menu, da busca e da casca usavam Repasse como exemplo de tela antiga; passaram a usar Meus Atendimentos, e o menu ganhou um teste de que Repasse abre em `/app/repasse`.

### 2026-11-28 — Fase 4: menu do painel atual abre a tela nova de Uso do Dashboard
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o usuário comparou as duas telas em produção e aprovou trocar o link. Publicado depois do visual novo (entrada abaixo), para ninguém cair na casca antiga.
- **Mudança:** no `_sidebar.html`, o item "Uso do Dashboard" (TI) agora é `href="/app/page_views"`, sem o `onclick="navigate(...)"`. A tela antiga continua no código e abre por `/#page_views`, para quem tiver o link salvo.
- **Regra para as próximas telas:**
  1. a tela entra em `TELAS_NOVAS` (`frontend/src/telas.tsx`) e é publicada;
  2. o usuário compara em produção e aprova;
  3. o item do `_sidebar.html` passa a `href="/app/<tela>"`.
  A tela antiga (partial, JS, `include` no `index.html`) só sai na Etapa 5. `tests/test_front_novo.py::test_menu_antigo_leva_as_telas_migradas_ao_front_novo` falha se uma tela de `TELAS_NOVAS` ficar com o link antigo no menu.
- **Não muda:** a permissão (o item só aparece para quem tem `page_views`; a API continua só admin) e o registro de uso (a tela nova registra a abertura).

### 2026-11-27 — Fase 4: visual novo do front (`/app/`) — menu agrupado, fixadas no banco, busca Ctrl K
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o usuário achou feia a casca da etapa 2 e quis um visual novo, moderno, com as cores do eduit e as funções atuais. Entre 3 propostas, escolheu a **C** (menu lateral agrupado, com fixadas) mais a busca Ctrl K e as barras de proporção da A. Desenho: `docs/superpowers/specs/2026-11-27-visual-novo-front-design.md`; plano: `docs/superpowers/plans/2026-11-27-visual-novo-front.md`.
- **Menu (`frontend/src/componentes/MenuLateral.tsx`):**
  - estrutura: marca, botão "Buscar tela" (Ctrl K), Fixadas ou Mais usadas, Geral, grupos com ícone que abrem e fecham, usuário e Sair no rodapé;
  - o estado aberto/fechado fica em `localStorage["eduit-menu-grupos"]`, e o grupo da tela atual sempre abre;
  - no celular vira gaveta (`h-dvh`), aberta pelo botão "Menu" da barra de cima, que é uma barra só.
- **Barra de cima (`BarraTopo.tsx`):** grupo, título da tela, estrela para fixar (só em tela migrada e visível no menu), sino com os não lidos (`/api/avisos/nao-lidos`, a cada 2 min; o clique leva a `/#avisos`) e tema. A tela não repete o título; as ações (Atualizar) ficam na própria tela.
- **Fixadas:**
  - **Banco:** tabela `nav_fixadas` (`user_id` → `app_users` ON DELETE CASCADE, `page`, `ordem`; PK `(user_id, page)`), criada em `db._ensure_nav_fixadas_table()` no boot. Só criação.
  - **API (`routes/fixadas.py`, rotas do próprio usuário):**
    - `GET /api/me/fixadas` devolve `{fixadas, mais_usadas}`. Mais usadas = top 3 de `page_views` em 30 dias.
    - `PUT /api/me/fixadas` com `{paginas}` substitui a lista. São no máximo 8, sem repetir, todas conhecidas e visíveis; senão, 400.
    - Login 0: GET devolve listas vazias e PUT dá 400.
    - Erro de banco no GET devolve 200 com listas vazias, para o menu nunca quebrar.
  - **Regra de visibilidade:** `navegacao.Menu.visivel(p)` = `pode(p)`, e o grupo de `p` está visível em `secoes()`. Fixadas e Mais usadas seguem essa regra; o front ainda cruza com os itens do próprio menu. Assim, ninguém fixa nem vê tela que o menu esconde (ex.: TI para não admin), e uma permissão tirada faz a fixada sumir sozinha.
  - **Front (`frontend/src/fixadas.ts`):** atualização otimista. As mutações rodam em série (`scope`) e, no fim, a lista é relida do servidor. Um erro volta a lista e mostra aviso discreto (`role="status"`). Resposta fora do formato vira `null`, e a seção some sem derrubar o menu.
- **Busca (`BuscaTelas.tsx`, `busca.ts`):** Ctrl/Cmd+K em qualquer lugar. Ignora acento e maiúscula, e "começa com" vem antes de "contém". Lista só as telas do menu. Usa teclado (setas, Enter, Esc, Tab preso no diálogo) e devolve o foco ao fechar. Tela migrada abre em `/app/<tela>`, as demais em `/#<tela>`.
- **Uso do Dashboard no visual novo:** períodos em pílulas e cartões "Acessos", "Telas usadas: N de M telas" (M = linhas das duas tabelas) e "Telas sem uso". A tabela ganha uma barra proporcional aos acessos, em que a maior linha vale 100%.
- **Estilo:** rótulos em sentença normal (`.rotulo` sem caixa alta), com os tokens de cor de `estilo.css` para os temas claro e escuro. Ícones Material Symbols por grupo: comercial `trending_up`, acadêmico `school`, premiações `emoji_events`, ferramentas `construction`, vocacional `explore`, meta `campaign`, chamados `support_agent`, TI `memory`, sistema `settings`.
- **Não muda:** o painel atual em `/`, as permissões das APIs e o registro de uso.
- **Processo:** construído tarefa a tarefa por agentes, cada uma com revisão própria, e depois uma revisão do ramo inteiro com uma rodada de correções (barra única no celular, aviso de erro, `h-dvh`, PUTs em série, validação da resposta, estrela pela regra `visivel`, Esc com busca e gaveta, rótulos).
- **Testes:**
  - `tests/test_fixadas.py`, mais `visivel` em `tests/test_navegacao.py`.
  - No front: `fixadas.test.tsx`, `componentes/casca.test.tsx`, `busca.test.ts`, `componentes/BuscaTelas.test.tsx`, `paginas/UsoDoDashboard.test.tsx` e `menu.test.tsx` (86 testes no vitest).

### 2026-11-27 — Modernização, Fase 4, etapa 3: primeira tela no front novo (Uso do Dashboard, `page_views`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** tela piloto da migração. A escolhida é só de leitura e só de admin, então ninguém da operação é afetado.
- **Tela nova (`frontend/src/paginas/UsoDoDashboard.tsx`):** mesma API (`/api/page-views/stats`), mesmos filtros (Hoje, 7, 15 e 30 dias, com 30 como padrão, e datas livres com "Aplicar"), os mesmos 3 indicadores e as mesmas duas tabelas da tela antiga (`_page_views.html` + `page_views.js`).
  - **Melhorias:** erro do servidor aparece na tela (a antiga ficava em branco); "Atualizando…" enquanto busca.
  - **Não muda:** os números, a API, a permissão (só admin, conferida no servidor).
- **Registro de uso:** toda tela do front novo registra a abertura em `/api/track-page-view` (`frontend/src/rastreio.ts`, `App.Tela`), igual ao `trackPageView` do `utils.js`. Sem isso, as telas migradas sumiriam deste mesmo relatório. É um registro por abertura, conferido no navegador.
- **Onde abre:**
  - No menu do front novo (`/app/`), "Uso do Dashboard" já leva a `/app/page_views`.
  - No painel atual, o item continua abrindo a tela antiga. A troca do link antigo entra num PR separado, depois de a tela nova ser aprovada.
- **Conferido em 27/11:** com a mesma resposta da API entregue às duas telas no painel local, indicadores, tabelas, selos e datas saíram iguais, linha por linha. Em produção, a API dos 30 dias trouxe 2076 acessos, 57 páginas com acesso e 21 sem acesso; as duas telas leem essa mesma resposta.
- **Testes:**
  - **Tela** (`UsoDoDashboard.test.tsx`): 30 dias no início, indicadores, preset, datas só com "Aplicar", Atualizar, período vazio, 403, erro 500, registro de uso, quem não tem a página não abre nem chama a API, link do menu.
  - **Também:** `rastreio.test.ts` e `datas.test.ts`. São 32 testes no front.

### 2026-11-27 — Modernização, Fase 4, etapa 2: esqueleto do front novo (React + TypeScript) em `/app/`
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** segunda etapa do plano de separar o front do back (ver a entrada da etapa 1, logo abaixo).
- **Onde fica:** `frontend/`, com Vite 5, React 18, TypeScript, React Router 6 (modos v7 ligados), TanStack Query 5 e Tailwind 3. As versões são exatas no `package.json`, com `package-lock.json`.
- **Como é servido (`routes/front_novo.py`):** o próprio Flask serve o build em `/app/`, no mesmo endereço do painel. Login, cookie de sessão e permissões são os mesmos, e não há CORS.
  - `/app/assets/*`: cache de 1 ano (nome com hash).
  - Qualquer outro `/app/...`: o `index.html`, sem cache, porque as rotas são do React Router.
  - Sem login: vai para o login, inclusive o JS e o CSS.
  - Sem build: 503 explicando.
  - As rotas `/app` estão em `permissoes.ROTAS_SEM_PAGINA` como casca, igual ao `/`. Os dados continuam vindo das mesmas `/api/` com a mesma permissão.
- **Build:**
  - **Dockerfile:** uma etapa `node:22-slim` faz `npm ci` e `npm run build`; a imagem final continua `python:3.14-slim` e só copia o `frontend/dist`. Node não vai para produção.
  - **CI:** o job `front` roda tipos, testes (vitest) e build, e o deploy depende dele, como do pytest. No PR, o job `imagem-pr` monta a imagem inteira sem publicar.
  - **Versão do Node:** o teste exige a mesma no CI e no Dockerfile.
  - `frontend/node_modules` e `frontend/dist` ficam fora do Git.
- **Menu (`frontend/src/menu.ts`):**
  - **Quem vê o quê:** vem do `/api/me` (bloco `nav`, que agora inclui `grupos`, com as telas de cada grupo na ordem). O front só decide a ordem dos grupos, o nome e o destino.
  - **Destino:** tela registrada em `TELAS_NOVAS` (`frontend/src/telas.tsx`) abre em `/app/<tela>`; as demais abrem no painel atual (`/#<tela>`).
  - **Grupo escondido:** as telas dele também somem do menu, como no menu atual.
  - **Nomes:** `frontend/src/titulos.ts` é cópia de `PAGE_TITLES` (`static/js/utils.js`), e um teste exige que os dois sejam iguais.
- **Visual:** os mesmos tokens de cor e as mesmas fontes do `_head.html` (`frontend/src/estilo.css`, `tailwind.config.js`). O tema claro/escuro usa a mesma chave `eduit-theme`, então segue o que a pessoa escolheu no painel.
- **Como migrar uma tela (etapas 3 e 4):**
  1. criar o componente em `frontend/src/paginas/`;
  2. registrar em `TELAS_NOVAS` com o nome da página (`helpers.ALL_PAGES`);
  3. a rota só abre para quem tem a página no `/api/me`.
  O painel antigo continua no ar até a tela nova ser aprovada.
- **Dev local:**
  - `npm run dev` em `frontend/` sobe o Vite na 5173, com proxy de `/api`, `/login` e `/static` para o Flask na 5001.
  - **Windows:** a pasta do projeto dentro do Claude-Data passa do limite de 260 caracteres de caminho, e o `npm install` falha no `esbuild`. Para testar, rodar o npm numa pasta curta (ex.: `%TEMP%r`) e trazer `package-lock.json` e `dist/` de volta. CI e Docker rodam em Linux e não têm o problema.
- **Não muda:** o painel atual em `/`, os templates, o `static/` e as APIs. Ninguém tem link para `/app/` ainda.
- **Testes:**
  - `frontend/src/*.test.ts(x)`: 14 testes.
    - **Cliente da API:** 401 vai para o login, 403 vira aviso de permissão, erro sem JSON, cabeçalhos.
    - **Menu:** consultor comercial, Minha Performance no Comercial, grupo escondido, subpermissão, tela migrada.
    - **App:** menu pelo `/api/me`, tela inexistente, falha do `/api/me`.
  - `tests/test_front_novo.py`:
    - **Rotas do Flask:** index sem cache, rotas do React, assets imutáveis, 404, não sai da pasta, sem login, sem build.
    - **Menu:** nomes iguais ao painel atual, toda tela do menu com nome, grupos do front que existem no servidor.
    - **Build:** Dockerfile e versão do Node.

### 2026-11-27 — Modernização, Fase 4 (separar front e back), etapa 1: regra do menu no servidor e bloco `nav` no `/api/me`
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** separar o front do back sem reescrever. O plano aprovado tem cinco etapas:
  1. a regra do menu sai do Jinja e passa a ser servida pela API;
  2. esqueleto React + TypeScript (Vite) em `frontend/`, servido pelo próprio Flask em `/app/`, no mesmo endereço (login, cookie e permissões iguais, sem CORS);
  3. uma tela piloto só de leitura;
  4. as demais telas, uma por PR, com a antiga no ar até a nova ser aprovada;
  5. a virada: o front novo passa a abrir em `/` e os templates saem.
- **Ponto de partida:** a permissão de cada `/api/` já é conferida no servidor desde 26/11 (`permissoes.py`, com teste). O menu só decide o que aparece; não protege nada. Por isso o front separado não abre acesso novo.
- **`navegacao.py` (novo):** `carregar_usuario()` (era `app._nav_load_user_data`) e `Menu` com:
  - `pode(page)`, que era o `nav_can`;
  - `pagina_inicial`, `paginas_permitidas()` e `para_api()`;
  - `secoes()`, com os grupos do menu lateral que antes eram 12 `{% set _show_... %}` no `_sidebar.html`.
- **O Jinja continua igual:** `app.inject_nav_perms` entrega os mesmos nomes (`nav_can`, `nav_is_admin`, `nav_initial_page`, `nav_allowed_pages`...) a partir de `Menu`, mais `nav_secoes`. O `_sidebar.html` lê os grupos de `nav_secoes.<grupo>`. Os nomes antigos do `app.py` (`_NAV_ALWAYS`, `_NAV_ADMIN_ONLY`, `_NAV_KNOWN_PAGES`, `_nav_load_user_data`) apontam para o módulo.
- **`/api/me`:** ganhou o bloco `nav` (`is_admin`, `is_comercial`, `is_suporte_comercial`, `pagina_inicial`, `paginas`, `secoes`). Os campos antigos ficam exatamente como estavam, porque 7 telas antigas os leem.
- **Regra para mexer no menu:** grupo ou tela nova do menu entra em `navegacao.GRUPOS` / `helpers.ALL_PAGES`, não em expressão no template. Assim o menu antigo e o front novo não divergem.
- **Não muda:** quem vê qual tela, a tela inicial de cada perfil e as permissões das APIs. Conferido em 27/11: o HTML de `/` saiu idêntico byte a byte entre a `master` e a versão nova (admin local).
- **Testes:** `tests/test_navegacao.py` compara com uma cópia congelada do código anterior numa grade de 972 perfis (papel × categoria × login × conjunto de páginas). A comparação cobre cada tela, a tela inicial, a lista permitida e os 12 grupos, avaliando as expressões antigas do template com o próprio Jinja. Também cobre a promoção de subpáginas, o banco fora do ar e o `/api/me` (bloco `nav`, campos antigos, admin de emergência, 401 sem login).

### 2026-11-27 — Cache da rota de alunos da home (`/api/dashboard/students`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** atacar o que mais pesa no painel, medido antes de subir mais processos.
- **Medição em produção (27/11, só leitura, admin):**
  - **Rápidas:** quase todas as rotas das telas principais respondem em 15–300 ms.
  - **Minha Performance:** `insights` ~1 s.
  - **`/api/dashboard/students?ciclo=2027/1`:** 28–39 s em **toda** chamada. Duas ao mesmo tempo levaram 27 s e 55 s; na rodada com tudo junto, o `insights` foi de 1 s para 21 s.
  - **Conclusão:** a home chama essa rota sempre; é a maior parte do "painel pesado".
- **Cache (`routes/dashboard.py`):**
  - **Chave:** `(snapshot_id do último upload de Matriculados, linhas do snapshot, filtros from/to/nivel/situacao/ciclo/tipo/polo)`. A rota só lê o último upload e os sumidos, que já têm cache pela mesma chave. A contagem de linhas pega um upload ainda gravando no mesmo id.
  - **Como:** a conta original virou `_api_dashboard_students_sem_cache`, sem nenhuma mudança na lógica. A rota confere a versão, devolve do cache ou calcula. Mesma chave ao mesmo tempo: só uma conta, as outras esperam o resultado. Erro não entra no cache. Upload novo: as chaves da versão anterior saem. Até 32 chaves. Cabeçalho `X-Cache: hit|miss` para medir.
  - **Aquecimento:** job `alunos_home_warm` (site, por processo, 2 min) recalcula os filtros pedidos nas últimas 24 h quando o upload muda, até 8 por rodada. A primeira pessoa depois de um upload não espera os ~30 s. Depois de reiniciar o processo, a primeira chamada de cada filtro ainda paga a conta.
- **Por que não subir 2 processos agora:** o levantamento de 27/11 achou 6 telas com tarefa e progresso na memória do processo, que quebrariam com 2 processos. São elas: sync Kommo (`kommo_sync._tasks`), sync Bwipo (`bwipo_sync._tasks`), merge de leads (`kommo_merge_route._merge_jobs`), Match & Merge (`match_merge._running/_result/...`), preços de Pós (`bwipo_precos._POS_JOBS`) e Matérias dos alunos (`materias_alunos._job`). Elas precisam guardar o estado no banco antes de `WEB_WORKERS>1`.
- **Não muda:** a resposta, os filtros, a permissão da rota e os números.
- **Testes:** `tests/test_cache_alunos_home.py`: hit/miss, filtro diferente, upload novo ou gravando, erro fora do cache, uma conta só com 5 pedidos juntos, parâmetros e aquecimento.

### 2026-11-27 — Upload Comercial: 2 matrículas no mesmo dia, cada RGM no seu negócio

Caso Giulia Bonfante (#117659 Marketing / #76837 Publicidade): no MATRICULADO D-1 (`gerar_acoes`, `match_merge_lib.py`) os dois negócios abertos do CPF empatavam na fase e o escolhido saía da ordem de um `set` (muda a cada processo). As duas matrículas iam para o mesmo negócio, a segunda sobrescrevia RGM e curso da primeira, e o outro ficava em Aceite.

- A escolha do negócio agora segue esta ordem: primeiro o que já tem **o mesmo RGM**, depois a fase mais quente, com desempate fixo pelo id.
- Fica de fora o negócio que já recebeu outro RGM na mesma execução, ou que tem o RGM de outra matrícula ativa do mesmo CPF.
- Se não sobrar negócio livre, nada é gravado e sai um aviso no log (antes, sobrescrevia).
- No enriquecimento, a matrícula pega a inscrição **do mesmo curso** (`_insc_do_curso`), não a primeira do CPF.

### 2026-11-27 — Modernização, Fase 3: jobs agendados fora do site (worker) e trava no Postgres
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** tirar os jobs do APScheduler de dentro do Gunicorn e garantir que nenhum rode em dobro. É o pré-requisito para subir mais workers do site.
- **Papel do processo (`agendador.py`, env `AGENDADOR`):**
  - `tudo` (padrão): todos os jobs, como antes. Sem mexer no EasyPanel, nada muda.
  - `site`: só os jobs que escrevem em memória lida pelas rotas.
  - `worker`: os que gravam no banco ou chamam APIs. `worker.py` força esse papel.
  - `nenhum`: nenhum job.
  - **Como filtra:** `Agendador` (subclasse do `BackgroundScheduler`) filtra no `add_job`. Nenhum `register_*` mudou.
- **Quem fica onde (levantamento de 27/11):**
  - **Site (`JOBS_DO_SITE`):**
    - `funnel_cache_warm` (+`_boot`): `kommo_sync._funnel_cache`;
    - `mp_bwipo_periodo_warm`: `minha_performance._bwipo_periodo_cache`, que itera os períodos que as rotas pediram;
    - os agendamentos da tela Config (`_run_scheduled_sync`, hoje só loga; as rotas `/api/schedules` mexem no agendador do próprio site);
    - os dois jobs novos `mv_leads_rgm_site` e `painel_cache_vigia`;
    - o aquecimento `warm_academic_sumidos_cache` (só roda em `tudo`/`site`).
  - **Worker (`JOBS_DO_WORKER`):** `bwipo_owner_recente`, `bwipo_painel_base`, `bwipo_contact_ads`, `kommo_leads_dia`, `mv_leads_rgm`, `dist_comercial_schedule_check`, `blog_scheduled_publish`, `conversao_backfill` (+`_boot`), `engagement_daily`, `siaa_avisos_incidentes`, `aceite_reconcile` e `responsible_history_daily` (os dois últimos só com `KOMMO_API_JOBS=1`).
  - **SIAA:** a última execução vai para `painel_job_status` (`trava_jobs.gravar_status`), e a Conexão SIAA lê de lá (`siaa_avisos.ultimo_status`; em `tudo`, cai para a memória se a tabela ainda não existir).
  - **Job novo:** precisa entrar numa das duas listas. O `tests/test_fase3_agendador.py` lê todos os `id=` do código e falha se algum ficar sem lado.
- **Trava (`trava_jobs.py`):**
  - **Jobs que gravam:** rodam embrulhados em `pg_try_advisory_lock(<hash do id>)`, numa conexão própria fora do pool (o `RESET ALL` do pool não solta lock de sessão). Se outro processo está rodando o mesmo job, a execução é pulada.
  - **O que cobre:** dois processos rodando o mesmo job **ao mesmo tempo** (deploy com o container velho e o novo de pé, site em `tudo` com o worker ligado). Vale a partir do segundo deploy desta mudança; no primeiro, o container velho ainda não pega trava.
  - **O que não cobre:** dois processos com o mesmo job agendado rodam um depois do outro (cada um no seu horário). Por isso todo job que grava fica só no worker, que é um processo só, e nenhum job que grava fica no site (que pode ter vários workers do Gunicorn).
  - **Sem banco:** roda sem trava (`TRAVA_JOBS_ESTRITA=1` pula em vez disso). `TRAVA_JOBS=0` desliga.
  - **Cache por processo (`JOBS_POR_PROCESSO`):** roda sem trava. Cada processo do site aquece o seu; com trava, só um aqueceria.
  - **`trava_global(nome)`:** trava de trecho entre processos, com espera de até N s. Ela substitui o `threading.Lock` onde site e worker fazem a mesma coisa:
    - `rebuild_painel_base`: a "forte" (upload, tombamento) espera até 5 min e, se desistir, tenta de novo em 60 s; a "suave" (job) só tenta. O `ensure_painel_base` (painel aberto com a base vazia) também pega a trava;
    - `_apply_turno` da Distribuição Comercial: o agendado (worker) e o manual (site) ficam em fila (até 2 min), como o `_apply_lock` fazia. Se o agendado não conseguir a trava, devolve `ocupado` e **não** marca o dia como feito: o job do minuto seguinte tenta de novo.
    - A chave do trecho é diferente da do job: as duas sessões se bloqueariam.
- **O que o site precisa saber do worker:**
  - **Base do painel:** o `painel_cache_vigia` (1 min) lê `bwipo_painel_meta.built_at`, que só muda quando alguma linha mudou, e vence os caches do painel e da Minha Performance. Quem montou no próprio processo marca o valor como visto e não vence duas vezes.
  - **Cópia `mv_leads_rgm`:** o `_ultimo_ok` vale por processo. Quem cria ou refaz grava `refeita_em=<epoch>` no comentário da materialized view (com savepoint: se falhar, o refresh vale igual). O `mv_leads_rgm_site` (2 min, `leads_rgm.confirmar_copia`) confere em `pg_matviews` que a cópia existe e populada, e usa a hora do comentário como `_ultimo_ok`. No modo periódico, o `pronta()` continua vencendo se o worker parar de refazer. Se a cópia faltar, ele cria.
- **Ressalva conhecida:** `aceite_reconcile`/`responsible_history_daily` usam o `_kommo_api_bg_lock` em memória, que deixa de serializar com as threads de aquecimento do site. Hoje os dois estão desligados (`KOMMO_API_JOBS=0`).
- **Ligar em produção (EasyPanel), nesta ordem:**
  1. Site com `AGENDADOR=site`.
  2. Serviço novo, com a mesma imagem (Fonte: Imagem Docker com o mesmo usuário/token do GHCR do painel) e as mesmas variáveis, mais `AGENDADOR=worker`, sem domínio. O EasyPanel desta conta não deixa trocar o comando pela tela, por isso o `iniciar.sh` (CMD da imagem) roda `python worker.py` quando `AGENDADOR=worker` e o Gunicorn nos outros casos.
  - **Por que nessa ordem:** com o site em `tudo` e o worker ligado, cada job rodaria nos dois processos (a trava só impede que seja ao mesmo tempo).
  - **Horário:** evitar fazer isso perto das 08:00 (`engagement_daily`).
  - **Conferir:** o log do worker mostra "worker no ar com N jobs".
  3. Copiar o webhook de deploy do serviço worker para o segredo `PAINEL_WORKER_DEPLOY_HOOK` do repositório (GitHub → Settings → Secrets → Actions). O workflow dispara os dois webhooks depois do build. Sem o segredo, só avisa, e o worker fica no código antigo.
- **Depois, num passo separado:** subir os workers do Gunicorn (`--workers 2`). A SECRET_KEY fixa já está no ar. Cada worker roda os jobs de cache do site, de propósito; nenhum deles grava no banco.
- **Não muda:** nenhum job mudou de horário nem de lógica. Os botões de sync/upload continuam no site. Sem `AGENDADOR`, o comportamento é o de antes.
- **Testes:** `tests/test_fase3_agendador.py`: papéis, trava, classificação de todos os jobs, vigia, cópia `leads_rgm`, e trava real entre duas sessões no job `testes-pg`.

### 2026-11-27 — Modernização, Fase 2: reaproveitamento de conexões, versões fixas e tabela de Usuários
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** terminar a Fase 2 com o pool de conexões e as versões fixas, e corrigir a coluna de ações da tabela de Usuários.
- **Pool de conexões (`db_pool.py`):**
  - **Antes:** cada `get_conn()` abria uma conexão nova (TCP + autenticação) e o `conn.close()` a derrubava.
  - **Agora:** `conectar(**dsn)` devolve um proxy da conexão. O `close()` devolve a conexão a uma pilha por DSN e o próximo `conectar()` a reaproveita. Nenhuma das ~450 chamadas a `conn.close()` mudou.
  - **Sem limite de conexões abertas:** com a pilha vazia, abre uma nova, como antes. Só as ociosas têm teto (`DB_POOL_MAX_OCIOSAS`, padrão 8 por DSN). Não há fila nem `PoolError` dentro de request.
  - **Ao devolver:** `rollback()`, `reset()` (RESET ALL) e sessão de volta ao padrão (`autocommit` False, sem readonly). Conexão fechada ou com erro no reset é descartada.
  - **Ao pegar:** ociosa há mais de `DB_POOL_PING_S` (30 s) recebe `SELECT 1`. Com mais de `DB_POOL_VIDA_S` (30 min) de vida, é trocada. Conexão de outro processo (fork) nunca é usada.
  - **Esquecida sem `close()`:** o proxy fecha a conexão de vez quando o GC o recolhe, como antes.
  - **Onde entrou:** `db.get_conn`, `get_disparos_conn`, `get_me_conn`, `get_google_ads_conn` e os `_pg`/`_pg_kommo`/`_get_conn` de `auth`, `avisos`, `page_views`, `comercial_rgm`, `minha_performance`, `repasse`, `premiacoes_internas`, `bwipo_sync`, `kommo_sync`, `supervisor_dashboard`, `disparador_whatsapp` e `services/bwipo_owner`.
  - **Fora de propósito:** scripts, `match_merge_lib` (tabelas temporárias, jobs longos), `kommo_merge`, `materias_alunos`, `conversao_backfill`.
  - **Desligar sem deploy:** `DB_POOL=0` no EasyPanel faz `conectar()` virar `psycopg2.connect()` puro.
  - **Medir:** `/api/debug` (só admin) mostra `db_pool` (abertas, reusadas, descartadas, ociosas, média em ms para abrir). O log traz o mesmo resumo a cada 10 min (`DB_POOL_LOG_S`).
- **CI:** novo job `testes-pg` com um Postgres descartável (service container `postgres:17`, senha que só vale dentro do job). Ele roda `tests/test_db_pool.py` contra um banco de verdade: transação aberta, SET de sessão, autocommit/readonly, transação abortada e sessão morta no servidor. O `build-and-deploy` passa a depender de `[testes, testes-pg]`. O job `testes` continua sem Postgres e sem segredo.
- **Versões fixas (`requirements.txt`):** `==` nas dependências diretas e na pilha do Flask (o Werkzeug faz o hash das senhas). São as versões que estavam instaladas em 25/11. Atualizar = trocar o número num PR; o CI testa antes do deploy.
- **Tabela de Usuários:** a coluna de ações tinha 8% da largura e não cabiam os três botões (Entrar como, Editar, Excluir). Os botões vazavam sobre "Criado em" e a lixeira ficava cortada. Agora a coluna tem 120 px fixos e a do usuário fica com o resto.
- **Não muda:** as consultas, as regras, as permissões, o login e o número de workers do Gunicorn (isso é a Fase 3).
- **Testes:** `tests/test_db_pool.py` (17 com conexões falsas, sempre; 5 com Postgres, só com `POOL_TEST_DSN`) e `tests/test_ci_workflow.py` (job novo).

### 2026-11-26 — Performance de Campanhas: Meta e Sem Campanha passam a vir do Bwipo (01/10/2026 em diante)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a tela Meta Ads · Performance mostrava "Status: ERROR" e zero. O Raphael pediu para ler Meta e Sem Campanha do Bwipo, com backfill desde 01/10.
- **Diagnóstico (26/11):**
  - **Supabase parado:** `campanhas_meta` (lida pelo n8n `count_leads_meta`) e `sem_campanha` param em 01/10/2026. Eram alimentadas pelo Kommo.
  - **Erro na tela:** o n8n responde 200 com corpo vazio e a rota quebrava no `response.json()`.
  - **Google segue vivo:** `campanhas_google` continua recebendo leads dos formulários do site.
- **Onde está a origem no Bwipo:** no **contato**, e só em `GET /api/contacts/{id}`. A listagem e o contato embutido no negócio não trazem esses campos. São eles: `adUtmSource/Medium/Campaign/Content/Term`, `adCtwaClid`, `adSourceId/Type`, `adHeadline`, `adResolved*` e também `gclid`, `fbclid`, `referrer`. O `adUtmCampaign` segue o mesmo padrão de nome da antiga `campanhas_meta` (ex.: `cs.grad.whats.0826.terapia-ocupacional`). O `bwipo_contacts`/`bwipo_deals.origem` não serve: `origem` está vazia e o `source` "Facebook" só existe nos importados do Kommo em 22/09.
- **Coleta (`services/bwipo_campanhas.py`):**
  - **Tabela:** `bwipo_contact_ads`, uma linha por contato. É criada em `db._ensure_bwipo_sync_tables`, junto com o índice `idx_bwipo_deals_created`.
  - **Job:** `bwipo_contact_ads` roda a cada 5 min (primeira vez 60 s após o boot), com até 240 s e 800 contatos por rodada. `BWIPO_CONTACT_ADS_JOB=0` desliga.
  - **Fila:** contatos de negócio do Pipeline Principal criado desde 01/10, do mais novo para o mais antigo. O dia de hoje enche primeiro e o backfill vem atrás (~0,65 s por contato, então ~46 mil contatos levam umas 11 h).
  - **Recoleta:** erro (até 5 tentativas, 30 min de intervalo), anúncio ainda sem `adResolveStatus=ok` (depois de 1 h) e negócio novo criado depois da coleta. A origem vale por contato, então é o último toque.
  - **Token:** só o comercial (`BWIPO_COMERCIAL_API_TOKEN`). Em 401/403 o lote para.
- **Classificação (`origem()`):**
  - **Meta:** `adCtwaClid` ou `adSourceType=ad`, utm_source facebook/instagram/fb/ig/meta*, ou só `fbclid`.
  - **Google:** `gclid` ou utm_source com "google". Fica fora desta parte; o Google continua no `services/google_ads_insights.py`.
  - **Outra:** qualquer outra UTM. Não entra em lugar nenhum.
  - **Sem Campanha:** nenhum sinal.
  - **Pendente:** contato ainda não coletado. Não conta.
- **Leitura:**
  - **Lead:** um contato com negócio no Principal criado no período (dia em BRT), contado **por safra**: aberto/ganho/perdido pelo `status` do negócio mais recente do período (WON/LOST), como no Google.
  - **Matrículas Meta:** RGMs da `bwipo_painel_base` com `data_matricula` no período, cujo negócio é de contato Meta.
  - **Cache:** 3 min por período. O mês inteiro leva cerca de 2 s.
- **Corte:** `/api/meta/campaigns` e `/api/sem-campanha/leads` juntam as duas fontes. Até 30/09 continuam no n8n/Supabase; de 01/10 em diante vêm do Bwipo (`periodo_legado` / `periodo_bwipo`). Se uma das partes falha, a outra continua. A resposta traz `pendentes`, e a tela mostra "coletando origem de N contatos".
- **Front:** o pie "Total" agora soma aberto + ganho + perdido também para Meta e Sem Campanha (safra).
- **Não muda:** o Google (Supabase + `google_ads`), as permissões das rotas e o `/api/meta/webhook`.
- **Testes:** `tests/test_bwipo_campanhas.py` (classificação e corte).

### 2026-11-26 — Permissão no servidor nas rotas que faltavam (mapa central em `permissoes.py`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** fechar o que a Fase 1 deixou para depois: as rotas sem checagem (dashboard, engagement, inadimplência, crm, logs etc.). A lista foi aprovada pelo Raphael em 26/11, antes de aplicar.
- **Levantamento (26/11):**
  - **Total:** das 411 rotas, 180 não checavam nada. Não entram nessa conta as que já usam `exige_pagina`, checagem de papel ou um auxiliar com 403 (`_gate`, `_allowed`), nem as 38 de preço protegidas no `app.py`.
  - **Origem das páginas:** cada rota recebeu as telas que a chamam (grep em `static/js` e `templates`), para ninguém perder o que já usa pela tela.
- **Como aplica:**
  - **Mapa central:** `permissoes.PAGINAS_POR_ENDPOINT` (endpoint → páginas) é aplicado por `aplicar_mapa(app)` no `app.py`, depois de registrar todas as rotas. Cada view é embrulhada com `exige_pagina` e devolve 403 em JSON sem a página. Admin e `user_id` 0 passam.
  - **Por que um mapa e não decorators:** decorators espalhados mexeriam em 26 arquivos.
  - **Endpoint inexistente:** só avisa no log.
- **O que ficou:**
  - **170 endpoints com página.** Exemplos:
    - `/api/dashboard*` e `/api/lista-alunos/*` → `dashboard` (+ `rematricula`);
    - `/api/engagement/*`, `/api/comm/*` e `/api/snapshots/*` → `intelligence`;
    - `/api/inadimplencia/*` → `inadimplencia`;
    - `/api/sync*` → `sync`;
    - `/api/comercial-rgm/*` → `comercial_rgm`, `bwipo_comercial` (`data` e `metas` também `minha_performance`);
    - `/api/bwipo/painel*` → `bwipo_comercial`;
    - `/api/logs*` → `logs`, `config`.
    - Lista completa no próprio mapa.
  - **14 só admin:** diagnóstico e manutenção que nenhuma tela chama (`*/connection-test`, `_diag/kommo*`, `debug/address`, `comercial-rgm/diagnostics|cache/clear|populate-from-matriculados`, `kommo/reconcile-aceites`, `kommo/sync-responsible-history`, `kommo/merge/session-status`, `comm/dispatch`, `comm/callback`, `meta/webhook`). Os três últimos já exigiam login, então nenhum sistema externo os alcançava.
  - **Livres de propósito (`ROTAS_SEM_PAGINA`):** `/health`, `/login`, `/logout`, `/` (o menu já filtra), `/api/track-page-view` e `/api/avisos*` (popup para todos). O webhook do Motor continua com o HMAC.
  - **Do próprio usuário (`ROTAS_DO_PROPRIO_USUARIO`):** `minhas-matriculas` (POST) e `solicitacoes_ti/meus`. A rota já filtra pelo `user_id` da sessão; exigir página tiraria o acesso do dono.
- **Regra para rota nova:** toda rota `/api/` precisa de `@exige_pagina(...)` na própria rota ou de uma linha no mapa. O `tests/test_permissao_rotas.py` lê o código e falha se aparecer rota sem nenhum dos dois, e fora das listas de livres e do próprio usuário.
- **`dashboard` segue a regra do menu, não só a tabela (`permissoes._dashboard_pelo_menu`):**
  - **O que o banco mostrou (consulta só de leitura, 26/11, autorizada pelo Raphael):** só 7 de 40 usuários não admin têm `dashboard` em `user_permissions`. Um deles é a supervisora comercial id 53, que não tem.
  - **Por que a tabela não basta:** o menu (`app.inject_nav_perms` / `nav_can`) mostra a home para quem não é comercial nem suporte comercial, sem consultar a tabela. Exigir só a tabela tiraria os dados da home de 33 pessoas.
  - **Regra no servidor:** rota com `dashboard` passa para quem tem a página **ou** para quem não é `Comercial` nem suporte comercial (categoria ou login), como no menu.
  - **Alcance:** a exceção vale só para `dashboard`. Supervisor sem `inadimplencia` continua barrado na inadimplência.
- **Não muda:** as rotas que já checavam, as de preço, `exige_pagina`/`tem_alguma_pagina`, o login e o `require_auth`.
- **Testes:** `tests/test_permissao_rotas.py` (624, inclusive a regra do menu para `dashboard`). Para cada endpoint do mapa: 403 sem a página, 200 com qualquer uma das páginas, admin passa. Também conferem que o endpoint existe no código, a amostra aprovada e a guarda de rota nova.

### 2026-11-26 — Senha: troca pelo próprio usuário e troca obrigatória (`troca_senha.py`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** os importados do Kommo/DataCrazy entram com a mesma senha padrão e não conseguiam trocá-la sozinhos.
- **Tela `/trocar-senha` (GET/POST, `routes/auth.trocar_senha`):**
  - **Campos:** senha atual + nova senha duas vezes.
  - **Regras (`troca_senha.validar_nova_senha`):** 8 a 128 caracteres; a confirmação precisa conferir; a nova precisa ser diferente da atual.
  - **Gravação:** scrypt (`gerar_hash`) e flag desligada, na mesma `UPDATE`. A senha atual também confere com o hash SHA-256 antigo.
  - **Acesso:** qualquer usuário logado, pelo link "Trocar minha senha" no card Sessão do Meu Perfil. O login de emergência (`user_id` 0) não tem senha no banco e recebe uma mensagem em vez da troca.
  - **Visual:** a tela estende `login.html`, que ganhou os blocos `titulo` e `conteudo`. O HTML do login não mudou.
- **Flag `app_users.precisa_trocar_senha` (BOOLEAN NOT NULL DEFAULT FALSE):**
  - **Criação:** feita no boot por `troca_senha.garantir_coluna` (`ALTER … ADD COLUMN IF NOT EXISTS`). Se falhar, só avisa no log.
  - **Login:** copia a flag para a sessão. Sem a coluna, lê FALSE e o login segue.
  - **Bloqueio (`troca_senha.bloqueio`, chamado no `require_auth`):** com a flag ligada, página redireciona para `/trocar-senha` e `/api/*` recebe 403 `{"redirect": "/trocar-senha"}` (redirect quebraria os `fetch`). Ficam livres `/trocar-senha`, `/logout`, `/login`, `/health` e `/static/`. `DEV_SKIP_AUTH` não é afetado.
- **Decisão do Raphael (26/11): nada liga a flag automaticamente.**
  - **Fora deste PR:** a importação, o login com a senha padrão e a senha definida pelo admin na tela de Usuários.
  - **Para obrigar alguém a trocar:** `UPDATE app_users SET precisa_trocar_senha = TRUE WHERE id = <id>;`, que vale no próximo login da pessoa. Hashes scrypt têm sal, então achar quem ainda usa a senha padrão pede conferência em Python, um a um, e não um `UPDATE` em SQL puro.
- **"Entrar como" (decisão do Raphael, 26/11):**
  - **Por quê:** o admin precisa continuar com acesso às contas dos consultores, mesmo depois que eles troquem a senha. O painel só tem dados da empresa. **Não guardar nem pedir a senha de ninguém para isso.**
  - **Entrar:** `POST /api/users/<id>/entrar-como`, só com `role = admin`, pelo botão "Entrar como" (ícone `login`) na tela de Usuários. Troca o usuário, o login e o papel da sessão, e o painel passa a mostrar o menu e as permissões da pessoa. O admin fica guardado em `session["admin_original"]` (só o primeiro, se encadear) e a flag de troca é desligada nessa sessão.
  - **Voltar:** `POST /voltar-admin`, pela faixa amarela no topo (`partials/_entrar_como.html`, incluída no `index.html`). A rota fica livre mesmo com a flag ligada. `/logout` encerra tudo.
  - **Registro:** cada entrada e cada volta vão para o log do app (`ENTRAR_COMO: admin X (id) entrou como Y (id)` / `voltou`). Não há tabela de auditoria.
  - **Não mexe:** senha, banco e permissões gravadas.
- **Não muda:** a senha padrão das importações, a edição e a redefinição de senha pelo admin, o login de emergência, `_db_auth` e as permissões.
- **Testes:** `tests/test_troca_senha.py` (34) e `tests/test_entrar_como.py` (17), com banco simulado.

### 2026-11-26 — Modernização, Fase 2: testes no CI antes do build
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o pytest roda antes do build da imagem. Se algum teste falhar, não há build nem deploy. Os testes também rodam em PR para a `master`.
- **Workflow (`.github/workflows/deploy-easypanel.yml`):**
  - **Novo job `testes`:** Python 3.14, a mesma versão do `Dockerfile`. Instala `requirements.txt` + `pytest` e roda `python -m pytest tests -q -rs`. Usa só `contents: read`, nenhum segredo e nenhum Postgres.
  - **`build-and-deploy`:** tem `needs: testes` e `if: github.event_name != 'pull_request'`. Em PR só os testes rodam: sem imagem, sem webhook.
  - **Fila do deploy (`concurrency: deploy-easypanel`):** passou do workflow para o job de deploy. No nível do workflow, um PR entraria na mesma fila e poderia substituir um deploy pendente.
- **Testes de banco no CI:** `test_motor_pg.py` e `test_siaa_avisos.py` (23 casos) continuam pulando sem `MOTOR_TEST_DSN` / `SIAA_AVISOS_TEST_DSN`. **Não colocar DSN nem segredo no job de testes.** Os harness JS (`tests/js`) rodam com o Node que o `ubuntu-latest` já traz; sem Node, eles pulam.
- **Teste que dependia da ordem:** `tests/test_caminhos_siaa.py` trocava `psycopg2.connect` e `openpyxl.load_workbook` no import, inclusive quando os pacotes reais estavam instalados. Com isso, `test_precos_siaa_site_ia.py` falhava na suíte inteira (2 falhas) e passava sozinho. Agora o stub só entra quando o pacote não está instalado.
- **Não muda:** os passos de build, push no GHCR, visibilidade do pacote, pull anônimo e o webhook do EasyPanel. Nenhum código do painel mudou.
- **Testes:** `tests/test_ci_workflow.py` lê o YAML e confere os gatilhos, o `needs`, a ausência de segredo no job de testes e a fila só no deploy.
- **Proteção da branch (fora do repo):** para o PR não poder ser mergeado com teste vermelho, marcar **"Testes (pytest)"** como check obrigatório da `master` em Settings → Branches no GitHub. Isso depende de alguém com admin no repo.

### 2026-11-26 — Inscrição - Automática: todas as telas e conferência SIAA em segundo plano
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a página tem de ter todas as telas da interface do serviço, inclusive as que tinham ficado de fora; e a conferência no SIAA passou a responder 202 na hora (mudança no serviço).
- **Abas novas** (porte de `painel.js`, `crm.js`, `afiliados.js`, `manutencao.js` da V2), na ordem: Visão geral, Fila, Nova inscrição, **Painel de inscrições**, Cadastros, **Integração CRM**, **Afiliados**, Inscrições × SIAA, Agente, **Manutenção**, Configuração (admin), Eventos, Simulação.
  - **Painel de inscrições:** `GET painel?de&ate&busca&erros=1` + card de Afiliados (`GET afiliados?de&ate`); KPIs, barras de erros/forma/departamento, últimos registros, botão "Só erros". Atualiza a cada ~15 s.
  - **Integração CRM** (entrada antiga Kommo/n8n): `GET crm`; `POST crm/token` (admin; o token aparece uma vez, 5 min na tela, com confirmação ao trocar); `PUT crm/modo` (admin; "real" pede confirmação e só se o serviço permitir). O endpoint mostrado é o do serviço (`/api/crm/inscricoes`), não o do painel: o proxy não repassa essa rota.
  - **Afiliados:** `GET afiliados`; `PUT afiliados` (admin; ligar a partir de 0% pede confirmação) e `PUT afiliados/chave` (admin). Operar vê o percentual sem poder mudar.
  - **Manutenção:** Problemas (`GET manutencao`), diagnóstico por IA (`POST manutencao/diagnosticos` — operar — e acompanhamento por `GET manutencao/diagnosticos/:id` a cada 2 s com a aba visível), ações propostas com "Aplicar" (`POST manutencao/aplicar`, admin, confirmação; ação em modo real avisa de duplicidade) e chave da IA (`PUT manutencao/ia`, admin, mascarada). A reexecução aplicada é acompanhada na aba Nova inscrição. Lista de diagnósticos recentes com "Ver".
- **Conferência no SIAA:** `POST orq/conferencia/siaa` (admin) responde 202 e roda no serviço; a aba acompanha `GET orq/conferencia/siaa` (operar) a cada ciclo de 5 s enquanto `emAndamento`, mostra "Conferindo…" e depois o resultado da última conferência, e recarrega o relatório quando termina. Saiu o tratamento de 504 "continua no serviço"; o timeout dessa rota voltou ao padrão (20 s). Serviço sem a rota GET (404): a tela não mostra o bloco.
- **Proxy:** `ROTAS` ganha `GET orq/conferencia/siaa`; as rotas das abas novas já estavam na lista. Teste novo confere que toda rota chamada pela página bate com alguma regra.
- **Não muda:** regras de papel, cabeçalhos, demais abas.
- **Testes:** `tests/test_inscricao_auto.py` (59).

### 2026-11-26 — Inscrição - Automática: página no painel com proxy autenticado
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** levar para o painel as telas da inscrição automática (interface V2 do repo `inscricao-completa`, que rodava só no Mac, sem login), numa página "Inscrição - Automática" com todas as abas, duas permissões (operar e administrar) e o serviço na rede interna do EasyPanel.
- **Permissões:** `inscricao_automatica` (operar) e `inscricao_automatica_admin` (administrar). Admin do painel e o login de emergência administram. Quem tem só a sub de admin vê o menu: `_nav_load_user_data` promove sub → master, como no `disparador_whatsapp_*`. Registradas em `helpers.ALL_PAGES`, `utils.js` (`PAGES`, `PAGE_TITLES`, `navigate()` → `loadInscricaoAutomatica()` / `inscricaoAutoSair()`), sidebar (Comercial, ao lado de "Inscrições", flag `_show_comercial`), `index.html` e `config.js` (`PAGE_LABELS`, `PAGE_GROUPS_CONFIG`, as duas caixas no grupo Comercial).
- **Proxy (`routes/inscricao_auto.py`):** `/api/inscricao-auto/<rota>` → `{INSCRICAO_API_URL}/api/<rota>` (padrão `http://banco-inscricao:8788`), com query e corpo repassados.
  - **Cabeçalhos:** `X-Painel-Token` (`INSCRICAO_API_TOKEN`, nunca no navegador), `X-Usuario` (`display_name_from_login`, só Latin-1), `X-Inscricao-Papel` (`admin`|`operar`) e sempre `Content-Type: application/json` nos não-GET (o serviço devolve 415 sem ele; corpo vazio vira `{}`).
  - **Lista branca `ROTAS` (método + regex + papel):** rota fora da lista = 404, mesmo para admin (ex.: `crm/inscricoes`, que tem Bearer próprio, e o `POST orq/inscricao` síncrono). Operar: as leituras, `POST inscricoes` em validar/ensaio, `cupom/validar`, `polos/testar`, `manutencao/diagnosticos`, `orq/fila/J…/(reprocessar|cancelar)`. Admin: o resto (mesma lista do `acesso-painel.js` do serviço) e `POST inscricoes` com `"modo":"real"` (conferido no corpo).
  - **Respostas:** status do serviço repassado; CSV com `Content-Disposition` repassado; 401 do serviço vira 502 (token do painel errado — repassar 401 mandaria o usuário para o `/login`). Rede: Timeout → 504, ConnectionError → 503, outro → 502.
  - **Timeouts curtos (1 worker / 4 threads):** 20 s (`INSCRICAO_API_TIMEOUT_S`); 60 s em `orq/agente/verificar` e `atendente/testar`. (A conferência no SIAA: ver a entrada seguinte, acima.)
- **Página (`_inscricao_automatica.html` + `inscricao_automatica.js`):** porte de `automacao.js`, `app.js` e `polos.js` da V2, com os mesmos textos, confirmações e avisos (revisão só com `?force=true` e aviso de duplicidade; inscrição real com confirmação). Abas `.ds-segment` como `switchConfigTab`: Visão geral (modo, disjuntor, KPIs, motores, últimas), Fila (filtros, % de andamento, "Ensaio OK (sem pedido)", reprocessar/cancelar, devolver ao crm1, devolvidos ao crm1), Nova inscrição (validar/ensaio; real só para admin e só se o serviço liberar), Cadastros (campanha/cupom, atendente, polos, chave Google), Inscrições × SIAA (sessão por cURL, KPIs, filtros, CSV, conferir), Agente, Configuração (só admin; diff por seção + histórico; campo `linkAluno` aparece quando o serviço o devolver), Eventos e Simulação (só com `orq/health.simulacao`). Papel vem de `data-papel` no template; o que é de admin fica escondido para operar e o servidor recusa de qualquer forma. Atualiza a cada 5 s só com a página aberta e a aba do navegador visível; acompanhamento da inscrição avulsa a cada 2,5 s.
- **Diferenças do original:** sem o campo "Operando como" (o nome vem do login); a página diz quando um motor da configuração não foi carregado no serviço (`ORQ_ENGINES`); "Execuções recentes" ganha "Ver" para reabrir o acompanhamento.
- **Não muda:** as páginas "Inscrições" (`inscricao`, logs Supabase) e "Leads em Inscrição Automática". Anotado e não mexido: `/api/inscricao*` dessas páginas continua sem checagem de permissão no servidor.
- **Variáveis novas (`.env.example`):** `INSCRICAO_API_URL`, `INSCRICAO_API_TOKEN`, `INSCRICAO_API_TIMEOUT_S`.
- **Testes:** `tests/test_inscricao_auto.py` (50): login/permissão, papel por permissão, rotas de admin recusadas para operar, inscrição real só admin, rota fora da lista, JSON forçado, CSV, 401→502, erros de rede, timeouts e registro da página nos lugares do painel.

### 2026-11-25 — Modernização, Fase 1: SECRET_KEY, cookies, hash de senha e permissão no servidor
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** fechar as três brechas do diagnóstico antes de separar front e back.
- **SECRET_KEY (`seguranca.chave_da_sessao`):** o padrão `"dcz-sync-default-key-change-me"` estava público no GitHub e permitia forjar um cookie de admin. Agora, sem a variável (ou com esse valor), o painel gera uma chave aleatória por processo e avisa no log.
  - **Não derruba o boot de propósito:** ninguém confirmou se a variável existe no EasyPanel.
  - **Custo sem a variável:** todos logam de novo a cada reinício.
  - **⚠️ Antes de subir mais de 1 worker do Gunicorn, definir `SECRET_KEY` no EasyPanel.** Sem ela, cada worker teria uma chave diferente e as sessões cairiam a cada request.
- **Cookies (`configurar_cookies`):** HttpOnly e SameSite=Lax. Secure vem de `SESSION_COOKIE_SECURE`: `1` no Dockerfile, desligado no localhost em http.
- **Senhas:**
  - **Hash novo:** `helpers._hash_pw` e `routes/auth._hash_pw` gravam scrypt do Werkzeug, com sal (~0,5 s por hash).
  - **Migração no login:** o `_db_auth` ainda aceita o SHA-256 antigo (64 hex) e o troca pelo novo no primeiro login certo de cada usuário. Ninguém precisa trocar a senha.
  - **Importação Kommo/DataCrazy:** calcula o hash da senha padrão uma vez só, fora do laço.
- **Permissão no servidor (`permissoes.exige_pagina`):**
  - **Regra:** a mesma do `bwipo_precos._allowed`. Admin e `user_id` 0 passam; os demais precisam de **qualquer uma** das páginas na `user_permissions`; sem isso, 403 em JSON.
  - **Origem das páginas:** cada rota recebe as páginas cujas telas a chamam (mapeado por grep no front em 25/11).

  | Rota (só escrita) | Páginas |
  |---|---|
  | 38 rotas `/api/` do `atualizar_preco_app` (publicam preço em sites, IA e CRM) | `atualizar_preco`, `precos_bwipo` |
  | `/api/schedules` POST/DELETE/toggle | `schedule`, `config` |
  | `/api/turmas*` e `/api/ciclos*` POST/PUT/DELETE/seed | `config` |
  | `/api/distribuicao` POST | `distribuicao` |
  | `/api/macro-email/consultores` POST | `macro_email` |
  | `/api/upload`, `/api/upload-batch`, `/api/upload-folder` | `update` |
  | `/api/debug` | só admin |

- **Não muda:** as leituras (GET) dessas telas, as rotas que já tinham checagem própria (usuários, Bwipo preços, chamados, repasse etc.), o login de emergência e o `DEV_SKIP_AUTH`.
- **Fica para a próxima etapa:**
  - as demais rotas sem checagem (`dashboard`, `engagement`, `inadimplencia`, `crm`, `logs`...), começando pelas de escrita;
  - a **senha padrão fixa** dos usuários importados do Kommo/DataCrazy, que está no código e sem tela de troca de senha pelo próprio usuário.
- **Testes:** `tests/test_seguranca_fase1.py` (53), inclusive cookie forjado com a chave antiga sendo recusado e o mapa rota → páginas. Localhost sem `SECRET_KEY`: sobe, avisa no log e o admin continua acessando.

### 2026-11-25 — Modernização, Fase 0: compressão e cache dos estáticos (`entrega_web.py`)
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** primeira fase da modernização do painel. Medição em produção (admin, 25/11): página utilizável em 52 a 70 s. O Python montava o HTML em 0,05 a 0,8 s; o tempo ia na entrega. Os 1,8 MB de HTML e os 55 JS saíam sem compressão, pelo Gunicorn, a 60 a 100 KB/s. Os estáticos prendiam as 4 threads, e o `/api/me` (1 KB) chegou a esperar 22 s na fila.
- **Agora:**
  - **Compressão:** o Flask-Compress comprime HTML, JSON, CSS e JS dinâmicos (br nível 4, senão gzip 6; mínimo de 500 bytes). Custa ~25 ms de CPU por abertura do index.
  - **Estáticos:** `/static` passa a ser servido pelo WhiteNoise, antes do Flask. As versões `.gz`/`.br` são geradas no build (`python -m whitenoise.compress static` no Dockerfile). Sem o `.gz`/`.br`, sai o arquivo cru, como antes.
  - **Versão dos estáticos:** `?v=` passa a ser o hash do conteúdo de `static/` (`versao_estaticos`). Saiu o `{% set _v = range(100000) | random %}` do `index.html`, que sobrescrevia a versão de `app.py` desde 03/2026 e obrigava a baixar todos os JS a cada abertura.
  - **Cache:** pedido em `/static` com `?v=` igual à versão do processo (ou `?v=<versão>-<sufixo manual>`, como `-hide-crgm`) recebe `public, max-age=31536000, immutable`. Qualquer outro pedido (sem `?v=` ou com versão de outro deploy) recebe `no-cache` + ETag (304), o mesmo de antes. Isso evita que, num deploy com o container velho e o novo no ar, o conteúdo velho fique preso no cache sob a versão nova.
  - **Desenvolvimento:** `STATIC_AUTOREFRESH` vale `1` por padrão (local relê os arquivos e nunca usa cache longo). O Dockerfile define `STATIC_AUTOREFRESH=0`.
- **Regra para quem mexer no front:** todo `<script>`/`<link>` de `static/js` no `index.html` precisa de `?v={{_v}}` (há teste que confere). Arquivo sem `?v=` continua funcionando, só sem cache longo.
- **Ganho esperado (medido nos arquivos, não em produção):** JS de 1.672 KB para ~350 KB (br) na primeira visita e zero nas seguintes; HTML de ~1.860 KB para ~260 KB. Medir de novo em produção após o deploy.
- **Teste em localhost (25/11):** `app.py` real com banco simulado (só para a página abrir), Waitress com 4 threads e cada resposta limitada a 100 KB/s, como a saída medida em produção. Perfil admin.

  | | antes (`master`) | depois |
  |---|---:|---:|
  | 1ª visita: página utilizável | 23,0 s | 3,9 s |
  | Visita seguinte: página utilizável | 22,5 s | 3,7 s |
  | HTML baixado | 1.815 KB | 254 KB |
  | JS baixados | 1.630 KB, sempre | 352 KB na 1ª visita, 0 KB depois (55/55 do cache) |

  Minha Performance, Dashboard Comercial Bwipo, Preços, Chamados e Config abriram sem erro de JS.
- **Não muda:** rotas, templates (fora a linha do `_v`), regras de negócio, autenticação (`/static` já era liberado sem sessão em `require_auth`), CSVs e downloads (`send_file`), que ficam sem compressão.
- **Testes:** `tests/test_entrega_web.py`.

### 2026-11-19 — Renovação seletiva: ajustes finais (proposta reduzida)
- **Modelo usado:** Claude Opus 5.5.
- Módulo solicitado e não tentado aparece como **"Não executado"** com o motivo (`motivo_situacao`: "a execução parou no módulo anterior" / "parou antes da coleta"), nunca como falha de coleta; o bloqueio conservador mostra "não executado (a execução parou antes)".
- O selo mostra o resultado (Sucesso completo/Parcial/Falha) e acrescenta o estado só quando ele informa algo a mais (`incerta`, `interrompida`).
- A API não reabre módulo resolvido no mesmo episódio; "Renovar agora" atinge os não resolvidos. Módulo resolvido que expira de novo enquanto o outro está bloqueado só volta pela semeadura manual ("Atualizar sessão SIAA") ou quando o episódio fechar.

### 2026-11-19 — Conexão SIAA: renovação seletiva por módulo no painel
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** mostrar e controlar a renovação seletiva por módulo (contrato da session-api, seção "Renovação seletiva por módulo (2026-11-19)" de `CONTRATO-RENOVACAO-SIAA.md` no `eduit-insights`).
- **Lista branca (`routes/conexao_siaa.py`):** passam, todos opcionais, `alvos` (`renovar_agora`/`liberar`/`automatica`), `episodio.modulos_estado` (por módulo: `tentativas_automaticas`, `bloqueado`, `bloqueio_motivo`, `resolvido`, `resolvido_em`, `liberado_em`), `modulos_solicitados`, `resultado` e `modulos[m].situacao` nas execuções (status, histórico e diagnóstico) e `modulos_liberados` no liberar. Rótulos só `[a-z0-9_]`, listas só `academico`/`financeiro` (sem repetição), ISO só `…Z`. Lista ausente continua `null` (não vira `[]`), para a tela distinguir backend antigo. `_mods` passou a descartar repetidos.
- **Tela (`static/js/conexao_siaa.js`):** "Módulos solicitados" e coluna "Situação" por módulo (Renovado, Falhou, Incerto, Pendente, Não solicitado). Módulo fora de `modulos_solicitados` aparece como "Não solicitado", nunca como falha; sem o campo = os dois. Resultado: "Sucesso completo", "Parcial" (com "Renovado: X · não renovado: Y") ou "Falha"; sem `resultado` mostra o estado como antes. O histórico troca a coluna Estado por Resultado (mesma regra). Episódio com `modulos_estado` ganha tabela por módulo (bloqueado + motivo, resolvido, tentativas, liberado em). "Renovar agora" e "Liberar nova tentativa" dizem, no card e no `confirm`, quais módulos atingem (`alvos`); sem `alvos`, texto atual + "os dois módulos". `alvos.liberar` vazio esconde o Liberar. Sem `situacao` (backend antigo), a situação só é derivada como Renovado (publicação ok + sessão validada) ou Pendente (execução ativa); o resto fica "—", sem inventar falha.
- **Não muda:** corpos dos POSTs (`{pedido_id, confirmacao}`, `{episodio_id, versao}`), polling só lê, inscrições fora da renovação. Sem deploy.
- **Testes:** `tests/test_conexao_siaa_renovacao_seletiva.py`, `tests/js/conexao_siaa_renovacao_seletiva_harness.js` (rodado por `tests/test_conexao_siaa_renovacao_js.py`).

### 2026-11-18 — Consulta de inscrições (sessão manual por cURL)
- **Modelo usado:** Claude Opus 5.5 (coordenação), testes por agentes Sonnet.
- **Pedido:** terceiro módulo de sessão SIAA, `inscricoes`, atualizado só manualmente e mantido pelo ping JSF do keepalive (backend no `eduit-insights`, `docs/CONTRATO-CONEXAO-SIAA.md`, seção do módulo manual).
- **Atualizar sessão SIAA:** card "Consulta de inscrições" (grid `auto-fit`, responsivo) com cURL, Testar e Salvar. `/siaa-sessao/testar|salvar` repassam `{"curl": texto}` a `/session/inscricoes[/test]`; quem valida destino e extrai o cookie é a session-api (o painel nunca interpreta nem registra o cURL; log só módulo/len/status). Resposta passa por lista branca (`_resposta_curl`): sem cookie, ViewState ou hash. Campo limpo após salvar com sucesso. Acadêmico/financeiro inalterados.
- **Conexão SIAA:** card Inscrições (estados `nao_configurada` e `atualizacao_manual`, com avisos próprios), filtro do histórico e exportação incluem o módulo (`_MODULOS_STATUS`). A renovação automática continua só com acadêmico/financeiro (`_MODULOS`, `CS_MODULOS_RENOVACAO`).
- **Não muda:** gatilho, fluxo e critério de sucesso da renovação; rotas existentes. Sem deploy.

### 2026-11-18 — Preços dos cursos: Pós-Graduação no CRM e nos sites Wix
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** subir a planilha de Pós (export com PRODUTO, CURSOS, CERTIFICADORA, CANAL, DURAÇÃO "6 meses", PARCELAS "12 parcelas", PREÇO SIAA, DESCONTO 0,35, VALOR COM DESCONTO, SKU_CRM, STATUS_CRM; uma linha por curso × duração × canal) no CRM e nos sites. eduit.com.br e IA ficam para depois (o eduit.com.br tem quase só ofertas de "12 Meses", a planilha traz 6 e 9).
- **CRM (`routes/bwipo_precos.py`):** `parse_pos_workbook` agrupa por SKU_CRM (comparado por `_sku_key`: sem acento, minúsculo, sem espaço); STATUS_CRM "Inativo" e linha sem SKU ficam de fora (voltam em `inativos`/`sem_sku`). `_pos_index` indexa por SKU os produtos cujo `courseConfig.level` não é GRADUATION. **Pós nunca cria produto**: sem SKU no CRM vira `sem_produto`. `_apply_prices_pos` faz o PUT como na graduação, mas o `course` copia de volta tudo do `courseConfig` que não é preço (menos id/datas), e a cota escolhida grava `months` e `installments` da planilha. Rotas: `POST /api/bwipo-precos/pos/preview` (devolve `amostra` com nível, campos e cotas de um produto de Pós do CRM, para conferência) e `POST /api/bwipo-precos/pos/aplicar` com `canais` (e `so_sku` opcional: botão "Testar em 1 produto", para conferir no Bwipo antes de subir todos — o formato do produto de Pós no CRM não foi visto no desenvolvimento, sem token local). Sem histórico (as tabelas de snapshot são da graduação). **Aplicar roda em segundo plano** (corrigido no mesmo dia): a primeira subida dos 572 caiu com 500 após ~23 s — o cliente do Bwipo só converte erro HTTP/URLError em `BwipoComercialError`, então timeout de leitura/conexão derrubada escapava e matava o request. Agora `POST .../pos/aplicar` devolve `job_id` e um thread (`_job_pos`, um por vez, em memória — 1 worker) faz os PUTs; cada produto tenta até 3 vezes em erro passageiro (timeout, conexão, 429/5xx; 4xx não repete) e qualquer outra falha vira linha de erro sem parar o job. A tela acompanha por `GET .../pos/aplicar/<job_id>?desde=N`. Reiniciar o servidor no meio perde o acompanhamento; rodar de novo é seguro (o PUT é idempotente).
- **Sites Wix:** a tela nova chama as rotas de Pós que já existiam (`/api/atualizar_wix{,2,3}_pos_canais`, casamento por nome + meses em `atualizar_preco_app.py`) com `mapping` = cada campo marcado → o canal escolhido (ou `__SIAA__`). Campos vêm de `/api/listar_campos_wix*_pos`; `mix` vem desmarcado.
- **Não muda:** graduação inteira (CRM, sites, IA, histórico, duplicatas); rotas antigas de Pós.
- **Testes:** `tests/test_bwipo_precos_pos.py`.

### 2026-11-18 — Site eduit.com.br: a duração da planilha também é gravada
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** "Segurança No Trabalho" tem DURAÇÃO 6 na planilha, mas o site seguia mostrando "4 semestres". O "Atualizar este site" do eduit.com.br só gravava o preço.
- **Agora:** `_grad_duracoes_chave` (`routes/atualizar_preco_app.py`) lê a coluna DURAÇÃO (semestres) com o mesmo filtro de canal e a mesma chave do índice de preço dos sites (nome + submodalidade + grau, "Cst Em " no Tecnólogo). `services/site_eduit_precos.py`: `indice_duracao` formata "N semestres"; `planejar` marca troca quando a duração da oferta **ou** do curso difere; `aplicar` grava `curso_ofertas.duracao` e `cursos.duracao` na mesma transação do preço. O log mostra "duração X → Y".
- **Ambíguo:** chave com mais de uma duração na planilha (hoje "Ciências Econômicas 2.0" EAD e "Engenharia Ambiental 2.0" Semipresencial) não muda e volta em `duracao_ambigua`.
- **Simulação 18/11 (`preço corigido.xlsx` × banco do site, só leitura):** mudam 5 durações: Segurança No Trabalho 4→6, Produção Cultural 4→6, Ciência Política EAD 8→6, Física e Matemática Semipresencial 8→6.
- **Não muda:** sites Wix (seguem só preço), IA, CRM, Pós.
- **Testes:** `tests/test_site_eduit_precos.py` (`DuracaoTest`).

### 2026-11-18 — Preços dos cursos: opção "Preço SIAA (sem desconto)" no site e na IA
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** poder subir o preço base da planilha (coluna PREÇO SIAA), sem desconto e sem cota, para os sites e para o agente de IA.
- **Agora (`static/js/precos_bwipo.js`):** os seletores "Canal do site" e "Canal da IA" ganham a opção "Preço SIAA (sem desconto)", valor `__SIAA__`. O backend já tratava esse canal (`SIAA_SENTINEL` em `routes/atualizar_preco_app.py`): `_build_canal_xlsx` (sites Wix 1/2/3 e eduit.com.br), `_build_grad_index_canal` (IA, `documents_precos`) e `atualizar_salesbot_canal` (`cursos_salesbot`) leem todas as linhas e usam o PREÇO SIAA no lugar do VALOR COM DESCONTO. A confirmação e o log dizem "o PREÇO SIAA, sem desconto e sem cota". O padrão continua sendo o Mar Aberto quando a planilha tem.
- **Arredondamento:** igual ao dos canais, inteiro (`_fmt_valor_int` na IA, `int(round())` nos sites). Ex.: 410,50 vira 410.
- **Não muda:** Aplicar no CRM (cotas), histórico, rotas do backend.
- **Testes:** `tests/test_precos_siaa_site_ia.py` (pulado fora do Python 3.14, porque o módulo carrega um `.pyc` 3.14).

### 2026-11-18 — Preços dos cursos: "Cst Em X" e "X (4.0)" não criam produto no CRM; limpeza das duplicatas
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a subida de 17/11 20:51 (`data (2).xlsx`, snapshot 4) trazia 81 nomes "Cst Em …" e 47 "… (4.0)/(4.0I)/(4.0I Mais)". Como o casamento era por nome exato + grau, o painel criou produtos novos (ex.: "Cst Em Análise E Desenvolvimento De Sistemas" ao lado de "Análise E Desenvolvimento De Sistemas"), e a subida das 21:04 atualizou as cópias, não os originais. O certo é existir só o curso de nome limpo.
- **Agora (`routes/bwipo_precos.py`):** `nome_base()` tira o prefixo "Cst Em " e o sufixo "(4.0…)"/"(Ead)" e junta espaços duplos; `eh_variante()` diz se o nome tinha isso. `parse_workbook` junta as linhas pelo nome base: se a planilha traz o nome limpo, ele manda; senão fica a variante sem sufixo; as demais voltam em `ignorados` (log da tela). O curso passa a se chamar pelo nome base. `_grad_index` só indexa produto de nome limpo (espaços duplos juntados): uma variante do CRM nunca é alvo da subida, mesmo sem o original (senão "X (4.0)" Semipresencial levaria o preço do "X" Digital). Variante da planilha sem produto no CRM é **pulada** (`_acao_item` → "pular"), nunca criada; aparece como "Pular" na pré-visualização e "pulado" no resumo.
- **Limpeza:** cartão "Duplicatas no CRM" na tela. `GET /api/bwipo-precos/duplicatas` só lista. Em "apagar" entra a variante de graduação que tem o original no mesmo grau **e** SKU no formato de `_sku()` (nome sem espaços + EAD/HIBRIDO), a marca dos produtos criados pela subida. À parte: "outros" (tem original, SKU de outro formato, pode ser legítimo) e "sem_base" (sem original); nenhum dos dois é apagado. `POST /api/bwipo-precos/duplicatas/apagar` com `{ids}` relê o CRM e apaga (`DELETE /api/products/{id}`) só os ids que ainda estão em "apagar"; o original nunca entra. Cada apagado vai para o log do servidor com o usuário. Os DELETEs rodam dentro do request (~1–2 min para ~128), como já faz Aplicar no CRM; é ação rara e manual.
- **Histórico:** o snapshot grava o curso pelo nome base; linhas antigas "Cst Em X" do histórico ficam como estão.
- **Não muda:** sites Wix (lá o alias "Cst Em" é o formato certo), eduit.com.br, IA, cotas livres, histórico. Pós não é tocada (só `level = GRADUATION`).
- **Testes:** `tests/test_bwipo_precos_duplicatas.py`.

### 2026-11-17 — Preços dos cursos: cotas livres na subida para o CRM
- **Modelo usado:** Claude Fable 5.1.
- **Pedido:** Balcão Estratégico e Mar Aberto subiam sempre, como chips fixos; as outras cotas entravam pelo +. A planilha nova não tem o APROVADOS e a equipe quer escolher livremente quais cotas sobem, uma ou várias.
- **Agora:** nenhuma cota é obrigatória. Ao carregar a planilha, Estratégico e Mar Aberto vêm marcados **se existirem**, mas são chips removíveis como qualquer outro; o + oferece todos os canais da planilha, global ou por curso. Sem nenhuma cota marcada, Aplicar no CRM para com "Escolha ao menos uma cota". A confirmação e o log listam as cotas que sobem.
- **Backend (`routes/bwipo_precos.py`):** `parse_workbook` não descarta mais curso sem Estratégico — a linha-base é o Estratégico quando existe, senão a primeira cota (o PREÇO SIAA é igual em todos os canais do curso). `aplicar` deixa de injetar `BASE_CANAL`/`APROVADOS_CANAL` e de exigir Estratégico na planilha. `_apply_prices` sobe só as cotas escolhidas (`_rows_para_subir`); o canal principal do produto (`course.channel`/`discountPercent`) é o Estratégico se escolhido, senão a primeira cota escolhida. `pricingOptions` de canais não escolhidos continuam no produto, só com o preço base atualizado (como antes).
- **Não muda:** site e IA (seletores próprios); histórico (`/api/bwipo-precos/painel` segue com Estratégico como canal padrão de consulta).
- **Testes:** `tests/test_bwipo_precos_cotas.py`.

### 2026-11-17 — Preços dos cursos: o site www.eduit.com.br entra no "Atualizar este site"
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o `www.eduit.com.br` (React + Express, não é Wix) também vende os cursos e ficava de fora da atualização de preço.
- **Agora:** o seletor de sites tem **eduit.com.br**. A rota `POST /api/atualizar_site_eduit_canal` monta o mesmo índice de preço dos sites Wix (`_build_canal_xlsx` + `_wix_grad_price_index`, canal escolhido em `#bp-canal-site`) e chama `services/site_eduit_precos.py`. O serviço grava no Postgres `site_anhanguera`, só na graduação (`cursos.tipo = 'graduacao'`). Casa pela `curso_ofertas.chave`, que tem o formato da `chave1` do Eduit New, com o alias `Cst Em`, e muda `curso_ofertas.valor` e `cursos.preco` juntos (o site lê `cursos.preco`), numa transação só. Conexão: `SITE_EDUIT_DB_HOST`, `SITE_EDUIT_DB_PORT`, `SITE_EDUIT_DB_NAME`, `SITE_EDUIT_DB_USER`, `SITE_EDUIT_DB_PASS`. São variáveis separadas, sem URL, porque a senha tem caracteres que quebram uma URL. Sem o host, o botão responde "Site eduit.com.br não configurado".
- **Pendente:** 8 licenciaturas estão com `curso_ofertas.chave` vazia (física, geografia, filosofia, ciências biológicas, matemática, química, história, letras português e inglês) e aparecem no log como "Sem chave no site" até alguém preencher a chave.
- **Não muda:** as rotas e coleções dos três sites Wix, a IA, Aplicar no CRM, o histórico e a Pós do site (350 ofertas, 70 cursos com mais de uma duração).

### 2026-11-17 — Preços dos cursos: o canal que sobe para os sites também é escolhido na tela
- **Modelo usado:** Claude Fable 5.1.
- **Pedido:** mesmo caso da entrada abaixo (IA), agora nos sites: o botão **Atualizar este site** parava com "A planilha não tem o canal Mar Aberto". A planilha de Graduação de 17/11 traz 9 canais (Balcão Estratégico, Balcão|Comercial 10/15/20%, Captadora, Clube de Benefícios, Educação Corporativa, Esquenta Black, Segunda Grad e Transferência) e nenhum APROVADOS; o site vai usar outro canal.
- **Agora:** ao lado do seletor de site há `#bp-canal-site`, preenchido com os canais da planilha, igual ao `#bp-canal-ia`. Vem marcado o APROVADOS quando existe; sem ele fica vazio e o botão pede a escolha. O `VALOR COM DESCONTO` do canal escolhido vai para o site pelas rotas que já recebiam o canal no form (`/api/atualizar_wix_canal`, `wix2`, `wix3`). A confirmação e o log citam o canal.
- **Não muda:** backend; as cotas fixas no CRM (Balcão Estratégico e Mar Aberto). O canal do site e o da IA são escolhidos separadamente.

### 2026-11-17 — Preços dos cursos: o canal que sobe para a IA é escolhido na tela
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** o canal APROVADOS (Mar Aberto) saiu da planilha de Graduação, e o botão **Atualizar a IA** parava com "A planilha não tem o canal Mar Aberto".
- **Agora:** ao lado do botão há um seletor (`#bp-canal-ia`) com os canais da planilha carregada. Vem marcado o APROVADOS quando existe; se não existir, fica vazio e o botão pede a escolha. O `VALOR COM DESCONTO` do canal escolhido vai para `documents_precos` e `cursos_salesbot` (`/api/atualizar_grad_canal` e `/api/atualizar_salesbot_canal`, que já recebiam o canal no form).
- **Não muda:** os sites continuam usando só o APROVADOS. As cotas fixas no CRM (Balcão Estratégico e Mar Aberto) também não mudam.

### 2026-11-17 — Motor de Ativações: instalar as tabelas pela página (revisa "o SQL só se aplica por script")
- **Modelo usado:** Claude Fable 5.2.
- **Decisão do Marcelo (17/11):** em vez de alguém rodar `scripts/apply_motor_sql.py` no servidor, a página ganha o botão "Instalar o motor" (`POST /api/motor/instalar`).
- **Trilhos:** só `role = admin`; roda o mesmo `sql/motor_ativacoes.sql` (só cria o que falta) pela conexão do próprio painel; registra no diário quem instalou. **Continua não rodando no boot.** Instalar não liga o motor, não inicia worker e não fala com o CRM.
- O script `scripts/apply_motor_sql.py` continua valendo para quem preferir o servidor.
- **PR 131 mergeado em 17/11** (autorizado pelo Marcelo): em produção o motor está desligado e em simulação até existirem as tabelas, o serviço do worker e o token.

### 2026-11-17 — Motor de Ativações: resultado do ciclo (motor × controle), comportamento e previsão, textos dos avisos
- **Modelo usado:** Claude Fable 5.2.
- **Objetivo do Marcelo (17/11):** motor organizado, com avaliação dos KPIs, integrado ao CRM, que meça melhor os resultados, tire o processo da mão da operação, ative mais cedo dosando a fila, melhore os textos e entenda o comportamento para prever.
- **Resultado do ciclo (`motor/resultados.py`, `GET /api/motor/resultados`):** comparação por **intenção de tratar**. De um lado todos os alunos fora do controle (recebendo ou não mensagem), do outro os 5% sorteados. Como o sorteio é por aluno, a diferença é o efeito do motor. **Não comparar "quem recebeu" com "quem não recebeu"**: quem recebe é escolhido pelo estado, e a conta sairia viciada.
  - Medidas: pagou em dia (baixa até o prazo efetivo do dia 10 + folga), pagou até o dia 25, diferença em pontos percentuais com intervalo de 95%, alunos a mais em dia, por estado do aluno ao entrar no ciclo.
  - "Conclusivo" só com o intervalo inteiro acima (ou abaixo) de zero **e** controle com 100 alunos ou mais. Com 5% de controle em ~15 mil alunos, efeito menor que uns 3,5 pontos não dá para afirmar num ciclo só.
  - Por mensagem e variante: entrega, leitura, resposta, pedidos para parar ou reclamações por 1.000, e pagou em dia de quem recebeu (descritivo, serve para comparar variantes, não para medir efeito).
  - Avisos na tela: ciclo ainda aberto, controle pequeno, controle contaminado (aluno do controle que recebeu mensagem), ciclo sem envio real.
- **Comportamento e previsão (`motor/previsao.py`):** dos ciclos fechados do semestre, de cada estado quantos pagaram em dia, depois ou não pagaram no ciclo seguinte; aplica essas taxas aos alunos de hoje (previsão com margem) e compara o que já foi pago com a curva dos ciclos fechados (ritmo). Estado com menos de 30 casos usa a taxa geral; sem ciclo fechado não há previsão. **É leitura: não muda decisão do motor.**
- **Textos (`motor/textos.py`):** 9 propostas (6 mensagens, variantes A/B onde faz sentido) e `avaliar`, que aponta variável faltando, texto começando ou terminando em variável, tamanho, CAIXA ALTA, pontuação repetida, palavra de ameaça fora da mensagem firme, botão longo e botão que o motor não lê sem IA. **Nenhuma proposta está cadastrada na Meta nem no CRM** (`aprovado=False`); o envio real segue usando `MOTOR_TEMPLATE_<MENSAGEM>`.
- **Limite conhecido:** uma campanha por dia = um template, então A e B da mesma mensagem não saem no mesmo dia. Comparar variantes pede alternar por dia ou por ciclo (decisão em aberto).
- **Ambiente local:** `python scripts/motor_local.py demonstrar` põe 6.000 alunos de mentira (`demo-...`) no banco local para ver os blocos; `zerar` apaga.
- **Histórico (`motor/historico.py`, `scripts/motor_importar_historico.py`):** CSV `contact_id,ciclo,baixa_em` (baixa vazia = fechou sem pagar), exportado do histórico do campo "Dia 10" do CRM. Sem `--aplicar` o script só confere e mostra o resumo; com `--aplicar` grava em `motor_aluno_ciclo` com `ON CONFLICT DO NOTHING` (nunca sobrescreve o que o motor registrou). Só entram ciclos anteriores ao corrente; ciclo importado não tem grupo de controle. **O CSV não entra no repositório e a aplicação em produção depende de autorização.** Sem importar, a previsão só aparece depois do primeiro ciclo completo.
- **Base da trava de fila (`MOTOR_FILA_BASE`), decisão do Marcelo em 17/11: `dia`.** A subida da fila é medida desde antes do 1º lote do dia, o dia inteiro, sem expirar (regra da simulação de referência): a fila não pode subir um degrau por lote. `lote` (subida desde o último lote, valendo `MOTOR_FILA_BASE_VALIDADE_MIN`) continua disponível por configuração. O intervalo entre lotes segue em `MOTOR_VIDA_MIN_LOTE_MIN`.

### 2026-11-13 — Motor de Ativações: ambiente local de teste e reprise de rodada real
- **Modelo usado:** Claude Fable 5.2.
- **Pedido do Marcelo (13/11):** "o motor pode ser publicado local para testes" e refazer rodadas reais "simulando exatamente o que aconteceu, mas com disparo mais cedo, dosando por fila", sem nenhuma mensagem real.
- **Ambiente local (`scripts/motor_local.py`, tudo em `.motor-local/`, fora do git):**
  - `python scripts/motor_local.py preparar` — uma vez: cria o ambiente Python (`requirements.txt`), um Postgres próprio em `127.0.0.1:55440` (banco `dcz_sync_local`) e as tabelas `motor_`.
  - **Subir:** configuração `motor-local` do `.claude/launch.json` (ou `python scripts/motor_local.py`). Sobe o Postgres local, o worker em processo próprio (`.motor-local/worker.log`) e o painel em `http://127.0.0.1:5057/`, já logado (`DEV_SKIP_AUTH`), página Acadêmico → Motor de Ativações.
  - **Parar:** parar a configuração (ou Ctrl+C). Se sobrar processo: `python scripts/motor_local.py parar`.
  - **Zerar o banco local:** `python scripts/motor_local.py zerar`.
  - **Travas do script:** o banco é sempre o local (as variáveis de banco do script valem sobre o ambiente e sobre qualquer `.env`); `MOTOR_ENABLED=1` e `MOTOR_DRY_RUN=1` fixos, então a escrita no CRM fica travada; os agendamentos do painel não rodam; só escuta em 127.0.0.1.
  - **Leitura do CRM ao vivo (opcional, só GET):** `EDUIT_CRM_TOKEN` em `.motor-local/env` (modelo: `.env.motor-local.example`). Sem token o worker fica sem fila e sem carga, e o ambiente serve para a reprise.
  - **Limite:** local não recebe o webhook de respostas do CRM (precisaria de endereço público). Resposta de aluno ao vivo não aparece; a página avisa.
- **Reprise (`motor/reprise.py`, `routes/motor_reprise.py`, bloco "Reprise de uma rodada real" na página):** lê `rodada_AAAA-MM-DD.json` da pasta `MOTOR_REPRISE_DIR` (local: `.motor-local/rodadas`). Sem a pasta, o bloco não aparece, então **em produção nada muda**. Não chama o CRM, não lê nem grava no banco, não envia.
  - **Arquivo de rodada:** sem identificador de contato, sem texto e sem nome de atendente. `destinatarios` na ordem real ({`envio_s`, `humano_s`...}), `fila_humana_de_fundo_por_minuto` (chegadas de fundo, 1.440 posições), `atendentes_ativos_por_meia_hora` (48). **Arquivo de rodada não entra no repositório.**
  - **Conta:** relógio simulado minuto a minuto; fila = fundo + alunos da rodada que chegam a atendente conforme o motor envia; equipe real do dia atendendo em ordem de chegada, 7,8 primeiros atendimentos por atendente por hora (calibrado em 10/11). Quem decide é `governador.decidir`, com os limites da tela.
  - **Parâmetros da tela:** início (9h às 10h; nunca depois das 10h), lotes (1º, 2º, demais) ou tamanho pela folga (`governador.tamanho_do_lote`), trava de segurar e de pausar, base da trava, intervalo entre lotes, parcela que a IA segura a mais (0 a 40%), atendimentos por hora, teto do dia.
  - **Padrão da tela = simulação de referência de 13/11:** lotes 300/600/1.200, 15 min entre lotes, +30/+60 sobre o nível de antes do 1º lote do dia, sem teto do dia. Conferido: 10/11 às 10h dá 14 lotes, último envio 18h04, pico 118 (referência: 14, 18h03, 117); 26/10 dá 7 lotes, 11h58, pico 23 (referência: 7, 11h58, 24). Diferença de 1 por arredondamento de minuto.
- **Gráfico da reprise (17/11):** dois painéis com o mesmo eixo de horas, envios acumulados em cima e fila embaixo, motor e dia real (nunca dois eixos no mesmo painel). Toda rodada já começa passando o dia como filme (pedido do Marcelo: "antes era animado, eu via a evolução"): o gráfico é revelado das 8h às 22h em 15 s a 2 min, com relógio, envios, fila e estado do motor (enviando, segurando, pausado). "Mostrar tudo" pula para o fim e "Assistir de novo" repete.
- **Divergência a decidir (a página avisa):** o padrão da reprise não é igual ao código do motor em três pontos. No código, a trava mede a subida desde o **último lote** (valendo 2 h), o intervalo é de **30 min** e o teto é de **4.000 por dia**. Com as regras do código (base "último lote", 30 min, tamanho pela folga), 10/11 dá 14 lotes, último envio 18h10 e pico 109; 26/10 dá 8 lotes, 13h32 e pico 22. Qual das duas vale no piloto é decisão do Marcelo.

### 2026-11-13 — Motor de Ativações: prazo efetivo (dia 10 ou 25 em fim de semana ou feriado vale no primeiro dia útil seguinte)
- **Modelo usado:** Claude Fable 5.2.
- **Decisão do Marcelo (13/11):** "use 26/10 como referência, foi o primeiro dia útil, isso pode acontecer tanto com dia 10, assim como dia 25. O pagto pode ser feito no prox dia util".
- **Uma função só:** `motor.calendario.prazo_efetivo(ciclo, dia, feriados)`. Ninguém mais no motor usa o dia 10 ou o dia 25 "cru". Feriados = nacionais (fixos, Carnaval, Sexta-feira Santa, Corpus Christi) mais os de `MOTOR_FERIADOS`.
- **Onde entra:**
  - corte de "pagou em dia" e corte do dia 25: prazo efetivo + `folga_baixa_du` dias úteis (`estados.corte_dia10`, `estados.corte_dia25`);
  - lembretes: os 3 dias úteis **antes do prazo efetivo** (`agenda.datas_de_lembrete`);
  - recuperação: dias úteis **depois do prazo efetivo do dia 25**, até o dia 30 (`agenda.datas_de_recuperacao`). No dia do prazo ainda é dia de pagar: o ciclo só conta como "sem pagar" a partir do dia seguinte (`estados.historico_com_ciclo_vencido`);
  - texto do aviso: a variável `{{3}}` do template leva o prazo efetivo (`envio.componentes_do_template`). Em outubro/2026 o lembrete do dia 25 diria "26/10".
- **Casos cobertos por teste (`PrazoEfetivoTest`):** 25/10/2026 (domingo) → 26/10; 10/10/2026 (sábado, com feriado em 12/10) → 13/10; 25/12/2026 (Natal) → 28/12; 10/01/2027 (domingo) → 11/01.
- **Efeito no calendário:** outubro/2026 teria lembretes do dia 10 em 7, 8 e 9/10 e do dia 25 em 21, 22 e 23/10, com recuperação de 27 a 30/10. Dezembro/2026: lembretes do dia 25 em 22, 23 e 24/12, recuperação em 29 e 30/12, corte do dia 25 em 31/12. **Novembro/2026 não muda** (10 e 25 são dias úteis): lembretes do dia 25 em 19, 23 e 24/11.
- **Ponto de atenção:** 24/12 e 31/12 contam como dia útil. Se a equipe não atende nesses dias, incluir as datas em `MOTOR_FERIADOS` (o motor então recua os lembretes para 21, 22 e 23/12). Feriado municipal ou bancário fora da lista nacional também só entra por `MOTOR_FERIADOS`.

### 2026-11-13 — Motor de Ativações: envio real vira UMA campanha por dia sobre a etiqueta do dia (substitui o "lote com etiqueta por aluno")
- **Modelo usado:** Claude Fable 5.2.
- **Decisão do Marcelo (13/11, "vamos vamos"):** o motor não etiqueta mais aluno por aluno a cada lote. Esta entrada **substitui o item 7 e os "Trilhos do envio real" da entrada abaixo**, e tira do envio real a ordem por risco e o loteador por lista de contatos (a ordem de envio é a do CRM). Em simulação nada disso muda: o motor continua montando lotes por aluno para mostrar o que consideraria elegível.
- **Público:** a etiqueta do dia, aplicada pela importação diária da equipe. O motor não cria nem aplica essa etiqueta. O nome (ou o id) é informado **na aprovação do plano**: no plano real a página pede a etiqueta e a rota recusa a aprovação sem ela (`motor_planos.etiqueta_dia`).
- **Uma campanha por dia de envio** (`motor/envio.py`): `POST /api/integrations/campaigns` com `filters.tagIds: [etiqueta do dia]`, `filters.excludeTagIds: [...]`, `sendRate: 1` e o primeiro nome por `templateComponents`; confere o rascunho; lança; **dosa com `pause` e `resume`**. Um "lote" passou a ser uma **janela**: retoma, deixa andar N segundos (cerca de N mensagens) e pausa. N vem da mesma conta da folga da equipe, com a rampa de 300, 600 e até 1.200. A janela seguinte só abre quando o governador libera (30 min desde a anterior e fila menos de 30 acima do nível da janela anterior). Cada janela é uma linha de `motor_lotes`; o estado da campanha fica em `motor_planos.campanha` (JSON).
- **Exclusões por `excludeTagIds`:** "Sem lembretes de mensalidade", "Sem mensagens automáticas" (as que existirem no CRM) e a etiqueta do grupo de controle do mês. O filtro depende do `caiovpinheiro/backend_crm1#278`, ainda aberto. **Se a API responder `AUDIENCE_FILTERS_INVALID`, o motor não lança**: a campanha do dia vai para `erro` com o motivo no diário, e não há tentativa sem a exclusão.
- **O motor só etiqueta o grupo de controle:** 5% sorteados, uma vez por mês, com a etiqueta `motor-controle-AAAA-MM` (de 300 a 460 chamadas, dentro do orçamento de 60 por minuto, em vários ticks). Começa depois da aprovação do plano e a campanha só é lançada com o controle inteiro etiquetado (`motor_aluno_ciclo.controle_etiquetado`). **Atenção:** etiquetar dispara o gatilho `tag_added` do CRM em cada um desses contatos.
- **Conferência do público antes de lançar (`conferir_publico`):** pela base de negócios, o motor conta quem está na etiqueta do dia, quem sai pelas etiquetas de exclusão ou pelo controle já etiquetado, e quem receberia sem dever (fora da graduação, fora de Em Curso, sem mensalidade em aberto, negócio em dois níveis, sem telefone, controle sem etiqueta, quem pediu para parar pelo motor e não tem a etiqueta de exclusão). **Se os indevidos passarem de 2% de quem receberia (`MOTOR_PUBLICO_DIFERENCA_MAX`, teto de 10% em código), ou se a etiqueta do dia não tiver ninguém na base, o lançamento é recusado**, com a contagem por motivo no diário. Uma carga nova refaz a conferência. Com isso o filtro de graduação e as regras por aluno deixam de ser aplicados no envio: valem como conferência, não como seleção.
- **Trilho depois de lançar:** o público é fixado no lançamento. Se a campanha tiver mais destinatários do que a conferência previu (folga de 2% ou 10 pessoas), é cancelada e vai para `erro`.
- **Fim do dia:** no fim do expediente, na parada geral, na trava de experiência no nível de encerrar ou ao bater o teto do dia, a campanha é **cancelada** (`cancel`). Os pendentes não recebem, e o motor registra quantos ficaram (`campanha.nao_enviados`). **A campanha nunca atravessa o dia**: quem pagou depois do lançamento ainda receberia ao retomar. Se o worker ficou fora do ar, a primeira coisa que ele faz no dia seguinte é cancelar a campanha antiga.
- **A pausa pega em cerca de 5 s:** cada janela fecha 5 s antes do tamanho pedido (`pausa_atraso_s`). Como o worker anda de 30 em 30 segundos, uma janela pode passar até uns 30 do tamanho pedido; a medição diz quanto saiu de verdade.
- **Livro-razão por aluno:** como o motor não escolhe mais aluno por aluno, `motor_mensagens` em envio real é preenchido **depois**, pela leitura dos destinatários da campanha (quando ela termina e de novo 24 h depois do lançamento; uma página por tick). Pendente de campanha cancelada entra como `nao_enviado` (o CRM marca como FAILED sem hora de envio e sem código de erro) e não conta no limite do aluno nem no teto do dia. Erro 131026 bloqueia o número. Consequência: **o limite de 2 mensagens por aluno por ciclo e a regra de uma por dia não são mais garantidos pelo motor no envio real**; dependem de a etiqueta do dia vir certa.
- **Respostas em dia de campanha:** como o livro-razão por aluno só enche depois, o receptor grava a resposta de quem está na base com a mensalidade em aberto enquanto existir campanha do motor no dia.
- **Plano fecha depois da carga do dia, não por horário:** a carga do campo `dia` é importada à mão entre 10h e 14h (16h51 em 10/11). O motor relê a base a cada 30 min durante o expediente e só monta o plano quando vê pelo menos 50 mudanças no Dia 10 no dia (`MOTOR_CARGA_DIA_MIN_MUDANCAS`; 0 não espera). 8h30 continua sendo só o horário mais cedo. Antes de lançar, a base também é relida a cada 30 min.
- **Uma campanha = um template:** em dia com mais de uma mensagem no calendário (dias do vencimento do dia 10: aviso do calouro, lembrete e reconhecimento) o envio real manda só a de mais elegíveis. Para o piloto de 24/11 isso não pesa (é só o lembrete do dia 25); precisa de decisão antes de dezembro.
- **Quem pediu para parar pelo motor:** o bloqueio fica no banco do motor, não no CRM. Enquanto ninguém aplicar "Sem lembretes de mensalidade" nesses contatos, eles aparecem na conferência como indevidos. São poucos, mas contam no limite de 2%.
- **Tabelas:** `motor_alunos.etiquetas`, `motor_aluno_ciclo.controle_etiquetado`, `motor_cargas.mudancas`, `motor_planos.etiqueta_dia` e `motor_planos.campanha`; saíram de `motor_lotes` as colunas do desenho antigo (etiqueta do lote, etiquetados, leituras).
- **Testado só com CRM de mentira** que envia 1 mensagem por segundo do relógio do teste: `tests/test_motor_envio.py` (uma campanha no dia, só o controle etiquetado, exclusões no filtro, janelas e intervalo de 30 min, pausa pela fila, cancelamento no fim do expediente com os não enviados, campanha de dia anterior, teto do dia, API sem `excludeTagIds`, conferência recusando e reabrindo, público maior que o conferido, 403, passo sem resposta) e a espera pela carga do dia. 177 testes sem rede e sem banco.

### 2026-11-13 — Motor de Ativações: o que falta para o piloto "19/11 observa, 24/11 envia" (rotas de integração, respostas, Jev, trava de experiência, aprovação e envio real travado)
- **Modelo usado:** Claude Fable 5.2.
- **Pedido (Marcelo, 13/11, pela consolidação):** construir o que falta para o piloto do financeiro. Em 19/11 o motor só simula ao lado da fila; em 24/11 saem lotes reais pequenos. Sem merge, sem envio real nesta entrega, nada no código do CRM. Esta entrada **substitui** o que as duas entradas de 12/11 dizem sobre: limite de 180 req/min, fila em `/api/painel/service`, tetos fixos de fila (60/100) e maior espera nas regras, janela 9h–14h, tamanho do lote `÷ 0,04`, dias 8/9 e 22/24, "o envio real não existe" e "`ClassificadorJev` sem chamada".
- **Decisões do Marcelo (13/11):** piloto só com graduação; controle de 5% sorteado a cada mês (como já estava); Jev liberado para classificar respostas mascaradas; agente da Anthropic só em dezembro (piloto "fórmula"); o plano do dia é montado pelo motor e aprovado por ele.
- **1. Cliente das rotas de integração (`motor/crm.py`):** fila por `GET /api/integrations/service-queue` (a hora da leitura é o `asOf` da resposta; o cliente guarda a resposta por 15 s, igual ao cache do CRM). Campanha por `/api/integrations/campaigns` (criar, ler, `launch`, `pause`, `resume`, `cancel`, `stats`, `recipients`). **Orçamento de 60 chamadas por minuto, com teto de 60 em código** (`MOTOR_CRM_RPM` só aperta), em janela deslizante, com 10 reservadas para a prioridade alta: fila, resultado e comandos de campanha passam na frente de etiquetagem, destinatários e carga. No 429 espera o `Retry-After`; se repetir, dobra a cada tentativa. A resposta de destinatários traz nome e telefone: `limpar_destinatario` descarta e fica só com contato, status, código de erro e horários. O tick do worker passou de 90 s para **30 s** (fila lida a cada 30 s = 2 chamadas por minuto).
- **Conferência ao vivo das rotas de integração (13/11, só GET, feita pela sessão de consolidação) e o que mudou por causa dela:**
  - **A fila do CRM não é a fila viva.** `awaitingReply` veio em 90 num dia comum, com 57 conversas paradas havia mais de 1 hora e 8 com agente de IA; `longestWait` veio em 38 horas úteis com `overSla` ligado. Por isso **a maior espera saiu das regras** (continua na tabela da página) e **o teto fixo de fila (60/100) deu lugar à subida desde o lote**: o motor guarda o `awaitingReply` de quando o lote é lançado, **segura o próximo quando a fila sobe 30 acima desse nível e pausa quando sobe 60** (`MOTOR_FILA_SOBE_SEGURA`, `MOTOR_FILA_SOBE_PAUSA`; tetos de 30 e 60 em código, o ambiente só aperta). Sem lote anterior, o número absoluto não segura. O mínimo de atendentes online continua (veio 5 de 23).
  - **Premissa minha:** o nível do lote vale por 2 horas (`MOTOR_FILA_BASE_VALIDADE_MIN`; 87% das respostas de um lote chegam nesse prazo). Depois disso a subida já não é daquele lote, e o próximo mede a partir do nível do momento. Sem isso, uma subida natural da fila à tarde seguraria o motor até o fim do dia. Risco conhecido da regra: como cada lote mede a partir do nível do anterior, a fila pode subir em degraus de até 29; a rever com a leitura de 19/11.
  - **`stats` e `recipients` medem coisas diferentes.** Na campanha de 10/11 o `stats` dizia 0 pendentes e 100% de entrega, com 183 destinatários `PENDING` numa campanha concluída. **O lote é medido pelos destinatários por status** (`recipients?status=X&perPage=1`, lendo o campo `total`: 4 chamadas por minuto por campanha ativa, em prioridade alta); do `stats` ficam só o status da campanha, o total e os respondidos. **`PENDING` em campanha concluída é "não enviado"**: a mensagem fica com status `nao_enviado`, não conta no limite de 2 por ciclo do aluno nem no teto do dia, e o lote registra quantos ficaram sem envio.
  - **O cliente se dosa sozinho.** As respostas normais não trazem `X-RateLimit-*` (só o 429 traz); nada no cliente depende desse cabeçalho. O limite do CRM é de 240 por minuto por token (lido no código); o motor segue em 60. Nenhum teste provoca o 429 de propósito: os testes de 429 usam transporte de mentira.
- **Decisão do Marcelo (13/11) sobre essas três mudanças:** "seguir as recomendações, desde que o motor não seja enviesado pelo produto". A trava de fila relativa e a medição por destinatários ficam no motor; nenhuma rota do CRM muda.
- **Token de papel mínimo e 403:** o token do motor será de um usuário com o mínimo (ver relatórios; ver, criar, enviar e cancelar campanha; ver negócios; ver e editar contatos). Quando o CRM responde 403, o cliente guarda a permissão que faltou (`required`) e **não chama a mesma rota de novo até o worker reiniciar** (`CrmMotor.negadas`). O diário recebe uma entrada com a permissão. No envio real o lote vai para `erro` (se a campanha já estava enviando, o motor tenta pausá-la antes). **Lote em `erro` segura o dia:** nenhum lote real novo sai até alguém conferir. Para voltar: corrigir o papel do usuário do token e reimplantar o worker.
- **2. Receptor de respostas:** `POST /webhooks/motor/respostas` no painel (rota em `routes/motor_ativacoes.py`), para o webhook de integração `message_received` do CRM. **Sem sessão:** `routes/auth.py` libera exatamente esse caminho com POST, e a rota exige a assinatura `X-Eduit-Signature: sha256=<HMAC-SHA256 do corpo>` com `MOTOR_WEBHOOK_SECRET` (sem segredo responde 503; assinatura errada, 401). Confere a organização se `MOTOR_CRM_ORG_ID` estiver definido. A rota não chama serviço externo: botão é classificado na hora; texto livre é mascarado e fica em `motor_respostas.texto_pendente` até o worker classificar (no tick seguinte) e apagar. Só grava resposta de quem recebeu **envio real do motor nos últimos 7 dias**; com `MOTOR_RESPOSTAS_OBSERVAR=1` (dia 19/11) grava também de quem está na base com a mensalidade em aberto. No máximo 3 por aluno por dia; `waMessageId` evita duplicar. A resposta fica ligada ao último envio do contato e ao lote.
- **Limite conhecido do webhook:** o CRM não emite `message_received` quando o robô ou uma automação assume a mensagem, e não reenvia se a entrega falhar. A contagem do motor é **menor** que o total de respostas. O `repliedAt` da leitura de destinatários (2 h e 24 h) cobre o "respondeu ou não"; o webhook cobre o conteúdo.
- **Guardar o texto mascarado por 30 dias (D6, pendente):** atrás de `MOTOR_GUARDAR_TEXTO=1`, **desligado**. Ligado, o texto vai para `texto_mascarado` com `expira_em` e é apagado pelo worker no prazo (teto de 30 dias em código).
- **3. Jev de verdade (`motor/classificador.py`):** `POST https://api.typesafe.ai/v1/systemone`, `model` de `MOTOR_JEV_MODELO` (padrão `jev-latest`), `state` = texto mascarado, uma pergunta `tema` do tipo `choice` com 11 rótulos; lê `answers.tema.choice` e `.confidence`. Chave em `TYPESAFE_API_KEY`, só no serviço do worker. Rótulos novos: `pediu_parar`, `reclamou`, `numero_errado` (e `desconto_valor_prazo`, `outro_assunto`, `sem_conteudo`). Confiança abaixo de 0,7 vai para revisão. Sem chave, ou em qualquer falha (rede, 4xx/5xx, formato), valem as regras por palavra-chave, que por terem confiança 0,6 também vão para revisão. O texto nunca vai para log nem para mensagem de erro. **Formato lido no script do teste de 12/11, não na documentação da TypeSafe; nenhuma chamada ao vivo foi feita nesta entrega.**
- **Mascaramento:** e-mail, toda sequência de 5 ou mais dígitos e nome que vem depois de "meu nome é", "sou o/a", "aqui é", "me chamo". **Limite:** nome solto no meio da frase, sem essas marcas, não é reconhecido (o evento do CRM não traz o nome do contato para comparar).
- **Efeito da resposta no aluno:** "já paguei" tira dos lembretes por 5 dias úteis; `pediu_parar` e o botão "Não quero lembretes" bloqueiam todas as réguas (`motor_alunos.bloqueio_motor`, que a carga não apaga); `numero_errado` bloqueia; `reclamou` suspende a régua até o próximo ciclo. **`pediu_parar`, `reclamou` e `numero_errado` valem mesmo com confiança baixa** (na dúvida, não insistir); os demais só com confiança de 0,7 ou mais.
- **4. Variante e nível:** `motor_lotes.variante` e `motor_mensagens.variante`, padrão `A`. **Só entra quem tem o campo `nivel` igual a "graduacao"** depois de tirar espaços, acento e maiúsculas (`MOTOR_NIVEL_ALVO`; vazio aceita todos). O campo `nivel` passou a ser obrigatório na carga. Contato com negócio em mais de um nível fica de fora. Etiquetas do contato que sempre excluem: **"Sem lembretes de mensalidade"** e **"Sem mensagens automáticas"** (mais as de `MOTOR_TAGS_BLOQUEIO`).
- **5. Trava de experiência (trilho novo, tetos em código):** alunos distintos que pediram para parar ou reclamaram no dia, por 1.000 mensagens entregues (enquanto a entrega não é conhecida, por 1.000 enviadas). **8 por 1.000 com pelo menos 5 casos: segura o próximo lote. 15 por 1.000: encerra o dia** (pausa a campanha em andamento, adia os lotes pendentes, plano vira `encerrado`). O ambiente só aperta esses números. Aparece na página por lote e no dia. Segurou, não volta sozinha no mesmo dia: a taxa só cai com entregas novas, e não há entregas novas.
- **6. Aprovação do plano:** botão "Aprovar plano" na página (`POST /api/motor/plano/aprovar`), grava quem e quando. **Em modo real nenhum lote sai sem o plano aprovado** (`trilhos.validar_lote`, recusa `plano_nao_aprovado`). O plano real e o simulado são linhas separadas; a página mostra o real quando existe.
- **7. Envio real (`motor/envio.py`), travado [SUBSTITUÍDO no mesmo dia pela entrada acima: uma campanha por dia sobre a etiqueta do dia]:** só com as quatro chaves juntas: `MOTOR_ENABLED=1`, `MOTOR_DRY_RUN=0`, motor ligado na página e plano aprovado. Etapas do lote: `etiquetando` (cria a etiqueta `motor-AAAAMMDD-lN-mensagem` e etiqueta os contatos a cerca de 50 por minuto, em vários ticks; um lote de 1.200 leva uns 24 minutos) → campanha TEMPLATE em rascunho com `filters.tagIds`, `sendRate` 1 e `templateComponents` com `{{contact.name | first}}`, mês e prazo → **confere o rascunho** (status `DRAFT` e filtro igual à etiqueta do lote; se não bater, cancela) → `launch` → `enviando` (resultado a cada 1 min, medido pelos destinatários por status) → `concluido`. Pausa na emergência (fila 60 acima do nível do lançamento, falha acima de 6%, trava de experiência, fim do expediente, motor desligado) e retoma quando o governador libera; **parada geral cancela**. Destinatários lidos 2 h e 24 h depois do lançamento, uma página por tick; erro 131026 bloqueia o número. Um lote real por vez; os 30 minutos de vida contam do lançamento.
- **Trilhos do envio real:** campanha com mais destinatários que o lote é cancelada (etiqueta casando onde não devia); lote pausado ou em etiquetagem de dia anterior é cancelado, não retomado (a lista é refeita a cada dia); cada passo que escreve é registrado antes em `motor_acoes`. **Passo que ficou "iniciado" sem resposta não é repetido às cegas:** a etiqueta é reencontrada pelo nome, o lançamento é conferido pelo status da campanha, e a criação da campanha (que não tem como conferir) põe o lote em `erro` à espera de uma pessoa.
- **Canal e template por ambiente:** `MOTOR_CANAL_ID` e `MOTOR_TEMPLATE_<MENSAGEM>` (piloto: `MOTOR_TEMPLATE_LEMBRETE_DIA25=motor_lembrete_dia25_a`). Sem os dois, o lote real é recusado. Variáveis do corpo, nesta ordem: primeiro nome, mês por extenso, prazo (`25/11`).
- **Testado só com CRM de mentira:** nenhum POST ao vivo. `tests/test_motor_envio.py` cobre as quatro chaves, a ordem das chamadas, o público igual ao lote, o orçamento de 60 por minuto, pausa, retomada, cancelamento e os passos incertos.
- **Regras que vieram do simulador (`crm1/docs/simulador-motor-financeiro.html`):**
  - **Tamanho do lote pela folga da equipe** (mesma conta de `tamanhoLote`): folga por hora = atendentes online × 6 − 1,1 × 28 conversas que já chegam sem campanha; conversas = folga × 30 min + metade do espaço que a fila ainda pode subir até o limite de segurar; lote = conversas ÷ 0,025 (91 respostas por 1.000 envios × 27% indo para atendente), de 50 em 50, entre o mínimo de 200 e o teto. Substitui a conta `÷ 0,04`.
  - **Rampa do dia do piloto:** primeiro lote até 300, segundo até 600, depois até 1.200 (`MOTOR_RAMPA`); **teto do dia 4.000** (era 7.000).
  - **Último lote 1 hora antes do fim do expediente** (`MOTOR_CORTE_MIN`, padrão 60). Decisão do Marcelo (13/11): "atendimento vai até as 22h". **Expediente padrão das 9h às 22h (`MOTOR_JANELA_FIM_H`, teto de 22h em código); o último lote sai até as 21h, e nenhum lote novo sai depois das 21h, seja qual for a configuração.** Às 22h o que ainda estiver enviando é pausado.
  - **Público dividido nos 3 dias úteis antes do vencimento** (`MOTOR_DIAS_ANTES_VENCIMENTO`): no primeiro dia um terço, no segundo dois terços (com o que sobrou), no último todos; quem cai em cada dia é sorteio estável por aluno. Novembro: lembrete do dia 25 em **19, 23 e 24/11**; do dia 10 em 5, 6 e 9/11. Substitui "dias 8 e 9" e "dias 22 e 24".
- **Premissa minha (o simulador não define): prioridade por risco na ordem dos lotes.** Risco pelo estado: Primeiro atraso > Não reage > Tardio > Sem histórico > Em dia > Silenciado; calouro pesa mais dentro do mesmo estado. **Dentro do mesmo risco a ordem é sorteada**, então quem fica de fora pelo teto do dia é amostra ao acaso do seu grupo. No piloto ninguém tem histórico importado, logo todos ficam em "Sem histórico" e a ordem é sorteio puro, como a página do piloto descreve; só o calouro sai antes. Se a decisão for outra, muda `motor/seletor.py::risco`.
- **Banco:** `sql/motor_ativacoes.sql` ganhou a tabela `motor_respostas` e colunas novas em `motor_alunos`, `motor_aluno_ciclo`, `motor_planos`, `motor_lotes` e `motor_mensagens`. Como nada foi aplicado em produção, as colunas entraram direto nos `CREATE TABLE`; **quem aplicou a versão de 12/11 em algum banco de teste precisa recriar as tabelas `motor_`.**
- **Variáveis novas do worker:** `TYPESAFE_API_KEY`, `MOTOR_CANAL_ID`, `MOTOR_TEMPLATE_LEMBRETE_DIA25`. **Do painel:** `MOTOR_WEBHOOK_SECRET`, `MOTOR_CRM_ORG_ID`, `MOTOR_RESPOSTAS_OBSERVAR` (só no dia 19). Lista completa no `.env.example`.
- **Cadastro do webhook (não feito):** `POST /api/integration-webhooks` no CRM com `{"url": "https://<painel>/webhooks/motor/respostas", "events": ["message_received"], "name": "Motor de Ativações"}`; o `secret` da resposta vai para `MOTOR_WEBHOOK_SECRET` do painel. É escrita no CRM: fica para o Marcelo ou para quem tiver o token, depois do merge.
- **Testes:** 177 sem rede e sem banco (`python -m unittest discover -s tests -p "test_motor_*.py"`) e 8 de integração contra um Postgres de teste (`MOTOR_TEST_DSN`).
- **Não muda:** o controle de 5% por mês, os estados do aluno, a parada geral, a trava de escrita em simulação, nenhuma outra tela do painel, o `requirements.txt`. Nada entrou no código do CRM.
- **Não coube ou depende de decisão:** conferência ao vivo das rotas de integração e do Jev (falta token e chave); remoção das etiquetas de lote depois do envio (ficam no CRM; seria mais uma chamada por contato); nome do aluno para mascarar texto livre; tela de configuração, variantes disputando e sugestão de texto (dezembro); histórico de setembro a novembro; D6 (guardar texto).

### 2026-11-12 — Motor de Ativações: versão 1 em simulação (pacote `motor/`, worker separado, página no painel)
- **Modelo usado:** Claude Fable 5.2.
- **Pedido:** primeira versão do motor que comanda os avisos de mensalidade da Cruzeiro EaD de fora do CRM, em lotes dosados pela fila de atendimento. Especificação: `crm1/docs/motor-ativacoes-plano.html` (v7). Nesta versão nada é enviado.
- **Onde fica:** pacote `motor/` (Python puro, sem lib nova), tabelas `motor_` no `dcz_sync` (`sql/motor_ativacoes.sql`), página `motor_ativacoes` (Acadêmico → Motor de Ativações; `routes/motor_ativacoes.py`). O laço roda em processo próprio, `python -m motor.worker`, nunca dentro do gunicorn.
- **Entrada segura:** `MOTOR_ENABLED=0` e `MOTOR_DRY_RUN=1` por padrão. Para simular são precisas duas chaves: `MOTOR_ENABLED=1` no serviço do worker **e** "Ligar" na página. **O envio real não existe nesta versão:** com `MOTOR_DRY_RUN=0` o worker avisa no diário e segue em simulação, e o cliente do CRM é criado com a escrita travada (`CrmMotor(permitir_escrita=False)`: POST/PUT/DELETE levantam `EscritaBloqueada` antes de sair para a rede). O envio real depende da F0 (entrada abaixo).
- **Trilhos (código, `motor/trilhos.py` + `motor/config.py`; o piloto não altera):** janela 9h–14h em dia útil (horário de Brasília; feriados nacionais + `MOTOR_FERIADOS`), teto diário 7.000, lote de até 1.200, no máximo 2 mensagens por aluno por ciclo, nunca duas no mesmo dia para o mesmo aluno (também `UNIQUE (contact_id, dia, simulado)` em `motor_mensagens`), uma mensagem por frente por ciclo, mensagem firme uma vez por ciclo, quem declarou pagamento sai por 5 dias úteis, exclusões (situação ≠ "Em Curso", sem telefone, erro 131026, recusou mensagens, grupo de controle), parada geral. As variáveis `MOTOR_*` só apertam: os tetos absolutos estão em `motor/config.py` (lote 1.500, dia 12.000, janela 9–14, 2 mensagens, 240 req/min).
- **Grupo de controle:** `sha256(sal|ciclo|contact_id)` em 10.000 faixas, 5% (`motor/sorteio.py`). Determinístico, refeito a cada ciclo, gravado em `motor_aluno_ciclo.controle` na abertura do ciclo; depois de gravado vale o que está gravado (trocar `MOTOR_CONTROLE_SAL` não muda ciclo aberto).
- **Aluno = contato do CRM** (`contact_id`), porque a mensagem vai para o telefone do contato. Contato com mais de um negócio vira um aluno só (vale o negócio Em Curso e em aberto). O motor não guarda nome, telefone, CPF, RGM nem e-mail.
- **Estados (`motor/estados.py`):** Não reage (2 ciclos seguidos sem pagar ou 2 lembretes sem reação) > Primeiro atraso (último ciclo sem pagar) > Silenciado (pediu, ou 3 ciclos em dia) > Em dia (2 ciclos em dia) > Tardio (último ciclo com baixa depois do corte) > Sem histórico. Atraso vence pedido de silêncio. O histórico recomeça a cada semestre (jan–jun, jul–dez). "Em dia" = baixa até o dia 10 **+ 3 dias úteis** (`MOTOR_FOLGA_BAIXA_DU`), porque a baixa chega D+1 a D+3. Depois do dia 25, ciclo corrente com Dia 10 e Financeira em Sim já conta como ciclo sem pagar (é o que põe o aluno em Primeiro atraso na janela de 26 a 30).
- **Calendário (`motor/agenda.py`):** dias 8 e 9 (aviso do calouro na 1ª mensalidade, lembrete do dia 10 para Tardio e Sem histórico, reconhecimento para Em dia), dias 22 e 24 (lembrete do dia 25 para quem segue em aberto, inclusive Silenciado), dias 26 a 30 (recuperação para Primeiro atraso, firme para Não reage). Dia que cai em fim de semana ou feriado é antecipado para o dia útil anterior. **20/11/2026 é feriado nacional:** o lembrete nominal do dia 22 cai em 19/11, e o piloto "20 e 24/11" do plano vira 19 e 24/11.
- **Governador (`motor/governador.py`):** PAUSAR (fora da janela, fila > 100, maior espera > 60 min, falha > 6% com 50+ enviados, campanha em andamento sem leitura da fila), SEGURAR (fila ≥ 60, menos de 5 atendentes online, lote anterior com menos de 30 min, sem leitura da fila nos últimos 5 min), senão LIBERAR. Tamanho do lote = (atendentes online × 8 − conversas aguardando) ÷ 0,04, limitado ao máximo. **Os limites 60/100/5/60 são provisórios**, à espera da decisão do usuário.
- **Piloto:** interface `motor/piloto.py`. `PilotoFormula` funciona sem chave (solta o próximo lote quando o governador libera). O piloto pode segurar quando o governador libera; não pode liberar quando o governador segura. `PilotoAgente` (Claude Sonnet pela API da Anthropic) é só o ponto de extensão, com a lista fechada `FERRAMENTAS_DO_AGENTE`; **nenhuma chamada à API da Anthropic foi escrita** (falta a chave; ao escrever, carregar a skill `claude-api`). Sem `anthropic` no `requirements.txt` por enquanto.
- **Classificador:** `motor/classificador.py`. Botão é tratado em código. `ClassificadorRegras` (palavra-chave) funciona sem chave. `ClassificadorJev` é ponto de extensão, sem chamada. Todo texto passa por `anonimizar` (e-mail, qualquer sequência de 5+ dígitos, nomes informados) antes de ir a qualquer classificador; confiança < 0,7 vai para revisão.
- **Carga (`motor/carga.py`):** lê a base inteira por `GET /api/deals` (páginas de 1.000) e confere o valor de cada campo aqui, pelo id. Não usa o filtro por campo do CRM porque ele falha aberto. Baixa só quando o campo vem explicitamente "Não", nunca por ausência. Carga com erro não altera nada. O ciclo do mês só abre quando há pelo menos `MOTOR_CARGA_MIN_ABERTOS` (8.000) alunos com Dia 10 = Sim; antes disso os "Sim" ainda são do mês anterior. Nomes dos campos por ambiente: `MOTOR_CAMPO_DIA10` (`dia`), `MOTOR_CAMPO_FINANCEIRA` (`situacaofinanceira`), `MOTOR_CAMPO_SITUACAO` (`situacao`), `MOTOR_CAMPO_CALOURO` (`calouro`), `MOTOR_CAMPO_NIVEL` (`nivel`); **conferir os nomes reais** com `scripts/motor_f0_check.py`.
- **Cliente do CRM (`motor/crm.py`):** usa `services/eduit_crm.request_full` (novo: devolve status e headers). Host `MOTOR_CRM_BASE_URL` (padrão `https://integrations.bwipo.com`, o único que aceita Bearer). 180 req/min em janela deslizante (o CRM corta em 240 e o balde da organização é dividido com n8n e Disparador), repete em 429 respeitando `Retry-After`. `criar_campanha` só aceita público `tagIds` não vazio (filtro vazio ou desconhecido faria o CRM enviar para todos).
- **Um único motor ativo:** `pg_try_advisory_lock(2026111201)` numa conexão dedicada. Segundo worker fica em espera e assume se o primeiro cair.
- **Tabelas:** o SQL **não roda no boot** do painel nem do worker. Aplicar com `python scripts/apply_motor_sql.py` (pede confirmação; só cria `motor_*`). Sem as tabelas a página mostra "não instalado" e o worker espera. **Em produção, aplicar só com autorização do usuário.**
- **Segundo serviço no EasyPanel (ainda não criado):** serviço novo do tipo App, mesma imagem do painel (`ghcr.io/mfpi1209/dcz-crm-sync:latest`), comando `python -m motor.worker`, sem porta e sem domínio, 1 réplica. Variáveis: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASS`, `DB_NAME` (as do painel), `EDUIT_CRM_TOKEN`, `MOTOR_ENABLED=0`, `MOTOR_DRY_RUN=1`. Opcionais: `MOTOR_PIPELINE_ID`, `MOTOR_TAGS_BLOQUEIO`, `MOTOR_FERIADOS`, limites `MOTOR_*` (lista no `.env.example`). O webhook do GitHub Actions só reimplanta o painel: o worker é reimplantado à mão ("Implantar"), fora da janela de envio, e é isso que impede um push de parar o laço. Ordem: aplicar o SQL → criar o serviço → conferir "Worker: Ativo" na página → `MOTOR_ENABLED=1` → "Ligar".
- **Ensaio sem a fila real:** `MOTOR_SIM_FILA="aguardando,atendentes"` (ex.: `45,10`) dá uma fila hipotética **só em simulação** e só quando a leitura real falha; cada leitura fica marcada como ensaio.
- **Permissão:** `motor_ativacoes` entrou em `ALL_PAGES` e no grupo Acadêmico da Config. Admin vê sempre; os demais precisam da permissão marcada.
- **Testes:** `python -m unittest discover -s tests -p "test_motor_*.py"` (116 testes, sem rede e sem banco). `tests/test_motor_pg.py` roda contra um Postgres de teste quando `MOTOR_TEST_DSN` aponta para um banco terminado em `_teste`.
- **Não muda:** nenhuma outra tela, o agendador do painel, o `requirements.txt`, a página "Ativações Acadêmicas" (proxy do n8n).
- **Pendente:** envio real (depende da F0), histórico de setembro a novembro (o motor aprende de novembro em diante; para começar com estados prontos é preciso importar a classe de cada ciclo a partir do `deal_events`), bloqueio por erro 131026 (precisa ler os destinatários das campanhas), leitura de respostas (webhook `message_received`), piloto agente, Jev.

### 2026-11-12 — Motor de Ativações — F0: o que a API pública do CRM acadêmico permite (lido no código, `backend_crm1` `origin/main` 5d1352b)
- **Modelo usado:** Claude Fable 5.2.
- **Como foi feito:** leitura do código do backend do CRM. **Nenhuma chamada ao vivo:** o checkout local do painel não tem `.env`, então não havia `EDUIT_CRM_TOKEN`. `python scripts/motor_f0_check.py` (só GET, não imprime token nem dado de aluno) faz a conferência ao vivo quando houver token.
- **Achado principal: com Bearer `eduit_…` não dá para ler a fila pelo painel nem pausar ou acompanhar campanha; criar e lançar só pelo construtor de campanhas.** `GET /api/painel/service`, todas as rotas `/api/campaigns/*` (inclusive pause, resume, cancel, stats e recipients) e `/api/meta/whatsapp/message-templates` usam `withOrgContext` (só cookie de sessão) e respondem 401 a um token válido. O plano supunha o contrário. Com Bearer funcionam: `/api/deals`, `/api/contacts`, `/api/contacts/{id}/tags`, `/api/tags` (GET/POST), `/api/custom-fields`, `/api/conversations` (com `counts=1` devolve contadores por aba: possível aproximação da fila, a validar), `/api/whatsapp-template-configs/approved`, `/api/integration-webhooks` e o construtor de campanhas.
- **Construtor de campanhas (aceita Bearer):** `GET/POST/PATCH /api/campaign-builder/drafts`, `POST …/drafts/{id}/preview` e `POST …/drafts/{id}/launch` usam `authenticateApiRequest`. Todas exigem o recurso `campaign_builder_v2` ligado para a organização (padrão desligado; desligado responde 403 `FEATURE_DISABLED`). `GET /api/campaign-builder/drafts` sem `id` responde 400 `DRAFT_ID_REQUIRED` quando o recurso está ligado, e é assim que `scripts/motor_f0_check.py` confere sem escrever nada. O rascunho (`src/features/campaign-builder/schema.ts`) aceita `name`, `type`, `channelId`, `filters` (`tagIds`, etapa, funil…), `templateName`, `templateLanguage`, `sendRate`, `scheduledAt`. Limites desse caminho: **não tem `templateComponents`** (sem nome por destinatário; o template não pode ter variável), descarta chave de filtro desconhecida (o filtro vira `{}` = todos os contatos com telefone), o lançamento não checa `campaign:send` (só dono do rascunho ou papel ADMIN/MANAGER) e não há pausar, cancelar, stats nem recipients. `motor/crm.py` ainda aponta `criar_campanha` e `lancar_campanha` para `/api/campaigns` (só sessão); a troca fica para quando o caminho for decidido.
- **Token e limite:** Bearer só em `https://integrations.bwipo.com`. O token não tem escopo: age como o usuário que o criou e herda o papel dele. 240 req/min por token e 240 por organização (janela deslizante de 60 s, balde da organização dividido entre todos os tokens). 429 traz `Retry-After` e corpo `{"error":"rate_limit","retryAfterSec":N}`.
- **(a) Fila:** com sessão, `?section=agora` devolve `agora.data = {asOf, awaitingReply, inService, longestWait{ms, overSla, slaMinutes}, agents{online,total}}`. `longestWait.ms` é em horário comercial por padrão. Não há contagem de "SLA estourado" (só o booleano da conversa mais antiga) nem filtro por departamento. `motor.crm.interpretar_fila` já lê esse formato.
- **(b) Negócios:** `GET /api/deals` aceita Bearer. Filtro por campo: `filters={"dealCustomFields":[{"name":"dia","operator":"eq","value":"Sim"}]}`; **falha aberto** (nome de campo inexistente ou JSON inválido devolve tudo). `updatedSince` **não enxerga** mudança de campo personalizado feita por `PUT /deals/{id}/custom-fields`. Paginação por offset, `perPage` até 1.000, sem desempate. `customFields` vem por id. Base de ~20 mil = 20 requisições; ~33 mil = 34.
- **(c) Resultado da campanha (só sessão):** `/stats` traz `totalRecipients, sentCount, deliveredCount, failedCount, readCount, repliedCount, pendingCount` e `failureReasons[{reason,count,code}]`. `/recipients` traz `status`, `errorMessage`, `sentAt/deliveredAt/readAt/repliedAt` por destinatário; o código da Meta vem dentro do texto (`… (code 131026)`) e há filtro `errorCode=131026`.
- **(d) Nome por destinatário:** sim. `templateComponents` aceita `{{contact.name | first}}`, resolvido por destinatário no envio. Campo com acento, espaço ou hífen no nome não casa e vai literal.
- **(e) Permissões:** `campaign:view`, `campaign:create`, `campaign:edit`, `campaign:send`, `campaign:cancel`. Não existe rota para um Bearer consultar as próprias permissões; o 403 traz `required`. Como as rotas `/api/campaigns/*` são só de sessão, não dá para testar com o token hoje; o construtor não checa essas permissões.
- **(f) Etiquetar:** `POST /api/contacts/{id}/tags` aceita Bearer, **uma etiqueta por chamada**, sem rota em lote. Lote de 1.200 = pelo menos 5 min a 240/min (6 min 40 s a 180/min), disputando o balde da organização. **Cada etiqueta nova dispara o gatilho `tag_added`** (automações e webhooks). A importação CSV com etiqueta não dispara, mas é só de sessão e por padrão sobrescreve nome, e-mail e telefone do contato.
- **Riscos que viraram trava no motor:** campanha com `filters` vazio ou com chave desconhecida **envia para todos os contatos com telefone**; `tagIds` casa também etiqueta em negócio do contato; pausar não é imediato (cerca de 5 s, perto de 100 mensagens a 20/s) e pausar durante a montagem do público trunca a campanha; `POST /api/campaign-builder/drafts/{id}/launch` aceita Bearer e lança sem checar `campaign:send` se a flag `campaign_builder_v2` estiver ligada (nesta versão o motor não chama essa rota).
- **Restrição do usuário (12/11): nada específico deste caso de uso entra no código do CRM.** Qualquer mudança lá tem de ser recurso genérico do produto, decidida por quem mantém o CRM. Nenhuma mudança no CRM foi feita nem está em andamento. Ficam dois caminhos, e a escolha é do usuário:
  - **(A) Sem tocar no código do CRM:** público por etiqueta de lote (`POST /api/contacts/{id}/tags`: pelo menos 5 min por 1.200 e dispara `tag_added`), criar e lançar pelo construtor (depende de `campaign_builder_v2` ligado na organização, que é configuração, não código), fila aproximada por `GET /api/conversations?counts=1`, respostas pelo webhook `message_received`. O que esse caminho não tem: pausar campanha em andamento (a pausa de emergência vira "não soltar o próximo lote", e a exposição máxima passa a ser um lote inteiro, o que pede lotes menores e `sendRate` baixo), falha por destinatário e erro 131026, taxa de falha do lote, nome do aluno no template.
  - **(B) Recursos genéricos na API do CRM:** token de API aceito, com a mesma checagem de permissão da sessão, nas rotas que hoje são só de sessão (fila do painel; pausar, retomar, cancelar, stats e recipients de campanha) e público de campanha por lista de contatos. Servem a qualquer integração, não só ao motor. Fora desta entrega.
- **Decisão do usuário (12/11, depois da F0):** o motor usa os recursos de API que já existem; o que faltar vira **rota nova na API pública do CRM**, sem afetar o frontend dos usuários. Na prática: arquivos de rota novos, que o front não chama, reaproveitando os serviços e as checagens de permissão que já existem; as rotas que o front usa hoje (`/api/campaigns/*`, `/api/painel/service`) não mudam. O que falta e vira rota nova: fila de atendimento agora, pausar / retomar / cancelar campanha, resultado da campanha (stats e destinatários com erro) e criação de campanha com `templateComponents`. Público por lista de contatos é o único item que encosta em código compartilhado (resolução do público no dispatch), de forma aditiva; até lá o público do lote é por etiqueta. Esse trabalho é um PR próprio no `backend_crm1`, fora deste PR.
- **Não feito na F0:** criação da campanha de teste em rascunho (pelo construtor seria possível se o recurso estiver ligado, mas é escrita: não foi feita nem foi pedida a confirmação) e a medição ao vivo de etiquetar 1.200 contatos (escreveria em contatos de alunos; o tempo acima vem do limite de requisições).
### 2026-11-16 — Intervalo aleatório e exportação na Conexão SIAA
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** configurar o intervalo aleatório do keepalive e exportar diagnóstico na página Conexão SIAA (contrato `CONTRATO-INTERVALO-DIAGNOSTICO.md` do eduit-insights; o backend é feito à parte).
- **Decisão:** o editor da agenda ganha "Intervalo" Fixo (como antes) ou Aleatório (mín./máx. em minutos, 1–30, mín ≤ máx). Os campos vêm com 5 e 8 só como proposta; o modo exibido é sempre o salvo e o polling nunca o troca. O PUT envia `intervalo_modo`/`intervalo_min_min`/`intervalo_max_min` (sem `intervalo_modo` o corpo é o antigo; no fixo o par só segue se válido, senão null), validado no painel (`_validar_agenda`) e no cliente; início/fim null com agenda desativada e o 409 seguem iguais. Cards mostram modo, configuração, intervalo sorteado e próxima execução agendada, com aviso de que a aleatoriedade só distribui as verificações no tempo (não evita detecção nem aumenta a duração da sessão). Lista branca ampliada (`worker`, `agenda`).
- **Exportação:** `GET /api/conexao-siaa/diagnostico?periodo=6h|24h|3d|7d` (admin; padrão 24h) calcula `desde/ate` em UTC, repassa a `/conexao/diagnostico` (timeout de leitura 30 s) e aplica lista branca estrita da estrutura do contrato: rótulos só `[a-z0-9_]`, datas ISO, texto livre só em `motivo_estado` (descarta o que parece token ou chave=valor), listas limitadas a 5000/500. Devolve download com `Content-Disposition: attachment` e `Cache-Control: no-store`; erros viram mensagem curta sem detalhe. O botão baixa via fetch (GET, sem escrita).
- **Testes:** `python -m unittest tests.test_conexao_siaa tests.test_conexao_siaa_renovacao tests.test_conexao_siaa_renovacao_js tests.test_conexao_siaa_intervalo` (inclui `tests/js/conexao_siaa_intervalo_harness.js`, Node, sem rede). Sem deploy; depende do backend com os campos novos e `/conexao/diagnostico`.

### 2026-11-16 — Renovação automática na página Conexão SIAA
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** controlar e acompanhar a renovação automática das sessões (contrato `CONTRATO-RENOVACAO-SIAA.md` do eduit-insights) na mesma página, só admin.
- **Decisão:** rotas de repasse no mesmo blueprint (`/api/conexao-siaa/renovacao/status|execucoes|config|suspensao|solicitar|liberar`), token só no servidor, lista branca estrita (campos de lista fixa só passam se forem rótulos `[a-z0-9_]`; qualquer outro valor vira null). Erros traduzidos sem detalhe; 409 repassa `versao`/`execucao_ativa`/`pausa_manual`. As rotas do executor (`/renovacao/executor/*`) não existem no painel. Card "Renovação automática" + histórico de execuções paginado, com o mesmo polling do histórico de eventos (recarrega a 1ª página em silêncio, preserva "Carregar mais").
- **Segurança de UX:** o polling (~30 s) só faz GET. "Renovar agora" exige confirmação (credenciais enviadas ao SIAA, sessões substituídas), gera um `pedido_id` por confirmação no cliente, fica desabilitado enquanto envia e enquanto houver execução ativa; após falha ambígua (timeout/502/504) reaproveita o mesmo `pedido_id` por até 2 min (a API é idempotente). "Liberar nova tentativa" só com episódio bloqueado. "Publicação confirmada" e "Sessão validada" são colunas distintas.
- **Suposição:** `liberar` usa `config.versao` como `versao` (o contrato não diz de qual objeto vem).
- **Testes:** `python -m unittest tests.test_conexao_siaa_renovacao tests.test_conexao_siaa_renovacao_js` (o segundo roda `tests/js/conexao_siaa_renovacao_harness.js` com Node, sem rede). Sem deploy; depende da session-api com as rotas `/renovacao/*`.

### 2026-11-16 — Conexão SIAA na pasta TI
- **Modelo usado:** Claude Sonnet 5.5.
- **Pedido:** mostrar no painel o estado real da sessão do SIAA (acadêmico e financeiro), editar a agenda do keepalive e acionar a pausa manual, sem abrir o EasyPanel.
- **Decisão:** página admin-only `conexao_siaa` (grupo TI, ícone `sync_alt`) e blueprint `routes/conexao_siaa.py`, que repassa à session-api (`/conexao/status|historico|agenda|pausa-manual`, contrato em `eduit-insights/docs/CONTRATO-CONEXAO-SIAA.md`) com `SIAA_SESSION_TOKEN` só no servidor. Resposta passa por lista branca de campos; erro da session-api vira mensagem curta, sem URL, token ou corpo cru; 409 de versão é repassado. Registrada em `ALL_PAGES`, `_NAV_ADMIN_ONLY`, `PAGES`/`PAGE_TITLES` e no grupo TI da Config.
- **Regra de exibição:** o estado vem só do campo `estado`; "serviço no ar" ou "cookie armazenado" nunca viram sessão válida. A página lê só o que o keepalive registrou (atualiza a cada ~30 s) e lista as chamadas que não obedecem à agenda (`fora_da_agenda`).
- **Não muda:** nenhuma rota existente; agenda nasce desativada, sem horários padrão. Teste: `python -m unittest tests.test_conexao_siaa`.

### 2026-11-11 — Matérias dos Alunos travado: pausa da session-api por cookie morto, mensagem agora diz o motivo
- **Modelo usado:** Claude Fable 5.1.
- **Sintoma:** Analisar funcionava, Iniciar processamento devolvia 503 "Consulta ao vivo adiada. Exibindo captura de data indisponivel." Cookie do Acadêmico carregado, nenhum job travado.
- **Causa:** `/availability` da session-api respondia `estado=pausa, motivo=http_403`: o Acadêmico tinha morrido (SIAA 302 → `access_denied.jsf`) e o keep-alive do `eduit-insights` tratava isso como pausa controlada global, não como sessão expirada. `mensagem_preservada` não mapeava esse motivo e caía no texto genérico. A correção de raiz está no `eduit-insights` (AGENTS de lá, 2026-11-11): 302+access_denied vira `expirada` por módulo, `/test` roda durante pausa por 403, e salvar cookie novo sonda na hora.
- **Aqui:** `siaa/availability.py` ganha mensagem para `pausa` + `http_403`/`inconclusivo` ("o SIAA recusou a sonda do cookie, atualize em Sessao SIAA"), `expirada` mostra o módulo, e o fallback inclui `estado/motivo`. `/api/materias-alunos/diag` passa a devolver o `/availability` cru para não precisar abrir log do EasyPanel.
- **Operação:** quando aparecer pausa por 403 ou expirada, colar cURL novo em Sessao SIAA e Salvar; com a session-api atualizada o botão Iniciar volta a funcionar na sequência. Com a session-api antiga, Salvar grava mas a pausa só sai na próxima sonda do backoff (até 45 min).

### 2026-11-10 — Lentidão: base do painel grava só o que mudou e o RGM do Kommo vem de uma cópia indexada
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** todo filtro, atualização e carregamento do painel demorava muito.
- **Causa 1:** o job `bwipo_painel_base` (10 min) apagava a tabela inteira, regravava tudo e chamava `clear_painel_response_cache()`, que zera o cache do Dashboard Bwipo e o da Minha Performance (20–45 s por recorte). A cada 10 min, quem abria qualquer recorte pagava a conta inteira, mesmo sem nada ter mudado.
- **Causa 2:** `vw_leads_rgm` abre o `custom_fields_json` de todos os leads do Kommo em cada consulta e só depois filtra pelo RGM. Nenhum índice ajuda. Ela roda na montagem da base, no dono da venda, no Repasse, na Minha Performance, no Supervisor e no Comercial antigo.
- **Agora (base):** `_rebuild_painel_base_locked` compara com a tabela e grava só as linhas novas ou alteradas (`ON CONFLICT DO UPDATE`) e apaga só as que saíram. O job chama com `invalidar="suave"`: sem mudança, os caches ficam como estão; com mudança, `_expirar_caches_painel()` vence as respostas sem apagar, e a próxima leitura devolve a anterior na hora e refaz em segundo plano. Upload, tombamento, depara e sync de agentes continuam "forte" (limpam os caches sempre). Uma montagem "forte" pedida enquanto outra roda fica pendente e roda em seguida; antes ela se perdia.
- **Agora (RGM do Kommo):** `services/leads_rgm.py` cria no `kommo_sync` a materialized view `mv_leads_rgm (lead_id, rgm)` com índice único em `lead_id` e índice em `rgm`. As 15 consultas passam o SQL por `leads_rgm.sql(...)`, que troca `vw_leads_rgm` por `mv_leads_rgm` quando a cópia está pronta; antes disso, voltam para a view.
- **Kommo desativado (mesmo dia, pedido do usuário):** o espelho `kommo_sync` não muda mais. Por padrão (`LEADS_RGM_REFRESH_MIN=0`) a cópia é criada uma vez e reaproveitada no boot, sem refresh periódico. Um job confere a cada 10 min se ela ainda existe e recria se sumir. Um sync manual do Kommo ainda refaz a cópia no fim. Com `LEADS_RGM_REFRESH_MIN > 0` volta o refresh periódico (`REFRESH ... CONCURRENTLY`, sem bloquear leitura), e a cópia vence após `LEADS_RGM_MAX_AGE_MIN` (180) sem refresh.
- **Jobs da API do Kommo desligados (mesmo dia):** `aceite_reconcile` (a cada 10 min) e `responsible_history_daily` (04:30) só falhariam com o Kommo desativado. Agora só são registrados com `KOMMO_API_JOBS=1`. Os botões manuais (sync do Kommo, mini-sync, Leads Parados, importar usuários) ficaram como estavam.
- **O Kommo continua sendo lido:** dono da venda (regra 3, responsável no Kommo, para quem não está tombado), Repasse e conversão até 30/09, e o NOVO do Bwipo herdando o responsável. Tudo isso lê o espelho `kommo_sync`, não a API. **Não apagar o banco `kommo_sync`.**
- **Não muda:** as regras de crédito, o dono da venda, o TTL de 5 min dos caches e a view `vw_leads_rgm` (continua existindo e é a fonte da cópia). Para mudar a view, siga o passo a passo no topo de `sql/vw_leads_rgm.sql` (DROP e CREATE da cópia na mesma transação).
- **A conferir no EasyPanel:** o Upload Comercial grava no Kommo, a menos que `UPLOAD_COMERCIAL_CRM=bwipo` esteja definido (`match_merge_lib.use_bwipo_crm`). Sem isso, com o Kommo desativado, ele deve falhar.
- **Ainda pendente (não feito aqui):** a montagem lê todos os uploads de matriculados desde 2018 (`all_snapshots=True`), sem retenção; `get_conn()` abre uma conexão nova a cada chamada (sem pool); os jobs rodam no mesmo processo das 4 threads do gunicorn.

### 2026-11-09 — Conversão do ranking Bwipo usa os leads do Kommo até 30/09/2026
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** filtrando o ciclo 2026/1, a coluna Conv. do ranking dava 0%. O denominador eram só os leads do Pipeline Principal do Bwipo, que começa em 15/09/2026.
- **Agora:** `_bwipo_leads_criados` soma os leads do Kommo (pipeline **Funil de vendas**) para os dias **até 30/09/2026** e os do Bwipo **de 01/10/2026 em diante**. É o mesmo corte do Repasse. Entre 15 e 30/09 os dois CRMs rodaram juntos, e o Bwipo tem 49.734 negócios importados em 22/09. Por isso esse trecho fica só no Kommo.
- **Consultor do lead do Kommo:** o primeiro dono que **não** é administrador do Kommo, segundo a `lead_responsible_history`. O lead entra sem dono (0) ou num administrador (Admin Sistema, Isabela, TI, Ana Paula), que distribuem. A Isabela repassou 98% dos leads que recebeu da fila, em mediana 15 min depois. Sem troca registrada, vale o responsável atual. Sem consultor nenhum, vai para o Admin Sistema. Consultor excluído é reatribuído (`_consultor_reassign_map`).
- **Tabela pronta:** `kommo_leads_dia (dia, kommo_user_id, n)` no dcz_sync, montada por `services/kommo_leads_dia.py`, 2 min após o boot e todo dia às 04:00 (cerca de 11 s). O request só soma linhas. Sem a tabela, a parte do Kommo fica zerada, como antes.
- **Trade-off conhecido:** o numerador continua com a regra do dono da venda (responsável **atual** no Kommo). Para os consultores ativos, a época e o atual dão quase o mesmo número. Quem teve leads redistribuídos (Bruno, Andreina, Sabrina no 2026/1) fica perto de 0%. O Admin Sistema fica alto (31,9%), porque recebe as vendas sem lead. A alternativa (responsável atual nos dois lados) foi descartada: dava Diogo 87%, Jessyca 33% e Admin com 40 mil leads.
- **Não muda:** o numerador, Aberto e Perdidos (carteira atual do Bwipo) e a conversão de períodos a partir de 01/10/2026.

### 2026-11-09 — Dashboard Bwipo: Ciclo e Turma voltam a preencher De/Até
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** escolher "1º Semestre 2026" no Ciclo não mudava as datas do filtro.
- **Causa:** `bwipo_comercial.js` lia `window._crgmCiclosData` e `window._crgmTurmasData`. No `comercial_rgm.js` elas são `let` de topo, que ficam no escopo global entre scripts mas não em `window`. A busca dava sempre vazio desde a criação da tela (`7137385`).
- **Agora:** `_bwcCiclos()` e `_bwcTurmas()` leem pelo nome. O ciclo preenche De/Até com as datas do cadastro (`ciclos_comercial`). A turma preenche De/Até e o nível.
- **Não muda:** ciclo e turma **não** vão como parâmetro para `/api/bwipo/painel` (nunca foram). O nome do cadastro (`26.1`, `Fevereiro`) não bate com `bwipo_painel_base.ciclo` (`2026/1`, do SIAA) nem com `turma` (lá é o nome do curso). A conta continua por data de matrícula.
- **Atenção:** o cadastro `26.1` vai de 01/01 a 30/06/2026, mas a 1ª matrícula do ciclo SIAA 2026/1 é de 18/11/2025 e as turmas do ciclo começam em 18/11/2025. Existem também `2026/2` (14/05–15/12) e `26.2` (13/05–16/08) duplicados. Ajustar as datas é decisão do usuário.
- **Ajuste feito (mesmo dia, pedido do usuário):** `ciclos_comercial` id 3 (`26.1`) passou a começar em **18/11/2025** (era 01/01/2026). O fim continua em 30/06/2026.
- **2026/2 duplicado (mesmo dia, pedido do usuário):** apagado o `26.2` (id 6, 13/05–16/08/2026, sem turma). Fica o `2026/2` (id 5, 14/05–15/12/2026, com as 10 turmas), agora com descrição "2º Semestre 2026", ano 2026 e semestre 2. Ao ser criado em 06/10, o `26.2` gravou `26.2` como ciclo vigente da Graduação em `ciclo_atual_comercial`. Esse campo é comparado com o ciclo do SIAA (`2026/2`) no recorte padrão e no prefixo dominante do `comercial_rgm.py`, e preenche o ciclo do formulário de matrícula. Voltou para `2026/2`.
- **Regra para ciclo novo:** quem marca "ativo" no "+ Novo ciclo" grava o **nome** do ciclo em `ciclo_atual_comercial`. Então o nome do ciclo vigente tem que estar no formato do SIAA (`2026/1`, `2027/1`), não `26.1`.

### 2026-10-30 — SIAA 403 "Sessão morta" era o WAF barrando User-Agent antigo
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** cURL recém-capturado do Acadêmico dava "Sessão morta (HTTP 403)" no Testar, e Matérias dos Alunos acusava sessão expirada.
- **Causa:** o mesmo cookie, deste PC, responde 200 com User-Agent Chrome/Edge 150 ou 156 e **403** com Chrome/Edge 147. A página de 403 é o "Opss, página não encontrada!" do WAF, com código de suporte. Cookie inválido com UA novo dá 302 para `access_denied.jsf?codigoErro=5`, não 403. Então o 403 é bloqueio de navegador antigo, não sessão morta.
- **Agora:** `siaa_http_client.py` e `materias_alunos_client.py` mandam UA e `sec-ch-ua` do Edge 156, iguais ao cURL do usuário.
- **Servidor de sessão (mesmo dia):** o `SIAA_SESSION_URL` (porta 5056) é o `session-api` do repo `eduit-ead/eduit-insights` (serviço `eduit_insights` no EasyPanel, deploy manual pelo Implantar). Lá o `src/siaa_http_client.py` também passou para Edge 156 (commit `ff3d62d`), e o `/session/<module>/test` voltou a responder `alive:true`. Por algumas horas o `POST /siaa-sessao/testar` testou direto no SIAA; voltou a chamar o `/test` da porta 5056, como antes.
- Se o WAF subir o corte de novo, trocar a versão aqui (`siaa_http_client.py`, `materias_alunos_client.py`) e no `eduit-insights`.

### 2026-10-26 — Sync Bwipo não remonta o depara dos leads com o Kommo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** a incremental parava em "Montando depara Kommo → Bwipo" (cerca de 51 mil casamentos). O Kommo não é mais o CRM do dia. Tirar esse passo da sync do botão, para ela ficar mais rápida.
- **Agora:** `_run_sync` não chama `_rebuild_depara`. Contatos, negócios, etapas, responsável e origem continuam vindo da API do Bwipo. O mapa dos consultores (`_rebuild_user_depara`) continua, porque meta e crédito usam o `kommo_user_id`.
- **Não muda:** a tabela `bwipo_kommo_depara` e a busca manual na tela de Sync. Elas ficam com o último resultado. Dono da venda e origem do negócio não liam essa tabela.

### 2026-10-19 — Matrícula no Bwipo que nunca entrou no SIAA conta como evasão
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** RGM 50574191 (Luciana, card #87480, matrícula 13/10) foi matriculada no polo errado ou se transferiu no mesmo dia. Nunca apareceu no relatório, então não entrava nem como venda nem como evasão.
- **Agora:** Ganho no Bwipo com RGM e data no recorte, e esse RGM nunca apareceu em nenhum relatório de matriculados, entra na evasão como TRANSFERIDO, no consultor da venda. Não soma matrícula. No período 01–18/10 são 6 RGMs; a Luciana (50574191 e o outro card 50574663) fica na evasão da Sabrina, que continua com 72 vendas.

### 2026-10-19 — Atualizar lead do Dashboard Bwipo grava no Bwipo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o painel "Atualizar lead" aberto no Dashboard Comercial Bwipo ainda buscava o lead no Kommo.
- **Agora:** o botão abre o painel do Bwipo. Número do card ou RGM de 8 dígitos chama `POST /api/bwipo/painel/mini-sync`, que lê o negócio na API e grava no espelho. Vários cards com o mesmo RGM pedem a escolha. Ganho com responsável que tem depara continua fixando a venda. ID de lead Kommo nesse botão não sincroniza mais.

### 2026-10-13 — Preços dos cursos no Bwipo: snapshot + PUT do produto
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** a planilha de update (CURSO, GRAU, CANAL, preço base, desconto, valor final) atualiza o produto no CRM comercial e guarda histórico para o painel comparar (mais barato, mais caro, menor preço em 6 meses).
- **Chave:** curso + grau, depois de eliminar a repetição por polo. Graduação EAD deste arquivo = 143 produtos. Digital → `EAD`, Semipresencial → `HYBRID`.
- **Cotas fixas:** `BALCÃO ESTRATÉGICO` gravada como **Balcão Estratégico**, e `APROVADOS` gravada como **Mar Aberto** (casa com a cota que já existe com esse nome). As duas sobem sempre. Outra bolsa entra pelo `+` de todos os cursos ou pelo `+` de um curso só. Canais de fora mantêm o desconto e recebem o preço base novo. Preço do produto = PREÇO SIAA. Desconto = percentual do 1º semestre.
- **Não mexe:** grade curricular, imagem, descrição, vínculo Meta. Produto que não existe é criado sem imagem e sem grade.
- **Dois uploads (14/10):** a página tem lugar para Graduação e Pós. O que funciona (CRM, sites, histórico, cotas) é só Graduação. A Pós aceita o arquivo na tela e não envia: a leitura espera uma amostra do arquivo de preço.
- **API:** `GET/PUT/POST https://integrations.bwipo.com/api/products` com `BWIPO_COMERCIAL_API_TOKEN`. Página `precos_bwipo`.
- **Sites (14/10, seletor em 15/10, Mar Aberto em 15/10):** um seletor escolhe Site Cruzeiro, Eduit-ead ou Eduit New, e **Atualizar este site** manda o `VALOR COM DESCONTO` do canal Aprovados (Mar Aberto) só para o escolhido. Troca o seletor e atualiza o próximo. O log lista curso a curso o CRM e o site que rodou. Não grava snapshot junto com o site.
- **IA no Postgres (14/10, botão em 15/10, salesbot e Mar Aberto em 15/10):** `documents_precos` e `documents_corporativa` também existem no `dcz_sync` (`id`, `content`, `metadata`, `updated_at`). A primeira leitura copia o catálogo do Supabase. **Atualizar a IA** na página de preços manda o `VALOR COM DESCONTO` do canal Aprovados (Mar Aberto) da planilha de Graduação: casa o curso que já existe e troca o preço no Postgres e no Supabase. O log lista cada troca. O fluxo n8n do agente (`robocsv`) lê `cursos_salesbot` (`curso_sinonimo`, `Curso`, `Preço eduit 1` e as colunas de tipo/grau/semestre). Essa tabela foi copiada para o `dcz_sync` (225 linhas, chave `curso_sinonimo`) e o mesmo botão atualiza `Preço eduit 1` nos dois bancos. A busca por nome (`cursos_salesbot_nome`, embedding 1536) continua no Supabase: este Postgres não tem a extensão `vector`. Pós da IA espera a amostra do arquivo.

### 2026-10-08 — Subir Blog: editor cola limpo, H1/H2, desfazer, fonte, rascunho e capa opcional
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o time de conteúdo não conseguia tirar a formatação do Ctrl+V (link visual que não abre), não tinha H1/H2, a barra sumia no scroll, post novo vinha com linhas vazias, publicar exigia capa, Ctrl+Z não valia nos tópicos, faltavam fonte, rascunho, Ctrl+K e o atalho no tooltip.
- **Colar:** o editor descarta estilo de Word/Docs. Mantém negrito, itálico, sublinhado, H1–H3, listas, citação e link com `http`, `https` ou `mailto`. Link sem endereço, ou redirect do Google, deixa de parecer link. Tamanho de fonte feito na própria barra (`data-sb-size`) sobrevive ao colar.
- **Barra:** gruda no topo enquanto o campo de conteúdo está na tela. Tooltips trazem o atalho (Ctrl+B, Ctrl+K, Ctrl+Alt+1, Ctrl+Alt+2, Ctrl+Shift+8, Ctrl+Shift+7, Ctrl+[, Ctrl+], Ctrl+Z, Ctrl+Y).
- **Desfazer:** pilha própria, porque tópico e citação mexem no HTML na mão e o Ctrl+Z do navegador não via essa edição. Vale o botão e o Ctrl+Z / Ctrl+Y dentro do texto, inclusive no tópico.
- **Linhas vazias:** sequência de parágrafos vazios vira uma quebra, na hora de colar, ao abrir o post e ao salvar (também no servidor).
- **Capa:** publicar e agendar aceitam post sem imagem (`""`). Se a URL vier preenchida, a validação https continua. A capa entra depois, editando o post.
- **Rascunho:** fica no `localStorage` deste navegador (autosave e o botão Salvar rascunho). Não é tabela nova. Publicar ou agendar apaga o autosave e o rascunho que estava aberto.
- **Não muda:** permissão `subir_blog`; admin e `mikami@eduit.com.br` entram sem o checkbox.

### 2026-10-06 — Repasse: Kommo até 30/09, owner_id do Bwipo de 01/10 em diante
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** venda anterior a 01/10/2026 continua no responsável do Kommo. Daqui em diante o valor do repasse vai para o `owner_id` do negócio no CRM novo. Sem cruzar os dois CRMs na mesma venda.
- **Corte:** `data_matricula` na `bwipo_painel_base`. Antes de 01/10/2026, ou RGM que não está nessa tabela, o dono é o responsável do lead no Kommo (id mais alto, como já era). De 01/10/2026 em diante o dono é o `owner_id` do negócio no Pipeline Principal (`bwipo_deals`). Sem `owner_id`, a venda nova não cai no Kommo.
- **Card:** venda antiga agrupa pelo `kommo_user_id`. Venda nova agrupa pelo `owner_id`, com o nome do dono no Bwipo. O depara só serve para o consultor logado enxergar o card novo que é dele.
- **Planilha e CSV do admin:** só `comercial_recebimentos` (as 22.921). `comercial_pagamentos` é a cópia de 20/03 já contida nessa base; juntar as duas gerava as 37 mil.
- **Não muda:** taxa (padrão 20%), card do consultor ainda lê `comercial_pagamentos` + `comercial_recebimentos`, filtro de mensalidade, ciclo e turma.

### 2026-10-06 — Migração comercial Kommo → Bwipo: estado vigente
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** fechar o que já passou para o Bwipo e o que continua no Kommo, para a próxima sessão não refazer a troca.
- **Acessos (só o nome da variável; valor fica no `.env` e no EasyPanel):** painel `https://banco-dcz-crm-sync.6tqx2r.easypanel.host/` (deploy pelo push na `master`). Banco `dcz_sync` = `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASS`. Espelho Kommo = banco `kommo_sync`, mesmo host, `KOMMO_PG_*` (se vazio, usa `DB_*`). API Kommo `https://admamoeduitcombr.kommo.com` = `KOMMO_TOKEN`. CRM comercial Bwipo: site `https://comercialcruzeiro.bwipo.com`, API `https://integrations.bwipo.com`, token `BWIPO_COMERCIAL_API_TOKEN` (org Comercial Cruzeiro). CRM acadêmico (`cruzeiro-ead.bwipo.com` / `crm.eduit.com.br`, `EDUIT_CRM_TOKEN`) não entra neste funil. Matriculados do Disparador = banco `disparos` (`DISPAROS_DB_NAME`). Disparador WhatsApp = `WHATSAPP_TOOL_BASE_URL` e `WHATSAPP_TOOL_API_KEY`. `GET /api/users` do Bwipo responde 401; o dono vem do card.
- **Já no Bwipo** (detalhe nas entradas de 18/09 a 05/10): menu só o Dashboard Comercial Bwipo; venda = matrícula SIAA (sumido vira transferido); dono = manual > Bwipo se tombado e a matrícula é da data dele em diante > Kommo > Bwipo > Admin Sistema (`8261837`). Tombado: só o Hugo, desde 29/09. Diego sem id no Bwipo fica sem responsável. Leitura em `bwipo_painel_base`, resposta 5 min. Conversão = matrícula do período / leads criados no Pipeline Principal no período. Cards de 6 meses e 1 ano = a mesma janela, deslocada. **No topo da página ficou só o YTD.** Funil da home e aceite da Minha Performance = Pipeline Principal. Matrículas da Minha Performance = as do painel. Nome do aluno = Nome Completo; ciclo = ciclo vigente. Conflito = 2+ negócios Bwipo no Pipeline Principal, mesmo RGM, data dentro do filtro (Kommo fora). **Lista do consultor no formato antigo, com busca de RGM. Solicitações de ajuste continuam no canto, com o número de pendentes.** Lead novo herda o responsável do lead dessa pessoa no Kommo; sem esse lead, Admin Sistema.
- **Não mudou:** Sync do Kommo (histórico e espelho). Repasse. Regra de quem leva a venda, meta, funil de etapas e ticket. CRM acadêmico, Disparador e Match & Merge ficaram fora desta troca. A página e as APIs do painel antigo continuam no código.

### 2026-10-05 — Subir Blog entra na lista de permissões da Config
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** em Config, a tela `#subir_blog` não aparecia nas permissões, então não dava para liberar a visualização de um usuário cadastrado.
- **Lista:** checkbox **Subir Blog** no grupo Ferramentas (novo usuário e editar usuário). A permissão `subir_blog` já existia em `ALL_PAGES`; o modal escondia o slug.
- **Acesso:** admin e o login extra (`mikami@eduit.com.br`) continuam entrando sem o checkbox. Os demais entram quando a permissão está marcada — menu, hash e a API do blog.
- **Não muda:** presets de categoria; o restante das telas.

### 2026-10-05 — Vendas em conflito: só o Bwipo, 2 negócios com o mesmo RGM
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o card cruzava consultor em Ganho entre Kommo e Bwipo e ficava em 0. O Kommo não entra mais.
- **Regra:** conflito = 2 ou mais negócios do Pipeline Principal no Bwipo com o mesmo RGM e data de matrícula dentro do De/Até. Negócio de outra data não entra na lista. Fixar a venda continua na mesma decisão manual.
- **Não muda:** Consultar RGM ainda mostra Kommo e Bwipo. Duplicatas segue a mesma conta de negócios repetidos.

### 2026-10-05 — Dashboard Comercial Bwipo: tabela pronta + cache de 5 min
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** a abertura do painel fazia a varredura de todos os relatórios SIAA na hora (~18s) mais o dono (~4s). Fazer o cache da resposta e uma tabela pronta.
- **Tabela** `bwipo_painel_base`: uma linha por RGM, com situação (sumido vira TRANSFERIDO), data, polo, nível, ciclo, turma e dono da regra `_atribuir_rgms`. A página filtra essa tabela. O prefixo dominante do ciclo fica em `bwipo_painel_meta`, gravado na mesma montagem. A conta continua em todos os snapshots, não no arquivo mais recente.
- **Quando remonta:** upload de matriculados, tombamento, depara de consultor, sync de agentes, e um job a cada 10 min. Fixar ou desfazer uma venda atualiza só aquele RGM. Meta e "contar venda" só limpam o cache, porque entram na leitura.
- **Cache:** a resposta de `GET /api/bwipo/painel` vale 5 min. Pedido repetido devolve a anterior e refaz em segundo plano. Minha Performance lê a mesma tabela.
- **Não muda:** a regra do dono, a meta, o funil e o ticket. A primeira montagem depois do deploy ainda leva o tempo da varredura; o job dispara 30s após o boot.
- **Conversão do ranking:** matrículas do período / leads do Pipeline Principal criados no mesmo período (dia em BRT). A conta matrícula / (matrícula + evasão) deixava quase todo mundo em 100%.
- **Cards vs 6 meses e vs 1 ano:** o mesmo intervalo de datas, deslocado. O número é a matrícula bruta daquele passado; o percentual compara com o período da tela. Servem de norte da meta. A tabela do painel guarda o histórico dos relatórios (não só o ciclo atual). Período que não está em nenhum relatório cai em `comercial_rgm`. Não são a carteira aberta/perdida do funil.

### 2026-10-05 — Menu: só o Dashboard Comercial Bwipo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** ocultar o Dashboard Comercial antigo e deixar só o Bwipo.
- **Menu:** o link `comercial_rgm` saiu da sidebar. Quem abre `#comercial_rgm` cai em `bwipo_comercial`.
- **Não muda:** a página e as APIs do painel antigo continuam no código (Minha Performance e o Bwipo ainda leem essas funções). A permissão `comercial_rgm` continua existindo.

### 2026-10-05 — Formulário de matrícula: Nome Completo e ciclo do painel
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o nome do aluno no sync Bwipo tem que vir do campo Nome Completo, e o ciclo preenche sozinho com o ciclo vigente do painel.
- **Nome:** `nome_completo` do painel do negócio (`dealPanelFields`). Título `Lead +telefone` não entra no campo.
- **Ciclo:** `ciclo_atual_comercial` do nível (Graduação / Pós-Graduação). Hoje os dois estão em `2026/2`. O consultor ainda pode editar antes de salvar.
- **Não muda:** o crédito da venda; o ciclo do aluno no SIAA.

### 2026-10-03 — Aceite preso sai no Processar do Novo CRM
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** Aceite só fica com quem fechou hoje. Matrícula de outro dia não pode continuar parada; cancelado/trancado/transferido vai para Perdido.
- **Causa:** o Novo CRM só gera MATRICULADO com `data_matricula >= data_corte`. Quem ficou em Aceite no dia 30/09 não entrou no Processar de 02/10 (corte 01/10).
- **Decisão:** depois do D-1, um passe só nos negócios que **ainda estão em Aceite**. Janela de 14 dias, mesmos polos e tipos do D-1. Matrícula ativa anterior a hoje → MATRICULADO (Ganho). Só Cancelado/Trancado/Transferido, sem matrícula ativa → MOVER_PERDIDO. Quem o SIAA marca como matrícula de hoje, ou quem não casa, permanece em Aceite. A janela de 7 dias do Kommo não volta.
- **Não muda:** Kommo; D-1 do card Matriculados; órfão 60d desligado no Novo CRM.

### 2026-10-02 — Perdido não come matrícula ativa no mesmo CPF
- **Modelo usado:** Cursor Grok 4.7.
- **Caso:** Manoela dos Santos Silva (`48505313852`) matriculou em 01/10 (RGM `50506846`) e o Aceite foi para MOVER_PERDIDO. O CPF tinha outra linha Cancelado (Psicologia Hospitalar, 31/08).
- **Causa:** `cpfs_cancelado_transferido` marcava o CPF inteiro se qualquer linha de `mm_cruzado` fosse Cancelado/Transferido. A matrícula ativa de hoje não impedia o Perdido.
- **Decisão:** o CPF só entra nessa lista se **não** houver nenhuma linha `Matriculado` em `mm_matriculados`. Quem tem matrícula ativa segue para MATRICULADO (negócio existe) ou NOVO em Ganho (não existe). Se o D-1 gerar MATRICULADO no mesmo lead, o MOVER_PERDIDO daquele lead sai.
- **Não muda:** Perdido de duplicata quando já existe Ganho com o mesmo RGM; quem está só Cancelado/Transferido, sem matrícula ativa, continua indo para Perdido.

### 2026-10-02 — Minha Performance: meta diária e aceites no Bwipo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** ranking, calendário, sequência e meta diária passam a olhar o Aceite no Bwipo, da própria pessoa.
- **Regra:** `_bwipo_aceites` lê `bwipo_deals` na etapa Aceite do Pipeline Principal. O dono entra pelo depara `bwipo_kommo_user_depara`. A fila é o estoque atual. O dia do calendário e da meta é a data de atualização do negócio (BRT). Matrícula do período continua a do painel Bwipo; a meta do dia soma matrícula + esses aceites.
- **Não muda:** faixas de PIX (se o dia não tem faixa, a tela segue "sem meta"); Repasse.
- **Crédito guardado no processo (02/10):** `_bwipo_periodo_credito` leva 24–43s (SIAA oficial + `_atribuir_rgms`). Antes, cada abertura da tela refazia isso em vários pedidos e as 4 threads do gunicorn travavam. Agora: 1 conta por período por vez, resultado vale 5 min; vencido, devolve o anterior e refaz em background. Job `mp_bwipo_periodo_warm` (4 min) refaz o recorte sem data e os períodos abertos nos últimos 30 min.

### 2026-10-02 — Funil da home lê o Bwipo ao vivo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o Funil de Vendas do Dashboard deixa o token do Kommo e mostra o estoque do CRM comercial Bwipo.
- **Leitura:** `dashboard_funnel_live` conta o Pipeline Principal com `GET /api/deals?stageId=`. A fila segue o Kanban: Sem Resposta, Em Atendimento, Aguardando Resposta, Aguardando Inscrição, Inscrição, Processo Seletivo, Em Processo, Aprovado/Reprovado, Boleto Enviado, Pagamento Confirmado, Aceite. Ganho e Perdido ficam fora do total de ativos. Sem Resposta não é a coluna Perdidos.
- **Novos hoje:** negócios criados no dia, filtrando `createdAt` nas páginas de `updatedSince` (a API ignora `createdSince`). **Ganho ontem:** `status=WON` com `closedAt` no dia. **Leads ontem:** espelho `bwipo_deals`, porque a listagem não filtra data de criação e o dia anterior passa de 10 mil atualizações.
- **Cache:** `_FUNNEL_API_VERSION` 6→8. Se a API falhar, o funil cai no espelho Bwipo. O job de aquecimento não pega mais o lock do Kommo.
- **Pedido HTTP não varre o SIAA.** Ganho de ontem zerado no espelho fica 0. A home não chama `/api/comercial-rgm/data/kpis` para completar esse card: essa varredura segurava as 4 threads do gunicorn (timeout 600s) e o login parava de responder.
- **Não muda:** o arquivo de matriculados no rodapé do Dashboard; Sync Kommo; aceite da Minha Performance.

### 2026-10-02 — Minha Performance conta as mesmas vendas do Dashboard Comercial Bwipo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** a lista e a contagem da Minha Performance passam a ser as vendas do painel Bwipo, como antes eram as do painel Kommo.
- **Crédito:** `_bwipo_periodo_credito` em `routes/minha_performance.py` usa o SIAA oficial (`_crgm_periodo_data_oficial`, sumido vira TRANSFERIDO) e o dono de `_atribuir_rgms` (manual > Bwipo se o consultor está tombado e a matrícula é da data dele em diante > Kommo > Bwipo > Admin Sistema). Entra na meta quem está em curso e passa no padrão de RGM, igual ao ranking do painel.
- **Medido 01/10:** 55 em curso no SIAA; 4 com a Gabriela no Bwipo e 0 no Kommo. A regra do painel já entrega essas 4 para ela.
- **Não muda:** fila de aceite da Minha Performance continua a etapa Aceite do Kommo; Repasse não entrou nesta troca. Se a leitura do painel falhar, a lista cai no responsável do Kommo.

### 2026-10-01 — Novo CRM: NOVO herda o responsável do lead no Kommo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** lead criado no Bwipo pelo Upload Comercial não pode cair todo em Admin Sistema. O responsável tem que ser o mesmo do lead dessa pessoa no Kommo (ex.: Sabrina).
- **Decisão:** no `NOVO` de `executar_acoes_bwipo`, o `ownerId` vem do `responsible_user_id` do funil Kommo (CPF, pipeline 5481944, lead ativo antes de 142/143). O nome casa com o usuário do Bwipo lido nos negócios recentes (`GET /api/users` continua 401). Sem lead no Kommo ou sem nome único no Bwipo, permanece Admin Sistema. Kommo em si não muda (NOVO lá segue `KOMMO_NOVO_RESPONSIBLE_UID`).
- **Log:** a execução no Novo CRM grava na tela só a linha final (OK/SKIP/ERRO), como o Kommo. A linha "…" de início saiu.
- **Não muda:** Origem=SIAA só no NOVO; etapa do NOVO (PS / Aprovado / Ganho).

### 2026-09-30 — Novo CRM: MATRICULADO D-1 sem janela de 7 dias
- **Modelo usado:** Cursor Grok 4.6.
- **Pedido:** Processar no Novo CRM (Bwipo) com as mesmas regras do Kommo, inclusive D-1, mas **só daqui pra frente** — não listar 300+ Matriculados (backlog de Aceite dos últimos 7 dias).
- **Causa:** o bloco MATRICULADO em `gerar_acoes` varria `data_matricula >= data_corte - 7 days`. No Kommo isso não infla o card (a maioria já está em 142). No Bwipo os mesmos RGMs ainda estão em Aceite → o Processar vira catch-up da semana.
- **Decisão:** `use_bwipo_crm()` usa `data_matricula >= data_corte` (D-1; segunda = D-2 sábado). Kommo **não muda** (continua 7 dias). Órfão 60d e Opção A já estavam desligados no Novo CRM.
- **Não muda:** tipo/polo do D-1; DATA_CORTE_NOVO_OVERRIDE só no Kommo; Executar/replay.

### 2026-09-29 — Fila de chamados: fases do Kanban
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** renomear as fases do Kanban e incluir Novo Ticket, A Fazer e Pausado.
- **Fases:** Novo Ticket → A Fazer → Em Produção → Pausado → Concluído. Abertura grava **Novo Ticket**. **Abertos** = as quatro que não são Concluído.
- **Migração no boot:** `Pendente` → `Novo Ticket`, `Em andamento` → `Em Produção`. O histórico em `ti_chamado_evento` fica com o nome da época.
- **Não muda:** arraste continua no mesmo PATCH de status; Lista, filtros e Meus chamados usam os mesmos nomes.

### 2026-09-25 — Ranking do Dashboard Comercial conta só EM CURSO
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** o ranking (MATR. PER.) não pode incluir evasão. Só quem está em curso no último relatório.
- **O que saiu:** o bloco de recuperação em `_build_agent_ranking_completa_vw` (`routes/comercial_rgm.py`) que recolocava RGM cancelado no arquivo atual quando ele tinha estado EM CURSO em algum upload desde o dia 01 do mês. No recorte 14–30/09 isso somava 24 matrículas (Rahi 125→123, Tamires 106→104, Gabriela 105→102, e 1–3 nos demais). Esses 24 estão CANCELADO no último SIAA e seguem na evasão.
- **Cache:** `_CRGM_DATA_CACHE_VER` 7→8.
- **Não muda:** card de evasão; Minha Performance e Repasse; painel Bwipo (já contava só em curso).

### 2026-09-18 — Sync comercial Bwipo (org Comercial Cruzeiro) + depara Kommo
- **Modelo usado:** Cursor Grok 4.6.
- **Pedido:** sair do Kommo para o Bwipo; começar pelo Sync (espelho para o Dashboard Comercial / Minha Performance) pegando os mesmos campos de hoje (ID, nome, RGM, data de matrícula, etc.) e um depara Kommo→Bwipo para histórico. Leads antigos ainda não foram migrados — o CRM comercial está sendo montado.
- **Conta certa:** org **Comercial Cruzeiro** em `https://comercialcruzeiro.bwipo.com`, API `https://integrations.bwipo.com`. Token `BWIPO_COMERCIAL_API_TOKEN`. **Não** usar o token/host do CRM acadêmico (`cruzeiro-ead.bwipo.com` / Disparador / `EDUIT_CRM_*`).
- **Pipeline Principal** (espelho do funil Kommo): Lead de Entrada → … → Aceite → Ganho (`isWon`) / Perdido (`isLost`). Pipeline **Ativações** não entra no crédito comercial.
- **Espelho no `dcz_sync`:** `bwipo_pipelines`, `bwipo_stages`, `bwipo_users`, `bwipo_contacts`, `bwipo_deals`, `bwipo_sync_metadata`, `bwipo_kommo_depara`, view `vw_bwipo_deals_rgm`. Kommo (`kommo_sync` + tela Sync Comercial) **fica ligado**.
- **Campos achatados** a partir de `dealPanelFields` (slugs da org: `rgm`, `cpf`, `data_de_matricula`, `curso_de_inscricao`, `polo`, `situacao`, `e_mail`…). Sync grava o que tiver valor. Lead de teste Rapha (#4997) confirmou o painel; valores custom ainda vinham vazios — owner/etapa já vêm no deal.
- **Depara leads:** RGM > CPF > telefone > e-mail contra `kommo_sync`; manual não é sobrescrito. **Depara consultor:** `bwipo_kommo_user_depara` por e-mail (Claudia `cmu3129do0005uap8fm9vpjoj` ↔ Kommo `8240438` via `claudia.beatriz@cruzeiroead.com.br`).
- **Permissão:** página `bwipo_sync`; boot copia grant de quem já tem `kommo_sync`.
- **Sync:** Incremental e Full **só no botão**. Incremental usa `updatedSince` na API de deals (folga 5 min, teto `BWIPO_DELTA_LOOKBACK_DAYS=7`); contatos do delta vêm do embed do deal (`/api/contacts?updatedSince` não filtra). Full continua paginando tudo e tombstonando o que sumiu. Sem cron de sync. **Responsável dos leads novos** (23/09): job `bwipo_owner_recente` a cada 5 min pega negócios do Pipeline Principal criados na última 1h30 ainda sem `ownerId` e grava o id Bwipo do mesmo consultor do contato no Kommo (`services/bwipo_owner.py`, mapa dos 16 usuários). Não cria o lead — a entrada continua na integração de fora. Consultor sem id na tabela (ex.: Diego) fica sem responsável.
- **Não muda nesta leva (confirmado 2026-09-21, de novo 2026-09-22):** crédito (Dashboard Comercial / Minha Performance) **fica no Kommo** até a migração da semana de 28/09. Não ligar o ranking no Ganho do Bwipo antes disso. O desenho da leitura, fechado em 23/09, está na entrada abaixo. Match/Merge outra pessoa, não mexer. Dist. Comercial só depois do sync/espelho/depara estarem redondos. Commit desta leva é **aditivo** (página + tabelas `bwipo_*`); Sync Comercial Kommo, ranking e Match **não são trocados**.

### 2026-09-23 — Painel: histórico no banco, migrados com depara, atualização pelo Bwipo
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** subiu ~60 mil leads do funil comercial para o Bwipo. Não vamos espelhar a base inteira do Kommo (~500 mil). O histórico que o painel já tem fica no banco (`kommo_sync`). Quem migrou entra no depara. O painel segue com esse histórico e passa a atualizar pelo Bwipo.
- **Leitura:** histórico = banco local. Lead migrado = linha em `bwipo_kommo_depara` (RGM > CPF > telefone > e-mail; manual não é sobrescrito). Atualização de etapa, responsável e ganho desses casados vem do Bwipo. Quem não migrou permanece só no histórico, sem negócio novo no Bwipo.
- **Estado medido em 23/09:** depara **1.690**; espelho `bwipo_deals` **7.161**. Os ~60 mil importados ainda não estão no espelho, então o depara deles só fecha depois de um sync do Bwipo para o banco. Não é outro import para o CRM.
- **Não fazer:** subir Backup, Licenciado ou o restante dos perdidos antigos para o Pipeline Principal.

### 2026-09-24 — Página Dashboard Comercial Bwipo (painel de vendas, só observação)
- **Modelo usado:** Cursor Grok 4.7.
- **Pedido:** página para observar o CRM, no visual do Dashboard Comercial do Kommo. Sem funil/sync/depara na tela — o que aparece é venda por pessoa.
- **Página** `bwipo_comercial`, grupo Comercial, para quem já tem Dashboard Comercial ou Sync Bwipo. **Não** alimenta ranking, Minha Performance nem Repasse. O crédito continua no Kommo até a semana de 28/09.
- **Número do hero = o mesmo recorte do Dashboard Comercial** (`_crgm_periodo_data_oficial` + fora do padrão de prefixo). 14–30/09: **847** matrículas, **791** em curso, **49** evasão, **7** fora do padrão. Não é a contagem de cards em Ganho no Bwipo (essa dava 536 e deixava gente de fora).
- **Consultor:** dono do negócio no espelho Bwipo, casado pelo RGM. Sem dono no card, ou RGM sem negócio no Bwipo, a venda conta em **Admin Sistema** — a mesma regra do painel quando não há responsável. Enquanto o espelho estiver sem os PUTs de responsável, o ranking inteiro cai em Admin Sistema; o sync incremental separa quem já tem dono.
- **Filtro De/Até** é a data de matrícula do relatório SIAA (o mesmo De/Até do Comercial), não o `created_at` do import.
- **Funções de leitura alinhadas ao Comercial (25/09):** ranking com meta da campanha (depara do consultor), clique no agente lista as matrículas, clique no dia filtra o ranking, evasão e fora do padrão abrem a lista, consultar RGM, ticket = média do valor do negócio × 30%. Em aberto e perdidos são a carteira atual do Pipeline Principal, não o recorte da data. Interação de WhatsApp, horas e inscritos do Match continuam só no painel Kommo — o Bwipo não tem essa fonte. Crédito (Minha Performance, Repasse, conflito, sync Kommo) não muda.

### 2026-09-25 — Dashboard Comercial Bwipo vira o novo Dashboard Comercial; herda o histórico do Kommo por consultor
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** a página `bwipo_comercial` substitui o Dashboard Comercial do Kommo, que será excluído. O histórico que não foi migrado continua valendo e continua com o consultor (vendas do Hugo no Kommo seguem do Hugo). Todas as funções do painel antigo (mini-sync, contar venda, conflito etc.) precisam existir no novo.
- **Identidade do consultor = `kommo_user_id`** (já usado em login, metas, campanha, PIX, conflito). Bwipo → Kommo por `bwipo_kommo_user_depara`. Dono do Bwipo sem depara aparece pelo nome do Bwipo.
- **Tombamento é por consultor, não por data.** Tabela `bwipo_consultor_tombamento (kommo_user_id, desde)`. Primeiro só o Hugo (`12158628`) em 29/09, como teste; os demais entram se der certo. **Não usar 28/09 como data de corte.**
- **Dono da venda (`_atribuir_rgms` em `routes/bwipo_sync.py`):** manual (`comercial_rgm_conflito_resolucao`: conflito, ajuste aprovado, mini-sync) > dono no Bwipo se o consultor está tombado e a matrícula é ≥ data dele > responsável no Kommo (mesma regra do painel antigo, 142 primeiro) > dono no Bwipo > Admin Sistema. Consultor excluído é reatribuído e oculto sai do ranking (`comercial_consultor_ajuste`). Substitui a regra de 24/09 "sem dono no Bwipo → Admin Sistema".
- **Medido 14–30/09:** Admin Sistema 286 → 48; 892 vendas pelo Kommo, 29 manuais, 1 pelo Bwipo, 12 sem dono. Por consultor bate com o ranking antigo com 1–3 a menos (o antigo ainda recupera RGM que sumiu do último relatório).
- **Depara de leads:** `_rebuild_depara` não segura mais a conexão do `dcz_sync` em transação durante as consultas ao Kommo (era o que derrubava a conexão); grava tudo em lote no final. Rodado em 25/09: 49.342 leads Kommo ↔ 44.448 negócios Bwipo.
- **Etapa 2 (feita 25/09), mesmas tabelas do painel antigo — decisão numa tela vale na outra:**
  - **Vendas em Conflito** (`POST /api/bwipo/painel/conflitos`, body com os RGMs do recorte): conflito = mais de um consultor **em Ganho** entre leads Kommo e negócios Bwipo; Admin Sistema não disputa. 14–30/09: 25 conflitos, 9 sem decisão. Fixar/desfazer em `/api/bwipo/painel/conflitos/resolver` grava em `comercial_rgm_conflito_resolucao` (`resolved_by='conflito_bwipo'`).
  - **Mini-sync** (`POST /api/bwipo/painel/mini-sync`): `{lead_id}` delega ao mini-sync Kommo existente; `{deal_id|number}` atualiza o negócio no espelho e, se estiver em Ganho com RGM e dono com depara, fixa a venda (`mini_sync_bwipo`). Responsável sem depara não fixa.
  - **Contar venda** (admin, `/api/bwipo/painel/contar-venda`) → `comercial_rgm_outlier_contagem`.
  - **Consultar RGM** (`GET /api/bwipo/painel/rgm`) mostra dono, regra usada, decisão manual e todos os leads/negócios com o RGM, com botões de fixar e mini-sync.
  - Cuidado: o card de teste Rapha #4997 está em Ganho com RGM 47277581; mini-sync nele fixa venda (fixação de teste já removida).
- **Etapa 3 (feita 25/09):** barra no topo da página.
  - **Reaproveitado** (só depende do `kommo_user_id`): renomear/ocultar/excluir (`/api/comercial-rgm/consultores`), metas avulsas (`/api/comercial-rgm/metas`), sync de usuários Kommo.
  - **Editar consultores** (`GET /api/bwipo/painel/consultores`, admin): cada consultor Kommo com o usuário Bwipo ligado, data "No Bwipo desde" (`POST /api/bwipo/painel/tombamento`) e ligação manual Bwipo→Kommo (`POST /api/bwipo/painel/user-depara`, `match_type='manual'`, não é sobrescrita pelo sync). Em 25/09 só Caio Vinicius (1 negócio) sem depara.
  - **Sync agentes** (`POST /api/bwipo/painel/sync-agentes`, admin): usuários Kommo + depara de consultores.
  - **Duplicatas** (`POST /api/bwipo/painel/duplicatas`): RGM do recorte com mais de um negócio ativo no Bwipo. 14–30/09: 307 — o import trouxe a mesma pessoa em vários cards, muitos em Ganho.
  - **Sem data** (`POST /api/bwipo/painel/sem-data`): negócio sem data de matrícula (0 em 25/09) e matrícula SIAA sem negócio no Bwipo (209).
  - **Detalhe do agente:** CSV das matrículas + carteira no Bwipo por etapa (`GET /api/bwipo/painel/agente-carteira`).
  - **Metas:** mostra campanha ativa, meta aplicada no ranking e metas avulsas (editar/excluir/adicionar). Campanha continua sendo editada em Premiação.
  - **Diagnóstico** (`GET /api/bwipo/painel/diagnostico`): espelho, depara por tipo, donos sem depara, decisões manuais, últimos syncs e de onde veio o dono das vendas do recorte.
- **Ordem combinada:** 1) dono da venda e ranking (feito); 2) conflito, mini-sync e contar venda (feito); 3) o resto (feito) (duplicatas, sem data, editar consultores, metas, sync agentes, diagnóstico). Ciclos/turmas/upload/congelar continuam onde estão (são do SIAA).
- **Até o tombamento de cada um:** Minha Performance e Repasse seguem no Kommo.

### 2026-09-15 — Kanban da fila: visual da referência (colunas pastel + card claro)
- **Modelo usado:** Cursor Grok 4.6.
- **Pedido:** "deixe a fila do Kanban mais parecida tbm" (screenshot da fila escura vs quadro do app React do briefing).
- **Só visual do modo Kanban.** Lista, KPIs, filtros, drag e PATCH de status não mudam. Status continuam Pendente / Em andamento / Concluído (não viram Novo Ticket / A Fazer / Em Produção).
- **Colunas** no tema do painel (não pastel claro da referência — destoa do navy): poço âmbar / azul / verde semitransparente, as mesmas cores dos KPIs. Cards `var(--bg-card)` com chip de tipo, título, nota (recorte de `status_nota` ou `descricao` — campo `nota` na listagem, sem mandar o briefing), linha "Prazo de entrega" + badge e rodapé com iniciais do responsável (dado real, não avatar inventado).
- **Fora de propósito:** barra de progresso, checklist e subtarefas — não existem em `ti_chamado`.

### 2026-09-15 — Briefing de Marketing alinhado à referência do ZIP
- **Modelo usado:** Cursor Grok 4.6.
- **Pedido:** o formulário de Marketing tinha campos a mais que o ZIP (`formulário-de-briefing-de-design.zip`), dificultando o uso. Alinhar **exatamente** à tela que o app React renderiza (`SectionGeneral` + `SectionSpecs`).
- **O que o ZIP mostra de verdade (App.tsx):** nome, bandeira, público-alvo, formato da peça, título/assunto, informações obrigatórias, telefone na peça, e as specs do formato. `SectionContent` (assunto/tema, objetivo) **não entra no App** — ficou de fora.
- **Saiu do formulário de Marketing:** prazo, objetivo da peça, assunto/tema extra, observações/patrimônio, opção "Outro", dimensão específica (imagem), duração (vídeo), referências UX, quantidade de páginas (e-book) e fornecedor do brinde. **Setor e prioridade ficam** — pedido explícito depois do alinhamento.
- **Não muda:** formulário de TI; chamados antigos continuam legíveis (chaves extras no JSONB só deixam de ser gravadas em envios novos).

### 2026-09-14 — Fila de chamados: modo Kanban (Lista ⇄ Kanban) com drag & drop de status
- **Modelo usado:** Opus 5.
- **Pedido:** "na fila de chamados vc adicione o modo de Kanban, para que eu possa alternar do modo em Lista e kanban". Referências enviadas: um segmented control (Kanban/Flow/Lista, ativo em azul sólido) e um quadro Kanban do app React do briefing.
- **Só front-end — backend intocado.** A listagem (`GET /api/solicitacoes_ti/chamados`) já devolve `is_admin`, `user_id` e `departamentos_exclusivos`, e cada item traz `departamento` + `responsavel_user_id`; com isso o JS reproduz `_pode_alterar_status` sem endpoint novo. O drag grava no **mesmo PATCH** `…/chamados/<id>/status` da lista.
- **Seletor:** `ds-segment ds-segment--compact` + `ds-segment__btn--active` (componente que já existe no `_head.html`, usado em Avisos/Config) — nada de componente novo. Fica na mesma linha das abas de departamento (`justify-between`), à direita; com uma fila só as abas ficam escondidas e o seletor continua no canto. **"Flow" da referência não foi implementado** (não foi pedido e não existe conceito equivalente no módulo). Escolha persistida em `localStorage` `cti_view_v1`.
- **Chip de status manda nas colunas (decisão):** `Abertos` → Pendente + Em andamento; `Todos` → as 3; chip de status único (inclusive clique nos KPIs, que chamam `ctiSetStatus`) → **1 coluna só**, com uma linha de aviso "escolha Abertos ou Todos para arrastar entre colunas". Alternativa descartada: sempre renderizar as 3 colunas ignorando o chip — o filtro deixaria de valer no Kanban e a coluna mostraria dado que o usuário filtrou fora. Prioridade, Setor, Tipo/formato, busca e abas de departamento valem igual nos dois modos (o Kanban lê o mesmo `_items` da mesma query).
- **Card sem campo inventado:** protocolo, urgência, título, pill de departamento (`sti-dep-*`, mesma cor da lista), categoria/formato, solicitante · setor, responsável (ou pill "Livre") e prazo. `prazo_desejado` (só Marketing) vira badge no estilo da referência: **vermelho** "Atrasado há N dias", **amarelo** "Vence hoje"/"Falta N dias" (≤ 2 dias), neutro "Prazo dd/mm"; em chamado `Concluído` o badge nunca fica vermelho. Sem prazo, o rodapé mostra a data de abertura. **Barra de progresso, checklist, subtarefas e avatar da referência ficaram fora** — não existem no modelo `ti_chamado`.
- **Drag & drop nativo (HTML5), zero dependência.** `draggable` só quando o usuário pode alterar o status; sem direito o card não arrasta e o `title` explica ("Só o responsável altera o status deste chamado"). O `_dragId`/`_dragFrom` ficam em módulo porque `dataTransfer` não é legível no `dragover`. Em vez de UI otimista: o card vai para a coluna alvo em estado `is-saving` e, **se o backend recusar (403/409/rede), volta para a posição exata de origem** (guarda `nextElementSibling`) com o `toast` da mensagem do backend; no sucesso recarrega a fila (fonte de verdade). Clique/Enter no card abre a **mesma modal** `#cti-modal` via `ctiOpen` — nenhuma modal duplicada.
- **Onde o "não arrastável" aparece (honestidade sobre o escopo):** com as regras atuais, todo chamado que o usuário vê na fila ele pode mexer (em Marketing a fila já é "livres + meus"; em TI todos operam tudo). O guard é o espelho do backend e só se manifesta com a **tela desatualizada** — outra pessoa puxou o chamado enquanto a aba estava aberta. Esse é exatamente o caso testado.
- **Layout:** `#cti-kanban` é flex com `overflow-x: auto` e coluna `min-width: 270px` (em tela estreita rola na horizontal, não estoura); corpo da coluna com scroll próprio (`max-height: calc(100dvh - 26rem)`). Cores de status/prioridade e o `.sti-badge` da lista foram reaproveitados — nenhuma cor da lista foi alterada.
- **Não muda:** os 3 KPIs do topo, a tabela (modo Lista), fluxo Pendente → Em andamento → Concluído, escopo por departamento, puxar/devolver, allowlist, modal no portal `dcz-modal-portal`, `.sti-ticket-card` com scroll, filtros `.cti-ctrl` 40px e a coluna "Abrir" `nowrap`.
- **Validado no navegador (app local + PG de produção, sessão admin e sessão `vitoria.cristina` / Marketing viewer):** seletor alterna e o modo sobrevive ao F5; `Abertos` = 2 colunas, `Todos` = 3, `Pendentes` = 1 + aviso; busca "Banner" deixa só o card do chamado; badge vermelho "Atrasado há 3 dias" e amarelo "Falta 1 dia" renderizam; arrastar Pendente → Em andamento gravou no banco (confirmado por SELECT) e persistiu no reload; clique no card abre a modal; com o chamado puxado por outro usuário por trás da tela, o PATCH devolve **403** ("Chamado é de Diego Vicente — só o responsável altera o status.") e o card **volta para a coluna Pendente**. 3 chamados de teste inseridos por SQL (sem disparar aviso) e removidos ao final — a base voltou a 5 chamados (2 pendentes, 1 em andamento, 2 concluídos) e 11 eventos.

### 2026-09-11 — Chamados: categoria Marketing, abertura restrita a supervisores+ e responsável ("puxar")
- **Modelo usado:** Opus 5. Continuação da entrada abaixo (mesmo dia).
- **Pedido:** "temos que criar a categoria marketing. quem pode abrir chamados são da categoria dos supervisores para cima. e o Marketing vai ter acesso a aba dos meus chamados e fila de chamados, desde que o chamado esteja com o consultor responsável." Confirmado por ele: abrem chamado **Supervisor Comercial, Supervisor Acadêmico, Marketing e admins**; o responsável é criado no chamado e **o próprio time de Marketing se atribui** ao pegar.
- **Quem abre chamado — fonte única:** `CHAMADOS_ABRIR_CATEGORIAS` em `helpers.py` (+ `pode_abrir_chamado(role, categoria)`, comparação por `fold_name`, tolerante a acento/caixa — "Acadêmico" tem acento). A mesma constante é usada no gate do POST (`routes/solicitacoes_ti.py::_pode_abrir`, 403), no menu (`nav_can` em `app.py`) e na reconciliação de boot (`CHAMADOS_ABRIR_CATEGORIAS_SQL`, variantes com e sem acento para o `LOWER(TRIM(categoria)) = ANY(...)`). **Categoria é a autoridade** — não existe grant avulso por checkbox que sobreviva ao boot; para liberar alguém de fora, muda-se a categoria dele.
- **`solicitacoes_ti` e `meus_chamados_ti` saem do `_NAV_ALWAYS`.** `_ensure_chamados_ti_page()` passou a reconciliar as 4 permissões: concede abrir a admin+categorias e **revoga dos outros**; `meus_chamados_ti` vai para essa turma **mais quem já tem chamado** (`EXISTS` em `ti_chamado` por `solicitante_user_id` ou username) — ninguém fica com histórico órfão ao perder o direito de abrir novos.
- **Efeito no banco de produção (medido):** `solicitacoes_ti` **55 → 13** (8 admins + 3 Supervisor Comercial + 2 Supervisor Acadêmico); `meus_chamados_ti` **55 → 14** (os 13 + Mikami, que tem o CH-00002). Perdem a abertura **42 pessoas**: 16 Comercial, 12 Acadêmico, 4 Suporte Comercial, 10 sem categoria. **Mikami e Eduardo Tang (allowlist da fila de TI, sem categoria) operam a fila mas não abrem chamado** — se o time quiser, é dar categoria a eles ou incluir a categoria na constante.
- **Fila de Marketing agora vem da categoria:** o boot concede `chamados_marketing` a `categoria = 'Marketing'` **e** à `CHAMADOS_MARKETING_ALLOWLIST` do `.env`. Só revoga quando existe fonte de verdade (alguém na categoria ou allowlist preenchida) — com as duas vazias não mexe em nada, preservando grant manual, como antes.
- **Responsável ("puxar"):** `ti_chamado` ganhou `responsavel_user_id` (FK `ON DELETE SET NULL`), `responsavel_nome` (snapshot) e `responsavel_desde`, + `idx_ti_chamado_resp`, via `ADD COLUMN IF NOT EXISTS`. `POST …/chamados/<id>/assumir` faz `UPDATE … WHERE responsavel_user_id IS NULL` (claim atômico, mesma filosofia do `academico_atendimento_claim`): o segundo clique simultâneo recebe **409** com o nome de quem levou, nunca sobrescreve. `POST …/liberar` devolve à fila (responsável ou admin). Cada atribuição/liberação entra em `ti_chamado_evento` (status igual nos dois campos, a nota conta o que houve).
- **Visibilidade da fila (resolução da ambiguidade do pedido):** em Marketing, quem não é admin vê os chamados **sem responsável** (disponíveis para puxar) **mais os seus**; o que outra pessoa puxou fica oculto. Admin vê tudo, com a coluna Responsável — senão ninguém supervisiona a fila. Vale para listagem, KPIs, detalhe e PATCH. O **solicitante** continua vendo o próprio chamado (e o responsável) em Meus chamados, mesmo puxado por outro.
- **Status exige ser o responsável — só em Marketing** (`DEPTOS_RESPONSAVEL_EXCLUSIVO`). Chamado livre: o próprio PATCH **assume** o chamado antes de gravar (mexer é puxar), senão haveria beco sem saída. Admin altera sem assumir.
- **TI segue como estava:** ganhou o botão de puxar/devolver e a coluna Responsável (informativo, útil pra saber quem está cuidando), mas **sem restrição** — todos os operadores continuam vendo a fila inteira e alterando status de qualquer chamado. A exclusividade é só de Marketing.
- **Config:** `Marketing` já existia nos dropdowns/preset (entrada abaixo); ganhou pill própria (`tag-cat-marketing`). `solicitacoes_ti`/`meus_chamados_ti` entraram nos presets de Supervisor Comercial e Supervisor Acadêmico; o preset de **TI** deixou de marcar `solicitacoes_ti` (TI não abre chamado) e passou a marcar `chamados_ti`.
- **Validado (migration 2×, test client + PG real, 24 casos):** 2ª execução da migration não altera nada; Comercial toma 403 no POST e não vê o menu; Supervisor Comercial abre; categoria Marketing recebe as 3 permissões e vê `fila_departamentos=['Marketing']` (403 em `?departamento=TI`); **duas threads disputando o mesmo chamado → um 200 e um 409**, responsável = o vencedor; o perdedor perde o chamado da fila, toma 403 no detalhe e no PATCH; PATCH em chamado livre atribui; liberar devolve; admin vê o puxado e quem puxou; em TI o colega ainda vê e altera chamado alheio; Comercial com chamado antigo mantém "Meus chamados" e perde "Abrir chamado". Chamados/eventos/avisos/usuários de teste removidos ao final (voltou a 2 chamados, 4 eventos, 55 usuários).
- **Decisões tomadas sem confirmação:** (a) fila = livres + meus (conciliação das respostas 2 e 3 do usuário); (b) admin vê tudo; (c) PATCH em chamado livre auto-assume; (d) puxar **não** gera aviso para o solicitante (evita ruído — ele vê o responsável no modal); (e) TI mantém fila aberta; (f) `meus_chamados_ti` preservado por histórico; (g) categoria manda mais que checkbox no `solicitacoes_ti`.
- **Alternativas descartadas:** gate por permissão em vez de categoria (grant manual valeria só até o próximo boot — divergência silenciosa entre menu e API); esconder só o link do menu (o POST continuaria aberto); tabela de claim separada como em `academico_atendimento_claim` (a coluna na própria linha basta, e o `UPDATE` condicional já é atômico); aplicar a exclusividade também em TI (mudaria a operação de 5 pessoas que hoje trabalham na fila inteira, sem pedido); revogar `meus_chamados_ti` de todos os 42 (deixaria histórico inacessível).

### 2026-09-11 — Chamados: módulo passa a atender TI **e** Marketing (briefing de design)
- **Modelo usado:** Opus 5.
- **Pedido:** o módulo de chamados só tinha gente de TI; o time quer abrir também chamados de **Marketing**, com o formulário de **briefing de design** (ZIP `formulário-de-briefing-de-design.zip` entregue pelo usuário), separando os departamentos para acompanhar melhor.
- **O ZIP não era documento:** era um app **React 18 + Vite + TS** com o formulário implementado. Nada do código entrou no repo — extraí só o **modelo de campos** (`src/types.ts`, `initialState.ts`, `SectionGeneral.tsx`, `utils/formatBriefing.ts` e os 6 `specs/*.tsx`). Obrigatórios (via `calculateCompletion`): título/assunto, formato da peça, público-alvo, bandeira, informações obrigatórias + 1 condicional por formato. Bandeiras: `Cruzeiro do Sul | DNA WORK | Sumaré`.
- **Decisão — 1 tabela, 1 coluna de departamento:** `ti_chamado` ganha `departamento TEXT NOT NULL DEFAULT 'TI'` (+ `briefing JSONB`, `prazo_desejado DATE`, índice `idx_ti_chamado_depto`), tudo via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` no `_ensure_ti_chamado_tables()`. Histórico não quebra: os chamados existentes viram `TI` pelo default.
- **Briefing vai em JSONB, não em ~25 colunas.** Reaproveita o que já existe: `categoria` = **formato da peça** (Imagem/Vídeo/UX-UI/E-book/Brinde/Outro), `urgencia` = prioridade, `descricao` = informações obrigatórias, `observacoes` = outras informações, `setor` = setor do solicitante (lista inalterada). `prazo_desejado` virou **coluna real** (fila de design precisa de prazo operacional, não dá pra deixar escondido no JSON). O JSONB **nunca é gravado cru**: `_sanitize_briefing` whitelista as chaves por categoria (`BRIEF_COMUNS` + `BRIEF_SPECS`) e limita tipo/tamanho.
- **Fila: 1 página, escopo por permissão.** Em vez de duplicar página/partial/JS (~350 linhas), a página continua sendo `chamados_ti` e `chamados_marketing` é uma **permissão de escopo**. `_fila_departamentos()` (memoizado em `flask.g`) resolve quais filas o usuário vê; a query base filtra `COALESCE(departamento,'TI') = ANY(%s)` e os KPIs também (antes o KPI varria a tabela inteira). Quem só tem Marketing abre a mesma página via a promoção de sub-permissão já existente em `_nav_load_user_data` (`chamados_marketing` → `chamados_ti`), igual ao `disparador_whatsapp_*`. **Slugs preservados** — nenhum grant em `user_permissions` quebra.
- **Allowlist de Marketing fica vazia de propósito:** `CHAMADOS_MARKETING_ALLOWLIST` (env, mesmo padrão do TI, via `_parse_allowlist_env`). Enquanto estiver vazia o boot **não revoga nada** — grant manual na tela de Config continua valendo. `CHAMADOS_TI_ALLOWLIST` (5 pessoas, hardcoded) não mudou. **Pendente: os nomes/e-mails do time de Marketing.**
- **Aviso por departamento:** `criar_aviso_por_permissao(DEPTO_PAGE[departamento], ...)` — chamado de Marketing avisa só quem tem a fila de Marketing.
- **Menu:** novo grupo **Chamados** (`support_agent`) com Abrir chamado / Meus chamados / Fila de chamados. O grupo **TI** fica só com as ferramentas admin (IA Comercial, Uso do Dashboard, Match Inadimplentes, Matérias dos Alunos) — renomear o grupo antigo misturaria coisas que não são chamado. Labels perderam o "TI"; na Config a fila aparece como `Fila de chamados · TI` e `· Marketing`. Novo preset de categoria **Marketing**.
- **Não muda:** fluxo Pendente → Em andamento → Concluído; campos e validações do chamado de TI (briefing fica `NULL`); regra de quem vê a fila (admin + allowlist); modais no portal `dcz-modal-portal`, `.sti-ticket-card` com scroll, `.cti-ctrl` 40px e coluna Abrir `nowrap`.
- **Validado (test client + PG real):** migration idempotente (2 execuções, 2 chamados antigos viraram `TI`); POST Marketing grava o briefing saneado e descarta chave fora da whitelist; 400 em categoria de TI usada no Marketing, em bandeira/público-alvo faltando e em prazo fora do ISO; TI sem briefing segue igual; usuário só-Marketing vê `fila_departamentos=['Marketing']` e toma **403** no `?departamento=TI`, no detalhe e no PATCH de chamado de TI, mas conclui o de Marketing. Chamados de teste removidos ao final.
- **Alternativas descartadas:** tabela separada `marketing_chamado` (duplicaria fila/eventos/avisos e a tela "Meus chamados" do solicitante); colunas dedicadas para cada campo do briefing (~25 colunas quase sempre NULL, e o briefing muda por formato); segunda página de fila só para Marketing (duplicação de UI sem ganho, já que o escopo é backend); renomear o grupo "TI" do menu (ele guarda ferramentas admin que não são chamado); recusar `departamento` desconhecido no filtro da fila (o arquivo já ignora valor inválido nos outros filtros e o fallback nunca amplia além das filas permitidas).
- **Do briefing que não cabe no modelo atual (reabrir se pedirem):** quadro Kanban próprio e status de board do app original (aqui o ciclo é o de 3 status do módulo); rascunhos/templates de briefing salvos; subtarefas, tags e barra de progresso; **upload de anexos/referências** (hoje só link em texto — é a lacuna mais sentida); os tipos `impresso` e `audio` existem no `types.ts` mas nem o próprio app os oferecia no dropdown, então ficaram fora.

### 2026-09-10 — Acadêmico: Transferido/Rematrículas inflados (cache no upload, não D-1)
- **Modelo usado:** Cursor Grok 4.5.
- **Sintoma:** ontem Transferido ~**500** (ok); hoje Total **45.794**, Rematrículas **26.668**, Transferido **18.565** com ciclo `2026/2 (27.229)`. Em Curso/Cancelado/Trancado batiam com o snapshot.
- **Causa:** no upload do Disparador o sumidos rodou com **latest incompleto** (mesmo `snapshot_id`, poucas linhas) → milhares de RGMs “sumidos” fantasmas; o cache em memória **ficava preso** nesse `snapshot_id` o dia inteiro. Esses fantasmas ainda entravam nos cards de **tipo** (Remat/Novos).
- **O que NÃO fazer:** restringir sumidos a D-1 (snapshot anterior só) — o card Transferido é o **acumulado** de quem saiu e não voltou (~centenas), não o delta do dia (~unidades).
- **Fix:** sumidos voltam ao critério **histórico vs latest** (last-seen); linhas `TRANSFERIDO` (sumidos) contam **só** no card de situação, não no Total/Novos/Rematrículas.
- **4 guardas no cache (`_compute_sumidos`):** (1) invalida por `snapshot_id` **e** `COUNT(*)` do latest; (2) latest < 80% do snapshot anterior → mantém cache antigo e não grava; (3) recontagem depois da varredura — se o snapshot cresceu no meio, descarta o resultado; (4) sanidade `len(sumidos) > 20%` do latest → descarta (transferência é centena, não milhar). Sem resultado confiável devolve o **último cache bom** (nunca fantasma).
- **Single-flight:** `_SUMIDOS_COMPUTE_LOCK` — a varredura leva ~15–30s; sem lock, N requests após o upload disparavam N varreduras no `disparos`.
- **Exceção do filtro:** ao clicar no card **Transferido**, o `continue` não se aplica (`f_sit_norm == 'transferido'`) — senão a tela filtrada zerava tipo/polo/nível.
- **Números esperados (ciclo 2026/2):** Total tipo ≈ **27.229**; Rematrículas ≈ **17.8k**; Transferido ≈ **~400–500** (acumulado real), não 18k. Sem filtro de ciclo: Total = **55.164** (= linhas do snapshot) e Transferido **520**.
- **Não muda:** inbound TRANSFERIDO do arquivo → Em Curso.

### 2026-09-08 — Rematrícula zerada: Data Matrícula do Disparador é serial Excel
- **Modelo usado:** Cursor Grok 4.5.
- **Sintoma:** aba Rematrícula com dropdown `2026/2 (N rematr.)` mas cards/gráficos em **0**.
- **Causa:** após a migração para Bases Matriculados do Disparador, `Data Matrícula` no JSONB vem como **serial Excel** (ex.: `46218` = 15/07/2026), não `dd/mm/aaaa`. O `_MAT_COLS` do Dashboard só parseava `DD/MM/YYYY` e `YYYY-MM-DD` → `data_matricula` NULL. O dropdown conta estoque **sem data**; a timeline exige data no intervalo (clamp liberação `2026/2` ≥ 14/06/2026) → série vazia.
- **Fix:** em `routes/dashboard.py`, `_DATA_MAT_SQL` aceita também serial numérico `30000–60000` via `DATE '1899-12-30' + FLOOR(serial)`. Texto da página Rematrícula atualizado (fonte = Disparador, não Upload Acadêmico).
- **Não muda:** regra de liberação por ciclo; empresa 12 no escopo remat; Comercial/`xl_rows`.

### 2026-09-04 — Acadêmico: observação de transferências inbound no card Em Curso
- **Modelo usado:** Cursor Grok 4.5.
- **Pedido:** no card **EM CURSO** (Graduação e Pós), avisar quantos alunos vieram de outro polo e permitir ver quem são.
- **Backend:** `inbound_transfers` em `/api/dashboard/students` (flag `inbound_transfer` no `_MAT_COLS` = `situacao ~* '^transfer'` já remapeada para Em Curso). Lista em `GET /api/dashboard/inbound-transfers` (RGM, nome, polo, tipo, ciclo; respeita ciclo/nível/período/polo/tipo).
- **UI:** no card Em Curso, pill roxa “N transferências de outro polo · ver quem são”; abre painel `#stu-inbound-panel` com a tabela. Fecha ao trocar filtros.
- **Contagem:** `inbound_transfers` = **RGMs distintos** (não `SUM(total)`). No XLSX o mesmo aluno pode ter 2 linhas (TRANSFERIDO + EM CURSO); o GROUP BY juntava e inflava o pill (ex. 77) vs a lista (42).
- **Não muda:** contagem de Em Curso (inbound já entra nela); card Transferido continua = só sumidos (saíram).

### 2026-09-03 — Dashboard Acadêmico: fonte = Bases Matriculados do Disparador
- **Modelo usado:** Cursor Grok 4.5.
- **Decisão do usuário:** o Dashboard Acadêmico (Graduação **e** Pós) deixa de ler `xl_snapshots`/`xl_rows` (Upload Acadêmico do dcz) e passa a ler o último upload de **Matriculados** do Disparador (`tool_whatsapp_alunos`).
- **Fonte:** DB `disparos` (mesmo host do `dcz_sync`), tabelas `matriculados_snapshots` + `matriculados_rows`. Conn nova `get_disparos_conn()` em `db.py` (`DISPAROS_DB_NAME`, default `disparos`).
- **Por quê:** o upload do Disparador é o operacional diário (ex.: 03/09 56.054 linhas) e já traz as ~1.400 rematrículas de Pós em 2026/2; o snapshot do Upload Acadêmico (#248) só tinha 3.
- **Mapeamento JSONB:** headers SIAA em Title Case (`Tipo Matrícula`, `Situação Matrícula`, `Ciclo`, `Empresa`, `Negócio`, `Polo`, `RGM`, `Data Matrícula`) via COALESCE com aliases ASCII/lowercase.
- **Regras preservadas:** empresas `^(12|7) -`; TRANSFERIDO no arquivo → EM CURSO; sumidos entre snapshots do Disparador → TRANSFERIDO; Pós veteranos via `tipo_matricula`.
- **Escopo:** só Dashboard Acadêmico (`routes/dashboard.py`). Comercial / Match & Merge / Upload Acadêmico **não** mudam.
- **Números (snapshot Disparador 56.054, ciclo 2026/2):** Pós Veteranos **1.462** (antes 3); Pós Novos ~733; total do ciclo ~27.235.
- **Alternativas descartadas:** usar `mm_matriculados` do Match & Merge (TRUNCATE por nível apaga Grad ou Pós); copiar Disparador→`xl_snapshots` a cada upload.

### 2026-09-03 — Dashboard Acadêmico: Transferido tem dois sentidos (inbound ≠ sumiu)
- **Modelo usado:** Cursor Grok 4.5.
- **Problema:** no relatório SIAA, `situacao=TRANSFERIDO` significa aluno que **veio de outro polo para a gente** (está conosco). Já quem **sumiu do relatório atual** é o oposto — foi transferido **para outro polo**. O card "Transferido" misturava os dois e os 42 inbound sumiam da leitura de Em Curso.
- **Decisão (Acadêmico only):**
  1. No `_MAT_COLS` (leitura do snapshot), `situacao ~* '^transfer'` é remapeada para **`EM CURSO`** — inbound conta como aluno nosso ativo.
  2. Quem existia em snapshot anterior e **não está no mais recente** entra via `_SUMIDOS_QUERY` / `_academic_sumidos_rows` como **`TRANSFERIDO`** (last-seen: tipo/ciclo/polo da última aparição), mesclado em `api_dashboard_students`.
- **Performance:** a varredura dos sumidos cobre todos os snapshots (~20–30s). Cache memoizado por `snapshot_id` + warm assíncrono no boot (`warm_academic_sumidos_cache` em `app.py`); se o snapshot mudou, devolve cache velho e recalcula em background.
- **Números (ciclo 2026/2):** raw TRANSFERIDO no arquivo = **42** → passam a Em Curso; sumidos = **393** (313 nova + 68 retorno + 12 recompra) → card Transferido. Novos sem filtro sobe ~393 (passa a incluir os que saíram, na situação Transferido — simétrico a já incluir Cancelado/Trancado).
- **Comercial não muda:** lá inbound TRANSFERIDO do SIAA é raro/outro significado operacional; sumidos já viram TRANSFERIDO na evasão via `mark_missing_as_transferido`.
- **Alternativa descartada:** manter TRANSFERIDO do relatório como está e só adicionar sumidos — o card continuaria mostrando os 42 "que são nossos" misturados com quem foi embora.

### 2026-09-03 — Dashboard Acadêmico: alinhamento ao Comercial revertido por completo (Novos volta ao snapshot)
- **Modelo usado:** Opus 5.
- **Decisão do usuário:** desfazer o alinhamento do card **Novos** do Dashboard Acadêmico ao "em curso" do Comercial. O Acadêmico volta a contar **calouros + regresso + recompra do snapshot mais recente**, filtrado por ciclo/nível/polo/período, incluindo todas as situações do recorte. **As duas telas voltam a ter recortes próprios e números diferentes — isso é esperado.**
- **O que saiu de `routes/dashboard.py`:** o bloco em `api_dashboard_students` que trocava as linhas de novos por `_academic_novos_from_comercial`, os helpers `_academic_novos_from_comercial` / `_comercial_period_for_siaa_ciclo`, o cache `_NOVOS_COM_*` e as chaves `novos_periodo` da resposta. `novos_fonte` fica fixo em `"snapshot"` e `novos_fora_padrao` em `0` (mantidos só para não quebrar o front antigo).
- **Card laranja "Alunos / RGM fora do padrão" removido do Acadêmico:** ele só fazia sentido no modo comercial, onde os fora do padrão eram **excluídos** do número principal. No snapshot eles já estão dentro dos Novos — manter o card duplicaria a contagem na leitura. No Dashboard Comercial o card continua.
- **Números após a reversão (ciclo 2026/2, snapshot de 03/09):** Novos **9.083** (7.103 calouros + 1.757 regresso + 223 recompra), rematrículas 16.245, total 25.328. Bate com o comportamento pré-alinhamento (era 8.989 no snapshot de 02/09; a diferença é o arquivo novo).
- **Preservado:** todo o lado Comercial (TRANSFERIDO na evasão, `require_latest_presence` no ranking, cards com botão `!`) e o fix de veteranos de Pós-Graduação em `_is_rematricula_empresa`.
- **Alternativa descartada:** manter o alinhamento atrás de um toggle na UI — mais superfície para manter e o usuário quer explicitamente o número antigo como padrão único do Acadêmico.

### 2026-09-03 — Sumidos do CSV atual viram TRANSFERIDO na evasão do Comercial; Acadêmico volta ao critério anterior
- **Modelo usado:** Opus 5.
- **Problema:** a entrada anterior fazia os "sumidos do CSV atual" simplesmente **desaparecerem** do Comercial (eram descartados). O usuário quer que eles apareçam — como **evasão/transferência** — em vez de sumirem da conta. Além disso, o alinhamento tinha vazado para o Acadêmico, que deveria manter o critério antigo.
- **Bug de performance corrigido junto:** `require_latest_presence` estava implementado como `EXISTS` correlacionado (`regexp_replace` sobre JSONB) varrendo **todos** os snapshots. `/api/dashboard/students` levava **~5 min** e a tela ficava no skeleton. A checagem passou a ser feita em Python via `_crgm_latest_snapshot_rgms()` (um `SELECT DISTINCT` no snapshot mais recente).
- **Decisão:** novo parâmetro `mark_missing_as_transferido` em `_crgm_periodo_data` / `_crgm_periodo_data_oficial`. Em vez de descartar quem não está no CSV mais recente, marca `situacao = 'TRANSFERIDO'` (+ flag `sumiu_do_csv`). Efeito: sai do EM CURSO (não conta venda) e **entra na evasão**.
- **Onde aplica cada modo:**
  - `_crgm_compute_kpis` e `_crgm_compute_grids` → `mark_missing_as_transferido=True` (hero bruto + painel de evasão).
  - `_build_agent_ranking_completa_vw` e `_crgm_compute_agentes` → seguem com `require_latest_presence=True` (drop). Transferência não credita/descredita consultor no ranking — regra de pagamento inalterada.
  - `routes/dashboard.py` `_academic_novos_from_comercial` → `require_latest_presence=False`. O **Acadêmico volta ao critério anterior** (last-seen, sem remover transferidos).
- **Números validados (período 14/05–15/12):** bruto **9.562** = em curso contando **7.868** + fora do padrão **192** + evasão **1.502**. Evasão passa de 1.109 → 1.502; `TRANSFERIDO` vai de 1 → **394** (393 sumidos + 1 já existente). `EM CURSO` cai de 8.453 para 8.060 — exatamente os 393 que viraram transferência.
- **Alternativas descartadas:** manter o descarte silencioso (o aluno some da conta sem aparecer em lugar nenhum); marcar como `CANCELADO` (mistura transferência com evasão real e polui o motivo); aplicar a marcação também no ranking por consultor (mudaria crédito/pagamento, fora do pedido).
- **Follow-up — Matrículas Oficiais do consultor:** `_fetch_agent_matriculas` (`routes/minha_performance.py`) usa last-seen em todos os snapshots e continuava mostrando o transferido como `EM CURSO`, **contando a venda**. Corrigido: aplica a mesma marcação (`TRANSFERIDO` + `sumiu_do_csv`, `conta_para_meta=False`) e o filtro `only_em_curso` passou de SQL para Python, **depois** da marcação — assim a linha some das contagens mas continua visível na lista do consultor. Caso validado: RGM `50166077` (Tamires) aparece como TRANSFERIDO e a contagem oficial fica **27** (antes 28).
- **Cache:** `_crgm_latest_snapshot_rgms()` é memoizado por `snapshot_id` (invalida sozinho no próximo upload). Sem isso, cada agente do ranking repetiria o scan do snapshot inteiro.
- **Follow-up 2 — pílula na Minha Performance:** `_mpClassifySituacao` (`static/js/minha_performance.js`) só mandava para `evadido` situações com `CANCEL/EVAD/DESIST/TRANC`, então `TRANSFERIDO` caía em `OUTROS` — divergindo do card Evasão do Comercial. Decisão do usuário: **`TRANSFERIDO` passa a contar em `EVADIDOS`**. O badge da linha ganhou cor própria (roxo, como no Comercial) para separar transferência de cancelamento sem criar uma 4ª pílula. Nada muda em contagem de venda/meta — isso já estava resolvido.

### 2026-09-03 — Comercial/Acadêmico: sumidos do CSV atual deixam de contar; cards exibem regra; Pós mostra veteranos
- **Modelo usado:** Auto.
- **Problema:** o alinhamento anterior ainda carregava RGMs vistos só em snapshots antigos (`all_snapshots`), mas o usuário confirmou que os "sumidos do CSV atual" são, na prática, **transferências para outro polo** e não devem continuar como alunos da carteira. Além disso, no filtro `Pós-Graduação` o card de rematrícula aparecia como "Veteranos" no front, mas o backend zerava quase tudo por aceitar rematrícula só na empresa `12 -`.
- **Decisão:** o universo "oficial" usado nos cards/KPIs passa a exigir **presença no CSV mais recente** (`require_latest_presence=True`) mesmo quando usa last-seen para dedupe. Isso vale para `_crgm_compute_kpis`, `_crgm_compute_agentes`, `_crgm_compute_grids`, `_build_agent_ranking_completa_vw` e para o card Novos do Dashboard Acadêmico alinhado ao Comercial.
- **Ranking/supp:** a regra suplementar do comercial deixa de recuperar o caso "sumiu do CSV mais recente"; mantém apenas casos ainda presentes no arquivo atual. Motivo: sumiço agora é interpretado como transferência para outro polo.
- **UI explicativa:** cards principais ganham botão `!` com texto do recorte aplicado, para deixar explícito o filtro/regra e evitar reabrir a dúvida meses depois.
- **Pós/Veteranos:** `rematricula` deixa de depender só de `empresa=12` quando `nivel='Pós-Graduação'`; no dashboard acadêmico, o backend passa a mostrar veteranos de pós usando o próprio `tipo_matricula` do snapshot.

### 2026-09-03 — Dashboard Acadêmico: card Novos alinha ao "em curso" do Comercial
- **Modelo usado:** Cursor Grok 4.6 (principal).
- **Problema:** mesmo recorte teórico (ciclo 2026/2 / 2º semestre 2026) dava Novos **8.989** no Acadêmico vs **8.185 em curso** no Comercial. O usuário pediu um número só — não dá para ter 2 resultados.
- **Causa (medida no banco, snapshot 246):** o Acadêmico lia só o último XLSX + coluna `ciclo=2026/2` + todas as situações (1.095 cancelado/trancado dentro dos 8.989). O Comercial corta por `data_matricula` 14/05–15/12, last-seen em todos os snapshots, só `NOVA MATRICULA/RECOMPRA/RETORNO`, só EM CURSO que conta pra meta (tira 202 fora do padrão). Interseção: os 7.894 EM CURSO do Acadêmico cabiam no Comercial; sobravam 493 só no Comercial (380 sumiram do arquivo de 02/09, 108 com ciclo SIAA ≠ 2026/2, 5 mudaram de ciclo/tipo).
- **Decisão:** o card **Novos** (calouros + regresso + recompra) do Dashboard Acadêmico passa a usar `_crgm_periodo_data_oficial` + regra `vendas_liquidas` do Comercial quando há ciclo SIAA mapeável em `ciclos_comercial` (ex.: `2026/2` → 14/05–15/12) ou De/Até explícito. Fonte oficial = **8.185**.
- **Rematrículas:** continuam no snapshot mais recente + coluna `ciclo` (o Comercial não conta rematrícula).
- **UI:** subtítulo do card Novos indica "Mesmo critério do Comercial (em curso, padrão RGM)".
- **Supervisor Acadêmico:** consome a mesma `/api/dashboard/students` — o KPI "Em curso" sobe um pouco (entra last-seen + sai cancelado dos novos). Aceito.
- **Alternativas descartadas:** mudar o Comercial para o último arquivo (quebra ranking/meta); só filtrar situação no Acadêmico (ainda ficava 7.894 ≠ 8.185).
- **Trade-off:** com ciclo selecionado, Novos deixa de ser "o que está no XLSX de hoje" e vira a conta oficial de venda. Sem ciclo e sem datas, o card volta ao snapshot (comportamento antigo).

### 2026-07-22 — DataCrazy CRM acadêmico: UI/sync/write desativados; Upload + Kommo preservados
- **Modelo usado:** Composer/Auto + Executor.
- **Decisão:** Descontinuar operações de escrita/sync no CRM acadêmico (DataCrazy): aba Pipeline vira placeholder ("Atualização CRM Acadêmico"); Sync Acadêmico some do menu; bloco Update CRM some do Upload; agendamentos `sync_delta`/`sync_full` desativados. Jobs APScheduler (`register_delta_interval`, `_run_scheduled_sync`) viraram no-op. Rotas de write removidas/410. Scripts Python de write deletados (`update_crm.py`, `sanitize_crm.py`, etc.); `sync.py` mantido para cleanup futuro. Botão "Atualizar Inadimplência" pós-upload em Distribuição removido (empurrava pro DC).
- **Preservado:** Upload Acadêmico (snapshots/dashboards), Sync/Delta Kommo (comercial), Match/Merge, busca no espelho (`/api/search`) e search-xl. Espelho local `leads` read-only.
- **Deixado pra depois:** apagar `sync.py`/tabelas espelho; página Buscar DC; `datacrazy_user_id`; Disparador WhatsApp (outro app).
- **Alternativas descartadas:** deletar espelho agora (quebra busca histórica); migrar já pro CRM novo (ainda indefinido).

### 2026-09-02 — Fila TI: modal cortada + acesso só à allowlist
- **Modelo usado:** Grok 4.6.
- **Sintoma:** modal de Meus chamados cortava o andamento; na fila, Prioridade/Setor/busca e o "Abrir" da tabela saíam cortados. Fila visível para todos.
- **Causa UI:** overlay dentro de `main overflow-auto` + `.glass-card { will-change: transform }` (containing block) + card `overflow: hidden` sem max-height; `.input-glass` padding 12px + `h-9` (36px) clipava o texto; `overflow-x-auto` no mesmo nó do card arredondado clipava a última coluna.
- **Decisão UI:** `#mct-modal` / `#cti-modal` entram no portal `dcz-modal-portal` (body). Card `.sti-ticket-card` com `max-height: 100dvh - 2rem` e corpo com scroll. Filtros `.cti-ctrl` (40px, padding 8/12). Tabela com wrapper interno de overflow e coluna Abrir `nowrap`.
- **Permissão:** fila `chamados_ti` sai de `_NAV_ALWAYS`. Só **admin** + allowlist (`CHAMADOS_TI_ALLOWLIST`): Emanuel Filipe (`emanuel.felipe@cruzeiroead.com.br`), Camila Ferreira (`camila@cruzeiroead.com.br`), Vanessa Mikami (`mikami@eduit.com.br`), Katia Cabeço (`katia.policeno@cruzeiroead.com.br` / `katia@cruzeiroead.com.br`), Eduardo Tang (`eduardo.tang@eduit.com.br`). Boot reconcilia: concede à lista e **revoga** o resto (não-admin). Formulário e Meus chamados continuam para todo autenticado.
- **Não muda:** fluxo Pendente → Em andamento → Concluído; aviso de abertura ainda vai para quem tem `chamados_ti`.
- **Alternativas descartadas:** deixar a fila no checkbox Config sem allowlist (voltaria a vazar no próximo grant); preset categoria TI incluindo a fila (os nomes não são categoria TI).

### 2026-09-02 — Solicitações TI: chamados no Postgres (fila + meus chamados)
- **Modelo usado:** Grok 4.6.
- **Pedido:** o formulário `solicitacoes_ti` gravava no Google Sheets via Apps Script; o time precisa persistir no banco, uma fila para o TI alterar status (em andamento / concluído) e uma página para o solicitante acompanhar o próprio chamado.
- **Decisão:** tabela `ti_chamado` (+ `ti_chamado_evento` de auditoria) no PG `dcz_sync`. Submit deixa de chamar Apps Script. Status: `Pendente` (abertura) → `Em andamento` → `Concluído`. Três páginas:
  - `solicitacoes_ti` — formulário (`_NAV_ALWAYS`).
  - `meus_chamados_ti` — só os tickets do usuário logado, read-only (`_NAV_ALWAYS`).
  - `chamados_ti` — fila operacional (admin + allowlist; ver entrada do mesmo dia).
- **Não muda:** campos do formulário (setor/categoria/urgência); responsável no Kommo; planilha antiga (fica órfã, sem sync retroativo).
- **Aviso:** abertura notifica quem tem `chamados_ti`; troca de status notifica o solicitante.

### 2026-09-02 — Match/Merge D-1: CPF `00000000009` deixava matriculados presos no Aceite
- **Modelo usado:** Grok 4.6. Subido na `master`.
- **Sintoma:** 1º Processar gerou 66 MATRICULADO; o 2º gerou 2; ~40 leads de 01/09 continuaram em Aceite (RGM preenchido, SIAA Matriculado).
- **Causa:** o relatório SIAA veio com CPF inválido `00000000009` nessas matrículas. O D-1 usava esse CPF como chave e agrupava todos os leads Kommo com o mesmo lixo — incluindo 142 de outras pessoas. `ganho_perm` atualizava esse 142 alheio e dava `continue`, sem mover o Aceite real. O bloco órfão já ignorava CPF inválido (`_cpf_valido`), então essas pessoas não ganhavam NOVO tampouco.
- **Decisão:** D-1 (e o índice CPF do órfão) só casa CPF com `_cpf_valido`. 142 com o mesmo RGM mas CPF inválido não bloqueia o Aceite — fecha esse 142 (`dup_rgm_cpf_invalido`) e gera MATRICULADO no Aceite. 2º curso: se já existe Aceite/ativo, move ele (`d1_segundo_curso`) em vez de criar NOVO. Ao atualizar um 142 legítimo, fecha os irmãos ativos (`dup_update_ganho`).
- **Não muda:** match por RGM/e-mail/telefone; fechar Aceite quando o 142 da mesma pessoa (CPF válido) já tem o RGM; Daniele/Byanca sem linha em `mm_matriculados` continuam de fora.
- **Efeito no lote de 01/09:** ~37 Aceite passam a MATRICULADO; duplicatas reais (Manoela, Silvana) continuam MOVER_PERDIDO; Waldirene/Rosisella (2º curso) movem o Aceite.

### 2026-08-31 — Deploy EasyPanel: não abortar no GHCR público (sem botão de rebuild)
- **Modelo usado:** Grok 4.6. Subido na `master`.
- **Sintoma:** todos os "Deploy EasyPanel" falhavam em ~1 min; o painel/banco no EasyPanel não tem Rebuild. Código na `master` não ia para produção.
- **Causa:** o job builda e publica a imagem, depois `Tornar pacote GHCR público` chama `PUT /user/packages/.../visibility` com `GITHUB_TOKEN` → 404. Esse `exit 1` pulava o webhook `PAINEL_EDUIT_TOKEN`, que é o único gatilho de deploy.
- **Decisão:** os dois passos de visibilidade/pull anônimo passam a `continue-on-error`. Build+push continua obrigatório; o webhook sempre dispara em seguida.
- **Não muda:** o pacote pode continuar privado; se o EasyPanel puxar GHCR sem credencial, o pull lá pode falhar — aí o caminho é credencial no EasyPanel ou `GHCR_PAT` / pacote Public.

### 2026-08-31 — Mini-sync manual: verde ≠ crédito; fixar atribuição no lead sincronizado
- **Modelo usado:** Grok 4.6. Subido na `master`.
- **Sintoma:** "Atualizar lead na base Kommo" fica verde (Joseane `#21870683` RGM `50124269`; Gilson `#21841599` RGM `50121821`) mas a venda não passa para o responsável daquele lead nem sai de quem estava indevido.
- **Causa:** o botão só faz GET+upsert daquele ID (SQLite + `kommo_sync`). O ranking credita por RGM via `DISTINCT ON (rgm) … status 142, id DESC`. Outro lead com o mesmo RGM (ex.: Autolead `21888919` / Hugo na distribuição) continua elegível; o verde não pinava `comercial_rgm_conflito_resolucao` nem atualizava os irmãos.
- **Decisão:** após mini-sync de um **Ganho (142)** com RGM 8 dígitos, upsert em `comercial_rgm_conflito_resolucao` (`resolved_by='mini_sync'`) para o `responsible_user_id` daquele lead — mesmo mecanismo de Vendas em Conflito, sem PATCH no Kommo. Em seguida ressincroniza até 8 leads irmãos com o mesmo RGM. `_crgm_kommo_lookup_rgms`, ranking, detalhe do agente e Dist. Consultor (fechadas) passam a aplicar o override. Os dois RGMs acima foram pinados agora (Claudia / Gabriela).
- **Não muda:** responsável no Kommo; leads que não estão em 142 não roubam crédito.

### 2026-08-31 — Transferência/Regresso: lead existe com RGM antigo (142) ou só no Backup; atualizar ganho / criar NOVO
- **Modelo usado:** Grok 4.6. Diagnóstico nos 12 da aba + ajuste de regra em `match_merge_lib.py`. Subido na `master`.
- **Sintoma:** aba Transferência/Regresso lista RGMs "sem lead em vw_leads_rgm". Na prática quase todos TÊM lead: ou 142 no Funil/Licenciado com **RGM da matrícula anterior**, ou 143 em **Backup - Antigos**. A aba só casa o RGM **atual** do snapshot comercial.
- **Causa raiz (duas):** (1) `executar_acoes` MATRICULADO dava `skip` se `status_id==142`, então nova matrícula/retorno nunca gravava RGM/data novos — Laura (49612301→49996126) é o caso-tipo; (2) bloco órfão só criava NOVO quando não havia match por CPF/email/tel/RGM, então quem tinha lead antigo (mesmo perdido no Backup) nunca ganhava 142 comercial. `search_lead_by_cpf` ainda bloqueava o NOVO.
- **Regra nova:** MATRICULADO em lead já 142 **atualiza campos** (RGM, Matrícula, curso, polo, situação) e **não mexe no status**. D-1 / órfão: se o RGM novo não está no Kommo, atualiza o 142 do funil comercial, **exceto** quando o RGM antigo ainda está Matriculado (2º curso) — aí cria NOVO. Lead só em Backup/143 → NOVO `novo_matriculado` (Admin Sistema), e o guard de CPF libera nesse caso.
- **Não muda:** atribuição do 142 existente (consultor permanece); anti-dup do mesmo RGM em 142 (fecha duplicata ativa).

### 2026-08-24 — Interações Acadêmicas: tag de quem puxou o atendimento (lock anti-conflito)
- **Pedido:** se duas pessoas abrem a lista ao mesmo tempo, o 2º clique não pode roubar o lead; a linha precisa mostrar quem puxou.
- **Decisão:** tabela `academico_atendimento_claim` (PG local, PK `telefone_key` = dígitos). `POST /atender` faz INSERT … ON CONFLICT DO NOTHING **antes** de atribuir no CRM. Quem já puxou reabre; outro operador recebe 409. A lista traz `puxado_por` e faz poll de 8s em `/claims`.
- **Alternativas descartadas:** (a) só o owner do CRM — lead já atribuído fora da fila acadêmica bloquearia indevidamente; (b) coluna no Supabase — a lista acadêmica é outro projeto, lock do painel fica no PG que o app controla.

### 2026-08-24 — Deep-link do atender abre o front EasyPanel, não crm.eduit.com.br
- **Sintoma:** após atribuir, o browser ia para `https://crm.eduit.com.br/pipeline?deal=…` (SaaS/marketing). O time usa `https://frontend-front.v74knz.easypanel.host/`.
- **Decisão:** `EDUIT_CRM_WEB_URL` default = EasyPanel. API continua em `EDUIT_CRM_BASE_URL` (`crm.eduit.com.br`). Se o env ainda apontar para `crm.eduit.com.br`, o código ignora e usa o EasyPanel.

### 2026-08-24 — Config: excluir usuário falhava com HTML ("Unexpected token <")
- **Causa:** `DELETE FROM app_users` estoura FK em `agent_matriculas` (e outras) sem `ON DELETE`. O Flask devolve página HTML de erro; o front faz `res.json()` e mostra `Unexpected token '<'`.
- **Decisão:** FKs históricas passam a `ON DELETE SET NULL` (matrículas/avisos/ajustes/premiação interna permanecem). Endpoint de delete devolve JSON em caso de erro. Front não assume JSON.

### 2026-08-24 — Interações Acadêmicas: clique no telefone atribui o lead no CRM EduIT ao usuário logado
- **Modelo usado:** Grok 4.6 (Cloud Agent).
- **Pedido:** na página Interações Acadêmicas, clicar no telefone abre um popup de confirmação; ao confirmar, o lead no CRM EduIT (org Cruzeiro EaD) é atribuído ao operador logado no painel (ex.: Wesley Guerreiro / wesley.guerreiro@cruzeiroead.com.br) e o browser abre o lead.
- **Decisão:**
  - Token de org `EDUIT_CRM_TOKEN` (prefixo `eduit_`) + `EDUIT_CRM_BASE_URL` (API, default `https://crm.eduit.com.br`) + `EDUIT_CRM_WEB_URL` (front, default `https://frontend-front.v74knz.easypanel.host`). Deep-link NÃO usa crm.eduit.com.br.
  - Match painel→CRM: e-mail (`app_users.email_cruzeiro` ou username se for e-mail) e nome derivado (`wesley.guerreiro` → `Wesley Guerreiro`). O `GET /api/users` do CRM só aceita sessão NextAuth; com Bearer a busca é `GET /api/conversations?search=` (indexa `assignedTo.name` e `assignedTo.email`).
  - Atribuição: `PUT /api/deals/:id { ownerId }` — o backend do CRM propaga o responsável para o contato e as conversas (`propagateOwnerToContactAndChat`). `POST /api/conversations/:id/actions` (assign) **não** aceita Bearer.
  - Deep-link: `/pipeline?deal={number}` (lead). Fallback `/inbox?c={number}` se não houver negócio.
  - UI: telefone vira botão; modal de confirmação mostra nome do painel + nome/e-mail casado no CRM + lead; só então atribui e abre nova aba.
  - Permissão: `_ensure_academico_interacoes_page()` concede `academico_interacoes` a usuários cuja `categoria` contém "Acadêmico" (inclui Supervisor). Sem isso a página só existia para admin.
  - Config → Editar usuário: checkbox no grupo Acadêmico + presets Acadêmico/Supervisor Acadêmico; páginas de `ALL_PAGES` fora de grupo caem em "Outras" para não sumirem do modal.
- **Endpoints:** `GET /api/academico-interacoes/atender-preview`, `POST /api/academico-interacoes/atender`. `/api/me` passa a devolver `email_cruzeiro` e `display_name`.
- **Alternativas descartadas:** (a) round-robin da distribuição do CRM — o pedido é self-assign do logado; (b) abrir só o Kommo — a fila acadêmica vive no CRM EduIT; (c) exigir `GET /api/users` com Bearer — a rota não aceita token de API.

### 2026-08-21 — Dashboard Comercial: virada da série de RGM (49→50) derrubou vendas; régua de outlier passa a considerar o ciclo inteiro
- **Modelo usado:** Opus 5 (principal). Diagnóstico + fix, com escolha do usuário entre as alternativas ("dominante por ciclo").
- **Sintoma:** após o upload do relatório de matriculados, o KPI caiu (563 bruto / **331** contando), "Fora do padrão RGM" saltou para **230** (prefixo 49 = 225, mais 37/41/44/46/48 com 1 cada) e as vendas dos consultores no ranking diminuíram. Card mostrando "Padrão do período: prefixo **50**".
- **Causa raiz:** a instituição virou a série de RGM de **49 para 50** em **18/08** (confirmado parseando o XLSX: prefixo 50 aparece pela 1ª vez em 18/08 com 72 registros; em agosto inteiro 49=1.634 vs 50=72). A régua `_is_rgm_prefix_outlier` (outlier = prefixo **menor** que o dominante) é correta, mas o **dominante era recalculado sobre as linhas já recortadas pelo filtro de data da tela**. Numa janela curta (últimos dias) os 50 (331) passaram os 49 (225) → dominante virou 50 → os 225 RGMs 49, que são matrículas legítimas do ciclo corrente, viraram outlier e saíram da contagem. Os três sintomas têm a mesma origem porque a régua é aplicada em pontos independentes: KPI (`_crgm_compute_kpis`), ranking (`_build_agent_ranking_completa_vw`), grids/Fora do Padrão (`_crgm_compute_grids`), detalhe do agente (`crgm_agente_detalhe`), `crgm_outlier_context` e `comercial_periodo_vendas_resumo` (painel Suporte).
- **Decisão:** novo `_crgm_ciclo_dominant_prefix()` apura o prefixo dominante por SQL agregado sobre **o(s) ciclo(s) de `ciclo_atual_comercial` inteiro(s)** (mesmos filtros de tipo_matricula/empresa/EM CURSO, todos os snapshots `matriculados`), sem recorte de polo/nível/turma/data — a série de RGM é sequencial na instituição, recortá-la só adiciona instabilidade. Novo `_crgm_effective_dominant_prefix(periodo_rgms)` retorna o **MÍNIMO** entre o dominante do período e o do ciclo, e substitui `_compute_dominant_rgm_prefix` nos 6 pontos acima.
- **Por que o mínimo (e não só o do ciclo):** o mínimo só **afrouxa** a régua em relação ao comportamento anterior — nada que contava antes deixa de contar. Com o dominante do ciclo puro, um período histórico (ex.: 2025, prefixos 44) passaria a ser inteiramente descartado, porque a régua do ciclo atual (49) é mais alta. Casos: hoje (período=50, ciclo=49 → 49, conta 49 e 50 ✓); agosto cheio (49,49 → 49 ✓); período de 2025 (44,49 → 44, preserva o legado ✓); próximo ciclo (ciclo=50 → 49 antigo corretamente descartado ✓).
- **Cache:** resultado memoizado 300s em `_CRGM_CICLO_PFX_CACHE`, limpo junto com `clear_crgm_data_cache()` (upload/sync/CRUD de metas). `_CRGM_DATA_CACHE_VER` 6→7 para invalidar payloads antigos.
- **Conexão própria de propósito:** a consulta abre e fecha `_pg()` em vez de reaproveitar a `conn` do chamador — se falhasse numa conexão emprestada, a transação abortada derrubaria as queries seguintes do KPI/grids.
- **Fallback:** se a consulta do ciclo falhar ou não retornar nada, `_crgm_effective_dominant_prefix` cai no dominante do período (comportamento anterior, sem regressão).
- **Workaround imediato (sem código):** ampliar o filtro de data para o mês/ciclo faz o dominante do período voltar a 49. Resolve na hora, mas volta a quebrar quando os 50 ultrapassarem os 49 na janela larga.
- **Alternativas descartadas:** (a) marcar os 225 como "contar venda" em `comercial_rgm_outlier_contagem` — não escala, cresce todo dia; (b) outlier só se `prefixo < dominante - 1` — resolve a virada com 1 linha, mas enfraquece o filtro de forma permanente (com dominante 49, o 48 — ciclo antigo de verdade — passaria a contar); (c) fixar "aceita 49 e 50" no código — vira manutenção manual a cada virada de série.

### 2026-07-24 — Match/Merge: leads matriculados presos em Aceite (duplicata com gêmeo já em Venda Ganha); fechar a duplicata em vez de só pular
- **Modelo usado:** Opus 4.8 (principal). Diagnóstico + fix de regra, com aval do usuário ("apenas arruma a regra pra nunca mais deixar essas pessoas presas na atualização, os de hoje eu arrumo manualmente").
- **Sintoma:** todo dia sobram pessoas paradas em **Aceite** (ou outra fase ativa) que já matricularam e deveriam estar em Venda Ganha. Testado com a imagem do usuário: `17835279` (Juliana/Juh), `21648173` (Evellyn), `21652797` (Victor) — cada um com **RGM preenchido** e matrícula recente na base SIAA. (Outros da imagem — `21645053`/`21645871`, Aprovado sem matrícula — estão **corretos** em Aceite.)
- **Causa raiz:** cada preso tem um **segundo lead, em Venda Ganha (142), com o MESMO RGM** — o "gêmeo" foi criado pelo próprio pipeline (novo_matriculado/órfão) em vez de mover o lead existente. Isso aconteceu porque o match rodou contra um `kommo_sync` **defasado/zerado** durante o bloqueio 403 de 22–23/07 (tudo parecia "novo" → criou duplicata), somado a dado ruim na base (ex.: Evellyn matriculada com CPF inválido `00000000009`, nome "KAREN ROSA"). Com o gêmeo em 142, a regra anti-duplicidade do bloco **MATRICULADO D-1** (`if ganho_lids & rgm_lids: continue`) passava a **pular para sempre** o lead ativo — que ficava encalhado e reaparecia diariamente.
- **Modelo de atribuição da venda (confirmado no código):** a venda é contada **por RGM**; `_crgm_kommo_lookup_rgms` (`routes/comercial_rgm.py`) escolhe o responsável via `ORDER BY v.rgm, CASE WHEN status_id=142 THEN 0 ELSE 1 END, l.id DESC` — ou seja, **o lead em Venda Ganha vence** (mais recente se houver vários); leads em Aceite/outras fases **não** influenciam. Override seguro por RGM: tabela `comercial_rgm_conflito_resolucao (rgm→user_id)`, que sobrescreve a atribuição **sem tocar no Kommo** (sobrevive ao sync). Consequência-chave: **fechar a duplicata ativa NÃO muda quem leva a venda** (o 142 mantém); logo é seguro.
- **Decisão (fix de regra):** no bloco MATRICULADO D-1 de `gerar_acoes` (`match_merge_lib.py`), quando já existe lead 142 com o mesmo RGM entre os candidatos, em vez de só `continue`, o pipeline agora **gera `MOVER_PERDIDO`** para cada lead ativo do mesmo RGM (via `idx_rgm`) que esteja em pipeline permitido e **não** em 142/143 (e não deletado — passei a carregar `is_deleted` no `lead_pipe`). Fecham como loss reason **"Duplicado - Já Matriculado"** (mecanismo já existente). Não move nenhum lead ativo para 142 (evitaria 2 ganhos/atribuição dupla). Validado por simulação contra dados reais: Juliana→fecha `17835279` mantendo 142 `21653295`; Victor→fecha `21652797` (lixo do Admin Sistema) mantendo 142 `21640507` (Hugo).
- **Escopo/limites:** o gatilho é o bloco D-1, que varre matriculados dos **últimos 7 dias** — cobre a recorrência diária (toda matrícula nova é reconciliada dentro da janela). Encalhados com matrícula >7d o usuário limpa manualmente. A **atribuição** (o 142 é do consultor certo?) continua sendo decisão à parte: pipeline-junk (Origem=SIAA / Admin Sistema) fica com o 142; consultor-vs-consultor real → resolução manual via `comercial_rgm_conflito_resolucao`. Fechamento é reversível (lead vai pra Venda Perdida com motivo claro; override por RGM continua possível).
- **Prevenção de raiz (operacional):** rodar o match/merge só com `kommo_sync` **fresco** — isso evita a criação do gêmeo em 142 (com sync fresco o próprio D-1 **move** o lead do consultor para 142, creditando-o, em vez de criar um 142 novo do Admin Sistema).
- **Alternativas descartadas:** (a) mover a duplicata ativa para 142 — geraria 2 ganhos/duplo-crédito e poderia flipar a atribuição pro lead recém-movido; (b) só limpar os dados de hoje sem tocar na regra — repetiria amanhã (usuário pediu explicitamente a regra); (c) decidir automaticamente atribuição consultor-vs-consultor — arriscado, deixado para resolução manual.

### 2026-07-23 — Match/Merge NOVO: leads criados iam todos para "TI" após regeneração do bearer; fixar `responsible_user_id` = Admin Sistema
- **Modelo usado:** Opus 4.8 (principal). Diagnóstico + correção de dados no Kommo + fix de raiz, com aval do usuário ("arrume e me gere o local atualizado").
- **Sintoma:** ao executar os NOVO do Match/Merge (rodando localmente), os **38 leads criados hoje** (25 Indefinido→Processo Seletivo, 13 Aprovado→Aprovado/Reprovado) caíram **todos no usuário "TI" (id 13304804)**, em vez do padrão histórico. Etapas estavam corretas (por design: Indefinido→PS, Aprovado→AR, Matriculado→Venda Ganha); o erro era **só o responsável**.
- **Causa raiz:** o `create_lead` no bloco NOVO de `executar_acoes` (`match_merge_lib.py`) montava o payload **sem `responsible_user_id`**. O Kommo atribui lead criado por API ao **dono do token**. Ao gerar um **novo bearer** (pra contornar o bloqueio de IP 403 — ver entrada 22/07), o token passou a pertencer ao **TI**; antes era do **Admin Sistema (8261837)**. Comprovação histórica: leads `Origem=SIAA` (marca única dos NOVO) nos 45 dias anteriores eram ~100% **Admin Sistema** (ex.: 21/07=14, 15/07=11, 10/07=11, 06/07=21); **22/07 foi o único dia com TI=38**.
- **Correção de dados (Kommo, aplicada):** reatribuídos os **38 leads** de TI → **Admin Sistema (8261837)** via bulk `PATCH /api/v4/leads` (filtro: criados hoje + `responsible_user_id=13304804` + custom field `Origem=SIAA`, pra não pegar lead alheio). 0 erros; verificado ao vivo.
- **Fix de raiz (código):** nova constante `NOVO_RESPONSIBLE_USER_ID = int(os.getenv("KOMMO_NOVO_RESPONSIBLE_UID", "8261837"))` e o payload do NOVO passa a incluir `"responsible_user_id": NOVO_RESPONSIBLE_USER_ID`. Assim o responsável independe do dono do token (imune a nova regeneração de bearer). MATRICULADO/ATUALIZAR/RESTAURAR não mudam (agem em lead existente via PATCH, preservam o responsável atual). Override por env var se algum dia o padrão mudar.
- **Alternativas descartadas:** (a) distribuir os NOVO em round-robin entre consultores ativos — não é "como sempre foi" (o histórico mostra Admin Sistema, não distribuição); a distribuição real é externa (webhook n8n `edicao_distrib`); (b) regenerar o token pelo Admin Sistema — resolve sem código mas depende do IP do Admin passar e volta a quebrar se o token for trocado de novo; (c) só corrigir os dados sem o fix de código — repetiria no próximo run enquanto o token for do TI.

### 2026-07-22 — Sync Kommo travado em `failed`/`error`: bloqueio transitório (403 WAF) sem retry envenenava o run inteiro
- **Modelo usado:** Opus 4.8 (principal). Diagnóstico + fix imediato + hardening, com aval do usuário ("veja porque a sync está assim e ajustar... já possui acesso ao rep e ao banco").
- **Sintoma:** página "Status das Entidades" do Sync Kommo mostrando `users=error`, `pipelines=failed`, `custom_fields_leads=failed`, `leads=failed`, `contacts=failed`, só `custom_fields_contacts=completed`, com `Sync falhou (código 1)` e "Total de Leads no banco: 0" no log.
- **Diagnóstico:** o `sync_metadata` (PG `kommo_sync`, host `31.97.91.47`) mostrava o último avanço de cursor em **21/07 15:27** (todos `completed`), mas os status atuais estavam `failed`/`error` **sem** timestamp novo — ou seja, um run **posterior** falhou em `set_sync_status(...,'failed')` (que não mexe em `last_sync_at`) sem nunca chegar em `update_sync_metadata` (sucesso). A assinatura "todas as entidades caem de uma vez" + `custom_fields_contacts` ficar `completed` (porque `custom_fields_leads` falha **primeiro** e dá `raise`, abortando `sync_custom_fields` antes do bloco de contatos) prova que **todas as chamadas à API do Kommo falharam simultaneamente** naquele run. O `kommo_sync.log` local terminava em 13/07 → o run que falhou rodou **no servidor de produção** (mesmo PG remoto), não nesta máquina.
- **Causa raiz (código):** em `kommo_lib/api_client.py._request`, qualquer 4xx que não fosse 429/401 caía direto em `response.raise_for_status()` **sem retry**. O Kommo (WAF/nginx/limite de IP — mesmo cenário do bloqueio de 27/06 documentado abaixo) devolve **403** por alguns minutos e depois libera; sem retry, o bloqueio transitório derrubava TODA chamada de uma vez e deixava todas as entidades `failed`/`error` até alguém re-rodar manualmente (ficou ~20h travado; só `lead_responsible_history`, que é job in-process separado, rodou às 07:30 de 22/07).
- **Fix imediato:** rodei `python main.py` (delta) contra o PG remoto → 24 users, 5 pipelines, 122+5 custom fields, 3.527 leads, 999 contacts; todas as entidades voltaram a `completed`. Token/API validados (HTTP 200 ao vivo).
- **Hardening (durável):** `api_client._request` passa a tratar **403 como transitório** — backoff exponencial (`min(2**attempt,30)`) + retry, igual ao 5xx. Se persistir por todas as `max_retries` tentativas, ainda cai no `raise ConnectionError` final (não mascara bloqueio permanente). Não commitado (aguardando o usuário); precisa deploy no servidor de produção pra valer no sync agendado.
- **Observação de arquitetura:** o job agendado `_run_scheduled_sync` (a cada 5 min) roda `sync.py` (**DataCrazy** → DB `dcz_sync`), **não** o `kommo_lib/main.py`. O sync completo de entidades Kommo (users/pipelines/leads/contacts/custom_fields) é disparado pelo **botão manual** (`routes/kommo_sync.py::api_kommo_sync`). Por isso um run manual que falha fica preso até o próximo run manual — o retry de 403 reduz a chance de o run manual falhar por bloqueio transitório.
- **Alternativas descartadas:** (a) só re-rodar e não mexer no código — resolve agora mas repete no próximo bloqueio; (b) retry em 401 — inútil (token não muda no mesmo run); (c) agendar o `main.py` Kommo no scheduler — mudança estrutural maior, fora do escopo do pedido (deixado como sugestão).
- **Follow-up (mesmo dia) — o 403 é penalidade de IP, não taxa; incremental passa a ESPERAR a janela:** após deploy, o log de produção mostrou o 403 estalando **já na 1ª requisição** (`users`, tentativa 5/5) e o `pipelines` seguinte também 403. Como o 403 vem na primeira chamada (antes de qualquer rajada) e o IP residencial (meu run) passa 100%, a causa é **penalidade temporária de IP do Kommo/Cloudflare sobre o IP do servidor (datacenter)**, não excesso de requisições da própria incremental. O retry curto (5 tentativas ~31s) desistia antes da janela passar. **Ajuste (a pedido do usuário: "só esse ajuste, sem mexer no processo, e o erro não aparecer mais"):** `api_client._request` reescrito de `for range(max_retries)` para `while True` com **dois orçamentos separados** — `attempt` (429/5xx/conexão/timeout, limitado por `max_retries`) e **espera por TEMPO só para 403** (`_BLOCK_403_MAX_WAIT`, default 300s, env `KOMMO_403_MAX_WAIT_S`), respeitando `Retry-After`, backoff até 60s; 403 **não** consome o orçamento normal. Assim a incremental **aguarda a penalidade (minutos) passar e conclui**, em vez de falhar. Se persistir além do teto, ainda cai em `raise_for_status()` (não mascara bloqueio longo). Removido o dump verboso de diagnóstico do 403 (headers/corpo) — usuário não quis investigação, quis o fix. Validado: happy-path (`--only users`) e delta completo passam; nada mais mudou (mesmos endpoints/ordem/dados). Precisa **rebuild** no servidor. Se ainda assim persistir por >5min recorrente, aí é bloqueio sustentado de IP → whitelist do IP no Kommo ou egress por IP não-datacenter (fora do escopo de código).

### 2026-07-20 — Conversão rematrícula = 0: `master_key` NULL + categoria errada + captura parcial; correção + backfill DataCrazy
- **Modelo usado:** Opus 4.8 (principal). Correção de dados + backfill executados com aval do usuário ("arrumar urgentemente... atualize o que foi respondido hoje e dos outros dias").
- **Sintoma:** aba Conversão mostrava **Rematrícula 3.143 enviados / 0 respondidos / 0%**, enquanto Processos CAA mostrava retorno. Sem isso o time não tem controle da taxa de resposta nem de quais templates convertem.
- **Varredura (banco `disparos`):** em 10 dias houve só **183 disparos** `processos-caa` (106 únicos) mas **286 respostas** gravadas como `processos-caa` — impossível, logo as respostas de rematrícula (3.179 disparos em 20/07; 3.395 em 15/07) estavam caindo em CAA. Três defeitos somados no webhook n8n:
  1. **`master_key` vem NULL** na maioria das respostas (grava só `external_id`/`telefone`/`rgm`). O painel correlaciona resposta↔disparo por `master_key`+`category` — sem `master_key` a resposta **nunca conta**, mesmo com categoria certa. Esse é o motivo do 0 (a decisão 2026-07-15 só tratou categoria, não o `master_key`).
  2. **Categoria fixa `processos-caa`** (mesma raiz da entrada 2026-07-15).
  3. **Captura parcial (~5%)**: o webhook registra uma fração dos inbounds. Confirmado via DataCrazy (`GET /api/v1/conversations`, sort `-lastReceivedMessageDate`, `contact.externalId`=`datacrazy_lead_id`): disparo de 20/07 teve **177 respostas reais** (~5,6%), o webhook capturou só **8**.
- **Chave da reconstrução:** o disparo grava `master_key='RGM:'||rgm` e `datacrazy_lead_id`; a resposta tem `rgm` preenchido (234/270) e `datacrazy_lead_id` (244/270). Logo dá pra reconstruir `master_key='RGM:'||rgm` e derivar a categoria pelo disparo mais recente em 72h (match por `master_key` efetiva OU `datacrazy_lead_id`). **Telefone não casa** (resposta `5511…` 13 díg. vs disparo `11…` sem DDI).
- **Fase 1 — correção do que foi capturado (`activation_responses`, `received_at >= 2026-07-10`):** 50 linhas atualizadas (46 `processos-caa`→`rematricula`, 5→`financeiro`, 32 `master_key` preenchidos) + 1 duplicata removida (conflito com o unique `(external_id, category, dia)` — categoria-destino já existia no mesmo dia). Backup em `_backup_convfix_20260720_120412.csv`. Painel passou de 0 → 49 respostas rematrícula correlacionáveis (por dia do disparo: 20/07=8, 15/07=28, 08/07=3, 07/07=12).
- **Fase 2 — backfill das respostas REAIS via DataCrazy (só o que o webhook perdeu):** para os destinatários do disparo de 20/07, cruzou `datacrazy_lead_id`↔`contact.externalId`; responder = `lastReceivedMessageDate` entre o disparo e +72h. Inseriu **169 respostas** novas (dedup por `master_key`+`rematricula`+dia; as 8 já capturadas ficam), marcadas `origem_ativacao='datacrazy_backfill'`, `external_id='dcbf_'||convId`, `response_kind='message'`. Painel de 20/07 foi de 8 → **177** (~5,6%). Reversível: `DELETE FROM activation_responses WHERE origem_ativacao='datacrazy_backfill'`.
- **Limitação retroativa (dias antigos):** o DataCrazy `/conversations` só expõe o **último** inbound (`lastReceivedMessageDate`); dias após o disparo ele já foi sobrescrito por mensagens novas. Por isso 15/07 só pôde ficar com os 28 capturados pelo webhook (medir retroativo daria 10, subestimado). **Regra operacional:** rodar o backfill **no mesmo dia do disparo**.
- **Ferramenta durável:** `scripts/backfill_conversao_datacrazy.py` (dry-run por padrão; `--apply`, `--category=`, `--since=`, `--window=`). Rodar logo após cada disparo mantém o painel fiel. Reversível pela tag.
- **Correção de raiz (FORA deste repo, n8n):** o webhook precisa (a) **gravar o `master_key`** (`'RGM:'||rgm` ou resolver por `datacrazy_lead_id`), (b) **derivar a categoria** do disparo mais recente em 72h (parar de fixar `processos-caa` — ver spec 2026-07-15), e (c) **capturar todas as mensagens recebidas** (hoje perde ~95%). Enquanto não corrigido, a fonte de verdade é o DataCrazy `/conversations` via o script acima.
- **Alternativas descartadas:** (a) só re-etiquetar categoria (2026-07-15) — não resolve, o `master_key` NULL mantém o 0; (b) backfill retroativo de dias antigos via `/conversations` — impreciso (último inbound sobrescrito); (c) varrer `/messages` por conversa p/ recuperar dias antigos — 3k+ chamadas, custo alto, não feito.

### 2026-07-15 — Conversão (disparador): respostas de rematrícula/financeiro sendo gravadas como `processos-caa` (misatribuição no webhook n8n)
- **Modelo usado:** Opus 4.8 (principal). Correção de dados executada com aval do usuário ("realiza ambas").
- **Sintoma reportado:** disparo de rematrícula (3.395 envios em 15/07) aparecia com **0 respondidos / 0%** na aba Conversão, enquanto CAA mostrava retorno normal. O usuário insistiu que "só rematrícula não conta" — estava certo.
- **Causa raiz (banco `disparos`, mesmo host, DB `disparos`):** o webhook do n8n que grava `activation_responses` estava atribuindo a **categoria errada**. Respostas de quem recebeu **só** o disparo de rematrícula (ex.: `RGM:41145658`, `RGM:45086290` — sem nenhum disparo CAA) foram gravadas como `category='processos-caa'`. A aba Conversão correlaciona resposta↔disparo por `master_key`+`category` (decisão 2026-06-10); com a categoria errada, a resposta não casa com o disparo de rematrícula → rematrícula zera e **CAA infla** (44 respostas cruas em 6h vs 25 disparos). Quebra começou **~13/07**, quando a campanha de CAA entrou no ar (o fluxo de resposta do CAA no n8n virou "pega-tudo"). Antes disso, rematrícula era gravada correta (2.241 respostas históricas conferidas; ondas de 386 em 07/07, 845 em 23/06).
- **Diagnóstico quantitativo (respostas de hoje, regra "categoria = disparo mais recente antes da resposta, dentro de 72h"):** 22 respostas → 7 CAA corretas, **6 que eram rematrícula**, 1 financeiro, 9 sem disparo casável em 72h.
- **Correção de dados aplicada (parte 1):** re-etiquetadas **7 linhas** (`received_at >= 2026-07-13`) em `activation_responses` para a categoria do disparo mais recente antes da resposta (72h): 6→`rematricula`, 1→`financeiro`. Backup em `_backup_catfix_20260715_143713.csv` (id, external_id, master_key, cat_antiga, cat_nova, received_at). **0 conflitos** com o unique `(external_id, category, dia)`. Só toca linhas onde a categoria correta é determinável e diverge; as 9 "sem disparo em 72h" ficaram intactas. Escopo `>= 13/07` porque antes disso não havia misatribuição. Pós-fix: painel mostra rematrícula=6 respondidos, CAA=5 (correto).
- **Correção da raiz (parte 2 — FORA deste repo, no n8n):** o workflow de resposta do n8n deve **derivar a categoria dinamicamente** em vez de assumir CAA. Regra correta (mesma do painel):
  ```sql
  -- categoria = a do disparo mais recente da pessoa ANTES da resposta, dentro de 72h
  COALESCE(
    (SELECT d.category FROM activation_dispatch_events d
     WHERE d.master_key = :resp_master_key           -- 'RGM:<num>' do respondente
       AND d.created_at <= :resp_received_at
       AND d.created_at >= :resp_received_at - interval '72 hours'
     ORDER BY d.created_at DESC LIMIT 1),
    :fallback_atual)                                  -- só se não houver disparo casável
  ```
  Se o webhook não tiver o `master_key`, casar por `datacrazy_lead_id`/`telefone` contra `activation_dispatch_events`. O ponto central: **parar de gravar `processos-caa` fixo** — a categoria da resposta tem que vir do disparo que a originou. Caveat multi-campanha: pessoa com disparos de 2 categorias → vence o **mais recente antes da resposta** (idêntico à correlação do painel; ver 2026-06-08 sobre UNIQUE por `(external_id, category, dia)` permitir contar em N categorias quando há disparos pendentes distintos).
- **Blindagem opcional (parte 3 — repo externo `tool_whatsapp_alunos`, não feita):** o painel poderia ignorar `response.category` e derivar a categoria pelo disparo (via `master_key`) na hora de contar, ficando imune a erro do webhook. Não aplicada (repo externo, fora desta máquina). Reabrir se o n8n não for corrigido.
- **Alternativas descartadas:** (a) tratar como "timing/normal" — refutado pelos dados (respostas chegando e caindo em CAA); (b) corrigir só o painel sem tocar dados — não desfaz a inflação já gravada no CAA; (c) re-etiquetar todo o histórico — desnecessário (pré-13/07 estava correto) e arriscado para relatórios passados.
- **Follow-up (descoberta maior — o webhook captura só uma fração das respostas):** ao usuário reportar que "a fila cresceu bastante" e 6 estava baixo demais, cruzei os destinatários do disparo com a **API do DataCrazy** (`GET https://api.g1.datacrazy.io/api/v1/conversations`, sort `-lastReceivedMessageDate`, campos `contact.contactId`=telefone, `contact.externalId`=datacrazy_lead_id, `lastReceivedMessageDate`, `isPending`, `finished`). Resultado do disparo de 15/07 (~3,5h após): **~371–374 pessoas responderam (≈11% de 3.357)**, corroborado por 2 chaves independentes (datacrazy_id=371, telefone-8=335). Destes, 56 ainda `isPending` (na fila) e 251 `finished`. **Mas o `activation_responses` só tinha ~19 dessas 374** (≈5%). Conclusão: o problema principal **não** é só a categoria errada — o webhook do n8n **não registra a maioria das respostas** (grava só uma fração, e ainda por cima na categoria errada). Portanto **o painel de Conversão é não-confiável para volume de rematrícula**; a fonte de verdade é o DataCrazy (`/conversations`).
- **Implicação para o fix de raiz:** além de corrigir a categoria (parte 2 acima), o webhook precisa **capturar todas as mensagens recebidas** (hoje perde ~95%). Alternativa robusta de leitura: o painel/tool consultar o DataCrazy `/conversations` (cruzando `externalId`/telefone com os dispatches) em vez de depender só do `activation_responses`. Método de medição validado: contar conversas com `lastReceivedMessageDate >= início_do_disparo` cujo `contact.externalId ∈ datacrazy_lead_id dos dispatches` (ou telefone dos últimos 8 dígitos como corroboração).

### 2026-07-14 — Dashboard Comercial: ranking/KPIs alinham a Matrículas Oficiais (bypass ciclo_atual com datas + all_snapshots)
- **Modelo usado:** Composer/Auto + Strategist (diagnóstico); Executor (Sonnet 4.6) implementou.
- **Problema:** Rahi tinha 8 matrículas oficiais vs 6 no Dashboard Comercial (RGMs 49497464, 49504291 ausentes); "Consultar RGM" retornava "não encontrado na base" para alunos de ciclo ≠ ciclo_atual.
- **Causa raiz:**
  1. `_crgm_compute_kpis/_agentes/_grids` chamavam `_crgm_periodo_data` SEM `dt_ini/dt_fim` → forçava `ciclo IN ciclo_atual_comercial`; matrículas do dia com ciclo diferente somiam.
  2. `_build_agent_ranking_completa_vw` lia `comercial_rgm_atual` (view Postgres = EM CURSO + ciclo_atual) — mesmo gap.
  3. Snapshot: `_crgm_periodo_data` usava só o snapshot mais recente; Matrículas Oficiais (`_fetch_agent_matriculas` em `minha_performance.py`) usa TODOS snapshots `tipo='matriculados'` com `DISTINCT ON … ORDER BY s.id DESC`.
- **Decisão:**
  - Novo parâmetro `all_snapshots=False` em `_crgm_periodo_data`: quando `True`, usa `s.tipo = 'matriculados'` (todos os snapshots) em vez de só o mais recente, e adiciona `s.id DESC` no ORDER BY do DISTINCT ON.
  - Novo parâmetro `situacao_filter=None` em `_crgm_periodo_data`: quando fornecido, filtra situação na camada deduplicada.
  - Novo helper `_crgm_periodo_data_oficial(...)`: chama `_crgm_periodo_data(..., all_snapshots=True)`. Usado em todas as funções que devem bater com Matrículas Oficiais.
  - `_crgm_compute_kpis`, `_crgm_compute_agentes`, `_crgm_compute_grids`: substituem `_crgm_periodo_data(...)` por `_crgm_periodo_data_oficial(dt_ini=_pd_dt_ini, dt_fim=_pd_dt_fim, ...)` — bypass de ciclo_atual já existia quando datas são passadas.
  - `_build_agent_ranking_completa_vw`: substitui SELECT FROM `comercial_rgm_atual` por `_crgm_periodo_data_oficial(situacao_filter='EM CURSO')`; fix no bloco `supp_cw` para também remover `ciclo_atual_comercial` quando `dt_ini or dt_fim` (antes só removia quando `ciclo` manual).
  - `_crgm_dashboard_rgm_list`: substitui SELECT FROM `comercial_rgm_atual` por `_crgm_periodo_data_oficial(situacao_filter='EM CURSO')`.
  - `crgm_rgm_atribuicao`: adiciona fallback quando não encontrado na view — query DISTINCT ON em todos os snapshots matriculados para o RGM específico.
- **Escopo desta entrega:** só o painel Dashboard Comercial (`routes/comercial_rgm.py`). `minha_performance` (Matrículas Oficiais / ranking interno) e `supervisor_dashboard` **não** foram alterados.
- **View `comercial_rgm_atual` preservada:** intacta no banco — congelamento de ciclo depende dela. Apenas a camada Python do painel comercial parou de usá-la para períodos com datas.
- **Alternativas descartadas:** mudar a view; só avançar `ciclo_atual_comercial` como "fix"; forçar Matrículas Oficiais a usar a view; ampliar de cara para supervisor/MP.
- **Trade-off conhecido:** KPIs/ranking do painel comercial com filtro de data podem subir (convergência com Matrículas Oficiais — não é regressão, é correção). Sem datas (estado atual) segue com ciclo_atual via SQL.

### 2026-07-14 — Ranking Comercial: recuperar matrícula ativa que some do último relatório SIAA (janela ancorada no dia 01 da meta)
- **Modelo usado:** Opus 4.8 (principal). Decisão aprovada pelo usuário (opção 3 — janela de tolerância).
- **Problema:** consultor Rahi aparecia com **6** matrículas no Ranking do Dashboard Comercial (08/07) mas **8** na Minha Performance. Investigação: as duas telas usam fontes diferentes — o **Ranking** (`_build_agent_ranking_completa_vw` → view `comercial_rgm_atual`) lê **só o último snapshot SIAA**; a **Minha Performance** (`_fetch_agent_matriculas`) usa o **último status visto** de cada RGM em **qualquer** snapshot. Quando uma matrícula EM CURSO some do relatório SIAA mais recente sem virar cancelada (volatilidade do relatório — os 2 RGMs do Rahi, 49497464 e 49504291, estavam em relatórios de 10–13/07 e sumiram do de 14/07, mesmo com o relatório total *crescendo*), ela cai do ranking mas fica na Performance. Impacto geral no período: **~17 matrículas** de 8 consultores (Rahi, Gabriel Messias, Hugo, Beatriz, Juliana, Paloma, Kamilly, Claudia).
- **Decisão:** no bloco "supp" de `_build_agent_ranking_completa_vw`, **ancorar a janela de recuperação no início da meta (dia 01 do mês)** em vez de limitar a uploads feitos `<= dt_fim`. Ou seja: recupera RGMs que estiveram **EM CURSO em QUALQUER relatório enviado a partir do dia 01** (`s.uploaded_at::date >= meta_start`, `meta_start = (dt_ini or dt_fim)[:7]+'-01'`), com `data_matricula` dentro do período filtrado (`>= dt_ini AND <= dt_fim`), escopo/ciclo atuais, e que **não estejam no último relatório**. Cobre tanto **cancelamento-pós-meta** (regra que já existia por design: "EM CURSO durante a meta, cancelado depois = conta") quanto **sumiço por volatilidade do SIAA**.
- **Bug lateral corrigido (crítico):** o `_DM_EXPR` do bloco supp usava `E'^\\d{2}/\\d{2}/\\d{4}$'`. Em **E-string do Postgres, `\d` colapsa para `d`** (verificado: `'08/07/2026' ~ E'^\d{2}...'` → **FALSE**), então o filtro de data do supp **nunca casava datas dd/mm/yyyy** — a recuperação de cancelados-pós-meta estava **silenciosamente inoperante** em qualquer view com filtro de data. Trocado para classe `[0-9]` em string normal (padrão que `_crgm_periodo_data` já usava). *(Bug análogo latente na regex de polo do supp `E'^\\d+\\s*[-–]\\s*'` — só afeta quando há filtro por polo; NÃO corrigido nesta entrega, anotado para depois.)*
- **Escopo:** aplicado **apenas ao Ranking por consultor** (view que define crédito/pagamento). O **KPI-topo "vendas"** e o heatmap de KPIs (`_crgm_compute_kpis` / `_crgm_periodo_data`) continuam lendo só o último snapshot — podem ficar alguns poucos abaixo da soma do ranking. Alinhar o KPI exigiria mexer em `_crgm_periodo_data` (usado também em comparativos 6m/1a e no contexto de outlier) e no tratamento sem-data; deixado como decisão separada a pedir aval.
- **Guarda:** o bloco só roda quando `dt_fim` está setado (view com período/filtro de data). A view padrão do dashboard manda o período da meta, então cobre o caso; view "sem data nenhuma" não recupera (comportamento pré-existente).
- **Fix follow-up (grid / cross-filter por dia):** a 1ª entrega só somava o RGM recuperado em `rgm_nome` (→ `matriculas_periodo`), mas **não** em `rgm_date_map`. O `matriculas_grid` (RGM→data, `if not dt_str: continue`) descartava os recuperados, e o **cross-filter por dia do front** (`_crgmCrossFilter.date`, filtragem client-side sobre `matriculas_grid`) **não os contava** — por isso o ranking do período mostrava 8, mas ao filtrar o dia 08/07 voltava a 6. Correção: a query supp passou a trazer também `{_DM_EXPR} AS dm` e o loop popula `rgm_date_map[n]` com a data de matrícula do recuperado. Validado: grid do Rahi em 08/07 = **8** (antes 6). O comentário antigo em `matriculas_grid` ("suplementares não têm data rastreada… diferença marginal") ficou desatualizado e foi corrigido.
- **Fix follow-up 2 (conflito com o dedup de PÓS multi-ciclo):** após consertar o regex, a recuperação passou a trazer **79 RGMs** no período 01–14/07 — **65 concentrados no dia 06/07**, sendo **64 PÓS**. Investigação: esses 64 estão **presentes e EM CURSO no último relatório (snapshot 188), mas com ciclo `2026/1`** (o **dedup de PÓS multi-ciclo** de 07/07 os rebaixou para o ciclo antigo). Como a supp varre uploads desde o dia 01, ela pegava a **linha 2026/2 antiga** desses alunos e os **puxava de volta para 2026/2**, desfazendo o dedup (as duas features brigavam). Decisão do usuário: **respeitar o dedup**. Correção: a supp passou a excluir qualquer RGM que esteja **EM CURSO no último relatório em QUALQUER ciclo** (subquery `NOT IN` sobre o último snapshot). Assim recupera só **sumiço real** (ausente do último relatório, ex. Rahi) e **cancelado-pós-meta** (presente mas não-EM CURSO). Resultado: recuperados **79 → 15**; Rahi 08/07 mantém **8**; os 64 pós ficam em 2026/1 (como o dedup definiu).
- **Alternativas descartadas:** (1) *não mexer* — some do ranking, prejudica pagamento do consultor mesmo com matrícula ativa; (2) *alinhar o ranking à lógica last-seen da Performance* — passaria a contar matrícula que saiu do SIAA de verdade sem confirmar cancelamento; (3-escolhida) *janela de tolerância ancorada no dia 01* — recupera sumiços do ciclo/meta corrente sem puxar histórico antigo (o filtro de `data_matricula` no período + ciclo atual delimita).

### 2026-07-07 — Editar consultores no Dashboard Comercial (renomear / ocultar / excluir → Admin Sistema)
- **Modelo usado:** Opus 4.8 (principal). Decisão aprovada pelo usuário (escopo dashboard-only; capacidades renomear + ocultar + excluir).
- **Problema/pedido:** botão para gerenciar os consultores (agentes) no header do Dashboard Comercial. Ao **excluir** um consultor, os **leads/matrículas dele devem passar a contar para o "Admin Sistema"** (kommo_user_id **8261837**, `adm@eduit.com.br`, já com ~220k leads).
- **Restrição arquitetural central:** o sistema é **espelho do Kommo**. `leads.responsible_user_id` é puxado do Kommo pelo sync (Sync Kommo + delta a cada 10 min). Reatribuir **só no banco local seria desfeito** no próximo sync; reatribuir **no Kommo via API** é pesado (ex.: Kamilly ~24k leads = milhares de PATCH) e mexe na produção, e o Kommo **não permite deletar usuário via API**. Por isso o usuário optou por **override no nível do dashboard** (mesma filosofia de `comercial_rgm_conflito_resolucao`), que **não briga com o sync** e é reversível.
- **Decisão:** nova tabela **`comercial_consultor_ajuste`** (banco principal `dcz_sync`): `kommo_user_id PK`, `display_name` (renomear só na exibição), `hidden BOOL` (some do ranking/filtro AGENTE), `reassign_to INT` (excluído → destino da reatribuição = Admin Sistema), `updated_at/by`. Criada no ensure-schema de `routes/comercial_rgm.py` (junto de conflito/outlier).
- **Helpers** (`routes/comercial_rgm.py`): `_admin_sistema_uid()` (resolve por `name ILIKE 'admin sistema'` em `kommo_sync.users`, fallback 8261837), `_load_consultor_ajustes()` (cacheado por request via `flask.g`), `_consultor_reassign_map()`, `_consultor_hidden_uids()`, `_apply_reassign_to_rgm_map()`.
- **Pontos de integração (reatribuição = remap de `rgm_to_uid` + merge de `crm_stats`):**
  - Ranking `_build_agent_ranking_completa_vw`: remap após conflito override; merge das stats de CRM do excluído no destino; drop de ocultos/excluídos de `uids_real`.
  - `crgm_agente_detalhe` e `_crgm_kommo_lookup_rgms` (fora do padrão/evasão): remap + renomeação em `uid_to_nome`.
  - `_fetch_kommo_user_names`: sobrepõe `display_name` (renomeação propaga em todo lugar que resolve nome).
  - `/api/comercial-rgm/filters`: renomeia e remove ocultos/excluídos do dropdown AGENTE.
  - `routes/minha_performance.py` `_get_rgm_to_uid_map`: novo `_load_consultor_reassign()` aplica o remap → Minha Performance fica consistente com o ranking do Comercial (leads do excluído aparecem no Admin Sistema).
- **Endpoints (admin-only, `session.role == 'admin'`):** `GET /api/comercial-rgm/consultores` (lista de `kommo_sync.users` + contagem de leads + ajuste), `POST /api/comercial-rgm/consultores/<uid>` (upsert estado completo `{display_name, hidden, excluir}`; `excluir=true` seta `reassign_to=admin` e `hidden=true`; bloqueia excluir o próprio Admin Sistema), `DELETE /api/comercial-rgm/consultores/<uid>` (restaura ao padrão).
- **UI:** botão "Editar consultores" no header (após "Sync Agentes", `_comercial_rgm.html`); modal em `templates/index.html` (`crgm-consultores-modal`, z-[9999]) com busca, input de nome inline, toggle ocultar, excluir/restaurar; JS em `static/js/comercial_rgm.js` (`crgmAbrirConsultores` etc.). Ao fechar com alterações, recarrega filtros + ranking.
- **Efeito colateral aceito:** "ocultar" (sem reatribuir) tira o consultor da lista mas mantém a atribuição dos leads a ele — os números dele somem da visão, sem irem para ninguém. "Excluir" é o caminho para transferir a contagem ao Admin Sistema. Ambos são reversíveis e não tocam o Kommo.
- **Alternativas descartadas:** reatribuir no Kommo via API (pesado, irreversível, mexe na produção, e não deleta usuário); reatribuir só em `kommo_sync.leads` (desfeito pelo sync); reaproveitar `comercial_rgm_conflito_resolucao` (é por RGM, não por consultor — não cobre renomear/ocultar nem reatribuição em massa por agente).

### 2026-07-07 — Upload matriculados: dedup de PÓS com múltiplos ciclos (mantém o mais antigo)
- **Modelo usado:** Opus 4.8 (principal). Implementação direta após validação nos dados.
- **Problema:** no relatório "Relação de matriculados por polo", alunos de **pós-graduação** de um ciclo anterior (ex.: `2026/1`) reaparecem também com o ciclo do período atual (ex.: `2026/2`) — **mesmo RGM, 2 linhas, ciclos diferentes, ambas EM CURSO**. Como a view `comercial_rgm_atual` filtra `ciclo = ciclo_atual` (2026/2), esses alunos entram na base do ciclo corrente com **RGM de prefixo antigo** (< 49 dominante) e poluem o painel "Fora do padrão RGM" do Dashboard Comercial (68 casos observados; 59/60 vinham dessa duplicação).
- **Decisão:** dedup na **ingestão** (`_persist_snapshot_entries` em `routes/upload.py`, só para `tipo='matriculados'`, via `_dedup_pos_matriculados_por_ciclo`). Quando o mesmo RGM **de pós** aparece com **>1 ciclo distinto**, mantém **apenas 1 linha — a do ciclo mais antigo e (desempate) data de matrícula mais antiga** — e descarta as demais. Só atua em pós (detecção nivel/negocio/curso, mesma regra da view) e só quando há ciclos diferentes; grad e linhas de ciclo único não são tocadas.
- **Validação (snapshot 182):** 1.526 grupos pós multi-ciclo; **100% das linhas mantidas ficam EM CURSO** (0 casos de risco em que a linha mantida teria situação pior que a removida); 0 RGM pós com >1 ciclo após o dedup. Remove ~1.526 linhas duplicadas do relatório (o painel só exibia o subconjunto EM CURSO+contável, por isso mostrava só 68).
- **Escopo/efeito:** vale para **novos uploads** (o usuário re-sobe o arquivo). Esses alunos passam a contar em 2026/1 (ciclo real) e somem da base 2026/2 → limpam o painel "Fora do padrão". Impacto colateral: Dashboard Acadêmico passa a contá-los em 2026/1 (correto, são alunos do ciclo anterior).
- **Alternativas descartadas:** dedup no read/view (não casa com o fluxo "re-subir arquivo" pedido; espalha a regra); manter a linha por situação/"mais vivo" em vez de ciclo (o dado mostrou que ambas as linhas são EM CURSO, então ciclo-primário é seguro); restringir a prefixo antigo (menos geral que a regra pedida e deixaria casos de fora).

### 2026-07-07 — Dist. Comercial: botão TURNO DIA/NOITE respeita snapshot anterior (comportamento esperto)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta após aprovação da opção "esperto".
- **Contexto:** O botão `TURNO NOITE/DIA` na UI forçava **TODOS** os consultores do turno alvo pra `ATIVO`, ignorando quem estava `INATIVO` por folga/férias. O gestor precisava lembrar de ajustar manualmente antes de SALVAR — se esquecesse, ativava alguém de férias.
- **Decisão:** `dcAplicarTurno(turnoAlvo)` no `static/js/dist_comercial.js` passa a buscar o snapshot do turno alvo (`GET /api/dist-comercial/snapshot`) **antes** de calcular o preview. Comportamento:
  - **Se snapshot existe:** turno alvo recebe status do snapshot (ATIVO/INATIVO). Turno oposto → INATIVO. Consultores no turno alvo mas fora do snapshot (novos) → ATIVO por default.
  - **Se snapshot não existe (primeira aplicação):** comportamento bruto anterior — todos do turno alvo ficam ATIVO.
- **UX:** modal de confirmação mostra explicitamente qual dos dois caminhos vai executar ("respeitando snapshot anterior" vs "primeira aplicação").
- **Backend inalterado:** endpoint `/apply/<turno>` do job automático continua com a lógica original (`_compute_target_statuses`) que já respeitava o snapshot desde o início. Essa mudança alinha a UI manual à mesma semântica que a regra automática já usava.
- **Trade-off:** um round-trip HTTP a cada clique de TURNO DIA/NOITE (~200ms). Aceitável — é gesto manual, não critical path.
- **Alternativas descartadas:**
  - **Botão só inativa o turno oposto, não toca no alvo:** UX confusa ("por que clicar em TURNO DIA se ele não ativa ninguém?").
  - **Manter bruto e treinar gestor:** o requisito explícito foi "não ativar todos" — vale mais gastar o round-trip que apostar em disciplina operacional.
  - **Cachear snapshot no `dcState` e evitar o fetch:** cache fica stale (outro gestor pode ter clicado limpar snapshot em outra aba). Fetch on-demand é mais seguro.

### 2026-07-07 — Dist. Comercial: regras de turno vira modelo de JANELA (revisa entrada abaixo)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta após aprovação (usuário escolheu "modelo de janela").
- **Contexto:** A entrada abaixo (mesmo dia, mais cedo) implementou regras como `{hora, turno_alvo}` — cada regra dispara UMA vez ao chegar naquele horário. Pra ter "noite ativa das 17:00 às 22:00 + dia o resto", o gestor precisava criar DUAS regras separadas (17:00→NOITE e 22:00→DIA) e mentalmente entender que uma "cancela" a outra. UX confusa e pouco explícita sobre o efeito operacional.
- **Decisão:** Trocar o modelo pra **janela horária**. Cada regra descreve uma janela inteira `{hora_inicio, hora_fim, turno_alvo}`. Semântica: `NOITE das 17:00 às 22:00` significa "aplica Modo NOITE às 17:00; aplica Modo DIA (turno oposto) às 22:00". UMA regra = DOIS gatilhos por dia.
- **Schema (migration idempotente em `_ensure_dist_comercial_schedule_tables`):**
  - `dist_comercial_schedule.hora` → **removido**; substituído por `hora_inicio TIME NOT NULL` + `hora_fim TIME NOT NULL`.
  - `dist_comercial_schedule.last_run_date` → **removido**; substituído por `last_run_inicio_date DATE` + `last_run_fim_date DATE` (dedup independente por gatilho).
  - Bloco `DO $$ ... $$` no CREATE detecta versão anterior (col `hora` existe) e migra: renomeia `hora`→`hora_inicio`, deriva `hora_fim = hora + 5h` como valor padrão de migração, dropa colunas antigas. Idempotente.
  - Tabela tinha 0 regras no momento da migração — nenhuma perda de dados. Se em produção houver regras existentes, o fallback `+5h` é seguro (o gestor pode ajustar depois).
- **Job APScheduler `_run_scheduled_apply` refatorado:**
  - A cada minuto varre regras `enabled = TRUE`.
  - Pra cada regra monta lista de gatilhos pendentes:
    - Se `now >= hora_inicio` AND `last_run_inicio_date != today` → `(rule_id, 'inicio', turno_alvo)`.
    - Se `now >= hora_fim` AND `last_run_fim_date != today` → `(rule_id, 'fim', oposto)` onde `oposto = 'noite' se turno_alvo=='dia' else 'dia'`.
  - Executa cada gatilho pelo `_apply_turno` normal e marca a coluna correspondente. Concorrência protegida pelo mesmo `_apply_lock` (sem mudança).
  - Grace: se o servidor estava parado no minuto exato, o gatilho ainda dispara no próximo tick (dedup só impede repetir no mesmo dia).
- **UI redesenhada (`dist_comercial.js` + CSS em `_dist_comercial.html`):**
  - Regra vira **card** com badge do turno (NOITE=azul #4c6ef5, DIA=laranja #f59e0b), inputs `hora_inicio`/`hora_fim`, select de turno, toggle enabled, botão remover.
  - **Timeline visual 24h** por regra: barra colorida mostrando o segmento da janela alvo vs oposto; marcadores 00h/06h/12h/18h/24h; indicador vermelho na hora atual. Cobre cross-midnight (ex: 22:00 às 06:00 pinta 2 segmentos).
  - Texto explicativo abaixo da timeline: "Das X às Y: aplica Modo NOITE (DIA inativo, NOITE conforme snapshot). Às Y: volta pro Modo DIA (NOITE inativo, DIA conforme snapshot)".
  - `dcAdicionarRegra` pede turno → hora_inicio → hora_fim (com defaults inteligentes: NOITE = 17:00-22:00, DIA = 07:00-17:00).
- **Endpoints:** `POST /rules` e `PATCH /rules/<id>` aceitam `hora_inicio` + `hora_fim` (era `hora`). Validação: `hora_inicio != hora_fim`, ambas HH:MM válidas 00:00-23:59. `GET /rules` retorna o novo formato.
- **Compatibilidade:** front antigo (usando `hora` no body) quebraria — não é problema porque só o próprio `dist_comercial.js` chamava e foi atualizado junto. Backend não aceita mais o campo `hora`.
- **Alternativas descartadas:**
  - **Manter modelo antigo (2 regras) + melhorar preview visual:** simples de fazer mas continua com a fricção do gestor precisar criar 2 regras e pensar no "complemento". Descartado porque o usuário disse explicitamente "precisa estar claro visualmente".
  - **UMA regra com N janelas (array de intervalos):** flexível pra futuros casos como "manhã + noite, tarde livre", mas overkill agora — se surgir, criar múltiplas regras cobre o mesmo caso.
  - **Suportar `hora` legado no backend + auto-derivar `hora_fim`:** compat mais robusta, mas o front foi migrado junto e não há callers externos. Custo sem valor.
- **Trade-off conhecido:** múltiplas regras podem definir janelas conflitantes (ex: NOITE 17-22 + DIA 15-20 se sobrepõem). O último gatilho a disparar ganha (comportamento consistente: aplica o Modo X, que sobrescreve o anterior). Aceitável — é responsabilidade do gestor não configurar janelas conflitantes; a timeline visual ajuda a evitar isso.

### 2026-07-07 — Dist. Comercial: regras automáticas de troca de turno (Dia/Noite) com snapshot
- **Modelo usado:** Opus 4.7 (principal). Implementação direta após aprovação das decisões críticas (execução no backend, escopo global, snapshot no clique manual, múltiplas regras).
- **Problema:** Operação alterna entre turnos (dia/noite) todo dia. Ativar/inativar consultores manualmente 2x ao dia é operacional e sujeito a esquecimento. Regra automática precisa **respeitar quem estava ativo da última vez** — não pode ativar todos do noturno, porque nem todos trabalham todo dia (folga, férias, etc.).
- **Decisão:** Módulo aditivo com 4 tabelas novas + blueprint Flask + job APScheduler:
  - **`dist_comercial_schedule(id, hora, turno_alvo, enabled, last_run_date, last_run_at, last_run_result)`** — regras `{HH:MM, dia|noite}`. Múltiplas permitidas (ex: 07:00→DIA e 20:00→NOITE). `last_run_date` faz dedupe (não dispara 2x no mesmo dia).
  - **`dist_comercial_turno_map(id_lead PK, turno)`** — mapa global promovido do localStorage anterior. Todos os gestores compartilham a mesma divisão. Frontend faz PUT do mapa completo a cada toggle.
  - **`dist_comercial_snapshot(turno PK, payload JSONB, taken_at, taken_by)`** — payload `{id_lead: 'ATIVO'|'INATIVO'}` dos consultores do turno alvo, capturado no clique manual dos botões TURNO DIA/NOITE + SALVAR. É o "quem estava ativo da última vez".
  - **`dist_comercial_apply_log`** — histórico imutável de disparos (manual/auto) pra auditoria.
- **Algoritmo `_apply_turno(turno_alvo)`:**
  1. Se `snapshot[turno_alvo]` não existe → **aborta** com erro claro. Isso protege contra ativar/inativar tudo por acidente na primeira execução.
  2. Consultores com `turno_map == outro_turno` → força **INATIVO** (independente do status atual).
  3. Consultores com `turno_map == turno_alvo` → aplica **status do snapshot** (preserva ATIVO/INATIVO da última aplicação).
  4. Consultores fora do `turno_map` → **não toca** (segurança: quem não foi categorizado não é modificado).
  5. Chama `POST /webhook/edicao_distrib` (n8n) — mesma rota que o botão SALVAR usa. Único ponto de contato com o CRM.
- **Execução:** APScheduler roda `_run_scheduled_apply` a cada 1 min, busca regras `enabled AND hora <= now.time AND (last_run_date IS NULL OR last_run_date < today)`. Concorrência protegida por `_apply_lock` (threading.Lock) — impossível 2 disparos paralelos.
- **UI:** botão novo **⚙ REGRAS** no header abre modal com:
  - Cards de snapshot (dia/noite): mostra timestamp, contagem ATIVO/INATIVO, quem tirou, botão limpar. **Estado vazio destacado em vermelho** — deixa óbvio que a regra não vai rodar sem snapshot.
  - Lista de regras editável inline (horário + turno + enable/disable + delete).
  - Histórico das últimas 20 execuções em `<details>` colapsável.
- **Endpoints (todos com gate `dist_comercial` server-side, admin passa direto):**
  - `GET/POST/PATCH/DELETE /api/dist-comercial/rules[/<id>]`
  - `GET/PUT /api/dist-comercial/turno-map`
  - `GET/POST/DELETE /api/dist-comercial/snapshot[/<turno>]`
  - `POST /api/dist-comercial/apply/<turno>` (dispara manualmente; útil pra debug)
  - `GET /api/dist-comercial/apply-log?limit=N`
- **Alternativas descartadas:**
  - **Frontend com setInterval + localStorage:** só roda com aba aberta. Basta o gestor fechar o navegador antes do horário pra operação inteira ir pro turno errado a noite toda. Descartado pelo requisito "cautela e atenção nos detalhes".
  - **Snapshot no primeiro disparo automático (auto-capture):** menos controle explícito, mais mágico. O usuário escolheu "no clique manual" — o gesto de aplicar TURNO NOITE + SALVAR já é a intenção clara de "este é o padrão do turno".
  - **Snapshot = estado atual do CRM lido no momento do disparo:** eliminaria a necessidade da tabela snapshot, mas perderia a semântica "última aplicação manual" (o estado atual pode ter sido tocado durante o dia por outros motivos).
  - **Uma regra global por turno (Dia/Noite) em vez de N regras:** limitaria futuros casos como "domingo aplica turno diferente". Múltiplas regras cobre com o mesmo custo.
  - **Escopo por usuário:** fragmentaria a operação. Global é a fonte única.
- **Compatibilidade:** aditivo puro. Se o módulo for removido, basta desregistrar o blueprint + o job + `DROP TABLE dist_comercial_*`. Painel principal continua funcionando 100% (webhooks n8n de load/save/create não mudaram).
- **Trade-off conhecido:** o `turno_map` global significa que se dois gestores discordarem sobre quem é dia/noite, o último a mover ganha. Aceitável — é uma escala operacional, deveria ter consenso.
- **Migração transparente do localStorage:** ao abrir a página pela primeira vez após deploy, o `loadDistComercial` chama `GET /turno-map`, que vem vazio → todos aparecem no Dia. Se o gestor tinha divisão salva no localStorage antigo (`dist_comercial_turno_noite_v1`), essa chave fica órfã (não é lida). Se ele quiser recuperar, precisa remover manualmente da UI (mover pra noite novamente). Custo aceitável — divisão nova é global e a antiga era per-browser.

### 2026-07-07 — Rate limit Kommo: throttle + mutex + escalonamento (root cause do bloqueio 27/06 03:00)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta após aprovação.
- **Problema:** Kommo bloqueou a conta em 27/06/2026 03:00 AM por passar de 7 req/s. Auditoria revelou 4 fontes de request paralelas disparando simultaneamente no minuto :00 de cada hora — no 03:00 é pior porque `responsible_history_daily` (03:00) coincide com `sync_delta_interval` (:00,:05,...), `funnel_cache_warm` (:00,:05,...) e `aceite_reconcile` (:00,:10,...). Sem mutex compartilhado nem throttle uniforme, o pico agregado chegava a 15–30 rps.
- **Hotspots identificados (rps sem freio antes da correção):**
  - `_count_leads_in_stage` (funnel warm): `sleep(0.08)` = ~12 rps máx.
  - `_count_new_leads_between` (novos/dia): `sleep(0.05)` = ~20 rps máx.
  - `reconcile_aceite_leads` paginação: `sleep(0.05)` = ~20 rps máx.
  - `reconcile_aceite_leads` GET individual stale: `sleep(0.05)` = ~20 rps máx.
  - `_sync_responsible_history` paginação `/events`: **zero sleep** — 5–10 rps sustentado.
  - `_fetch_leads_em_atendimento` (leads_parados): `sleep(0.05)`.
  - `_fetch_funnel_live` (fallback): `sleep(0.05)`.
  - `kommo_lib/api_client.py` (subprocess sync): **já tinha** `RateLimiter(120, 60)` = ~1,8 rps. Único que estava OK, isolado.
- **Decisão em 3 camadas (aditivas, sem mudança de schema):**
  1. **Camada 1 — throttle uniforme:** todos os loops que usam `_kommo_get` (routes/kommo_sync.py) passam a esperar `_KOMMO_BG_PAGE_SLEEP = 0.20s` entre páginas (env var `KOMMO_BG_PAGE_SLEEP` sobrescreve). Cap teórico por loop: ~5 rps. `_sync_responsible_history` ganha o sleep que **não tinha antes**.
  2. **Camada 2 — mutex global background:** novo `_kommo_api_bg_lock = threading.Lock()` em `routes/kommo_sync.py`. Adquirido em `_warm_funnel_cache_sync` (timeout 300s), `reconcile_aceite_leads` (timeout 300s), `_sync_responsible_history` (timeout 600s). Se timeout, pula silenciosamente. **Sync via `kommo_lib/main.py` fica FORA do lock** — tem seu próprio rate limiter (1,8 rps) e é o único caminho oficial de sync massivo; misturar no lock atrasaria demais o delta a cada 5min. Endpoints admin (`/api/kommo/reconcile-aceites`, `/api/kommo/sync-responsible-history`) também passam pelo lock (bloqueiam o worker HTTP até a vez, aceitável em admin trigger).
  3. **Camada 3 — escalonar cron:**
     - `sync_delta_interval`: mantido em `:00, :05, :10, ...` (5 min).
     - `funnel_cache_warm`: mudou de `IntervalTrigger(minutes=5)` (que pegava :00, :05, :10) para `CronTrigger(minute="2,7,12,17,22,27,32,37,42,47,52,57")` — offset +2 min.
     - `aceite_reconcile`: quando `ACEITE_RECONCILE_INTERVAL=10` (default), passa a usar `CronTrigger(minute="3,13,23,33,43,53")` — offset +3 min. Env var custom volta pro IntervalTrigger antigo (compat).
     - `responsible_history_daily`: movido de **03:00 → 04:30 BRT** (fora do horário nobre de sync/warm/reconcile).
- **Cap teórico pós-fix:**
  - 1 job background × 5 rps (throttle 0,2s) + sync kommo_lib 1,8 rps + endpoints ad-hoc = **~7 rps de teto real, exatamente no limite** do que Kommo tolera. Bursts virtualmente impossíveis (mutex garante 1 background por vez; escalonamento espalha os minutos).
- **Compatibilidade:**
  - **Latência aceitável:** aceite reconcile ~30s → pode ir a ~2 min no pior caso (500 stale × 0,2s + paginação). Roda a cada 10 min, sem impacto operacional. Funnel warm em background continua não afetando UX (endpoint sempre responde do cache 5 min TTL).
  - **Reversível:** git revert. Nenhum schema mudou, nenhum endpoint quebrou. Env var `KOMMO_BG_PAGE_SLEEP=0.05` volta o comportamento antigo se algum dia precisar.
  - **Sync manual do painel** (`/api/kommo/sync`) e **match/merge pipeline** (`match_merge_lib.KommoAPI(rate_per_sec=5)`) já tinham throttle próprio, não foram alterados.
- **Alternativas descartadas:**
  - **Rate limiter global em `_kommo_get`** (token bucket compartilhado): arquiteturalmente mais limpo, mas exige refatorar 6+ chamadores diferentes. Trade-off ruim vs sleep uniforme, que resolve o problema imediato com risco mínimo. Reabrir se voltar a saturar.
  - **Cancelar `responsible_history_daily`:** perde histórico usado em auditoria/dashboard. Não vale.
  - **Só serializar via `max_instances=1`:** já estava setado em cada job, mas não evita colisão entre jobs *diferentes*. Precisava do mutex compartilhado.
  - **`kommo_lib` sync entrar no mutex:** atrasaria o delta a cada 5min, e ele já tem rate limiter próprio (1,8 rps). Não vale.
- **Env vars novas:** `KOMMO_BG_PAGE_SLEEP` (default 0.20, segundos entre páginas em background). `ACEITE_RECONCILE_INTERVAL` continua respeitado; `10` ativa o cron escalonado, qualquer outro valor volta ao IntervalTrigger.
- **Arquivos alterados:**
  - `routes/kommo_sync.py` — throttle uniforme + `_kommo_api_bg_lock` + wrap `_sync_responsible_history` → `_sync_responsible_history_impl` + cron escalonado no `register_funnel_cache_job`.
  - `routes/config.py` — `register_aceite_reconcile` com CronTrigger escalonado quando intervalo=10 + `register_responsible_history_job` movido 03:00 → 04:30.
  - `routes/leads_parados.py` — sleep entre páginas 0,05 → 0,20.

### 2026-07-02 — Premiações Internas: colaboradores vinculados a `app_users` (Opção A — `categoria` como cargo sugerido)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta após aprovação da Opção A pelo usuário.
- **Problema:** o campo "Nome" do colaborador era texto livre — o gestor precisava digitar manualmente, sem garantir que fosse um usuário real do sistema, e sem forma de distinguir homônimos.
- **Decisão:** trocar por combobox HTML nativo (`<input list="...">` + `<datalist>`) ligado a `app_users`. Ao selecionar um usuário:
  - Nome ← `username`.
  - Email ← `email_cruzeiro` (exibido abaixo do nome no card; serve pra distinguir homônimos).
  - Cargo ← pré-preenche com `categoria` do user; **campo continua editável** para o gestor refinar (ex: "Comercial" → "Consultor Sênior").
  - Setor ← herda do lote (padrão já existente).
- **Schema (migration idempotente em `_ensure_premiacao_interna_tables`):**
  - `premiacao_interna_colaborador.app_user_id INTEGER REFERENCES app_users(id) ON DELETE SET NULL` — FK nullable pra rastreabilidade em relatórios/folha, `SET NULL` preserva o lote quando o user é deletado.
  - `premiacao_interna_colaborador.email TEXT` — snapshot do email no momento da premiação (idem: sobrevive à exclusão do user).
  - `CREATE INDEX idx_pic_user` para lookups reversos "premiações de fulano".
- **Novo endpoint:** `GET /api/premiacoes-internas/usuarios-disponiveis` — retorna `[{id, username, email, categoria}]` ordenado alfabeticamente. Gate `_has_any_permission([PAGE_GESTOR, PAGE_APROVADOR])` (aprovador também precisa ler pra futuros filtros por consultor).
- **Validação server-side:** payload aceita `app_user_id` opcional; se vier, valida FK no `app_users` (retorna 400 se não existir) e usa dados do banco como fonte canônica pra nome/email (evita divergência do que a UI mandou vs realidade do banco).
- **Escolha da Opção A vs B/C:**
  - **A (usar `categoria` como cargo, editável):** ✅ escolhida — zero migração de dados; `categoria` já está preenchida em 90%+ dos users; cargo permanece editável então quando "Comercial" é vago demais, o gestor refina.
  - **B (nova coluna `cargo` em `app_users` + UI na Config):** descartada — exige preencher retroativamente todos os users e adicionar UI de edição na tela Config; overhead grande pra valor marginal (o cargo do colaborador na premiação vale como snapshot pontual, não como registro canônico da vida do funcionário).
  - **C (cargo 100% manual):** descartada — o pedido explícito foi "puxar o cargo automático quando possível".
- **Escolha combobox `<datalist>` vs autocomplete lib (Select2/Choices.js):** `<datalist>` nativo é suficiente pra até ~500 usuários e é zero-dependency; se o número explodir e a UX ficar ruim, migrar pra lib depois.
- **Trade-off conhecido:** Firefox não renderiza o atributo `label` do `<option>` no dropdown (só Chrome/Edge). Compensado exibindo o email logo abaixo do input assim que o gestor seleciona um usuário — visível em todos os browsers.
- **Compatibilidade:** aditivo — colunas novas são nullable, lotes antigos continuam válidos com `app_user_id=NULL`. Não requer backfill.

### 2026-07-02 — Módulo Premiações Internas: workflow de aprovação via helper de aviso por permissão
- **Modelo usado:** Opus 4.7 (principal). Implementação direta.
- **Escopo:** módulo novo com **duas páginas independentes**:
  - `premiacoes_internas` — Gestor cria/edita/envia lotes de premiação com N colaboradores (nome, cargo, setor, valor, justificativa).
  - `aprovacao_premiacoes` — Aprovador (CEO/diretor) analisa e decide (aprovar, reprovar, solicitar ajuste) com justificativa obrigatória em reprovar/ajustar.
- **Naming:** `premiacao_interna_*` (tabelas) + slugs `premiacoes_internas` / `aprovacao_premiacoes`. Coexiste sem colidir com `premiacao_*` (campanhas comerciais já existentes: `premiacao_campanha`, `premiacao_grupo`, `premiacao_tier_bonus`, etc.).
- **Persistência:** 3 tabelas novas em `db.py` via `_ensure_premiacao_interna_tables()` (idempotente, roda no boot):
  - `premiacao_interna_lote` — cabeçalho (mes_referencia, setor, gestor_user_id, status, valor_total cache, aprovador_*).
  - `premiacao_interna_colaborador` — N linhas por lote (nome/cargo/setor/valor/justificativa/observacoes/is_auto_premiacao/ordem).
  - `premiacao_interna_evento` — histórico imutável (tipo, status_anterior→status_novo, autor, justificativa, payload_diff JSONB).
- **FKs relaxadas:** `gestor_user_id` e `autor_user_id` viram `NULL` permitidos — pra aceitar admin logado pelo fallback `APP_USER/APP_PASS` (uid=0 não existe em `app_users`). Snapshot em `*_nome` preserva a auditoria mesmo sem FK.
- **Estados:** `rascunho` → `aguardando_aprovacao` → (`aprovado` | `reprovado` | `ajuste_solicitado`); `ajuste_solicitado` → `aguardando_aprovacao` (loop até decisão terminal). Editável só em `rascunho` e `ajuste_solicitado`. Delete só em `rascunho`.
- **Notificação — nova abordagem sem alterar schema de `avisos`:**
  - Dois helpers programáticos em `helpers.py`:
    - `criar_aviso_para_usuarios(user_ids, titulo, corpo, ...)` — insere direto em `avisos` com `target_user_ids=[...]`.
    - `criar_aviso_por_permissao(page, ...)` — resolve `user_ids` via `SELECT DISTINCT u.id FROM app_users u LEFT JOIN user_permissions p ON p.user_id=u.id AND p.page=%s WHERE u.role='admin' OR p.user_id IS NOT NULL` e delega ao anterior. Suporta `extra_user_ids` e `excluir_user_ids`.
  - Envio para aprovação: `criar_aviso_por_permissao("aprovacao_premiacoes", ..., excluir_user_ids=[gestor_id])`.
  - Decisão do aprovador: `criar_aviso_para_usuarios([gestor_id], ...)`.
  - **Zero mudança em `avisos`/`aviso_lido`.** Reaproveita 100% o sininho de notificações existente.
- **Regra "primeira ação decide"** (aprovação simples, sem consenso multi-aprovador). Se surgir demanda de multi-aprovador ou consenso, reabrir.
- **Backend:** `routes/premiacoes_internas.py` com blueprint `premiacoes_internas_bp` + 9 rotas:
  - 6 do gestor: `GET /api/premiacoes-internas/lotes` (lista com filtros mês/setor/status/busca — filtra por `gestor_user_id == session.user_id` **exceto para admins**), `GET .../<id>` (detalhe), `POST .../` (criar), `PUT .../<id>` (editar), `DELETE .../<id>` (deletar rascunho), `POST .../<id>/enviar`.
  - 3 do aprovador: `GET .../aprovacao/pendentes` (lista + KPIs), `GET .../aprovacao/lotes/<id>` (detalhe read-only), `POST .../aprovacao/lotes/<id>/decidir` (aprovar/reprovar/ajustar + justificativa condicional).
  - Gate server-side inline `_has_permission(page)`; restrições: `gestor_user_id == session.user_id` bloqueia auto-decisão (403); estado inválido → 409; justificativa faltando em reprovar/ajustar → 400.
- **Frontend:** 2 partials Jinja + 2 JS vanilla; wire em `templates/index.html` (2 includes + 2 scripts), `static/js/utils.js` (2 slugs em `PAGES` + `PAGE_TITLES` + hooks em `navigate()`), `static/js/config.js` (2 labels + grupo "Premiações Internas" em `PAGE_GROUPS_CONFIG`), `templates/partials/_sidebar.html` (grupo colapsável novo com 2 links protegidos por `nav_can()`).
- **Setor fixo:** dropdown com 4 opções (`Acadêmico | Comercial | TI | Marketing`) validado server-side.
- **Autofill "Auto-premiação":** quando o gestor marca o checkbox, JS busca `GET /api/me` e pré-preenche nome/email/cargo do próprio gestor.
- **Fix UI:** modais reparent'am pra `document.body` ao abrir + `align-items:flex-start` + `max-height:calc(100dvh - 4rem)` — evita corte de topo em containers com stacking context.
- **Permissões:** `ALL_PAGES` ganhou os 2 slugs — checkboxes de permissão aparecem automaticamente na tela Config. Admin ganha acesso automático.
- **Compatibilidade:** módulo é **aditivo** — nenhum código existente é tocado, nenhuma tabela é migrada. Se o módulo for removido, basta desregistrar blueprint + remover 2 partials + `DROP TABLE premiacao_interna_*`.
- **Alternativas descartadas:**
  - **Reaproveitar `matricula_ajustes`** — workflow parecido mas modelo é ajuste unitário, não lote com N colaboradores.
  - **Alterar schema de `avisos` para suportar target por permissão** — mais limpo semanticamente, mas exige refactor no back/front do sininho. Helper agregando `user_ids` no app-layer entrega mesmo resultado sem alterar tabelas.
  - **Vincular colaboradores a tabela de funcionários** — nenhuma tabela canônica existe hoje; texto livre + FK opcional a `app_users` é mais flexível.
- **Fora de escopo (reabrir se pedir):** upload de anexos; exportação CSV/PDF; notificação por e-mail/whatsapp; aprovação multi-nível; integração com folha de pagamento.

### 2026-07-07 — Editar consultores no Dashboard Comercial (renomear / ocultar / excluir → Admin Sistema)
- **Modelo usado:** Opus 4.8 (principal). Decisão aprovada pelo usuário (escopo dashboard-only; capacidades renomear + ocultar + excluir).
- **Problema/pedido:** botão para gerenciar os consultores (agentes) no header do Dashboard Comercial. Ao **excluir** um consultor, os **leads/matrículas dele devem passar a contar para o "Admin Sistema"** (kommo_user_id **8261837**, `adm@eduit.com.br`, já com ~220k leads).
- **Restrição arquitetural central:** o sistema é **espelho do Kommo**. `leads.responsible_user_id` é puxado do Kommo pelo sync (Sync Kommo + delta a cada 10 min). Reatribuir **só no banco local seria desfeito** no próximo sync; reatribuir **no Kommo via API** é pesado (ex.: Kamilly ~24k leads = milhares de PATCH) e mexe na produção, e o Kommo **não permite deletar usuário via API**. Por isso o usuário optou por **override no nível do dashboard** (mesma filosofia de `comercial_rgm_conflito_resolucao`), que **não briga com o sync** e é reversível.
- **Decisão:** nova tabela **`comercial_consultor_ajuste`** (banco principal `dcz_sync`): `kommo_user_id PK`, `display_name` (renomear só na exibição), `hidden BOOL` (some do ranking/filtro AGENTE), `reassign_to INT` (excluído → destino da reatribuição = Admin Sistema), `updated_at/by`. Criada no ensure-schema de `routes/comercial_rgm.py` (junto de conflito/outlier).
- **Helpers** (`routes/comercial_rgm.py`): `_admin_sistema_uid()` (resolve por `name ILIKE 'admin sistema'` em `kommo_sync.users`, fallback 8261837), `_load_consultor_ajustes()` (cacheado por request via `flask.g`), `_consultor_reassign_map()`, `_consultor_hidden_uids()`, `_apply_reassign_to_rgm_map()`.
- **Pontos de integração (reatribuição = remap de `rgm_to_uid` + merge de `crm_stats`):**
  - Ranking `_build_agent_ranking_completa_vw`: remap após conflito override; merge das stats de CRM do excluído no destino; drop de ocultos/excluídos de `uids_real`.
  - `crgm_agente_detalhe` e `_crgm_kommo_lookup_rgms` (fora do padrão/evasão): remap + renomeação em `uid_to_nome`.
  - `_fetch_kommo_user_names`: sobrepõe `display_name` (renomeação propaga em todo lugar que resolve nome).
  - `/api/comercial-rgm/filters`: renomeia e remove ocultos/excluídos do dropdown AGENTE.
  - `routes/minha_performance.py` `_get_rgm_to_uid_map`: novo `_load_consultor_reassign()` aplica o remap → Minha Performance fica consistente com o ranking do Comercial (leads do excluído aparecem no Admin Sistema).
- **Endpoints (admin-only, `session.role == 'admin'`):** `GET /api/comercial-rgm/consultores` (lista de `kommo_sync.users` + contagem de leads + ajuste), `POST /api/comercial-rgm/consultores/<uid>` (upsert estado completo `{display_name, hidden, excluir}`; `excluir=true` seta `reassign_to=admin` e `hidden=true`; bloqueia excluir o próprio Admin Sistema), `DELETE /api/comercial-rgm/consultores/<uid>` (restaura ao padrão).
- **UI:** botão "Editar consultores" no header (após "Sync Agentes", `_comercial_rgm.html`); modal em `templates/index.html` (`crgm-consultores-modal`, z-[9999]) com busca, input de nome inline, toggle ocultar, excluir/restaurar; JS em `static/js/comercial_rgm.js` (`crgmAbrirConsultores` etc.). Ao fechar com alterações, recarrega filtros + ranking.
- **Efeito colateral aceito:** "ocultar" (sem reatribuir) tira o consultor da lista mas mantém a atribuição dos leads a ele — os números dele somem da visão, sem irem para ninguém. "Excluir" é o caminho para transferir a contagem ao Admin Sistema. Ambos são reversíveis e não tocam o Kommo.
- **Alternativas descartadas:** reatribuir no Kommo via API (pesado, irreversível, mexe na produção, e não deleta usuário); reatribuir só em `kommo_sync.leads` (desfeito pelo sync); reaproveitar `comercial_rgm_conflito_resolucao` (é por RGM, não por consultor — não cobre renomear/ocultar nem reatribuição em massa por agente).

### 2026-07-07 — Upload matriculados: dedup de PÓS com múltiplos ciclos (mantém o mais antigo)
- **Modelo usado:** Opus 4.8 (principal). Implementação direta após validação nos dados.
- **Problema:** no relatório "Relação de matriculados por polo", alunos de **pós-graduação** de um ciclo anterior (ex.: `2026/1`) reaparecem também com o ciclo do período atual (ex.: `2026/2`) — **mesmo RGM, 2 linhas, ciclos diferentes, ambas EM CURSO**. Como a view `comercial_rgm_atual` filtra `ciclo = ciclo_atual` (2026/2), esses alunos entram na base do ciclo corrente com **RGM de prefixo antigo** (< 49 dominante) e poluem o painel "Fora do padrão RGM" do Dashboard Comercial (68 casos observados; 59/60 vinham dessa duplicação).
- **Decisão:** dedup na **ingestão** (`_persist_snapshot_entries` em `routes/upload.py`, só para `tipo='matriculados'`, via `_dedup_pos_matriculados_por_ciclo`). Quando o mesmo RGM **de pós** aparece com **>1 ciclo distinto**, mantém **apenas 1 linha — a do ciclo mais antigo e (desempate) data de matrícula mais antiga** — e descarta as demais. Só atua em pós (detecção nivel/negocio/curso, mesma regra da view) e só quando há ciclos diferentes; grad e linhas de ciclo único não são tocadas.
- **Validação (snapshot 182):** 1.526 grupos pós multi-ciclo; **100% das linhas mantidas ficam EM CURSO** (0 casos de risco em que a linha mantida teria situação pior que a removida); 0 RGM pós com >1 ciclo após o dedup. Remove ~1.526 linhas duplicadas do relatório (o painel só exibia o subconjunto EM CURSO+contável, por isso mostrava só 68).
- **Escopo/efeito:** vale para **novos uploads** (o usuário re-sobe o arquivo). Esses alunos passam a contar em 2026/1 (ciclo real) e somem da base 2026/2 → limpam o painel "Fora do padrão". Impacto colateral: Dashboard Acadêmico passa a contá-los em 2026/1 (correto, são alunos do ciclo anterior).
- **Alternativas descartadas:** dedup no read/view (não casa com o fluxo "re-subir arquivo" pedido; espalha a regra); manter a linha por situação/"mais vivo" em vez de ciclo (o dado mostrou que ambas as linhas são EM CURSO, então ciclo-primário é seguro); restringir a prefixo antigo (menos geral que a regra pedida e deixaria casos de fora).

### 2026-06-18 — Match/Merge: campo Origem só é preenchido em leads NOVO
- **Modelo usado:** Opus 4.8 (principal). Implementação direta (bugfix pontual).
- **Problema:** no `executar_acoes` (`match_merge_lib.py`), o `update_fields_map` incluía `"Origem": "origem"` e todo lead montado no pipeline carrega `origem="SIAA"` fixo no `base`. Como o `_build_custom_fields` envia qualquer campo com valor, **toda ação `ATUALIZAR` (e `RESTAURAR`) sobrescrevia a origem original do lead (Indicação, Site, Tronco, etc.) com "SIAA"** no PATCH. `MATRICULADO` já não tocava (o `_mat_map` não tem Origem).
- **Decisão:** remover `"Origem": "origem"` do `update_fields_map` (usado por ATUALIZAR/RESTAURAR) e criar `novo_fields_map = {**update_fields_map, "Origem": "origem"}`, usado **apenas** nos blocos NOVO (NOVO normal e `novo_matriculado`). Regra final: **Origem=SIAA só nos NOVO**; ATUALIZAR/MATRICULADO/RESTAURAR não tocam na origem (preservam o valor original; vazio continua vazio, pois `_build_custom_fields` só envia campos com valor).
- **Correção de dados (retroativa):** restaurados **56 leads** cuja Origem real foi sobrescrita para "SIAA" entre 14/05/2026 e 18/06/2026, usando o `value_before` do histórico de eventos do Kommo (`custom_field_31764_value_changed`) — valor exato anterior, 100% fiel. Só entraram leads com valor anterior real (não-vazio, ≠ SIAA) e que ainda estavam como "SIAA". Leads com origem anteriormente vazia NÃO foram tocados (não dá pra distinguir overwrite indevido de NOVO legítimo). Plano/auditoria em `origem_restore_plan.csv`.
- **Alternativas descartadas:** limpar em massa todos os `vazio→SIAA` (erra os NOVO legítimos, onde SIAA é correto); manter Origem no `update_fields_map` e tratar caso a caso (não escala, continua sobrescrevendo).

### 2026-06-17 — Polos: nomes canônicos + ranking estilo Comercial no Dashboard Acadêmico
- **Modelo usado:** Opus 4.7 (principal).
- **Decisão:** `helpers.normalize_polo_display()` centraliza mapeamento de variantes (`POLO SP_*`, `CEB POLO`, parênteses, `_JD CRISTINA`, etc.) para 13 nomes canônicos em Title Case (ex.: `Barra Funda`, `Taboão da Serra_Centro`). Usado na agregação `by_polo` do Dashboard Acadêmico (`routes/dashboard.py`) e no ranking/filtro do Comercial (`routes/comercial_rgm.py`). Filtro por polo no Comercial compara nome canônico pós-fetch (não mais igualdade SQL no raw). UI Acadêmico/Supervisor Acadêmico passa a tabela ranked com barra gradiente cyan→blue (mesmo padrão de `Matrículas por Polo` no Comercial).
- **Merge explícito:** variantes CEB + POLO de Taboão Centro somam em `Taboão da Serra_Centro`; Campinas ignora sufixo `_JD CRISTINA`.
- **Alternativas descartadas:** whitelist SQL com ILIKE por polo (frágil); manter `_normalize_polo` antigo só strip CEB (não unifica SP_/parênteses); dropdown com nomes raw (UX inconsistente entre telas).

### 2026-06-11 — Premiação: metas + R$/matrícula por equipe (Alta Performance vs Impulso)
- **Modelo usado:** Opus 4.7 (principal) decidiu; Executor (Sonnet 4.6) implementará.
- **Problema:** a campanha tem alvos únicos (`def_meta_intermediaria/def_meta/def_supermeta`) e R$ por faixa únicos (`premiacao_tier_bonus`) que valem para todos. O time precisa diferenciar Alta Performance (alvo maior, R$/mat possivelmente maior) de Impulso (alvo menor) na MESMA campanha.
- **Decisão:** criar tabela `premiacao_grupo_meta(campanha_id, grupo_id, meta_intermediaria, meta, supermeta, valor_base, valor_intermediaria, valor_meta, valor_supermeta)` com PK composta `(campanha_id, grupo_id)`. Todos os campos NULLABLE — quando `NULL` cai no fallback. UI no MESMO modal "Editar Campanha" lista as equipes da campanha e mostra inputs por equipe.
- **Precedência (para 1 agente):**
  1. **Meta individual** em `premiacao_campanha_meta` (já existe — override por agente)
  2. **Meta da equipe** em `premiacao_grupo_meta` (NOVO — via `premiacao_grupo_membro.kommo_user_id`)
  3. **Default da campanha** (`def_meta_*` em `premiacao_campanha`)
  4. Fallback final: `comercial_metas` (já existe)
- **Mesma precedência para R$/matrícula:** equipe (NOVO via `premiacao_grupo_meta.valor_*`) → campanha (`premiacao_tier_bonus`).
- **Schema delta** (adicionar em `db.py` no bloco de migrations):
  ```sql
  CREATE TABLE IF NOT EXISTS premiacao_grupo_meta (
    campanha_id INTEGER NOT NULL REFERENCES premiacao_campanha(id) ON DELETE CASCADE,
    grupo_id INTEGER NOT NULL REFERENCES premiacao_grupo(id) ON DELETE CASCADE,
    meta_intermediaria NUMERIC,
    meta NUMERIC,
    supermeta NUMERIC,
    valor_base NUMERIC,
    valor_intermediaria NUMERIC,
    valor_meta NUMERIC,
    valor_supermeta NUMERIC,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (campanha_id, grupo_id)
  );
  ```
- **Endpoints novos** (em `routes/minha_performance.py`, padrão dos existentes — `_is_admin()` gate):
  - `GET /api/premiacao/campanhas/<cid>/metas-grupo` → `{ ok: true, grupos: [{ grupo_id, grupo_nome, meta_intermediaria, meta, supermeta, valor_base, valor_intermediaria, valor_meta, valor_supermeta }] }` listando TODAS as equipes da campanha (left join: equipe sem linha em `premiacao_grupo_meta` vem com `null` em todos os campos numéricos).
  - `POST /api/premiacao/campanhas/<cid>/metas-grupo` → `body: { grupos: [{ grupo_id, meta_intermediaria, meta, supermeta, valor_base, valor_intermediaria, valor_meta, valor_supermeta }] }`. UPSERT por `(campanha_id, grupo_id)`. Campos numéricos vazios/`null` viram `NULL` no DB (= "usar fallback").
- **Helper backend a CRIAR** (em `routes/minha_performance.py`):
  - `_get_agent_grupo_id(kommo_uid, campanha_id) -> Optional[int]` — lookup em `premiacao_grupo_membro JOIN premiacao_grupo`. Pode aproveitar a função similar que já existe no PIX por equipe.
  - `_get_grupo_meta_e_bonuses(campanha_id, grupo_id) -> dict | None` — retorna `{ meta_intermediaria, meta, supermeta, tiers: { base, intermediaria, meta, supermeta } }` ou None.
- **Pontos a alterar (com cuidado para não regredir):**
  - `_get_agent_metas(kommo_uid, dt_ini, dt_fim)` → adicionar passo 2 (lookup equipe via campanha ativa no período). Compatibilidade: se equipe não tiver `meta_*` definidos, segue pro fallback atual.
  - `_get_tier_bonuses(campanha_id)` → criar variante `_get_tier_bonuses_for_agent(campanha_id, kommo_uid)` que primeiro tenta `premiacao_grupo_meta.valor_*` da equipe do agente, fallback pra `premiacao_tier_bonus` da campanha. Trocar chamadas no fluxo de Minha Performance pelo novo helper (chamadas existentes que NÃO têm `kommo_uid` no escopo continuam usando `_get_tier_bonuses` puro — relevante pra dashboards agregados que não são por agente).
- **UI** (`templates/partials/_premiacao_admin.html` no modal `pa-edit-modal`):
  - Adicionar nova seção após "R$ por matrícula por faixa" e antes de "Recebimentos":
    ```
    Por equipe (sobrescreve o padrão acima)
    ┌─ Alta Performance ─────────────────┐
    │ Metas (mat): [Inter] [Meta] [Super]│
    │ R$/mat:      [Base] [Inter] [Meta] [Super]│
    └────────────────────────────────────┘
    ┌─ Impulso ──────────────────────────┐
    │ ...                                │
    └────────────────────────────────────┘
    ```
  - Quando a campanha não tem equipes, mostrar mensagem: "Crie equipes em 'Grupos de Agentes' abaixo para definir metas por equipe."
  - Render dinâmico — JS busca equipes via `/api/premiacao/campanhas/<cid>/grupos` (já existe) ao abrir o modal.
  - Salvar: `paSaveEditCampanha()` envia tudo do modal (campanha + tiers + recebimento) e DEPOIS chama `POST /api/premiacao/campanhas/<cid>/metas-grupo` se houver equipes editadas.
- **Alternativas descartadas:**
  - **Reaproveitar "Metas por Agente"** (preencher em lote todos do grupo): funcionaria pra metas, mas não cobre R$/mat por equipe (tabela `premiacao_tier_bonus` não tem dimensão de agente). Mais arrastado pro admin (precisa preencher N linhas em vez de 1 por equipe). E não diferencia "agente sem override individual mas com override de equipe" de "agente totalmente default".
  - **Colunas extras `*_alta`/`*_impulso` em `premiacao_campanha`:** quebra com qualquer 3ª equipe futura; viola schema normalizado.
  - **JSON `metas_por_equipe` em `premiacao_campanha`:** flexível mas perde tipagem, validação no DB e índices; obriga app-layer a fazer normalização.
- **Compatibilidade:** campanhas existentes sem nenhum override em `premiacao_grupo_meta` se comportam idêntico ao hoje (tudo cai no fallback `def_meta_*`/`premiacao_tier_bonus`). Nenhum agente fica órfão (passos 3-4 do fallback continuam intactos).
- **Correção lateral:** ANTES desta implementação, `_get_agent_metas` em `routes/minha_performance.py` ignorava `def_meta_*` da campanha — pulava direto do override individual (`premiacao_campanha_meta`) para `comercial_metas`. Isso fazia Minha Performance divergir do Dashboard Comercial (que SEMPRE leu `def_meta_*` como fallback — ver `routes/comercial_rgm.py` linhas ~3216-3255). Agora `_get_agent_metas` aplica `def_meta_*` como passo 3 — Minha Performance fica alinhado com Dashboard Comercial. **Impacto:** agentes sem linha em `comercial_metas` mas com campanha ativa preenchida (cenário comum) ANTES viam meta=0 em Minha Performance, AGORA verão os alvos `def_meta_*` da campanha. Tratamos como correção, não regressão.
- **Não inclui (escopo futuro):** sobrescrita por equipe das **regras de recebimento** (`premiacao_recebimento_regra`) e do **PIX diário** (`premiacao_pix_faixa` JÁ é por equipe, separado). Se virar requisito, ampliar a tabela `premiacao_grupo_meta` ou criar tabelas paralelas.

### 2026-06-10 — Dashboard Acadêmico lê `ciclo` direto do snapshot + filtro de ciclo independente de período
- **Modelo usado:** Opus 4.7 (principal).
- **Decisão:** No `routes/dashboard.py`, refatorar `_MAT_CTE` para incluir uma coluna `ciclo` lida diretamente de `r.data->>'ciclo'` (validada por regex `^\d{4}/\d$` para descartar lixo de cabeçalho/rodapé do XLSX). `_STUDENT_METRICS_QUERY` agora filtra por `m.ciclo = %(f_ciclo)s` em vez de converter ciclo para intervalo `dt_inicio/dt_fim` via tabela `ciclos`. Nova rota `GET /api/dashboard/ciclos-distinct` retorna ciclos distintos presentes no snapshot (com contagem). Front (`static/js/dashboard.js` `populateCicloFilter`/`applyCicloFilter` + `static/js/dashboard_supervisor_academico.js` `loadDashboardSupervisorAcademico`) passa a usar essa rota e persiste a escolha em `localStorage` (`dash_ciclo_v1` / `dsa_ciclo_v1`). Template `_dashboard_supervisor_academico.html` ganha `<select id="dsa-ciclo">` ao lado do `dsa-nivel`. O `applyCicloFilter` deixa de mexer em `students-from`/`students-to` — ciclo e período passam a ser filtros independentes.
- **Problema corrigido:** o snapshot de matriculados (`xl_rows`) já trazia a coluna `ciclo` preenchida ("2026/1", "2026/2", etc.), mas o `_MAT_CTE` ignorava esse campo e inferia o ciclo via `LEFT JOIN LATERAL ciclos` usando `data_matricula BETWEEN dt_inicio AND dt_fim`. A tabela `ciclos` (acadêmica, separada de `ciclos_comercial`) só tinha 2026.1 cadastrado, então **1.810 matrículas de 2026/2 caíam como "(sem ciclo)"** na quebra `by_ciclo`. Os KPIs totais (EM CURSO 26.869, etc.) estavam corretos — o bug atingia só a quebra por ciclo e o filtro de ciclo, que dependiam do JOIN.
- **Validação local:** rodando `_STUDENT_METRICS_QUERY` com `f_ciclo=NULL` obtém o mesmo total de 30.580 e o mesmo `by_situacao` (EM CURSO 26.869, etc.) que o painel já mostrava. Filtro por `2026/2` retorna 1.810 (1.774 EM CURSO + 36 CANCELADO). Filtro por `2026/1` retorna 28.768. Lixo do XLSX ("Filtros aplicados…" e "Total", 2 linhas) é descartado pelo regex.
- **Não tocado:** `_CICLO_COMPARE_QUERY` (Master Panel "Ciclos") continua usando JOIN com `ciclos` — é tela diferente, fora do escopo desta correção. `/api/ciclos` (config) também segue lendo da tabela `ciclos` — usado pela tela de Config de Ciclos, não pelo dropdown do Dashboard.
- **Alternativas descartadas:**
 - **Cadastrar 2026/2 na tabela `ciclos` acadêmica via Config** — funcionaria pra esta virada, mas continua frágil (toda virada de ciclo exige cadastro manual; cadastro errado de data — como aconteceu em `ciclos_comercial` id=5 com `dt_inicio=2026-05-14` e `dt_fim=2025-12-15` — quebra a inferência sem aviso).
 - **Migrar Dashboard Acadêmico para usar `ciclos_comercial`** — unifica fonte (bom), mas acopla o Dashboard Acadêmico ao schema do Comercial. Ler a coluna direto do snapshot é auto-suficiente e simétrico ao que o Comercial já faz internamente.
- **Bug lateral identificado, não corrigido aqui:** `ciclos_comercial` id=5 tem `dt_inicio=2026-05-14`, `dt_fim=2025-12-15` (fim ANTES do início). Afeta o Dashboard Comercial. Anotar pra corrigir em UI separada.

### 2026-06-10 — Conversão: RESPONDIDOS atribuídos ao dia do disparo, não ao dia da resposta (tool_whatsapp_alunos)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta.
- **Decisão:** Na aba Conversão (`activationConversionService.js`), o KPI **RESPONDIDOS** (e derivados: clickers, messages, opt_outs, TAXA, top buttons, recent rows, kpis_by_ciclo) passam a ser atribuídos ao **dia do disparo correspondente** (`d.created_at`), não ao dia da resposta (`r.received_at`). REVERTIDOS continuam atribuídos pela data de marcação manual (`occurred_at`).
- **Problema:** "Financeiro: 16 respondidos hoje" estava contando respostas recebidas hoje referentes a disparos de **ontem**. A TAXA do dia ficava inflada artificialmente (numerador de hoje, denominador de dias anteriores) e não refletia performance real do disparo.
- **Regra de correlação resposta↔disparo:** já existia via `buildValidResponseExists` ("dispatch sent na mesma master_key/category, antes da resposta, dentro de `staleHours` (default 72h)"). A mudança é apenas adicionar `AND d.created_at >= $sinceIso [AND d.created_at < $untilIso]` no EXISTS — corta respostas cujos dispatches estão fora do período pedido.
- **Implementação:**
  - `buildValidResponseExists(rAlias, staleIdx, dispSinceIdx?, dispUntilIdx?)`: ganha 2 params opcionais de índice de `sinceIso`/`untilIso` no array de params. Quando passados, adiciona o filtro no EXISTS.
  - Em cada chamada (KPIs, byCategory, topButtons, recentRows, total_recent, kpis_by_ciclo), passar os índices de `$sinceIso` e (quando houver) `$untilIso`.
  - **Manter** filtros `r.received_at >= $sinceIso` (lower bound — resposta nasce DEPOIS do dispatch, então respeitar lower bound mantém perf sem cortar nada válido).
  - **Relaxar** upper bound do `r.received_at`: filtros `< untilIso` viram `< untilIso + (staleHours * interval '1 hour')` pra cobrir respostas tardias dentro da janela.
- **Trade-off conhecido:** TAXA do dia atual fica **incompleta até janela `staleHours` (72h) fechar**. Hoje 12h o dia mostra 5%, amanhã pode subir pra 15% conforme respostas tardias chegam. Operacionalmente correto — TAXA reflete performance do disparo, não atividade do dia.
- **Não toca:** REVERTIDOS (`activation_manual_outcomes` continua agregando por `occurred_at`); aba Meu Painel (continua mostrando respostas pela `received_at` — semântica diferente, é registro do que chegou, não conversão de disparo).
- **Alternativas descartadas:**
  - **JOIN explícito** em vez de EXISTS: query mais limpa mas pode duplicar contagens quando mesma resposta tem 2 dispatches válidos. EXISTS + DISTINCT mantém semântica unique.
  - **Atribuir revertido ao dia do disparo** (consistência total): user preferiu manter no dia da marcação ("é mais intuitivo pro consultor: o que marquei hoje aparece em hoje").

### 2026-06-10 — Meu Painel: Supervisor Acadêmico vê tudo igual admin (tool_whatsapp_alunos + dcz-crm-sync)
- **Modelo usado:** Opus 4.7 (principal). Implementação direta (escopo pequeno, 5 arquivos em 2 repos).
- **Decisão:** Ampliar o "ver tudo" do Meu Painel no `tool_whatsapp_alunos` pra incluir usuários com `categoria = 'Supervisor Acadêmico'` no dcz, com **a mesma capacidade plena** que `role=admin` (ver todos os leads + reatribuir consultor manualmente). Padrão espelha o de `routes/meus_atendimentos.py` no dcz, que já tem helper `_ma_is_admin_or_supervisor_academico()`.
- **Granularidade:** só "Supervisor Acadêmico". Outros perfis de supervisão (Supervisor Comercial, etc.) NÃO ganham acesso pleno ao Meu Painel — domínios diferentes. Reabrir se surgir necessidade.
- **Mecânica:**
  - **dcz** (`templates/partials/_disparador_whatsapp.html`): URL do iframe ganha `&categoria=<session.categoria | urlencode>` (já manda `role`; agora manda também `categoria`).
  - **tool backend** (`server/routes/activation.js`): `resolveConsultor` passa a aceitar `categoria` normalizada (lowercase, sem acento) ∈ `{'supervisor acadêmico', 'supervisor academico'}` como equivalente a `role=admin`. `assign-consultor` espelha (libera reatribuição pra supervisor acadêmico). Mantém compat: ausência de categoria continua válido (admin via role só).
  - **tool frontend** (`src/services/meuPainelApi.ts`): `Identity` ganha campo `categoria`. `readConsultorIdentity()` lê de `?categoria=` (e persiste em `localStorage`).
  - **tool frontend** (`src/pages/MeuPainelPage.tsx`): `isAdmin` vira `isAdminOrSupervisor`. UI (label "modo admin" / "Ver todos (admin)") mantém texto "admin" pra não confundir o supervisor — operacional é igual.
- **Alternativas descartadas:**
  - **Forçar `role=admin` no dcz quando categoria é Supervisor Acadêmico** (sem mudar o tool): mais rápido mas confunde semântica de role no tool (admin no tool deixa de bater com role real no dcz). Recusada.
  - **Whitelist de categorias no .env do tool**: mais flexível, mas overkill pra 1 categoria. Reabrir se virar 3+.
- **Compat:** sessões abertas (que ainda não recarregaram o iframe) continuam funcionando — quando sem `categoria` na URL, comportamento volta ao anterior (só admin via role tem o poder).

### 2026-06-09 — Congelar ciclos: arquivar 2026/1 das operações (tool_whatsapp_alunos)
- **Modelo usado:** Opus 4.7 (principal) decidiu; Executor (Sonnet 4.6) implementará.
- **Decisão:** Adicionar capacidade de **arquivar um ciclo inteiro** (ex: "2026/1") em vez de congelar snapshot por snapshot. Tabela nova `frozen_cycles(ciclo PK, frozen_at, frozen_by, reason)`. Quando um ciclo é congelado, o disparador, relatórios (Conversão, CAA Daily/Funil), comparações e dropdowns de ciclo no UI **excluem 100%** os leads desse ciclo. Histórico em `activation_dispatch_events` continua intacto pra auditoria.
- **Problema:** Na virada de ciclo (ex: 2026/1 → 2026/2), o operador precisa de um gesto explícito pra "fechar" o ciclo antigo: parar de disparar pra leads de 2026/1, parar de incluí-los em relatórios. Hoje o sistema usa só o "snapshot mais recente"; quando sobe a base nova, o ciclo antigo some das queries mas continua misturado se o snapshot de matriculados ainda tiver alunos de ambos os ciclos (cenário típico da janela de transição).
- **Granularidade escolhida:** **por ciclo, não por base/snapshot**. Faz mais sentido conceitualmente porque o ciclo é a unidade real ("2026/1 acabou pra TODAS as bases ao mesmo tempo"). Se algum dia precisar congelar uma base específica de um ciclo (ex: só financeiro de 2026/1), a gente reabre essa decisão.
- **Sem escape hatch `?include_frozen=1`** — decisão explícita do usuário. Ciclo arquivado some 100% de qualquer view operacional. Histórico só via consultas SQL diretas em `activation_dispatch_events`/`activation_responses` (que continuam intactas — flag de freeze não as toca).
- **Reativação:** botão "Reativar ciclo" disponível, deleta a linha de `frozen_cycles` e tudo volta a aparecer. Útil se congelar por engano ou se decidir rodar uma campanha tardia.
- **UI:** novo card "Ciclos" no topo da página Bases, lista ciclos disponíveis (deriva via `getAvailableCiclos`) com status (ativo / arquivado em DD/MM/AAAA por USER). Botão "🔒 Congelar ciclo X" → modal com motivo opcional → confirma. Snapshots em si continuam visíveis na lista de baixo, sem mudança no comportamento de upload/delete deles.
- **Motivo opcional ao congelar** — usuário escolheu. Não bloqueia o gesto.
- **Componentes tocados:**
  - Migration nova `030_frozen_cycles.sql` (tabela única).
  - `server/repositories/frozenCyclesRepository.js` (novo): `listFrozen`, `freezeCycle`, `unfreezeCycle`, `getFrozenSet`.
  - `server/services/cicloResolverService.js`: nova `getActiveCiclos()` (filtra os frozen).
  - `server/services/activationService.js`: roster filtra OUT leads de ciclos frozen (via `cicloMap` + `frozenSet`).
  - `server/services/activationConversionService.js`, `caaFunnelService.js`, `caaProtocolsService.js` (se usa ciclo), `repositories/reportRepository.js`: filtram out ciclos frozen dos `kpis_by_ciclo` / `counts_by_ciclo`.
  - `server/routes/cycles.js` (novo) ou subrota em `reports.js`: `GET /api/cycles` (lista todos com status), `POST /api/cycles/:ciclo/freeze` (body: `{ reason? }`), `DELETE /api/cycles/:ciclo/freeze`.
  - `src/services/cyclesApi.ts` (novo): client.
  - `src/pages/BasesPage.tsx`: card novo "Ciclos" no topo + modal de freeze.
- **Alternativas descartadas:**
  - **Flag por snapshot (nível A original)**: só protegeria contra apagar; não muda comportamento operacional, que era exatamente o que o usuário queria.
  - **Flag por base+ciclo (granularidade dupla)**: complexidade extra sem caso de uso real. Reabrir quando surgir.
  - **Refactor ciclo-aware no nível de snapshot (nível C, ~2 dias)**: matar mosca com canhão — o `cicloResolverService` já abstrai isso. Adicionar flag por ciclo aproveita 100% da infra existente.
- **Trabalho estimado:** ~4-5h (Executor).

### 2026-06-09 — Seleção multi-página no Disparador via dropdown combo (tool_whatsapp_alunos)
- **Modelo usado:** Opus 4.7 (principal) decidiu UX; Executor (Sonnet 4.6) implementou.
- **Decisão:** Adicionar dropdown "Mais ▾" ao lado do checkbox do header em `ActivationRosterTable` (tool_whatsapp_alunos), com 4 opções: "Página atual (100)", "Próximas 5 páginas (~500)", "Próximas 10 páginas (~1.000)", "Todos filtrados (N)". Página atual e próximas N **adicionam** à seleção; "Todos filtrados" **substitui** a seleção. Linha de status acima da tabela mostra contagem + botão "Desmarcar todos" + estado de loading durante operações bulk.
- **Backend novo:** `GET /api/activation/:category/roster/keys` — mesmos query params do `/roster` (stage, ciclo, bb_subgrupo, responseFilter), retorna apenas `master_keys[]` (payload pequeno, ~80kB pra 2k chaves vs ~600kB do roster cheio). Service novo `getActivationRosterKeys` reusa cache `buildRosterRowsCached`.
- **Problema:** Disparos manuais de 2k+ leads exigiam avançar dezenas de páginas marcando 100 por vez. Inviável operacionalmente.
- **Alternativas descartadas:**
  - **Só "Todos filtrados" (sem dropdown)**: simples mas tudo-ou-nada; usuário às vezes quer só 200/500.
  - **Só "Próximas N páginas"**: cobre parcial mas pra "tudo" exigiria N requests sequenciais (40 pra 4k leads).
  - **Aumentar `PAGE_SIZE` temporariamente** (ex: "mostrar 500/página"): tabela fica gigante, UX ruim.
- **Onde:** `tool_whatsapp_alunos` — `server/services/activationService.js` (função `getActivationRosterKeys`), `server/routes/activation.js` (rota nova ANTES de `/roster`), `src/services/activationApi.ts` (método `rosterKeys` + tipo), `src/components/ActivationPanel.tsx` (callbacks `addSelectionMany`/`replaceSelection`), `src/components/ActivationRosterTable.tsx` (dropdown + handler + linha de status).
- **Commit:** `7b042bb` em `Mikyxx1234/tool_whatsapp_alunos`. Easypanel auto-deploya.
- **Detalhe completo:** `tool_whatsapp_alunos/AGENTS.md` (entrada 09/06/2026).

### 2026-06-08 — Onda 2: cache persistente Postgres cpf→datacrazy_lead_id (tool_whatsapp_alunos)
- **Modelo usado:** Opus 4.7 (principal) decidiu/escreveu a spec; Executor (Sonnet 4.6) implementou. Opus revisou diff antes do commit.
- **Decisão:** Adicionar migration `029_datacrazy_lead_cache.sql` no `tool_whatsapp_alunos` com tabela `datacrazy_lead_cache(cpf PK, datacrazy_lead_id, email_norm, phone_norm, nome, raw_lead, source, last_synced_at, last_seen_at)` + `datacrazy_lead_cache_sync_log` pra auditoria. Cache populado por cron noturno (`startDatacrazyCacheSyncCron`, default 03:00 UTC) + hits oportunistas dentro do próprio `buildLeadsLookupIndex`. Endpoints novos `POST /api/maintenance/sync-datacrazy-cache` e `POST /api/maintenance/invalidate-datacrazy-cache` (ambos protegidos por `requireApiKey`).
- **Integração com `buildLeadsLookupIndex`**: FASE 0 (lookup no cache antes de bater na API) + FASE 2 (upsert oportunista fire-and-forget de leads resolvidos via API). Retorno ganhou `cache_hits` e `cache_stale_skipped`.
- **Callers** (`runDatacrazyActivationBatch` e `previewDatacrazyMatches` em `activationService.js`): `contacts` passa a incluir `cpf: item.cpf` (já existia no roster, sem mudança de schema).
- **Env vars novas no `.env.example`:** `DATACRAZY_CACHE_ENABLED=1`, `DATACRAZY_CACHE_SYNC_HOUR_UTC=3`, `DATACRAZY_CACHE_SYNC_MAX_PAGES=2000`, `DATACRAZY_CACHE_TTL_DAYS=7`.
- **Impacto:** 10k leads cai de ~17min (Onda 1) pra ~3–5s com cache quente; cold start mantém Onda 1 sem regressão.
- **Aplicação:** migration aplicada manualmente pelo usuário via `npm run migrate` apontando pra produção; Easypanel rebuilda no push pro `main`.
- **Detalhe completo:** `tool_whatsapp_alunos/AGENTS.md` (entrada 08/06/2026 — Onda 2).
- **Alternativas descartadas (Redis, cache só em memória, sync sob demanda, webhook do DataCrazy):** detalhe completo no AGENTS.md do tool.

### 2026-06-08 — Preflight do disparador escalável: dedupe por pessoa + métrica de threshold corrigida (tool_whatsapp_alunos)
- **Modelo usado:** Opus 4.7 (principal) decidiu e implementou diretamente.
- **Decisão:** Refatorar `buildLeadsLookupIndex` em `tool_whatsapp_alunos/server/services/datacrazyClient.js` pra (a) aceitar API nova `{contacts: [{email, phone}]}` com vínculo por pessoa, (b) trocar a métrica do threshold de soma (`emails + phones`) por `Math.max(emails, phones)` ou `personList.length`, (c) subir defaults pra `THRESHOLD=250` e `CONCURRENCY=10`, (d) executar 2 passadas no atalho — 1ª por telefone (1 chamada por pessoa), 2ª por email só pra quem ficou faltando. Callers `runDatacrazyActivationBatch` e `previewDatacrazyMatches` atualizados pra passar `contacts`. Retrocompat com formato antigo `{emails, phones}` preservada.
- **Problema corrigido:** disparos de 100 leads travavam minutos em "Buscando alunos no DataCrazy" porque o threshold default `100` era comparado a `200` (cada pessoa = email + telefone = 2 termos). Caía no loop de paginação completa (500 páginas × 400ms). Em escala (4k–10k) ficaria ingerenciável.
- **Quick fix sem rebuild** (env vars no Easypanel): `DATACRAZY_DIRECT_SEARCH_THRESHOLD=300` + `DATACRAZY_DIRECT_SEARCH_CONCURRENCY=15`.
- **Impacto:** 100 leads passa de minutos pra ~5–10s; 250 leads ~15–25s via atalho; >250 cai no caminho de paginação (~40s pra base de 50k com early_stop).
- **Onda 2 — pendente:** cache persistente `cpf → datacrazy_lead_id` em tabela própria, populado por cron noturno varrendo a base do CRM. Pra 10k leads cairia de ~11min pra ~100ms quando todos em cache. Spec a escrever quando houver demanda concreta recorrente >300 leads.
- **Alternativas descartadas:**
  - **Só env vars (sem commit):** destravaria o lote atual mas mantém 2× chamadas/pessoa, não escala pra 4k+.
  - **Cache persistente agora:** escopo maior (migration + repo + cron + invalidação), Onda 1 sozinha resolve o caso atual.
  - **Dedupe no caller mantendo formato antigo:** quebra extensibilidade, qualquer caller futuro reescreveria a lógica.
- **Detalhe completo da decisão:** `tool_whatsapp_alunos/AGENTS.md` (entrada 08/06/2026 do mesmo dia).

### 2026-06-08 — UNIQUE de activation_responses passa a incluir o dia (corrige 027)
- **Modelo usado:** Opus 4.7 (principal).
- **Decisão:** Migration `028_activation_responses_unique_per_day.sql` em `tool_whatsapp_alunos` (commit `26e4d69`). Relaxa o UNIQUE de `(external_id, category)` para `(external_id, category, (received_at at time zone 'UTC')::date)`. Aplicada em produção.
- **Problema corrigido:** o `external_id` do DataCrazy/WhatsApp identifica a **conversa persistente** entre o número da escola e o número do aluno, não a mensagem individual (mesma conversa reaparece em campanhas futuras com o mesmo id). O UNIQUE da 027 bloqueava a 2ª resposta legítima quando a mesma pessoa, dois meses depois, recebia novo disparo da mesma categoria e respondia.
- **Cast usado:** `(received_at at time zone 'UTC')::date`. `date_trunc('day', ...)` e cast direto `timestamptz::date` são STABLE, não IMMUTABLE, e o Postgres recusa em índice. Forçar UTC primeiro torna a expressão IMMUTABLE.
- **N8n correspondente** (FORA deste repo): o `NOT EXISTS` da query INSERT também precisa de filtro temporal `AND ar.received_at >= now() - interval '24 hours'`, senão a query continua pulando o INSERT por achar resposta antiga.
- **Alternativas descartadas:**
  - **Granularidade por hora** — granular demais, webhooks atrasados poderiam quebrar idempotência.
  - **Granularidade por mês/semana** — não cobre cenário de pessoa que recebe campanha 2 semanas depois e responde.
  - **Adicionar `dispatch_id` em `activation_responses` e usar como dimensão do UNIQUE** — mais correto semanticamente, mas exige migração maior + alteração no n8n pra resolver o id do disparo + backfill. Trade-off não justifica.
- **Trade-off conhecido:** se a mesma pessoa responder 2x em dias diferentes pra disparos do mesmo dia, ainda contabiliza só a 1ª (idempotência por dia continua valendo). Operacionalmente OK — não é cenário que distorce métrica.

### 2026-06-08 — Resposta única do WhatsApp pode contabilizar em N categorias (UNIQUE por (external_id, category))
- **Modelo usado:** Opus 4.7 (principal).
- **Decisão:** Relaxar o constraint `UNIQUE (external_id) WHERE external_id IS NOT NULL` em `activation_responses` para `UNIQUE (external_id, category) WHERE external_id IS NOT NULL`. Migration `027_activation_responses_unique_per_category.sql` em `tool_whatsapp_alunos` (commit `7280b0f`). Aplicada no DB de produção (`31.97.91.47/disparos`) via `npm run migrate` local apontando pro mesmo host.
- **Problema corrigido:** quando uma pessoa tinha 2+ disparos pendentes (ex: CAA + DOC) e respondia uma única vez, o UNIQUE em `external_id` bloqueava a 2ª inserção. A resposta caía só na 1ª categoria retornada pelo SELECT do n8n, e o painel de Conversão da outra categoria mostrava 0 respostas.
- **Outras mudanças necessárias** (no n8n, FORA deste repo): a query INSERT precisa de 2 ajustes:
  1. Adicionar `AND d.created_at >= now() - interval '72 hours'` na cláusula do `activation_dispatch_events` (mesma janela `staleHours` que `findRespondedMasterKeys` usa pra correlacionar resposta↔disparo).
  2. Mudar `NOT EXISTS (... ar.external_id = $1)` pra `NOT EXISTS (... ar.external_id = $1 AND ar.category = COALESCE(d.category, 'financeiro'))`.
- **Alternativas descartadas:**
  - **Manter UNIQUE em `external_id` e atribuir resposta só ao disparo mais recente:** funcionaria pra contar a resposta em UMA categoria correta, mas perde o sinal nas outras (consultor não vê que a pessoa "está engajada" em DOC quando ela respondeu ao CAA). O time precisa do sinal em **todas** as categorias com disparo pendente.
  - **Inferência por janela temporal com atribuição única:** complexidade alta no n8n + queries do tool. Trade-off não justifica vs duplicar respostas por categoria.
- **Trade-off conhecido:** o KPI "Responderam" pode inflar quando o mesmo lead tem N disparos pendentes (1 pessoa = N respostas, uma por categoria). Operacionalmente correto, métrica que precisa ser lida como "respostas por categoria" não "pessoas únicas globais".
- **Backfill:** NÃO foi feito. Respostas antigas continuam atribuídas só à 1ª categoria. Efeito vale só pra disparos/respostas a partir do deploy. Se um dia precisar retroagir, escrever script que, pra cada `(external_id, category)` faltante, duplique a resposta existente com a categoria do dispatch_event correspondente.

### 2026-06-08 — Progresso real % no overlay da ativação via job em memória + polling
- **Modelo usado:** Opus 4.7 (principal) — decisão; implementação delegada ao Executor (Sonnet 4.6) em `tool_whatsapp_alunos` commit `ed44afc`.
- **Decisão:** Implementar barra de progresso real (com %) no `LoadingOverlay` da ação "Buscar e ativar" usando **job em memória + polling do frontend a cada 2s**. Backend cria `jobId`, processa em background com `runDatacrazyActivationBatch(category, opts, callbacks)` chamando `onProgress` a cada chunk. Frontend usa `setInterval` no `ActivationListActions.tsx` pra atualizar a UI; após 3 erros de rede consecutivos, mostra "Conexão perdida…" e para o polling.
- **Endpoints novos** (em `tool_whatsapp_alunos/server/routes/activation.js`):
  - `POST /api/activation/:category/run-datacrazy-batch?async=1` — retorna `202 { jobId, status: 'running' }` e dispara processamento em background (fire-and-forget envolto em try/catch).
  - `GET /api/activation/jobs/:jobId/progress` — devolve o estado atual do job.
  - Modo síncrono (sem `?async`) continua funcionando idêntico (retrocompat total).
- **Registry**: `server/services/activationJobsRegistry.js` (novo) — singleton `Map<jobId, entry>` com cleanup automático a cada 5 min (jobs finalizados há >1h ou iniciados há >6h são removidos). `setInterval.unref()` pra não bloquear shutdown do node.
- **Alternativas descartadas:**
  - **SSE (Server-Sent Events)** — push em tempo real, mas exige adaptar Express pra streaming e o proxy do Easypanel pode cortar conexão longa. Polling 2s é suficiente pra UX (latência aceitável).
  - **Persistir em tabela `activation_jobs`** — sobreviveria a restart e funcionaria com múltiplas instâncias, mas overkill pra 1 instância no Easypanel e disparos curtos (1–3 min). Migration nova + escrita constante no DB sem ganho prático.
- **Limites conhecidos:** se o servidor reiniciar durante um disparo, o frontend perde o ponteiro do job (mas o disparo em si pode ter completado). Não suporta cancelamento (escopo: só mostrar progresso). Multi-instância não funciona (jobs ficam na memória de um worker só).
- **UX:**
  - Enquanto `total === 0` (backend ainda fazendo preflight/buildLeadsLookupIndex), barra mostra estado indeterminado com `animate-pulse`.
  - Conforme `processed` avança, barra anima até 100% com transition suave.
  - Linha embaixo: `X% · processed de total`; linha pequena de stats: `N enviados · M não encontrados · K falhas`.
  - Minimizar continua funcionando; polling segue rodando por trás.

### 2026-06-03 — "Meu Painel" no tool_whatsapp_alunos: marcação manual por consultor + KPIs
- **Modelo usado:** Opus 4.7 (principal) — implementação direta (usuário pediu "não delegue, faça tudo você").
- **Decisão:** Criar uma nova **aba "Meu Painel" dentro do `tool_whatsapp_alunos`** (não no dcz). A aba mostra os leads do consultor logado (atribuídos via webhook do n8n em `activation_responses.consultor_responsavel_nome`) cruzados com `caa_protocols` e `activation_manual_outcomes`, e permite marcar o desfecho manualmente (revertido | confirmado | sem_contato | outro).
- **Identidade do consultor:** o dcz já injeta `?consultor=<username>&consultor_nome=<full_name>&role=<role>` no `src` do iframe (em `templates/partials/_disparador_whatsapp.html`). A página lê desses query params na primeira carga e **persiste em `localStorage` (`dw_consultor_identity_v1`)** — react-router perde a query em navegação interna, então sem persistência a aba "Meu Painel" ficaria sem identidade após o usuário clicar em outra aba e voltar.
- **Matching consultor ↔ banco:** `consultor_responsavel_nome` é gravado pelo webhook do n8n em formato livre (ex.: "Wesley Guerreiro"). O dcz manda o `full_name` derivado do `username` (ex.: "wesley.guerreiro" → "Wesley Guerreiro"). O backend usa `ILIKE %nome%` em vez de igualdade exata pra tolerar variações (acento, caixa, sobrenome composto).
- **Admin:** quem entra com `role=admin` ganha botão "Ver todos (admin)" que troca o filtro de consultor pra `*` (sem filtro). Por padrão admin entra em modo "ver tudo".
- **Endpoints novos** (em `server/routes/activation.js`, reusam `requireApiKey` quando configurada):
  - `GET /api/activation/meu-painel/list` — lista leads cruzados com CAA + última marcação.
  - `GET /api/activation/meu-painel/stats` — KPIs agregados (atribuído, marcado, revertido, confirmado, sem_contato, outro, taxa_reversao).
  - `POST /api/activation/meu-painel/outcomes` — grava marcação (wraps `manualOutcomesRepository.insertOutcome` que já existia desde a migration `018_activation_manual_outcomes.sql`).
- **Não criei tabela nova:** `activation_manual_outcomes` já tem todos os campos necessários (outcome enum, motivo, notes, consultor_nome, proof_path, occurred_at). Upload de prova ficou pra v2 (escopo dobraria).
- **Schemas reutilizados:**
  - `activation_responses` (migration `015` + coluna `consultor_responsavel_nome` da `026`): leads que responderam ao disparador.
  - `caa_protocols` (migration `014`): status CAA (open / won_reverted / lost_confirmed / lost_canceled / unknown).
  - `activation_manual_outcomes` (migration `018`): grava marcação manual, com unique `(category, master_key)` via `proof_path` opcional.
- **Alternativas descartadas:**
  - **Página no dcz puxando do tool via proxy** — daria pra fazer mas exigiria duplicar UI de KPIs em vanilla JS e proxy de 3 endpoints novos. Mais lento e menos coeso (o `tool_whatsapp_alunos` já tem todo o stack de KPIs/tabelas em React).
  - **Tabela nova `consultant_panel_actions`** — `activation_manual_outcomes` já cobre 100% do caso de uso. Criar tabela paralela quebraria o sync existente CRM→outcomes (cron `crmDesfechoSyncService`).
  - **Filtrar por `username` em vez de nome** — `activation_responses` só guarda nome (não tem coluna `username`). Adicionar coluna exigiria backfill + alteração no webhook do n8n. ILIKE no nome resolve o 80% sem nada disso.
- **Build validado:** `npm run build` no tool passou (+3 módulos, JS 1.276 → 1.313 MB, gzip 330 kB).
- **Commit:** `b93209c` em `Mikyxx1234/tool_whatsapp_alunos` — Easypanel auto-deploya.
- **URL final:** `https://banco-disparador-whatsapp.6tqx2r.easypanel.host/meu-painel?consultor=<u>&consultor_nome=<nome>&role=<role>&theme=dark`. Dentro do iframe do dcz, a query é passada automaticamente pelo `_iframe_url` em `_disparador_whatsapp.html`.

### 2026-06-03 — Disparador WhatsApp: dark mode integrado ao iframe (continuação da revisão acima)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Implementar **dark mode real no app externo `tool_whatsapp_alunos`** para o iframe parecer parte nativa do CRM (sem mais "card branco flutuando no fundo escuro"). Estratégia em três camadas:
  1. **`tailwind.config.js`** (no repo `tool_whatsapp_alunos`): `darkMode: 'class'` + paleta `dcz.*` espelhando os tokens do `_head.html` (`--bg-main #0b1623`, `--bg-card #122033`, `--bg-elevated #1a2942`, `--text-primary #e6edf6`, `--border rgba(76,112,154,0.30)`).
  2. **`index.html`** do app externo: script inline antes do bundle Vite que aplica `.dark` no `<html>` baseado em: (a) `?theme=dark` na URL, (b) `localStorage.tw_theme`, (c) auto-detect de iframe (`window.self !== window.top` → dark default), (d) `prefers-color-scheme` como fallback. Evita flash branco.
  3. **`src/index.css`** do app externo: camada `.dark .bg-* / .text-* / .border-* / .ring-* / .divide-* / inputs` que sobrescreve todas as classes neutras do Tailwind (gray/slate/zinc) usadas pelos ~30 componentes do app. Cores de status (green/red/yellow/blue/purple/indigo) ganham variantes dark com transparência. Verde de marca WhatsApp (#25D366) e bolhas do `WhatsAppPreview` (#efeae2/#d9fdd3) preservados.
- **Iframe no dcz:** `templates/partials/_disparador_whatsapp.html` aponta para `{{ whatsapp_tool_base }}/?theme=dark` (redundância com auto-detect) e usa `background: #0b1623` no `<iframe>` pra evitar flash branco. Header do CRM foi reduzido a um breadcrumb mínimo ("Acadêmico · Disparador WhatsApp") + botão recarregar — eliminando duplicação com o header do app externo.
- **Por que essa estratégia (camada global) vs editar cada componente:**
  - Cobre os ~30 componentes / 7 páginas sem ter que adicionar `dark:` em ~600 ocorrências.
  - Mudanças concentradas em 3 arquivos (auditáveis em um diff curto).
  - O app externo continua funcionando em light mode sem param.
- **Alternativas descartadas:**
  - **`filter: invert + hue-rotate` no `<iframe>`** (hack CSS no CRM) — instantâneo, mas distorce verde-marca e ícones coloridos.
  - **Adicionar `dark:` em cada `bg-white`/`text-gray-*`/etc. dos 30 componentes** — limpo no fim, mas ~600 edições + risco de quebrar variantes não-cobertas. A camada global atinge o mesmo efeito sem isso.
  - **Deixar o app sempre dark (sem toggle)** — quebra quem acessa o host externo diretamente esperando o tema claro.
- **Pendente (usuário):** deploy no Easypanel. Como o Easypanel está conectado a `github.com/Mikyxx1234/tool_whatsapp_alunos`, basta commit + push das mudanças em `tailwind.config.js`, `index.html`, `src/index.css` que ele rebuilda automaticamente via Dockerfile (`npm ci && npm run build`).
- **Build local validado:** `npm run build` passou (CSS final `dist/assets/index-B3cQqxfc.css` 47.7 kB / 8.4 kB gzip, +8 kB vs antes — overhead do dark layer).

### 2026-06-03 — Disparador WhatsApp: virou iframe do app completo (revisa decisão anterior do mesmo dia)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Substituir o wrapper vanilla (que cobria só a aba "Disparador") por **iframe full-height do app externo `tool_whatsapp_alunos` inteiro** dentro da página Flask `disparador_whatsapp`. A página Flask continua existindo e continua protegida por `nav_can('disparador_whatsapp')`, mas seu conteúdo passou a ser `<iframe src="{{ whatsapp_tool_base }}">` ocupando `calc(100vh - 170px)`. URL base injetada via novo `context_processor` `inject_whatsapp_tool_base` em `app.py`, lendo `WHATSAPP_TOOL_BASE_URL` com default Easypanel de produção. Header mínimo manteve título + botão "Recarregar" + "Abrir em nova aba".
- **Por que mudou (no mesmo dia):** o wrapper vanilla cobria 1 das 7 telas do app externo (Disparador, Alunos, Calendário, Bases, Relatórios, Conversão, Regras). Usuário pediu cobertura completa após ver a v1. Reimplementar as 6 abas restantes em vanilla custaria semanas (≈130 KB de TSX original + ~35 componentes React + 31 tabelas no banco do app externo). Como o app já roda 100% funcional no Easypanel sem auth próprio, iframe entrega tudo agora.
- **Hierarquia herdada:** preservada na **entrada** — só usuário com permissão `disparador_whatsapp` (ou admin) carrega o partial e vê o iframe. Uma vez dentro do iframe, as 7 abas internas não passam mais por permissão granular do `dcz-crm-sync` (essa granularidade não existe no app externo hoje).
- **Caveats aceitos:**
  - URL do `dcz-crm-sync` não muda enquanto se navega entre as 7 abas (todas vivem dentro do iframe; back/forward do browser ignora navegação interna).
  - Se o app externo ganhar auth próprio no futuro, precisa replanejar (passar identidade do dcz pra dentro do iframe via postMessage ou token de sessão).
  - Scroll em duas camadas (sidebar do dcz fora + scroll interno do iframe).
- **Alternativas descartadas (nesta revisão):**
  - **Manter wrapper vanilla + portar as outras 6 abas** — semanas de trabalho, refaz React→vanilla e Node→Flask sem ganho funcional (era a opção B do INTEGRATION.md, "desaconselhada").
  - **Plano A do INTEGRATION.md** (proxy Easypanel `/whatsapp/*` + middleware `dczAuth`) — solução definitiva sem caveats, mas custa dias e exige acesso ao Easypanel. Reabrir se o app externo ganhar auth próprio ou se granularidade por aba virar requisito.
  - **Página nova separada com iframe + manter wrapper vanilla atual** — usuário escolheu não duplicar; só uma página "Disparador WhatsApp" que agora aponta pro app completo.
- **Mantido por compatibilidade (não removido):**
  - `routes/disparador_whatsapp.py` continua registrado em `app.py`. Não é mais usado pelo iframe (que conversa direto com o host externo), mas fica disponível caso a abordagem proxy/vanilla precise ser retomada.
  - `static/js/disparador_whatsapp.js` foi simplificado pra só `loadDisparadorWhatsapp()` (init noop) + `dwReloadIframe()` (botão recarregar).
- **Variáveis no `.env`:** `WHATSAPP_TOOL_BASE_URL` (a que importa para o iframe), `WHATSAPP_TOOL_API_KEY` e `WHATSAPP_TOOL_TIMEOUT_S` continuam servindo só ao proxy em standby.

### 2026-06-03 — Disparador WhatsApp como wrapper Flask (aba Acadêmico) — REVISADA pela entrada acima
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Integrar a ferramenta externa `tool_whatsapp_alunos` (React+Node, hospedada em `banco-disparador-whatsapp.6tqx2r.easypanel.host`) como **página vanilla "Disparador WhatsApp" no grupo Acadêmico** do `dcz-crm-sync`, seguindo o mesmo padrão do `leads_inscricao`: template Jinja + JS vanilla + proxy Flask. Proxy fica em `routes/disparador_whatsapp.py`, expõe `/api/disparador_whatsapp/templates` e `/api/disparador_whatsapp/send-message`, valida permissão server-side (`user_permissions.page = 'disparador_whatsapp'` ou admin), e encaminha para o app externo injetando `WHATSAPP_TOOL_API_KEY` (opcional) como `x-api-key` + `Authorization: Bearer`. Hierarquia herdada nativamente: usuário só vê a página se `nav_can('disparador_whatsapp')` for true, e mesmo se chamar a API direto via curl, o blueprint barra com 403 sem a permissão. Escopo inicial: **só a tela do disparador** (upload CSV → escolhe template aprovado → loop client-side de envio com intervalo configurável e cancelamento). As outras 6 telas do app externo (Bases, Jornadas, CAA Funnel/Daily, Conversão, Consultores, Reports) ficam fora — quem precisar delas usa o host direto.
- **Alternativas descartadas:**
  - **Plano A do INTEGRATION.md** (lado a lado via proxy Easypanel `/whatsapp/*` + middleware `dczAuth` com `X-User-Id`): cobriria todas as 7 telas mas exige acesso ao Easypanel, criação de schema `whatsapp_app` no Postgres compartilhado, middleware novo no Node e dias de trabalho. Adiado — reabrir quando precisar das outras telas.
  - **Iframe** do host externo dentro de uma página Flask: não passa sessão, app externo hoje não tem auth, sujeito a problemas de cookie cross-origin.
  - **Link externo** no sidebar (target=_blank): zero refactor, mas não herda a hierarquia de permissões — qualquer um com a URL acessa.
  - **Port completo Node → Flask + React → Jinja**: opção B do INTEGRATION.md, "trabalho enorme, perde o stack já testado". Desaconselhado pelo próprio autor.
- **Não inclui (por design):** persistência de campanha no banco do `dcz-crm-sync` (envios usam `POST /api/send-message` do host externo, individuais; histórico fica no app externo). Nenhuma tabela nova no Postgres do `dcz-crm-sync`.
- **Variáveis novas no `.env`:** `WHATSAPP_TOOL_BASE_URL` (default Easypanel de produção), `WHATSAPP_TOOL_API_KEY` (opcional), `WHATSAPP_TOOL_TIMEOUT_S` (default 30).

### 2026-05-13 — Redesign visual com flag de rollback (Fase 1)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Adotar redesign visual padronizado (referência: "Executive Architect Dashboard") em fases, com coexistência v1/v2 controlada por cookie (`dcz_ui`) e default global `v1`. Opt-in via `?ui=v2`.
- **Fase 1 (escopo desta entrega):** sidebar reorganizada (`_sidebar_v2.html`) e `Meus Atendimentos` refinado (`_meus_atendimentos_v2.html`). Sem fusão de páginas — só renomeação/reorganização visual, preservando 100% dos `nav_can()` e IDs/data hooks usados pelo JS.
- **Fase 2 (planejada, não nesta entrega):** consolidar 3 abas de Distribuição (`dist_consultor`, `dist_comercial`, `comercial_dashboard`) em página única com tabs internos.
- **Fase 3 (planejada):** migrar demais abas para o novo padrão, deprecar `_v1`.
- **Como reverter:**
  1. Por usuário: abrir qualquer URL com `?ui=v1` (reseta cookie).
  2. Default global: já é `v1`; nenhum usuário vê a v2 sem opt-in.
  3. Reverter código: `git revert <commit>` da Fase 1 — só toca em `app.py` (+25 linhas), `index.html` (2 includes condicionais), e adiciona 3 arquivos novos.
- **Alternativas descartadas:**
  - Branch separada de redesign: dificulta deploy paralelo e testes lado a lado.
  - Refactor in-place dos partials antigos: viola "preservar tudo e fácil desfazer".
  - Feature flag global por variável de ambiente: menos granular que cookie por usuário.

### 2026-05-13 — Redesign Fase 1.1 (visual agressivo, mockup-fiel)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** A v2 entregue na Fase 1 ficou visualmente sutil demais (usuário não percebeu diferença). Refazer `_sidebar_v2.html` e `_meus_atendimentos_v2.html` aplicando o visual mockup-fiel: sidebar branca com items mixed-case e barra lateral ativa, KPIs com ícone-chip + número 2.5rem Manrope-black em primary, hero card lateral em gradient azul, banner amber "Visual Novo · Beta" fixo no topo de todas as páginas em modo v2.
- **Não alterado:** flag `dcz_ui`, context processors em `app.py`, includes condicionais em `index.html`, partials v1.
- **Compatibilidade:** todos os IDs/data hooks do `meus_atendimentos.js` foram preservados; classes legacy (`.ma-pill*`, `.ma-tab.is-active`) mantidas e estilizadas no `<style>` interno da v2.
- **Alternativas descartadas:** Opção A (só banner) e B (médio) — usuário escolheu C para diferenciação visual clara.

### 2026-05-15 — Aprovação de ajuste credita venda (conflito RGM)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Ao aprovar solicitação em `matricula_ajustes`, fazer upsert em `comercial_rgm_conflito_resolucao` com `resolved_by = 'ajuste_aprovado'`, usando RGM normalizado + `kommo_user_id` do agente que abriu o chamado — mesma mecânica de **Vendas em Conflito** (`_apply_conflito_overrides_to_agent_rgms` em Minha Performance e ranking).
- **Requisitos:** RGM válido e `kommo_user_id` do agente; sem RGM a aprovação grava status mas retorna `aviso` na API.
- **Não altera:** responsável do lead no Kommo (só override de contagem); rejeitar não remove override existente.
- **Alternativas descartadas:** só marcar ticket sem efeito (comportamento anterior); PATCH automático no Kommo na aprovação (escopo maior, risco de efeito colateral no CRM).

### 2026-05-14 — Remoção da UI v2 (beta)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Descarte completo do redesign beta: removidos cookie `dcz_ui`, query `?ui=v1|v2`, handlers em `app.py`, banner "Visual Novo · Beta" e includes condicionais em `index.html`; arquivos `templates/partials/_sidebar_v2.html` e `_meus_atendimentos_v2.html` apagados. Interface única = partials v1 (`_sidebar.html`, `_meus_atendimentos.html`).
- **Motivo:** pedido de produto — não manter coexistência v1/v2.
- **Nota:** As entradas 2026-05-13 acima ficam como histórico; Fases 2/3 do redesign não estão em curso.

### 2026-05-18 — PIX diário por equipe (faixas por matrículas)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** PIX diário amarrado à **equipe** (`premiacao_grupo`: Alta Performance, Impulso, etc.). Agentes entram no grupo na seção Grupos; faixas em `premiacao_pix_faixa` (`min_matriculas` → `valor`, flag `apenas_sabado`). Cálculo: maior faixa atingida no dia (ex. 13 mat na Alta → R$ 150 da faixa de 12).
- **API admin:** `GET/POST /api/premiacao/campanhas/<id>/pix-equipe`. Presets no front para nomes com "alta"/"impulso" alinhados à planilha de premiação.
- **Legado:** `premiacao_pix_nivel_membro` e meta por dia da semana permanecem no código mas não são a UI principal.
- **Alternativas descartadas:** níveis abstratos 1/2/3 sem vínculo com equipe; meta fixa + bônus por dia da semana (não reflete tabela PIX Dia da planilha).

### 2026-05-19 — PIX Suporte: fila de aceite + calendário fechados ganhos
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Abas e **Campanha** no topo. **PIX do Dia** (Suporte): **fila de aceite** atual no Kommo (todos consultores). **Calendário** e **Matrículas por Dia**: mesma série — `data_matricula` da base `comercial_rgm`, situação **EM CURSO** (`comercial_periodo_vendas_resumo`), alinhado ao gráfico (ex. 106 no dia 18).
- **Implementação:** `_all_consultants_aceites_fila`; heatmap usa `mat_by_date` do Comercial, não `closed_at` do Kommo.
- **Alternativas descartadas:** fechados ganhos por `closed_at` (divergia do gráfico 106 vs calendário 102); aceites só do time Suporte.

### 2026-05-19 — Home Suporte Comercial (4 logins, mesmo painel)
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** Os logins `felipe.nolasco@cruzeiroead.com.br`, `jessica.castro@eduit.com.br`, `suporte@eduit.com.br` e `thais.martins@cruzeiroead.com.br` recebem categoria **Suporte Comercial**, permissões sem `dashboard`, página inicial **`minha_performance`** e painel **Equipe Suporte Comercial** (`suporte_equipe=1`). Bootstrap idempotente em `_ensure_suporte_comercial_users()` no startup.
- **Alternativas descartadas:** manter Dashboard Acadêmico como home (confundia com o painel de premiação); depender só de ajuste manual no Config sem lista fixa de logins.

### 2026-05-19 — Painel Suporte: matrículas = Comercial inteiro
- **Modelo usado:** Opus 4.7 (principal)
- **Decisão:** No painel **Equipe Suporte Comercial** (Minha Performance), KPI **Matrículas no Período** e barra de meta usam **`vendas` bruto** (mesmo card do Dashboard Comercial); gráfico diário usa **`evolucao` EM CURSO**. Função compartilhada `comercial_periodo_vendas_resumo()` em `comercial_rgm.py`; o front também chama `GET /api/comercial-rgm/data` ao abrir o painel (fallback se período da campanha divergir do filtro do Comercial). **PIX diário** continua por **aceites** do time Suporte.
- **Alternativas descartadas:** somar só os 4 usuários Suporte; contar só EM CURSO no KPI (card Comercial é bruto); confiar só em import interno sem bater com a API do Comercial.

### 2026-06-01 — Reconcile aceites: GET individual em leads "stale" (fim do false-deleted)
- **Modelo usado:** Opus 4.7 (principal)
- **Problema:** `reconcile_aceite_leads()` em `routes/kommo_sync.py` (rodando a cada 10 min via scheduler) marcava como `is_deleted=TRUE` qualquer lead que estivesse em "Aceite" no DB local mas **não retornasse no filtro de Aceite** da API do Kommo. Não distinguia "lead deletado de fato" de "lead que mudou de etapa naturalmente" (Ganho, Em Atendimento, etc). Sintoma: matriculados movidos pra "Venda ganha" no Kommo eram marcados como deletados no DB local, sumindo do dashboard e impedindo o pipeline de match_merge de gerar ações `MATRICULADO`.
- **Escala do impacto:** 197 leads acumulados em `Aceite + is_deleted=TRUE` em 01/06 (49 marcados no próprio dia, 98 em 29/05); destes, 163 estavam vivos no Kommo (a maioria já em "Venda ganha") e 34 realmente deletados.
- **Decisão:** No bloco `stale_ids = db_aceite_ids - api_lead_ids`, em vez de UPDATE em lote para `is_deleted=TRUE`, fazer **GET individual** `/api/v4/leads/{id}` em cada stale:
  - HTTP 200 → atualiza `status_id`, `pipeline_id`, `responsible_user_id`, `updated_at` reais e mantém `is_deleted=FALSE`.
  - HTTP 404/204 → marca `is_deleted=TRUE` (deletado de fato).
  - Outros erros → conta em `stale_check_errors`, não muda o lead.
- **Salvaguardas:** sleep 0.05s entre requests; limite `STALE_BATCH_LIMIT=500` por execução (acima disso, pula stale check e loga warning — anomalia provável).
- **Custo:** +1 request por lead "stale" por ciclo (típico ~5–50). Em condições normais, ciclo de 10 min absorve sem rate-limit.
- **Fix imediato aplicado:** script `_resync_falso_deletados.py` rodado em 01/06 11:31 → 163 revividos, 34 confirmados deletados.
- **Alternativas descartadas:**
  - *Aumentar `KOMMO_DELTA_LOOKBACK_DAYS` (1→7):* não resolve, o bug é do reconcile, não do delta.
  - *Desligar reconcile:* perde detecção de novos leads em Aceite.
  - *Marcar deletado só após N ciclos seguidos sem retorno:* atrasa o detect real e mantém o bug.
  - *Bulk GET (`filter[id][]`):* mais eficiente porém adiciona complexidade; mantém GET único por simplicidade enquanto o volume é baixo.

### 2026-06-09 — Match/Merge: criar lead para matriculado órfão (fim do filtro silencioso)
- **Modelo usado:** Opus 4.7 (principal)
- **Problema:** No `match_merge_lib.gerar_acoes()`, a regra de geração de `NOVO` filtrava por `data_inscr >= data_corte_novo` (D-2 default). Quando a pessoa se inscreveu antes de D-2 e matriculou depois, o pipeline a descartava silenciosamente (contado em `n_data_filtrada`). O bloco `MATRICULADO D-1` só atua sobre leads existentes — não cria. Resultado: matrículas ficavam sem lead correspondente no Kommo, somem do dashboard e do funil. Em janela de 30 dias foram identificados **16 órfãos** (15 corrigidos via script manual em 09/06; 1 era falso positivo por sync delay).
- **Decisão (Opção C: A + B combinadas):**
  - **A — Inscrito Matriculado ignora a janela:** No loop principal de `inscritos_match["detalhes"]`, quando `lead_id is None` e `siaa_situacao == "MATRICULADO"`, força a criação de `NOVO` com `novo_matriculado=True` (já cria direto em Venda ganha) independente de `data_inscr`. Enriquece com RGM/data_matricula/email_ad lookup em `mm_matriculados` por CPF.
  - **B — Matriculado órfão cria NOVO direto a partir de `mm_matriculados`:** Após o bloco MATRICULADO D-1, varre `mm_matriculados` (janela 60d, polos UNICID/CSED, tipos NOVA MATRICULA/RECOMPRA/RETORNO). Para cada matriculado **sem nenhum match no Kommo** (CPF/email/email_ad/tel/RGM nos índices já carregados) e que ainda não está em outra ação, gera `NOVO` com `novo_matriculado=True`. Captura o caso de matrícula direta no SIAA sem inscrição prévia online.
- **Não altera:** filtro `is_recente_novo` para inscritos NÃO matriculados — preserva o comportamento de não trazer histórico antigo de inscrições que nunca viraram nada. Guard `search_lead_by_cpf` em `executar_acoes` (linhas 3573-3588) continua atuando como anti-duplicata final em ambos os caminhos.
- **Cobertura prevista:** 100% dos matriculados de polos UNICID/CSED com NOVA MATRICULA/RECOMPRA/RETORNO terão lead no Kommo automaticamente (com data_inscr antiga, sem inscrição online ou inscritos com status terminal "Matriculado").
- **Alternativas descartadas:**
  - *Opção D (remover janela `is_recente_novo` de vez):* trazia milhares de inscritos antigos do histórico SIAA sem matrícula como leads novos — bagunça funil, sobrecarrega consultores.
  - *Estender `data_corte_novo` para 60d global:* mesmo efeito da D, só que diferido.
  - *Tratar manualmente sempre:* já provamos que não escala (16 casos em 30d, tendência crescente).

### 2026-06-10 — Match/Merge: MATRICULADO fallback inscrito Aceite + RGM (sem mm_matriculados)
- **Modelo usado:** Opus 4.7 (principal)
- **Problema:** Inscrito com `siaa_situacao=Matriculado` no relatório de candidatos, lead existente em Aceite com RGM preenchido no Kommo (consultor preencheu na matrícula), mas **sem linha** em `mm_matriculados`. Pipeline pulava ATUALIZAR (SIAA=Matriculado) e não gerava MATRICULADO (só lê matriculados). Caso Camila Estevam (L21315921, RGM 49212028).
- **Decisão:** No loop principal de `inscritos_match`, quando `lead_id` existe, SIAA=Matriculado, `lead_status_id == ACEITE (48566207)` e RGM preenchido no lead (`lead_custom_field_values`), gerar `MATRICULADO` com `match_tipo=inscrito_aceite_rgm`. Enriquece com `cpf_to_mat_data` se disponível. Anti-duplicidade: se já existe lead em Ganho (142) com o **mesmo RGM**, pula (mesma regra do bloco D-1).
- **Não altera:** duplicatas (Daniela 2 Aceite + 1 Ganho) — anti-dup continua bloqueando os Aceite quando Ganho já tem o RGM. UNIFICAR continua manual para Aceite vs Aceite.
- **Alternativas descartadas:** remover skip de ATUALIZAR para Matriculado (moveria para Aprovado em vez de Ganho); estender janela mm_matriculados global (não resolve RGM só no Kommo).

### Convenções derivadas

- Toda decisão estrutural tomada por Opus deve ser registrada neste arquivo na seção "Decisões técnicas" antes de delegar a implementação.
- **Git (Raphael):** desenvolvimento e commits do Raphael Castro vão **sempre na branch `raphael`**, nunca direto na `master`. Fluxo: `git checkout raphael` → trabalhar/commitar → `git push origin raphael` → merge para `master` só quando o usuário pedir (ou via PR). A `master` recebe integração; não é branch de trabalho diária.

### 2026-12-01 — Inscrição automática: reprocessar ignorando o pedido-fantasma da loja
- **Modelo usado:** Claude Opus 5.5.
- **Pedido:** recusa `JA_INSCRITO_FORMA` causada por pedido da loja sem registro no SIAA.
- **Proxy:** `POST orq/fila/<J>/reprocessar-ignorando-bloqueio` só para admin (`{motivo}` opcional).
- **Fila:** recusada com `bloqueio.orderId` mostra "Bloqueado pelo pedido X da loja" (+ SIAA); admin tem a ação com confirmação e motivo opcional. Operador só vê a linha.
- **Testes:** `VisaoFila.test.tsx` (bloco "Bloqueio por pedido da loja") e `tests/test_inscricao_auto.py`.
