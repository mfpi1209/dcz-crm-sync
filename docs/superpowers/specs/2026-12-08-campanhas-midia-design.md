# Campanhas (Google + Meta): painel comercial e de mídia — design

Status: aguardando aprovação. Nada foi codado.

## Intenção
Painel comercial e de mídia da Cruzeiro EAD sobre os leads do Bwipo, com origem de mídia (Google, Meta, WhatsApp do site) ligada à matrícula. O item "Campanhas Meta" da sidebar passa a se chamar "Campanhas" e ganha as telas Hoje, Funil e Mídia.

## Decisões do usuário
- As telas leem só o banco `google_ads` (mesmo servidor do painel, `GOOGLE_ADS_DB_NAME`). O usuário de `DB_USER` precisa de CREATE em `public` (confirmado para o usuário usado no cliente SQL).
- Sem chamadas ao Bwipo na leitura. O token do Bwipo já está no ambiente e só entra se um campo faltar no espelho.
- Campo que o Bwipo não entrega fica de fora. Não se inventa valor.

## Goals
- Tabela `leads_midia` no `google_ads`: uma linha por negócio (chave = número do negócio), atualizada, nunca duplicada.
- Origem e chaves de mídia gravadas na criação e nunca sobrescritas; segundo toque em colunas próprias (`*_2`).
- Nada é apagado: `cancelado = true` + `cancelado_motivo`.
- Datas em America/Sao_Paulo.
- Tela 1 Hoje (15 min), Tela 2 Funil (semanal), Tela 3 Mídia (semanal), regra "ainda maturando" para semanas com menos de 10 dias, sempre contando perdidos.
- Uma consulta de conferência por item de aceite, com o resultado do dia.

## Non-goals
- Primeiro contato, entrada em atendimento, departamento e modalidade: o Bwipo não entrega. Colunas existem vazias; as métricas que dependem delas (fila, mediana de primeiro contato, taxas criado→contato→atendimento, medianas entre essas etapas) ficam ocultas até haver fonte.
- adsetId e campaignId do Meta: só há nomes resolvidos. Agrupamento por conjunto e campanha é por nome.
- Não reescrever o Dashboard Comercial nem o crédito de venda.

## Anti-goals
- Segredo no Git (a string de conexão fica só no ambiente do EasyPanel).
- Varredura pesada dentro de request (gunicorn tem 4 threads).

## Aproximações marcadas como tal
- data de ganho/perda = `closed_at` conforme status WON/LOST.
- `origem_lead` = campo `origem` do negócio + `source` do contato, normalizado em Google, Meta, orgânico, SIAA, outras.

## Constraints
- Conexão: reaproveitar `GOOGLE_ADS_DSN` do `db.py` (banco `google_ads`).
- Fontes do job: espelhos do painel (`bwipo_deals`, `bwipo_contact_ads`, `bwipo_painel_base`) → gravam no `google_ads`. Ligações dentro do `google_ads`: `matriculas_google` (gclid, gbraid, wbraid, ctwa_clid, meta_ad_id, fbc, ref) e `whatsapp_clique`.
- Reaproveitar `services/bwipo_campanhas.py` e `services/google_ads_insights.py`.
- Cache curto por tela; Hoje atualiza a cada 15 min.

## Abordagens consideradas
1. Tabela no `dcz_sync`: tela lê dois bancos. Descartada pelo usuário.
2. Consultas ao vivo nos espelhos: sem primeiro/segundo toque nem cancelado, pesado por request. Descartada.
3. **Escolhida:** `leads_midia` dentro do `google_ads`, alimentada por job. Tela e aceite leem um banco só, com JOIN direto em `matriculas_google` e `whatsapp_clique`.

## Design
- Job (APScheduler, em segundo plano) faz upsert por número do negócio: colunas de origem/mídia usam `COALESCE(existente, novo)`; datas de etapa só avançam; segundo toque vai em `utm_*_2`, `gclid_2`, etc.
- Telas: blueprint novo em `routes/`, página `#campanhas`, 3 abas; a sidebar renomeia "Campanhas Meta" para "Campanhas" sem quebrar a rota atual.
- Aceite (uma consulta cada, resultado do dia): Google por dia vs formulários da conta (10%); Meta por dia vs conversas iniciadas (15%); ≥95% das matrículas do painel em `matriculas_google`; toda conversa com ref tem clique em `whatsapp_clique`.

## Em aberto
- Colunas de `whatsapp_clique` e `ref-falou` (a consulta de `information_schema` ainda não retornou o Result 2). Define a ligação ref ↔ clique.
- De onde vêm "formulários da conta do Google Ads" e "conversas iniciadas no Meta" para o aceite: provavelmente `campanhas_google` e `campanhas_meta` (Supabase) ou outras tabelas. O usuário confirma.
- Ambiente: o container de desenvolvimento não alcança o Postgres; testes contra dados reais rodam na máquina do usuário ou no EasyPanel.
