# Campanhas (Google + Meta) — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Página "Campanhas" (Hoje, Funil, Mídia) lendo só a tabela `leads_midia` dentro do banco `google_ads`, alimentada por um job a partir dos espelhos do Bwipo.

**Architecture:** Um job (APScheduler, a cada 10 min) lê `bwipo_deals`, `bwipo_contact_ads` e `bwipo_painel_base` no `dcz_sync` e faz upsert em `google_ads.leads_midia` (chave = número do negócio). Serviços de leitura em SQL puro sobre o `google_ads` alimentam um blueprint com 4 rotas JSON; a tela nova (React, front novo) consome as rotas. Nada chama a API do Bwipo na leitura.

**Tech Stack:** Python 3 / Flask / psycopg2 / APScheduler / pytest; React + TypeScript + react-query + vitest (`frontend/`).

**Spec:** `docs/superpowers/specs/2026-12-08-campanhas-midia-design.md`

## Global Constraints

- Conexão ao `google_ads` só por `db.get_google_ads_conn()`; o `dcz_sync` por `db.get_conn()`. Nenhuma senha ou string de conexão no Git.
- Uma linha por lead, chave = número do negócio do Bwipo (`leads_midia.numero_negocio`, INTEGER PRIMARY KEY). Upsert, nunca duplica.
- Origem e chaves de mídia gravadas na criação e nunca sobrescritas; segundo toque em colunas `*_2`.
- Nada é apagado: linha errada recebe `cancelado = true` e `cancelado_motivo`. Toda contagem exclui `cancelado`.
- Datas guardadas como TIMESTAMPTZ; todo agrupamento por dia/hora usa `AT TIME ZONE 'America/Sao_Paulo'`.
- Só leads do Pipeline Principal (mesmo filtro `_PRINCIPAL` de `services/bwipo_campanhas.py`), criados a partir de `2026-10-01` (corte do Bwipo).
- Campo que o Bwipo não entrega fica de fora: `primeiro_contato_em`, `atendimento_em`, departamento. A coluna existe, vazia. Métrica que depende dela responde `{"disponivel": false}` enquanto não houver valor; nunca zero inventado.
- Gunicorn tem 4 threads: nada pesado por request. Cache de 3 min nas rotas de leitura; a rota Hoje responde com o que o job gravou (atualiza a cada 15 min no front).
- Semana "ainda maturando": a semana de entrada do lead (segunda a domingo, BRT) cujo último dia foi há menos de 10 dias. Aparece separada das semanas maduras.
- Rota `/api/` nova: `@exige_pagina("campanhas_midia")` (tests/test_permissao_rotas.py falha sem isso).
- Decisão nova entra no topo do `AGENTS.md`, no formato existente.

## Review Focus

- Lead criado às 23:50 BRT (já é o dia seguinte em UTC) cai no dia e na hora corretos.
- Contato cujos campos de anúncio mudam depois da criação: origem original intacta, novo toque só em `*_2`.
- Dois negócios do mesmo contato: duas linhas, cada uma com seu número; contagem de leads por negócio, não por contato.
- Negócio apagado no Bwipo (`is_deleted`): linha fica com `cancelado = true`, some das contagens, não é apagada.
- Nenhum lead com `primeiro_contato_em`: fila e mediana respondem "indisponível", sem NaN nem zero; semana sem leads dá taxa `null`, sem divisão por zero.
- Lead perdido entra em todas as contagens do funil e em "motivos de perda".

---

### Task 1: Tabela `leads_midia` e regras de gravação

**Files:**
- Create: `services/leads_midia.py`
- Test: `tests/test_leads_midia.py`

**Interfaces:**
- Produces:
  - `DDL: str` — `CREATE TABLE IF NOT EXISTS leads_midia (...)` + índices em `(criado_em)`, `(origem_lead)`, `(utm_campaign)`, `(meta_ad_id)`, `(rgm)`.
  - `ensure_schema(conn) -> None`
  - `classificar_origem(ads: dict, origem_negocio: str | None) -> str` — retorna `google | meta | siaa | organico | outras`.
  - `merge_toque(existente: dict, novo: dict) -> dict` — devolve só as colunas a gravar (regra de nunca sobrescrever).
  - `CHAVES_MIDIA: tuple[str, ...]` — `utm_source, utm_medium, utm_campaign, utm_content, utm_term, gclid, ctwa_clid, meta_ad_id, ad_campanha_nome, ad_conjunto_nome, ad_nome`.

Colunas de `leads_midia`: `numero_negocio, deal_id, contact_id, telefone_norm, curso, polo, modalidade, status, funil, etapa, atendente_id, atendente_nome, origem_lead, origem_bruta, criado_em, primeiro_contato_em, atendimento_em, ganho_em, perdido_em, motivo_perda, rgm, matricula_em, matricula_situacao, gbraid, wbraid, fbc, ref`, as `CHAVES_MIDIA`, as `*_2` de `utm_source, utm_medium, utm_campaign, gclid, ctwa_clid, meta_ad_id`, `segundo_toque_em, cancelado (default false), cancelado_motivo, cancelado_em, atualizado_em, sincronizado_em`.

- [ ] **Step 1: Write the failing tests** em `tests/test_leads_midia.py`:
  - `test_merge_toque_nao_sobrescreve_origem`: existente `{"utm_campaign": "a", "gclid": "g1"}`, novo `{"utm_campaign": "b", "gclid": "g2"}` → resultado tem `utm_campaign_2 == "b"`, `gclid_2 == "g2"` e **não** tem `utm_campaign`/`gclid`.
  - `test_merge_toque_preenche_vazio`: existente `{"utm_campaign": None}`, novo `{"utm_campaign": "b"}` → `{"utm_campaign": "b"}`.
  - `test_merge_toque_igual_nao_gera_segundo_toque`: existente e novo iguais → `{}`.
  - `test_classificar_origem`: `ctwa_clid` preenchido → `meta`; `gclid` → `google`; `origem_negocio="SIAA"` sem anúncio → `siaa`; sem nada → `organico`; só `utm_source="newsletter"` → `outras`.
  - `test_ddl_tem_chave_e_cancelado`: `"numero_negocio INTEGER PRIMARY KEY" in DDL` e `"cancelado BOOLEAN NOT NULL DEFAULT FALSE" in DDL`.
- [ ] **Step 2: Run:** `pytest tests/test_leads_midia.py -v` → FAIL (módulo não existe).
- [ ] **Step 3: Implement** as funções e o `DDL`. `classificar_origem` reaproveita `services.bwipo_campanhas.origem` (adapta o dict com `coletado=True`) e mapeia `sem` → `organico` (ou `siaa` se `origem_negocio` contém "siaa"), `outra` → `outras`. `merge_toque`: chave vazia no existente recebe o novo; chave preenchida e diferente do novo vai para `<chave>_2` (só as que têm coluna `_2`) e marca `segundo_toque_em`.
- [ ] **Step 4: Run** o mesmo comando → PASS.
- [ ] **Step 5: Commit** — `git add services/leads_midia.py tests/test_leads_midia.py && git commit -m "feat(campanhas): tabela leads_midia e regras de gravação"`.

### Task 2: Job de sincronização

**Files:**
- Modify: `services/leads_midia.py`
- Modify: `app.py` (junto da linha `register_bwipo_contact_ads_job(scheduler)`, ~419)
- Test: `tests/test_leads_midia_sync.py`

**Interfaces:**
- Consumes: Task 1 (`ensure_schema`, `merge_toque`, `classificar_origem`, `CHAVES_MIDIA`).
- Produces:
  - `ler_fonte(cur, desde: datetime | None) -> list[dict]` — negócios do Principal com `created_at >= 2026-10-01 03:00 UTC`, join com `bwipo_contact_ads` por `contact_id` e com `bwipo_painel_base` por `rgm_norm`; `desde` filtra por `synced_at`. Inclui `is_deleted`.
  - `enriquecer_google_ads(cur_ads, rgms: list[str]) -> dict[str, dict]` — de `matriculas_google` (`matricula_id` = RGM) devolve `gbraid, wbraid, fbc, ref, nivel` por RGM.
  - `montar_linha(fonte: dict, existente: dict | None, extra: dict | None) -> dict` — linha final; `cancelado=True`, motivo `negocio_excluido_no_bwipo` quando `is_deleted`; `ganho_em`/`perdido_em` = `closed_at` conforme `status` WON/LOST; `modalidade` = `nivel` do `matriculas_google` quando houver.
  - `sincronizar(desde: datetime | None = None) -> dict` — retorna `{"lidos": n, "gravados": n, "cancelados": n}`; upsert em lote com `ON CONFLICT (numero_negocio) DO UPDATE` que nunca toca as colunas de `CHAVES_MIDIA` já preenchidas.
  - `register_leads_midia_job(sched) -> None` — a cada 10 min, id `leads_midia`, `LEADS_MIDIA_JOB=0` desliga, primeira execução 90 s após o boot, `max_instances=1`.

- [ ] **Step 1: Write the failing tests:**
  - `test_montar_linha_excluido_vira_cancelado`: fonte com `is_deleted=True` → `cancelado is True` e `cancelado_motivo == "negocio_excluido_no_bwipo"`.
  - `test_montar_linha_won_preenche_ganho_em`: `status="WON"`, `closed_at=X` → `ganho_em == X`, `perdido_em is None`; `LOST` o inverso com `motivo_perda`.
  - `test_montar_linha_preserva_origem_existente`: `existente` com `utm_campaign="a"`, fonte com `"b"` → linha tem `utm_campaign == "a"` e `utm_campaign_2 == "b"`.
  - `test_montar_linha_nao_inventa_primeiro_contato`: `primeiro_contato_em is None` e `atendimento_em is None`.
  - `test_sincronizar_com_conexoes_falsas`: conexões falsas (monkeypatch de `db.get_conn` e `db.get_google_ads_conn`) com 2 negócios do mesmo contato → upsert chamado com 2 linhas de números diferentes.
- [ ] **Step 2: Run:** `pytest tests/test_leads_midia_sync.py -v` → FAIL.
- [ ] **Step 3: Implement** conforme as assinaturas. `sincronizar` chama `ensure_schema`, lê `max(sincronizado_em)` para o `desde` (menos 15 min de folga) quando não receber um, e usa `psycopg2.extras.execute_values`. Seguir o padrão de log e try/except de `register_bwipo_contact_ads_job`.
- [ ] **Step 4: Run** → PASS; depois `pytest tests/test_leads_midia.py -v` ainda PASS.
- [ ] **Step 5: Register** o job em `app.py` com `from services.leads_midia import register_leads_midia_job` e `register_leads_midia_job(scheduler)`.
- [ ] **Step 6: Commit** — `git commit -m "feat(campanhas): job que grava leads_midia no google_ads"`.

### Task 3: Leitura da tela Hoje

**Files:**
- Create: `services/leads_midia_painel.py`
- Test: `tests/test_leads_midia_painel.py`

**Interfaces:**
- Consumes: Task 1 (tabela).
- Produces:
  - `hoje(cur, agora: datetime) -> dict` com chaves: `por_hora` (`{"hoje": [24 ints acumulados até a hora atual], "semana_-1": [...], "semana_-2": [...]}`), `por_origem` e `por_curso` (mesma forma, por chave), `recebidos_por_atendente` (`[{"atendente", "recebidos", "tocados": null}]`), `fila` e `mediana_primeiro_contato` (`{"disponivel": false, "motivo": "primeiro contato não é entregue pelo Bwipo"}` quando não há nenhum `primeiro_contato_em`; senão dados reais).
  - `acumular_por_hora(contagens: dict[int, int]) -> list[int]` (função pura: contagem por hora → acumulado de 24 posições).
  - `mediana(valores: list[float]) -> float | None`.

- [ ] **Step 1: Write the failing tests:**
  - `test_acumular_por_hora`: `{0: 2, 3: 1}` → posições 0–2 = 2, 3 em diante = 3, tamanho 24.
  - `test_mediana_vazia_e_none`; `test_mediana_par`: `[1, 3]` → `2.0`.
  - `test_hoje_23h50_brt_conta_no_dia_certo`: cursor falso devolve linha com hora local 23 → vai para o índice 23 de hoje (a SQL usa `AT TIME ZONE 'America/Sao_Paulo'`; o teste confere a string da SQL e a montagem).
  - `test_hoje_sem_primeiro_contato_indisponivel`: `fila["disponivel"] is False` e `mediana_primeiro_contato["disponivel"] is False`.
- [ ] **Step 2: Run:** `pytest tests/test_leads_midia_painel.py -v` → FAIL.
- [ ] **Step 3: Implement.** Hora e dia vêm de `criado_em AT TIME ZONE 'America/Sao_Paulo'`; semanas anteriores = mesmo dia da semana, −7 e −14 dias, cortadas na hora atual. Filtro `NOT cancelado` em todas as consultas.
- [ ] **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): leitura da tela Hoje"`.

### Task 4: Leitura da tela Funil

**Files:**
- Modify: `services/leads_midia_painel.py`
- Test: `tests/test_leads_midia_painel.py`

**Interfaces:**
- Produces:
  - `funil(cur, hoje: date, semanas: int = 12) -> dict` com `etapas` (`[{"etapa": "criado"|"primeiro_contato"|"atendimento"|"matricula", "total": n, "taxa_desde_anterior": float | None, "disponivel": bool}]`), `mediana_dias_entre_etapas` (só pares com dados), `motivos_perda` (`[{"etapa", "origem", "motivo", "total"}]`), `semanas` (`{"maduras": [...], "maturando": [...]}`, cada item `{"semana": "2026-11-30", "leads", "matriculas", "taxa": float | None}`).
  - `semana_madura(inicio_semana: date, hoje: date) -> bool` — `hoje - (inicio_semana + 6 dias) >= 10 dias`.

- [ ] **Step 1: Write the failing tests:**
  - `test_semana_madura_limite`: semana de 2026-11-23 (fim 29/11) com hoje 2026-12-09 → `True`; com hoje 2026-12-08 → `False`.
  - `test_funil_conta_perdidos`: cursor falso com 10 leads, 4 `LOST` → `etapas[0]["total"] == 10`.
  - `test_funil_semana_sem_leads_taxa_none`: semana com 0 leads → `taxa is None`.
  - `test_funil_etapas_sem_dado_indisponiveis`: sem `primeiro_contato_em` → `disponivel False` nas etapas `primeiro_contato` e `atendimento`, e `taxa_desde_anterior` delas `None`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** (semana = `date_trunc('week', criado_em AT TIME ZONE 'America/Sao_Paulo')`; motivo de perda com `etapa` = etapa atual do negócio perdido). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): leitura da tela Funil e regra de maturação"`.

### Task 5: Leitura da tela Mídia

**Files:**
- Modify: `services/leads_midia_painel.py`
- Test: `tests/test_leads_midia_painel.py`

**Interfaces:**
- Produces: `midia(cur, hoje: date, semanas: int = 12) -> dict` com `google` (por `utm_campaign`: `leads, matriculas, taxa`), `meta` (por `meta_ad_id`, com `ad_nome`, e somas por `ad_conjunto_nome` e `ad_campanha_nome`), `whatsapp_site` (`conversas_com_ref`, `matriculas`, `taxa`), cada bloco também por `curso` e `modalidade`, e cada um separando `maduras`/`maturando` com `semana_madura`.

- [ ] **Step 1: Write the failing tests:**
  - `test_midia_meta_soma_por_conjunto_e_campanha`: 3 anúncios, 2 no mesmo conjunto → soma do conjunto = soma dos anúncios.
  - `test_midia_google_taxa_none_sem_leads`.
  - `test_midia_whatsapp_so_conta_lead_com_ref`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement**; matrícula = linha com `matricula_em IS NOT NULL`; `modalidade` pode ser `NULL` (agrupa como "sem modalidade"). Se as colunas de `whatsapp_clique` ainda não estiverem confirmadas, `whatsapp_site` usa só `leads_midia.ref` e a rota informa `"fonte": "leads_midia.ref"`. **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): leitura da tela Mídia"`.

### Task 6: Consultas de aceite

**Files:**
- Create: `services/leads_midia_aceite.py`
- Test: `tests/test_leads_midia_aceite.py`

**Interfaces:**
- Produces: `aceite(dia: date) -> dict` com 4 itens `{"id", "titulo", "valor_painel", "valor_referencia", "diferenca_pct", "limite_pct", "ok": bool | None, "sql": str}`; `ok` é `None` quando a fonte de referência não está disponível. Funções puras: `diferenca_pct(a: int, b: int) -> float | None`, `dentro_do_limite(a: int, b: int, limite_pct: float) -> bool | None`.
- Itens: (1) leads Google do dia vs formulários da conta Google Ads, limite 10%; (2) leads Meta do dia vs conversas iniciadas no Meta, limite 15%; (3) matrículas do painel presentes em `matriculas_google` ≥ 95%; (4) toda conversa com `ref` tem linha em `whatsapp_clique` (esperado 100%).
- Referências dos itens 1 e 2: as que o usuário confirmar (hoje existem `campanhas_google` e `campanhas_meta` no Supabase; ver Em aberto do spec). Sem confirmação, `ok = None` e o motivo na resposta.

- [ ] **Step 1: Write the failing tests:** `diferenca_pct(110, 100) == 10.0`; `dentro_do_limite(110, 100, 10) is True`; `dentro_do_limite(116, 100, 15) is False`; `diferenca_pct(5, 0) is None`; item 3 com 94 de 100 → `ok False`, com 95 de 100 → `ok True`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** (cada item devolve também a SQL de conferência como texto, para o usuário rodar no seu cliente). **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): consultas de aceite"`.

### Task 7: Rotas, permissões e navegação

**Files:**
- Create: `routes/campanhas_midia.py`
- Modify: `app.py` (import e `app.register_blueprint(campanhas_midia_bp)`), `helpers.py` (`ALL_PAGES` ganha `"campanhas_midia"`), `navegacao.py` (`TELAS_FRONT_NOVO` e `GRUPOS["meta"] = ("meta-campaigns", "campanhas_midia")`)
- Test: `tests/test_campanhas_midia_rotas.py`

**Interfaces:**
- Consumes: Tasks 3–6.
- Produces: blueprint `campanhas_midia_bp` com `GET /api/campanhas-midia/hoje`, `/funil`, `/midia`, `/aceite?data=YYYY-MM-DD`, todas `@exige_pagina("campanhas_midia")`, JSON `{"ok": true, ...}`, cache de 3 min por rota, erro de conexão responde 502 com mensagem curta.

- [ ] **Step 1: Write the failing tests:** cliente Flask de teste (padrão de `tests/test_front_novo.py`), `monkeypatch` nos serviços: `/hoje` sem permissão → 403; com permissão → 200 e `ok True`; `/aceite?data=2026-12-xx` inválido → 400; exceção no serviço → 502.
- [ ] **Step 2: Run:** `pytest tests/test_campanhas_midia_rotas.py tests/test_permissao_rotas.py -v` → FAIL.
- [ ] **Step 3: Implement** a rota, o registro, `ALL_PAGES`, `TELAS_FRONT_NOVO` e o grupo `meta`. Se `tests/test_front_novo.py` exigir espelho com `frontend/src/telas.tsx`, fazer o espelho na Task 8.
- [ ] **Step 4: Run** `pytest tests/test_campanhas_midia_rotas.py tests/test_permissao_rotas.py -v` → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): rotas, permissão e navegação"`.

### Task 8: Tela React, menu "Campanhas"

**Files:**
- Create: `frontend/src/paginas/CampanhasMidia.tsx`, `frontend/src/paginas/CampanhasMidia.test.tsx`
- Modify: `frontend/src/telas.tsx` (lazy import e `campanhas_midia: CampanhasMidia`), `frontend/src/titulos.ts` (`campanhas_midia: "Campanhas"`), `frontend/src/paginas/configuracoes/permissoes.ts` (rótulo `campanhas_midia` e grupo `{ label: "Campanhas", section: "Operação", icon: "pie_chart", pages: ["meta-campaigns", "campanhas_midia"] }`), `templates/partials/_sidebar.html` (texto `Meta Ads · Campanhas` → `Campanhas`)

**Interfaces:**
- Consumes: as 4 rotas da Task 7, via `api` de `frontend/src/api.ts`.
- Produces: `export function CampanhasMidia()` com 3 abas (Hoje, Funil, Mídia). Hoje consulta de novo a cada 15 min (`refetchInterval: 15 * 60_000`); Funil e Mídia só ao abrir e em "Atualizar". Blocos com `disponivel: false` mostram "Indisponível: <motivo>", sem número. Semanas "ainda maturando" ficam numa tabela à parte com esse selo. Aba extra "Conferência" (só admin) mostra os 4 itens do aceite com o resultado do dia e a SQL.

- [ ] **Step 1: Write the failing tests** (padrão de `CampanhasMeta.test.tsx`, `abrirTela`): aba Hoje chama `/api/campanhas-midia/hoje`; bloco `disponivel:false` mostra "Indisponível" e não mostra "0"; semana maturando aparece sob o título "Ainda maturando"; sidebar/título da tela é "Campanhas".
- [ ] **Step 2: Run:** `cd frontend && npx vitest run src/paginas/CampanhasMidia.test.tsx` → FAIL.
- [ ] **Step 3: Implement** a página e os registros. Reaproveitar `Cartao`/estilos de `CampanhasMeta.tsx` e `hojeIso`/`somarDias` de `datas.ts`.
- [ ] **Step 4: Run** o teste da Step 2, depois `cd frontend && npm run typecheck && npx vitest run` → tudo PASS; `pytest tests/test_front_novo.py -v` → PASS.
- [ ] **Step 5: Commit** — `git commit -m "feat(campanhas): tela Campanhas (Hoje, Funil, Mídia) e menu renomeado"`.

### Task 9: Registro da decisão e verificação final

**Files:**
- Modify: `AGENTS.md` (nova entrada no topo de "Decisões técnicas", formato das existentes: data, pedido, regra, o que não muda)

- [ ] **Step 1:** Escrever a entrada `### 2026-12-08 — Campanhas (Google + Meta): leads_midia no google_ads`, incluindo: tabela e job, só `google_ads` na leitura, o que ficou de fora e por quê, regra de maturação de 10 dias, classificação de origem (siaa/organico) e `modalidade = nivel` como escolhas a confirmar. "Não muda": Dashboard Comercial, crédito de venda, rotas e tela `meta-campaigns`.
- [ ] **Step 2:** Rodar `pytest -q` (suíte inteira) e `cd frontend && npx vitest run && npm run typecheck`. Expected: sem falhas novas.
- [ ] **Step 3: Commit** — `git commit -m "docs(agents): decisão do painel Campanhas"` e `git push -u origin claude/serene-mendel-n3ws0b`.
- [ ] **Step 4 (feito pelo usuário, o container não alcança o Postgres):** no EasyPanel/máquina local, abrir `/app/campanhas_midia`, aba Conferência, e colar o resultado do dia dos 4 itens; rodar a primeira `sincronizar()` e conferir a contagem de `leads_midia` contra os negócios do Principal desde 01/10.

## Escolhas deste plano a confirmar (marcadas como minhas)

- `origem_lead`: `meta`/`google` pelo anúncio; `siaa` se o campo `origem` do negócio contém "siaa"; sem sinal de mídia = `organico`; o resto = `outras`.
- `modalidade` = `nivel` (grad/pos) da `matriculas_google`; só preenchida quando o lead tem matrícula.
- "Matrícula" do lead = RGM presente em `bwipo_painel_base`; a situação (EM CURSO, TRANSFERIDO) é guardada em `matricula_situacao`.
- Semana maturando = último dia da semana há menos de 10 dias.
