# Inadimplência – aba Histórico: plano de implementação

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Card "Inadimplentes – Histórico" no Upload Acadêmico e seletor Atual | Histórico na tela Inadimplência, com a recuperação das mensalidades antigas rodada a rodada (alunos devendo, valor em aberto, % recuperado, quem pagou × saiu do curso).

**Architecture:** Núcleo puro em Python (agrega por aluno, classifica contra a rodada anterior e o Matriculados, resume) + camada de banco com 4 tabelas próprias; tudo é calculado e gravado no upload, e as rotas de leitura só leem o pronto. Front React com componentes novos numa pasta própria; a aba Atual não muda.

**Tech Stack:** Python 3.14, Flask 3, psycopg2, openpyxl, pytest; React + TypeScript, @tanstack/react-query, chart.js 4.4.7, vitest 2.1.8.

**Spec:** `docs/superpowers/specs/2026-12-09-inadimplencia-historico-design.md` (ler antes; este plano argumenta a partir dela).

## Mudança de 09/12 (pedido do usuário depois do plano)

Sem Postgres local. As tabelas são criadas **direto no banco de produção** (o executor roda a criação) e a visualização usa o painel local apontando para produção. Por isso:
- **Task 0** vira só o script `scripts/painel_local.ps1`: usa o `.env` de sempre, com `AGENDADOR=nenhum` (nenhum job roda na máquina) e `DEV_SKIP_AUTH=1`. Sem instalar nada.
- **Task 2:** os testes de integração rodam no banco de produção **num schema temporário** (`inad_hist_teste_<aleatório>`, criado e apagado pela fixture, com cópias mínimas de `xl_snapshots`/`xl_rows`), só com `INAD_HIST_TEST_BANCO=1`. Depois dos testes, o executor cria as 4 tabelas reais em produção com `_ensure_inad_hist_tables()`.
- **Rodada simulada (data manual)** só nos testes do schema temporário. Em produção entra apenas a rodada real com as 5 planilhas; `INAD_HIST_PERMITIR_DATA` nunca é ligado com o banco de produção.
- Onde o plano diz "banco local" ou `INAD_HIST_TEST_DSN`, leia-se o acima.

## Global Constraints

- **Não mudar a aba Atual:** nada em `routes/inadimplencia.py`, nas rotas `/api/inadimplencia/*` existentes, em `xl_snapshots`/`xl_rows`, no card Inadimplentes do upload, nem no comportamento de `paginas/Inadimplencia.tsx` quando "Atual" está selecionado.
- Nada pesado dentro de request de leitura (gunicorn com 4 threads): leitura só em `inad_hist_resumo`/`inad_hist_aluno`.
- LGPD: gravar só RGM (dígitos), nome, polo, curso, valores, situação. **Nunca** CPF, celular, WhatsApp, e-mails.
- Situações (texto exato no banco): `devendo`, `pagou`, `saiu`, `sem_matricula`, `entrou`.
- Rodada = data do upload em BRT (`helpers.BRT`); mesma competência no mesmo dia substitui.
- Data de rodada manual só com a variável de ambiente `INAD_HIST_PERMITIR_DATA=1` (teste local); sem ela, enviar `data_rodada` → 400.
- O painel local aponta para produção (pedido de 09/12), sempre com `AGENDADOR=nenhum` e sem `INAD_HIST_PERMITIR_DATA`.
- Trabalho na branch local `william-inad-historico`, enviada para `origin/William` (`git push origin HEAD:William`). Merge na `master` só com ok do usuário.
- Nova decisão registrada no topo do `AGENTS.md` (formato do arquivo).
- Testes locais (pytest + vitest + painel em localhost) antes de cada commit, a pedido do usuário.

## Review Focus

1. Mesmo aluno com 2+ títulos na competência (ex.: MENSALIDADE + "PGTO. A MENOR"): conta 1 aluno, valor somado — teste `test_agrega_titulos_do_mesmo_aluno` (Task 1).
2. Planilha com a linha de total no fim (sem vencimento, sem RGM): ignorada, não vira aluno — teste `test_ignora_linha_de_total` (Task 1).
3. Upload com um arquivo bom e um de competência mista: o bom grava, o ruim volta com erro, status 200 — teste `test_upload_parcial_grava_o_bom` (Task 3).
4. Reenviar a mesma competência no mesmo dia: substitui, não duplica nem reclassifica contra si mesma — teste `test_reenvio_no_mesmo_dia_substitui` (Task 2, banco local).
5. `data_rodada` anterior à última rodada (teste local): recusada com 400 — teste `test_data_rodada_nao_volta_no_tempo` (Task 3).

---

### Task 0: Ambiente local (Postgres no PC)

**Files:**
- Create: `scripts/painel_local.ps1` (sem segredos; só define variáveis da sessão e roda o painel)
- Modify: `.gitignore` só se precisar ignorar algum arquivo local novo

- [ ] **Step 1: Pedir o ok do usuário para baixar e instalar o Postgres**, dizendo antes: pacote `PostgreSQL.PostgreSQL.17` via `winget` (origem: EnterpriseDB, ~350 MB). Sem o ok, parar.
- [ ] **Step 2: Instalar e criar o banco** `dcz_sync_local` (usuário `postgres`, senha local escolhida pelo usuário e guardada só na máquina dele).
- [ ] **Step 3: Escrever `scripts/painel_local.ps1`**: lê a senha local de `$env:PAINEL_LOCAL_PG_PASS`, define `DB_HOST=localhost`, `DB_NAME=dcz_sync_local`, `DB_USER=postgres`, `DB_PASS`, e os mesmos valores em `KOMMO_PG_HOST/KOMMO_PG_DB/KOMMO_PG_USER/KOMMO_PG_PASS` e `DISPAROS_DB_NAME=dcz_sync_local`; `AGENDADOR=nenhum`; `DEV_SKIP_AUTH=1`; `INAD_HIST_PERMITIR_DATA=1`; roda `python app.py`. Antes de rodar, aborta se `DB_HOST` não for `localhost`.
- [ ] **Step 4: Rodar o script e abrir `http://127.0.0.1:5001/app/update`.** Esperado: o boot cria as tabelas no banco local, o painel abre logado como admin "dev". Anotar (não corrigir) o que falhar fora do escopo.
- [ ] **Step 5: Pedir ao usuário um arquivo de Matriculados** e enviá-lo pelo card Matriculados local. Esperado: snapshot `matriculados` no banco local.
- [ ] **Step 6: Commit** `chore(local): script do painel com Postgres local (sem segredos)`.

### Task 1: Núcleo puro (agregar, classificar, resumir)

**Files:**
- Create: `services/inad_historico.py`
- Test: `tests/test_inad_historico_nucleo.py`

**Interfaces:**
- Produces:
  - `SITUACOES = ("devendo", "pagou", "saiu", "sem_matricula", "entrou")`
  - `@dataclass(frozen=True) AlunoAberto(rgm: str, nome: str, polo: str, curso: str, valor: float, qtd_titulos: int)`
  - `@dataclass(frozen=True) AlunoRodada(rgm, nome, polo, curso, valor_aberto: float, qtd_titulos: int, valor_anterior: float | None, valor_base: float | None, em_base: bool, mudou: bool, situacao: str, situacao_matriculado: str | None)`
  - `agregar_por_aluno(entries: list[dict]) -> dict[str, AlunoAberto]` — entries no formato de `routes.upload._parse_alunos_mensalidade_aberto` (`rgm_digits`, `aluno`, `polo`, `curso`, `vencimento`, `valor` como texto).
  - `situacao_por_rgm(linhas: Iterable[tuple[str, str]]) -> dict[str, str]` — (rgm_digits, situacao) do Matriculados; `"EM CURSO"` vence; senão a primeira não vazia.
  - `classificar(anterior: list[AlunoRodada] | None, atual: dict[str, AlunoAberto], matriculados: dict[str, str]) -> list[AlunoRodada]`
  - `resumir(alunos: list[AlunoRodada]) -> dict[str, float | int]`

Regras de `classificar` (determinam o código; seguir à risca):

| Caso | situacao | em_base | mudou | valor_aberto | valor_anterior | valor_base |
|---|---|---|---|---|---|---|
| `anterior is None`, RGM em `atual` | devendo | True | False | atual | None | atual |
| em `atual`; na anterior como devendo/entrou | devendo | herda | False | atual | anterior.valor_aberto | herda |
| em `atual`; na anterior como pagou/saiu/sem_matricula | entrou | herda | True | atual | anterior.valor_anterior | herda |
| em `atual`; ausente da anterior | entrou | False | True | atual | None | None |
| fora de `atual`; na anterior como devendo/entrou | pagou se matriculados[rgm]=="EM CURSO"; saiu se tem outra situação; sem_matricula se ausente | herda | True | 0 | anterior.valor_aberto | herda |
| fora de `atual`; na anterior como pagou/saiu/sem_matricula | herda | herda | False | 0 | herda | herda |

Campos de `resumir` (nomes exatos, usados pelo banco e pelo front): `alunos_devendo` (devendo+entrou), `valor_aberto`, `media_por_aluno`, `pagaram_rodada`, `valor_pago_rodada` (Σ valor_anterior dos pagou com mudou), `sairam_rodada`, `sem_matricula_rodada`, `entraram_rodada`, `pagaram_total`, `sairam_total`, `sem_matricula_total`, `valor_recuperado` (Σ valor_anterior de todos pagou), `base_alunos`, `base_valor` (Σ valor_base dos em_base), `pct_recuperado_alunos` (100 × em_base&pagou ÷ base_alunos, 2 casas), `pct_recuperado_valor` (100 × Σ valor_base de em_base&pagou ÷ base_valor, 2 casas). Divisão por zero → 0.

- [ ] **Step 1: Escrever os testes**
  - `test_agrega_titulos_do_mesmo_aluno`: 2 entries mesmo `rgm_digits` valores "100.5" e "20" → 1 aluno, `valor == 120.5`, `qtd_titulos == 2`.
  - `test_ignora_linha_de_total`: entry com `vencimento == ""` e `rgm_digits == ""` → fora.
  - `test_primeira_rodada_todos_devendo`: `classificar(None, {...2 alunos}, {})` → 2 `devendo`, `em_base` True, `resumir` → `pct_recuperado_alunos == 0`, `base_alunos == 2`.
  - `test_quem_sai_pagou_saiu_ou_sem_matricula`: anterior com A, B, C devendo; atual vazio; matriculados `{"A": "EM CURSO", "B": "CANCELADO"}` → A pagou, B saiu, C sem_matricula, todos `mudou`.
  - `test_saida_carrega_nas_rodadas_seguintes`: rodar `classificar` de novo sobre o resultado anterior com atual vazio → mesmas situações, `mudou` False, `pagaram_rodada == 0`, `pagaram_total == 1`.
  - `test_quem_volta_entra_de_novo_e_derruba_o_pct`: A pagou na rodada 2, volta na 3 → `entrou`, `em_base` True, `pct_recuperado_alunos` cai para 0.
  - `test_novo_aluno_nao_mexe_na_base`: RGM novo na rodada 2 → `entrou`, `em_base` False, `base_alunos` igual.
  - `test_pct_valor_usa_valor_da_primeira_rodada`: A base 100, devendo 133 na rodada 2, sai pagando na 3 → `valor_recuperado == 133`, `pct_recuperado_valor` calculado com 100.
  - `test_situacao_por_rgm_em_curso_vence`: [("1","TRANCADO"),("1","EM CURSO")] → `{"1": "EM CURSO"}`.
- [ ] **Step 2: Rodar e ver falhar:** `python -m pytest tests/test_inad_historico_nucleo.py -q` → falha de import.
- [ ] **Step 3: Implementar** `services/inad_historico.py` com as assinaturas acima (sem Flask, sem banco).
- [ ] **Step 4: Rodar e ver passar:** mesmo comando → todos PASS.
- [ ] **Step 5: Commit** `feat(inad-historico): núcleo de classificação e resumo`.

### Task 2: Tabelas e camada de banco

**Files:**
- Modify: `db.py` (nova `_ensure_inad_hist_tables()` no padrão de `_ensure_xl_snapshots_table`); `app.py` (chamar no boot junto das outras `_ensure_*`)
- Create: `services/inad_historico_db.py`
- Test: `tests/test_inad_historico_db.py` (integração; `pytest.skip` se `INAD_HIST_TEST_DSN` não estiver definido; a fixture recusa DSN que não seja `localhost`)

**Interfaces:**
- Consumes: `AlunoRodada`, `resumir` (Task 1).
- Produces (todas recebem um cursor psycopg2; quem chama faz commit):
  - `rodada_do_dia(cur, data: date, usuario: str | None) -> int`
  - `ultima_rodada(cur) -> tuple[int, date] | None`
  - `alunos_da_rodada_anterior(cur, competencia: str, antes_de: date) -> list[AlunoRodada] | None` — da rodada mais recente com essa competência e `data < antes_de`.
  - `matriculados_do_momento(cur) -> tuple[int | None, dict[str, str]]` — último `xl_snapshots` tipo `matriculados`; `situacao_por_rgm` sobre `xl_rows.data->>'rgm_digits'`, `data->>'situacao'`.
  - `gravar_competencia(cur, rodada_id: int, competencia: str, arquivo: str, titulos: int, usuario: str | None, matriculados_snapshot_id: int | None, alunos: list[AlunoRodada], resumo: dict) -> None` — apaga antes as linhas de (rodada_id, competencia) nas 3 tabelas filhas.
  - `listar_rodadas(cur) -> list[dict]` → `[{"id", "data": "YYYY-MM-DD", "arquivos": [{"competencia", "nome", "titulos", "enviado_em"}]}]`, mais recente primeiro.
  - `linhas_resumo(cur, rodada_ids: list[int] | None, competencias: list[str] | None) -> list[dict]` → cada linha: `rodada_id`, `data`, `competencia` + campos de `resumir`.
  - `alunos_pagina(cur, rodada_id: int, competencia: str | None, situacao: str | None, pagina: int, por_pagina: int = 50) -> tuple[list[dict], int]`
  - `apagar_ultima_rodada(cur, rodada_id: int) -> bool` — False se não for a última.

DDL (nomes exatos): `inad_hist_rodada(id SERIAL PK, data DATE UNIQUE NOT NULL, criado_em TIMESTAMPTZ DEFAULT NOW(), criado_por TEXT)`; `inad_hist_arquivo(rodada_id INT REFERENCES inad_hist_rodada(id) ON DELETE CASCADE, competencia TEXT, nome TEXT, titulos INT, enviado_em TIMESTAMPTZ DEFAULT NOW(), enviado_por TEXT, matriculados_snapshot_id INT, PK(rodada_id, competencia))`; `inad_hist_aluno(rodada_id …CASCADE, competencia TEXT, rgm TEXT, nome TEXT, polo TEXT, curso TEXT, valor_aberto NUMERIC(12,2), qtd_titulos INT, valor_anterior NUMERIC(12,2), valor_base NUMERIC(12,2), em_base BOOLEAN, mudou BOOLEAN, situacao TEXT CHECK (situacao IN (...SITUACOES)), situacao_matriculado TEXT, PK(rodada_id, competencia, rgm))` + índice `(rodada_id, competencia, situacao)`; `inad_hist_resumo(rodada_id …CASCADE, competencia TEXT, <um campo por chave de resumir, NUMERIC(14,2) para valores/pct, INT para contagens>, PK(rodada_id, competencia))`. Sem tabela de títulos individuais (decisão do plano).

- [ ] **Step 1: Escrever os testes de integração** (fixture cria schema `inad_hist_teste` isolado ou limpa as 4 tabelas antes de cada teste):
  - `test_grava_e_le_uma_competencia`: grava agosto com 2 alunos → `listar_rodadas` tem 1 rodada com `2026-08`; `linhas_resumo` devolve `alunos_devendo == 2`.
  - `test_reenvio_no_mesmo_dia_substitui`: grava agosto 2× na mesma rodada (3 alunos na segunda) → 3 linhas em `inad_hist_aluno`, 1 em `inad_hist_resumo`.
  - `test_rodada_anterior_e_por_competencia`: rodada 01/12 com agosto, 05/12 com setembro → `alunos_da_rodada_anterior(cur, "2026-08", date(2026,12,10))` devolve a de 01/12.
  - `test_matriculados_do_momento_pega_o_ultimo_snapshot`.
  - `test_apaga_so_a_ultima`: duas rodadas → apagar a primeira devolve False; a última devolve True e some com cascade.
  - `test_alunos_pagina_filtra_situacao_e_conta_total`.
- [ ] **Step 2: Rodar e ver falhar:** `$env:INAD_HIST_TEST_DSN="postgresql://postgres:<senha local>@localhost/dcz_sync_local"; python -m pytest tests/test_inad_historico_db.py -q` → falha de import. Sem a variável → todos SKIPPED.
- [ ] **Step 3: Implementar** `_ensure_inad_hist_tables` + `services/inad_historico_db.py`; chamar no `app.py`.
- [ ] **Step 4: Rodar e ver passar** (com a variável) e a suíte toda sem a variável: `python -m pytest -q -p no:cacheprovider` → nada quebra.
- [ ] **Step 5: Commit** `feat(inad-historico): tabelas e camada de banco`.

### Task 3: Upload

**Files:**
- Create: `routes/inad_historico.py` (blueprint `inad_historico`); registrar no `app.py`
- Test: `tests/test_inad_historico_rotas.py`

**Interfaces:**
- Consumes: Tasks 1–2; de `routes/upload.py`: `_detect_inadimplentes_format`, `_parse_alunos_mensalidade_aberto`, `_compute_competencia_predominante` (importar, não copiar).
- Produces: `POST /api/inadimplencia/historico/upload`, `@exige_pagina("update")`. Form: `files` (vários .xlsx/.xlsm), opcional `data_rodada` (YYYY-MM-DD, só com `INAD_HIST_PERMITIR_DATA=1`). Resposta: `{"ok": true, "rodada": {"id", "data"}, "arquivos": [{"nome", "competencia", "titulos", "alunos", "pagaram", "sairam", "sem_matricula", "entraram"} | {"nome", "erro"}]}`; 200 se ao menos um arquivo gravou, 400 se nenhum. Cada arquivo numa transação própria; arquivo salvo em pasta temporária e apagado no fim.
- Função interna `ler_arquivo(caminho: str, nome: str) -> tuple[str, list[dict]]` (competência, entries sem a linha de total); formato diferente de "novo" → `ValueError("Use a planilha 'Alunos com mensalidade em aberto'.")`.

- [ ] **Step 1: Testes** (Flask test client; `services.inad_historico_db` trocado por um falso em memória; `DEV_SKIP_AUTH` desligado e sessão de admin montada como nos testes de permissão existentes; planilhas pequenas geradas com openpyxl em `tmp_path` com as colunas da spec):
  - `test_upload_grava_por_competencia`: 2 arquivos (agosto, setembro) → 2 itens com `competencia` certa, `alunos` certos.
  - `test_upload_parcial_grava_o_bom`: 1 bom + 1 com 50% agosto/50% setembro → 200, um item com `erro` contendo "competência predominante".
  - `test_upload_sem_arquivo_valido_400`.
  - `test_data_rodada_so_com_a_variavel`: sem a variável + `data_rodada` → 400.
  - `test_data_rodada_nao_volta_no_tempo`: com a variável, data anterior à última rodada → 400.
  - `test_upload_exige_pagina_update`: usuário sem `update` → 403.
- [ ] **Step 2: Ver falhar** (`python -m pytest tests/test_inad_historico_rotas.py -q`).
- [ ] **Step 3: Implementar** a rota e `ler_arquivo`.
- [ ] **Step 4: Ver passar** + `python -m pytest tests/test_permissao_rotas.py -q` (a rota nova tem `@exige_pagina`, então não entra no `PAGINAS_POR_ENDPOINT` nem muda a contagem).
- [ ] **Step 5: Teste local:** painel local (Task 0), enviar as 5 planilhas de `C:\Users\user\Documents\att\Nova pasta (2)` via `curl`/form. Esperado (spec §6): agosto 1.748 títulos / 1.747 alunos / R$ 504.773,14; setembro 2.565 / 2.521; outubro 3.310 / 3.287; novembro 4.464 / 4.448; dezembro 13.650 / 13.606.
- [ ] **Step 6: Commit** `feat(inad-historico): upload das planilhas do histórico`.

### Task 4: Rotas de leitura, exportação e apagar

**Files:**
- Modify: `routes/inad_historico.py`
- Test: `tests/test_inad_historico_rotas.py`

**Interfaces:**
- Consumes: Task 2.
- Produces (`@exige_pagina("inadimplencia")`, exceto o DELETE com `@so_admin`):
  - `GET /api/inadimplencia/historico/rodadas` → `{"rodadas": listar_rodadas(...)}`.
  - `GET /api/inadimplencia/historico/resumo?rodadas=1,2&competencias=2026-08,2026-09` → `{"rodadas": [{"id","data"}], "competencias": [{"value","label"}], "series": [{"competencia","label","pontos": [{"rodada_id","data", <campos de resumir>}]}], "posicao": {"data", "cartoes": {"alunos_devendo","valor_aberto","pagaram","valor_pago","sairam","sem_matricula","entraram","valor_recuperado"}, "tabela": [{"competencia","label", <campos de resumir>}]}}`. Posição = data da rodada mais recente do filtro; para cada competência, sua última rodada ≤ essa data; cartões somam as linhas da posição (`pagaram` = Σ `pagaram_rodada` etc., `valor_recuperado` = Σ `valor_recuperado`). Rótulo da competência igual ao da Atual ("Agosto/2026").
  - `GET /api/inadimplencia/historico/alunos?rodada=&competencia=&situacao=&pagina=` → `{"alunos": [...], "total", "pagina", "por_pagina": 50}`; `&formato=csv` → CSV `;` UTF-8 com BOM, colunas `RGM;Nome;Polo;Curso;Competência;Valor em aberto;Valor anterior;Situação;Situação no Matriculados`, `Content-Disposition: attachment; filename=inadimplencia_historico_<data>.csv`.
  - `DELETE /api/inadimplencia/historico/rodada/<int:rodada_id>` → 200 `{"ok": true}`; 409 se não for a última.
- [ ] **Step 1: Testes:** `test_resumo_monta_series_e_posicao` (rodada 1 com ago+set, rodada 2 só ago → posição usa ago da 2 e set da 1); `test_resumo_filtra_competencias`; `test_alunos_csv_sem_cpf_telefone_email` (cabeçalho exato e nenhum campo extra); `test_apagar_so_admin` (não admin → 403); `test_apagar_nao_ultima_409`; `test_leitura_exige_pagina_inadimplencia`.
- [ ] **Step 2: Ver falhar.** **Step 3: Implementar.** **Step 4: Ver passar** + suíte toda.
- [ ] **Step 5: Teste local:** com as 5 planilhas e uma segunda rodada simulada (`data_rodada` +30 dias, com agosto sem 10 alunos que estão EM CURSO no Matriculados local), `GET resumo` mostra `pagaram == 10` em agosto.
- [ ] **Step 6: Commit** `feat(inad-historico): leitura, exportação e apagar rodada`.

### Task 5: Card no Upload Acadêmico

**Files:**
- Create: `frontend/src/paginas/update/CartaoInadHistorico.tsx`
- Modify: `frontend/src/paginas/Update.tsx` (exportar `Zona`; renderizar o card novo na grade, depois de "Inadimplentes")
- Test: `frontend/src/paginas/update/CartaoInadHistorico.test.tsx`

**Interfaces:**
- Consumes: `POST /api/inadimplencia/historico/upload`, `GET /api/inadimplencia/historico/rodadas` (Tasks 3–4); `api` de `src/api.ts`.
- Produces: `export function CartaoInadHistorico(): JSX.Element`. Título "Inadimplentes – Histórico", aceita `.xlsx,.xlsm`, múltiplos. Depois do envio, uma linha por arquivo (`✓ Agosto/2026 · 1.748 títulos · 10 pagaram` ou `✗ nome: erro`) e o rodapé "Última rodada: dd/mm/aaaa".
- [ ] **Step 1: Testes** (fetch mockado como em `Update.test.tsx`): mostra a última rodada; envia `files` e mostra resultado por arquivo; mostra o erro de um arquivo sem esconder os bons.
- [ ] **Step 2: Ver falhar:** `cd frontend; npx vitest run src/paginas/update` . **Step 3: Implementar.** **Step 4: Ver passar** + `npx vitest run src/paginas/Update.test.tsx` (card antigo intacto).
- [ ] **Step 5: Teste local:** `npm run build` e conferir o card no painel local.
- [ ] **Step 6: Commit** `feat(inad-historico): card no Upload Acadêmico`.

### Task 6: Seletor Atual | Histórico e a tela Histórico

**Files:**
- Create: `frontend/src/paginas/inadimplencia/recuperacao/{tipos.ts,Recuperacao.tsx,GraficoRecuperacao.tsx,ListaAlunos.tsx}`
- Modify: `frontend/src/paginas/Inadimplencia.tsx` (estado `aba: "atual" | "historico"`; seletor antes de "Limpar"; com "historico", renderiza só `<Recuperacao />` no lugar dos filtros e seções da Atual)
- Test: `frontend/src/paginas/inadimplencia/recuperacao/Recuperacao.test.tsx`; `frontend/src/paginas/Inadimplencia.test.tsx` (acrescentar)

**Interfaces:**
- Consumes: rotas da Task 4; `useGrafico`, `cor`, `hexRgba` de `inadimplencia/grafico.ts`; `Cartao`, `Indicador`, `MensagemCartao` de `inadimplencia/comum.tsx`; `fmt` de `formato.ts`.
- Produces: `GraficoRecuperacao({ titulo, series, campo, formato, tooltipExtra? })` com `campo: "alunos_devendo" | "valor_aberto" | "pct_recuperado_alunos"`; X = datas das rodadas (dd/mm/aa), uma linha por competência. Gráfico 2 com tooltip "média por aluno"; gráfico 3 com tooltip mostrando também `pct_recuperado_valor`.
- Filtros do Histórico: **Upload** (lista de datas das rodadas com checkbox, todas marcadas por padrão), **Competência** (todas por padrão), **Aplicar**. Seletor visível nas duas abas, rótulos exatos "Atual" e "Histórico".
- Cartões: "Devendo", "Pagaram", "Saíram do curso", "Sem matrícula encontrada", "Valor recuperado". Tabela por competência (base → posição, pagaram_total, sairam_total, sem_matricula_total, valor_recuperado, % alunos, % valor). Lista com abas "Pagou", "Saiu do curso", "Sem matrícula", "Devendo", "Entrou de novo", paginação e botão "Exportar".
- Notas fixas (texto exato): "“Pagou” inclui acordos e renegociações: a planilha não diferencia." e "O valor em aberto inclui juros e pode subir mesmo com alunos pagando."
- [ ] **Step 1: Testes:** em `Inadimplencia.test.tsx`, `"Atual" continua igual por padrão` (mesmas chamadas de API de antes) e `"Histórico" troca os filtros e não chama as rotas da Atual depois da troca`; em `Recuperacao.test.tsx`, cartões com os números do resumo mockado, 3 gráficos montados, lista troca de aba e chama `situacao=pagou`, "Exportar" aponta para `formato=csv`, estado vazio "Nenhuma rodada enviada ainda".
- [ ] **Step 2: Ver falhar.** **Step 3: Implementar.** **Step 4: Ver passar:** `npx vitest run` (suíte inteira do front).
- [ ] **Step 5: Teste local:** `npm run build`; no painel local, a Atual igual a produção (mesmos cartões e gráficos), o Histórico com as rodadas da Task 4; screenshot para o usuário.
- [ ] **Step 6: Commit** `feat(inad-historico): aba Histórico na Inadimplência`.

### Task 7: Fechamento

**Files:** `AGENTS.md` (entrada nova no topo); `docs/superpowers/specs/2026-12-09-inadimplencia-historico-design.md` (marcar status "aprovado/implementado" e corrigir a menção a `sql/schema.sql`, que não existe: o DDL fica em `db.py`).

- [ ] **Step 1:** Entrada no `AGENTS.md` (data, pedido, regra, o que não muda, testes).
- [ ] **Step 2:** Suítes completas: `python -m pytest -q -p no:cacheprovider` (com e sem `INAD_HIST_TEST_DSN`) e `cd frontend; npx vitest run; npm run build`.
- [ ] **Step 3:** Teste local ponta a ponta mostrado ao usuário (Atual intacta, upload, Histórico, exportação, apagar a última rodada).
- [ ] **Step 4:** Commit e `git push origin HEAD:William`; abrir PR `William → master` só com o ok do usuário.
