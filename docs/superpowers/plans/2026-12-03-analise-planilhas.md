# Análise de planilhas grandes — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Uma planilha grande anexada ao chat vira uma base consultável no worker do assistente. O modelo responde qualquer pergunta sobre ela com consultas somente leitura, cruzando com referências do painel no escopo de cada usuário.

**Architecture:**
- **Painel:** um job gera as referências como CSV gzip numa tabela do `dcz_sync`, e uma rota interna do gateway entrega o arquivo pronto.
- **Worker do assistente:**
  - prepara a planilha (Parquet e perfil);
  - baixa e guarda em cache as referências, aplicando o escopo;
  - roda cada consulta numa conexão DuckDB nova e isolada.
- **API:** expõe ao modelo as ferramentas `planilha_consultar` e `planilha_referencias`, que pedem ao worker pela fila do Redis.

**Tech Stack:** Flask + psycopg2 + APScheduler (painel); FastAPI + asyncpg + Redis + DuckDB + openpyxl (serviço); React + TS + vitest.

**Spec:** `docs/superpowers/specs/2026-12-03-analise-planilhas-design.md`

## Global Constraints

- Modo análise: XLSX ou CSV com **mais de 300 linhas de dados** (`AI_PLANILHAS_MIN_LINHAS=300`). Até 300 linhas, segue o fluxo de texto atual.
- Limites: até 15 MB (`AI_UPLOAD_MAX_MB`) e 200.000 linhas (`AI_PLANILHAS_MAX_LINHAS`). Acima disso, aviso claro.
- Tudo roda no `assistente-ia-worker` (uma réplica). A API só repassa pela fila do Redis e espera até 90 s (`AI_PLANILHAS_ESPERA_S`). A preparação espera até 45 s (`AI_PLANILHAS_PREPARO_S`).
- Cache local do worker em `AI_PLANILHAS_DIR` (padrão `/tmp/dczai-planilhas`). O Parquet é refeito a partir de `ai_attachment_blobs.original` se sumir.
- Consulta:
  - uma conexão DuckDB nova por consulta;
  - tabelas carregadas antes de `SET enable_external_access=false` e `SET lock_configuration=true`;
  - uma única instrução SELECT/WITH, citando só `p<n>`, `p<n>_<aba>`, `planilha` e `ref_*`;
  - `memory_limit` de 512 MB, 2 threads, 20 s (`AI_PLANILHAS_TIMEOUT_S`), interrompida com `interrupt()`;
  - no máximo 2 consultas ao mesmo tempo no worker (`AI_PLANILHAS_CONCORRENCIA`).
- Para o modelo: até 200 linhas e 30.000 caracteres, com o total de linhas. **A máscara roda sobre os valores do resultado.** A exportação, com `exportar=true`, gera XLSX de até 100.000 linhas (`AI_PLANILHAS_EXPORT_MAX`), sem máscara para as colunas da planilha.
- CPF, telefone e e-mail do painel **nunca saem do painel**. As referências trazem só `cpf_hash`, `telefone_hash` e `email_hash`: HMAC-SHA256 em hex com a chave `ASSISTENTE_IA_REF_HASH_KEY`, igual nos dois lados. Normalização:
  - CPF: só dígitos, completado com zeros à esquerda até 11;
  - telefone: só dígitos, sem o 55 inicial quando sobram 10 ou 11;
  - e-mail: `strip().lower()`.
- Nomes das tabelas: as planilhas da conversa viram `p1`, `p2`, … na ordem de envio, e `p<n>_<aba_slug>` quando há mais de uma aba; `planilha` é atalho para a mais recente.
- Referências:
  - `ref_envios`;
  - `ref_envio_matriculados`, `ref_envio_inadimplentes`, `ref_envio_acesso_ava`, `ref_envio_sem_rematricula`, `ref_envio_concluintes`, `ref_envio_lista_alunos` (o último envio **de cada nível**, com `nivel` e `envio_id`);
  - `ref_disparador_matriculados`;
  - `ref_vendas`;
  - `ref_bwipo_negocios` (só o Pipeline Principal);
  - `ref_bwipo_contatos`.
- Quem acessa cada referência:
  - acadêmicas e de envios: nível **total** em `academico` (`financeiro` para inadimplentes);
  - `ref_vendas`: `vendas` total, ou filtrada pelo dono;
  - `ref_bwipo_*`: `crm_leitura` total, ou filtrada pelo dono ou responsável.
- Permissão nova `planilhas` ("Analisar planilhas grandes"): admin total, coordenador equipe, consultor bloqueado. Ela só liga as ferramentas.
- Uma referência sem acesso aparece como "sem acesso". O modelo nunca conclui "não está no painel" a partir dela.
- Textos em português. Nunca commitar `.env`. Branch `William`.

## Review Focus

1. **Excel com cabeçalho fora da primeira linha** (título ou linhas vazias no topo) e **colunas com nome repetido ou vazio**: o perfil precisa sair utilizável, com a primeira linha não vazia como cabeçalho, `coluna_2` para nome repetido e `coluna_<n>` para nome vazio. Teste na Task 2.
2. **Datas do Excel em número serial ou texto `dd/mm/aaaa`** (como "Data Matrícula"): viram DATE quando 90% ou mais dos valores não vazios convertem; senão ficam texto. Teste na Task 2.
3. **SQL que tenta fugir** (`SELECT * FROM read_csv('/etc/passwd')`, `COPY`, `ATTACH`, `PRAGMA`, `INSTALL`, `; DROP`, um comentário escondendo uma segunda instrução, tabela fora da lista): recusado com mensagem em português, sem executar nada. Teste na Task 3.
4. **CPF que escapa da máscara**: renomeado (`SELECT cpf AS x`), concatenado (`nome || ' ' || cpf`) ou com zero à esquerda perdido (número 1234567890). Tudo vai mascarado ao modelo. Teste na Task 3.
5. **A planilha ainda preparando quando chega a pergunta, ou o worker fora**: o modelo recebe "a planilha ainda está sendo preparada; tente de novo em instantes" ou "o processador de planilhas não respondeu". Nunca recebe um erro cru. Teste na Task 5.

---

### Task 1: Painel — referências geradas e rota interna

**Files:**
- Create: `services/assistente_referencias.py`
- Modify: `routes/assistente_ia.py` (nova rota), `app.py` (registrar o job), `.env.example` (variável `ASSISTENTE_IA_REF_HASH_KEY`)
- Test: `tests/test_assistente_referencias.py`

**Interfaces:**
- Produces:
  - Tabela `assistente_referencias(nome TEXT PRIMARY KEY, versao TEXT NOT NULL, linhas INTEGER NOT NULL, colunas JSONB NOT NULL, gerado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(), conteudo BYTEA NOT NULL)`, criada por `garantir_tabela()`.
  - `def hash_pii(tipo: str, valor, chave: bytes) -> str | None`, com a normalização das Global Constraints. Devolve `None` para valor vazio.
  - `def fontes() -> dict[str, Callable[[cursor], tuple[str, list[str], Iterable[tuple]]]]`: nome → função que devolve `(versao, colunas, linhas)`. A versão é a impressão digital da fonte: `max(id)` e contagem para envios, `max(updated_at)` e contagem para Bwipo, `built_at` para `bwipo_painel_base`, último snapshot para o Disparador.
  - `def gerar(nomes: list[str] | None = None) -> dict[str, str]`: gera e grava só as referências cuja versão mudou. Devolve nome → `"gerada" | "igual" | "erro: <motivo>"`.
  - `def register_job(scheduler)`: roda `gerar()` a cada 5 min (`ASSISTENTE_IA_REF_MIN`, padrão 5), pelo `Agendador` com a trava de job.
  - Rota `GET /api/assistente/interno/referencias/<nome>?versao=<v>`:
    - autenticada como as outras rotas internas (`_servico()`, e o usuário do token precisa ter a página `assistente_ia`);
    - responde 304 se `versao` é igual à atual, 404 se o nome não está no catálogo ou ainda não foi gerado;
    - senão 200 com `Content-Type: application/gzip`, cabeçalhos `X-Ref-Versao` e `X-Ref-Linhas`, e corpo em CSV gzip UTF-8 com cabeçalho.
- Colunas por referência (nunca CPF, telefone ou e-mail em claro):
  - `ref_envios`: `envio_id, tipo, nivel, arquivo, linhas, enviado_em`;
  - `ref_envio_<tipo>`: `envio_id, nivel, enviado_em, rgm, nome, situacao, polo, curso, ciclo, cpf_hash` e as demais chaves não sensíveis de `xl_rows.data` (incluir `dias_atraso` e `valor` para inadimplentes quando existirem);
  - `ref_disparador_matriculados`: `rgm, nome, situacao, polo, curso, cpf_hash, telefone_hash, email_hash, enviado_em`;
  - `ref_vendas`: `rgm, nome, situacao, data_matricula, polo, nivel, ciclo, tipo_matricula, dono_key, dono_nome, fonte`;
  - `ref_bwipo_negocios`: `numero, titulo, etapa, ganho, dono_bwipo_id, dono_nome, rgm, telefone_hash, criado_em, atualizado_em`;
  - `ref_bwipo_contatos`: `numero, nome, responsavel_bwipo_id, responsavel_nome, rgm, cpf_hash, telefone_hash, email_hash, criado_em`.
  - Confira os nomes reais das colunas em `db.py`, `routes/upload.py`, `routes/bwipo_sync.py` e `routes/dashboard.py`.

- [ ] **Step 1: Testes que falham** (com o banco de teste do painel; veja como `tests/test_assistente_ia.py` monta o ambiente):
  - `test_hash_pii_vetores`: `hash_pii("cpf", "123.456.789-09", b"k") == hmac.new(b"k", b"12345678909", "sha256").hexdigest()`; `hash_pii("cpf", 1234567890, b"k")` usa `"01234567890"`; `hash_pii("telefone", "+55 (11) 98888-7777", b"k")` usa `"11988887777"`; `hash_pii("email", " A@B.COM ", b"k")` usa `"a@b.com"`; `hash_pii("cpf", "", b"k") is None`.
  - `test_gerar_so_quando_muda`: com 2 snapshots de matriculados (níveis `None` e `"POS"`), `gerar(["ref_envio_matriculados"])` devolve `"gerada"` e a referência tem linhas dos **dois** níveis. Uma segunda chamada devolve `"igual"`.
  - `test_referencia_sem_pii`: o CSV de `ref_bwipo_contatos` não tem colunas `cpf`, `telefone` nem `email`, e nenhum valor casa `\d{11}` ou `@`.
  - `test_rota_referencia`: sem token → 401; usuário sem a página → 403; nome desconhecido → 404; `?versao=` igual → 304; senão 200 com `X-Ref-Versao` e CSV gzip legível.
- [ ] **Step 2: Rodar** `python -m pytest -q tests/test_assistente_referencias.py` na raiz → FAIL. Se a máquina não tiver o pytest do painel, criar um venv na raiz do worktree (`python -m venv .venv` e `pip install -r requirements.txt pytest`) e não commitar o `.venv`.
- [ ] **Step 3: Implementar.**
  - Gerar em streaming: cursor com nome no psycopg2, `csv.writer` sobre `gzip.GzipFile` num `BytesIO`, para não montar listas de 120 mil dicts.
  - `ASSISTENTE_IA_REF_HASH_KEY` vazia → o job registra aviso e não gera nada.
  - Sem acesso ao banco do Disparador → `"erro: ..."` só para essa referência.
- [ ] **Step 4: Rodar** → PASS, e também `tests/test_assistente_ia.py` → PASS.
- [ ] **Step 5: Commit** `feat(painel): referências do assistente geradas em segundo plano e rota interna`.

### Task 2: Serviço — preparar a planilha (worker)

**Files:**
- Create: `ai_service/migrations/005_planilhas.sql`, `ai_service/app/planilhas/__init__.py`, `ai_service/app/planilhas/normalizar.py`, `ai_service/app/planilhas/ingestao.py`
- Modify: `ai_service/app/config.py`, `.env.example`, `ai_service/requirements.txt` (`duckdb==<versão estável com pelo menos 2 semanas>`), `ai_service/app/routers/anexos.py` (marcar e enfileirar no upload, e rota de estado), `ai_service/app/worker.py` (ciclo de preparação), `ai_service/app/anexos/servico.py` (apagar o cache ao expirar ou apagar)
- Test: `ai_service/tests/test_planilhas.py`

**Interfaces:**
- Consumes: `ai_attachments`, `ai_attachment_blobs`, `servico.expirar`, `Preparado.formato` e `.linhas` (projeto 1).
- Produces:
  - Migration 005 em `ai_attachments`:
    - `analise TEXT NULL CHECK (analise IN ('pendente','preparando','pronta','erro'))`;
    - `analise_erro TEXT`;
    - `perfil JSONB`;
    - `conteudo_hash TEXT`;
    - `origem TEXT NOT NULL DEFAULT 'usuario' CHECK (origem IN ('usuario','gerado'))`;
    - índice `(analise) WHERE analise IN ('pendente','preparando')`.
  - Config: `planilhas_dir`, `planilhas_min_linhas=300`, `planilhas_max_linhas=200000`, `planilhas_concorrencia=2`, `planilhas_timeout_s=20`, `planilhas_memoria_mb=512`, `planilhas_espera_s=90`, `planilhas_preparo_s=45`, `planilhas_export_max=100000`, `ref_hash_key: bytes` (de `ASSISTENTE_IA_REF_HASH_KEY`), `ref_cache_mb=1024`.
  - `normalizar.py`:
    - `nome_coluna(original: str, usados: set[str]) -> str` (sem acento, minúsculas, `_`; vazio vira `coluna_<n>`; repetido vira `_2`);
    - `coluna_sensivel(nome: str) -> str | None` → `"cpf" | "telefone" | "email" | "rg" | "endereco" | "nascimento" | None`;
    - `hash_pii(tipo, valor, chave: bytes) -> str | None` (mesmos vetores da Task 1; copiar os testes de vetor);
    - `mascarar(valor) -> valor` (CPF `***.456.789-**`, telefone `(**) *****-7777`, e-mail `a***@dominio`, RG `****`; aplica sobre trechos dentro de texto também).
  - `ingestao.py`: `preparar_planilha(nome: str, dados: bytes, destino: Path, chave_hash: bytes) -> dict`. Grava `destino/<aba_slug>.parquet` e devolve o perfil `{"abas": [{"aba", "slug", "linhas", "colunas": [{"nome", "original", "tipo": "numero|data|texto", "sensivel": str|None, "exemplos": [até 5, mascarados]}]}], "linhas": total}`. Para coluna sensível `cpf`/`telefone`/`email`, acrescenta `<nome>_hash`. Mais linhas que `planilhas_max_linhas` → `ConteudoInvalido("Planilha grande demais para análise (máx. 200.000 linhas).")`.
  - `GET /api/anexos/{id}/estado` → `{analise, linhas, erro}`, com as mesmas regras de visibilidade do download.
  - Worker: `async def preparar_pendentes() -> int` (pega `pendente` com `FOR UPDATE SKIP LOCKED`, marca `preparando`, prepara, marca `pronta` ou `erro`) e `ciclo_planilhas(parar)`, acordado pela fila Redis `chave("planilhas","preparar")` com BRPOP de 2 s e varrendo o banco a cada 30 s.
  - `def dir_anexo(anexo_id: str) -> Path` (`planilhas_dir/anexos/<id>`) e `def garantir_parquet(anexo_id) -> Path` (refaz a partir do original se faltar).
- No upload: `formato` de planilha e `Preparado.linhas - 1 > planilhas_min_linhas` → `analise='pendente'` e LPUSH na fila. A resposta passa a incluir `analise`.

- [ ] **Step 1: Testes que falham:**
  - `test_upload_grande_entra_em_analise`: XLSX com 301 linhas de dados → `analise == "pendente"`; com 300 → `analise is None`.
  - `test_preparar_perfil_e_parquet` (Review Focus 1 e 2): XLSX com uma linha de título e uma vazia antes do cabeçalho, colunas "Nome", "Nome", "" e "Data Matrícula" (metade em número serial do Excel, metade `dd/mm/aaaa`), e uma coluna CPF:
    - o perfil tem `nome`, `nome_2`, `coluna_3` e `data_matricula` com `tipo == "data"`;
    - `cpf` tem `sensivel == "cpf"`, e existe `cpf_hash`;
    - os exemplos de `cpf` estão mascarados;
    - o Parquet lido pelo DuckDB tem o número certo de linhas.
  - `test_csv_e_varias_abas`: CSV com `;` e UTF-8 com BOM; XLSX com 2 abas → duas entradas em `abas`.
  - `test_parquet_refeito`: apagar o diretório → `garantir_parquet` refaz a partir do original.
  - `test_worker_marca_pronta_e_erro`: arquivo bom → `pronta` com `perfil`; arquivo corrompido → `erro` com mensagem em português.
  - `test_estado_visibilidade`: dono → 200; outro consultor → 404.
  - `test_apagar_anexo_apaga_cache`: `expirar` remove `dir_anexo`.
- [ ] **Step 2: Rodar** `.venv\Scripts\python.exe -m pytest -q tests/test_planilhas.py` → FAIL.
- [ ] **Step 3: Implementar.**
  - Ler XLSX com openpyxl `read_only=True, data_only=True`. Cabeçalho = primeira linha com pelo menos 2 células não vazias.
  - Tipos: número quando 90% ou mais dos não vazios são numéricos; data com a mesma regra, aceitando datetime, serial do Excel entre 20000 e 60000 e `dd/mm/aaaa`; senão texto. CPF, RGM e telefone ficam **texto**, para não perder zero à esquerda.
  - Gravar o Parquet com DuckDB, a partir de lotes Arrow ou de um CSV temporário.
- [ ] **Step 4: Rodar** → PASS. Rodar a suíte completa do `ai_service` → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): planilha grande vira base de análise no worker`.

### Task 3: Serviço — consulta isolada (DuckDB)

**Files:**
- Create: `ai_service/app/planilhas/consulta.py`
- Test: `ai_service/tests/test_planilhas_consulta.py`

**Interfaces:**
- Consumes: `normalizar.mascarar`, `normalizar.coluna_sensivel`.
- Produces:
  - `class ErroConsulta(Exception)`, com mensagem em português.
  - `def validar_sql(sql: str, tabelas: set[str]) -> None`:
    - usa `duckdb.extract_statements`: exatamente 1 instrução, do tipo SELECT;
    - recusa as palavras `COPY|ATTACH|DETACH|INSTALL|LOAD|PRAGMA|EXPORT|IMPORT|SET|CALL|CREATE|INSERT|UPDATE|DELETE|DROP|ALTER` fora de strings;
    - recusa funções de arquivo e rede (`read_csv`, `read_parquet`, `read_json`, `read_text`, `glob`, `httpfs`, `sniff_csv`…);
    - toda tabela citada precisa estar em `tabelas`.
  - `@dataclass ResultadoConsulta: colunas: list[str]; linhas: list[list]; total: int; truncado: bool; ms: int; xlsx: bytes | None`.
  - `def executar(sql: str, tabelas: dict[str, TabelaFonte], *, timeout_s: int, memoria_mb: int, limite: int = 200, max_chars: int = 30000, exportar: bool = False, export_max: int = 100000, sensiveis_planilha: set[str] = frozenset()) -> ResultadoConsulta`:
    - `@dataclass TabelaFonte: caminho: Path; formato: "parquet" | "csv_gz"; filtro_sql: str | None` (filtro de escopo já montado pelo chamador, por exemplo `dono_bwipo_id IN ('a','b')`);
    - cria uma conexão `duckdb.connect(":memory:")`;
    - `SET memory_limit`, `SET threads=2`;
    - `CREATE TABLE <nome> AS SELECT * FROM read_parquet/read_csv(...) [WHERE filtro]` para cada tabela;
    - `SET enable_external_access=false`, `SET lock_configuration=true`;
    - valida e executa o SQL, com `threading.Timer(timeout_s, con.interrupt)`;
    - para o modelo, aplica `mascarar` em **todos** os valores de texto e em números com 10 ou 11 dígitos;
    - exportação via `openpyxl` (write_only): até `export_max` linhas, sem máscara nas colunas que vêm da planilha e com máscara nas demais.
- [ ] **Step 1: Testes que falham** (Parquet pequeno criado no teste, tabela `p1` e uma `ref_x` em CSV gzip):
  - `test_select_simples_e_total`: `SELECT polo, COUNT(*) n FROM p1 GROUP BY 1` → colunas `["polo", "n"]` e `total` certo; 500 linhas com `limite=200` → `truncado` e 200 linhas.
  - `test_bloqueios` (Review Focus 3): cada um levanta `ErroConsulta`, e um arquivo sentinela não é lido: `"SELECT * FROM read_csv('/etc/passwd')"`, `"COPY p1 TO 'x.csv'"`, `"ATTACH 'x.db'"`, `"PRAGMA version"`, `"INSTALL httpfs"`, `"SELECT 1; DROP TABLE p1"`, `"SELECT 1 /* ; */ ; SELECT 2"`, `"SELECT * FROM outra"`, `"SELECT * FROM read_parquet('*.parquet')"`.
  - `test_mascara` (Review Focus 4): `SELECT cpf AS x`, `nome || ' ' || cpf` e uma coluna numérica 1234567890 → nenhuma linha do resultado casa `\d{3}\.?\d{3}\.?\d{3}-?\d{2}` nem 10–11 dígitos seguidos.
  - `test_timeout`: uma consulta cara (por exemplo `range(1e10)` somado), com `timeout_s=1` → `ErroConsulta` com "tempo" em ≤ 3 s.
  - `test_filtro_de_escopo`: `TabelaFonte(filtro_sql="dono_bwipo_id IN ('b10')")` → só as linhas do b10.
  - `test_exportar`: `exportar=True` → `xlsx` abre com openpyxl e tem `total` linhas; CPF da planilha sem máscara.
  - `test_join_por_hash`: `p1.cpf_hash = ref_x.cpf_hash` encontra a pessoa certa.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar.**
- [ ] **Step 4: Rodar** → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): consulta isolada em DuckDB com máscara e exportação`.

### Task 4: Serviço — referências no worker (download, cache e escopo)

**Files:**
- Create: `ai_service/app/planilhas/referencias.py`
- Modify: `ai_service/app/painel.py` (baixar a referência), `ai_service/app/perm.py` (recurso `planilhas`), `ai_service/app/routers/admin.py` só se a matriz de permissões precisar
- Test: `ai_service/tests/test_planilhas_referencias.py`

**Interfaces:**
- Consumes: rota da Task 1, `consulta.TabelaFonte`, `perm.escopo(u, recurso)` (com `nivel`, `bwipo_ids`, `kommo_uids`).
- Produces:
  - `perm.RECURSOS["planilhas"] = {"rotulo": "Analisar planilhas grandes", "tipo": "pessoal"}`, com padrões admin `total`, coordenador `equipe`, consultor `bloqueado`.
  - `painel.py`: `async def referencia(user_id: int, nome: str, versao: str | None) -> tuple[str, int, bytes] | None`. Devolve `None` para 304; levanta para 404 ou erro; timeout de 60 s, sem a vaga `painel:pesada`.
  - `@dataclass RefDef: nome; recurso; total_obrigatorio: bool; coluna_dono: str | None; descricao: str` e `CATALOGO: dict[str, RefDef]` com as referências das Global Constraints. As de envio de inadimplentes usam `financeiro`.
  - `async def disponiveis(u) -> list[dict]` → `[{"nome", "descricao", "colunas", "linhas", "atualizado_em", "acesso": bool, "motivo": str | None}]`. As colunas e linhas vêm do cache, quando já existe.
  - `async def montar(u, nomes: set[str]) -> dict[str, TabelaFonte]`:
    - baixa ou reaproveita o cache em `planilhas_dir/refs/<nome>-<versao>.csv.gz` (versão consultada no máximo a cada 60 s por referência; os arquivos mais antigos são apagados acima de `ref_cache_mb`);
    - monta o filtro pelo escopo: total → sem filtro; equipe ou próprio → `coluna_dono IN (...)` com `bwipo_ids` (e `kommo_uids` para `ref_vendas.dono_key`, que guarda o id do Kommo como texto; conferir o formato em `bwipo_painel_base`);
    - sem acesso → `ErroConsulta("Você não tem acesso à referência <nome>.")`.
- [ ] **Step 1: Testes que falham** (painel falso servindo CSV gzip pelo `ambiente["painel"]` dos testes; estender o falso se preciso):
  - `test_disponiveis_por_perfil`: admin → todas com `acesso` True; coordenador sem `academico` total → `ref_envio_matriculados` com `acesso` False e motivo; consultor com `planilhas` bloqueado → as ferramentas não aparecem (verificado na Task 5).
  - `test_montar_filtra_por_dono`: coordenador da equipe com `b10` e `b11` → o filtro de `ref_bwipo_negocios` é `dono_bwipo_id IN ('b10','b11')`; admin → sem filtro.
  - `test_cache_por_versao`: a segunda `montar` não baixa de novo (o painel falso conta as chamadas); uma versão nova faz baixar.
  - `test_ids_seguros_no_filtro`: um id com aspas é escapado ou recusado, nunca vira SQL.
- [ ] **Step 2–4:** rodar → FAIL; implementar; rodar → PASS (e `test_admin_permissoes.py`).
- [ ] **Step 5: Commit** `feat(assistente-ia): referências do painel no worker com cache e escopo`.

### Task 5: Ferramentas, fila e contexto do modelo

**Files:**
- Create: `ai_service/app/planilhas/fila.py`, `ai_service/app/tools/planilha_tools.py`
- Modify: `ai_service/app/worker.py` (atender consultas), `ai_service/app/executor.py` (oferecer as ferramentas), `ai_service/app/agent.py` (cartão da planilha e regra 11), `ai_service/app/anexos/servico.py` (anexo gerado e anexos de mensagem do assistente), `ai_service/app/routers/chat.py` (`mensagens_para_tela` também para o assistente), `ai_service/app/audit.py` (ação `planilha_consulta`)
- Test: `ai_service/tests/test_planilhas_ferramentas.py`

**Interfaces:**
- Consumes: Tasks 2 a 4.
- Produces:
  - `fila.py`:
    - `async def pedir(tipo: str, dados: dict, espera_s: int) -> dict` faz LPUSH em `chave("planilhas","consultas")` com `{"id", "tipo", "dados"}` e espera `chave("planilhas","resp",id)` em laço de BRPOP de 2 s até `espera_s`. Se o tempo acabar, levanta `ErroConsulta("O processador de planilhas não respondeu. Tente de novo em instantes.")`.
    - Worker: `async def atender(parar, sem)` executa `consultar` ou `referencias` e responde com LPUSH + EXPIRE de 120 s.
  - O worker monta as tabelas da conversa:
    - todas as planilhas `analise='pronta'` da conversa, na ordem de `criado_em`, viram `p1..pn`, mais `p<n>_<slug>` quando há várias abas;
    - `planilha` = a mais recente;
    - se alguma ainda está `pendente` ou `preparando`, espera até `planilhas_preparo_s`; se não ficar pronta, `ErroConsulta("A planilha ainda está sendo preparada; tente de novo em instantes.")`.
  - `planilha_tools.ferramentas() -> list[base.Ferramenta]`, com `recurso="planilhas"`:
    - `planilha_consultar` (parâmetros `sql: string`, `exportar: boolean`, rótulo "Analisando a planilha");
    - `planilha_referencias` (sem parâmetros).
    - São oferecidas só quando o usuário tem `planilhas` diferente de bloqueado **e** a conversa tem pelo menos um anexo com `analise` não nulo.
  - Resultado para o modelo: `{"tabelas_usadas", "colunas", "linhas", "total", "truncado", "ms"}`, e, se exportou, `{"arquivo": {"id", "nome"}}`.
  - O anexo gerado (`origem='gerado'`, `conversation_id`, ligado à mensagem do assistente por `ai_message_attachments`) é gravado por `servico.gravar_gerado(u, conversa_id, msg_id, nome, dados) -> dict`. O nome é `resultado-AAAAMMDD-HHMMSS.xlsx`.
  - `mensagens_para_tela` e a supervisão trazem `anexos` também nas mensagens do assistente.
  - `agent.py`:
    - o anexo com `analise` vira um **cartão** `input_text` com "Planilha para análise: <nome> → tabela p<n> (N linhas)", abas, colunas (`nome (tipo)`, sensível marcado) e até 5 exemplos mascarados por coluna. Nunca o texto da planilha;
    - quando `analise` é `pendente` ou `preparando`: "ainda sendo preparada";
    - quando é `erro`: o motivo.
  - Regra 11 em `REGRAS_FIXAS`: "Planilhas em modo análise: responda consultando com `planilha_consultar` (nunca chute); diga quais tabelas usou; 'não encontrado' vale só para as tabelas consultadas — se `planilha_referencias` mostrar uma referência sem acesso, diga isso; para cruzar CPF, telefone ou e-mail use as colunas `_hash`; ofereça `exportar` quando o resultado passar de 200 linhas."
  - Auditoria `planilha_consulta`: `{"anexos", "tabelas", "linhas", "exportou", "ms", "sql": <sql com números de 6+ dígitos e e-mails trocados por "?">}`.
- [ ] **Step 1: Testes que falham** (provedor simulado com `[ferramenta:planilha_consultar {...}]`; worker rodado no teste chamando `atender` numa task):
  - `test_ponta_a_ponta`: upload de um XLSX com 400 linhas → preparação → pergunta com `SELECT COUNT(*) FROM planilha` → o resultado tem 400 e a auditoria `planilha_consulta` existe.
  - `test_ferramentas_so_com_permissao_e_planilha`: consultor bloqueado → as ferramentas não são oferecidas; admin sem planilha na conversa → não oferecidas; admin com planilha → oferecidas.
  - `test_ainda_preparando` (Review Focus 5): com `planilhas_preparo_s=1` e o anexo parado em `pendente` → a resposta da ferramenta contém "ainda está sendo preparada".
  - `test_worker_fora` (Review Focus 5): sem ninguém atendendo a fila e `planilhas_espera_s=1` → "não respondeu".
  - `test_exportar_vira_anexo_da_resposta`: `exportar=true` → a mensagem do assistente tem `anexos` com o XLSX; o dono baixa; outro consultor → 404.
  - `test_duas_planilhas_p1_p2`: duas planilhas na conversa → `SELECT COUNT(*) FROM p1` e `FROM p2` funcionam, e `planilha` é a p2.
  - `test_cartao_no_contexto`: a entrada do modelo tem "Planilha para análise" e nenhum CPF em claro; regra 11 presente.
- [ ] **Step 2–4:** rodar → FAIL; implementar; rodar a suíte completa do `ai_service` → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): ferramentas de análise de planilha, fila e cartão no contexto`.

### Task 6: Tela, permissões e documentação

**Files:**
- Modify: `frontend/src/paginas/assistente/cliente.ts`, `Chat.tsx`, `Anexos.tsx`, `Mensagem.tsx`, `gestao/Conversas.tsx` (se precisar), `gestao/Permissoes.tsx` (se o rótulo não vier do servidor); `docs/assistente-ia/README.md`; `AGENTS.md`
- Test: `frontend/src/paginas/AssistenteIA.test.tsx` e os testes da gestão afetados

**Interfaces:**
- Consumes: resposta do upload com `analise`, `GET /api/anexos/{id}/estado`, `anexos` nas mensagens do assistente.
- Produces:
  - `AnexoPublico.analise?: "pendente" | "preparando" | "pronta" | "erro" | null` e `AnexoPublico.origem?: "usuario" | "gerado"`.
  - `async function estadoAnexo(id: string): Promise<{ analise: string | null; linhas: number | null; erro: string | null }>`.
  - Chip na barra:
    - com `analise` pendente ou preparando: "Preparando a planilha…", consultando o estado a cada 2 s até 2 minutos;
    - depois: "Pronta para análise (32.847 linhas)" ou o erro;
    - enviar não fica bloqueado, porque o serviço espera.
  - Mensagem do assistente com `anexos` de `origem="gerado"`: chip "Resultado (XLSX)" que baixa por `baixar`.
- [ ] **Step 1: Testes que falham:**
  - `chip de planilha grande mostra preparando e depois pronta`: upload devolve `analise: "pendente"`; `estadoAnexo` devolve `preparando` e depois `pronta` com 32847 → o texto "Pronta para análise (32.847 linhas)" aparece.
  - `resposta do assistente com resultado para baixar`: a mensagem do assistente tem um anexo gerado → clicar baixa `/api/anexos/<id>`.
  - Se a tela de Permissões listar os recursos fixos no front, um teste de que "Analisar planilhas grandes" aparece.
- [ ] **Step 2–4:** rodar → FAIL; implementar; `npm run typecheck` e a suíte completa do front → PASS.
- [ ] **Step 5: Docs.**
  - README: seção "Análise de planilhas", com como funciona, referências, quem vê cada uma, hash de CPF, telefone e e-mail, as variáveis `AI_PLANILHAS_*`, `ASSISTENTE_IA_REF_HASH_KEY` e `ASSISTENTE_IA_REF_MIN`, e passos de implantação: chave igual no painel e nos dois serviços, e `PAINEL_INTERNAL_URL` com `ASSISTENTE_IA_GATEWAY_SECRET` no worker.
  - AGENTS.md: entrada no topo, com data, pedido, regra e o que não muda. Registrar que o gateway continua sem PII e que as referências usam hash.
- [ ] **Step 6: Commit** `feat(assistente-ia): tela da análise de planilhas e documentação`.

### Task 7: Verificação final

- [ ] Suíte completa do `ai_service`, do front (com typecheck) e `tests/test_assistente_referencias.py` com `tests/test_assistente_ia.py` na raiz → PASS.
- [ ] Push na `William` e PR para a `master`, sem merge.
- [ ] Depois do merge:
  1. Criar `ASSISTENTE_IA_REF_HASH_KEY` (`python -c "import secrets;print(secrets.token_urlsafe(48))"`), a mesma no painel, no `assistente-ia` e no `assistente-ia-worker`.
  2. Conferir `PAINEL_INTERNAL_URL` e `ASSISTENTE_IA_GATEWAY_SECRET` no worker.
  3. Implantar os três.
  4. Testar com o "Matriculados unificados": "essa planilha já subiu hoje?" e "quem está aqui e não está no último envio?".
