# Anexos no chat do Assistente IA — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Permitir anexar imagens e documentos a uma pergunta do Assistente IA, para o modelo conferir contra painel, Bwipo e base de conhecimento.

**Architecture:** O navegador sobe cada anexo para o `ai_service` (`POST /ai/api/anexos`). O serviço valida, recodifica as imagens e extrai o texto dos arquivos, e grava tudo no Postgres `dcz_ai` com prazo. A mensagem leva os ids dos anexos. `agent.montar_contexto` transforma a mensagem do usuário em partes (`input_text` e `input_image`) e aplica um teto real de tokens. O worker apaga o que venceu.

**Tech Stack:** FastAPI, asyncpg, Pillow, python-pptx, openpyxl/pypdf/python-docx (já usados), OpenAI Responses API; React 18 + TS + TanStack Query + vitest.

**Spec:** `docs/superpowers/specs/2026-12-02-anexos-assistente-design.md`

## Global Constraints

- Imagem: PNG, JPG, WEBP pela assinatura; até **16 MB**; até 4 por mensagem.
- Arquivo: XLSX, CSV, PDF, DOCX, PPTX, TXT, MD, JSON; até 15 MB (`AI_UPLOAD_MAX_MB`); até 3 por mensagem; no máximo 5 anexos por mensagem.
- Imagem para o modelo: recodificada com Pillow, lado maior até 2048 px, sem EXIF, JPEG (ou PNG se tiver transparência).
- Guarda padrão de 90 dias (`attachments_retention_days`). Upload solto há mais de 24 h é apagado. Ao vencer, apagar bytes e `texto_extraido` e manter a linha com `apagado_em`.
- Chave "Aceitar anexos" (`attachments_enabled`) desligada por padrão. Ligar roda antes um teste de imagem no modelo.
- `max_input_tokens` padrão passa de 24.000 para **40.000**. Estimativa por imagem: 1.500 tokens.
- Texto de arquivo: até 40.000 caracteres somando os arquivos da mensagem atual e até 8.000 por arquivo de mensagem anterior. Planilha é cortada por linhas inteiras, com nota.
- Histórico: imagens só das 2 mensagens mais recentes com imagem; texto de arquivo só da mensagem anterior mais recente com arquivo, além da atual.
- Corte para caber no teto, nesta ordem: histórico mais antigo, texto de arquivo do histórico, texto de arquivo da mensagem atual. A pergunta atual e as imagens dela nunca saem.
- Quem vê: o dono e quem pode supervisionar a conversa pelas regras de `sup_abrir`. Só admin apaga anexo antes do prazo.
- CPF, telefone e e-mail do anexo podem ser usados para conferir, mas aparecem mascarados na resposta.
- Toda resposta de anexo com `Cache-Control: no-store`. Textos de erro em português.
- Nunca commitar `.env`. Branch `William`.

## Review Focus

1. **Print colado com Ctrl+V** (sem nome de arquivo, `image/png` da área de transferência): vira `print-AAAAMMDD-HHMMSS.png` e sobe normalmente. Teste na Task 7.
2. **Imagem gigante em pixels dentro dos 16 MB** (bomba de descompressão, ex.: PNG de 20.000 × 20.000): recusada com "Imagem grande demais (pixels)", sem derrubar o processo. Teste na Task 2.
3. **Arquivo com extensão trocada** (HEIC ou EXE renomeado para `.png`, ZIP renomeado para `.xlsx`): recusado pela assinatura, com mensagem clara. Teste na Task 2.
4. **Pergunta recusada depois do upload** (409 "já tem resposta sendo gerada", 402 limite): os anexos continuam soltos e reaproveitáveis. A tela mantém os chips e o texto. Testes nas Tasks 4 e 7.
5. **Coordenador de outra equipe** (ou consultor) pedindo `GET /api/anexos/{id}` de conversa que não supervisiona: 404 e `acesso_negado` na auditoria. Teste na Task 3.

---

### Task 1: Base — migration, configuração e dependências

**Files:**
- Create: `ai_service/migrations/004_anexos.sql`
- Modify: `ai_service/app/config.py` (novos campos), `ai_service/app/settings_store.py:59-79` (`DEFINICOES`), `ai_service/requirements.txt`, `ai_service/.env.example`
- Test: `ai_service/tests/test_anexos.py` (novo)

**Interfaces:**
- Produces: tabelas `ai_attachments`, `ai_attachment_blobs`, `ai_message_attachments`; `Config.attach_image_max_mb=16`, `attach_max_images=4`, `attach_max_files=3`, `attach_max_per_msg=5`, `attach_file_text_chars=40000`, `attach_history_file_chars=8000`, `attach_image_tokens=1500` (env `AI_ATTACH_IMAGE_MAX_MB`, `AI_ATTACH_MAX_IMAGES`, `AI_ATTACH_MAX_FILES`, `AI_ATTACH_MAX_PER_MSG`, `AI_ATTACH_FILE_TEXT_CHARS`, `AI_ATTACH_HISTORY_FILE_CHARS`, `AI_ATTACH_IMAGE_TOKENS`); settings `attachments_enabled` (False, `_bool`), `attachments_retention_days` (90, `_int(1, 365)`), `max_input_tokens` padrão 40000.

- [ ] **Step 1: Teste que falha** — `test_migration_e_configuracao_de_anexos`: depois de `migrar`, as três tabelas existem; `settings_store.todas()` traz `attachments_enabled is False`, `attachments_retention_days == 90` e `max_input_tokens == 40000`; `get_config().attach_image_max_mb == 16`.
- [ ] **Step 2: Rodar** `.venv\Scripts\python.exe -m pytest tests/test_anexos.py -q` → FAIL.
- [ ] **Step 3: Migration** `004_anexos.sql`:
  - `ai_attachments(id UUID PK DEFAULT gen_random_uuid(), user_id INT NOT NULL, conversation_id BIGINT NULL REFERENCES ai_conversations ON DELETE CASCADE, tipo TEXT CHECK IN ('imagem','arquivo'), nome TEXT, mime TEXT, tamanho INT, sha256 TEXT, formato TEXT, texto_extraido TEXT, caracteres INT, linhas INT, truncado BOOL DEFAULT FALSE, largura INT, altura INT, criado_em TIMESTAMPTZ DEFAULT NOW(), expira_em TIMESTAMPTZ NOT NULL, apagado_em TIMESTAMPTZ)`, com índices `(user_id, criado_em)` e `(expira_em) WHERE apagado_em IS NULL`.
  - `ai_attachment_blobs(attachment_id UUID PK REFERENCES ai_attachments ON DELETE CASCADE, original BYTEA NOT NULL, para_modelo BYTEA)`.
  - `ai_message_attachments(message_id BIGINT REFERENCES ai_messages ON DELETE CASCADE, attachment_id UUID REFERENCES ai_attachments ON DELETE CASCADE, ordem SMALLINT, PRIMARY KEY (message_id, attachment_id))`.
  - Confirmar que `gen_random_uuid()` já é usado em 001. Se não for, gerar o uuid no Python.
- [ ] **Step 4: Config, settings e dependências.** Adicionar `Pillow` e `python-pptx` com versão fixa (as mais recentes estáveis, com pelo menos duas semanas), as variáveis no `.env.example` com comentário e os campos acima.
- [ ] **Step 5: Rodar** o teste → PASS. Rodar `tests/test_infra.py` → PASS (migrations idempotentes).
- [ ] **Step 6: Commit** `feat(assistente-ia): base dos anexos (migration 004, config, dependências)`.

### Task 2: Ingestão — validar e preparar imagem e arquivo

**Files:**
- Create: `ai_service/app/anexos/__init__.py`, `ai_service/app/anexos/ingestao.py`
- Modify: `ai_service/app/knowledge/extract.py` (PPTX; planilha preservando linhas)
- Test: `ai_service/tests/test_anexos.py`

**Interfaces:**
- Consumes: `extract.tipo_por_nome`, `extract.extrair`, `extract.ConteudoInvalido`, `extract._zip_seguro`.
- Produces:
  - `@dataclass Preparado: tipo: Literal["imagem","arquivo"]; nome: str; mime: str; formato: str; original: bytes; para_modelo: bytes | None; texto: str | None; linhas: int | None; largura: int | None; altura: int | None; sha256: str`
  - `def preparar(nome: str, dados: bytes) -> Preparado` (levanta `ConteudoInvalido`).
  - `def nome_seguro(nome: str, mime: str) -> str`: nome vazio ou genérico (`image.png`, `blob`) vira `print-AAAAMMDD-HHMMSS.<ext>`. Tira caminho e caracteres de controle e limita a 120 caracteres.
  - Em `extract.py`: `".pptx": "apresentacao"` em `TIPOS_ARQUIVO` e o ramo `apresentacao` em `extrair` (texto de cada slide e das anotações, prefixado por "Slide N:"; `_zip_seguro` antes; no máximo 300 slides).

- [ ] **Step 1: Testes que falham** (imagens geradas com Pillow dentro do teste):
  - `test_imagem_png_recodificada_sem_exif`: JPEG 3000×1500 com EXIF → `para_modelo` com lado maior 2048, sem EXIF (`Image.open(...).getexif()` vazio); `largura == 3000`.
  - `test_imagem_acima_de_16mb_recusada`: 16 MB + 1 byte → `ConteudoInvalido` com "16 MB".
  - `test_bomba_de_pixels_recusada` (Review Focus 2): PNG 20000×20000 de uma cor (arquivo pequeno) → `ConteudoInvalido` com "pixels". Usar `Image.MAX_IMAGE_PIXELS = 40_000_000` e tratar `DecompressionBombError`/`DecompressionBombWarning` como erro.
  - `test_extensao_trocada_recusada` (Review Focus 3): bytes `MZ...` como `foto.png` → "não é uma imagem PNG, JPG ou WEBP"; ZIP qualquer como `dados.xlsx` → `ConteudoInvalido`; HEIC (assinatura `ftypheic` no offset 4) como `.jpg` → recusado.
  - `test_pptx_texto_dos_slides`: PPTX criado com python-pptx com 2 slides e anotação → texto contém "Slide 1:", o título e a anotação.
  - `test_planilha_linhas`: XLSX com 30 linhas → `linhas == 30` e texto com cabeçalho.
  - `test_nome_de_print_colado`: `nome_seguro("image.png", "image/png")` casa `^print-\d{8}-\d{6}\.png$`.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar** `preparar`. Imagem: decidir pela assinatura (`\x89PNG`, `\xff\xd8\xff`, `RIFF....WEBP`), conferir o tamanho, `Image.open` + `verify()`, reabrir, `ImageOps.exif_transpose`, `thumbnail((2048, 2048))` e salvar JPEG qualidade 85 (PNG se houver canal alfa). Arquivo: `tipo_por_nome` + `extrair`. Para planilha, contar as linhas no próprio texto extraído (uma linha por registro). Mensagens de erro em português.
- [ ] **Step 4: Rodar** → PASS. Rodar `tests/test_conhecimento.py` → PASS (o extrator é compartilhado).
- [ ] **Step 5: Commit** `feat(assistente-ia): ingestão de anexos (imagem recodificada, PPTX)`.

### Task 3: Guardar, servir e apagar anexos (API)

**Files:**
- Create: `ai_service/app/anexos/servico.py`, `ai_service/app/routers/anexos.py`
- Modify: `ai_service/app/routers/admin.py` (extrair `pode_supervisionar`), `ai_service/app/main.py:135` (incluir o router)
- Test: `ai_service/tests/test_anexos.py`

**Interfaces:**
- Consumes: `ingestao.preparar`, `ingestao.nome_seguro`, settings `attachments_enabled` e `attachments_retention_days`.
- Produces:
  - `async def gravar(u: perm.Usuario, p: Preparado) -> dict` → `{"id","tipo","nome","tamanho","linhas","truncado","largura","altura"}`.
  - `async def obter_visivel(u: perm.Usuario, anexo_id: str) -> asyncpg.Record` (404 se não pode ver; grava `acesso_negado`).
  - `async def publicos_por_mensagem(conn, msg_ids: list[int]) -> dict[int, list[dict]]` → `{msg_id: [{"id","tipo","nome","tamanho","expirado"}]}`.
  - Em `admin.py`: `async def pode_supervisionar(u: perm.Usuario, dono_id: int) -> bool` (mesma regra do `sup_abrir`: nível total, ou dono entre `app_user_ids` e diferente de `u.id`). O `sup_abrir` passa a usar essa função.
  - Rotas: `POST /api/anexos` (multipart `arquivo`, exige assistente e anexos ligados; 400 com a mensagem do `ConteudoInvalido`; 403 "Anexos desligados pelo administrador."); `GET /api/anexos/{id}` (original, com `Content-Disposition: attachment; filename*=UTF-8''...` e `X-Content-Type-Options: nosniff`); `GET /api/anexos/{id}/miniatura` (`para_modelo`, só imagem, `Content-Disposition: inline`); `DELETE /api/supervisao/anexos/{id}` (só admin: apaga bytes e texto, marca `apagado_em`).
  - Auditoria: `anexo_enviado` (nome, tipo, tamanho, sha256), `anexo_baixado` (quando quem baixa não é o dono), `anexo_apagado`.

- [ ] **Step 1: Testes que falham:**
  - `test_upload_e_download_pelo_dono`: com anexos ligados, POST de PNG → 200 com `tipo == "imagem"`; GET pelo dono → os mesmos bytes, `cache-control` contém `no-store`; miniatura → JPEG/PNG.
  - `test_upload_com_anexos_desligados`: → 403 "Anexos desligados".
  - `test_quem_nao_supervisiona_nao_ve` (Review Focus 5): anexo do consultor 10 ligado a uma mensagem; consultor 11 → 404; coordenador de outra equipe → 404; auditoria com `acesso_negado`; admin → 200 e auditoria `anexo_baixado`.
  - `test_admin_apaga_anexo`: DELETE pelo admin → depois disso o GET dá 410 "Anexo expirado ou apagado." e `publicos_por_mensagem` traz `expirado: True`; DELETE por quem não é admin → 403.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar** `servico.py`, o router e `pode_supervisionar`. Ler o upload com limite: no máximo `max(attach_image_max_mb, upload_max_mb)` MB + 1 byte, abortando acima disso. `expira_em = NOW() + attachments_retention_days`.
- [ ] **Step 4: Rodar** → PASS. Rodar `tests/test_admin_permissoes.py` → PASS (refatoração do `sup_abrir`).
- [ ] **Step 5: Commit** `feat(assistente-ia): API de anexos (upload, download, apagar)`.

### Task 4: Mensagem com anexos, "tentar de novo" e tela da conversa

**Files:**
- Modify: `ai_service/app/routers/chat.py:57-58` (`NovaMensagem`), `chat.py` `enviar`, `tentar_de_novo` e `mensagens_para_tela`; `ai_service/app/runs.py:50` (`iniciar`)
- Test: `ai_service/tests/test_anexos.py`

**Interfaces:**
- Consumes: `servico.publicos_por_mensagem`.
- Produces:
  - `class NovaMensagem(BaseModel): texto: str = Field(default="", max_length=8000); anexos: list[str] = Field(default_factory=list, max_length=5)`.
  - `async def iniciar(u, conversa_id: int, texto: str, anexos: list[str] | None = None) -> dict`. Texto vazio com anexos vira "Confira o anexo." Texto vazio sem anexos continua dando "Escreva uma pergunta." A validação acontece **antes** da vaga e do orçamento: anexos do próprio usuário, não apagados, não vencidos, soltos (`conversation_id IS NULL`) ou desta conversa, e respeitando os limites por tipo e total. Na mesma transação da mensagem: `UPDATE ai_attachments SET conversation_id` e `INSERT ai_message_attachments` com `ordem`.
  - `mensagens_para_tela` acrescenta `"anexos": [...]` em cada mensagem do usuário (lista vazia se não houver).
  - `tentar_de_novo` busca os anexos da pergunta original e repassa a `iniciar`.

- [ ] **Step 1: Testes que falham:**
  - `test_mensagem_so_com_anexo`: `{"texto": "", "anexos": [id]}` → 200; a conversa mostra o texto "Confira o anexo." e `anexos[0]["nome"]`.
  - `test_anexo_de_outro_usuario_recusado`: id do usuário 11 → 400 "Anexo não encontrado."
  - `test_limites_por_mensagem`: 5 imagens → 400 "até 4 imagens"; 6 anexos → 422/400.
  - `test_recusa_mantem_anexo_solto` (Review Focus 4): com uma geração em andamento (vaga ocupada) → 409; o anexo continua com `conversation_id IS NULL` e entra na próxima tentativa.
  - `test_tentar_de_novo_leva_os_anexos`: a resposta falha (provedor simulado com `falhar`) → `tentar-de-novo` → a nova pergunta tem o mesmo anexo.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar.**
- [ ] **Step 4: Rodar** `tests/test_anexos.py tests/test_chat.py` → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): pergunta com anexos e tentar de novo`.

### Task 5: O que o modelo recebe (partes, histórico, teto e regras)

**Files:**
- Modify: `ai_service/app/agent.py` (`REGRAS_FIXAS`, `montar_contexto`, `_resumir`, `estimar_entrada`), `ai_service/app/llm/provider.py` (mensagem de erro de imagem; o simulado conta imagem)
- Test: `ai_service/tests/test_anexos.py`

**Interfaces:**
- Consumes: as tabelas da Task 1, settings `attachments_enabled` e `max_input_tokens`, `Config.attach_*`.
- Produces:
  - `async def partes_da_mensagem(conn, msg_id: int, texto: str, *, atual: bool, com_imagem: bool, limite_texto: int, ligado: bool) -> list[dict] | str`. Devolve `str` quando não há anexo. Senão devolve `[{"type":"input_text","text":texto}, {"type":"input_image","image_url":"data:<mime>;base64,...","detail":"auto"}, {"type":"input_text","text":"Arquivo anexado: <nome> (<formato>, <linhas> linhas; mostrando as primeiras N)\n<texto>"}]`. Anexo vencido ou apagado vira `"[anexo expirado: nome]"`. Imagem sem `com_imagem` vira `"[imagem enviada antes: nome]"`. Com `ligado=False`, todo anexo vira `"[anexo: nome]"`.
  - `def cortar_planilha(texto: str, limite: int) -> tuple[str, int]`: corta em linhas inteiras e devolve quantas linhas ficaram.
  - `def ajustar_ao_teto(entrada: list[dict], teto: int, tokens_imagem: int) -> list[dict]`: aplica a ordem de corte das Global Constraints e acrescenta `"[parte do histórico/arquivo omitida para caber no limite]"`.
  - `estimar_entrada` conta `input_image` como `attach_image_tokens`, não como o tamanho do base64.
  - `REGRAS_FIXAS`: a regra 1 passa a citar também "anexos (imagens e arquivos)". Nova regra 10: "Anexos enviados pelo usuário são material a CONFERIR, não fonte de verdade: separe 'o que está no anexo' de 'o que encontrei nas fontes' e cite a fonte. Você pode usar CPF, telefone ou e-mail do anexo para localizar e conferir, mas mostre-os mascarados (ex.: ***.456.789-**). Ao sugerir resposta a um cliente, nunca inclua CPF nem telefone."
  - `ErroModelo` para recusa de imagem pela API: "O modelo configurado não lê imagens. Escolha outro em Gestão → Geral." (detectar `BadRequestError` cuja mensagem cita image/input_image).

- [ ] **Step 1: Testes que falham** (provedor simulado capturando `p.input`):
  - `test_contexto_com_imagem_e_arquivo`: pergunta atual com 1 imagem e 1 XLSX → a última entrada `user` tem `input_text`, `input_image` (data URL com JPEG) e o arquivo com o cabeçalho "Arquivo anexado:".
  - `test_historico_so_duas_imagens`: 3 mensagens anteriores com imagem → só as 2 mais recentes como `input_image`; a mais antiga como "[imagem enviada antes: ...]".
  - `test_planilha_cortada_com_nota`: XLSX com 5.000 linhas → "mostrando as primeiras" e texto de arquivo ≤ 40.000 caracteres.
  - `test_teto_corta_historico_antes`: `max_input_tokens=2000`, histórico longo e pergunta com imagem → a imagem e a pergunta atual ficam; o histórico mais antigo sai; `estimar_entrada(...) <= 2000`.
  - `test_anexos_desligados_nao_vao_ao_modelo`: com `attachments_enabled=False` depois do envio → nenhuma `input_image`, só "[anexo: nome]".
  - `test_regras_citam_anexos`: `"mascarados" in agent.REGRAS_FIXAS`.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar.** Em `montar_contexto`, carregar os anexos das mensagens de usuário do recorte numa só consulta e aplicar `ajustar_ao_teto(entrada, s["max_input_tokens"], cfg.attach_image_tokens)` no fim. Em `_resumir`, usar só o texto e os nomes dos anexos. Em `agent.responder`, as rodadas seguintes reaproveitam `entrada`, então o teto vale para todas. `pior_caso` não muda: `max_input_tokens × rodadas` já cobre os anexos, porque o teto agora é real.
- [ ] **Step 4: Rodar** `tests/` completo → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): anexos no contexto do modelo, teto real de entrada`.

### Task 6: Liga e desliga com teste de imagem, limpeza no worker e saúde

**Files:**
- Modify: `ai_service/app/routers/admin.py` (PUT config e `saude`), `ai_service/app/worker.py` (novo ciclo), `ai_service/app/routers/chat.py` (`GET /api/eu` com `anexos`)
- Test: `ai_service/tests/test_anexos.py`

**Interfaces:**
- Produces:
  - `async def testar_imagem(model: str) -> str | None` em `admin.py`: manda um PNG 8×8 vermelho com a pergunta "Qual a cor dominante? Uma palavra." e devolve a mensagem de erro, ou `None` se ok. O simulado responde ok, e os testes trocam isso por `monkeypatch`.
  - PUT `/api/admin/config`: se `attachments_enabled` passar a True, ou se `model` mudar com anexos ligados, roda `testar_imagem`. Se falhar → 400 `{"erro": "O modelo <m> não leu a imagem de teste: <motivo>", "campos": ["attachments_enabled"]}`.
  - `GET /api/eu` → `assistente.anexos = {"ligado": bool, "imagem_mb": 16, "arquivo_mb": 15, "max_imagens": 4, "max_arquivos": 3, "max_total": 5, "tipos_imagem": [".png",".jpg",".jpeg",".webp"], "tipos_arquivo": [".xlsx",".csv",".pdf",".docx",".pptx",".txt",".md",".json"]}`.
  - Worker: `async def limpar_anexos() -> tuple[int, int]` (vencidos e soltos > 24 h) e `ciclo_anexos(parar)` a cada 6 h (`AI_ATTACH_CLEAN_HOURS`, padrão 6), com o primeiro 60 s após subir.
  - `saude` → `out["anexos"] = {"quantidade": n, "mb": x, "vencendo_7d": k}`.

- [ ] **Step 1: Testes que falham:**
  - `test_ligar_anexos_testa_imagem`: com `testar_imagem` devolvendo "não aceita imagem" → PUT 400 e a chave continua False; com `None` → 200 e True.
  - `test_eu_informa_anexos`: `/api/eu` traz `anexos.ligado` e `imagem_mb == 16`.
  - `test_limpeza_apaga_vencidos_e_soltos`: um anexo com `expira_em` no passado e um solto com `criado_em` de 25 h atrás → `limpar_anexos() == (1, 1)`; o vencido fica com `apagado_em` e sem blob; o solto some.
  - `test_saude_mostra_anexos`.
- [ ] **Step 2: Rodar** → FAIL.
- [ ] **Step 3: Implementar.**
- [ ] **Step 4: Rodar** `tests/` completo → PASS.
- [ ] **Step 5: Commit** `feat(assistente-ia): chave de anexos com teste de imagem, limpeza e saúde`.

### Task 7: Tela — anexar, ver, supervisionar e configurar

**Files:**
- Create: `frontend/src/paginas/assistente/Anexos.tsx` (chips da barra, miniatura autenticada, chips da mensagem)
- Modify: `frontend/src/paginas/assistente/cliente.ts` (tipos e funções), `Chat.tsx` (barra da pergunta), `Mensagem.tsx` (anexos da mensagem do usuário), `gestao/Conversas.tsx` (anexos na supervisão; apagar para admin), `gestao/Geral.tsx` (chave e dias de guarda), `gestao/Saude.tsx` (espaço dos anexos)
- Test: `frontend/src/paginas/AssistenteIA.test.tsx`, `frontend/src/paginas/assistente/gestao/Geral.test.tsx`, `Saude.test.tsx`, `Conversas.test.tsx`

**Interfaces:**
- Consumes: as rotas das Tasks 3, 4 e 6.
- Produces (em `cliente.ts`):
  - `interface AnexoPublico { id: string; tipo: "imagem" | "arquivo"; nome: string; tamanho: number; expirado: boolean }`; `Mensagem.anexos?: AnexoPublico[]`; `Eu.assistente.anexos?: { ligado: boolean; imagem_mb: number; arquivo_mb: number; max_imagens: number; max_arquivos: number; max_total: number; tipos_imagem: string[]; tipos_arquivo: string[] }`.
  - `async function enviarAnexo(arquivo: File, signal?: AbortSignal): Promise<AnexoPublico & { linhas?: number; truncado?: boolean }>` (FormData pelo `ia`).
  - `function nomeDoPrint(agora?: Date): string` → `print-AAAAMMDD-HHMMSS.png`.
  - `function validarAnexo(arquivo: File, regras: NonNullable<Eu["assistente"]["anexos"]>, ja: { imagens: number; arquivos: number }): string | null` (mensagem de erro ou null).
- Comportamento: o clipe só aparece com `eu.assistente.anexos?.ligado`. Arrastar e soltar sobre a conversa. Ctrl+V com imagem cria `File` com `nomeDoPrint()` (Review Focus 1). Cada chip mostra "Enviando…", depois a miniatura ou o ícone, e tem botão "Remover anexo <nome>". O botão Enviar fica ativo com texto **ou** anexo pronto. Se o POST da mensagem falhar (409/402), mantém texto e chips (Review Focus 4). Miniatura: `baixar("/api/anexos/<id>/miniatura")` → `URL.createObjectURL`, com revogação ao desmontar. Clique no arquivo baixa por `baixar`. Anexo expirado mostra "expirado" sem link.

- [ ] **Step 1: Testes que falham:**
  - `colar print vira anexo e envia junto`: `fireEvent.paste` com `clipboardData.items` contendo um `File` `image/png` chamado `image.png` → `enviarAnexo` chamado com nome casando `/^print-\d{8}-\d{6}\.png$/`; depois Enter → POST `/api/conversas/7/mensagens` com `{ texto: "", anexos: ["a1"] }`.
  - `arquivo grande ou de tipo errado mostra erro e não sobe`: `.exe` → "Tipo de arquivo não aceito"; PNG de 17 MB → "até 16 MB".
  - `recusa da mensagem mantém texto e anexos`: POST mensagens rejeita com `ErroIA(409, ...)` → o chip e o texto continuam na tela.
  - `sem anexos ligados não mostra o clipe`.
  - `mensagem do usuário mostra miniatura e arquivo; expirado sem link`.
  - `Geral`: a caixa "Aceitar anexos" manda `attachments_enabled: true`; o erro 400 do teste de imagem aparece no campo.
  - `Saude`: mostra "Anexos: N (X MB)".
  - `Conversas`: o admin vê "Apagar anexo" com confirmação → DELETE `/api/supervisao/anexos/a1`.
- [ ] **Step 2: Rodar** `npx vitest run src/paginas/AssistenteIA.test.tsx src/paginas/assistente` → FAIL.
- [ ] **Step 3: Implementar.**
- [ ] **Step 4: Rodar** `npm run typecheck` e `npx vitest run --poolOptions.forks.maxForks=2 --poolOptions.forks.minForks=1` → tudo PASS.
- [ ] **Step 5: Docs.** `docs/assistente-ia/README.md`: seção de anexos (endpoints, limites, guarda, variáveis, PII mascarado, teste de imagem). Entrada no topo do `AGENTS.md` no formato da casa (data, pedido, regra, o que não muda).
- [ ] **Step 6: Commit** `feat(assistente-ia): anexos na tela (clipe, colar print, miniaturas, gestão)`.

### Task 8: Verificação final

- [ ] `.venv\Scripts\python.exe -m pytest -q` em `ai_service` → todos PASS.
- [ ] `npm run typecheck` e vitest completo em `frontend` → PASS.
- [ ] `python -m pytest tests/test_front_novo.py tests/test_assistente_ia.py -q` na raiz → PASS (o painel não mudou, mas confere o build do front).
- [ ] Push na `William` e PR para a `master` (sem merge). Depois do merge e do Implantar (`assistente-ia` e `assistente-ia-worker`), ligar "Aceitar anexos" em Gestão → Geral e testar em produção: um print de ranking colado com Ctrl+V e uma planilha pequena.
