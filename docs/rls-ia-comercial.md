# Fechar a leitura pública da `mensagens_ia` (Supabase `fcwuhwedretyomtrbgzb`)

> **Feito em 04/12/2026.** O diagnóstico mostrou o RLS **desligado** e nenhuma política (a chave pública lia e podia gravar e apagar). Rodado `ALTER TABLE public.mensagens_ia ENABLE ROW LEVEL SECURITY;`, sem criar política: a chave pública devolve `[]` (conferido), e a chave secreta segue lendo. Última mensagem: 30/07/2026 00:24 UTC.
>
> **Resto do projeto, também em 04/12:** havia mais 28 tabelas com RLS desligado e 36 views sem `security_invoker` (liam por cima do RLS). Levantamento: logs da API de 7 dias por tipo de chave (só a Captação lia com a chave pública: `cursos_salesbot_nome` e `cursos_salesbot_pos_nome`; o agente e o painel usam chave secreta, `SUPABASE_KEY` do painel = `sb_secret_`).
> - **26 tabelas:** RLS ligado sem política; lista em `public._rls_fechado_20261204`. As duas de cursos ganharam a política `"leitura publica (Captacao)"` (SELECT para `anon`).
> - **36 views:** `security_invoker = true` (materializadas: `REVOKE SELECT` de `anon`/`authenticated`); lista em `public._views_fechadas_20261204`.
> - **Conferido com a chave pública:** `recadastro_cruzeiro`, `dados_cliente`, `contador_leads`, `consultores` e as views devolvem 0 linhas; os cursos seguem com 150 e 412.
> - **Ficaram abertas:** `kommo_event_sync_runs`, `kommo_consultor_eventos` e `ia_aceites_eventos`, usadas por um processo fora do painel (02h e 08h) com chave de formato novo sem tipo no log; falta saber se é a pública.
> - **Desfazer:** laço sobre as duas tabelas de registro com `DISABLE ROW LEVEL SECURITY` / `security_invoker = false` (e `GRANT SELECT` nas materializadas).
> - **Não explicado:** em 03/12 às 16:03 (BRT) alguém, com a chave pública, pediu a lista de tabelas e tentou 9 nomes de tabela de polos em 3 segundos. Não foi sessão do Claude.

A tela IA Comercial foi aposentada em 04/12/2026: a tabela não recebe mensagens desde 30/07. Ela lia a `mensagens_ia` direto do navegador, com a chave anônima pública (está no código, em `frontend/src/paginas/ia-comercial/calculo.ts`). Com essa chave, qualquer pessoa lê as conversas do agente, sem login. Este roteiro fecha só essa leitura.

**Não mexe em outras tabelas.** O mesmo projeto atende a Captação e o Cadastro de Leads (outras tabelas); elas continuam como estão.

Onde rodar: Supabase do projeto `fcwuhwedretyomtrbgzb` → SQL Editor.

## Passo 1: diagnóstico (só lê, não muda nada)

```sql
-- RLS ligado?
SELECT c.relname AS tabela, c.relrowsecurity AS rls_ligado
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname = 'mensagens_ia';

-- Políticas que existem hoje
SELECT policyname, cmd, roles, qual, with_check
FROM pg_policies
WHERE schemaname = 'public' AND tablename = 'mensagens_ia'
ORDER BY cmd;

-- Última mensagem gravada (esperado: 30/07/2026)
SELECT max(created_at) AS ultima FROM public.mensagens_ia;
```

Mande o resultado para o Claude antes do passo 2. O que decide o SQL:
- **`rls_ligado = false`:** a tabela está aberta sem política nenhuma. O passo 2 vira `ALTER TABLE public.mensagens_ia ENABLE ROW LEVEL SECURITY;` (e mais nada, se o agente grava com a chave secreta).
- **Política `SELECT` (ou `ALL`) para `anon`/`public`:** é ela que deixa ler. Sai a `SELECT`; uma `ALL` é trocada por uma `INSERT` só, para o agente continuar podendo gravar se um dia voltar.
- **Política `INSERT` para `anon`:** fica (é com ela que o agente gravaria, se usa a chave pública).

## Passo 2: fechar a leitura pública (caso comum: uma política SELECT)

Troque `<nome da política SELECT>` pelo nome que o passo 1 mostrou.

```sql
BEGIN;
DROP POLICY "<nome da política SELECT>" ON public.mensagens_ia;
COMMIT;
```

## Passo 3: conferir

A chave pública não lê mais (use a chave de `calculo.ts`):

```powershell
curl.exe -s "https://fcwuhwedretyomtrbgzb.supabase.co/rest/v1/mensagens_ia?select=id&limit=1" -H "apikey: <chave de calculo.ts>" -H "Authorization: Bearer <chave de calculo.ts>"
```

Tem de responder `[]` (ou um erro de permissão), não uma linha. A tela IA Comercial, aberta pelo endereço, passa a mostrar "A leitura pública foi fechada em 04/12 (tela aposentada)".

## Desfazer

Recrie a política com o mesmo nome e a mesma regra do passo 1. Exemplo, se ela era `USING (true)` para `anon`:

```sql
CREATE POLICY "<nome>" ON public.mensagens_ia FOR SELECT TO anon USING (true);
```

Para voltar a usar a tela de verdade, o caminho certo é ler pelo servidor (como o Vocacional, `routes/vocacional.py`), não reabrir a leitura pública.
