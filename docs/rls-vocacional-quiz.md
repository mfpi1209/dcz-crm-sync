# Fechar a leitura pública dos dados do quiz (Supabase `rpasqowtwtwnxsbaexsb`)

> **Feito em 04/12/2026.** Saíram as políticas de SELECT do `anon` nas três tabelas e a de UPDATE em `vocacional_leads`; ficaram só as de INSERT. O quiz continua gravando (conferido). Detalhes no `AGENTS.md`, entrada de 03/12 do Vocacional. Este arquivo fica como registro e para desfazer, se um dia for preciso.

**Só depois** do deploy do PR "Vocacional lê o Supabase do quiz pelo servidor" e de conferir que o Vocacional (menu e `/app/vocacional`) abre com os mesmos números. Antes disso, fechar a leitura quebra as telas.

Onde rodar: Supabase do quiz → SQL Editor.

## Passo 1: diagnóstico (só lê, não muda nada)

```sql
-- RLS ligado em cada tabela?
SELECT c.relname AS tabela, c.relrowsecurity AS rls_ligado
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname IN ('vocacional_sessions', 'vocacional_events', 'vocacional_leads');

-- Políticas que existem hoje
SELECT tablename, policyname, cmd, roles, qual, with_check
FROM pg_policies
WHERE schemaname = 'public'
  AND tablename IN ('vocacional_sessions', 'vocacional_events', 'vocacional_leads')
ORDER BY tablename, cmd;
```

Mande o resultado para o Claude antes do passo 2. O que se espera ver:
- `rls_ligado = true` nas três;
- uma política `INSERT` para `anon` (é com ela que o site grava);
- uma política `SELECT` para `anon` ou `public` com `qual = true` (é ela que deixa qualquer um ler).

Se aparecer `rls_ligado = false`, uma política `ALL`, ou `UPDATE` em `vocacional_sessions` (a tabela tem `updated_at`), **não rode o passo 2 como está**: o SQL muda.

## Passo 2: fechar a leitura pública

Troque `<nome da política SELECT>` pelos nomes que o passo 1 mostrou.

```sql
BEGIN;
DROP POLICY "<nome da política SELECT>" ON public.vocacional_sessions;
DROP POLICY "<nome da política SELECT>" ON public.vocacional_events;
DROP POLICY "<nome da política SELECT>" ON public.vocacional_leads;
COMMIT;
```

O painel continua lendo, porque usa a chave secreta, que não passa pelo RLS.

## Passo 3: conferir logo em seguida

1. **O quiz continua gravando:** faça o quiz até o fim no site, como um visitante, e confira que a sessão, os eventos e o lead aparecem no Vocacional do painel (botão "Atualizar").
2. **A chave pública não lê mais:**
   ```powershell
   curl.exe -s "https://rpasqowtwtwnxsbaexsb.supabase.co/rest/v1/vocacional_leads?select=id&limit=1" -H "apikey: sb_publishable_v6thTQCJOfhSVT84xrvMtA_sK-Ob9sm"
   ```
   Tem de responder `[]` (ou um erro de permissão), não uma linha.

## Se o quiz parar de gravar: desfazer

Recrie a política de leitura que existia, com o mesmo nome e a mesma regra do passo 1. Exemplo, se ela era `USING (true)` para `anon`:

```sql
CREATE POLICY "<nome da política SELECT>" ON public.vocacional_leads
  FOR SELECT TO anon USING (true);
```

Faça o mesmo nas outras tabelas que você mudou. Um quiz que grava e lê de volta o que gravou (por exemplo, `.insert(...).select()` no supabase-js) precisa de leitura. Nesse caso, a correção é no código do quiz: gravar sem ler de volta.
