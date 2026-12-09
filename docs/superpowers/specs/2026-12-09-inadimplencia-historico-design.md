# Inadimplência: aba Histórico (recuperação das mensalidades antigas)

Data: 09/12/2026 · Status: aprovado e implementado (branch William)

## 1. Por que

Hoje a tela Inadimplência mostra a foto diária: cada planilha "Alunos com mensalidade em aberto" enviada no card **Inadimplentes** vira um snapshot da competência (mês de vencimento), e a curva da competência cai enquanto ela é a competência do momento. Depois que o mês passa, ninguém reenvia a planilha daquela competência, e o painel congela o número no último envio (ex.: agosto parou em 2.024 inadimplentes em 08/10).

Só que gente continua pagando fatura antiga. Na planilha de agosto tirada hoje há 1.748 títulos, contra 2.024 no último envio. O usuário quer **acompanhar essa recuperação**: uma vez por mês, subir as planilhas atualizadas de todas as competências e ver, rodada a rodada, quantos alunos ainda devem, quanto ainda está em aberto, quem pagou de fato e quem só saiu do curso.

## 2. Objetivos

- Um card novo no **Upload Acadêmico**, "Inadimplentes – Histórico", que recebe as planilhas atualizadas (uma ou mais competências por vez).
- Na tela **Inadimplência**, um seletor **Atual | Histórico** ao lado do botão "Limpar". "Atual" é a tela de hoje, sem nenhuma mudança. "Histórico" mostra a recuperação.
- No Histórico:
  - **Gráfico 1 – Alunos devendo:** eixo X = datas de upload (rodadas), uma linha por competência.
  - **Gráfico 2 – Valor em aberto (R$):** mesma forma; o tooltip mostra também a média em aberto por aluno.
  - **Gráfico 3 – % recuperado:** gráfico separado, uma linha por competência.
  - **Filtro "Upload"** com as datas das rodadas, para escolher quais entram na comparação, e filtro de competência.
  - **Cartões** da posição na data escolhida (devendo, pagaram, saíram do curso, valor recuperado) e **tabela por competência** (primeira rodada → rodada escolhida).
  - **Lista de alunos** por situação (pagou, saiu do curso, continua devendo, entrou de novo), com exportação.
- Separar quem **pagou** de quem **saiu do curso**, cruzando com o relatório de **Matriculados**.

## 3. Fora do escopo e o que não pode acontecer

- **Não mexer na aba Atual**: nem nos snapshots (`xl_snapshots`/`xl_rows` tipo `inadimplentes`), nem nas rotas `/api/inadimplencia/*` existentes, nem no card Inadimplentes do upload. As planilhas do Histórico **não** entram nos números da Atual, e as da Atual não entram no Histórico.
- Não expor no MCP/ChatGPT agora (pode vir depois, lendo o resumo pronto).
- Não corrigir agora a taxa de junho da aba Atual (base de 1.687 alunos), nem o "1 arquivos" do card atual. São assuntos separados.
- Falha a evitar: tela lenta ou travando o painel. O gunicorn tem 4 threads; nada de varrer títulos de todas as rodadas a cada abertura.
- Falha a evitar: número do passado mudando sozinho. O resultado de uma rodada não pode mudar quando chega um Matriculados novo.

## 4. Abordagens consideradas

| | Como | Prós | Contras |
|---|---|---|---|
| **A (escolhida)** | Tabelas próprias; no upload, o painel grava os títulos, classifica cada aluno contra a rodada anterior e o Matriculados do dia, e grava um resumo por competência. A tela só lê o pronto. | Rápida, não pesa no painel, números de cada rodada ficam fotografados. | 4 tabelas novas e mais código no upload. |
| B | Reusar `xl_snapshots` com tipo novo e calcular tudo ao abrir a tela. | Menos estrutura nova. | Varre tudo a cada abertura (problema das rotas pesadas de hoje); cruzaria com o Matriculados atual, mudando o passado. |
| C | Igual ao A, com o processamento em segundo plano depois do upload. | Aguenta planilhas muito maiores. | Desnecessário hoje (13 mil linhas processam em segundos). Dá para migrar do A para o C sem refazer nada. |

O usuário escolheu **A**.

## 5. Desenho

### 5.1 Rodada

- **Rodada = dia do upload** (data em BRT). A ideia é uma rodada por mês, mas o painel não impõe isso.
- Uploads no mesmo dia somam na mesma rodada. **Reenviar a mesma competência no mesmo dia substitui** a dela naquela rodada (para um arquivo errado não virar rodada extra). *(Chamada minha.)*
- Cada arquivo é tratado sozinho: a competência sai da coluna **Vencimento** (≥ 90% dos títulos no mesmo mês, regra já usada em `routes/upload.py::_compute_competencia_predominante`). Arquivo sem competência predominante é recusado com mensagem, sem derrubar os outros arquivos do mesmo envio. A linha de total no fim da planilha (sem vencimento) é ignorada.
- Formato aceito: o "novo" ("Alunos com mensalidade em aberto", colunas RGM, Aluno, CPF, Celular, Whatsapp, Email pessoal, Email Acadêmico, Polo, Curso, Esc. Cobrança, Tipo Título, Vencimento, Aviso, Valor). Reaproveitar a leitura de `_parse_alunos_mensalidade_aberto`. .xlsx/.xlsm; sem .zip nem "pasta do servidor" nesta versão.
- **Apagar rodada:** só a **última**, só admin, com confirmação. *(Chamada minha: apagar uma do meio obrigaria a reclassificar as seguintes.)*

### 5.2 O que se guarda (LGPD: o mínimo)

Por título: rodada, competência, RGM (só dígitos, como `rgm_digits`), nome do aluno, polo, curso, tipo de título, vencimento, valor. **Não guardar CPF, celular, WhatsApp nem e-mails** (a lista da tela não precisa deles). *(Chamada minha.)*

### 5.3 Classificação de cada aluno (por RGM, por competência)

Compara a rodada com **a rodada anterior que tem a mesma competência**:

| Situação | Regra |
|---|---|
| Continua devendo | estava na anterior e está nesta |
| Pagou | estava na anterior, não está nesta, e está **EM CURSO** no Matriculados |
| Saiu do curso | estava na anterior, não está nesta, e no Matriculados tem outra situação (cancelado, trancado, transferido...) |
| Sem matrícula encontrada | estava na anterior, não está nesta, e o RGM não aparece no Matriculados (pode ser técnico, outra empresa ou fora do relatório). Fica separado para não inflar "Saiu do curso". *(Chamada minha.)* |
| Entrou de novo | não estava na anterior e está nesta |

- **Matriculados usado:** o snapshot `matriculados` mais recente **no momento do upload** (o card Matriculados do Upload Acadêmico). Grava-se no aluno a situação encontrada e o id/data desse snapshot, para a classificação ficar fotografada. Aluno com mais de uma linha no Matriculados (multi-curso) conta como EM CURSO se qualquer linha estiver EM CURSO.
- A **primeira rodada** de uma competência não tem anterior: todos ficam "continua devendo" e ela é a base do % recuperado.
- **Mudou em 09/12, a pedido do usuário:** se a aba Atual tem relatório dessa competência com data anterior à rodada, o último **dentro do próprio mês da competência** vira a base (sem relatório no próprio mês, o último antes da rodada) (gravado como rodada própria, na data dele, arquivo "Aba Atual (relatório #id)"). Só sem esse relatório a primeira rodada do Histórico é a base.
- Conta-se **aluno (RGM)**, não título. Valor do aluno = soma dos títulos dele na competência.
- **O Valor da planilha não é fixo.** Nas planilhas de 09/12, o mesmo aluno tem o título de agosto 33% maior (mediana) que o de dezembro: juros/multa ou perda do desconto de pontualidade. Por isso **não** existe "pagamento parcial" pela diferença de valor: quem continua devendo só tem o valor em aberto atualizado. O valor de quem pagou é o valor do título **na última rodada em que ele apareceu**. *(Chamada minha.)*
- **Tipos de título:** entram todos, como na aba Atual no formato novo (quase tudo é MENSALIDADE; há poucos "PGTO. A MENOR" e "MATRÍCULA"). *(Chamada minha.)*
- **Limite conhecido:** acordo ou renegociação que tira o título da lista com o aluno em curso aparece como "Pagou". A planilha não diferencia. A tela deve dizer isso numa nota.

### 5.4 Resumo por rodada × competência (gravado no upload)

- alunos devendo, valor em aberto, média em aberto por aluno;
- pagaram e valor pago **nesta rodada**; saíram do curso e valor que saiu; entraram de novo;
- base da competência (alunos e valor da primeira rodada);
- **% recuperado (acumulado), só sobre a base** (alunos da primeira rodada da competência): alunos = alunos da base que, na rodada, estão fora da lista e cuja última saída foi "pagou" ÷ alunos da base; valor = soma do valor **na primeira rodada** desses alunos ÷ valor da primeira rodada (mesma régua, sem efeito dos juros). Quem saiu do curso ou não tem matrícula encontrada não conta como recuperado. Quem volta a dever ("entrou de novo") deixa de contar como recuperado, então o % pode cair. Alunos que entram depois da primeira rodada não mudam a base; aparecem em "entrou de novo". *(Chamada minha.)*
- **Valor em aberto (gráfico 2)** é o que a planilha diz em cada rodada, com juros; a nota da tela explica que ele pode subir mesmo com gente pagando.

### 5.5 Banco (Postgres `dcz_sync`)

Quatro tabelas novas, criadas como as outras do painel (`CREATE TABLE IF NOT EXISTS` no boot, em `db.py`; o repositório não tem `sql/schema.sql`). Nomes sugeridos:

- `inad_hist_rodada` (id, data BRT única, criado_em, criado_por)
- `inad_hist_arquivo` (id, rodada_id, competencia `YYYY-MM`, nome do arquivo, linhas, enviado_em, enviado_por, matriculados_snapshot_id)
- `inad_hist_aluno` (rodada_id, competencia, rgm, nome, polo, curso, valor_aberto, qtd_titulos, valor_anterior, situacao: devendo|pagou|saiu|entrou, situacao_matriculado) — uma linha também para quem **saiu** da lista (para listar e somar o valor recuperado)
- `inad_hist_resumo` (rodada_id, competencia, os números do 5.4)

Os títulos individuais podem ficar numa quinta tabela (`inad_hist_titulo`) ou só agregados no aluno; fica com quem constrói, desde que a lista e a exportação tenham o que a seção 2 pede. Índices por (competencia, rodada) e (rodada, competencia, situacao).

Tudo de um upload numa transação: ou a competência entra inteira (títulos, alunos, resumo) ou não entra.

### 5.6 Rotas (Flask, blueprint da inadimplência)

- `POST /api/inadimplencia/historico/upload` (multipart, vários arquivos) → por arquivo: competência, títulos, alunos, ou erro.
- `GET /api/inadimplencia/historico/rodadas` → datas das rodadas e competências de cada uma.
- `GET /api/inadimplencia/historico/resumo?rodadas=&competencias=` → séries dos 3 gráficos e a tabela (só lê `inad_hist_resumo`). **Posição numa data** = para cada competência, a última rodada dela até aquela data (uma rodada pode não trazer todas as competências). Cartões e tabela usam essa posição; "pagaram/saíram" dos cartões somam o que aconteceu desde a rodada anterior de cada competência. *(Chamada minha.)*
- `GET /api/inadimplencia/historico/alunos?rodada=&competencia=&situacao=&pagina=` → lista paginada; `&formato=csv` para exportar (RGM, nome, polo, curso, valor, situação, situação no Matriculados).
- `DELETE /api/inadimplencia/historico/rodada/<id>` → só a última, só admin.

Permissões no `permissoes.py`: leitura = mesma da tela Inadimplência (`inadimplencia`); upload = mesma do Upload Acadêmico (`update`); apagar = admin.

### 5.7 Telas (React, `frontend/src`)

- **Upload Acadêmico** (`paginas/Update.tsx`): card novo "Inadimplentes – Histórico", aceita vários .xlsx/.xlsm, mostra o resultado por arquivo e a última rodada.
- **Inadimplência** (`paginas/Inadimplencia.tsx`): seletor **Atual | Histórico** onde o usuário circulou (antes de "Limpar"). Em "Atual", nada muda. Em "Histórico", os filtros de cima (Recentes, 3 meses, datas) dão lugar a **Upload** (datas das rodadas, várias) e **Competência**. *(Chamada minha: os filtros da Atual não têm sentido aqui.)* Componentes novos numa pasta própria (ex.: `paginas/inadimplencia/recuperacao/`). Atenção: já existe um `Historico.tsx` ("Histórico de snapshots") na Atual; não confundir nem renomear.
- Esboço:

```
[Upload: 09/12 ✓ 09/01 ✓ ...] [Competência: todas ▾]   [Atual | Histórico]  Limpar  Aplicar
┌ Devendo ┐ ┌ Pagaram ┐ ┌ Saíram do curso ┐ ┌ Valor recuperado ┐   (rodada mais recente do filtro)
Gráfico 1  Alunos devendo        — X: rodadas · uma linha por competência
Gráfico 2  Valor em aberto (R$)  — tooltip com média por aluno
Gráfico 3  % recuperado          — acumulado, uma linha por competência
Tabela por competência: 1ª rodada → rodada escolhida · pagaram · saíram · R$ recuperado · %
Lista de alunos [Pagou | Saiu do curso | Devendo | Entrou de novo]  [Exportar]
Nota: "Pagou" inclui acordos/renegociações; a planilha não diferencia.
```

- Gráficos no mesmo estilo da "Evolução da taxa" (reaproveitar o que `GraficoEvolucao.tsx`/`grafico.ts` já usam). Sem a tela antiga em `templates/`/`static/` (só o React).

## 6. Testes e como validar

- **Testes automáticos** (pytest e vitest), cobrindo: competência por arquivo e recusa de arquivo misto; substituição no mesmo dia; as 4 situações; cruzamento com Matriculados (EM CURSO, outra situação, ausente, multi-curso); % recuperado acumulado e parcial; primeira rodada; apagar só a última; permissões; a aba Atual continua igual (snapshot test das rotas atuais).
- **Teste local antes de cada commit**, a pedido do usuário: subir o painel em `localhost`, enviar as 5 planilhas de 09/12 (agosto a dezembro) e uma segunda rodada simulada, e conferir as telas. Para simular uma rodada em outro dia, o upload aceita uma data de rodada **só quando o painel roda com uma variável de ambiente de teste ligada** (nunca em produção); nos testes automáticos a data é passada direto à função. *(Chamada minha.)*
- Casos de conferência (planilhas de 09/12): agosto 1.748 títulos / 1.747 alunos / R$ 504.773,14; setembro 2.565 / 2.521; outubro 3.310 / 3.287; novembro 4.464 / 4.448; dezembro 13.650 / 13.606. A linha final de cada planilha (sem vencimento) é total e fica fora.

### 6.1 Ambiente do teste local

> **Mudou em 09/12, depois da aprovação:** sem Postgres local. As tabelas foram criadas direto no banco de produção e o painel local (`scripts/painel_local.ps1`, `AGENDADOR=nenhum`) aponta para produção; os testes de banco usam um schema temporário. O texto abaixo é o plano original.

- Postgres instalado na máquina do usuário (Windows), banco próprio (ex.: `dcz_sync_local`). O download e a instalação são feitos com o ok do usuário na hora (nome do instalador, origem e tamanho informados antes).
- O painel local roda com `DB_HOST`/`DB_NAME`/`DB_USER`/`DB_PASS` apontando para esse banco, por variável de ambiente da sessão (o `.env` de produção não é editado nem commitado). **O painel local nunca grava no banco de produção.**
- Estrutura criada pelo próprio boot do painel e por `sql/schema.sql`; um usuário admin de teste (credencial gerada e anotada só no arquivo local de exemplo, fora do Git).
- Matriculados: um relatório de Matriculados enviado pelo card do Upload Acadêmico local (arquivo que o usuário já tem), para o cruzamento funcionar.
- Bancos que essas telas não usam (`kommo_sync`, `disparos`, Supabase) podem ficar sem acesso no teste local; o que falhar fora do escopo é anotado, não corrigido.

## 7. Para quem constrói decidir

Nomes finais de tabelas e componentes, guardar ou não os títulos individuais (5.5), bibliotecas de gráfico já usadas no front, paginação da lista, formato do CSV, texto da nota.

## 8. Em aberto

- Branch: pela regra do repositório, o trabalho vai na branch única `William`.
