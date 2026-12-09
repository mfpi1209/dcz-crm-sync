# Módulo financeiro — etapas 1 a 4: relatório de implementação

> **Atualização 09/12/2026:** as telas foram refeitas no front novo (React, `/app/financeiro`, `/app/financeiro_dashboards`, `/app/financeiro_simulador`), com as mesmas rotas e o mesmo comportamento. Os prints desta pasta foram tirados no layout antigo e valem para conferir números e regras, não o visual.

Branch `feat/financeiro`, criada a partir de `feat/permissao-rotas` (`f842642`). Nada foi commitado, enviado, mergeado ou publicado. Nada foi feito no banco de produção. Os testes de banco rodaram num Postgres 16 descartável em Docker local.

## 1. O que foi entregue

| Etapa | Entrega |
|---|---|
| 1. Dados | `sql/financeiro_up.sql` cria 19 tabelas `fin_*` e `financeiro_down.sql` desfaz a migração. A migração é idempotente e foi testada indo e voltando. Valores ficam em centavos inteiros. Um trigger impede alocar repasse acima do saldo do repasse ou do lançamento. Pagamento, comissão apurada, comissão reportada e repasse ficam em tabelas separadas. |
| 2. Configurações | Página **Financeiro** (menu Comercial, ao lado de Repasse) com: regras de comissão (rascunho, simulação, publicação, arquivamento e revisões), calendário de turmas (com revisões e prévia do impacto), custos com classe, natureza e rateio, e parâmetros. Cinco subpermissões independentes são conferidas no servidor. Toda alteração fica em `fin_auditoria` com o motivo. |
| 3. Importação e conciliação | Leitor do relatório de repasse da instituição em .xlsx/.csv, no formato real do "repase geral.xlsx". Fluxo: prévia (válidas, duplicadas, já importadas, inválidas, totais por natureza e por mês) → publicação em segundo plano → vínculo da linha à matrícula (instituição+RGM; RGM sem instituição só com candidato único; ambiguidade vai para a fila) → comissão apurada × reportada → pendências → cobertura. Também tem: registro e confirmação de repasses recebidos, alocação manual ou por sugestão FIFO, resumo de conciliação por mês e cobertura por fonte e mês. |
| 4. Motor | `financeiro/metricas.py` calcula CAC de mídia, custo de mídia por matrícula, CAC completo, LTV bruto e de contribuição, LTV/CAC, payback de contribuição e bruto, margem, resultado após aquisição, permanência acadêmica e financeira, pagantes observados e inadimplência. Todo resultado traz valor ou nulo, unidade, numerador, denominador, status, motivo, cobertura e versão do motor. `GET /api/financeiro/metricas` devolve a coorte comercial com a série M0..Mn. `POST .../metricas/reprocessar` grava a versão do cálculo (regras, lotes e data de corte) em `fin_calculos_versoes`. |

## 2. Testes

- `tests/test_financeiro_motor.py` (33 testes, sem banco): percentuais de 30% e 25%, exceção, vigência, regra ausente, conflito, mesmo arquivo duas vezes, sobreposição, duplicata no arquivo, duas matrículas da mesma pessoa, CPF ambíguo, repasse parcial, exemplo sintético da seção 4.4 (CAC R$ 100/120, LTV R$ 150/135, LTV/CAC 1,125, payback em M2), denominador zero, lacuna, média ponderada (razão das somas), coorte não madura, cancelamento, conclusão, reativação e diferença entre inadimplência, desconhecido e zero.
- `tests/test_financeiro_rotas.py`: confere que toda rota exige permissão, que escrita nunca aceita só "consultar" e que a página está registrada no painel.
- `tests/test_financeiro_pg.py` (Postgres real): instalação idempotente, regras semeadas como rascunho e sem vigência, importação repetida sem duplicar caixa, pendências `sem_matricula` e `sem_regra`, trigger contra dupla apropriação, conciliação parcial (R$ 60 de comissão e R$ 40 repassados deixam R$ 20 de saldo), LTV indisponível sem cobertura e calculado depois dela, revisão de turma com auditoria e reversão da migração.
- **Relatório real ("repase geral.xlsx", 33.356 linhas) importado duas vezes:** 33.356 pagamentos na primeira e **0 novos na segunda**. Valor recebido: R$ 5.463.188,67. Comissão reportada: R$ 1.539.079,38 (28,2%). Nesse teste o banco não tinha matrículas, então todas as linhas viraram pendência `sem_matricula`. Isso é o esperado.
- Suíte completa do painel com o Postgres local: **1209 passaram, 23 pulados, 0 falhas**, incluindo o relatório real.

Como rodar os testes de banco:
```
docker run -d --rm --name fin-pg-teste -e POSTGRES_PASSWORD=teste -e POSTGRES_USER=fin -e POSTGRES_DB=dcz_fin_teste -p 127.0.0.1:55433:5432 postgres:16-alpine
$env:FINANCEIRO_TEST_DSN="host=127.0.0.1 port=55433 user=fin password=teste dbname=dcz_fin_teste"; .\venv\Scripts\python -m pytest tests/test_financeiro_pg.py -q
```

## 3. O que o relatório real mostrou

| Descrição da comissão no arquivo | Linhas |
|---|---|
| 30% → Padrão | 13.098 |
| 0% → Sem Repasse | 9.900 |
| 30% → POLO DE OFERTA | 8.439 |
| 25% → Coworking Graduacao | 1.352 |
| 25% → CEB | 491 |
| 30% → … PROUNI | 67 |
| 10% → Padrão (Técnico) | 8 |
| 100% → POLO DE OFERTA | 1 |

Outros pontos do arquivo:
- **Instituições:** UNICID Grad EAD, Cruzeiro Grad EAD, Cruzeiro Pós-EAD (30%), Cursos Livres, Braz Cubas (25%) e Técnico.
- **Tipo Pgto:** PIX, BANCO, CARTÃO, SISTEMA, acordos de cobrança, **CANCELAMENTO** (5.262 linhas, valor 0) e **ISENÇÃO** (246).
- **Data Pgto:** de 26/05 a 01/10/2026, com 95% das linhas em setembro. O arquivo não traz competência nem vencimento.

Os arquivos mensais de agosto e setembro não foram encontrados nesta máquina. Só o relatório geral foi usado.

## 4. Decisões

**Confirmadas em 08/12/2026:**
- **O que a Eduit recebe é o "Valor Comissão" do relatório.** O repasse quita a comissão **reportada**. Os 30%/25% calculados servem só para conferir o relatório.
- **30% no EAD e 25% nos demais, desde sempre**, pela categoria da comissão. As duas regras já nascem **publicadas**, com vigência "desde sempre" (sem data de início inventada). A regra `ead-30` cobre Padrão e POLO DE OFERTA (com as variações PROUNI). A regra `outros-25` cobre Coworking Graduacao e CEB (com as variações PROUNI).
- **Todas as rubricas geram valor**, menos a **matrícula de 2027/1**. Ela vira pendência "valor a definir" até sabermos o valor. Não há nenhuma no relatório atual: as matrículas dele são todas de 2026/2.
- **"Sem Repasse" fica fora da base** (acordos sem direito da Eduit e isenções da Cruzeiro): 1.204 pagamentos, R$ 222.687,52. Essas linhas não geram comissão nem pendência.
- **Data do pagamento:** o arredondamento é irrelevante para o negócio e ficou como está.
- **Quem sai conta os meses que pagou.** Quem some do relatório do SIAA conta como TRANSFERIDO (saída), igual ao painel; o cancelado também. Se o aluno pagou, contam os meses em que gerou Valor Comissão. Se saiu sem nunca pagar, é **evasão sem pagamento**: zero meses, não gerou valor. As métricas novas da coorte são meses pagos em média (com a distribuição 0, 1, 2… meses), evasão sem pagamento (%) e nunca pagaram (%). Se faltar o relatório de algum mês, o valor aparece como observado, com cobertura parcial. O trancado também conta como saída.

**Conferência do relatório real com essas regras:** a comissão calculada dá R$ 1.539.114,56 e a informada pela instituição dá R$ 1.539.079,38. A diferença é de **R$ 35,18, em 18 linhas**, que vão para a fila de "valor divergente": Técnico a 10%, uma linha a 100% (POLO DE OFERTA) e Coworking/CEB PROUNI informados a 30%.

**Ainda em aberto:**
1. **Formato do nº do título** (`26203/06` = ciclo 2026/2, parcela 3 de 6). Já é usado para identificar a matrícula de 2027/1. Usá-lo também para a competência depende de você confirmar o formato.
2. **Custos recorrentes por coorte:** rateados pela participação da coorte nas matrículas válidas.
3. **Atribuição:** último toque do contato no Bwipo. A janela de dias ainda não foi definida.
4. **Liberação:** as tabelas só são criadas com `FINANCEIRO_ENABLED=1` ou pelo botão do admin.

## 5. Pendências e limitações

- **Caixa da Eduit:** nenhuma fonte de repasse recebido foi encontrada, então o registro é manual. Enquanto a cobertura de `repasses_eduit` não for marcada, LTV e payback aparecem como **indisponíveis**, e não como zero.
- **Cobrança e vencimento:** nenhuma fonte traz valor devido e vencimento. Por isso **inadimplência e permanência financeira** ficam indisponíveis, com o motivo, como a especificação manda.
- **Custos de Google e Meta:** o lançamento é manual na tela. A integração automática (banco `google_ads` e a tabela de campanhas Meta com `spend`) ainda precisa de inspeção dos campos antes de ser ligada.
- **Coorte acadêmica e de cobrança:** o motor já tem o relógio comercial. Os relógios acadêmico e de cobrança dependem do calendário cadastrado e do vínculo da matrícula com a turma (há rota de vínculo manual).
- **Vínculo por CPF:** a função existe (só aceita candidato único com curso e polo), mas nenhuma fonte com CPF foi ligada.
- **Tela:** o JavaScript e os templates foram validados (sintaxe e renderização), mas a página **não foi aberta no painel rodando**. Subir o app local aponta para o banco e as APIs reais do `.env`. Validar na homologação.
- **Volume de pendências:** sem matrículas sincronizadas, cada linha do relatório vira pendência "sem matrícula" (33 mil no teste). Rodar "Sincronizar matrículas" e publicar as regras **antes** de importar.

## 6. Roteiro de homologação

1. Ligar `FINANCEIRO_ENABLED=1` no ambiente de teste (ou usar `POST /api/financeiro/instalar` como admin) e conceder as subpermissões em Configurações > Usuários.
2. Em Financeiro > Configurações, clicar em "Sincronizar matrículas" e depois em "Gerar atribuição".
3. Conferir as regras `ead-30` e `outros-25` (já publicadas, desde sempre) na aba Configurações.
4. Em Importação, enviar o relatório geral, conferir a prévia contra o arquivo (33.356 linhas) e publicar. Reenviar o mesmo arquivo e confirmar que 0 linhas novas foram somadas.
5. Revisar as pendências por tipo. Registrar um repasse real, confirmar o caixa e alocar.
6. Marcar a cobertura (completo só depois de conferir os totais), lançar os custos do mês e calcular as métricas de uma coorte. Comparar com uma conta manual.
