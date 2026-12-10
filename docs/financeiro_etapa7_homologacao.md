# Etapa 7: homologação do módulo de Inteligência Financeira e Performance

Data: 09/12/2026 · Branch: `feat/financeiro-front-novo` (worktree `dcz-fin-novo`) · Ambiente: demo local (`127.0.0.1:5055`, banco `dcz_painel_demo_teste` em Docker) com dados reais de out/nov.

Nada foi publicado. Não houve deploy nem alteração em produção, e o trabalho ainda não foi commitado. Em produção só foram feitas consultas de leitura, autorizadas antes (cópia das matrículas, levantamento das fontes).

---

## 1. Funcionalidades implementadas (etapas 1 a 6 e correções desta etapa)

| Área | O que faz | Onde |
|---|---|---|
| Importação de repasse | .zip do portal (uma planilha por polo, aba "Comissão Detalhado"), .xlsx e .csv. A prévia mostra válidas, duplicadas, já importadas e inválidas, e confere o "Total Comissão" de cada planilha. Publicar é uma transação só, e arquivo repetido não soma. | `financeiro/importador.py`, aba Importação |
| Matrículas | Sync do `bwipo_painel_base` (SIAA). Situação vira evento acadêmico na data do sync. | `repo.sincronizar_matriculas` |
| **Histórico de matrículas (novo)** | Aceita planilha de matrículas antigas de qualquer período. A prévia não grava; gravar exige motivo e só acrescenta RGM novo; depois, religa os pagamentos sem matrícula. | `financeiro/historico.py`, card na aba Importação |
| Regras de comissão | Versionadas: rascunho → simular → publicar. Retroatividade por reprocessamento; a versão antiga fica guardada. | aba Configurações |
| Conciliação | Comissão apurada (regra), reportada (relatório) e repasse confirmado (caixa) ficam separados; alocação com teto de saldo. | aba Repasses e conciliação |
| Custos | Gasto de mídia do mês lançado à mão (Google, Meta, outros), além de custos diretos, indiretos e recorrentes com rateio. | aba Repasses / Cobertura |
| Cobertura | Por fonte e mês: completo, parcial ou ausente. Mês sem cobertura fica como lacuna, nunca como zero. | aba Cobertura |
| Métricas da coorte | Usa o mesmo motor dos Dashboards; mostra numerador, denominador, cobertura e motivo. | aba Métricas |
| Dashboards (8 visões) | Executiva, CAC, permanência, LTV e margem, payback, canal/campanha/anúncio, rentabilidade e qualidade. Filtros e exportação CSV. | página Dashboards Financeiros |
| Simulador | Premissas a partir do histórico, cenários salvos e comparados, metas, CSV. | página Planejamento e Simulação |
| Tutorial | Bloco "Como usar" em cada página e aba. | `tutoriais.tsx` |
| Permissões | 7 páginas (`financeiro_consultar`, `importar`, `conciliar`, `regras`, `reprocessar`, `dashboards`, `simulador`), checadas no servidor. | `routes/financeiro.py` |

### Como o painel separa real, parcial, indisponível e projetado (item 7)
- **Real (validado):** todas as fontes do mês completas. Selo ✓.
- **Parcial:** alguma fonte parcial, ou entrada **estimada** pela comissão reportada (`natureza: "estimativa"`, observação na tela). Selo laranja.
- **Indisponível:** falta uma fonte, ou o denominador é zero. O valor fica **nulo** e o motivo aparece na tela, nunca 0.
- **Projetado:** só no Simulador, marcado como projeção e separado do realizado.

---

## 2. Testes realizados e resultados

| Bateria | Resultado |
|---|---|
| pytest completo (backend, com os testes de Postgres ligados num banco `_teste` descartável) | **2.763 passaram, 1 falhou** (pré-existente e fora do módulo, ver §4) |
| pytest do módulo financeiro | **90 passaram**, 1 pulado (precisa do zip real) |
| vitest (front) | **1.496 passaram** (106 arquivos) |
| TypeScript (`tsc --noEmit`) | sem erros |
| Build de produção do front (`vite build`) | ok |
| **Fórmulas, conferidas de forma independente** (SQL próprio × motor, dados reais) | **11 de 11 batem**: comissão apurada por linha, exclusão de "Sem Repasse" e da instituição 140, nenhum lançamento vigente duplicado, nenhum evento duplicado, tamanho da coorte, LTV, natureza (estimativa), total executivo, conciliação de out e nov |
| **Ponta a ponta pela API** (demo) | **11 de 11** (detalhe abaixo) |
| **Desempenho** (57 mil pagamentos reais) | **19 de 19** respostas ok. Todas as visões abaixo de 1,1 s sem cache e 0,02 s com cache; CSV abaixo de 0,05 s; aba Métricas de 13,6 s para **0,17 s** |
| Segurança | Sem login: 401 em todas as rotas testadas (prévia, reprocessar, mídia, conciliação, dashboards). Auditoria de código: toda rota tem `exige_pagina`; SQL todo parametrizado; o nome do aluno nunca sai na API |

Cenários ponta a ponta executados:
1. Reimportar o mesmo zip de novembro: 0 linhas novas, 28.977 "já importadas" e aviso de "arquivo idêntico já publicado no lote 2". Prévia descartada.
2. Mudança retroativa: regra nova de 31% a partir de 01/11. A simulação mostrou 20.407 lançamentos afetados **sem gravar**. Publicada e reprocessada, a comissão apurada de **nov** foi de R$ 1.470.174,62 para R$ 1.511.869,34, **out sem mudança** e a reportada intacta. Arquivada e reprocessada de novo, **voltou exatamente ao original**.
3. Histórico de matrículas: prévia com 265 linhas, 263 novas, 1 repetida, 1 inválida (sem RGM) e **579 pagamentos sem matrícula que passariam a ter**. Nada gravado na demo.
4. Mesma coorte (out/2026) nas duas telas: LTV bruto de **R$ 53,26** nos Dashboards e na aba Métricas.

Números reais conferidos (repasses de out e nov):
- out: 28.466 linhas, comissão reportada R$ 1.469.003,15, 27 planilhas, todos os totais conferem;
- nov: 28.977 linhas, R$ 1.478.354,14, 32 planilhas, todos conferem;
- a apurada pelas regras bate 99,8% com a reportada.

---

## 3. Inconsistências encontradas e corrigidas nesta etapa

| # | Problema | Correção | Teste |
|---|---|---|---|
| 1 | Aba Métricas calculava diferente dos Dashboards: CAC sem rateio com filtro (até 20× maior), custo recorrente sem rateio, corte não aplicado, pagantes por competência. Além disso, o "resultado após aquisição" saía com valor bruto quando o LTV estava indisponível. | Métricas passou a usar o motor dos Dashboards | testes antigos da aba, mais a comparação na demo |
| 2 | Lançar só o Google zerava o Meta (CAC "validado" errado) | Cobertura completa só com Google e Meta; senão, parcial | `test_midia_so_google_fica_parcial` |
| 3 | Reprocessar fazia um UPDATE por pagamento (20 mil) | Um UPDATE em lote | E2E retroativo |
| 4 | Aba Métricas levava 13,6 s (subconsulta por cobrança, sem índice) | Índice `idx_fin_pag_cobranca` e JOIN agregado | 0,17 s na demo |
| 5 | Um repasse podia ser alocado na comissão apurada e na reportada do mesmo pagamento (caixa em dobro) | Só aceita o tipo `repasse_aloca_em` vigente | `test_conciliacao_nao_excede_saldo_e_metricas` |
| 6 | Uma linha de estorno de comissão derrubava a publicação do lote inteiro | Vira erro da linha na prévia | `test_comissao_negativa_e_erro_de_linha` |
| 7 | Margem e resultado ficavam "validados" mesmo com entrada estimada ou parcial | Herdam a cobertura das fontes | regressão |
| 8 | Quem só conciliava podia marcar custo como "completo" (custo ausente valendo zero) | Cobertura de `custos_*` exige permissão de regras | rota |
| 9 | CSV: texto de UTM/anúncio começando com `=` virava fórmula no Excel | Prefixo `'` | `test_csv_nao_executa_formula` |
| 10 | Parâmetro inválido dava erro 500 | Responde 400 | rota |
| 11 | Permanência sumia (desconhecida) em qualquer corte anterior ao sync | **Mantido de propósito** e documentado: o SIAA não diz quando o aluno saiu, então datar "ativo" na matrícula faria quem saiu aparecer ativo (100% falso). Com o sync diário, o histórico se forma daqui para a frente. | `test_sincronizar_matriculas_situacao_e_foto_do_sync` |

---

## 4. Pendências de dados e de configuração

### Fontes de dados (item 5)
| Fonte | Situação | Efeito |
|---|---|---|
| Matrículas (SIAA → `bwipo_painel_base`) | **Disponível** | Coorte, vínculo e permanência a partir do sync |
| Matrículas antigas (veteranos) | **Falta o arquivo**: importador pronto | 25.728 pagamentos sem matrícula (RGMs antigos, mediana 43M contra 49,5M dos vinculados; concentrados no Morumbi) |
| Repasses (relatório do portal) | **Disponível** (out e nov carregados na demo) | Comissão reportada; histórico de qualquer mês entra pelo mesmo fluxo |
| Repasse confirmado (caixa) | **Não lançado** | LTV e payback saem como **estimativa** pela comissão reportada até conciliar o caixa |
| Inadimplentes | **Indisponível**: o relatório não traz vencimento nem valor devido | Inadimplência fica "indisponível" com motivo |
| CAA | **Não localizada** em nenhum banco consultado | Confirmar o que é e onde está |
| Bwipo (atribuição de canal) | Existe em produção (`bwipo_deals`, contatos/anúncios); não está na demo | Rodar "Gerar atribuição" em produção; sem isso, tudo fica "sem atribuição" |
| Google Ads / Meta Ads (gasto) | **Ausente** em todas as bases | Lançar à mão por mês (card "Gasto de mídia do mês") |
| Custos diretos, indiretos e recorrentes | Não lançados | CAC completo, LTV de contribuição e margem ficam indisponíveis |

### Pendências técnicas (não bloqueiam, registradas)
1. **Chave de idempotência inclui o valor da comissão.** Se a instituição corrigir a comissão de uma baixa num relatório posterior, o pagamento entra de novo. Mitigação hoje: a prévia mostra "novos" e totais por planilha. Mudar a chave exige migrar as chaves existentes; sugiro tratar quando aparecer o primeiro caso real.
2. **Fronteira entre estimativa e caixa:** se o mês M for estimado e o M+1 tiver caixa conferido que quita pagamentos de M, há risco de contar em dobro. Só aparece quando a conciliação começar. Revisar junto com a primeira conciliação real.
3. **Lote preso em "publicando"** se o worker reiniciar no meio. A publicação é uma transação só, então nada é gravado. Saída manual: `UPDATE fin_importacoes SET status='erro' WHERE id=…`. Sugestão: limpar no boot.
4. **Recalcular com `fresh=1` e a 1ª abertura do dashboard** calculam dentro do request (abaixo de 1,1 s com o volume atual). Reavaliar se o volume crescer 10×.
5. Categoria que passe a ficar "fora da base" **depois** de publicada não é retirada no reprocessamento (só instituição é). Hoje não há caso.
6. Fora do módulo: `tests/test_siaa_avisos.py::test_leitura_individual_e_recuperacao_sem_falha_desatualizada` falha porque o aviso do teste expira em 30/11/2026 (data fixa). Corrigir a data no teste.

---

## 5. Evidências das telas
Pasta `docs/financeiro_etapa7_telas/`:
- `01_importacao_e_historico.jpg`: lotes de out e nov com "totais conferem", reimportação descartada ("Arquivo idêntico já publicado") e prévia do histórico de matrículas.
- `02_metricas_coorte_out.jpg`: aba Métricas, coorte out/2026, com LTV R$ 53,26 (parcial/estimativa) e os indisponíveis com motivo.
- `03_regras.jpg`: regras de comissão no layout novo.
- `04_dashboard_executiva.jpg`: visão executiva com 11.712 matrículas, comissão reportada R$ 622.862,78 no recorte, repasse confirmado "desconhecido" e permanência de 76,78%.

---

## 6. Plano de deploy, backup, migração, monitoramento e rollback

**Pré-requisitos (precisam do seu ok):** commit na branch, PR para `master`, CI verde.

1. **Backup:** `pg_dump -Fc` do `dcz_sync` antes do merge, guardado fora do container. O módulo só **cria** tabelas `fin_*`; nenhuma tabela existente é alterada.
2. **Migração:** `sql/financeiro_up.sql` é idempotente (`IF NOT EXISTS`) e roda no boot com `FINANCEIRO_ENABLED=1`. Fazer o deploy fora do horário de pico, porque o boot recria um trigger em `fin_conciliacoes_repasse` (lock curto).
3. **Liberação gradual:**
   - deploy com `FINANCEIRO_ENABLED=0` (nada muda);
   - ligar `=1`;
   - dar as permissões `financeiro_*` só a 1 ou 2 pessoas;
   - rodar "Sincronizar matrículas" e "Gerar atribuição";
   - importar out e nov;
   - conferir os totais contra o portal.
4. **Monitoramento** (primeira semana):
   - log do gunicorn: erros em `/api/financeiro/*`;
   - tempo da prévia (cerca de 11 s para 29 mil linhas, em thread);
   - lotes parados em `processando`/`publicando`;
   - aba Qualidade e cobertura;
   - fila de pendências.
5. **Rollback:**
   - rápido: `FINANCEIRO_ENABLED=0` e tirar as permissões (o menu some, os dados ficam);
   - código: reverter o merge na `master`;
   - dados: `sql/financeiro_down.sql` remove as 21 tabelas `fin_*`, ou restaurar o dump.

---

## 7. Checklist de homologação

- [x] Código, arquitetura, migrações e permissões revisados (auditoria independente com 22 achados; os principais corrigidos, o resto registrado em §4)
- [x] Fórmulas (CAC, LTV, permanência, comissão, margem, payback) conferidas contra cálculo independente
- [x] Importação, duplicidade, reimportação, mudança retroativa e reprocessamento testados com dados reais
- [x] Dashboards (8 visões), filtros, gráficos, CSV e simulador respondendo, com tempo medido
- [x] Fontes reais levantadas (§4)
- [x] Estrutura para histórico parcial (matrículas antigas e repasses de qualquer mês)
- [x] Real, parcial, indisponível e projetado diferenciados na API e na tela
- [x] Testes unitários, integrados, ponta a ponta, segurança e desempenho
- [x] Regressão do painel (2.763 testes) e do front (1.496)
- [x] Plano de deploy, backup, migração, monitoramento e rollback
- [ ] Commit, PR e merge (aguardando seu ok)
- [ ] Arquivo de matrículas antigas
- [ ] Lançar o gasto de mídia e os custos dos meses
- [ ] Confirmar o que é o CAA
- [ ] Teste de aceite da equipe na demo

## 8. Prontidão para produção

**Pronto para produção controlada** (piloto com poucos usuários), com estas ressalvas:
- **Comissão e conciliação: prontas.** Importação, regras, reprocessamento e conciliação estão testados ponta a ponta com dados reais, e a soma bate com o portal.
- **Indicadores: prontos, mas com dados incompletos.** O motor está correto e honesto (mostra "indisponível" em vez de zero), só que hoje a maior parte de CAC, LTV de contribuição, margem e inadimplência sai indisponível **por falta de dados**, não de código: faltam gasto de mídia, custos, caixa conciliado, vencimentos e o histórico de matrículas.
- **Riscos registrados (§4, itens 1 e 2):** dependem de casos que ainda não aconteceram. Revisar na primeira conciliação de caixa.

Recomendação: liberar para o financeiro operar (importar, conciliar, lançar custos) e tratar os dashboards gerenciais como **"em formação"** até haver um mês com todas as fontes completas.
