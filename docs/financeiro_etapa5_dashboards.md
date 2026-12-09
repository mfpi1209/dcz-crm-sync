# Módulo financeiro — Etapa 5: Dashboards Gerenciais

> **Atualização 09/12/2026:** as telas foram refeitas no front novo (React, `/app/financeiro`, `/app/financeiro_dashboards`, `/app/financeiro_simulador`), com as mesmas rotas e o mesmo comportamento. Os prints desta pasta foram tirados no layout antigo e valem para conferir números e regras, não o visual.

Branch `feat/financeiro` (worktree `dcz-financeiro`). Nada foi commitado, publicado ou aplicado em produção. Data: 08/12/2026.

## 1. Revisão das etapas 1 a 4 (feita antes da etapa 5)

| Item | Resultado |
| --- | --- |
| Migração `financeiro_up.sql` / `down` | Idempotente (instala duas vezes), remove tudo no down. Só tabelas `fin_*`. |
| Permissões | Todas as rotas com `@exige_pagina`; escrita nunca aceita só `financeiro_consultar` (teste AST). |
| Importação | Reimportar o relatório real não duplica nada (chave de evento). |
| Conciliação | Trigger impede alocar acima do saldo, mesmo fora do serviço. |
| Fórmulas | Razão das somas; nulo = desconhecido; payback indeterminado quando falta cobertura. |

**Correções feitas na revisão:**

- Pagamento que chegou antes da matrícula ficava órfão. Agora é religado em `revincular_pagamentos`.
- O curso da matrícula passou a ser preenchido pelo relatório (`preencher_cursos`).
- A atribuição grava o anúncio e o conjunto, e não quebra se as tabelas do Bwipo não existirem.
- O nome da pendência de conflito foi padronizado.

**Correções encontradas ao rodar as telas:**

- **Conciliação (etapa 4):** num mês com pagamentos e nenhum "Sem Repasse", a coluna "fora da base" saía como *desconhecido*. O certo é R$ 0, porque o mês tem linhas no relatório. Corrigido com `COALESCE` (também no recebido do aluno).
- **Payback indeterminado:** passa a informar o custo de aquisição e o acumulado até a lacuna no detalhamento. Nenhum valor é inventado.
- **Data de corte:** a matrícula confirmada **depois** da data de corte estava entrando no recorte. Agora fica fora, porque é uma foto na data. Há teste para isso.

## 2. O que foi construído

**Página nova: "Dashboards Financeiros"** (`#financeiro_dashboards`, menu Comercial, logo abaixo de Financeiro).

- **Permissão:** `financeiro_dashboards`, só de leitura. Quem tem `financeiro_consultar` também vê.
- **Filtros compartilhados:** coorte de/até, data de corte, polo, curso, modalidade, nível, instituição, canal e campanha.
- **Botões:** Aplicar, Recalcular (ignora o cache) e Exportar CSV.
- **Selos em todo valor:**
  - ✓ realizado (fontes conferidas);
  - ◐ parcial (cobertura incompleta);
  - ⊘ indisponível (com o motivo);
  - … não atingiu (coorte ainda não chegou ao mês).
- **Detalhamento:** clicar em qualquer valor abre numerador, denominador, unidade, status, cobertura, motivo e versão do motor.

| Visão | Conteúdo |
| --- | --- |
| 1. Executiva | KPIs do recorte (matrículas, recebido do aluno, comissão reportada, caixa, receita/matrícula, CAC, LTV, LTV/CAC, permanência, evasão sem pagamento, meses pagos). Gráfico de comissão reportada × apurada × repasse por mês. Matrículas por coorte. Tabela mensal. |
| 2. CAC | CAC de mídia, custo de mídia por matrícula total e CAC operacional completo, por coorte, com os custos de cada componente. |
| 3. Permanência | Matriz de coortes (M0..Mn) da permanência acadêmica e dos pagantes observados por mês de pagamento. Evasão sem pagamento, meses pagos e nunca pagaram. |
| 4. LTV e margem | Receita reconhecida/matrícula (comissão reportada) × LTV bruto em caixa. LTV de contribuição, LTV/CAC, margem de contribuição e resultado após aquisição. |
| 5. Payback | Payback de contribuição e bruto por coorte. Curva acumulada × custo de aquisição. |
| 6. Canal, campanha e anúncio | Indicadores agrupados por canal, campanha ou anúncio (conforme o tracking). |
| 7. Rentabilidade | Indicadores agrupados por polo, curso, modalidade, nível ou instituição. |
| 8. Qualidade e cobertura | Matriz fonte × mês, completude dos vínculos (pagamentos, atribuição, curso, turma…), pendências abertas, últimas importações e regras publicadas. |

### Arquitetura

- `financeiro/painel.py` carrega os fatos por matrícula, rateia os custos e chama as funções do `metricas.py`. **Não há fórmula nova** nem no painel nem no front (há um teste que verifica isso no JS).
- **Rotas:** `GET /api/financeiro/dash/<visao>` e `GET /api/financeiro/dash/<visao>/exportar` (CSV com `;`, BOM e vírgula decimal; leva valor, status, cobertura, numerador, denominador e motivo de cada indicador).
- **Cache de 5 min por combinação de filtros.** Quando o cache vence, devolve o anterior e recalcula em segundo plano (o gunicorn tem só 4 threads). O "Recalcular" força o cálculo.
- **Visual:** usa as variáveis de tema do painel (`--bg-card`, `--text-muted`, `--primary`), nos modos claro e escuro. Gráficos em Chart.js com paleta validada para daltonismo: claro `#1d4ed8 / #d97706 / #0d9488`; escuro `#3b82f6 / #d97706 / #0d9488`. Um eixo por gráfico e legenda a partir de 2 séries. A segunda linha é tracejada.

### Rateio de custos (documentado no código e aplicado só no servidor)

- **Mídia Google/Meta:** vai para as matrículas atribuídas ao canal no mês. "Outras mídias" vai para todas as atribuídas a mídia.
- **Aquisição** (com `rateio_metodo` ≠ `nenhum`): proporcional às matrículas do mês que casam com o escopo do custo (canal, polo, modalidade ou curso).
- **Custo com rateio `nenhum`:** entra inteiro só na visão total sem filtro. Num segmento, o indicador fica **indisponível**, nunca é rateado por conta própria.
- **Recorrente:** sempre rateado pelas matrículas ativas acumuladas. Exige rateio configurado.

## 3. Testes

- **Suíte completa:** 1217 passaram e 23 foram pulados. Inclui o relatório real importado duas vezes contra um Postgres descartável.
- **Novo `tests/test_financeiro_painel_pg.py` (5 testes):**
  - total sem cobertura não inventa valor;
  - custo conferido vira "realizado";
  - rateio por polo e por canal;
  - custo sem rateio fica indisponível no segmento;
  - filtro transforma o total em segmento;
  - payback, LTV em caixa e permanência financeira indisponível;
  - qualidade (taxas);
  - exportação com nulo vazio;
  - cache;
  - dimensão inválida;
  - matrícula depois do corte fica fora.
- **`tests/test_financeiro_rotas.py`:** rotas do dashboard são só GET, com `financeiro_dashboards|financeiro_consultar`; página registrada (helpers, config, sidebar, index, utils); JS sem fórmula.
- `node --check` no JS e parse Jinja dos templates.

## 4. Evidências das telas (`docs/financeiro_etapa5_telas/`)

As telas foram capturadas num painel **local isolado**:

- worktree sem `.env`;
- banco demo num Postgres Docker;
- jobs agendados desligados;
- login de emergência de teste.

Os dados são **sintéticos** ("ALUNO TESTE", 151 matrículas de jun a nov/2026, custos e repasses fictícios). Nada saiu para APIs externas e o banco de produção não foi tocado.

| Arquivo | Mostra |
| --- | --- |
| `01_executiva_indicadores.jpg` | KPIs com corte em 30/11. Caixa de novembro sem marcação aparece como *desconhecido* e o LTV como *indisponível* (lacuna em M5). |
| `02_executiva_mensal.jpg` | Comissão × repasse por mês e matrículas por coorte. |
| `03_cac.jpg` | CAC de mídia × completo por coorte. |
| `04_permanencia_coorte.jpg` | Matriz de permanência e de pagantes, com selos ✓/◐. |
| `05_ltv_margem_corte_31-10.jpg` / `05b_...` | O mesmo LTV com corte em 31/10 (realizado) e em 30/11 (indisponível). |
| `06_payback.jpg` | "Não alcançado" e curva da coorte × custo de aquisição. |
| `07_canal_campanha_anuncio.jpg` | CAC de mídia indisponível para "outra" e "não atribuído" (sem custo de mídia). |
| `08_rentabilidade_polo.jpg` | Indicadores por polo. |
| `09_qualidade_cobertura.jpg` | Matriz de cobertura, completude dos vínculos e importações. |
| `10_detalhamento_indicador.jpg` | Detalhe do CAC de mídia: numerador, denominador, cobertura e motor. |

## 5. Decisões para validar

1. **Custo lançado sem conferência de cobertura fica indisponível.** É a mesma regra do caixa: "completo só por conferência explícita". O numerador aparece no detalhe. A alternativa seria mostrar como parcial.
2. **LTV realizado exige cobertura de caixa em todos os meses até o corte.** Um mês sem marcação deixa a coorte inteira indisponível (veja 01 × 05). Para homologar, marque a cobertura de repasses em Financeiro → Cobertura.
3. **Rateio de custos** como descrito acima, em especial o custo com rateio `nenhum`, que fica indisponível nos segmentos.
4. **Permissão própria** `financeiro_dashboards`, só de leitura, liberada também para quem tem `financeiro_consultar`.

## 6. Pendências (sem mudança desde as etapas 1 a 4)

- Formato do título (`titulo_formato_validado`).
- Janela de atribuição.
- Valor da matrícula 2027/1.
- Cobrança/inadimplência: sem fonte. A permanência financeira fica indisponível por desenho.
- Liberar `FINANCEIRO_ENABLED=1` só depois da homologação.

**Fora do escopo:** projeções financeiras, merge e deploy.
