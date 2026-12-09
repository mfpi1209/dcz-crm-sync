# Módulo financeiro, etapa 6: Planejamento e Simulação Financeira

> **Atualização 09/12/2026:** as telas foram refeitas no front novo (React, `/app/financeiro`, `/app/financeiro_dashboards`, `/app/financeiro_simulador`), com as mesmas rotas e o mesmo comportamento. Os prints desta pasta foram tirados no layout antigo e valem para conferir números e regras, não o visual.

Branch `feat/financeiro` (worktree `dcz-financeiro`). Nada commitado, nada publicado. Testado contra um Postgres descartável e um painel local isolado (`127.0.0.1:5055`, sem `.env` e sem jobs).

## 1. Validação das etapas 1 a 5

A suíte completa rodou com o banco de teste e o relatório real (`repase geral.xlsx`), sem falhas. Nenhuma regra das etapas anteriores mudou.

Três ajustes de integração entraram nesta etapa:

- `/api/financeiro/status` só aceitava as permissões das etapas 1 a 4. Agora aceita também `financeiro_dashboards` e `financeiro_simulador`, e informa a nova permissão.
- Em `app.py`, a promoção "qualquer `financeiro_*` mostra a página `financeiro`" excluía só `financeiro_dashboards`. Agora exclui também `financeiro_simulador`. Assim, quem tem só o simulador não ganha a tela de administração.
- `financeiro_consultar` passa a liberar também a tela do simulador, só para leitura, como já acontecia com os dashboards.

## 2. O que foi construído

Página **Planejamento e Simulação** (`#financeiro_simulador`), no grupo Financeiro do menu. Ela tem um formulário de premissas e nove abas de resultado.

| Item do pedido | Onde está na tela |
| --- | --- |
| 1. Investimento, CAC e matrículas | Bloco 3 (modo "investimento → matrículas" ou "matrículas → investimento") e aba *Investimento, CAC e matrículas* |
| 2. LTV, comissão, repasse e margem por mês | Aba *Projeção mensal* (gráfico e tabela mês a mês) |
| 3. Payback e fluxo de caixa | Aba *Payback e fluxo de caixa* (portfólio e coorte de referência) |
| 4. CAC máximo pelas metas | Aba *CAC máximo* (uma linha por meta e a restrição que limita) |
| 5. Permanência e impacto | Bloco 5 (curva e retenção) e aba *Permanência* (sensibilidade −10 a +10 p.p.) |
| 6. Conservador × base × otimista | Bloco 7 (ajustes editáveis) e aba *Cenários* |
| 7. Distribuição do investimento | Aba *Distribuição do investimento* (canal, campanha ou modalidade, cada linha com CAC e segmento próprios) |
| 8. Metas financeiras | Aba *Metas* (cadastro, realizado do motor, situação e projeção do cenário vinculado) |
| 9. Salvar, comparar e exportar | Botões *Salvar cenário* e *Exportar CSV*; aba *Cenários salvos* (abrir, arquivar, comparar de 2 a 4, exportar a comparação) |

### Premissas configuráveis

- **Calendário:** início, horizonte (1 a 60 meses), meses de captação e sazonalidade (12 percentuais, opcional).
- **Aquisição:** investimento ou matrículas por mês, CAC de mídia e custos fixos de aquisição por mês.
- **Mix:** segmentos com participação, mensalidade e % de comissão (a soma das participações tem de dar 100%).
- **Permanência e custos:** curva de pagantes M0…Mn, retenção mensal depois da curva, duração do curso, custo recorrente por aluno, custos recorrentes fixos e prazo de repasse.
- **Metas:** LTV/CAC mínimo, payback máximo e margem mínima após aquisição.

### Histórico ou manual

O botão **Usar histórico** preenche o que o motor das etapas 1 a 5 consegue medir no período escolhido. Cada campo recebe um selo:

- **realizado:** cobertura validada em todos os meses até o corte.
- **estimativa:** dado parcial ou aproximação (ex.: mensalidade = recebido ÷ meses pagos).
- **indisponível:** o campo fica **em branco**, nunca zero (custos recorrentes fixos, ou duração sem calendário de turmas).
- **manual:** o usuário digitou por cima.

Com pouco histórico, o simulador funciona só com premissas manuais e não exige seis meses de dados. O histórico também aparece num bloco separado, **Realizado no histórico**, que nunca se mistura com a projeção.

## 3. Modelo e fórmulas

`financeiro/simulador.py` é puro (não acessa o banco) e não cria fórmula nova de indicador. LTV bruto, LTV de contribuição, CAC de mídia, CAC completo, LTV/CAC, payback, margem e resultado após aquisição vêm das funções do motor (`financeiro/metricas.py`), aplicadas a uma **coorte de referência de 100 matrículas**. Há um teste que garante esse reuso.

- **Matrículas do mês** = investimento ÷ CAC (ou o valor informado), × sazonalidade, só nos meses de captação.
- **Pagantes** = soma das coortes × curva (depois da curva, aplica a retenção informada; sem retenção, a projeção fica indisponível depois do último ponto, com o motivo).
- **Ticket** = Σ participação × mensalidade × % de comissão.
- **Comissão (competência)** = pagantes × ticket. **Repasse (caixa)** = a comissão deslocada pelo prazo de repasse.
- **Margem de contribuição** = comissão − custos recorrentes (por aluno × pagantes + fixos).
- **Fluxo de caixa** = repasse − mídia − aquisição fixa − custos recorrentes. Payback do investimento = 1º mês em que o acumulado volta a ≥ 0 ("não alcançado" no horizonte é um resultado calculado, diferente de indisponível).
- **CAC máximo:** por LTV/CAC = LTVc ÷ meta; por payback = contribuição acumulada até o mês-meta; por margem = LTVc × (1 − margem mínima). Vale a menor das metas informadas. Meta em branco não restringe.
- **Cenários:** conservador = CAC +20%, permanência −5 p.p., volume −10%. Otimista = CAC −10%, permanência +3 p.p., volume +10%. Os dois são editáveis.
- **Arredondamento:** ao centavo, por mês. O total soma os meses já arredondados.

### Regras de apresentação

- Tudo o que sai do simulador leva `natureza = "projecao"`. O realizado vem do motor, com a cobertura de cada fonte. A tela mostra os selos *realizado*, *estimativa*, *projeção*, *indisponível* e *manual*.
- Falta de premissa não vira zero. A projeção lista o que falta, e o indicador fica indisponível com o motivo.
- Na distribuição, se uma linha está sem CAC, o investimento total aparece (ele depende só das participações), mas o total de matrículas e o resultado ficam indisponíveis, com o motivo. Nada de soma parcial.
- Em metas, *indisponível* não conta como "não atingida". A cor da diferença segue a situação da meta, e não o sinal (numa meta "no máximo", ficar abaixo do alvo é bom).

## 4. Banco, rotas e permissão

- **Tabelas novas** (`sql/financeiro_up.sql`; o `financeiro_down.sql` as remove):
  - `fin_cenarios`: premissas, distribuição, resumo, versões do simulador e do motor, revisão, arquivado e auditoria;
  - `fin_metas`: indicador, sentido, alvo, período de coortes, escopo e cenário vinculado.
- **Permissão nova:** `financeiro_simulador` (grava cenários e metas). Para ler, basta `financeiro_simulador` ou `financeiro_consultar`. O acompanhamento de metas aceita também `financeiro_dashboards`.
- **Rotas** em `/api/financeiro/simulador/…`:
  - `historico` (cache de 5 min);
  - `simular` e `exportar` (só calculam, sem banco);
  - `cenarios` (listar, criar, abrir e alterar com revisão), `cenarios/<id>/arquivar` e `cenarios/<id>/exportar`;
  - `cenarios/comparar` e `cenarios/comparar/exportar`.
- **Rotas de metas:** `/api/financeiro/metas` (criar), `/api/financeiro/metas/<id>/desativar` e `/api/financeiro/metas/acompanhamento` (cache).
- **Desempenho:** a simulação é aritmética em memória, sem consulta ao banco. As leituras do histórico usam o mesmo cache do painel da etapa 5, então nenhuma varredura pesada roda por request.

## 5. Testes

| Arquivo | Testes | O que cobre |
| --- | --- | --- |
| `test_financeiro_simulador.py` | 13 | Valores conferidos à mão (LTV bruto 292,07; LTVc 267,73; CAC completo 120; LTV/CAC 2,2311; CAC máximo 133,87 / 144,70 / 214,19), o exemplo da especificação, projeção mensal, payback do portfólio, falta de premissa ≠ zero, curva curta, sazonalidade, sensibilidade, cenários, distribuição, validações e reuso do motor |
| `test_financeiro_planejamento_pg.py` | 5 | Sugestões do histórico sem inventar valor, ciclo do cenário com auditoria, metas (indisponível ≠ não atingida), CSV e migração idempotente e reversível |
| `test_financeiro_rotas.py` | +2 | Permissões das rotas novas e registro da página no painel |

## 6. Evidências de tela

As telas estão em `docs/financeiro_etapa6_telas/` e usam o banco de demonstração (histórico 2026-06 a 2026-10, corte 31/10/2026):

1. `01` premissas com os selos (realizado, estimativa e manual);
2. `02` realizado no histórico, separado da projeção;
3. `03` resumo da projeção;
4. `04` e `05` projeção mensal (gráfico e tabela);
5. `06` e `07` payback e fluxo de caixa, mais a coorte de referência;
6. `08` CAC máximo pelas três metas;
7. `09` sensibilidade da permanência;
8. `10` e `11` conservador × base × otimista;
9. `12` e `13` distribuição com uma linha sem CAC;
10. `14` e `15` cenários salvos e a comparação;
11. `16` metas (uma atingida e uma não atingida, com selos);
12. `17` modal de detalhe de uma métrica (numerador, denominador, cobertura e versão do motor).

O print `17` é de antes do último ajuste de rótulo: o título do modal mostrava o nome técnico e hoje mostra "LTV de contribuição projetado".

### Corrigido durante a validação das telas

- **Salvar cenário:** o botão ficava desabilitado mesmo com a permissão, porque a checagem chegava depois e não reabilitava o botão.
- **Payback "não alcançado":** aparecia como *indisponível* nos cards e nas tabelas de cenários. Agora o resumo carrega o status do motor.
- **Distribuição:** com uma linha sem CAC, o investimento total sumia junto com os demais totais.
- **Margem no resumo:** o rótulo "por matrícula" aparecia em valores que são o total do horizonte ou do período (cenários, comparação e metas).

## 7. Decisões a validar com o Raphael

1. **Padrões dos cenários:** conservador = CAC +20%, permanência −5 p.p., volume −10%; otimista = CAC −10%, permanência +3 p.p., volume +10%.
2. **Custo recorrente:** é contado por pagante, ou seja, aluno que não paga no mês não gera custo variável.
3. **CAC máximo pela margem:** calculado como LTVc × (1 − margem mínima).
4. **Curva sugerida:** vem dos pagantes observados por mês de vida (razão das somas). Meses de vida mais longos têm menos coortes por trás (a sugestão informa os pontos de cada mês).
5. **Mensalidade sugerida:** é recebido ÷ meses pagos, por isso inclui rubricas que não são mensalidade e fica marcada como estimativa.
6. **Distribuição:** uma linha sem CAC deixa os totais de matrículas e de resultado indisponíveis, sem soma parcial.
7. **Pendências da etapa 5**, que continuam no modo estrito:
   - custo sem cobertura conferida = indisponível;
   - LTV exige cobertura de caixa em todos os meses até o corte. Por isso, no acompanhamento de metas com corte em 09/12, o LTV/CAC fica indisponível, porque novembro e dezembro não têm relatório.

## 8. Pendências

- Commit, merge e deploy aguardam o ok do Raphael. Ao publicar, ligar `FINANCEIRO_ENABLED=1` para criar as tabelas `fin_cenarios` e `fin_metas`.
- Liberar a permissão `financeiro_simulador` para quem vai planejar.
- Custos recorrentes fixos ainda não têm fonte no módulo, então entram sempre manualmente.
