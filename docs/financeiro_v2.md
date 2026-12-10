# Inteligência Financeira: revisão pós-PR #267 (10/12/2026)

Esta revisão evolui o módulo aprovado no PR #267 sem reconstruí-lo. As sete áreas, as rotas, as permissões, as regras versionadas e o trava `FINANCEIRO_USUARIOS` continuam iguais.

As telas estão em `docs/financeiro_v2_telas/`. Os cenários de captura foram:
- **completo:** temas claro e escuro, com os gráficos preenchidos;
- **parcial:** antes de haver repasse conciliado;
- **ausente:** filtro sem matrículas.

## O que mudou, por pedido

### 1. Visão executiva

**Indicadores principais.** Agora são **seis** (antes eram 12 cartões ao mesmo tempo), numa grade 3×2:
- matrículas;
- CAC operacional;
- LTV de contribuição;
- resultado após aquisição;
- permanência;
- payback.

Quando falta o custo direto, o CAC aparece como "CAC (só mídia)". Quando falta o custo recorrente, o LTV aparece como "LTV (sem custos recorrentes)". O título diz qual foi usado.

**Mais indicadores.** Os secundários ficam num bloco recolhível: investimento, comissão reportada, caixa, CAC de mídia, LTV sem custos, LTV/CAC e retorno.

**Evolução por coorte.** Um gráfico só, com seletor:
- matrículas;
- CAC;
- LTV;
- contribuição;
- retorno sobre aquisição.

**Comparação.** Uma tabela traz atual, anterior e variação. O período anterior tem o mesmo número de meses e a mesma maturidade (a data de corte é recuada junto).

**Legenda.** "Como ler os valores" mostra os selos realizado, **reportado** (novo), estimado, projeção e indisponível.

**Faixa de preparação.** Diz quantos indicadores já têm dados e leva à central.

**Período padrão.** Passou a ser o **último mês fechado** (`data_corte` = último dia do mês anterior). O mês corrente ainda não tem relatório de repasse e deixava LTV, resultado e payback sem dados.

**Contraste.** Os números principais ficaram maiores, os cartões têm mais respiro e o visual foi conferido nos temas claro e escuro.

### 2. Vida útil do aluno

**Mapa de calor.** Foi mantido, agora com três medidas separadas:
- **pagamentos observados**: quem aparece pagando no relatório;
- **permanência acadêmica**;
- **permanência financeira**: precisa do calendário de cobranças. Sem ele, aparece "sem dado" e o motivo.

**Comparação.** Até três **coortes mensais** ou três **semestres** (jan–jun = .1, jul–dez = .2), calculados no backend por `painel.semestres`.

**Mesma maturidade.** A opção corta as curvas no mês que todas as turmas já viveram. No backend, um semestre só tem o ponto Mi quando todas as coortes dele chegaram a Mi.

**Curvas por aluno.** A contribuição acumulada **por aluno** permite comparar turmas de tamanhos diferentes.

**Cobertura mês a mês.** Uma tabela marca cada mês com ✓ (caixa conferido), ◐ (estimado) ou ⊘ (sem dado).

### 3. Simuladores

**Simulação rápida.** Mantém os três controles deslizantes e os campos editáveis. Ganhou:
- **horizonte do LTV** em meses (aparece no resultado);
- **meta de LTV/CAC** configurável (padrão 3x). Abaixo da meta, mostra o CAC máximo que a atinge;
- **cenários conservador, base e otimista**, com a premissa escrita em cada um. Conservador: CAC +20% e LTV −15%. Otimista: CAC −15% e LTV +15%;
- gráfico de investimento, contribuição e resultado, atualizado junto com os controles;
- botão **Restaurar valores iniciais**.

**Simulação avançada.** Os grupos ficaram progressivos: 2 e 3 (calendário/horizonte e aquisição) abertos, os demais fechados. Uma frase orienta por onde começar.

**Resposta antiga.** As duas simulações agora usam, além do cancelamento, um **número de sequência**. Uma resposta antiga que chegue depois da nova é ignorada (há teste para isso).

**Cálculo no servidor.** Cenários, meta e horizonte são calculados no servidor (`simulador.rapida`). O caso obrigatório continua: 625 matrículas, R$ 268.750, R$ 193.750 e 3,58x.

### 4. Preparação e qualidade dos dados

**Central de preparação.** É a primeira aba de Administração (`GET /api/financeiro/preparacao`). Ela mostra:
- **indicadores habilitados**, cada um como realizado, reportado, estimado, parcial ou indisponível, com o que ele usa;
- **fontes**, com situação, meses conferidos nos últimos 12, o que cada uma habilita e um botão que leva à tela da ação;
- **configurações**: regras de comissão publicadas, calendário acadêmico (turmas), matrículas sem turma e sem atribuição, cada uma com o botão "Configurar";
- **pendências abertas**, com atalho para resolver.

**Repasses opcionais.** O histórico de repasses é **opcional** (marcado assim na central). Sem ele, LTV e payback usam a comissão reportada como **estimativa**, e a tela diz isso.

**Calendário e regras.** O calendário acadêmico e as regras de comissão continuam configuráveis no painel (Administração → Regras e calendário). A central leva direto para lá.

**Natureza dos valores.** Realizado, reportado, estimado, projetado e indisponível aparecem separados. Desconhecido continua sem nunca virar zero.

### 5. Marketing e rentabilidade

**Dimensões.** Marketing agora agrupa por **canal, campanha, anúncio, polo, curso e modalidade**.

**Gráficos.** O ranking ordena por matrículas, menor CAC ou maior LTV/CAC (sem dado vai para o fim). A área também tem barras de matrículas e de CAC e o mapa de dispersão CAC × LTV.

**Gráfico sem dado.** Vira uma linha curta com o motivo, em vez de um retângulo vazio. Isso vale em Marketing e Rentabilidade.

**CSV.** Agora leva a **dimensão escolhida** (antes saía sempre por canal ou polo) e os filtros aplicados. Há teste para isso.

**Integrações de custo de mídia (revisão):**
- **Meta:** o painel já recebe o gasto na tabela `meta_campaigns` (webhook). O botão "Buscar o gasto nas integrações", em Receitas e despesas → Gasto de mídia, traz o valor do mês e avisa se faltam dias. Ele **não grava**: preenche o formulário para quem lança conferir com a fatura (`GET /api/financeiro/custos/midia-sugestao`).
- **Google:** a integração atual (Supabase/gclid) traz leads e matrículas, **não o gasto**. Continua manual, pela fatura do Google Ads.

### 6. Correções funcionais (auditoria de `financeiro/painel.py` e do módulo)

**Três datas separadas.** São elas:
- mês do pagamento do aluno;
- competência da comissão;
- data efetiva do recebimento do repasse.

A área Receitas mostra as três lado a lado (`painel.relogios`), com o reportado ainda não conciliado e o repasse recebido sem conciliar.

**Caixa e payback pela data do recebimento.** Antes, o caixa conciliado era jogado para o mês do pagamento do aluno, o que deslocava dinheiro para meses anteriores.

**Duplicidade resolvida pela conciliação.** Num mês só com relatório, a estimativa considera **apenas a comissão ainda não conciliada**. A baixa conciliada sai da estimativa e entra como caixa no mês em que chegou. Exemplo testado (pagou em setembro, recebeu em outubro):
- setembro mostra 0 (estimativa sem o conciliado);
- outubro mostra 6.000 de caixa;
- o acumulado é 6.000, nunca 12.000.

**Filtros ocultos.** Um filtro aplicado aparece sempre como etiqueta removível ("Filtrando por: …"), mesmo com o painel de filtros fechado. Antes, um filtro ativo ficava escondido.

**Área Receitas.** Quando há filtro de segmento, avisa que mostra o total da empresa. Antes, os filtros eram descartados em silêncio.

**Permissões.** As duas rotas novas seguem o padrão. `preparacao` é só leitura, para quem acessa o módulo. `midia-sugestao` exige a permissão de regras, a mesma de lançar custo. Os botões da central só levam a áreas que a pessoa pode abrir.

**Erros e respostas.** A central lida com resposta incompleta ("Resposta incompleta do servidor"), e a faixa some em silêncio. Os simuladores não mostram resultado antigo como atual.

## Testes

| O quê | Resultado |
| --- | --- |
| pytest completo (com o banco `dcz_fin_teste`) | 2841 passaram, 58 pulados |
| Testes novos de backend | Caixa pela data do recebimento sem duplicar; três relógios; central sem repasses; sugestão da Meta não grava; cenários, meta e horizonte da rápida |
| Vitest completo | 1559 passaram, sendo 9 do módulo, com testes novos de cenários, resposta antiga, restaurar, CSV com dimensão, etiqueta de filtro e central |
| TypeScript (`tsc --noEmit`) | sem erro |
| Build (Vite) | ok |
| Navegação na demo local (127.0.0.1:5055, banco `dcz_painel_demo_teste`) | 7 áreas nos temas claro e escuro, cenários completo, parcial e ausente |

## Dados de demonstração (só no banco local `*_teste`)

Para os gráficos aparecerem preenchidos, o script de demonstração gravou **apenas** em `dcz_painel_demo_teste`:
- um repasse por mês de pagamento, recebido no dia 15 do mês seguinte e conciliado;
- o extrato marcado como conferido de julho a novembro;
- custos fictícios de equipe, ferramentas e atendimento de junho a dezembro.

Nada foi inserido em produção.

## Pendências e limitações

- **Comissão por competência:** nos relatórios importados até agora a competência vem vazia. A coluna aparece como "não informada", e a série fica sem barras até a instituição mandar esse campo.
- **Atribuição de canal na demo:** a demo não tem atribuição gerada, então Canal mostra "sem atribuição". Com a atribuição gerada em produção, Google e Meta aparecem separados.
- **Permanência financeira:** depende do calendário de cobranças por turma, que hoje tem poucas turmas. Fica "sem dado", com o motivo.
- **Permanência acadêmica na data de corte:** na demo, os eventos acadêmicos têm data da carga (dezembro). Com o corte em 30/11 ela aparece como "sem dados", o que é honesto: não se inventa a situação antes da carga.
- **Semestre:** jan–jun e jul–dez pelo mês da confirmação. Não usa o calendário por turma (pode evoluir).
- **Google Ads:** o gasto continua manual, porque não há integração de gasto no sistema.
- **Visual em produção:** não foi conferido com os dados reais. Esta versão está num PR para aprovação **antes** do merge.

## Arquivos

- **Backend:**
  - `financeiro/painel.py`: carga com três relógios, `entradas` e `natureza_mes`, série com natureza e cobertura e valores por aluno, `_evolucao` ampliada, `semestres`, `relogios`, `preparacao`, `sugestao_midia`;
  - `financeiro/simulador.py`: `rapida` com horizonte, meta e cenários;
  - `routes/financeiro.py`: `/preparacao` e `/custos/midia-sugestao`, mais horizonte e meta na rápida.
- **Front:**
  - `frontend/src/paginas/financeiro/Modulo.tsx`: as áreas revistas;
  - `Preparacao.tsx` (novo);
  - `SimRapida.tsx`;
  - `comum.tsx`: selo "reportado" e legenda;
  - `tutoriais.tsx`;
  - `../FinanceiroSimulador.tsx`: grupos progressivos e número de sequência;
  - `../Financeiro.tsx`: busca de gasto nas integrações;
  - `estilo.css`.
- **Testes:**
  - `tests/test_financeiro_painel_pg.py`;
  - `tests/test_financeiro_simulador.py`;
  - `frontend/src/paginas/financeiro/Modulo.test.tsx`.
