# Redesenho da Inteligência Financeira: relatório e tutorial

Data: 10/12/2026. Branch `feat/financeiro-redesenho`, no worktree `dcz-fin-novo`. **Nada foi commitado, mergeado ou publicado.** Tudo espera a sua aprovação visual e funcional.

---

## 1. Resumo

- **Navegação:** as três páginas do financeiro viraram uma só, **Inteligência Financeira**, com 7 áreas: Visão geral, Vida útil do aluno, Rentabilidade, Marketing, Receitas e despesas, Simuladores e Administração.
- **Links antigos:** continuam abrindo. Financeiro e Dashboards Financeiros abrem na Visão geral; Planejamento e Simulação abre em Simuladores.
- **Cada área aparece só para quem tem a permissão.** A trava do piloto (`FINANCEIRO_USUARIOS`) continua igual.
- **Visual:**
  - indicadores grandes, com seta de tendência em relação ao período anterior;
  - gráficos maiores;
  - barra de filtros compacta, com filtros avançados recolhíveis e busca;
  - funciona no tema claro e no escuro;
  - estados claros de carregando, erro e sem dados.
- **Itens da auditoria corrigidos:** 1, 2, 3, 4, 5, 6, 7 e 8 (detalhe na seção 4).

## 2. Tutorial: como usar a página

Menu **Financeiro → Dashboards Financeiros** (ou qualquer um dos três itens). Cada área tem o botão **"Como usar"** com o passo a passo. Abaixo, a versão resumida.

### Barra de filtros (vale para Visão geral, Vida útil, Rentabilidade e Marketing)

1. **Matrículas de / até:** quais turmas de matrícula entram (mês da confirmação).
2. **Dados até:** opcional. Mostra os números como estavam naquela data.
3. **Canal:** Google, Meta, outra origem ou sem atribuição.
4. **Mais filtros:** polo, curso, modalidade, nível, instituição e campanha. Digite para buscar na lista.
5. **Aplicar** filtra. **Recalcular** ignora o cache de 5 minutos. **CSV** baixa a tabela da área.

> **Sobre os números:**
> - Clique em qualquer indicador para ver a conta: numerador, denominador e motivo.
> - **"sem dados" nunca é zero.** Significa que falta lançar custo, importar relatório ou conciliar repasse; o texto embaixo diz o que falta.
> - O selo ao lado do nome diz se o número é realizado, estimativa ou está indisponível.

### Visão geral

- **No topo:**
  - **Destaques:** matrículas, comissão reportada, repasse recebido e resultado após aquisição.
  - **Segunda linha:** investimento, CAC de mídia, CAC operacional, LTV realizado, LTV de contribuição, LTV/CAC, permanência e payback (da coorte mais madura).
- **Setas:** comparam com o período anterior de mesmo tamanho, na mesma maturidade. Verde é bom, vermelho é ruim; no CAC, subir é ruim.
- **Gráficos:**
  - matrículas por mês;
  - CAC por mês;
  - entrada × aquisição × contribuição por coorte;
  - comissão e caixa por mês de pagamento;
  - **cascata** da entrada até o resultado.
- **A cascata para no primeiro passo desconhecido** e diz qual é.

### Vida útil do aluno

- **Mapa das coortes:**
  - cada linha é um mês de matrícula; cada coluna, um mês de vida (M0 = mês da matrícula);
  - cor mais forte = mais alunos pagando;
  - troque entre **Pagaram no mês** e **Ativos (acadêmico)**;
  - célula hachurada com "?" = sem dado. **Nunca conta como evasão.**
  - clique na célula para ver a conta.
- **Comparar coortes:** marque até 3 e veja as curvas de permanência e de contribuição acumulada.
- **Tabelas:**
  - **Situação por coorte:** ativos, saíram, sem informação, meses pagos, nunca pagaram. A situação só entra quando está comprovada no SIAA.
  - **Permanência por segmento:** modalidade, curso, polo ou nível.

### Rentabilidade

- **Cascata** do recorte inteiro.
- **CAC × LTV por segmento:** barras e bolhas. Bolha alta e à esquerda é bom (LTV alto, CAC baixo); o tamanho da bolha é o volume de matrículas.
- **Curva de payback:** escolha a coorte. O payback é o ponto em que a contribuição acumulada cruza a linha do custo de aquisição.
- **Ranking:** CAC, LTV, LTV/CAC, retorno sobre aquisição e resultado.

### Marketing

- Escolha entre **Canal, Campanha e Anúncio**.
- **Gráficos:** CAC de mídia × CAC operacional, e bolhas CAC × LTV.
- **Ranking:** gasto, CAC, LTV, retorno e resultado.

### Receitas e despesas

- **Comissão por mês de pagamento:** reportada × apurada pela regra × recebida, com o saldo a receber.
- **Conciliação de repasses:** a mesma tela de antes.
- **Gasto de mídia do mês:** Google, Meta e outras. Plataforma em branco fica sem dado, não zero.
- **Custos de aquisição e manutenção.**

### Simuladores

- **Simulação rápida:** três controles (orçamento, CAC operacional e LTV de contribuição). Arraste ou digite e o resultado recalcula sozinho.
  - Ex.: R$ 75.000, CAC R$ 120 e LTV R$ 430 → **625 matrículas, R$ 268.750 de contribuição, R$ 193.750 após aquisição, LTV/CAC 3,58x**.
- **Simulação avançada:** o simulador completo de antes (premissas, Usar histórico, cenários, metas, distribuição do orçamento, exportação), agora com os grupos recolhíveis.
  - Ao mudar uma premissa aparece o aviso "As premissas mudaram" e ele recalcula sozinho em menos de 1 s.

### Administração

- Importação (relatório de repasse e histórico de matrículas)
- Pendências
- Regras e calendário
- Cobertura
- Qualidade dos dados
- Auditoria da coorte

**Rotina do mês:** importar o relatório → resolver as pendências → lançar o gasto de mídia → conferir a Visão geral.

## 3. Funcionalidades preservadas

- **Rotas e menu:** as três rotas antigas continuam, com as mesmas permissões (`financeiro_*`, `financeiro_dashboards`, `financeiro_simulador`). No menu, as três viraram um item só, "Inteligência Financeira".
- **Piloto:** a trava `FINANCEIRO_USUARIOS` não mudou.
- **Regras de comissão:** versionamento, rascunho → simular → publicar, e motivo obrigatório.
- **Importação:** prévia, publicação idempotente (a chave antiga não mudou), descarte, histórico de matrículas.
- **Conciliação:** repasses, pendências, cobertura, auditoria da coorte e qualidade dos dados. São os mesmos componentes, só reorganizados.
- **Simulador:** cenários salvos com revisão, metas, distribuição do orçamento, cenários conservador e otimista, CAC máximo, sensibilidade de permanência e exportação CSV.
- **Front sem fórmula:** todo cálculo continua no servidor. O teste `test_front_sem_formula` passa.

## 4. Problemas corrigidos (auditoria)

| # | Problema | Correção |
|---|---|---|
| 1 | Comissão alterada num relatório posterior duplicava o evento | Nova `chave_base` (evento sem o valor da comissão). A linha com o valor novo vira "já importada" e abre a pendência **comissão revisada**, em vez de criar um pagamento novo. |
| 2 | Contagem dupla entre a reportada estimada e o caixa conciliado depois | O caixa agora é somado pelo mês em que o aluno pagou, a mesma base da reportada. |
| 3 | Simulador mostrava resultado velho depois de mudar a premissa | Aviso "premissas mudaram", recálculo automático com espera, requisição antiga cancelada. Na rápida, premissa inválida apaga o resultado anterior. |
| 4 | "Usar histórico" mantinha premissa antiga quando o novo recorte não tinha dado | A premissa que veio do histórico anterior é limpa e marcada como indisponível. O que foi digitado à mão fica. |
| 5 | Gráfico global não respeitava filtros | O gráfico por mês de pagamento mostra o selo **"todos os segmentos"** quando há filtro de segmento. |
| 6 | Métrica rotulada "caixa" que era estimativa | Quando a natureza é estimativa, o título troca "(caixa)" por "(estimado)" e aparece o selo de estimativa. |
| 7 | Lote de importação preso depois de reiniciar | No boot, o lote em `processando`/`publicando` vira `erro` com uma nota explicando. |
| 8 | Estados vazios | Cada área tem carregando (esqueleto), erro com orientação e vazio com a ação a tomar. Gráfico só com nulos mostra aviso em vez de eixo vazio. |

## 5. Testes executados (todos passando)

- **Backend:** `pytest -k "financeiro or permiss"` → **856 passaram, 1 pulado** (Postgres de teste no Docker). Testes novos:
  - simulação rápida (caso obrigatório);
  - comissão revisada não entra de novo;
  - executiva com cascata, evolução, comparação e escopo.
- **Vitest:** suíte inteira → **1524 passaram** (107 arquivos), mais 6 novos em `financeiro/Modulo.test.tsx`:
  - áreas por permissão;
  - tutorial em todas as áreas;
  - vazio e "sem dados" ≠ zero;
  - área na URL;
  - simulação rápida com o caso obrigatório;
  - premissa inválida limpa o resultado.
- **TypeScript:** `tsc --noEmit` sem erros.
- **Build:** `npm run build` ok.
- **E2E na demo local** (banco de teste no Docker, nunca produção):
  - as 7 áreas navegadas no tema claro e no escuro;
  - filtros avançados com busca (21 polos e 519 cursos carregados);
  - simulação rápida com o caso obrigatório na tela;
  - simulação avançada: o aviso de desatualizado aparece e o recálculo automático leva o horizonte de 24 → 36 → 30 meses;
  - estado vazio com polo inexistente.

## 6. Dados completos, parciais e ausentes

- **Parcial:** é a demo atual. Tem matrículas, comissão reportada e permanência, mas não tem repasse conciliado nem custos recorrentes; lancei só mídia fictícia no banco de demo. A tela mostra o que existe e diz o que falta, sem zeros.
- **Ausente:** filtro sem matrículas → estado vazio com orientação. Gráficos e cascata sem dado → aviso.
- **Completo:** validado nos testes de backend com dados completos. **Na tela ainda não**, porque a demo não tem repasse conciliado nem custos recorrentes. Vale conferir com dados reais antes de aprovar.

## 7. Antes × depois

- **Antes:**
  - três páginas separadas com abas de texto;
  - tabelas com selos;
  - filtros em campos de texto livre;
  - simulador com botão manual e sem aviso de resultado velho.
  - Telas em `docs/financeiro_etapa7_telas/`.
- **Depois:**
  - uma página com barra de áreas e indicadores em cartões grandes com tendência;
  - mapa de calor das coortes, cascata, bolhas e curva de payback;
  - filtros com busca;
  - simulação rápida com controles deslizantes.
  - Telas em `docs/financeiro_redesenho_telas/`. O prefixo `claro_` / `escuro_` indica o tema.

## 8. Arquivos alterados

- **Backend:**
  - `financeiro/painel.py`: cascata, evolução, comparação, acumulados, retorno sobre aquisição, payback de referência e caixa por mês de pagamento;
  - `financeiro/simulador.py`: `rapida`;
  - `financeiro/importador.py` e `financeiro/repositorio.py`: `chave_base` e comissão revisada;
  - `routes/financeiro.py`: `/opcoes` e `/simulador/rapida`;
  - `db.py`: limpeza de lote no boot;
  - `sql/financeiro_up.sql`: coluna e índice `chave_base`.
- **Front:**
  - novos: `paginas/financeiro/Modulo.tsx`, `graficos.tsx`, `SimRapida.tsx`, `Modulo.test.tsx`;
  - alterados: `comum.tsx`, `tutoriais.tsx`, `Financeiro.tsx` (abas exportadas e separação custos/config), `FinanceiroDashboards.tsx`, `FinanceiroSimulador.tsx`, `telas.tsx`, `estilo.css`.
- **Docs:** este arquivo, `AGENTS.md` e as telas.

## 9. Para publicar (depois da sua aprovação)

1. Commit na branch `feat/financeiro-redesenho`.
2. Merge na `master`. O deploy roda `sql/financeiro_up.sql`, que só acrescenta a coluna `chave_base` (`ADD COLUMN IF NOT EXISTS`), sem mexer em dado.
3. Na primeira prévia de importação, o `chave_base` dos pagamentos antigos é preenchido a partir das linhas importadas.
