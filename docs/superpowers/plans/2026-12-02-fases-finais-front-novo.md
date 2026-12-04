# Front novo (`/app/`) — o que falta e as fases finais

Data: 02/12/2026. Situação da `master` em `f92827b` (#223).

**Decisão do usuário (28/11):** nenhuma tela troca no menu sozinha. Primeiro migramos **todas**, depois trocamos o painel inteiro de uma vez. Até lá o menu atual (`templates/partials/_sidebar.html`) continua nas telas antigas; `TELAS_APROVADAS` em `tests/test_front_novo.py` fica só com `page_views` e `assistente_ia`.

## 1. Onde estamos

- **Na master:** 49 telas registradas em `frontend/src/telas.tsx` (`TELAS_NOVAS`), todas "aguardam aprovação".
- **PR aberto #212:** Consulta SIAA (`siaa_consulta`) e Inteligência (`intelligence`), CI verde, falta mergear.
- **Branches prontas, mas desatualizadas** (feitas sobre a master de 28/11, revisadas):
  - `feat/front-conexao-siaa` (`fab6e40`): Conexão SIAA.
  - `feat/front-precos-bwipo` (`1befc38`): Preços dos cursos / Bwipo.
  - Depois delas, as telas antigas mudaram na master: `static/js/precos_bwipo.js`, `routes/bwipo_precos.py` e `_precos_bwipo.html` ("subir no CRM só o Preço SIAA, sem cota" e o nome do produto da Pós); `static/js/conexao_siaa.js` e `_conexao_siaa.html` (~110 linhas). **Antes do PR:** merge da master, levar essas mudanças para a tela nova (mesma paridade) e revisar de novo.
- `chamados_marketing` e `inscricao_automatica_admin` são **só permissões** (ver `navegacao.py`), não telas.

## 2. O que falta (15 telas + conteúdo da Inscrição Automática)

Acessos = últimos 30 dias até 28/11 (`/api/page-views/stats`). Tamanho = linhas do partial + JS antigos.

| Fase | Tela (página) | Acessos | Tamanho | Observação |
|---|---|---|---|---|
| 0 | Consulta SIAA + Inteligência | 23 / 6 | — | PR #212: só mergear |
| 0 | Conexão SIAA (`conexao_siaa`) | 84 | 1.550 | branch pronta: atualizar com a master |
| 0 | Preços Bwipo (`precos_bwipo`) | 38 | 1.230 | branch pronta: atualizar com a master; **grava no CRM, sites, IA e Supabase** |
| A | Subir Blog (`subir_blog`) | 31 | 2.050 | grava no site (publicação) |
| A | Distribuição Consultor (`dist_consultor`) | 20 | 2.450 | |
| A | Config (`config`) | 9 | 1.860 | só admin; mexe em configurações do painel |
| A | Inscrição (`inscricao`) | 9 | 1.660 | |
| B | Atualizar Preço (`atualizar_preco`) → **não migra** | 8 | ~1.000 das 3.710 | **decisão do usuário (02/12):** a tela não vai para o `/app/`; só a **IA da Pós** (Supabase + Salesbot: `preview/atualizar_pos_canal`, `preview/atualizar_salesbot_pos_canal`, `listar_canais_pos`) e a **Educação Corporativa** (`listar_campos_corporativa`, `listar_canais_corporativa`, `preview/atualizar_corporativa_canais`) entram como seções novas em `/app/precos_bwipo`, mesmas rotas, confirmações e mensagens. Kommo e sites sem canal (`atualizar_wix`, `wix2`, `wix3`, `wix3_pos`) não vão. A tela antiga sai na troca final; as rotas de `atualizar_preco_app.py` ficam (a Preços dos cursos usa várias). Grava na IA e no Supabase |
| B | Premiação Admin (`premiacao_admin`) | 8 | 1.330 | metas e campanhas (afeta Minha Performance) |
| B | Chamados TI (`chamados_ti`) | 7 | 1.310 | Kanban; fases Novo Ticket → Concluído |
| B | Solicitações TI (`solicitacoes_ti`) | 6 | 1.010 | abrir chamado: só supervisor ou acima |
| B | Distribuição Comercial (`dist_comercial`) | 6 | 2.270 | turnos |
| B | Vocacional (`vocacional`) | 6 | 3.080 | |
| D | Inscrição Automática (conteúdo) | 31 | 3.060 | **já migrada** (conferido em 02/12): as 7 abas estão no `/app/` e é lá que ela é desenvolvida desde 30/11; a tela antiga parou em 30/11. Falta só a aprovação na troca final |
| D | Match & Merge (`match_merge`) | 125 | 1.000 | migrada em 02/12 (aguarda aprovação); **grava no CRM**: testar junto com o usuário, nunca sozinho |
| C | Auditoria Comercial (`auditoria_comercial`) | 2 | 2.080 | **aposentada em 02/12** (recuperável em `/app/telas_aposentadas`) |
| C | Macro E-mail (`macro_email`) | 2 | 1.180 | **aposentada em 02/12** (recuperável em `/app/telas_aposentadas`) |
| C | Dashboard Comercial antigo (`comercial_rgm`) | 0 | 4.530 | **tela aposentada em 02/12** (recuperável em `/app/telas_aposentadas`); as rotas `/api/comercial-rgm/*` ficam (Minha Performance usa) |

## 3. Como cada tela é migrada (o mesmo processo das rodadas anteriores)

1. Uma worktree por tela, a partir da `master` atual (no Windows, `npm` falha em caminho longo: use pasta curta, ex. `%TEMP%\wt-<tela>`).
2. Um agente implementa seguindo as regras abaixo; outro revisa (telas que gravam: revisão com o modelo mais forte, comparando o JS antigo linha a linha); correções voltam ao implementador e são conferidas.
3. Integração numa branch só; `npm run typecheck && npx vitest run && npm run build` e pytest inteiro; PR; o usuário publica.

**Regras obrigatórias:**
- **Paridade:** mesmos dados, números e regras de quem vê o quê. Regras de negócio ficam no servidor: **não alterar rotas Python existentes**. Se a tela antiga monta algo no Jinja que o front não consegue obter, pode criar **uma rota GET nova só de leitura** reaproveitando a mesma função, com a mesma permissão e testes (inclusive negativo).
- **Escritas** (POST/PUT/DELETE, upload, job): mesma confirmação, validação, corpo e mensagens da antiga; só por clique; sem envio duplo; sem `signal` em escrita (sair da tela não cancela o que já foi enviado). Polling de job no mesmo intervalo da antiga, parando ao sair.
- **Servidor tem 4 threads:** rota pesada só com Buscar/Aplicar explícito; `retry: false` é global; "Atualizar" relê só as chaves exatas.
- **Visual novo:** classes de `frontend/src/estilo.css` (`.cartao`, `.controle`, `.controle-primario`, `.segmentado`, `.tabela-cartao`, `.rotulo`…), cores só por variáveis CSS, rótulos em sentença normal, a tela **não repete o título** (a barra de cima mostra).
- Telas grandes ou com gráfico: `lazy` em `telas.tsx` (o `App.tsx` já envolve em `ErroTela` + `Suspense`). `chart.js` só na versão `4.4.7`.
- Não trocar o link do menu antigo; adicionar o teste `test_<tela>_migrad…_mas_menu_antigo_ainda_na_tela_antiga` em `tests/test_front_novo.py`.
- Entrada nova no topo do `AGENTS.md` (data, o que mudou, "Diferenças de propósito", testes).

**Testes do front:** este PR liga `frontend/src/teste-setup.ts` (`configure({ asyncUtilTimeout: 5000 })`) para acabar com os timeouts de 1 s do `findBy*` quando a suíte roda em paralelo.

## 4. Fase final: trocar o painel inteiro

> **04/12/2026:** PR da troca aberto (ver `AGENTS.md`, "Troca do painel"). Fica no painel antigo só a Atualizar Preço (faltam as seções da IA da Pós e da Educação Corporativa em Preços dos cursos); o Simulador ganhou tela nova (iframe) no mesmo PR. O item 1 (conferir em produção, tela por tela) vem antes do merge.

Só quando **todas** as telas acima estiverem na master (ou aposentadas por decisão do usuário):
1. O usuário confere em produção, tela por tela, antiga × nova (de preferência com o "Entrar como" de um consultor e de um supervisor).
2. Num PR só: todos os links do menu passam a abrir `/app/<tela>`; a tela inicial vira `/app/`; `TELAS_APROVADAS` passa a conter todas.
3. As telas antigas continuam no código por um período, para voltar se precisar. Depois, num PR separado, remover partials/JS antigos e o que ficou sem uso.

## 5. Manutenção do backend (sem reescrever)

Pode correr em paralelo com a migração das telas. Cada item é um PR próprio, com testes e entrada no AGENTS.md; nenhum muda regra de negócio sem o usuário decidir.

1. **Rota lenta** `/api/comercial-rgm/data` (20–60 s em produção; só os KPIs levam ~27 s e o ranking de agentes ~52 s; cache de 2 min apagado por qualquer gravação no comercial). Usada pela visão "Equipe Suporte" da Minha Performance, que só precisa de vendas, média diária e evolução. Causa: cada chamada relê **todos** os snapshots de matriculados em `xl_rows` (`_crgm_periodo_data(..., all_snapshots=True)`), com o filtro de data aplicado depois do dedupe. Opções (decisão do usuário):
   - **(A, recomendada)** job no worker pré-calcula os KPIs do período da campanha ativa a cada 10 min (como o Dashboard Bwipo faz com `bwipo_painel_base`); a Minha Performance lê o resultado pronto. Mesmos números.
   - **(B)** a tela chama só `/api/comercial-rgm/data/kpis` (já existe): ~60 s → ~27 s e um terço do banco. Mesmos números.
   - Ou mudar a regra para a visão de suporte usar os números do Bwipo (oficial hoje).
2. **Gunicorn com 2 processos** (`--workers 2`): passo que ficou anotado no fim da Fase 3. Os jobs que gravam já estão só no worker; os jobs de cache do site rodam em cada processo, de propósito. Medir antes e depois (tempo do login e do `/api/me` com a rota lenta rodando).
3. **Segurança:** a rota de resolver conflito do Dashboard Bwipo não confere no servidor se a pessoa é admin (já era assim). Decidir se só admin pode resolver e, se sim, checar no servidor com teste negativo.
4. **Bug antigo:** no lote de inadimplentes (Atualizações) o nível vai como o texto `"null"` e é gravado assim em `xl_snapshots`. Corrigir avaliando o efeito no "mais recente por nível".
5. Trocar os segredos expostos em conversas anteriores (só o usuário pode fazer).

## 6. Fase 5 da modernização: backend em TypeScript (só se os números justificarem)

Definição original (plano de modernização, 25/11): só entra se as medições depois das Fases 2 a 4 mostrarem que o **gargalo é o Python**; se entrar, vai **um serviço por vez**, nunca reescrevendo tudo; **a decisão é do arquiteto (ChatGPT), com base nas métricas**.

**O que as medições mostram até 02/12: o gargalo não é o Python.**
- Fase 0: os 52–70 s para abrir o painel vinham da entrega dos arquivos (sem compressão, presos nas 4 threads); o Python montava a página em menos de 1 s.
- A rota lenta do item 5.1 gasta o tempo na consulta (histórico inteiro a cada chamada) e no cache curto. Em TypeScript a consulta seria a mesma e levaria o mesmo tempo; a solução é pré-calcular.

**Portanto, hoje a Fase 5 não se justifica.** Quando voltar a ser avaliada:
1. Depois da troca final do painel (seção 4) e dos itens 5.1 e 5.2, medir de novo em produção com o front novo em uso por todos: tempo de cada rota `/api/*` (p50/p95), fila do Gunicorn, CPU do processo, tempo de banco por request.
2. Só se aparecer um serviço em que o tempo esteja no Python (e não no banco, na rede ou em API externa), levar os números ao arquiteto e discutir **aquele serviço**: extrair para um serviço separado em TypeScript, com o mesmo contrato de API, testes de paridade e troca gradual (Strangler Fig), mantendo o Flask para o resto.
