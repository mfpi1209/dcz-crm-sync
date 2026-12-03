# Análise de planilhas grandes no Assistente IA — design

Data: 03/12/2026. Projeto 2 de 2. O projeto 1 (anexos no chat, PR #242) já está na `master`.

## Por quê

Quem administra a operação recebe planilhas grandes, como o "Matriculados unificados" (32.847 linhas e 25 colunas). Quer perguntar ao assistente qualquer coisa sobre elas, sem instruções passo a passo:

- "Essa planilha já subiu hoje?"
- "A pessoa X está em algum lugar do painel?"
- "Quantos EM CURSO por polo?", "quem está aqui e não está no último envio?", "quais RGMs divergem na situação?"

As perguntas serão muitas e variadas. O assistente precisa de **capacidade geral**: entender o que há na planilha, filtrar, contar, agrupar, achar duplicados, comparar com envios anteriores e cruzar com o que o painel sabe.

## Objetivos

- Uma planilha grande anexada no chat vira uma **base consultável**, em vez de texto cortado em 40 mil caracteres.
- O modelo escreve consultas **somente leitura** sobre a planilha e sobre **tabelas de referência do painel**, e recebe só o resultado.
- Responder perguntas de presença ("já subiu?", "a pessoa está no painel?"), de contagem, de comparação e de divergência.
- Quando o resultado é grande, gerar uma **planilha de resultado para baixar** na própria resposta.
- Cada pessoa só cruza com o que já pode ver no assistente.

## Fora do escopo

- Gravar qualquer coisa no painel ou no CRM a partir da planilha. Subir o Matriculados continua sendo pela tela de Upload.
- Kommo antigo e inscrições como referência (ficam para depois).
- Planilhas acima de 15 MB ou com mais de 200 mil linhas. A pessoa recebe um aviso claro.
- Gráficos.

## O que seria fracasso mesmo funcionando

- Uma consulta do modelo alcançando qualquer dado além da planilha e das referências montadas para aquele usuário.
- CPF, telefone, e-mail, RG ou endereço por extenso chegando ao modelo.
- Uma consulta pesada travando o chat de todo mundo.
- O assistente afirmar "não está no painel" quando a referência simplesmente não foi carregada ou o usuário não tem acesso a ela.

## Restrições

- **Usuários:**
  - admin e coordenadores, por padrão;
  - consultores só quando o admin libera individualmente;
  - nova permissão **"Analisar planilhas grandes"** (recurso `planilhas`).
- **Sem serviço novo no EasyPanel.** Tudo roda no `assistente-ia-worker`. A API (`assistente-ia`) só repassa o pedido pela fila do Redis e espera o resultado.
- **O serviço do assistente não acessa os bancos do painel direto.** Os dados de referência vêm pelo gateway que já existe (rotas internas do painel executadas com a sessão do usuário), como as ferramentas do painel fazem hoje.
- **Dados não saem do servidor**, a não ser o resultado mascarado que vai ao modelo.
- O cruzamento usa os valores completos da planilha dentro do worker. Do painel, CPF, telefone e e-mail chegam só como hash (ver "Pontos da revisão", item 1).

## Abordagens consideradas

1. **Consulta livre num ambiente isolado (ESCOLHIDA).** O worker carrega a planilha numa base analítica local (DuckDB) e monta as tabelas de referência já filtradas para o usuário. O modelo escreve SELECTs e recebe só o resultado. Responde perguntas que ninguém previu, e os dados ficam no servidor.
2. **Ferramentas prontas** ("resumo", "filtrar", "contar", "já subiu?", "procurar pessoa"). É mais simples de proteger, mas toda pergunta nova vira desenvolvimento, o que bate de frente com "diversos cenários". Descartada.
3. **Interpretador de código da OpenAI.** Só cruza com o painel se os dados do painel também forem para a OpenAI. Planilha com CPF e endereço de 32 mil alunos ficaria guardada fora. Um MCP do painel não resolve: o MCP entrega para a conversa, não para o interpretador, e o painel ficaria exposto para fora. Descartada.

## Decisões

### Quando uma planilha vira "base de análise"

- O XLSX ou CSV anexado com **mais de 300 linhas de dados** (o primeiro cabeçalho não conta) entra em **modo análise**. Até 300 linhas, continua como hoje: texto inteiro no contexto.
- No upload (`POST /api/anexos`), o serviço marca o anexo como `analise = pendente` e põe na fila do worker o trabalho **"preparar planilha"**.
- O worker lê o arquivo original guardado (`ai_attachment_blobs.original`) com openpyxl em modo somente leitura, ou com o leitor de CSV. Para cada aba com dados:
  - grava uma tabela Parquet num diretório local do worker (`AI_PLANILHAS_DIR`, padrão `/tmp/dczai-planilhas`);
  - nomes de coluna normalizados (`Situação Matrícula` → `situacao_matricula`), guardando o nome original;
  - tipos inferidos: número, data, texto.
- Quando termina, o anexo passa a `analise = pronta`. No banco do assistente ficam o perfil da planilha (abas, colunas, tipos, linhas, colunas sensíveis) e um hash do conteúdo.
- O Parquet é **cache**. Se o worker reiniciar e o arquivo sumir, ele refaz a partir do original. Quando o anexo vence ou é apagado, o worker apaga o Parquet.
- Na tela, o chip do anexo mostra "Preparando a planilha…" e depois "Pronta para análise (32.847 linhas)". A pergunta pode ser enviada antes de terminar: a primeira consulta espera até 60 s pela preparação e, se não der, o modelo avisa.

### O que o modelo recebe

No lugar do texto da planilha, a mensagem leva um **cartão de planilha**: nome, abas, linhas, colunas com tipo e até 5 exemplos de valor por coluna (sensíveis mascarados). Leva também a orientação: "use `planilha_consultar` para responder; a tabela se chama `planilha` (ou `planilha_<aba>`)".

Duas ferramentas novas, só para quem tem a permissão `planilhas`:

- **`planilha_consultar(sql, exportar=false)`**
  - Roda **um** SELECT (ou WITH … SELECT) no DuckDB do worker.
  - Devolve até 200 linhas ao modelo, com o total de linhas do resultado e os sensíveis mascarados.
  - Com `exportar=true`, gera também um XLSX com o resultado inteiro (até 100 mil linhas), sem máscara, anexado à resposta para baixar.
  - Erros de SQL voltam como texto, para o modelo corrigir.
- **`planilha_referencias()`**
  - Lista as tabelas de referência que **este usuário** pode usar, com colunas, descrição, data de atualização e quantas linhas tem.
  - As que ele não pode usar aparecem como "sem acesso", para o modelo nunca concluir "não está no painel" a partir de uma tabela que ele não viu.

Regras novas para o modelo (nas regras fixas):

- Para planilha em modo análise, responder consultando, nunca chutando.
- Dizer quais tabelas usou.
- "Não encontrado" só vale para as tabelas efetivamente consultadas. Se uma referência estiver "sem acesso", dizer isso.
- Oferecer a exportação quando o resultado passar de 200 linhas.

### Tabelas de referência (primeira versão)

O worker carrega a tabela **só quando a consulta a menciona**. Ela chega pelo gateway do painel, executada como o usuário, e fica em cache por 10 minutos, por usuário e versão. O escopo é aplicado no serviço, com as permissões que já existem.

| Tabela | Origem | Recurso / quem vê |
|---|---|---|
| `ref_envios` | `xl_snapshots`: id, tipo, nome do arquivo, linhas, enviado_em | `academico` (financeiro para inadimplentes) — nível total |
| `ref_envio_<tipo>` (`matriculados`, `inadimplentes`, `acesso_ava`, `sem_rematricula`, `concluintes`, `lista_alunos`) | `xl_rows` do **último** envio de cada tipo (colunas normalizadas: rgm, cpf, nome, situação, polo, curso…) | `academico` (`financeiro` para inadimplentes) — nível total |
| `ref_disparador_matriculados` | último Matriculados do Disparador | `academico` — nível total |
| `ref_vendas` | `bwipo_painel_base` (rgm, nome, situação, data, polo, nível, dono) | `vendas` — total, ou equipe/próprio filtrado pelo dono |
| `ref_bwipo_negocios` | `bwipo_deals` do Pipeline Principal (número, título, etapa, dono, rgm, telefone, datas) | `crm_leitura` — total, ou equipe/próprio filtrado pelo dono |
| `ref_bwipo_contatos` | `bwipo_contacts` (nome, rgm, responsável, e `cpf_hash` / `telefone_hash` / `email_hash`) | `crm_leitura` — total, ou equipe/próprio filtrado pelo responsável |

- Envios mais antigos (não só o último) entram por `ref_envio_<tipo>` com parâmetro de envio, numa evolução futura. Na primeira versão, "já subiu?" responde comparando com `ref_envios` (data, nome, linhas) e com o último envio: sobreposição de RGMs, linhas iguais e linhas diferentes.
- O admin vê tudo. O coordenador vê vendas e Bwipo da equipe. As referências acadêmicas só com nível total em `academico`, como as ferramentas acadêmicas de hoje: o admin libera em Permissões, se quiser.

### Segurança da consulta (o ponto mais sensível)

- **Uma conexão DuckDB nova por consulta**, em memória. Dentro dela ficam só o Parquet da planilha **desta conversa e deste usuário** e as referências já filtradas. Não existe nada mais a alcançar.
- `SET enable_external_access = false` antes de anexar as tabelas e `SET lock_configuration = true` depois. Assim não há leitura de arquivo, URL, `ATTACH`, `INSTALL` ou `LOAD`.
- Validação antes de rodar: o SQL é analisado (`duckdb.extract_statements`) e só passa **uma** instrução do tipo SELECT. Ela só pode citar `planilha*` e `ref_*`.
- Limites:
  - `memory_limit` de 512 MB;
  - 2 threads;
  - tempo máximo de 20 s, interrompido com `interrupt()`;
  - resultado ao modelo limitado a 200 linhas e 30 mil caracteres.
- **Máscara:**
  - Colunas sensíveis são detectadas pelo nome (cpf, rg, telefone/fone/celular, e-mail, endereço, nascimento) e pelo valor (11 dígitos, e-mail, telefone).
  - O que vai ao modelo é mascarado também quando a coluna é renomeada (`SELECT cpf AS x`), porque a máscara roda sobre os **valores** do resultado, não só sobre o nome.
  - A exportação para baixar sai sem máscara.
- O worker atende no máximo 2 consultas ao mesmo tempo (`AI_PLANILHAS_CONCORRENCIA`). A API espera até 30 s pela resposta na fila.

### Planilha de resultado

- A exportação vira um anexo **gerado pelo assistente**: tipo `arquivo`, `origem = gerado`, ligado à **mensagem do assistente**.
- Mesmas regras de visibilidade e prazo dos anexos.
- A mensagem do assistente passa a mostrar os chips de anexo dela, para baixar.

### Pontos da revisão (decisões minhas, para conferir)

1. **CPF, telefone e e-mail do painel continuam sem sair do painel.** A regra atual do gateway (`sem_pii`) não muda.
   - As referências trazem esses campos só como **hash** (HMAC-SHA256 com uma chave própria, `ASSISTENTE_IA_REF_HASH_KEY`, igual no painel e no worker): `cpf_hash`, `telefone_hash`, `email_hash`, além de nome, RGM e o resto.
   - Na preparação, o worker calcula o mesmo hash para as colunas sensíveis da planilha (`cpf` → `cpf_hash`). O cruzamento por CPF ou telefone funciona sem o valor real do painel chegar ao serviço.
   - A exportação para baixar leva as colunas da planilha sem máscara (são da própria pessoa). Das referências, leva só o que já não é sensível.
2. **Várias planilhas na conversa.** Toda planilha grande da conversa entra na consulta, cada uma com nome curto e estável: `p1`, `p2`, … na ordem de envio, e `p1_<aba>` quando há mais de uma aba. `planilha` é atalho para a mais recente. O cartão de cada uma mostra o nome.
3. **"Último envio" é por tipo e nível**, como a tela de Upload já faz (`DISTINCT ON nivel`).
   - `ref_envio_<tipo>` traz o último envio **de cada nível**, com as colunas `nivel` e `envio_id`.
   - Para inadimplentes, isso significa uma competência por nível.
   - `ref_envios` lista todos os envios (os 431 de hoje), com tipo, nível, nome, linhas e data.
4. **As referências não passam por uma resposta comum do gateway.** Contatos e negócios têm cerca de 120 mil linhas cada, e o último Matriculados tem 26 MB. Responder isso dentro de uma das 4 threads do painel travaria todo mundo. Então:
   - Um **job do painel** (APScheduler, que já existe) gera cada referência como CSV gzip numa tabela do `dcz_sync` (`assistente_referencias`). Não usa diretório, porque o job e o site podem rodar em processos separados. Roda a cada 5 minutos e só regera a referência cuja fonte mudou (novo envio, sync do Bwipo, nova base de vendas). Isso cobre "logo após um upload ou sync". Cada arquivo leva o número da versão.
   - A rota interna de referência só **entrega o arquivo pronto**, rápido e sem consulta, e só para quem tem a página do assistente.
   - **O escopo é aplicado no worker** antes de montar a tabela no DuckDB, como as ferramentas já fazem no serviço. Admin vê tudo. Equipe ou próprio é filtrado pelos ids do Bwipo e do Kommo do escopo. Referência acadêmica só com nível total.
   - Cache no worker por versão do arquivo, compartilhado entre usuários (o filtro é aplicado depois), com tamanho máximo em disco.
5. **Tempos:** a ferramenta espera o worker por até 90 s, dentro do tempo máximo da resposta (120 s). Esses 90 s incluem esperar a preparação (até 45 s), carregar referências do cache ou do painel e a consulta (até 20 s). Passou disso, o modelo recebe "a planilha ainda está sendo preparada; tente de novo em instantes".
6. **Worker:** uma réplica só, como hoje. Ele passa a chamar o painel, então precisa de `PAINEL_INTERNAL_URL` e `ASSISTENTE_IA_GATEWAY_SECRET` no ambiente (conferir no EasyPanel na implantação) e de pool de banco 2. As esperas no Redis são curtas e em laço (socket de 5 s).

### Permissões e auditoria

- Novo recurso `planilhas` na matriz: admin total, coordenador equipe, consultor bloqueado. O nível só liga e desliga a ferramenta; quem filtra os dados são os recursos de cada referência.
- A liberação individual de consultor usa o que já existe.
- Auditoria `planilha_consulta`: usuário, anexo, tabelas citadas, linhas devolvidas, exportou ou não, duração. O texto do SQL fica, mas sem valores literais que pareçam CPF, telefone ou e-mail.

### Guarda

A base de análise segue o prazo do anexo (90 dias). O cache das referências é de 10 minutos, só na memória ou no disco do worker.

## Fica para quem constrói

- Formato exato do cartão de planilha.
- Heurística fina de inferência de tipos e de datas do Excel.
- Formato das rotas internas de referência no painel (uma rota por tabela ou genérica).
- Paginação ou streaming das referências grandes pelo gateway.
- Nomes das abas com caracteres especiais.
- Dependência nova: `duckdb`, com versão fixa.

## Testes esperados

- Ingestão: XLSX e CSV, várias abas, tipos e datas, Parquet refeito após apagar o cache, planilha de 300 linhas versus 301.
- SQL bloqueado: duas instruções, `COPY`, `ATTACH`, `read_csv('/etc/...')`, `INSTALL`, citar tabela inexistente, consulta lenta interrompida aos 20 s.
- Máscara: CPF por nome de coluna, CPF renomeado com `AS`, e-mail e telefone no meio de texto.
- Referências: admin vê todas; coordenador sem acadêmico recebe "sem acesso"; vendas filtradas pelo dono da equipe.
- "Já subiu?" com a mesma planilha (100% dos RGMs iguais) e com uma diferente.
- Exportação: o anexo gerado é baixável só por quem pode ver a conversa.
- Ponta a ponta com o provedor simulado, chamando as duas ferramentas.
- Tela: chip "Preparando" e depois "Pronta"; o chip de resultado na resposta baixa o arquivo.
