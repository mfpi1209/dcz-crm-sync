/**
 * Tutoriais "Como usar" das três páginas do financeiro (pedido de 09/12/2026: quem for mexer precisa entender
 * o que fazer em cada página/aba). Só texto: para corrigir uma explicação, edite este arquivo.
 */

export type Tutorial = {
  /** Para que serve, em uma ou duas frases. */
  serve: string;
  /** Passo a passo, na ordem em que se faz. */
  passos: string[];
  /** Cuidados e dúvidas comuns. */
  atencao?: string[];
};

export type Pagina = { intro: string; rotina?: string[]; abas: Record<string, Tutorial> };

const SELOS = "Selos: ✓ realizado (dado conferido) · ◐ parcial ou estimativa (falta conferir algo) · ⊘ indisponível (falta dado; nunca vira zero).";

export const TUTORIAL_FINANCEIRO: Pagina = {
  intro:
    "Aqui entram os dados do financeiro: o relatório de repasse da instituição, as regras de comissão, os custos e as conferências. " +
    "Os Dashboards e o Simulador só leem o que for feito aqui.",
  rotina: [
    "Importação: subir o .zip do portal do mês → conferir a prévia → Publicar.",
    "Configurações: lançar o gasto de mídia do mês (Google, Meta).",
    "Configurações → Parâmetros e bases: Sincronizar matrículas e depois Gerar atribuição.",
    "Pendências: tratar as divergências novas.",
    "Dashboards Financeiros: olhar o mês com a data de corte no último dia do mês importado.",
  ],
  abas: {
    config: {
      serve: "Configura o que o painel usa para calcular: regras de comissão, calendário das turmas, custos e parâmetros. A maior parte é feita uma vez; o gasto de mídia é todo mês.",
      passos: [
        "Regras de comissão: cada regra diz o % que a Eduit ganha (ex.: 30% EAD, 25% demais). Toda regra nasce como rascunho.",
        "Antes de publicar uma regra, clique em Simular: mostra quantos pagamentos mudam e quanto muda a comissão. Só então Publicar.",
        "Para mudar uma regra publicada, crie uma nova com a data de início; a antiga continua valendo para o passado.",
        "Calendário: as turmas e ciclos são os do Dashboard Comercial. Clique em Atualizar turmas do Dashboard Comercial; a matrícula entra na turma pela data de confirmação. Aqui só se informa a data do 1º pagamento de cada turma (opcional): ela define o mês de cada parcela.",
        "Gasto de mídia do mês: escolha o mês e digite o total gasto no Google Ads e no Meta (como aparece nas plataformas). Clique em Lançar gasto do mês.",
        "Custos de aquisição e manutenção: lance equipe comercial, ferramentas, atendimento etc. Entram no CAC completo e no LTV de contribuição.",
        "Parâmetros e bases: depois de importar, clique em Sincronizar matrículas (traz os alunos do painel) e em Gerar atribuição (traz a campanha de cada aluno do Bwipo).",
        "Mudou uma regra? Clique em Reprocessar comissões para recalcular os lotes já publicados.",
      ],
      atencao: [
        "Gasto de mídia em branco = não informado (não vira zero). Lançar o mesmo mês de novo substitui o anterior.",
        "Parâmetros (ex.: instituições fora da base) mudam o cálculo de tudo: altere só com certeza e escreva o motivo.",
        "Toda alteração pede um motivo e fica registrada com o seu usuário.",
      ],
    },
    importacao: {
      serve: "Recebe o relatório de comissão que a instituição manda (o .zip do portal, uma planilha por polo). É a fonte da comissão reportada e dos pagamentos dos alunos.",
      passos: [
        "Baixe no portal o relatório de lançamentos do mês (vem em .zip).",
        "Em Arquivo, escolha o .zip (também aceita .xlsx ou .csv). Em Escopo, escreva algo como \"Repasse Novembro\".",
        "Clique em Gerar prévia e espere o status virar \"prévia\" (pode levar alguns segundos).",
        "Confira na linha do lote: número de linhas, \"todas válidas\" e o selo verde \"N planilhas · totais conferem\" (a soma bate com o Total Comissão de cada planilha).",
        "Se estiver certo, clique em Publicar. Se algo estiver errado (arquivo errado, total diferente), clique em Descartar.",
      ],
      atencao: [
        "Nada é gravado antes de Publicar. A prévia pode ser descartada sem efeito.",
        "Pode subir o mesmo arquivo de novo sem medo: pagamento já importado não soma duas vezes (aparece em \"já importadas\").",
        "\"Pago pelos alunos\" é o que os alunos pagaram à instituição; o que a Eduit recebe é a Comissão.",
        "Selo laranja \"total diferente\": alguma planilha não bate com o próprio total. Não publique antes de entender qual.",
        "Histórico de matrículas antigas (card de baixo): suba a planilha com RGM e DATA MATRICULA, clique em Conferir e veja quantas são novas e quantos pagamentos sem matrícula passam a ter. Só então clique em Gravar. Matrícula que já está na base não é alterada.",
      ],
    },
    pendencias: {
      serve: "É a fila do que o painel não conseguiu resolver sozinho. Tudo aqui precisa de uma decisão de alguém.",
      passos: [
        "Use o resumo no topo para ver quantas pendências há de cada tipo.",
        "sem_matricula: pagamento de aluno que não está na base de matrículas (geralmente veterano). Some sozinha quando a matrícula entrar e você clicar em Sincronizar matrículas.",
        "valor_divergente: a comissão que a instituição reportou é diferente da que o painel calculou. Abra, compare os valores e veja se a regra está certa.",
        "valor_a_definir: tipo de cobrança sem regra ainda (ex.: matrícula 2027/1). Crie a regra em Configurações e reprocesse.",
        "ambiguidade / conflito: mais de uma matrícula ou mais de uma regra serve. Escolha a correta ao resolver.",
        "Resolver: grava a decisão (pede o motivo). Descartar: tira da fila sem mudar nenhum dado.",
      ],
      atencao: [
        "Antes de resolver uma por uma, veja se a causa é comum (ex.: uma regra faltando): corrigir a causa resolve várias de uma vez.",
      ],
    },
    repasses: {
      serve: "Mostra, por mês de pagamento dos alunos, a comissão que a instituição reportou, a que o painel calculou e o que já chegou no caixa da Eduit.",
      passos: [
        "Leia a tabela Conciliação por mês: Comissão reportada × Comissão apurada (calculada) × Repasse alocado (caixa).",
        "Saldo a repassar alto em um mês antigo = dinheiro que ainda não chegou.",
        "Registrar repasse é opcional: só se quiser conferir o que caiu na conta. Abra \"Registrar ou ver repasses\", informe data, valor e documento.",
        "Depois de conferir no extrato, clique em Confirmar caixa. Use Sugerir alocação para ligar o valor aos pagamentos daquele período.",
      ],
      atencao: [
        "Sem repasse registrado, LTV e payback usam a comissão reportada como estimativa (premissa: a instituição paga o que reporta).",
        "Mês com repasse registrado e conferido passa a usar o caixa real.",
      ],
    },
    cobertura: {
      serve: "Diz, mês a mês, quais dados o painel tem. É daqui que vem o selo de cada número (realizado, parcial, indisponível).",
      passos: [
        "Cada linha é uma fonte (relatório de repasse, caixa, mídia, custos) num mês.",
        "\"parcial\" = o dado chegou mas ninguém conferiu. É marcado sozinho ao publicar uma importação ou lançar mídia.",
        "\"completo\" = alguém conferiu os totais com a fonte. Para marcar, escolha fonte, mês e status e escreva como conferiu.",
        "Se uma fonte não existe num mês (ex.: não houve custo), marque como completo com a observação — aí a ausência vira zero conhecido.",
      ],
      atencao: [
        "Mês sem marcação = desconhecido: os indicadores que dependem dele ficam indisponíveis, nunca zero.",
      ],
    },
    metricas: {
      serve: "Calcula todos os indicadores de uma turma de matrícula (as matrículas confirmadas num mês) até uma data de corte.",
      passos: [
        "Em Coorte, escolha o mês em que os alunos se matricularam.",
        "Em Data de corte, escolha até quando contar. Use o último dia do último relatório importado (ex.: 30/11).",
        "Se quiser, filtre por polo, curso, modalidade, nível ou canal.",
        "Clique em Calcular. Cada indicador mostra o valor ou o motivo de estar indisponível.",
        "Calcular e gravar versão guarda uma foto do cálculo (com as regras e lotes usados) para comparar depois.",
      ],
      atencao: [
        SELOS,
        "CAC indisponível: falta lançar o gasto de mídia do mês ou gerar a atribuição.",
        "LTV indisponível com \"lacuna em M0\": o mês da matrícula não tem relatório importado.",
        "Inadimplência fica indisponível: o relatório não traz vencimento nem valor devido.",
      ],
    },
  },
};

export const TUTORIAL_DASHBOARDS: Pagina = {
  intro:
    "Só leitura: mostra os indicadores calculados a partir do que foi importado e lançado na página Financeiro. " +
    "Clique em qualquer valor para ver a conta (numerador, denominador e o motivo).",
  rotina: [
    "Escolha Coorte de / até (meses de matrícula) e a Data de corte (último dia do último relatório importado).",
    "Se quiser, filtre por polo, curso, modalidade, nível, instituição, campanha ou canal e clique em Aplicar.",
    "Navegue pelas abas. Recalcular ignora o cache de 5 minutos; Exportar CSV baixa a aba aberta.",
    SELOS,
  ],
  abas: {
    executiva: {
      serve: "Os números principais do recorte e a comissão mês a mês.",
      passos: [
        "Matrículas válidas, quanto os alunos pagaram e a comissão reportada (o que a Eduit recebe).",
        "Receita por matrícula, CAC, LTV, permanência e evasão em cartões.",
        "Na tabela mensal, compare comissão reportada × apurada × caixa.",
      ],
      atencao: ["\"Recebido dos alunos\" não é receita da Eduit: é o que foi pago à instituição."],
    },
    cac: {
      serve: "Quanto custa trazer cada matrícula.",
      passos: [
        "CAC de mídia = gasto de mídia ÷ matrículas que vieram de Google/Meta.",
        "CAC completo = mídia + custos diretos + indiretos ÷ todas as matrículas válidas.",
      ],
      atencao: ["Precisa do gasto de mídia do mês (Financeiro → Configurações) e da atribuição gerada."],
    },
    permanencia: {
      serve: "Quantos alunos de cada turma continuam estudando e pagando, mês a mês (M0 = mês da matrícula).",
      passos: [
        "Permanência acadêmica: situação no SIAA (em curso × saiu).",
        "Pagantes por mês: quantos tiveram comissão naquele mês.",
      ],
      atencao: ["Mês sem relatório importado aparece sem valor, não como queda."],
    },
    ltv: {
      serve: "Quanto cada matrícula gerou para a Eduit até a data de corte.",
      passos: [
        "LTV bruto = entradas acumuladas ÷ matrículas da turma.",
        "LTV de contribuição desconta os custos recorrentes (manutenção).",
      ],
      atencao: [
        "Sem caixa conferido, a entrada é a comissão reportada (selo ◐ estimativa).",
        "É o realizado até o corte, não a projeção do ciclo de vida (essa fica no Simulador).",
      ],
    },
    payback: {
      serve: "Em quantos meses a turma devolve o que custou para ser captada.",
      passos: ["Para cada turma, mostra o mês em que as entradas acumuladas alcançam o CAC."],
      atencao: ["\"Não alcançado\" = ainda não pagou o custo até a data de corte. Sem CAC, fica indeterminado."],
    },
    canal: {
      serve: "Os mesmos indicadores separados por canal, campanha e anúncio.",
      passos: ["Escolha a quebra (canal, campanha, anúncio) e compare as linhas."],
      atencao: ["\"Sem atribuição gerada\" = falta clicar em Gerar atribuição na página Financeiro."],
    },
    rentabilidade: {
      serve: "Os indicadores quebrados por polo, curso ou modalidade.",
      passos: ["Escolha a dimensão e ordene pela coluna que interessa."],
    },
    qualidade: {
      serve: "O que está faltando para os números ficarem completos.",
      passos: [
        "Veja as fontes e meses sem cobertura e as pendências abertas.",
        "Corrija na página Financeiro (Importação, Cobertura, Pendências) e clique em Recalcular aqui.",
      ],
    },
  },
};

export const TUTORIAL_SIMULADOR: Pagina = {
  intro:
    "Planejamento: tudo aqui é projeção (selo de projeção), nunca dado real. Serve para responder \"e se\": " +
    "quanto investir, qual CAC aguenta, em quanto tempo volta o dinheiro.",
  rotina: [
    "Clique em Usar histórico para preencher as premissas com os números reais do painel (ou preencha à mão).",
    "Ajuste as premissas (matrículas por mês, ticket, % de comissão, permanência, CAC, custos) e clique em Simular.",
    "Navegue pelas abas de resultado. Salve o cenário com um nome para comparar depois.",
  ],
  abas: {
    resumo: {
      serve: "Investimento, CAC, matrículas e indicadores por matrícula (LTV, margem, payback).",
      passos: ["Compare LTV/CAC com a meta. Clique num valor para ver a conta."],
    },
    mensal: {
      serve: "Projeção mês a mês: matrículas, comissão, repasse, custos e fluxo de caixa.",
      passos: ["Use o gráfico para ver a tendência e a tabela para os valores."],
    },
    caixa: {
      serve: "Quando o investimento volta e qual a maior necessidade de caixa no caminho.",
      passos: ["Exposição máxima = o quanto o caixa fica negativo antes de virar."],
    },
    cacmax: {
      serve: "O maior CAC que ainda cumpre as metas (LTV/CAC, payback, margem).",
      passos: ["Defina as metas nas premissas; o simulador mostra qual delas limita o CAC."],
    },
    permanencia: {
      serve: "Sensibilidade: o que acontece com LTV e payback se a permanência for maior ou menor.",
      passos: ["Compare as linhas para ver quanto a retenção pesa no resultado."],
    },
    cenarios: {
      serve: "Compara cenários (pessimista, base, otimista) lado a lado.",
      passos: ["Veja o fluxo acumulado de cada cenário no gráfico."],
    },
    distribuicao: {
      serve: "Como dividir o investimento entre canais e quanto cada um devolve.",
      passos: ["Preencha a divisão por canal e veja matrículas e retorno de cada um."],
    },
    metas: {
      serve: "Acompanha o planejado × o realizado do painel.",
      passos: ["Salve as metas do cenário e volte aqui para ver o realizado chegando."],
    },
    salvos: {
      serve: "Cenários gravados: abrir, comparar e exportar.",
      passos: ["Marque dois ou mais para comparar; Exportar CSV baixa a comparação."],
      atencao: ["Salvar exige a permissão do simulador."],
    },
  },
};

/** Tutorial do módulo redesenhado (10/12/2026): uma entrada por área. */
export const TUTORIAL_MODULO: Pagina = {
  intro:
    "Inteligência Financeira em sete áreas. Escolha a área na barra de cima; o período e os filtros valem para Visão geral, Vida útil, " +
    "Rentabilidade e Marketing. Clique em qualquer número para ver a conta (numerador, denominador e motivo). " + SELOS,
  rotina: [
    "Comece pela Administração → Central de preparação: ela mostra o que falta e leva direto à tela de cada ação.",
    "Todo mês: importe o relatório de repasse em Administração → Importação e lance o gasto de mídia em Receitas e despesas.",
    "Depois: confira a Visão geral (setas comparam com o período anterior de mesmo tamanho).",
    "Para decidir orçamento: Simuladores → Simulação rápida; para um plano detalhado, Simulação avançada.",
  ],
  abas: {
    visao: {
      serve: "Resultado de cada mês do repasse: quanto entrou de repasse, quanto foi gasto e o que sobrou. Embaixo, recolhida, a análise por coorte de matrículas (CAC, LTV, permanência e payback).",
      passos: [
        "Em Repasse de, escolha o mês (ou use ◀ ▶). Repasse de novembro = comissão dos pagamentos que os alunos fizeram em novembro, como vem no relatório da instituição. A tela abre no último mês com relatório importado.",
        "Em Ciclo, escolha um ciclo do Dashboard Comercial (ex.: 26.1): a tela passa a mostrar só os meses de repasse daquele ciclo e o total dele (repasse, despesas e resultado). Em \"últimos 6 meses\" volta ao normal.",
        "Resultado do mês = repasse − despesas lançadas com competência no mês (mídia, equipe, ferramentas…). Sem despesa lançada, o resultado fica desconhecido, não zero. A tabela dos últimos 6 meses leva a qualquer mês com um clique.",
        "Análise por coorte de matrículas (embaixo): abra para ver os indicadores por turma de matrícula. Escolha o período em Matrículas de/até e clique em Aplicar. Mais filtros abre polo, curso, modalidade, nível, instituição e campanha (digite para buscar).",
        "A seta ao lado de cada número compara com o período anterior; verde é bom, vermelho é ruim (no CAC, subir é ruim).",
        "Os demais indicadores ficam em \"Mais indicadores\". Na Evolução por coorte, troque entre matrículas, CAC, LTV, contribuição e retorno.",
        "O padrão é o último mês fechado (o mês corrente ainda não tem relatório de repasse).",
        "A cascata mostra o caminho da entrada até o resultado; se um passo não tem dado, ela para ali.",
      ],
      atencao: [
        "\"Sem dados\" não é zero: falta lançar custo, importar relatório ou conciliar repasse. O texto embaixo diz o que falta.",
        "Selos: realizado (caixa conferido), reportado (relatório da instituição), estimado, projeção e indisponível. Abra \"Como ler os valores\".",
      ],
    },
    vida: {
      serve: "Quanto tempo o aluno fica e paga: mapa das coortes (M0, M1…), curvas de permanência e contribuição acumulada.",
      passos: [
        "No mapa, cada linha é um mês de matrícula; a cor mais forte = mais alunos pagando. Troque entre Pagaram no mês e Ativos.",
        "No mapa, troque entre Pagamentos observados, Permanência acadêmica e Permanência financeira (pelo calendário real da turma, a partir da data do 1º pagamento).",
        "Clique numa célula para ver a conta. Compare até três coortes mensais ou três ciclos do Dashboard Comercial; \"mesma maturidade\" corta as curvas no mês que todas já viveram.",
        "A tabela de cobertura mostra, mês a mês, se a entrada é caixa conferido (✓), estimativa (◐) ou sem dado (⊘).",
        "Embaixo, a permanência por modalidade, curso, polo ou nível.",
      ],
      atencao: ["Célula hachurada com \"?\" = sem dado. Nunca é tratada como evasão."],
    },
    rentabilidade: {
      serve: "Quanto cada segmento devolve: CAC × LTV, bolhas, curva de payback e ranking.",
      passos: [
        "Escolha o agrupamento (polo, curso, modalidade…). Bolha mais alta e mais à esquerda = melhor (LTV alto, CAC baixo).",
        "Na curva de payback, escolha a coorte: o ponto em que a contribuição acumulada passa a linha do custo é o payback.",
      ],
    },
    marketing: {
      serve: "Retorno da mídia por canal, campanha e anúncio; CAC de mídia × operacional.",
      passos: ["Troque entre Canal, Campanha, Anúncio, Polo, Curso e Modalidade. Ordene o ranking por matrículas, menor CAC ou maior LTV/CAC.",
        "O CSV baixa a tabela da dimensão escolhida, com os filtros aplicados."],
      atencao: ["Sem gasto de mídia lançado no mês, o CAC fica sem dados (não zero)."],
    },
    receitas: {
      serve: "O dinheiro: comissão reportada × apurada × recebida por mês, conciliação de repasses e lançamento de custos.",
      passos: [
        "Três datas separadas: mês do pagamento do aluno, competência da comissão e data em que o repasse chegou. Caixa e payback usam só a data do recebimento.",
        "Confira o saldo a receber por mês.",
        "Concilie o extrato em Repasses.",
        "Lance o gasto de mídia do mês (Google, Meta, outras). \"Buscar o gasto nas integrações\" traz o valor da Meta para conferir. Plataforma em branco fica sem dado, não zero.",
      ],
    },
    simuladores: {
      serve: "Simulação rápida (3 números) e avançada (plano completo com cenários, metas e exportação).",
      passos: [
        "Rápida: mexa nos controles de orçamento, CAC e LTV; o resultado recalcula sozinho. Ex.: R$ 75.000, CAC R$ 120 e LTV R$ 430 dão 625 matrículas e R$ 193.750 após aquisição.",
        "Rápida: ajuste o horizonte do LTV e a meta de LTV/CAC; os cenários conservador, base e otimista mostram as premissas usadas. \"Restaurar valores iniciais\" volta ao exemplo.",
        "Avançada: comece pelos grupos 2 e 3 (os demais começam fechados) e clique em Simular. Mudar uma premissa marca o resultado como desatualizado e recalcula sozinho.",
      ],
      atencao: ["Tudo nos simuladores é projeção, nunca resultado realizado."],
    },
    admin: {
      serve: "Central de preparação (o que falta e onde resolver), importação, pendências, regras de comissão e calendário, cobertura, qualidade dos dados e auditoria.",
      passos: [
        "Importação: envie o relatório, confira a prévia e publique. Linha com comissão alterada pela instituição vira pendência \"comissão revisada\" (não duplica).",
        "Pendências: resolva com motivo. Regras: rascunho → simular → publicar.",
      ],
    },
  },
};
