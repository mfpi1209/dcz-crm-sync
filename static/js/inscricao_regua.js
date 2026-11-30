// ---------------------------------------------------------------------------
// Inscrição - Automática → aba "Régua" (simulação da régua de comunicação)
//
// "E se…": forma de ingresso, como foi a inscrição, quando o aluno abre a prova e o
// resultado. A tela monta a trilha do aluno (uma parada por momento, com o que o
// aluno recebe, o que muda no card do CRM Bwipo e o que o serviço faz) e um celular ao
// lado com as mensagens chegando. "Comparar" põe dois cenários lado a lado.
// Os tempos saem da configuração do serviço (acompanhamento) e os textos, tags e
// fases do GET orq/regua (notas geradas pelo código real do serviço).
//
// Embaixo, "Regras e mensagens": uma linha por regra, com a gaveta de edição para
// quem administra (PUT orq/regua). Na gaveta de uma mensagem, o bloco "No CRM Bwipo e na
// Meta": status da automação e do modelo, usar um modelo aprovado, criar modelo novo
// (vai para a aprovação da Meta), criar/atualizar a automação no CRM Bwipo (sempre
// desligada) e ligar/desligar, tudo com confirmação (POST orq/regua/...).
//
// A página principal (inscricao_automatica.js) registra este painel em PAINEIS e
// chama window.insaRegua.ligar({ chamar, confirmar, ehAdmin, erroDe }) uma vez.
// ---------------------------------------------------------------------------
(function () {
    'use strict';

    const $ = (id) => document.getElementById(id);
    function h(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }
    const pill = (tom, texto) => `<span class="insa-pill t-${h(tom || 'neutro')}">${h(texto)}</span>`;
    const ic = (nome, classe = '') => `<span class="material-symbols-outlined${classe ? ` ${classe}` : ''}" aria-hidden="true">${nome}</span>`;
    const semMovimento = () => window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    let chamar = async () => ({ ok: false, erro: 'painel não ligado' });
    let confirmar = null;
    let ehAdmin = () => false;
    let erroDe = (r) => r.erro || `Erro HTTP ${r.http}`;

    const ESTADO = {
        ligada: { tom: 'ok', rotulo: 'Ligada' },
        desligada: { tom: 'atencao', rotulo: 'Desligada' },
        falta: { tom: 'erro', rotulo: 'Falta' },
        'sem leitura': { tom: 'neutro', rotulo: 'Sem leitura' },
        informativo: { tom: 'ativo', rotulo: 'No CRM Bwipo' },
    };
    // de onde vem a tag que dispara cada mensagem (mesma tabela do serviço, regua.js → tagMensagem)
    const TAG_DA_MENSAGEM = {
        prova: ['crm1', 'retorno', 'tagsLink', 'prova'],
        provaRedacao: ['crm1', 'retorno', 'tagsLink', 'provaRedacao'],
        documentos: ['crm1', 'retorno', 'tagsLink', 'documentos'],
        pagamento: ['crm1', 'retorno', 'tagsLink', 'pagamento'],
        enem: ['crm1', 'retorno', 'tagsForma', 'enem'],
        enemSemNota: ['crm1', 'retorno', 'tagsForma', 'enemSemNota'],
        naoAbriu: ['acompanhamento', 'tags', 'naoAbriu'],
        aprovado: ['acompanhamento', 'tags', 'aprovado'],
        reprovado: ['acompanhamento', 'tags', 'reprovado'],
    };
    const NOME_MENSAGEM = { prova: 'Link da prova', provaRedacao: 'Link da redação', documentos: 'Pedido de documentos', pagamento: 'Link de pagamento', enem: 'Confirmação do ENEM', enemSemNota: 'Confirmação do ENEM sem nota', naoAbriu: 'Lembrete da prova', aprovado: 'Aviso de aprovado', reprovado: 'Aviso de reprovado' };
    const DESFECHO_DO_EVENTO = { 'resultado.inscrito': 'inscrito', 'resultado.pendencia': 'pendencia', 'resultado.manual': 'manual', 'resultado.desligada': 'manual', 'resultado.revisao': 'revisao' };
    const DURACAO_PROVA_MIN = 60; // as duas provas dão 60 min (texto dos modelos)
    const JANELA_DIAS = 14; // acompanhamento.janelaDias (padrão do serviço)
    const ICONE_FAIXA = { aluno: 'smartphone', crm: 'view_kanban', servico: 'settings' };
    const NOME_FAIXA = { aluno: 'Aluno', crm: 'Card no CRM Bwipo', servico: 'Serviço' };
    const OPCOES = {
        inscricao: [['ok', 'Deu certo'], ['recusou', 'Loja recusou'], ['falhou', 'Falha técnica'], ['dados', 'Dados faltando'], ['jaInscrito', 'Já inscrito']],
        abre: [['30', '30 min'], ['60', '1 h'], ['360', '6 h'], ['2880', '2 dias'], ['nunca', 'Nunca abre']],
        resultado: [['aprovado', 'Aprovado'], ['reprovado', 'Reprovado']],
    };
    const ROTULO_ABRE = { 30: 'abre em 30 min', 60: 'abre em 1 h', 360: 'abre em 6 h', 2880: 'abre em 2 dias', nunca: 'nunca abre' };

    const st = {
        regua: null,
        carregando: false,
        comparar: false,
        ops: [{ forma: '', inscricao: 'ok', abre: '60', resultado: 'aprovado' }],
        cenarios: [], // [{ op, momentos }]
        tVis: Infinity, // momentos com t <= tVis aparecem (Infinity = tudo)
        timer: null,
        sel: null, // { c, m, f, k }
        edicao: null,
        modelos: { lista: null, carregando: false, erro: '' }, // modelos da Meta (lidos ao abrir a gaveta de uma mensagem)
        modeloNovo: false,
    };

    // ── utilidades ──────────────────────────────────────────────────────────
    function tempo(min) {
        const m = Math.max(0, Math.round(min));
        if (m < 60) return `${m} min`;
        const d = Math.floor(m / 1440);
        const hh = Math.floor((m % 1440) / 60);
        const mm = m % 60;
        if (d) return [`${d} d`, hh ? `${hh} h` : '', mm ? `${mm} min` : ''].filter(Boolean).join(' ');
        return mm ? `${hh} h ${mm} min` : `${hh} h`;
    }
    const ler = (obj, caminho) => caminho.reduce((o, k) => (o == null ? undefined : o[k]), obj);
    function gravar(obj, caminho, valor) {
        let o = obj;
        caminho.slice(0, -1).forEach((k) => { o = o[k] = o[k] && typeof o[k] === 'object' ? o[k] : {}; });
        o[caminho[caminho.length - 1]] = valor;
    }
    const eventos = () => (st.regua ? st.regua.fases.flatMap((f) => f.eventos) : []);
    const evento = (id) => eventos().find((e) => e.id === id) || null;
    const formaDe = (chave) => (st.regua && st.regua.formas.find((f) => f.chave === chave)) || null;
    const nomeFase = (f) => (f ? f.nome || `fase ${String(f.id).slice(-6)}` : null);
    const acomp = () => (st.regua && st.regua.editavel && st.regua.editavel.acompanhamento) || {};
    const temProva = (op) => { const f = formaDe(op.forma); return !!(f && f.linkTipo === 'prova'); };
    function servicoDe(ev, forma) {
        if (!ev) return null;
        if (ev.porForma && forma && ev.porForma[forma]) return ev.porForma[forma];
        return ev.servico;
    }

    // ── carga ───────────────────────────────────────────────────────────────
    async function carregar({ renovar = false } = {}) {
        if (st.carregando) return;
        st.carregando = true;
        const status = $('insa-rg-status');
        const avisar = (t, tom) => { if (status) { status.textContent = t; status.className = `insa-status t-${tom}`; } };
        avisar(renovar ? 'Relendo o crm1…' : '', 'info');
        try {
            const r = await chamar(renovar ? 'orq/regua?renovar=1' : 'orq/regua');
            if (!r.ok) return avisar(r.http === 404 ? 'O serviço de inscrição ainda não tem a régua (atualize o serviço).' : erroDe(r), 'erro');
            st.regua = r.regua;
            const primeira = st.regua.formas[0] ? st.regua.formas[0].chave : '';
            st.ops.forEach((op) => { if (!formaDe(op.forma)) op.forma = primeira; });
            avisar(renovar ? 'CRM Bwipo relido.' : '', 'ok');
            desenharTudo();
        } finally {
            st.carregando = false;
        }
    }
    function desenharTudo() {
        desenharTopo();
        desenharOpcoes();
        simular();
        desenharRegras();
    }
    function desenharTopo() {
        const r = st.regua;
        const c = r.crm1 || {};
        const p = $('insa-rg-crm1');
        if (!p) return;
        p.className = `insa-pill t-${c.ok ? 'ok' : 'atencao'}`;
        p.textContent = c.ok ? 'CRM Bwipo lido' : 'CRM Bwipo sem leitura';
        p.title = c.ok ? `Lido em ${new Date(r.geradoEm).toLocaleString('pt-BR')}` : c.motivo || '';
    }

    // ── "e se…" ─────────────────────────────────────────────────────────────
    function chips(c, grupo, lista) {
        const op = st.ops[c];
        return `<div class="rg-chips" role="group">${lista.map(([v, t]) => `<button type="button" class="rg-chip" data-rg-op="${grupo}" data-c="${c}" data-valor="${h(v)}" aria-pressed="${String(op[grupo] === v)}">${h(t)}</button>`).join('')}</div>`;
    }
    function linhasOpcoes(c) {
        const op = st.ops[c];
        const linhas = [
            ['Forma de ingresso', chips(c, 'forma', st.regua.formas.map((f) => [f.chave, f.nome.replace('Vestibular ', '')]))],
            ['A inscrição', chips(c, 'inscricao', OPCOES.inscricao)],
        ];
        if (temProva(op) && op.inscricao === 'ok') {
            linhas.push(['O aluno abre a prova', chips(c, 'abre', OPCOES.abre)]);
            if (op.abre !== 'nunca') linhas.push(['Resultado', chips(c, 'resultado', OPCOES.resultado)]);
        }
        return linhas.map(([rot, html]) => `<div class="rg-ese-linha"><span>${h(rot)}</span>${html}</div>`).join('');
    }
    function desenharOpcoes() {
        const box = $('insa-rg-ese');
        box.classList.toggle('comparar', st.comparar);
        box.innerHTML = st.comparar
            ? st.ops.map((_, c) => `<div class="rg-ese-bloco"><b>Cenário ${c ? 'B' : 'A'}</b>${linhasOpcoes(c)}</div>`).join('')
            : linhasOpcoes(0);
        const b = $('insa-rg-comparar');
        if (b) {
            b.setAttribute('aria-pressed', String(st.comparar));
            b.innerHTML = st.comparar ? `${ic('close')}Voltar a um cenário` : `${ic('compare_arrows')}Comparar dois cenários`;
        }
    }
    function nomeCenario(op) {
        const f = formaDe(op.forma);
        const partes = [f ? f.nome.replace('Vestibular ', '') : op.forma];
        const insc = OPCOES.inscricao.find(([v]) => v === op.inscricao);
        if (op.inscricao !== 'ok') partes.push(insc ? insc[1].toLowerCase() : op.inscricao);
        else if (temProva(op)) {
            partes.push(ROTULO_ABRE[op.abre] || op.abre);
            if (op.abre !== 'nunca') partes.push(op.resultado);
        }
        return partes.join(' · ');
    }

    // ── simulação ───────────────────────────────────────────────────────────
    function simular() {
        st.cenarios = st.ops.map((op) => ({ op, momentos: montarMomentos(op) }));
        st.tVis = Infinity;
        pararPlay();
        st.sel = null;
        desenharPalco();
    }
    /**
     * Momentos { t, titulo, icone, faixas: { aluno: [ev], crm: [ev], servico: [ev] } } do cenário `op`;
     * ev = { rotulo, icone, tom, det, recebe?, falta?, m? }.
     */
    function montarMomentos(op) {
        const mapa = new Map();
        const marco = (t, titulo, icone) => {
            if (!mapa.has(t)) mapa.set(t, { t, titulo, icone, faixas: { aluno: [], crm: [], servico: [] } });
            return mapa.get(t);
        };
        const add = (t, faixa, e) => marco(t, e.rotulo, e.icone).faixas[faixa].push(e);
        const fim = () => [...mapa.values()].sort((a, b) => a.t - b.t);
        const ac = acomp();
        const forma = formaDe(op.forma) || {};
        const crm = (t, sv, { tom = 'info', titulo } = {}) => {
            if (!sv) return;
            const partes = [];
            if (sv.fase) partes.push(`→ ${nomeFase(sv.fase)}`);
            if (sv.tags && sv.tags.length) partes.push(sv.tags.length === 1 ? `tag ${sv.tags[0]}` : `+${sv.tags.length} tags`);
            if (!partes.length && sv.nota) partes.push('Nota no card');
            if (!partes.length) return;
            add(t, 'crm', { rotulo: partes.join(' · '), icone: sv.fase ? 'move_down' : 'sell', tom, det: { titulo: titulo || 'Card no CRM Bwipo', sv } });
        };
        const msg = (t, chave, ev) => {
            const m = ev && ev.mensagem;
            const nome = NOME_MENSAGEM[chave] || (ev ? ev.titulo : 'Mensagem');
            if (!m || m.estado === 'falta') return add(t, 'aluno', { rotulo: `Não recebe nada (${nome.toLowerCase()})`, icone: 'notifications_off', tom: 'erro', falta: true, m, nome, det: { titulo: nome, m } });
            if (m.estado === 'desligada') return add(t, 'aluno', { rotulo: `${nome}: automação desligada`, icone: 'pause_circle', tom: 'atencao', falta: true, m, nome, det: { titulo: nome, m } });
            // sem ler o CRM Bwipo não dá para confirmar que sai, mas o texto do modelo é conhecido: o celular mostra o balão marcado
            if (m.estado === 'sem leitura') return add(t, 'aluno', { rotulo: `${nome} (não confirmado: CRM Bwipo não lido)`, icone: 'help', tom: 'neutro', incerto: true, m, nome, det: { titulo: nome, m } });
            add(t, 'aluno', { rotulo: `Recebe: ${nome}`, icone: 'chat', tom: 'ok', recebe: true, m, nome, det: { titulo: nome, m } });
        };
        const sv = (t, rotulo, { icone = 'settings', tom = 'neutro', texto = '' } = {}) => add(t, 'servico', { rotulo, icone, tom, det: { titulo: rotulo, texto } });

        marco(0, 'Formulário preenchido', 'edit_note');
        add(0, 'aluno', { rotulo: 'Preenche o formulário', icone: 'edit_note', tom: 'neutro', det: { titulo: 'Formulário de inscrição', texto: 'O atendente manda o formulário pelo WhatsApp (automação de formulário do CRM Bwipo). Com ele preenchido, o card vai para a fase gatilho.' } });
        marco(1, 'Dispara a inscrição', 'bolt');
        crm(1, (evento('entrada.gatilho') || {}).servico, { tom: 'neutro', titulo: 'Card vai para a fase gatilho' });
        sv(1, 'Recebe e põe na fila', { icone: 'inbox', texto: 'A automação do CRM Bwipo chama o serviço (webhook). A inscrição entra na fila e roda uma por vez, no motor HTTP (Playwright de contingência).' });

        const insc = op.inscricao;
        if (insc === 'dados' || insc === 'jaInscrito') {
            const e = evento(insc === 'dados' ? 'naoIniciou.dados' : 'naoIniciou.duplicado');
            const m = marco(1); m.titulo = insc === 'dados' ? 'Não começa: falta dado' : 'Não começa: já inscrito'; m.icone = 'block';
            sv(1, m.titulo, { icone: 'block', tom: 'erro', texto: e ? e.gatilho : '' });
            crm(1, e && e.servico, { tom: 'erro', titulo: e ? e.titulo : 'Devolvido' });
            add(1, 'aluno', { rotulo: 'Nada (o atendente corrige)', icone: 'support_agent', tom: 'neutro', det: { titulo: 'O aluno não recebe nada', texto: 'O card volta com a nota do motivo; alguém corrige e dispara de novo.' } });
            return fim();
        }
        const T = 3; // ~2 min de fila e inscrição
        if (insc !== 'ok') {
            const e = evento(insc === 'recusou' ? 'resultado.pendencia' : 'resultado.manual');
            marco(T, insc === 'recusou' ? 'Loja recusou' : 'Falha técnica', 'error');
            sv(T, insc === 'recusou' ? 'Loja recusa a inscrição' : 'Os dois motores falham', { icone: 'error', tom: 'erro', texto: e ? e.gatilho : '' });
            crm(T, e && e.servico, { tom: 'erro', titulo: e ? e.titulo : 'Devolvido' });
            add(T, 'aluno', { rotulo: 'Nada (o atendente assume)', icone: 'support_agent', tom: 'neutro', det: { titulo: 'O aluno não recebe nada', texto: 'A inscrição fica para o processo manual; a nota no card traz o log do erro.' } });
            return fim();
        }
        marco(T, 'Inscrito', 'task_alt');
        sv(T, 'Inscreve na loja e confere o SIAA', { icone: 'task_alt', tom: 'ok', texto: 'Pedido criado na loja com o nº de inscrição do SIAA conferido.' });
        crm(T, servicoDe(evento('resultado.inscrito'), op.forma), { tom: 'ok', titulo: 'Inscrito' });
        if (forma.mensagem) {
            const e = evento(`link.${forma.mensagem}`);
            msg(T + ((e && e.mensagem && e.mensagem.atrasoMin) || 0), forma.mensagem, e);
        }
        if (!temProva(op)) return fim();

        const lembreteMin = (Number(ac.naoAbriuHoras) || 0) * 60;
        const abre = op.abre === 'nunca' ? null : Number(op.abre);
        if (lembreteMin > 0 && (abre == null || abre >= lembreteMin)) {
            const t = T + lembreteMin;
            marco(t, `${ac.naoAbriuHoras} h sem abrir`, 'schedule');
            sv(t, 'Vê que o link não foi aberto', { icone: 'schedule', tom: 'atencao', texto: 'O acompanhamento da prova vê que o link não foi aberto no prazo do lembrete.' });
            crm(t, (evento('prova.naoAbriu') || {}).servico, { tom: 'atencao', titulo: 'Não abriu a prova' });
            msg(t, 'naoAbriu', evento('prova.naoAbriu'));
        }
        if (abre == null) {
            const t = T + JANELA_DIAS * 1440;
            marco(t, 'Para de acompanhar', 'stop_circle');
            sv(t, `Para de consultar (${JANELA_DIAS} dias)`, { icone: 'stop_circle', texto: 'Sem prova feita no período, o serviço deixa de consultar a loja.' });
            return fim();
        }
        const tA = T + abre;
        const rapido = Number(ac.intervaloRapidoMin) || Number(ac.intervaloMin) || 15;
        marco(tA, 'Abre a prova', 'touch_app');
        add(tA, 'aluno', { rotulo: 'Abre o link da prova', icone: 'touch_app', tom: 'info', det: { titulo: 'Abre o link da prova', texto: `Tem ${DURACAO_PROVA_MIN} min para terminar.` } });
        crm(tA, (evento('prova.abriu') || {}).servico, { tom: 'info', titulo: 'Abriu a prova' });
        sv(tA, `Passa a consultar a cada ${rapido} min`, { icone: 'manage_search', tom: 'info', texto: `Quem abriu o link entra na rodada rápida por até ${ac.rapidoAteHoras || 6} h (uma consulta para todos os alunos).` });
        const tF = tA + DURACAO_PROVA_MIN;
        marco(tF, 'Termina a prova', 'flag');
        add(tF, 'aluno', { rotulo: 'Envia a prova', icone: 'flag', tom: 'info', det: { titulo: 'Termina a prova', texto: 'A loja muda o status 1 a 2 min depois.' } });
        const tR = tF + 2 + rapido;
        const res = op.resultado;
        const er = evento(`prova.${res}`);
        marco(tR, res === 'aprovado' ? 'Aprovado' : 'Reprovado', res === 'aprovado' ? 'verified' : 'cancel');
        sv(tR, `Lê o resultado na loja`, { icone: res === 'aprovado' ? 'verified' : 'cancel', tom: res === 'aprovado' ? 'ok' : 'atencao', texto: `Até ${2 + rapido} min depois que o aluno termina.` });
        crm(tR, er && er.servico, { tom: res === 'aprovado' ? 'ok' : 'atencao', titulo: er ? er.titulo : res });
        msg(tR, res, er);
        if (op.forma === 'redacao' && Number(ac.redacaoRecheckDias) > 0) {
            const t = tR + ac.redacaoRecheckDias * 1440;
            marco(t, 'Fim da reconsulta', 'history');
            sv(t, `Deixa de reconsultar (${ac.redacaoRecheckDias} dias)`, { icone: 'history', texto: 'A Redação é corrigida por pessoa e a nota pode mudar; até aqui, se mudar, o card recebe o novo resultado.' });
        }
        return fim();
    }

    // ── desenho: trilha(s), celular e detalhe ───────────────────────────────
    function tomDoMomento(m) {
        if (m.faixas.aluno.some((e) => e.falta && e.tom === 'erro')) return 'erro';
        if ([...m.faixas.servico, ...m.faixas.crm].some((e) => e.tom === 'erro')) return 'erro';
        if (m.faixas.aluno.some((e) => e.falta)) return 'atencao';
        if (m.faixas.aluno.some((e) => e.recebe)) return 'ok';
        return '';
    }
    function trilhaHtml(c) {
        const { op, momentos } = st.cenarios[c];
        const vistos = momentos.filter((m) => m.t <= st.tVis);
        const ultimo = vistos[vistos.length - 1];
        let html = `<div class="rg-trilha-cab">${st.comparar ? `<b class="rg-nome">Cenário ${c ? 'B' : 'A'} · ${h(nomeCenario(op))}</b>` : ''}${vereditoHtml(c)}</div><div class="rg-trilha">`;
        momentos.forEach((m, i) => {
            const futuro = m.t > st.tVis ? ' futuro' : '';
            const agora = st.tVis !== Infinity && m === ultimo ? ' agora' : '';
            if (i) {
                const espera = m.t - momentos[i - 1].t;
                if (espera >= 30) html += `<div class="rg-espera${futuro}"><span>${ic('hourglass_top')}${h(tempo(espera))} de espera</span></div>`;
            }
            const itens = ['aluno', 'crm', 'servico'].flatMap((f) => m.faixas[f].map((e, k) => {
                const sel = st.sel && st.sel.c === c && st.sel.m === i && st.sel.f === f && st.sel.k === k;
                return `<button type="button" class="rg-ev t-${e.tom}" data-rg="ver" data-c="${c}" data-m="${i}" data-f="${f}" data-k="${k}" aria-pressed="${String(!!sel)}" title="${h(NOME_FAIXA[f])}"${futuro ? ' tabindex="-1"' : ''}>${ic(ICONE_FAIXA[f], 'rg-faixa-ic')}<span>${h(e.rotulo)}</span></button>`;
            }));
            html += `<div class="rg-parada${futuro}${agora}">
                <div class="rg-t"><b>${i ? `+${h(tempo(m.t))}` : 'Início'}</b></div>
                <div><div class="rg-no t-${tomDoMomento(m)}">${ic(m.icone)}</div></div>
                <div class="rg-corpo"><h5>${h(m.titulo)}</h5><div class="rg-itens">${itens.join('')}</div>${st.sel && st.sel.c === c && st.sel.m === i ? `<div class="rg-detalhe mt-3">${detalheHtml()}</div>` : ''}</div>
            </div>`;
        });
        return `${html}</div>`;
    }
    function vereditoHtml(c) {
        const { momentos } = st.cenarios[c];
        const doAluno = momentos.filter((m) => m.t <= st.tVis).flatMap((m) => m.faixas.aluno);
        const recebe = doAluno.filter((e) => e.recebe).length;
        const incertos = doAluno.filter((e) => e.incerto).length;
        const faltas = doAluno.filter((e) => e.falta).map((e) => e.nome);
        const fim = momentos.length ? momentos[momentos.length - 1].t : 0;
        return `<div class="rg-veredito">
            <span>${ic('smartphone')} Recebe <b>${recebe}</b> mensage${recebe === 1 ? 'm' : 'ns'}</span>
            ${incertos ? `<span class="insa-muted">${ic('help')} + ${incertos} sem confirmar (CRM Bwipo não lido)</span>` : ''}
            ${faltas.length ? `<span class="rg-falha">${ic('warning')} Sem mensagem: ${h(faltas.join(', '))}</span>` : ''}
            <span class="insa-muted">${ic('schedule')} ${h(tempo(fim))} do formulário ao fim</span>
        </div>`;
    }
    function balaoHtml(m, hora, aviso) {
        return `<div class="rg-balao${aviso ? ' incerto' : ''}">${aviso ? `<span class="aviso">${ic('help')} ${h(aviso)}</span>` : ''}${m.cabecalho ? `<b class="cab">${h(m.cabecalho)}</b>` : ''}<div class="txt">${h(m.previa || '(texto do modelo não guardado no serviço)')}</div>${hora ? `<span class="meta">${h(hora)}</span>` : ''}${m.botaoTexto || m.botao ? `<span class="bt">↗ ${h(m.botaoTexto || 'Abrir link')}</span>` : ''}</div>`;
    }
    function celularHtml() {
        const { momentos } = st.cenarios[0];
        const vistos = momentos.filter((m) => m.t <= st.tVis);
        const agora = vistos.length ? vistos[vistos.length - 1].t : 0;
        const msgs = vistos.flatMap((m) => m.faixas.aluno.filter((e) => e.m || e.falta).map((e) => ({ e, t: m.t })));
        const corpo = msgs.length
            ? msgs.map(({ e, t }) => {
                const hora = `+${tempo(t)}`;
                if (e.recebe) return balaoHtml(e.m, hora);
                if (e.incerto && e.m.previa) return balaoHtml(e.m, hora, 'Não confirmado: o painel não leu o CRM Bwipo');
                if (e.tom === 'erro') return `<div class="rg-aviso-cel t-erro">${h(`${hora} · ${e.nome}: nenhuma mensagem configurada`)}</div>`;
                if (e.tom === 'atencao') return `<div class="rg-aviso-cel t-atencao">${h(`${hora} · ${e.nome}: automação desligada, não chega`)}</div>`;
                return `<div class="rg-aviso-cel t-neutro">${h(`${hora} · ${e.nome}: CRM Bwipo não lido`)}</div>`;
            }).join('')
            : '<p class="rg-cel-vazio">As mensagens que o aluno recebe aparecem aqui.</p>';
        return `<div class="rg-cel" role="region" aria-label="WhatsApp do aluno"><div class="rg-cel-tela">
            <div class="rg-cel-topo"><span>${ic('account_circle')} Cruzeiro do Sul EAD</span><small>${st.tVis === Infinity ? 'tudo' : `+${h(tempo(agora))}`}</small></div>
            <div class="rg-cel-msgs" id="insa-rg-cel">${corpo}</div>
        </div></div>`;
    }
    function desenharPalco() {
        const palco = $('insa-rg-palco');
        palco.classList.toggle('comparar', st.comparar);
        palco.innerHTML = st.comparar
            ? st.cenarios.map((_, c) => `<div>${trilhaHtml(c)}</div>`).join('')
            : `<div>${trilhaHtml(0)}</div><div>${celularHtml()}</div>`;
        const cel = $('insa-rg-cel');
        if (cel) cel.scrollTop = cel.scrollHeight;
        botaoPlay();
        if (st.tVis !== Infinity) {
            const agora = palco.querySelector('.rg-parada.agora');
            if (agora) agora.scrollIntoView({ block: 'nearest', behavior: semMovimento() ? 'auto' : 'smooth' });
        }
    }
    /** Detalhe do item aberto (nota, tags, mensagem), mostrado logo abaixo da parada clicada. */
    function detalheHtml() {
        let e = null;
        if (st.sel) {
            const cen = st.cenarios[st.sel.c];
            const m = cen && cen.momentos[st.sel.m];
            e = m && m.faixas[st.sel.f][st.sel.k];
        }
        if (!e) return '';
        const d = e.det || {};
        const s = d.sv;
        let esq = `<h4>${ic(ICONE_FAIXA[st.sel.f])} ${h(d.titulo)}</h4>`;
        if (d.texto) esq += `<p>${h(d.texto)}</p>`;
        if (s) {
            esq += `<p class="rg-rotulo">Fase</p><p>${h(s.fase ? nomeFase(s.fase) : 'não muda')}</p>`;
            if (s.tags && s.tags.length) esq += `<p class="rg-rotulo">Tags</p><div class="rg-tags">${s.tags.map((t) => `<span class="rg-tag">${h(t)}</span>`).join('')}</div>`;
            if (s.situacao) esq += `<p class="rg-rotulo">Campo Situação</p><p>${h(s.situacao)}</p>`;
            if (s.nota) esq += `<p class="rg-rotulo">Nota no card</p><div class="rg-nota">${h(s.nota)}</div>`;
        }
        let dir = '';
        if ('m' in d) {
            const m = d.m;
            const est = ESTADO[(m && m.estado) || 'falta'] || ESTADO.falta;
            esq += `<p class="rg-rotulo">No CRM Bwipo</p><p>${pill(est.tom, est.rotulo)} ${h(m && m.modelo ? `modelo ${m.modelo}` : 'sem modelo')}${m && m.automacao && m.automacao.nome ? ` · ${h(m.automacao.nome)}` : ''}</p>${m && m.motivo ? `<p>${h(m.motivo)}</p>` : ''}${m && m.tag ? `<p>Dispara com a tag <b>${h(m.tag)}</b>.</p>` : ''}`;
            dir = `<div><p class="rg-rotulo" style="margin-top:0">Texto da mensagem</p><div class="rg-wa">${m && m.previa ? balaoHtml(m) : '<div class="rg-wa-vazio">Nenhuma mensagem configurada aqui.</div>'}</div></div>`;
        }
        return `<div>${esq}</div>${dir}`;
    }

    // ── "ver acontecendo": revela por tempo (os dois cenários juntos) ──────
    const tempos = () => [...new Set(st.cenarios.flatMap((c) => c.momentos.map((m) => m.t)))].sort((a, b) => a - b);
    function pararPlay() {
        clearInterval(st.timer);
        st.timer = null;
        botaoPlay();
    }
    function botaoPlay() {
        const b = $('insa-rg-play');
        if (!b) return;
        b.innerHTML = st.timer ? `${ic('pause')}Pausar` : `${ic('play_arrow')}Ver acontecendo`;
    }
    function avancar() {
        const ts = tempos();
        const prox = st.tVis === Infinity ? undefined : ts.find((t) => t > st.tVis);
        st.tVis = prox === undefined ? ts[0] : prox;
        st.sel = null;
        desenharPalco();
        if (st.tVis >= ts[ts.length - 1]) pararPlay();
    }
    function play() {
        if (st.timer) return pararPlay();
        st.tVis = Infinity;
        avancar();
        st.timer = setInterval(avancar, 1600);
        botaoPlay();
    }

    // ── regras e mensagens (tabela + edição) ────────────────────────────────
    function desenharRegras() {
        const r = st.regua;
        const s = r.resumo || {};
        $('insa-rg-resumo').textContent = `Mensagens: ${s.ligada || 0} ligada(s) · ${s.desligada || 0} desligada(s) · ${s.falta || 0} faltando${s['sem leitura'] ? ` · ${s['sem leitura']} sem leitura` : ''}`;
        const linhas = eventos().filter((e) => e.servico || (e.mensagem && e.mensagem.chave)).filter((e) => e.id !== 'inscricao.fila').map((e) => {
            const sv = servicoDe(e, st.ops[0].forma);
            const crm = sv ? [sv.fase ? `→ ${h(nomeFase(sv.fase))}` : '', sv.tags && sv.tags.length ? `<div class="rg-tags">${sv.tags.map((t) => `<span class="rg-tag">${h(t)}</span>`).join('')}</div>` : ''].filter(Boolean).join('') : '';
            const m = e.mensagem && e.mensagem.chave ? e.mensagem : null;
            const est = m ? ESTADO[m.estado] || ESTADO['sem leitura'] : null;
            const msgTd = m ? `${pill(est.tom, est.rotulo)}<small>${h(NOME_MENSAGEM[m.chave] || m.chave)}${m.modelo ? ` · ${h(m.modelo)}` : ''}</small>` : '<span class="insa-muted">—</span>';
            const editar = ehAdmin() && camposDoEvento(e).length ? `<button type="button" class="btn-secondary insa-btn mini" data-rg="editar" data-evento="${h(e.id)}">Editar</button>` : '';
            return `<tr><td><b>${h(e.titulo)}</b><small>${h(e.quando)}</small></td><td>${crm || '<span class="insa-muted">não muda</span>'}</td><td>${msgTd}</td><td class="acoes">${editar}</td></tr>`;
        });
        $('insa-rg-regras').innerHTML = `<table class="insa-table"><thead><tr><th>Quando</th><th>No card do CRM Bwipo</th><th>Mensagem ao aluno</th><th></th></tr></thead><tbody>${linhas.join('')}</tbody></table>`;
    }
    /** Campos editáveis do evento: { rotulo, caminho (em `editavel`), tipo, ajuda, max, min }. */
    function camposDoEvento(ev) {
        if (!ev) return [];
        const c = [];
        const m = ev.mensagem && ev.mensagem.chave ? ev.mensagem.chave : null;
        const d = DESFECHO_DO_EVENTO[ev.id];
        if (ev.id === 'entrada.gatilho') c.push({ rotulo: 'Fase gatilho no CRM Bwipo', caminho: ['crm1', 'retorno', 'etapaGatilho'], tipo: 'fase', ajuda: 'O card que entra nesta fase dispara a inscrição (automação do CRM Bwipo → webhook).' });
        if (d) {
            c.push({ rotulo: `Tag${d === 'inscrito' ? ' do inscrito' : ' da falha'}`, caminho: ['crm1', 'retorno', 'tags', d], tipo: 'texto', max: 60 });
            c.push({ rotulo: 'Mover para a fase', caminho: ['crm1', 'retorno', 'etapas', d], tipo: 'fase', ajuda: 'Vazio: o card fica onde está.' });
        }
        if (ev.id === 'resultado.inscrito' && st.ops[0].forma) c.push({ rotulo: `Tag da forma (${(formaDe(st.ops[0].forma) || {}).nome || st.ops[0].forma})`, caminho: ['crm1', 'retorno', 'tagsForma', st.ops[0].forma], tipo: 'texto', max: 60 });
        if (ev.id.startsWith('naoIniciou.')) {
            c.push({ rotulo: 'Tag quando não inicia', caminho: ['crm1', 'retorno', 'tags', 'naoIniciou'], tipo: 'texto', max: 60 });
            c.push({ rotulo: 'Devolver para a fase', caminho: ['crm1', 'retorno', 'etapas', 'naoIniciou'], tipo: 'fase', ajuda: 'Vale para dados faltando e fila cheia.' });
        }
        if (ev.id === 'prova.abriu') c.push({ rotulo: 'Tag no 1º clique', caminho: ['acompanhamento', 'tags', 'abriu'], tipo: 'texto', max: 60 });
        if (ev.id === 'prova.naoAbriu') c.push({ rotulo: 'Lembrete depois de', caminho: ['acompanhamento', 'naoAbriuHoras'], tipo: 'numero', min: 0, max: 720, ajuda: 'Horas sem abrir o link. 0 = sem lembrete.' });
        if (ev.id === 'prova.aprovado' || ev.id === 'prova.reprovado') c.push({ rotulo: 'Mover para a fase', caminho: ['acompanhamento', 'etapas', ev.id.split('.')[1]], tipo: 'fase', ajuda: 'Vazio: o card fica onde está.' });
        if (m) {
            if (TAG_DA_MENSAGEM[m]) c.push({ rotulo: 'Tag que dispara a mensagem', caminho: TAG_DA_MENSAGEM[m], tipo: 'texto', max: 60, secao: 'Mensagem ao aluno' });
            const base = ['regua', 'mensagens', m];
            c.push({ rotulo: 'Automação no CRM Bwipo', caminho: [...base, 'automacaoId'], tipo: 'automacao', max: 64, ajuda: 'A automação "tag → template do WhatsApp" que envia esta mensagem. Vazio: o botão abaixo cria uma, desligada.' });
            c.push({ rotulo: 'Canal do WhatsApp (id no CRM Bwipo)', caminho: ['regua', 'canalId'], tipo: 'texto', max: 64, ajuda: 'Das automações e modelos criados aqui. Vazio: todos os canais, como a "Prova liberada". Vale para todas as mensagens.' });
            c.push({ rotulo: 'Modelo da Meta', caminho: [...base, 'modelo'], tipo: 'texto', max: 512, ajuda: 'Nome do template aprovado (minúsculas, números e _).' });
            c.push({ rotulo: 'Cabeçalho', caminho: [...base, 'cabecalho'], tipo: 'texto', max: 60 });
            c.push({ rotulo: 'Texto (prévia)', caminho: [...base, 'previa'], tipo: 'area', max: 1024, ajuda: 'Cópia do texto do modelo para a simulação; não muda o template na Meta.' });
            c.push({ rotulo: 'Variáveis no envio', caminho: [...base, 'variaveis'], tipo: 'lista', max: 10, ajuda: 'Uma por linha, na ordem {{1}}, {{2}}… do texto. Ex.: {{contact.name | first}}' });
            c.push({ rotulo: 'Texto do botão', caminho: [...base, 'botaoTexto'], tipo: 'texto', max: 25 });
            c.push({ rotulo: 'Variável do botão', caminho: [...base, 'botao'], tipo: 'texto', max: 200, ajuda: 'Ex.: {{dealCustomFields.codigodolinkdaprova}}' });
            c.push({ rotulo: 'Atraso', caminho: [...base, 'atrasoMin'], tipo: 'numero', min: 0, max: 10080, ajuda: 'Minutos depois do gatilho (só para a simulação, por enquanto).' });
        }
        return c;
    }
    function campoHtml(c, i) {
        const v = ler(st.regua.editavel, c.caminho);
        const id = `insa-rg-c${i}`;
        const dc = h(c.caminho.join('.'));
        const titulo = c.secao ? `<h5>${h(c.secao)}</h5>` : '';
        let input;
        if (c.tipo === 'fase') {
            const fases = st.regua.fasesCrm1 || [];
            if (fases.length) {
                const funis = [...new Set(fases.map((f) => f.funil || ''))];
                const opts = funis.map((fu) => {
                    const itens = fases.filter((f) => (f.funil || '') === fu).map((f) => `<option value="${h(f.id)}"${f.id === v ? ' selected' : ''}>${h(f.nome)}</option>`).join('');
                    return fu ? `<optgroup label="${h(fu)}">${itens}</optgroup>` : itens;
                }).join('');
                const desconhecida = v && !fases.some((f) => f.id === v) ? `<option value="${h(v)}" selected>${h(`id ${v} (não achei no CRM Bwipo)`)}</option>` : '';
                input = `<select id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm"><option value="">— não muda —</option>${desconhecida}${opts}</select>`;
            } else input = `<input id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm" value="${h(v || '')}" maxlength="64" placeholder="id da fase no CRM Bwipo">`;
        } else if (c.tipo === 'automacao' && Array.isArray(st.regua.automacoesCrm1)) {
            const lista = st.regua.automacoesCrm1;
            const perdida = v && !lista.some((a) => a.id === v) ? `<option value="${h(v)}" selected>${h(`Não encontrada no CRM Bwipo (id ${v})`)}</option>` : '';
            const opts = lista.map((a) => `<option value="${h(a.id)}"${a.id === v ? ' selected' : ''}>${h(`${a.nome}${a.ativa ? ' · ligada' : ' · desligada'}`)}</option>`).join('');
            input = `<select id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm"><option value="">— nenhuma —</option>${perdida}${opts}</select>`;
        } else if (c.tipo === 'lista') input = `<textarea id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm rg-lista" rows="3">${h((v || []).join('\n'))}</textarea>`;
        else if (c.tipo === 'area') input = `<textarea id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm" maxlength="${c.max}">${h(v || '')}</textarea>`;
        else if (c.tipo === 'numero') input = `<input id="${id}" data-caminho="${dc}" type="number" inputmode="numeric" class="input-glass px-3 py-2 text-sm" value="${h(v ?? 0)}" min="${c.min}" max="${c.max}">`;
        else input = `<input id="${id}" data-caminho="${dc}" class="input-glass px-3 py-2 text-sm" value="${h(v || '')}" maxlength="${c.max || 200}" autocomplete="off">`;
        return `${titulo}<label for="${id}"><span>${h(c.rotulo)}</span>${input}${c.ajuda ? `<small>${h(c.ajuda)}</small>` : ''}</label>`;
    }
    function formularioHtml(campos, ev) {
        const crm1 = ev.mensagem && ev.mensagem.chave ? '<div id="insa-rg-dlg-crm1" class="rg-crm1"></div><div id="insa-rg-dlg-mnovo"></div>' : '';
        return crm1 + campos.map(campoHtml).join('');
    }
    function abrirEdicao(id) {
        const ev = evento(id);
        const campos = camposDoEvento(ev);
        if (!ehAdmin() || !campos.length) return;
        st.edicao = { ev, campos };
        $('insa-rg-dlg-titulo').textContent = `Editar · ${ev.titulo}`;
        $('insa-rg-dlg-sub').textContent = `${ev.quando} · gatilho: ${ev.gatilho}`;
        $('insa-rg-dlg-status').textContent = '';
        st.modeloNovo = false;
        $('insa-rg-dlg-form').innerHTML = formularioHtml(campos, ev);
        desenharCrm1();
        if (chaveDaEdicao()) carregarModelos();
        const dlg = $('insa-rg-dlg');
        if (typeof dlg.showModal === 'function') dlg.showModal();
        else dlg.setAttribute('open', '');
        dlg.scrollTop = 0;
        const primeiro = dlg.querySelector('input, select, textarea');
        if (primeiro) primeiro.focus();
    }
    function patchDaEdicao() {
        const patch = {};
        const mudancas = [];
        st.edicao.campos.forEach((c, i) => {
            const el = $(`insa-rg-c${i}`);
            if (!el) return;
            const antes = ler(st.regua.editavel, c.caminho);
            const valor = c.tipo === 'numero' ? Number(el.value) : c.tipo === 'lista' ? el.value.split('\n').map((x) => x.trim()).filter(Boolean).slice(0, c.max) : el.value.trim();
            if (c.tipo === 'numero' && !Number.isFinite(valor)) return;
            if (c.tipo === 'lista' ? JSON.stringify(antes || []) === JSON.stringify(valor) : (antes ?? (c.tipo === 'numero' ? 0 : '')) === valor) return;
            gravar(patch, c.caminho, valor);
            mudancas.push(c.rotulo);
        });
        return { patch, mudancas };
    }
    function salvarEdicao() {
        if (!st.edicao) return;
        const { patch, mudancas } = patchDaEdicao();
        if (!mudancas.length) { $('insa-rg-dlg-status').textContent = 'Nada mudou.'; return; }
        const salvar = async () => {
            const r = await chamar('orq/regua', { method: 'PUT', corpo: patch });
            if (!r.ok) return erroDe(r);
            st.regua = r.regua;
            const dlg = $('insa-rg-dlg');
            if (dlg.open) dlg.close();
            st.edicao = null;
            desenharTudo();
            const s = $('insa-rg-status');
            if (s) { s.textContent = `Régua salva: ${mudancas.join(', ')}.`; s.className = 'insa-status t-ok'; }
            return null;
        };
        if (!confirmar) return salvar();
        confirmar({
            titulo: 'Salvar a régua?',
            texto: `Muda ${mudancas.join(', ')}. Vale para as próximas inscrições e resultados de prova; tags e fases novas precisam existir no CRM Bwipo com o mesmo nome.`,
            acao: 'Salvar',
            executar: async () => {
                const erro = await salvar();
                if (erro) $('insa-rg-dlg-status').textContent = erro;
                return erro;
            },
        });
    }

    // ── CRM Bwipo e Meta: automação e modelo da mensagem (só admin; tudo com confirmação) ──
    // Travas no serviço (regua-crm1.js): automação nova nasce DESLIGADA e automação ligada não é alterada.
    const STATUS_MODELO = {
        APPROVED: ['ok', 'Aprovado na Meta'],
        PENDING: ['atencao', 'Em análise na Meta'],
        IN_APPEAL: ['atencao', 'Em recurso na Meta'],
        PAUSED: ['atencao', 'Pausado pela Meta'],
        REJECTED: ['erro', 'Recusado pela Meta'],
        DISABLED: ['erro', 'Desativado pela Meta'],
    };
    const dataCurta = (iso) => { const d = new Date(iso); return Number.isNaN(d.getTime()) ? '' : d.toLocaleString('pt-BR', { dateStyle: 'short', timeStyle: 'short' }); };
    const chaveDaEdicao = () => { const e = st.edicao && st.edicao.ev; return e && e.mensagem && e.mensagem.chave ? e.mensagem.chave : null; };
    const vinculo = (chave) => ler(st.regua.editavel, ['regua', 'mensagens', chave]) || {};
    const tagDe = (chave) => (ler(st.regua.editavel, TAG_DA_MENSAGEM[chave]) || '').trim();
    const placeholders = (t) => [...new Set([...String(t || '').matchAll(/\{\{\s*(\d+)\s*\}\}/g)].map((x) => x[1]))].sort((a, b) => a - b);

    async function carregarModelos(forcar) {
        if (st.modelos.carregando || (st.modelos.lista && !forcar)) return;
        st.modelos.carregando = true;
        st.modelos.erro = '';
        desenharCrm1();
        const r = await chamar('orq/regua/modelos');
        st.modelos.carregando = false;
        if (r.ok) st.modelos.lista = r.modelos || [];
        else st.modelos.erro = `Não consegui ler os modelos: ${erroDe(r)}`;
        desenharCrm1();
    }
    function desenharCrm1() {
        const box = $('insa-rg-dlg-crm1');
        const chave = chaveDaEdicao();
        if (!box || !chave) return;
        const ev = evento(st.edicao.ev.id) || st.edicao.ev;
        const m = ev.mensagem;
        const est = ESTADO[m.estado] || ESTADO['sem leitura'];
        const v = vinculo(chave);
        const tag = tagDe(chave);
        const ligada = m.estado === 'ligada';
        const lista = st.modelos.lista || [];
        const atual = lista.find((t) => t.nome === v.modelo);
        let stModelo = '';
        if (!v.modelo) stModelo = pill('erro', 'Sem modelo');
        else if (st.modelos.carregando) stModelo = pill('neutro', 'Lendo a Meta…');
        else if (atual) stModelo = pill(...(STATUS_MODELO[atual.status] || ['neutro', atual.status || '?']));
        else if (st.modelos.lista) stModelo = pill('erro', 'Não achei na Meta');
        const motivo = atual && atual.motivoRecusa ? `<small class="rg-erro">Motivo da recusa: ${h(atual.motivoRecusa)}</small>` : '';
        const aprovados = lista.filter((t) => t.status === 'APPROVED');
        const escolha = aprovados.length
            ? `<label for="insa-rg-m-escolha"><span>Usar um modelo aprovado</span><select id="insa-rg-m-escolha" class="input-glass px-3 py-2 text-sm"><option value="">— escolher —</option>${aprovados.map((t) => `<option value="${h(t.nome)}"${t.nome === v.modelo ? ' selected' : ''}>${h(t.nome)}</option>`).join('')}</select><small>Preenche modelo, cabeçalho, texto e botão abaixo. Depois é só Salvar.</small></label>`
            : '';
        const auto = m.automacao
            ? `${h(m.automacao.nome || '')} · ${m.automacao.ultimoEnvio ? `último envio ${h(dataCurta(m.automacao.ultimoEnvio.executedAt))}` : 'nunca enviou'}`
            : v.automacaoId ? `id ${h(v.automacaoId)}` : 'nenhuma ainda';
        const nVars = placeholders(v.previa).length;
        const faltaVars = nVars !== (v.variaveis || []).length;
        // com vínculo e sem ler o estado no CRM Bwipo não dá para saber se está ligada: não oferece atualizar
        const semLeitura = !!v.automacaoId && m.estado === 'sem leitura';
        const podeSinc = !ligada && !semLeitura && !!v.modelo && !!tag && !faltaVars;
        const porque = ligada ? 'Está ligada: o painel não altera automação ligada. Desligue antes.'
            : semLeitura ? 'Não deu para ler no CRM Bwipo se a automação está ligada. Atualizar fica bloqueado até ler.'
            : !tag ? 'Falta a tag que dispara a mensagem (campo abaixo).'
                : !v.modelo ? 'Falta o modelo da Meta.'
                : faltaVars ? `O texto tem ${nVars} variável(is) e a régua diz o que vai em ${(v.variaveis || []).length}: ajuste "Variáveis no envio" e salve.`
                    : v.automacaoId ? 'Grava tag, modelo e botão na automação. O estado dela não muda.'
                        : 'Cria "tag → modelo → fim" desligada. Nenhum aluno recebe nada até alguém ligar.';
        let estadoBtn = '';
        if (v.automacaoId && m.estado === 'ligada') estadoBtn = '<button type="button" class="btn-secondary insa-btn mini" data-rg="m-estado" data-ativa="0">Desligar</button>';
        else if (v.automacaoId && m.estado === 'desligada') {
            // só liga com o modelo aprovado na Meta (modelo pendente ou recusado não sai)
            const aprovado = atual && atual.status === 'APPROVED';
            estadoBtn = `<button type="button" class="btn-secondary insa-btn mini" data-rg="m-estado" data-ativa="1"${aprovado ? '' : ' disabled title="O modelo precisa estar aprovado na Meta"'}>Ligar…</button>`;
        }
        box.innerHTML = `<h5>No CRM Bwipo e na Meta</h5>
            <div class="rg-crm1-linha"><span>Automação</span><div>${pill(est.tom, est.rotulo)}<small>${auto}</small></div></div>
            <div class="rg-crm1-linha"><span>Modelo</span><div>${v.modelo ? `<code>${h(v.modelo)}</code>` : ''}${stModelo}${motivo}</div></div>
            ${st.modelos.erro ? `<p class="insa-status t-erro">${h(st.modelos.erro)}</p>` : ''}
            ${escolha}
            <div class="rg-crm1-acoes">
                <button type="button" class="btn-secondary insa-btn mini" data-rg="m-novo" aria-expanded="${st.modeloNovo ? 'true' : 'false'}">${st.modeloNovo ? 'Fechar modelo novo' : 'Criar modelo novo'}</button>
                <button type="button" class="btn-secondary insa-btn mini" data-rg="m-sinc"${podeSinc ? '' : ' disabled'}>${v.automacaoId ? 'Atualizar automação no CRM Bwipo' : 'Criar automação (desligada)'}</button>
                ${estadoBtn}
            </div>
            <small>${h(porque)}</small>`;
    }
    /** Formulário do modelo novo, num container à parte (a releitura dos modelos não apaga o que foi digitado). */
    function desenharModeloNovo() {
        const box = $('insa-rg-dlg-mnovo');
        const chave = chaveDaEdicao();
        if (box) box.innerHTML = st.modeloNovo && chave ? formModeloHtml(chave, vinculo(chave)) : '';
    }
    function formModeloHtml(chave, v) {
        const nome = `regua_${chave.toLowerCase()}_v1`;
        const campo = (id, rotulo, html, ajuda) => `<label for="${id}"><span>${h(rotulo)}</span>${html}${ajuda ? `<small>${h(ajuda)}</small>` : ''}</label>`;
        const inp = (id, valor, max, ph) => `<input id="${id}" class="input-glass px-3 py-2 text-sm" value="${h(valor || '')}" maxlength="${max}" autocomplete="off"${ph ? ` placeholder="${h(ph)}"` : ''}>`;
        return `<div class="rg-modelo-novo">
            <h5>Modelo novo para a Meta</h5>
            ${campo('insa-rg-mn-nome', 'Nome do modelo', inp('insa-rg-mn-nome', nome, 512), 'Minúsculas, números e _. Não dá para reaproveitar nome de modelo apagado.')}
            ${campo('insa-rg-mn-cat', 'Categoria', '<select id="insa-rg-mn-cat" class="input-glass px-3 py-2 text-sm"><option value="UTILITY">Utilidade (aviso sobre a inscrição)</option><option value="MARKETING">Marketing</option></select>')}
            ${campo('insa-rg-mn-cab', 'Cabeçalho (opcional)', inp('insa-rg-mn-cab', v.cabecalho, 60))}
            ${campo('insa-rg-mn-corpo', 'Texto', `<textarea id="insa-rg-mn-corpo" class="input-glass px-3 py-2 text-sm" maxlength="1024">${h(v.previa || '')}</textarea>`, 'Use {{1}}, {{2}}… para o que muda por aluno, sempre com texto em volta.')}
            <div id="insa-rg-mn-vars">${varsHtml(v.previa, v.variaveis)}</div>
            ${campo('insa-rg-mn-rodape', 'Rodapé (opcional)', inp('insa-rg-mn-rodape', '', 60))}
            ${campo('insa-rg-mn-btexto', 'Botão com link: texto (opcional)', inp('insa-rg-mn-btexto', v.botaoTexto, 25))}
            ${campo('insa-rg-mn-burl', 'Link do botão', inp('insa-rg-mn-burl', '', 2000, 'https://…/{{1}}'), 'Para mudar por aluno, termine o link com {{1}}.')}
            ${campo('insa-rg-mn-bex', 'Link de exemplo (com {{1}})', inp('insa-rg-mn-bex', '', 2000, 'https://…/abc123'))}
            ${campo('insa-rg-mn-bparam', 'No envio, o {{1}} do link vira', inp('insa-rg-mn-bparam', v.botao, 200, '{{dealCustomFields.codigodolinkdaprova}}'))}
            <div class="rg-crm1-acoes"><button type="button" class="btn-primary insa-btn mini" data-rg="m-enviar">Enviar para a Meta…</button></div>
        </div>`;
    }
    function varsHtml(corpo, envio, antes) {
        const ks = placeholders(corpo);
        if (!ks.length) return '';
        return ks.map((k, i) => {
            const ex = antes && antes.ex[k] != null ? antes.ex[k] : '';
            const va = antes && antes.va[k] != null ? antes.va[k] : (envio && envio[i]) || '';
            return `<div class="rg-var"><b>{{${h(k)}}}</b>
                <input id="insa-rg-mn-ex-${h(k)}" class="input-glass px-3 py-2 text-sm" value="${h(ex)}" maxlength="200" placeholder="exemplo para a Meta (ex.: Ana)" aria-label="Exemplo de {{${h(k)}}} para a Meta">
                <input id="insa-rg-mn-va-${h(k)}" class="input-glass px-3 py-2 text-sm" value="${h(va)}" maxlength="200" placeholder="no envio (ex.: {{contact.name | first}})" aria-label="O que vai em {{${h(k)}}} no envio"></div>`;
        }).join('');
    }
    function redesenharVars() {
        const box = $('insa-rg-mn-vars');
        if (!box) return;
        const antes = { ex: {}, va: {} };
        box.querySelectorAll('input').forEach((el) => {
            const mt = el.id.match(/^insa-rg-mn-(ex|va)-(\d+)$/);
            if (mt) antes[mt[1]][mt[2]] = el.value;
        });
        box.innerHTML = varsHtml($('insa-rg-mn-corpo').value, null, antes);
    }
    function usarModelo(nome) {
        const t = (st.modelos.lista || []).find((x) => x.nome === nome);
        if (!t) return;
        const campoDe = (k) => document.querySelector(`#insa-rg-dlg-form [data-caminho$=".${k}"][data-caminho^="regua.mensagens."]`);
        const preencher = (k, valor) => { const el = campoDe(k); if (el) el.value = valor; };
        preencher('modelo', t.nome);
        preencher('cabecalho', t.cabecalho);
        preencher('previa', t.corpo);
        preencher('botaoTexto', t.botaoTexto);
        const n = placeholders(t.corpo).length;
        $('insa-rg-dlg-status').textContent = `Modelo ${t.nome} escolhido${n ? `: o texto tem ${n} variável(is), preencha "Variáveis no envio"` : ''}. Confira o botão e clique em Salvar.`;
    }
    /** Depois de uma ação no CRM Bwipo: a régua nova chega na resposta; a gaveta continua aberta, com os valores novos. */
    function aposAcao(r, aviso) {
        st.regua = r.regua || st.regua;
        desenharTudo();
        if (!st.edicao) return;
        const ev = evento(st.edicao.ev.id) || st.edicao.ev;
        st.edicao = { ev, campos: camposDoEvento(ev) };
        $('insa-rg-dlg-form').innerHTML = formularioHtml(st.edicao.campos, ev);
        desenharCrm1();
        desenharModeloNovo();
        $('insa-rg-dlg-status').textContent = aviso;
    }
    function acaoCrm1(a, b) {
        const chave = chaveDaEdicao();
        if (!chave || !ehAdmin() || !confirmar) return;
        const v = vinculo(chave);
        const tag = tagDe(chave);
        const nomeMsg = NOME_MENSAGEM[chave] || chave;
        const executar = (rota, corpo, aviso) => async () => {
            const r = await chamar(rota, { method: 'POST', corpo });
            if (!r.ok) { const e = erroDe(r); $('insa-rg-dlg-status').textContent = e; return e; }
            aposAcao(r, typeof aviso === 'function' ? aviso(r) : aviso);
            return null;
        };
        if (a === 'm-sinc') {
            confirmar({
                titulo: v.automacaoId ? 'Atualizar a automação no CRM Bwipo?' : 'Criar a automação no CRM Bwipo?',
                texto: v.automacaoId
                    ? `Grava na automação: tag "${tag}" → modelo ${v.modelo} (com o botão e as variáveis da régua). Ela está desligada e continua desligada.`
                    : `Cria no CRM Bwipo a automação "${nomeMsg}": tag "${tag}" → modelo ${v.modelo} → fim, DESLIGADA. Nenhum aluno recebe nada até alguém ligar.`,
                acao: v.automacaoId ? 'Atualizar' : 'Criar desligada',
                executar: executar(`orq/regua/sincronizar/${chave}`, {}, (r) => (r.acao === 'criada' ? 'Automação criada no CRM Bwipo, desligada.' : 'Automação atualizada no CRM Bwipo.')),
            });
        } else if (a === 'm-estado') {
            const ativa = b.dataset.ativa === '1';
            confirmar({
                titulo: ativa ? `Ligar "${nomeMsg}" para valer?` : `Desligar "${nomeMsg}"?`,
                texto: ativa
                    ? `A partir de agora, todo aluno cujo card receber a tag "${tag}" recebe o modelo ${v.modelo} no WhatsApp. Ligue só depois de testar.`
                    : `Para de enviar "${nomeMsg}" em até 10 s: alunos que receberem a tag "${tag}" deixam de receber a mensagem.`,
                acao: ativa ? 'Ligar' : 'Desligar',
                executar: executar(`orq/regua/estado/${chave}`, { ativa }, ativa ? 'Ligada: começa a enviar em até 45 s.' : 'Desligada.'),
            });
        } else if (a === 'm-enviar') {
            const val = (id) => ($(id) ? $(id).value.trim() : '');
            const corpo = val('insa-rg-mn-corpo');
            const ks = placeholders(corpo);
            const req = {
                chave,
                nome: val('insa-rg-mn-nome'),
                categoria: val('insa-rg-mn-cat'),
                corpo,
                exemplos: Object.fromEntries(ks.map((k) => [k, val(`insa-rg-mn-ex-${k}`)])),
                variaveis: ks.map((k) => val(`insa-rg-mn-va-${k}`)),
                cabecalho: val('insa-rg-mn-cab'),
                rodape: val('insa-rg-mn-rodape'),
                botao: { texto: val('insa-rg-mn-btexto'), url: val('insa-rg-mn-burl'), exemplo: val('insa-rg-mn-bex'), parametro: val('insa-rg-mn-bparam') },
            };
            confirmar({
                titulo: 'Enviar o modelo para a Meta?',
                texto: `Cria o modelo ${req.nome} no WhatsApp da empresa e manda para a aprovação da Meta (de minutos a 1 dia). Já fica vinculado a "${nomeMsg}" na régua. Nenhum aluno recebe nada por isso.`,
                acao: 'Enviar para a Meta',
                executar: async () => {
                    const erro = await executar('orq/regua/modelos', req, (r) => `Modelo ${r.modelo} enviado: ${r.status === 'APPROVED' ? 'aprovado' : 'em análise na Meta'}.`)();
                    if (!erro) { st.modeloNovo = false; st.modelos.lista = null; desenharCrm1(); desenharModeloNovo(); carregarModelos(true); }
                    return erro;
                },
            });
        }
    }
    // ── eventos da tela ─────────────────────────────────────────────────────
    function ligarEventosDaTela() {
        const sec = $('insa-sec-regua');
        const dlg = $('insa-rg-dlg');
        if (!sec || sec.dataset.rgLigado) return;
        sec.dataset.rgLigado = '1';
        const clique = (ev) => {
            const op = ev.target.closest('[data-rg-op]');
            if (op) {
                st.ops[Number(op.dataset.c) || 0][op.dataset.rgOp] = op.dataset.valor;
                desenharOpcoes();
                simular();
                if (op.dataset.rgOp === 'forma' && op.dataset.c === '0') desenharRegras();
                return;
            }
            const b = ev.target.closest('[data-rg]');
            if (!b) return;
            const a = b.dataset.rg;
            if (a === 'renovar') carregar({ renovar: true });
            else if (a === 'play') play();
            else if (a === 'passo') { pararPlay(); avancar(); }
            else if (a === 'tudo') { pararPlay(); st.tVis = Infinity; desenharPalco(); }
            else if (a === 'comparar') {
                st.comparar = !st.comparar;
                // o cenário B começa igual ao A, mudando a abertura da prova, para a diferença aparecer já
                if (st.comparar) st.ops[1] = { ...st.ops[0], abre: st.ops[0].abre === 'nunca' ? '60' : 'nunca' };
                else st.ops = [st.ops[0]];
                desenharOpcoes();
                simular();
            }
            else if (a === 'ver') {
                const sel = { c: Number(b.dataset.c), m: Number(b.dataset.m), f: b.dataset.f, k: Number(b.dataset.k) };
                const igual = st.sel && ['c', 'm', 'f', 'k'].every((k) => st.sel[k] === sel[k]);
                st.sel = igual ? null : sel;
                desenharPalco();
                const aberto = st.sel && $('insa-rg-palco').querySelector('.rg-detalhe');
                if (aberto) aberto.scrollIntoView({ block: 'nearest', behavior: semMovimento() ? 'auto' : 'smooth' });
            }
            else if (a === 'editar') abrirEdicao(b.dataset.evento);
            else if (a === 'dlg-fechar') dlg.close();
            else if (a === 'dlg-salvar') salvarEdicao();
            else if (a === 'm-novo') { st.modeloNovo = !st.modeloNovo; desenharCrm1(); desenharModeloNovo(); }
            else if (a === 'm-sinc' || a === 'm-estado' || a === 'm-enviar') acaoCrm1(a, b);
        };
        sec.addEventListener('click', clique);
        if (dlg) {
            dlg.addEventListener('click', clique);
            // o 'close' chega depois (tarefa à parte): se a gaveta já foi reaberta, não apaga a edição nova
            dlg.addEventListener('close', () => { if (!dlg.open) { st.edicao = null; st.modeloNovo = false; } });
            dlg.addEventListener('change', (ev) => { if (ev.target.id === 'insa-rg-m-escolha' && ev.target.value) usarModelo(ev.target.value); });
            dlg.addEventListener('input', (ev) => { if (ev.target.id === 'insa-rg-mn-corpo') redesenharVars(); });
        }
    }

    window.insaRegua = {
        ligar(d) {
            chamar = d.chamar || chamar;
            confirmar = d.confirmar || null;
            ehAdmin = d.ehAdmin || ehAdmin;
            erroDe = d.erroDe || erroDe;
            ligarEventosDaTela();
        },
        /** Chamado pelo ciclo da página: só carrega ao abrir a aba (a simulação não é interrompida a cada 5 s). */
        async atualizar({ abriu } = {}) {
            ligarEventosDaTela();
            if (abriu || !st.regua) await carregar();
        },
        /** Saiu da página: para o "ver acontecendo". */
        parar: pararPlay,
    };
})();
