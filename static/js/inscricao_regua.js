// ---------------------------------------------------------------------------
// Inscrição - Automática → aba "Régua" (simulação da régua de comunicação)
//
// "E se…": forma de ingresso, como foi a inscrição, quanto tempo o aluno leva para
// abrir a prova e o resultado. Com isso a tela monta a linha do tempo em três faixas
// (o que o aluno recebe, o que muda no card do crm1, o que o serviço faz), um
// momento por coluna, com rótulos curtos; o detalhe (nota, mensagem) aparece ao
// clicar. Os tempos saem da configuração do serviço (acompanhamento) e os textos,
// tags e fases do GET orq/regua (notas geradas pelo código real do serviço).
//
// Embaixo, "Regras e mensagens": uma linha por regra, com a gaveta de edição para
// quem administra (PUT orq/regua).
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
    const ic = (nome) => `<span class="material-symbols-outlined" aria-hidden="true">${nome}</span>`;

    let chamar = async () => ({ ok: false, erro: 'painel não ligado' });
    let confirmar = null;
    let ehAdmin = () => false;
    let erroDe = (r) => r.erro || `Erro HTTP ${r.http}`;

    const ESTADO = {
        ligada: { tom: 'ok', rotulo: 'Ligada' },
        desligada: { tom: 'atencao', rotulo: 'Desligada' },
        falta: { tom: 'erro', rotulo: 'Falta' },
        'sem leitura': { tom: 'neutro', rotulo: 'Sem leitura' },
        informativo: { tom: 'ativo', rotulo: 'No crm1' },
    };
    // de onde vem a tag que dispara cada mensagem (mesma tabela do serviço, regua.js → tagMensagem)
    const TAG_DA_MENSAGEM = {
        prova: ['crm1', 'retorno', 'tagsLink', 'prova'],
        provaRedacao: ['crm1', 'retorno', 'tagsLink', 'provaRedacao'],
        documentos: ['crm1', 'retorno', 'tagsLink', 'documentos'],
        pagamento: ['crm1', 'retorno', 'tagsLink', 'pagamento'],
        enem: ['crm1', 'retorno', 'tagsForma', 'enem'],
        naoAbriu: ['acompanhamento', 'tags', 'naoAbriu'],
        aprovado: ['acompanhamento', 'tags', 'aprovado'],
        reprovado: ['acompanhamento', 'tags', 'reprovado'],
    };
    const NOME_MENSAGEM = { prova: 'Link da prova', provaRedacao: 'Link da redação', documentos: 'Pedido de documentos', pagamento: 'Link de pagamento', enem: 'Confirmação do ENEM', naoAbriu: 'Lembrete da prova', aprovado: 'Aviso de aprovado', reprovado: 'Aviso de reprovado' };
    const DESFECHO_DO_EVENTO = { 'resultado.inscrito': 'inscrito', 'resultado.pendencia': 'pendencia', 'resultado.manual': 'manual', 'resultado.desligada': 'manual', 'resultado.revisao': 'revisao' };
    const DURACAO_PROVA_MIN = 60; // as duas provas dão 60 min (texto dos modelos)
    const JANELA_DIAS = 14; // acompanhamento.janelaDias (padrão do serviço)
    const FAIXAS = [
        { id: 'aluno', nome: 'Aluno', icone: 'smartphone' },
        { id: 'crm', nome: 'Card no crm1', icone: 'view_kanban' },
        { id: 'servico', nome: 'Serviço', icone: 'settings' },
    ];
    const OPCOES = {
        inscricao: [['ok', 'Deu certo'], ['recusou', 'Loja recusou'], ['falhou', 'Falha técnica'], ['dados', 'Dados faltando'], ['jaInscrito', 'Já inscrito']],
        abre: [['30', '30 min'], ['60', '1 h'], ['360', '6 h'], ['2880', '2 dias'], ['nunca', 'Nunca abre']],
        resultado: [['aprovado', 'Aprovado'], ['reprovado', 'Reprovado']],
    };

    const st = {
        regua: null,
        carregando: false,
        op: { forma: '', inscricao: 'ok', abre: '60', resultado: 'aprovado' },
        momentos: [],
        visiveis: Infinity, // quantos momentos já apareceram (Infinity = tudo)
        timer: null,
        sel: null, // { m, f, i } do evento aberto no detalhe
        edicao: null,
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
            if (!formaDe(st.op.forma)) st.op.forma = st.regua.formas[0] ? st.regua.formas[0].chave : '';
            avisar(renovar ? 'crm1 relido.' : '', 'ok');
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
        p.textContent = c.ok ? 'crm1 lido' : 'crm1 sem leitura';
        p.title = c.ok ? `Lido em ${new Date(r.geradoEm).toLocaleString('pt-BR')}` : c.motivo || '';
    }

    // ── "e se…" ─────────────────────────────────────────────────────────────
    const temProva = () => { const f = formaDe(st.op.forma); return !!(f && f.linkTipo === 'prova'); };
    function chips(grupo, lista) {
        return `<div class="rg-chips" role="group">${lista.map(([v, t]) => `<button type="button" class="rg-chip" data-rg-op="${grupo}" data-valor="${h(v)}" aria-pressed="${String(st.op[grupo] === v)}">${h(t)}</button>`).join('')}</div>`;
    }
    function desenharOpcoes() {
        const r = st.regua;
        const linhas = [
            ['Forma de ingresso', chips('forma', r.formas.map((f) => [f.chave, f.nome.replace('Vestibular ', '')]))],
            ['A inscrição', chips('inscricao', OPCOES.inscricao)],
        ];
        if (temProva() && st.op.inscricao === 'ok') {
            linhas.push(['O aluno abre a prova', chips('abre', OPCOES.abre)]);
            if (st.op.abre !== 'nunca') linhas.push(['Resultado', chips('resultado', OPCOES.resultado)]);
        }
        $('insa-rg-ese').innerHTML = linhas.map(([rot, html]) => `<div class="rg-ese-linha"><span>${h(rot)}</span>${html}</div>`).join('');
    }

    // ── simulação: momentos (colunas) × faixas ──────────────────────────────
    function simular() {
        st.momentos = montarMomentos();
        st.visiveis = Infinity;
        pararPlay();
        st.sel = null;
        desenharLinha();
    }
    /** Lista de momentos { t, faixas: { aluno: [ev], crm: [ev], servico: [ev] } }; ev = { rotulo, icone, tom, det }. */
    function montarMomentos() {
        const mapa = new Map();
        const add = (t, faixa, e) => {
            if (!mapa.has(t)) mapa.set(t, { t, faixas: { aluno: [], crm: [], servico: [] } });
            mapa.get(t).faixas[faixa].push(e);
        };
        const ac = acomp();
        const forma = formaDe(st.op.forma) || {};
        const crm = (t, sv, { tom = 'info', titulo } = {}) => {
            if (!sv) return;
            const partes = [];
            if (sv.fase) partes.push(`→ ${nomeFase(sv.fase)}`);
            if (sv.tags && sv.tags.length) partes.push(sv.tags.length === 1 ? `tag ${sv.tags[0]}` : `+${sv.tags.length} tags`);
            if (!partes.length && sv.nota) partes.push('Nota no card');
            if (!partes.length) return;
            add(t, 'crm', { rotulo: partes.join(' · '), icone: sv.fase ? 'move_down' : 'sell', tom, det: { titulo: titulo || 'Card no crm1', sv } });
        };
        const msg = (t, chave, ev) => {
            const m = ev && ev.mensagem;
            const nome = NOME_MENSAGEM[chave] || (ev ? ev.titulo : 'Mensagem');
            if (!m || m.estado === 'falta') return add(t, 'aluno', { rotulo: `Não recebe nada (${nome.toLowerCase()})`, icone: 'notifications_off', tom: 'erro', falta: true, det: { titulo: nome, m, falta: true } });
            if (m.estado === 'desligada') return add(t, 'aluno', { rotulo: `${nome}: automação desligada`, icone: 'pause_circle', tom: 'atencao', falta: true, det: { titulo: nome, m } });
            if (m.estado === 'sem leitura') return add(t, 'aluno', { rotulo: `${nome} (crm1 não lido)`, icone: 'help', tom: 'neutro', det: { titulo: nome, m } });
            add(t, 'aluno', { rotulo: `Recebe: ${nome}`, icone: 'chat', tom: 'ok', recebe: true, det: { titulo: nome, m } });
        };
        const sv = (t, rotulo, { icone = 'settings', tom = 'neutro', texto = '' } = {}) => add(t, 'servico', { rotulo, icone, tom, det: { titulo: rotulo, texto } });

        add(0, 'aluno', { rotulo: 'Preenche o formulário', icone: 'edit_note', tom: 'neutro', det: { titulo: 'Formulário de inscrição', texto: 'O atendente manda o formulário pelo WhatsApp (automação de formulário do crm1). Com ele preenchido, o card vai para a fase gatilho.' } });
        crm(1, (evento('entrada.gatilho') || {}).servico, { tom: 'neutro', titulo: 'Card vai para a fase gatilho' });
        sv(1, 'Recebe e põe na fila', { icone: 'inbox', texto: 'A automação do crm1 chama o serviço (webhook). A inscrição entra na fila e roda uma por vez, no motor HTTP (Playwright de contingência).' });

        const insc = st.op.inscricao;
        if (insc === 'dados' || insc === 'jaInscrito') {
            const e = evento(insc === 'dados' ? 'naoIniciou.dados' : 'naoIniciou.duplicado');
            sv(1, insc === 'dados' ? 'Não começa: falta dado' : 'Não começa: já inscrito', { icone: 'block', tom: 'erro', texto: e ? e.gatilho : '' });
            crm(1, e && e.servico, { tom: 'erro', titulo: e ? e.titulo : 'Devolvido' });
            add(1, 'aluno', { rotulo: 'Nada (o atendente corrige)', icone: 'support_agent', tom: 'neutro', det: { titulo: 'O aluno não recebe nada', texto: 'O card volta com a nota do motivo; alguém corrige e dispara de novo.' } });
            return [...mapa.values()].sort((a, b) => a.t - b.t);
        }
        const T = 3; // ~2 min de fila e inscrição
        if (insc !== 'ok') {
            const e = evento(insc === 'recusou' ? 'resultado.pendencia' : 'resultado.manual');
            sv(T, insc === 'recusou' ? 'Loja recusa a inscrição' : 'Os dois motores falham', { icone: 'error', tom: 'erro', texto: e ? e.gatilho : '' });
            crm(T, e && e.servico, { tom: 'erro', titulo: e ? e.titulo : 'Devolvido' });
            add(T, 'aluno', { rotulo: 'Nada (o atendente assume)', icone: 'support_agent', tom: 'neutro', det: { titulo: 'O aluno não recebe nada', texto: 'A inscrição fica para o processo manual; a nota no card traz o log do erro.' } });
            return [...mapa.values()].sort((a, b) => a.t - b.t);
        }
        const ins = evento('resultado.inscrito');
        sv(T, 'Inscreve na loja e confere o SIAA', { icone: 'task_alt', tom: 'ok', texto: 'Pedido criado na loja com o nº de inscrição do SIAA conferido.' });
        crm(T, servicoDe(ins, st.op.forma), { tom: 'ok', titulo: 'Inscrito' });
        if (forma.mensagem) {
            const e = evento(`link.${forma.mensagem}`);
            msg(T + ((e && e.mensagem && e.mensagem.atrasoMin) || 0), forma.mensagem, e);
        }
        if (!temProva()) return [...mapa.values()].sort((a, b) => a.t - b.t);

        const lembreteMin = (Number(ac.naoAbriuHoras) || 0) * 60;
        const abre = st.op.abre === 'nunca' ? null : Number(st.op.abre);
        if (lembreteMin > 0 && (abre == null || abre >= lembreteMin)) {
            const t = T + lembreteMin;
            sv(t, `${ac.naoAbriuHoras} h sem abrir`, { icone: 'schedule', tom: 'atencao', texto: 'O acompanhamento da prova vê que o link não foi aberto.' });
            crm(t, (evento('prova.naoAbriu') || {}).servico, { tom: 'atencao', titulo: 'Não abriu a prova' });
            msg(t, 'naoAbriu', evento('prova.naoAbriu'));
        }
        if (abre == null) {
            sv(T + JANELA_DIAS * 1440, `Para de acompanhar (${JANELA_DIAS} dias)`, { icone: 'stop_circle', texto: 'Sem prova feita no período, o serviço deixa de consultar a loja.' });
            return [...mapa.values()].sort((a, b) => a.t - b.t);
        }
        const tA = T + abre;
        const rapido = Number(ac.intervaloRapidoMin) || Number(ac.intervaloMin) || 15;
        add(tA, 'aluno', { rotulo: 'Abre a prova', icone: 'touch_app', tom: 'info', det: { titulo: 'Abre o link da prova', texto: `Tem ${DURACAO_PROVA_MIN} min para terminar.` } });
        crm(tA, (evento('prova.abriu') || {}).servico, { tom: 'info', titulo: 'Abriu a prova' });
        sv(tA, `Consulta a loja a cada ${rapido} min`, { icone: 'manage_search', tom: 'info', texto: `Quem abriu o link entra na rodada rápida por até ${ac.rapidoAteHoras || 6} h (uma consulta para todos os alunos).` });
        const tF = tA + DURACAO_PROVA_MIN;
        add(tF, 'aluno', { rotulo: 'Termina a prova', icone: 'flag', tom: 'info', det: { titulo: 'Termina a prova', texto: 'A loja muda o status 1 a 2 min depois.' } });
        const tR = tF + 2 + rapido;
        const res = st.op.resultado;
        const er = evento(`prova.${res}`);
        sv(tR, `Lê o resultado: ${res}`, { icone: res === 'aprovado' ? 'verified' : 'cancel', tom: res === 'aprovado' ? 'ok' : 'atencao', texto: `Até ${2 + rapido} min depois que o aluno termina.` });
        crm(tR, er && er.servico, { tom: res === 'aprovado' ? 'ok' : 'atencao', titulo: er ? er.titulo : res });
        msg(tR, res, er);
        if (st.op.forma === 'redacao' && Number(ac.redacaoRecheckDias) > 0) sv(tR + ac.redacaoRecheckDias * 1440, `Reconsulta por ${ac.redacaoRecheckDias} dias`, { icone: 'history', texto: 'A Redação é corrigida por pessoa e a nota pode mudar; se mudar, o card recebe o novo resultado.' });
        return [...mapa.values()].sort((a, b) => a.t - b.t);
    }

    function desenharLinha() {
        const ms = st.momentos;
        const n = ms.length;
        const vis = Math.min(st.visiveis, n);
        const grade = $('insa-rg-grade');
        const estado = (i) => (i >= vis ? ' futuro' : st.visiveis !== Infinity && i === vis - 1 ? ' agora' : '');
        // o tempo corre de cima para baixo; uma coluna por faixa
        let html = `<div class="rg-cab"></div>${FAIXAS.map((f) => `<div class="rg-cab">${ic(f.icone)}${h(f.nome)}</div>`).join('')}`;
        ms.forEach((m, i) => {
            const antes = i ? m.t - ms[i - 1].t : 0;
            html += `<div class="rg-hora${estado(i)}"><b>${i ? `+${h(tempo(m.t))}` : 'Início'}</b>${i && antes ? `<small>${h(tempo(antes))} depois</small>` : ''}</div>`;
            html += FAIXAS.map((f) => `<div class="rg-celula${estado(i)}">${m.faixas[f.id].map((e, k) => {
                const sel = st.sel && st.sel.m === i && st.sel.f === f.id && st.sel.k === k;
                return `<button type="button" class="rg-ev t-${e.tom}" data-rg="ver" data-m="${i}" data-f="${f.id}" data-k="${k}" aria-pressed="${String(!!sel)}"${i >= vis ? ' tabindex="-1"' : ''}>${ic(e.icone)}<span>${h(e.rotulo)}</span></button>`;
            }).join('')}</div>`).join('');
        });
        grade.innerHTML = html;
        desenharVeredito(vis);
        desenharDetalhe();
        botaoPlay();
        if (st.visiveis !== Infinity && vis) {
            const linha = grade.querySelectorAll('.rg-hora')[vis - 1];
            if (linha) linha.scrollIntoView({ block: 'nearest', behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
        }
    }
    function desenharVeredito(vis) {
        const ms = st.momentos.slice(0, vis);
        const doAluno = ms.flatMap((m) => m.faixas.aluno);
        const recebe = doAluno.filter((e) => e.recebe).length;
        const faltas = doAluno.filter((e) => e.falta).map((e) => e.det.titulo);
        const fim = st.momentos.length ? st.momentos[st.momentos.length - 1].t : 0;
        const partes = [
            `<span>${ic('smartphone')} O aluno recebe <b>${recebe}</b> mensage${recebe === 1 ? 'm' : 'ns'}</span>`,
            faltas.length ? `<span class="rg-falha">${ic('warning')} Sem mensagem: ${h(faltas.join(', '))}</span>` : '',
            `<span class="insa-muted">${ic('schedule')} Do formulário ao fim: ${h(tempo(fim))}</span>`,
        ];
        $('insa-rg-veredito').innerHTML = partes.filter(Boolean).join('');
    }
    function balao(m) {
        if (!m) return '<div class="rg-wa"><div class="rg-wa-vazio">Nenhuma mensagem configurada aqui.</div></div>';
        const corpo = m.previa
            ? `<div class="rg-balao">${m.cabecalho ? `<b class="cab">${h(m.cabecalho)}</b>` : ''}<div class="txt">${h(m.previa)}</div>${m.botaoTexto || m.botao ? `<span class="bt">↗ ${h(m.botaoTexto || 'Abrir link')}</span>` : ''}</div>`
            : '<div class="rg-wa-vazio">Nenhuma mensagem configurada aqui.</div>';
        return `<div class="rg-wa">${corpo}</div>`;
    }
    function desenharDetalhe() {
        const box = $('insa-rg-detalhe');
        let e = null;
        if (st.sel) {
            const m = st.momentos[st.sel.m];
            e = m && m.faixas[st.sel.f][st.sel.k];
        }
        if (!e) { box.innerHTML = `<p class="insa-muted">${ic('touch_app')} Clique num item da linha do tempo para ver a nota, as tags ou a mensagem.</p>`; return; }
        const d = e.det || {};
        const s = d.sv;
        let esq = `<h4>${h(d.titulo)}</h4>`;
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
            esq += `<p class="rg-rotulo">No crm1</p><p>${pill(est.tom, est.rotulo)} ${h(m && m.modelo ? `modelo ${m.modelo}` : 'sem modelo')}${m && m.automacao && m.automacao.nome ? ` · ${h(m.automacao.nome)}` : ''}</p>${m && m.motivo ? `<p>${h(m.motivo)}</p>` : ''}${m && m.tag ? `<p>Dispara com a tag <b>${h(m.tag)}</b>.</p>` : ''}`;
            dir = `<div><p class="rg-rotulo" style="margin-top:0">WhatsApp do aluno</p>${balao(m)}</div>`;
        }
        box.innerHTML = `<div>${esq}</div>${dir}`;
    }

    // ── "ver acontecendo" ───────────────────────────────────────────────────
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
    function selecionarUltimo() {
        const vis = Math.min(st.visiveis, st.momentos.length);
        const m = st.momentos[vis - 1];
        if (!m) return;
        const f = ['aluno', 'crm', 'servico'].find((x) => m.faixas[x].length);
        st.sel = f ? { m: vis - 1, f, k: 0 } : null;
    }
    function avancar() {
        if (st.visiveis === Infinity || st.visiveis >= st.momentos.length) st.visiveis = 0;
        st.visiveis++;
        selecionarUltimo();
        desenharLinha();
        if (st.visiveis >= st.momentos.length) pararPlay();
    }
    function play() {
        if (st.timer) return pararPlay();
        st.visiveis = 0;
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
            const sv = servicoDe(e, st.op.forma);
            const crm = sv ? [sv.fase ? `→ ${h(nomeFase(sv.fase))}` : '', sv.tags && sv.tags.length ? `<div class="rg-tags">${sv.tags.map((t) => `<span class="rg-tag">${h(t)}</span>`).join('')}</div>` : ''].filter(Boolean).join('') : '';
            const m = e.mensagem && e.mensagem.chave ? e.mensagem : null;
            const est = m ? ESTADO[m.estado] || ESTADO['sem leitura'] : null;
            const msgTd = m ? `${pill(est.tom, est.rotulo)}<small>${h(NOME_MENSAGEM[m.chave] || m.chave)}${m.modelo ? ` · ${h(m.modelo)}` : ''}</small>` : '<span class="insa-muted">—</span>';
            const editar = ehAdmin() && camposDoEvento(e).length ? `<button type="button" class="btn-secondary insa-btn mini" data-rg="editar" data-evento="${h(e.id)}">Editar</button>` : '';
            return `<tr><td><b>${h(e.titulo)}</b><small>${h(e.quando)}</small></td><td>${crm || '<span class="insa-muted">não muda</span>'}</td><td>${msgTd}</td><td class="acoes">${editar}</td></tr>`;
        });
        $('insa-rg-regras').innerHTML = `<table class="insa-table"><thead><tr><th>Quando</th><th>No card do crm1</th><th>Mensagem ao aluno</th><th></th></tr></thead><tbody>${linhas.join('')}</tbody></table>`;
    }
    /** Campos editáveis do evento: { rotulo, caminho (em `editavel`), tipo, ajuda, max, min }. */
    function camposDoEvento(ev) {
        if (!ev) return [];
        const c = [];
        const m = ev.mensagem && ev.mensagem.chave ? ev.mensagem.chave : null;
        const d = DESFECHO_DO_EVENTO[ev.id];
        if (ev.id === 'entrada.gatilho') c.push({ rotulo: 'Fase gatilho no crm1', caminho: ['crm1', 'retorno', 'etapaGatilho'], tipo: 'fase', ajuda: 'O card que entra nesta fase dispara a inscrição (automação do crm1 → webhook).' });
        if (d) {
            c.push({ rotulo: `Tag${d === 'inscrito' ? ' do inscrito' : ' da falha'}`, caminho: ['crm1', 'retorno', 'tags', d], tipo: 'texto', max: 60 });
            c.push({ rotulo: 'Mover para a fase', caminho: ['crm1', 'retorno', 'etapas', d], tipo: 'fase', ajuda: 'Vazio: o card fica onde está.' });
        }
        if (ev.id === 'resultado.inscrito' && st.op.forma) c.push({ rotulo: `Tag da forma (${(formaDe(st.op.forma) || {}).nome || st.op.forma})`, caminho: ['crm1', 'retorno', 'tagsForma', st.op.forma], tipo: 'texto', max: 60 });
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
            c.push({ rotulo: 'Automação no crm1 (id)', caminho: [...base, 'automacaoId'], tipo: 'texto', max: 64, ajuda: 'A automação "tag → template do WhatsApp" que envia esta mensagem.' });
            c.push({ rotulo: 'Modelo da Meta', caminho: [...base, 'modelo'], tipo: 'texto', max: 512, ajuda: 'Nome do template aprovado (minúsculas, números e _).' });
            c.push({ rotulo: 'Cabeçalho', caminho: [...base, 'cabecalho'], tipo: 'texto', max: 60 });
            c.push({ rotulo: 'Texto (prévia)', caminho: [...base, 'previa'], tipo: 'area', max: 1024, ajuda: 'Cópia do texto do modelo para a simulação; não muda o template na Meta.' });
            c.push({ rotulo: 'Texto do botão', caminho: [...base, 'botaoTexto'], tipo: 'texto', max: 25 });
            c.push({ rotulo: 'Variável do botão', caminho: [...base, 'botao'], tipo: 'texto', max: 200, ajuda: 'Ex.: {{dealCustomFields.codigodolinkdaprova}}' });
            c.push({ rotulo: 'Atraso', caminho: [...base, 'atrasoMin'], tipo: 'numero', min: 0, max: 10080, ajuda: 'Minutos depois do gatilho (só para a simulação, por enquanto).' });
        }
        return c;
    }
    function campoHtml(c, i) {
        const v = ler(st.regua.editavel, c.caminho);
        const id = `insa-rg-c${i}`;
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
                const desconhecida = v && !fases.some((f) => f.id === v) ? `<option value="${h(v)}" selected>${h(`id ${v} (não achei no crm1)`)}</option>` : '';
                input = `<select id="${id}" class="input-glass px-3 py-2 text-sm"><option value="">— não muda —</option>${desconhecida}${opts}</select>`;
            } else input = `<input id="${id}" class="input-glass px-3 py-2 text-sm" value="${h(v || '')}" maxlength="64" placeholder="id da fase no crm1">`;
        } else if (c.tipo === 'area') input = `<textarea id="${id}" class="input-glass px-3 py-2 text-sm" maxlength="${c.max}">${h(v || '')}</textarea>`;
        else if (c.tipo === 'numero') input = `<input id="${id}" type="number" inputmode="numeric" class="input-glass px-3 py-2 text-sm" value="${h(v ?? 0)}" min="${c.min}" max="${c.max}">`;
        else input = `<input id="${id}" class="input-glass px-3 py-2 text-sm" value="${h(v || '')}" maxlength="${c.max || 200}" autocomplete="off">`;
        return `${titulo}<label for="${id}"><span>${h(c.rotulo)}</span>${input}${c.ajuda ? `<small>${h(c.ajuda)}</small>` : ''}</label>`;
    }
    function abrirEdicao(id) {
        const ev = evento(id);
        const campos = camposDoEvento(ev);
        if (!ehAdmin() || !campos.length) return;
        st.edicao = { ev, campos };
        $('insa-rg-dlg-titulo').textContent = `Editar · ${ev.titulo}`;
        $('insa-rg-dlg-sub').textContent = `${ev.quando} · gatilho: ${ev.gatilho}`;
        $('insa-rg-dlg-status').textContent = '';
        $('insa-rg-dlg-form').innerHTML = campos.map(campoHtml).join('');
        const dlg = $('insa-rg-dlg');
        if (typeof dlg.showModal === 'function') dlg.showModal();
        else dlg.setAttribute('open', '');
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
            const valor = c.tipo === 'numero' ? Number(el.value) : el.value.trim();
            if (c.tipo === 'numero' && !Number.isFinite(valor)) return;
            if ((antes ?? (c.tipo === 'numero' ? 0 : '')) === valor) return;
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
            texto: `Muda ${mudancas.join(', ')}. Vale para as próximas inscrições e resultados de prova; tags e fases novas precisam existir no crm1 com o mesmo nome.`,
            acao: 'Salvar',
            executar: async () => {
                const erro = await salvar();
                if (erro) $('insa-rg-dlg-status').textContent = erro;
                return erro;
            },
        });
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
                st.op[op.dataset.rgOp] = op.dataset.valor;
                desenharOpcoes();
                simular();
                if (op.dataset.rgOp === 'forma') desenharRegras();
                return;
            }
            const b = ev.target.closest('[data-rg]');
            if (!b) return;
            const a = b.dataset.rg;
            if (a === 'renovar') carregar({ renovar: true });
            else if (a === 'play') play();
            else if (a === 'passo') { pararPlay(); avancar(); }
            else if (a === 'tudo') { pararPlay(); st.visiveis = Infinity; desenharLinha(); }
            else if (a === 'ver') { st.sel = { m: Number(b.dataset.m), f: b.dataset.f, k: Number(b.dataset.k) }; desenharLinha(); }
            else if (a === 'editar') abrirEdicao(b.dataset.evento);
            else if (a === 'dlg-fechar') dlg.close();
            else if (a === 'dlg-salvar') salvarEdicao();
        };
        sec.addEventListener('click', clique);
        if (dlg) {
            dlg.addEventListener('click', clique);
            dlg.addEventListener('close', () => { st.edicao = null; });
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
