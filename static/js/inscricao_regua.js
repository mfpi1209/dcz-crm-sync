// ---------------------------------------------------------------------------
// Inscrição - Automática → aba "Régua" (régua de comunicação viva e simulada)
//
// Lê GET orq/regua (serviço de inscrição: fases, eventos, notas reais geradas pelo
// código do serviço, tags, fases do crm1, mensagens ao aluno e o estado de cada
// automação no crm1) e mostra:
//   - os totais das mensagens (ligada / desligada / falta / sem leitura);
//   - a simulação passo a passo de um cenário (relógio acelerado, card do negócio
//     mudando, WhatsApp do aluno recebendo), toda no navegador;
//   - a régua por fase (raias), com a gaveta de edição para quem administra
//     (PUT orq/regua: tags, fases, prazos e o vínculo das mensagens).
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
    const clone = (v) => JSON.parse(JSON.stringify(v));
    const reduzir = () => window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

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
    const ICONE_FASE = { entrada: 'edit_note', inscricao: 'sync', sucesso: 'check_circle', falha: 'error', link: 'send', prova: 'quiz' };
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
    const DESFECHO_DO_EVENTO = { 'resultado.inscrito': 'inscrito', 'resultado.pendencia': 'pendencia', 'resultado.manual': 'manual', 'resultado.desligada': 'manual', 'resultado.revisao': 'revisao' };

    const st = {
        regua: null,
        carregando: false,
        filtro: '', // forma mostrada nas raias
        sim: { cenario: '', forma: '', t: 0, i: 0, rodando: false, timer: null, ultimo: 0, negocio: null, cel: [] },
        edicao: null,
    };

    // ── utilidades ──────────────────────────────────────────────────────────
    function tempo(min) {
        const m = Math.max(0, Math.round(min));
        if (m < 60) return `${m} min`;
        const d = Math.floor(m / 1440);
        const hh = Math.floor((m % 1440) / 60);
        const mm = m % 60;
        if (d) return `${d} d ${hh} h`;
        return mm ? `${hh} h ${mm} min` : `${hh} h`;
    }
    const ler = (obj, caminho) => caminho.reduce((o, k) => (o == null ? undefined : o[k]), obj);
    function gravar(obj, caminho, valor) {
        let o = obj;
        caminho.slice(0, -1).forEach((k) => { o = o[k] = o[k] && typeof o[k] === 'object' ? o[k] : {}; });
        o[caminho[caminho.length - 1]] = valor;
    }
    const eventos = () => (st.regua ? st.regua.fases.flatMap((f) => f.eventos.map((e) => ({ ...e, faseId: f.id }))) : []);
    const evento = (id) => eventos().find((e) => e.id === id) || null;
    const formaDe = (chave) => (st.regua && st.regua.formas.find((f) => f.chave === chave)) || null;
    const nomeFase = (f) => (f ? f.nome || `fase ${String(f.id).slice(-6)} (nome não lido)` : null);
    /** Serviço do evento para a forma (o "Inscrito" muda por forma). */
    function servicoDe(ev, forma) {
        if (!ev) return null;
        if (ev.porForma && forma && ev.porForma[forma]) return ev.porForma[forma];
        return ev.servico;
    }
    /** Evento da mensagem do link na forma escolhida (passo "link" dos cenários). */
    function eventoDoLink(forma) {
        const f = formaDe(forma);
        return f && f.mensagem ? `link.${f.mensagem}` : null;
    }

    // ── carga ───────────────────────────────────────────────────────────────
    async function carregar({ renovar = false } = {}) {
        if (st.carregando) return;
        st.carregando = true;
        const status = $('insa-rg-status');
        if (status) { status.textContent = renovar ? 'Relendo o crm1…' : ''; status.className = 'insa-status t-info'; }
        try {
            const r = await chamar(renovar ? 'orq/regua?renovar=1' : 'orq/regua');
            if (!r.ok) {
                if (status) { status.textContent = r.http === 404 ? 'O serviço de inscrição ainda não tem a régua (atualize o serviço).' : erroDe(r); status.className = 'insa-status t-erro'; }
                return;
            }
            st.regua = r.regua;
            if (status) { status.textContent = renovar ? 'crm1 relido.' : ''; status.className = 'insa-status t-ok'; }
            desenharTudo();
        } finally {
            st.carregando = false;
        }
    }

    function desenharTudo() {
        desenharTopo();
        montarSeletores();
        desenharRaias();
        if (!st.sim.negocio) reiniciar();
        else desenharSim();
    }

    // ── topo: crm1 e totais ─────────────────────────────────────────────────
    function desenharTopo() {
        const r = st.regua;
        const c = r.crm1 || {};
        const p = $('insa-rg-crm1');
        if (p) {
            p.className = `insa-pill t-${c.ok ? 'ok' : 'atencao'}`;
            p.textContent = c.ok ? `crm1 lido · ${r.automacoesLidas ? 'automações lidas' : 'automações sem leitura'}` : 'crm1 sem leitura';
            p.title = c.ok ? `Gerado em ${new Date(r.geradoEm).toLocaleString('pt-BR')}` : c.motivo || '';
        }
        const s = r.resumo || {};
        const total = Object.values(s).reduce((a, b) => a + b, 0);
        const kpi = (tom, n, texto) => `<div class="rg-kpi t-${tom}"><b>${n}</b><span>${h(texto)}</span></div>`;
        $('insa-rg-kpis').innerHTML = [
            kpi('neutro', total, 'mensagens ao aluno na régua'),
            kpi('ok', s.ligada || 0, 'ligadas no crm1'),
            kpi('atencao', s.desligada || 0, 'desligadas no crm1'),
            kpi('erro', s.falta || 0, 'faltam (aluno não recebe)'),
            kpi('neutro', s['sem leitura'] || 0, 'sem leitura do crm1'),
        ].join('') + (c.ok ? '' : `<div class="insa-alert t-atencao" style="grid-column:1/-1;margin:0">${h(`Sem leitura do crm1: ${c.motivo || 'motivo desconhecido'}. As fases aparecem pelo id e o estado das automações fica "sem leitura".`)}</div>`);
    }

    function montarSeletores() {
        const r = st.regua;
        const opt = (v, t, sel) => `<option value="${h(v)}"${sel ? ' selected' : ''}>${h(t)}</option>`;
        if (!st.sim.cenario || !r.cenarios.some((c) => c.id === st.sim.cenario)) st.sim.cenario = r.cenarios[0] ? r.cenarios[0].id : '';
        $('insa-rg-cenario').innerHTML = r.cenarios.map((c) => opt(c.id, c.titulo, c.id === st.sim.cenario)).join('');
        ajustarFormaDoCenario();
        const filtro = $('insa-rg-filtro');
        if (!st.filtro) st.filtro = r.formas[0] ? r.formas[0].chave : '';
        filtro.innerHTML = r.formas.map((f) => opt(f.chave, f.nome, f.chave === st.filtro)).join('');
    }
    function ajustarFormaDoCenario() {
        const r = st.regua;
        const c = r.cenarios.find((x) => x.id === st.sim.cenario);
        const formas = c && c.formas ? r.formas.filter((f) => c.formas.includes(f.chave)) : r.formas;
        if (!formas.some((f) => f.chave === st.sim.forma)) st.sim.forma = formas[0] ? formas[0].chave : '';
        $('insa-rg-forma').innerHTML = formas.map((f) => `<option value="${h(f.chave)}"${f.chave === st.sim.forma ? ' selected' : ''}>${h(f.nome)}</option>`).join('');
    }

    // ── raias por fase ──────────────────────────────────────────────────────
    function blocoMensagem(m, { compacto = true } = {}) {
        if (!m) return '';
        const e = ESTADO[m.estado] || ESTADO['sem leitura'];
        const sem = m.estado === 'falta';
        const auto = m.automacao && m.automacao.nome ? ` · ${m.automacao.nome}` : '';
        const ultimo = m.automacao && m.automacao.ultimoEnvio && m.automacao.ultimoEnvio.executedAt ? ` · último envio ${new Date(m.automacao.ultimoEnvio.executedAt).toLocaleDateString('pt-BR')}` : '';
        const corpo = sem && !m.previa
            ? `<div class="rg-aviso-cel t-erro" style="align-self:stretch">⚠️ O aluno não recebe nada aqui${m.motivo ? `: ${h(m.motivo)}` : ''}</div>`
            : balao(m, { compacto });
        return `<div class="rg-msg">
            <div class="rg-msg-cab"><span>${h(m.modelo ? `modelo ${m.modelo}` : 'sem modelo')}${h(auto)}${h(ultimo)}</span>${pill(e.tom, e.rotulo)}</div>
            ${corpo}
            ${m.motivo && !(sem && !m.previa) ? `<small class="insa-muted block mt-1">${h(m.motivo)}</small>` : ''}
        </div>`;
    }
    function balao(m, { compacto = false, hora = '', apagado = false } = {}) {
        const txt = m.previa || '(texto do modelo não guardado no serviço)';
        return `<div class="rg-balao${apagado ? ' apagado' : ''}${compacto ? '' : ' rg-entra'}">
            ${m.cabecalho ? `<b class="cab">${h(m.cabecalho)}</b>` : ''}
            <div class="txt">${h(txt)}</div>
            ${hora ? `<span class="meta">${h(hora)}</span>` : ''}
            ${m.botaoTexto || m.botao ? `<span class="bt">↗ ${h(m.botaoTexto || 'Abrir link')}</span>` : ''}
        </div>`;
    }
    function linhasServico(sv) {
        if (!sv) return '';
        const partes = [];
        if (sv.fase) partes.push(`<div class="rg-linha">Fase: <b>${h(nomeFase(sv.fase))}</b></div>`);
        else if (sv.nota || (sv.tags && sv.tags.length)) partes.push('<div class="rg-linha">Fase: <b>não muda</b></div>');
        if (sv.tags && sv.tags.length) partes.push(`<div class="rg-tags">${sv.tags.map((t) => `<span class="rg-tag">${h(t)}</span>`).join('')}</div>`);
        if (sv.situacao) partes.push(`<div class="rg-linha">Situação: <b>${h(sv.situacao)}</b></div>`);
        if (sv.detalhe) partes.push(`<div class="rg-linha">${h(sv.detalhe)}</div>`);
        if (sv.nota) partes.push(`<details><summary>Nota no negócio</summary><div class="rg-nota">${h(sv.nota)}</div></details>`);
        return partes.join('');
    }
    function editavelEvento(ev) {
        return ehAdmin() && camposDoEvento(ev).length > 0;
    }
    function desenharRaias() {
        const r = st.regua;
        const f = st.filtro;
        const linkDaForma = eventoDoLink(f);
        $('insa-rg-raias').innerHTML = r.fases.map((fase, i) => `<div class="rg-raia">
            <div class="rg-raia-cab"><i>${i + 1}</i>${h(fase.titulo)}${i < r.fases.length - 1 ? '<span class="material-symbols-outlined" aria-hidden="true">arrow_forward</span>' : ''}</div>
            ${fase.eventos.map((ev) => {
                const apagado = fase.id === 'link' && linkDaForma && ev.id !== linkDaForma;
                const sv = servicoDe(ev, f);
                return `<article class="rg-ev${apagado ? ' apagado' : ''}" data-evento="${h(ev.id)}">
                    <h5><span>${h(ev.titulo)}</span>${editavelEvento(ev) ? `<button type="button" class="btn-secondary insa-btn mini" data-rg="editar" data-evento="${h(ev.id)}" aria-label="Editar ${h(ev.titulo)}">Editar</button>` : ''}</h5>
                    <div class="rg-row insa-row">${pill('neutro', ev.quando)}</div>
                    <div class="rg-linha">Gatilho: <b>${h(ev.gatilho)}</b></div>
                    ${linhasServico(sv)}
                    ${blocoMensagem(ev.mensagem)}
                </article>`;
            }).join('')}
        </div>`).join('');
    }

    // ── simulação ───────────────────────────────────────────────────────────
    function passosDoCenario() {
        const c = st.regua && st.regua.cenarios.find((x) => x.id === st.sim.cenario);
        if (!c) return [];
        return c.passos
            .map((p) => ({ ...p, evento: p.evento === 'link' ? eventoDoLink(st.sim.forma) : p.evento }))
            .filter((p) => p.evento && evento(p.evento));
    }
    function negocioInicial() {
        return { fase: 'Atendimento (antes do gatilho)', tags: [], novas: [], notas: [], campos: {}, forma: formaDe(st.sim.forma) };
    }
    function pausar() {
        st.sim.rodando = false;
        clearInterval(st.sim.timer);
        st.sim.timer = null;
        botaoPlay();
    }
    function reiniciar() {
        pausar();
        Object.assign(st.sim, { t: 0, i: 0, negocio: negocioInicial(), cel: [] });
        desenharSim();
    }
    function botaoPlay() {
        const b = $('insa-rg-play');
        if (!b) return;
        const fim = st.sim.i >= passosDoCenario().length;
        b.innerHTML = st.sim.rodando ? '<span class="material-symbols-outlined">pause</span>Pausar' : `<span class="material-symbols-outlined">${fim ? 'replay' : 'play_arrow'}</span>${fim ? 'De novo' : st.sim.t > 0 ? 'Continuar' : 'Simular'}`;
    }
    function play() {
        if (st.sim.rodando) return pausar();
        if (st.sim.i >= passosDoCenario().length) reiniciar();
        st.sim.rodando = true;
        st.sim.ultimo = performance.now();
        botaoPlay();
        st.sim.timer = setInterval(tique, 100);
    }
    function tique() {
        const agora = performance.now();
        const seg = (agora - st.sim.ultimo) / 1000;
        st.sim.ultimo = agora;
        const vel = Number($('insa-rg-vel').value) || 10;
        avancarAte(st.sim.t + seg * vel);
        if (st.sim.i >= passosDoCenario().length) pausar();
    }
    /** Próximo passo: o relógio pula a espera até ele. */
    function proximo() {
        const passos = passosDoCenario();
        if (st.sim.i >= passos.length) return;
        avancarAte(Math.max(st.sim.t, passos[st.sim.i].min));
        if (st.sim.i >= passos.length) pausar();
        else botaoPlay();
    }
    function avancarAte(t) {
        const passos = passosDoCenario();
        st.sim.t = t;
        let mudou = false;
        while (st.sim.i < passos.length && passos[st.sim.i].min <= st.sim.t) {
            aplicar(passos[st.sim.i]);
            st.sim.i++;
            mudou = true;
        }
        desenharSim({ soRelogio: !mudou });
    }
    function aplicar(passo) {
        const ev = evento(passo.evento);
        const n = st.sim.negocio;
        n.novas = [];
        const sv = servicoDe(ev, st.sim.forma);
        if (sv) {
            if (sv.fase) n.fase = nomeFase(sv.fase);
            (sv.tags || []).forEach((t) => { if (!n.tags.includes(t)) { n.tags.push(t); n.novas.push(t); } });
            if (sv.nota) n.notas.unshift({ min: passo.min, texto: sv.nota });
            if (sv.situacao) n.campos.Situação = sv.situacao;
        }
        const m = ev.mensagem;
        if (!m) return;
        const hora = `+${tempo(passo.min + (m.atrasoMin || 0))}`;
        if (m.estado === 'falta') st.sim.cel.push({ tipo: 'aviso', tom: 'erro', texto: `⚠️ ${ev.titulo}: o aluno não recebe nada aqui${m.motivo ? ` (${m.motivo})` : ''}` });
        else if (m.estado === 'desligada') {
            st.sim.cel.push({ tipo: 'aviso', tom: 'atencao', texto: `${ev.titulo}: automação desligada no crm1, a mensagem abaixo não sai` });
            st.sim.cel.push({ tipo: 'balao', m, hora, apagado: true });
        } else if (m.estado === 'sem leitura') {
            st.sim.cel.push({ tipo: 'aviso', tom: 'neutro', texto: `${ev.titulo}: sem leitura do crm1, não dá para saber se sai` });
            st.sim.cel.push({ tipo: 'balao', m, hora, apagado: true });
        } else st.sim.cel.push({ tipo: 'balao', m, hora });
    }
    function desenharSim({ soRelogio = false } = {}) {
        if (!st.regua) return;
        const passos = passosDoCenario();
        const fim = passos.length ? passos[passos.length - 1].min : 0;
        $('insa-rg-relogio').textContent = tempo(st.sim.t);
        $('insa-rg-cel-hora').textContent = `+${tempo(st.sim.t)}`;
        $('insa-rg-progresso').style.width = `${fim ? Math.min(100, (st.sim.t / fim) * 100) : 0}%`;
        if (soRelogio) return;
        botaoPlay();
        $('insa-rg-passos').innerHTML = passos.map((p, i) => {
            const ev = evento(p.evento);
            const classe = i < st.sim.i ? (i === st.sim.i - 1 ? 'feito atual' : 'feito') : '';
            return `<li class="${classe}"${i === st.sim.i - 1 ? ' aria-current="step"' : ''}><span class="rg-t">${h(tempo(p.min))}</span><span class="rg-pt" aria-hidden="true"></span><span>${h(ev.titulo)}<small>${h(ev.gatilho)}</small></span></li>`;
        }).join('') || '<li>Sem passos neste cenário.</li>';
        const n = st.sim.negocio || negocioInicial();
        const campos = Object.entries(n.campos);
        $('insa-rg-negocio').innerHTML = `<p class="rg-rotulo" style="margin-top:0">Negócio no crm1</p>
            <h4>Aluno de teste · ${h(n.forma ? n.forma.nome : '')}</h4>
            <p class="rg-rotulo">Fase</p><div>${pill('ativo', n.fase)}</div>
            <p class="rg-rotulo">Tags</p><div class="rg-tags">${n.tags.length ? n.tags.map((t) => `<span class="rg-tag${n.novas.includes(t) ? ' nova' : ''}">${h(t)}</span>`).join('') : '<span class="insa-muted">nenhuma ainda</span>'}</div>
            ${campos.length ? `<p class="rg-rotulo">Campos</p>${campos.map(([k, v]) => `<div class="rg-linha text-sm">${h(k)}: <b>${h(v)}</b></div>`).join('')}` : ''}
            <p class="rg-rotulo">Notas</p><ul class="rg-notas">${n.notas.length ? n.notas.map((x, i) => `<li class="rg-nota${i === 0 && !reduzir() ? ' rg-entra' : ''}"><small>+${h(tempo(x.min))}</small>${h(x.texto)}</li>`).join('') : '<li class="insa-muted">nenhuma ainda</li>'}</ul>`;
        const cel = $('insa-rg-cel');
        cel.innerHTML = st.sim.cel.length
            ? st.sim.cel.map((x) => (x.tipo === 'aviso' ? `<div class="rg-aviso-cel t-${x.tom} rg-entra">${h(x.texto)}</div>` : balao(x.m, { hora: x.hora, apagado: x.apagado }))).join('')
            : '<p class="rg-cel-vazio">As mensagens que o aluno recebe aparecem aqui conforme a simulação anda.</p>';
        cel.scrollTop = cel.scrollHeight;
    }

    // ── edição (admin) ──────────────────────────────────────────────────────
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
        if (ev.id === 'resultado.inscrito' && st.filtro) c.push({ rotulo: `Tag da forma (${(formaDe(st.filtro) || {}).nome || st.filtro})`, caminho: ['crm1', 'retorno', 'tagsForma', st.filtro], tipo: 'texto', max: 60 });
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
            c.push({ rotulo: 'Texto (prévia)', caminho: [...base, 'previa'], tipo: 'area', max: 1024, ajuda: 'Cópia do texto do modelo para a régua e a simulação; não muda o template na Meta.' });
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
            const b = ev.target.closest('[data-rg]');
            if (!b) return;
            const a = b.dataset.rg;
            if (a === 'renovar') carregar({ renovar: true });
            else if (a === 'play') play();
            else if (a === 'passo') proximo();
            else if (a === 'reiniciar') reiniciar();
            else if (a === 'editar') abrirEdicao(b.dataset.evento);
            else if (a === 'dlg-fechar') dlg.close();
            else if (a === 'dlg-salvar') salvarEdicao();
        };
        sec.addEventListener('click', clique);
        if (dlg) {
            dlg.addEventListener('click', clique);
            dlg.addEventListener('close', () => { st.edicao = null; });
        }
        $('insa-rg-cenario').addEventListener('change', (e) => { st.sim.cenario = e.target.value; ajustarFormaDoCenario(); reiniciar(); });
        $('insa-rg-forma').addEventListener('change', (e) => { st.sim.forma = e.target.value; reiniciar(); });
        $('insa-rg-filtro').addEventListener('change', (e) => { st.filtro = e.target.value; desenharRaias(); });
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
        /** Saiu da página: para o relógio da simulação. */
        parar: pausar,
    };
})();
